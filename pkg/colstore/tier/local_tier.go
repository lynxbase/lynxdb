// Package tier schedules and executes live partition movement between storage
// tiers (local hot <-> local cold volume, and future object storage tiers).
package tier

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// CopyBufferSize is the fixed pooled streaming buffer size (4 MiB) used
	// when copying immutable .part files between volumes.
	CopyBufferSize = 4 << 20

	// DefaultIOBudgetBytes caps concurrent copy-buffer heap memory at 32 MiB
	// (up to 8 concurrent 4 MiB streaming buffers server-wide).
	DefaultIOBudgetBytes = 32 << 20

	// DefaultTierInterval is the default polling interval for background tier evaluation.
	DefaultTierInterval = 30 * time.Second

	// DirectionHotToCold identifies a hot -> cold_local partition move.
	DirectionHotToCold = "hot_to_cold"
	// DirectionColdToHot identifies a cold_local -> hot partition move.
	DirectionColdToHot = "cold_to_hot"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// StorageIOBudget bounds copy-buffer heap reservations and optional byte/sec
// throughput across concurrent tier moves. Shared across local cold tiering
// and future object-store tiering.
type StorageIOBudget struct {
	pool         *mem.BytePool
	maxBytes     int64
	slots        chan struct{}
	free         chan *[]byte
	bandwidthBPS atomic.Int64

	paceMu    sync.Mutex
	paceStart time.Time
	paceBytes int64
}

// NewStorageIOBudget constructs a StorageIOBudget capped at maxBytes (default
// DefaultIOBudgetBytes) with optional BytePool accounting and bandwidthBPS
// copy rate limiting (0 = unlimited).
func NewStorageIOBudget(maxBytes int64, pool *mem.BytePool, bandwidthBPS int64) *StorageIOBudget {
	if maxBytes < CopyBufferSize {
		maxBytes = DefaultIOBudgetBytes
	}
	slots := int(maxBytes / CopyBufferSize)
	if slots < 1 {
		slots = 1
	}
	b := &StorageIOBudget{
		pool:     pool,
		maxBytes: int64(slots) * CopyBufferSize,
		slots:    make(chan struct{}, slots),
		free:     make(chan *[]byte, slots),
	}
	if bandwidthBPS > 0 {
		b.bandwidthBPS.Store(bandwidthBPS)
	}
	return b
}

// DropIdle releases cached idle copy buffers so Go's GC can reclaim them
// between background tiering passes.
func (b *StorageIOBudget) DropIdle() {
	if b == nil {
		return
	}
	for {
		select {
		case <-b.free:
		default:
			return
		}
	}
}

// MaxBytes returns the hard copy-buffer memory cap in bytes.
func (b *StorageIOBudget) MaxBytes() int64 {
	if b == nil {
		return CopyBufferSize
	}
	return b.maxBytes
}

// SetBandwidthLimit updates the copy throughput cap in bytes/sec (0 = unlimited).
func (b *StorageIOBudget) SetBandwidthLimit(bps int64) {
	if b == nil {
		return
	}
	if bps < 0 {
		bps = 0
	}
	b.bandwidthBPS.Store(bps)
}

// AcquireBuf reserves a pooled CopyBufferSize (4 MiB) buffer bounded by b.
func (b *StorageIOBudget) AcquireBuf(ctx context.Context) (*[]byte, error) {
	return b.acquire(ctx)
}

// ReleaseBuf returns a pooled buffer previously acquired via AcquireBuf.
func (b *StorageIOBudget) ReleaseBuf(bufPtr *[]byte) {
	b.release(bufPtr)
}

// Pace throttles transfer of n bytes against b's bandwidth limit when set.
func (b *StorageIOBudget) Pace(ctx context.Context, n int64) error {
	if b == nil || b.bandwidthBPS.Load() <= 0 || n <= 0 {
		return nil
	}
	return b.paceSlow(ctx, n)
}

// Pool returns the backing BytePool, if any.
func (b *StorageIOBudget) Pool() *mem.BytePool {
	if b == nil {
		return nil
	}
	return b.pool
}

func (b *StorageIOBudget) acquire(ctx context.Context) (*[]byte, error) {
	if b != nil {
		select {
		case b.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if b.pool != nil {
			if err := b.pool.Reserve(CopyBufferSize); err != nil {
				<-b.slots
				return nil, err
			}
		}
		select {
		case bufPtr := <-b.free:
			return bufPtr, nil
		default:
		}
	}
	buf := make([]byte, CopyBufferSize)
	return &buf, nil
}

func (b *StorageIOBudget) release(bufPtr *[]byte) {
	if b == nil {
		return
	}
	select {
	case b.free <- bufPtr:
	default:
	}
	if b.pool != nil {
		b.pool.Release(CopyBufferSize)
	}
	<-b.slots
}

func (b *StorageIOBudget) paceSlow(ctx context.Context, n int64) error {
	bps := b.bandwidthBPS.Load()
	if bps <= 0 {
		return nil
	}
	now := time.Now()
	b.paceMu.Lock()
	if b.paceStart.IsZero() || now.Sub(b.paceStart) > time.Second {
		b.paceStart = now
		b.paceBytes = 0
	}
	b.paceBytes += n
	wantElapsed := time.Duration(float64(b.paceBytes) / float64(bps) * float64(time.Second))
	sleep := wantElapsed - now.Sub(b.paceStart)
	b.paceMu.Unlock()

	if sleep <= 0 {
		return nil
	}
	timer := time.NewTimer(sleep)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CopyFile streams srcPath into dst using a fixed pooled 4 MiB buffer bounded
// by b, computing Castagnoli CRC32C and verifying exact byte length.
func (b *StorageIOBudget) CopyFile(ctx context.Context, dst *os.File, srcPath string, expectedSize int64) (uint32, error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	adviseFileSequential(src)

	bufPtr, err := b.acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer b.release(bufPtr)
	buf := *bufPtr

	var (
		written int64
		begun   int64
		sum     uint32
	)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		n, rerr := src.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			sum = crc32.Update(sum, crc32cTable, chunk)
			nw, werr := dst.Write(chunk)
			written += int64(nw)
			if werr != nil {
				return 0, werr
			}
			if nw != n {
				return 0, io.ErrShortWrite
			}
			if written-begun >= CopyBufferSize {
				step := written - begun
				startWriteback(dst, begun, step)
				dropFileCacheRange(src, begun, step)
				begun = written
			}
			if b != nil && b.bandwidthBPS.Load() > 0 {
				if perr := b.paceSlow(ctx, int64(nw)); perr != nil {
					return 0, perr
				}
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return 0, rerr
		}
	}
	if written != expectedSize {
		return 0, fmt.Errorf("tier: short copy for %s: copied %d bytes, want %d", srcPath, written, expectedSize)
	}
	if written > begun {
		startWriteback(dst, begun, written-begun)
		dropFileCacheRange(src, begun, written-begun)
	}
	return sum, nil
}

// IndexTarget pairs an index name with its open colstore.Store.
type IndexTarget struct {
	Name  string
	Store *colstore.Store
}

// IndexProvider enumerates open index stores for background tier scheduling.
// Implemented by columnar.DB and shared across local and remote tier managers.
type IndexProvider interface {
	TierTargets() []IndexTarget
}

// TierObserver receives metrics observations for completed partition tier moves.
type TierObserver interface {
	ObserveTierMove(direction string, elapsed time.Duration, bytes int64, err error)
}

// MovedPartition records one partition moved during a TierManager pass.
type MovedPartition struct {
	Index  string
	Reason string
	Stats  colstore.PartitionStats
}

// LocalTierConfig configures a TierManager for local hot <-> cold_local tiering.
type LocalTierConfig struct {
	Provider       IndexProvider
	HotDir         string
	ColdLocalDir   string
	ColdLocalAfter time.Duration
	HotMaxBytes    int64
	MoveFactor     float64
	MinFreeSpace   int64
	Interval       time.Duration
	Budget         *StorageIOBudget
	ColdPaused     func() bool
	HotLowSpace    func() bool
	FreeSpace      func(dir string) (uint64, error)
	Clock          func() time.Time
	Observer       TierObserver
	Logger         *slog.Logger
}

// TierManager schedules automatic age-based, capacity-based, and emergency
// low-space partition moves between the hot volume and cold_local_dir.
type TierManager struct {
	cfg       LocalTierConfig
	budget    *StorageIOBudget
	offloadCh chan struct{}

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewTierManager creates a TierManager from cfg. Call Start to run background
// scheduling; when ColdLocalDir is empty, Start is a no-op with zero goroutines.
func NewTierManager(cfg LocalTierConfig) *TierManager {
	if cfg.Interval <= 0 {
		cfg.Interval = DefaultTierInterval
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	budget := cfg.Budget
	if budget == nil {
		budget = NewStorageIOBudget(DefaultIOBudgetBytes, nil, 0)
	}
	return &TierManager{
		cfg:       cfg,
		budget:    budget,
		offloadCh: make(chan struct{}, 1),
	}
}

// Budget returns the shared StorageIOBudget governing tier copy buffers and pacing.
func (m *TierManager) Budget() *StorageIOBudget { return m.budget }

// Start begins background tier scheduling when ColdLocalDir is configured.
func (m *TierManager) Start() {
	if m == nil || m.cfg.ColdLocalDir == "" || m.cfg.Provider == nil {
		return
	}
	m.mu.Lock()
	if m.started || m.closed {
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	m.started = true
	m.wg.Add(1)
	m.mu.Unlock()

	go m.loop(ctx)
}

// Close stops the background loop and waits for any in-flight move to exit.
func (m *TierManager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.closed = true
	cancel := m.cancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	m.wg.Wait()
}

// TriggerEmergencyOffload wakes the background loop immediately to offload
// oldest closed hot partitions while hot volume free space is low.
func (m *TierManager) TriggerEmergencyOffload() {
	if m == nil || m.cfg.ColdLocalDir == "" {
		return
	}
	select {
	case m.offloadCh <- struct{}{}:
	default:
	}
}

func (m *TierManager) loop(ctx context.Context) {
	defer m.wg.Done()
	tick := time.NewTicker(m.cfg.Interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.offloadCh:
			_, _ = m.RunOnce(ctx)
		case <-tick.C:
			_, _ = m.RunOnce(ctx)
		}
	}
}

// MovePartition executes a single partition move using this manager's shared
// StorageIOBudget and reports metrics to the configured TierObserver.
func (m *TierManager) MovePartition(
	ctx context.Context,
	store *colstore.Store,
	start time.Time,
	target manifest.Location,
	hooks *colstore.MoveTestHooks,
) (colstore.PartitionStats, error) {
	started := time.Now()
	var movedBytes int64
	st, err := store.MovePartition(ctx, start, target, colstore.MoveOptions{
		CopyFile: m.budget.CopyFile,
		OnMoved: func(moved colstore.PartitionStats) {
			movedBytes = moved.Bytes
		},
		Hooks: hooks,
	})
	if m != nil && m.cfg.Observer != nil {
		dir := DirectionHotToCold
		if target == manifest.LocationLocal {
			dir = DirectionColdToHot
		}
		if err != nil {
			movedBytes = 0
		}
		m.cfg.Observer.ObserveTierMove(dir, time.Since(started), movedBytes, err)
	}
	return st, err
}

type tierCandidate struct {
	index string
	store *colstore.Store
	part  colstore.PartitionStats
}

// RunOnce evaluates age, capacity (hot_max_bytes / move_factor), and emergency
// low-space offload policies across all open indexes and moves qualifying
// closed hot partitions to cold_local_dir.
func (m *TierManager) RunOnce(ctx context.Context) ([]MovedPartition, error) {
	if m == nil || m.cfg.ColdLocalDir == "" || m.cfg.Provider == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.cfg.ColdPaused != nil && m.cfg.ColdPaused() {
		return nil, nil
	}
	defer m.budget.DropIdle()

	now := m.cfg.Clock()
	targets := m.cfg.Provider.TierTargets()

	var (
		totalHotBytes int64
		candidates    []tierCandidate
	)
	for _, tgt := range targets {
		if tgt.Store == nil || tgt.Store.ColdDirPath() == "" || tgt.Store.ColdUnavailable() {
			continue
		}
		for _, p := range tgt.Store.StoredPartitions() {
			totalHotBytes += p.LocalHotBytes
			// Only move closed partitions that still have hot bytes.
			if p.LocalHotBytes <= 0 || p.End.After(now) {
				continue
			}
			candidates = append(candidates, tierCandidate{
				index: tgt.Name,
				store: tgt.Store,
				part:  p,
			})
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	slices.SortFunc(candidates, func(a, b tierCandidate) int {
		if d := a.part.Start.Compare(b.part.Start); d != 0 {
			return d
		}
		return strings.Compare(a.index, b.index)
	})

	highWater := int64(0)
	if m.cfg.HotMaxBytes > 0 {
		factor := m.cfg.MoveFactor
		if factor < 0 {
			factor = 0
		}
		if factor >= 1 {
			factor = 0.99
		}
		highWater = int64(float64(m.cfg.HotMaxBytes) * (1.0 - factor))
	}
	var ageCutoff time.Time
	if m.cfg.ColdLocalAfter > 0 {
		ageCutoff = now.Add(-m.cfg.ColdLocalAfter)
	}

	var (
		moved []MovedPartition
		errs  []error
	)
	remainingHot := totalHotBytes
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return moved, errors.Join(append(errs, err)...)
		}
		if m.cfg.ColdPaused != nil && m.cfg.ColdPaused() {
			break
		}

		reason := ""
		switch {
		case !ageCutoff.IsZero() && !c.part.End.After(ageCutoff):
			reason = "age"
		case highWater > 0 && remainingHot > highWater:
			reason = "hot_max_bytes"
		case m.hotNeedsOffload():
			reason = "low_space"
		default:
			continue
		}

		if !m.coldHasHeadroom(c.part.LocalHotBytes) {
			m.cfg.Logger.Warn("cold local volume lacks headroom; pausing tiering move",
				"index", c.index,
				"partition", c.part.Start.Format(time.RFC3339),
				"bytes", c.part.LocalHotBytes,
			)
			break
		}

		st, err := m.MovePartition(ctx, c.store, c.part.Start, manifest.LocationLocalCold, nil)
		if err != nil {
			if errors.Is(err, colstore.ErrPartitionNotFound) || errors.Is(err, colstore.ErrClosed) {
				continue
			}
			errs = append(errs, fmt.Errorf("tier move %s/%s: %w", c.index, c.part.Start.Format(time.RFC3339), err))
			if colstore.IsDiskFull(err) {
				break
			}
			continue
		}
		remainingHot -= c.part.LocalHotBytes
		moved = append(moved, MovedPartition{
			Index:  c.index,
			Reason: reason,
			Stats:  st,
		})
		m.cfg.Logger.Info("moved partition to cold local volume",
			"index", c.index,
			"start", c.part.Start.Format(time.RFC3339),
			"bytes", c.part.LocalHotBytes,
			"reason", reason,
		)
	}

	return moved, errors.Join(errs...)
}

func (m *TierManager) hotNeedsOffload() bool {
	if m.cfg.HotLowSpace != nil && m.cfg.HotLowSpace() {
		return true
	}
	if m.cfg.MinFreeSpace > 0 && m.cfg.FreeSpace != nil && m.cfg.HotDir != "" {
		if free, err := m.cfg.FreeSpace(m.cfg.HotDir); err == nil {
			return free < uint64(m.cfg.MinFreeSpace)
		}
	}
	return false
}

func (m *TierManager) coldHasHeadroom(needBytes int64) bool {
	if m.cfg.MinFreeSpace <= 0 || m.cfg.FreeSpace == nil {
		return true
	}
	free, err := m.cfg.FreeSpace(m.cfg.ColdLocalDir)
	if err != nil {
		// If cold_local_dir has not been created yet, allow unless ColdPaused says otherwise.
		return errors.Is(err, os.ErrNotExist)
	}
	minRequired := uint64(m.cfg.MinFreeSpace)
	if needBytes > 0 {
		minRequired += uint64(needBytes)
	}
	return free >= minRequired
}
