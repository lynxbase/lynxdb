package tier

import (
	"context"
	"crypto/sha256"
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
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// UploadPartFile streams srcPath to store under key using a pooled buffer
// bounded by b (with optional bandwidth pacing) and io.NewSectionReader over
// the open *os.File so full .part files are never buffered in RAM.
func (b *StorageIOBudget) UploadPartFile(
	ctx context.Context,
	store objstore.Store,
	key string,
	srcPath string,
	expectedSize int64,
) (objstore.ObjectMeta, [32]byte, error) {
	if store == nil {
		return objstore.ObjectMeta{}, [32]byte{}, colstore.ErrS3Unavailable
	}
	src, err := os.Open(srcPath)
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	defer src.Close()
	adviseFileSequential(src)

	fi, err := src.Stat()
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	size := expectedSize
	if size <= 0 {
		size = fi.Size()
	} else if fi.Size() != size {
		return objstore.ObjectMeta{}, [32]byte{}, fmt.Errorf("tier: upload size mismatch for %s: file=%d want=%d", srcPath, fi.Size(), size)
	}

	bufPtr, err := b.acquire(ctx)
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	buf := *bufPtr

	shaH := sha256.New()
	crcH := crc32.New(crc32cTable)
	srHash := io.NewSectionReader(src, 0, size)
	var hashed int64
	for {
		if err := ctx.Err(); err != nil {
			b.release(bufPtr)
			return objstore.ObjectMeta{}, [32]byte{}, err
		}
		n, rerr := srHash.Read(buf)
		if n > 0 {
			_, _ = shaH.Write(buf[:n])
			_, _ = crcH.Write(buf[:n])
			hashed += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			b.release(bufPtr)
			return objstore.ObjectMeta{}, [32]byte{}, rerr
		}
	}
	b.release(bufPtr)
	if hashed != size {
		return objstore.ObjectMeta{}, [32]byte{}, fmt.Errorf("tier: short read hashing %s: read %d, want %d", srcPath, hashed, size)
	}
	var sum [32]byte
	shaH.Sum(sum[:0])
	crcVal := crcH.Sum32()

	putCtx := ctx
	if b != nil && b.pool != nil && mem.BudgetFrom(ctx) == nil {
		putCtx = mem.WithBudget(ctx, mem.NewBudgetWithPool(0, b.pool, nil))
	}

	var body io.Reader = io.NewSectionReader(src, 0, size)
	if b != nil && b.bandwidthBPS.Load() > 0 {
		body = &pacedReader{ctx: ctx, r: body, budget: b}
	}

	meta, err := store.Put(putCtx, key, body, objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: size,
		CRC32C:        crcVal,
		HasCRC32C:     true,
	})
	if err != nil {
		return objstore.ObjectMeta{}, [32]byte{}, err
	}
	if meta.Size == 0 {
		meta.Size = size
	}
	dropFileCacheRange(src, 0, size)
	return meta, sum, nil
}

type pacedReader struct {
	ctx    context.Context
	r      io.Reader
	budget *StorageIOBudget
}

func (p *pacedReader) Read(dst []byte) (int, error) {
	n, err := p.r.Read(dst)
	if n > 0 && p.budget != nil && p.budget.bandwidthBPS.Load() > 0 {
		if perr := p.budget.paceSlow(p.ctx, int64(n)); perr != nil {
			return n, perr
		}
	}
	return n, err
}

// S3TierConfig configures S3TierManager for hybrid mode automatic S3 offloading.
type S3TierConfig struct {
	Provider     IndexProvider
	HotDir       string
	Policy       S3OffloadPolicy
	Interval     time.Duration
	Budget       *StorageIOBudget
	S3Paused     func() bool
	HotLowSpace  func() bool
	FreeSpace    func(dir string) (uint64, error)
	Clock        func() time.Time
	Observer     TierObserver
	Logger       *slog.Logger
	OnSpaceFreed func()
}

// S3TierManager schedules automatic age-based (cold_after), capacity-based
// (hot_max_bytes / move_factor), and emergency low-space partition offloading
// to S3 in hybrid storage mode.
type S3TierManager struct {
	cfg               S3TierConfig
	budget            *StorageIOBudget
	offloadCh         chan struct{}
	emergencyOffloads atomic.Int64

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewS3TierManager constructs an S3TierManager from cfg.
func NewS3TierManager(cfg S3TierConfig) *S3TierManager {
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
	return &S3TierManager{
		cfg:       cfg,
		budget:    budget,
		offloadCh: make(chan struct{}, 1),
	}
}

// Budget returns the shared StorageIOBudget governing upload buffers and pacing.
func (m *S3TierManager) Budget() *StorageIOBudget { return m.budget }

// EmergencyOffloads returns the cumulative count of partitions offloaded to S3
// due to hot-volume disk pressure (lynxdb_tier_emergency_offloads_total).
func (m *S3TierManager) EmergencyOffloads() int64 {
	if m == nil {
		return 0
	}
	return m.emergencyOffloads.Load()
}

// Start launches the background S3 tiering loop.
func (m *S3TierManager) Start() {
	if m == nil || m.cfg.Provider == nil {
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

// Close stops the background loop and waits for any in-flight offload to exit.
func (m *S3TierManager) Close() {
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

// TriggerEmergencyOffload wakes the S3 tiering loop immediately when hot local
// NVMe free space drops below storage.min_free_space.
func (m *S3TierManager) TriggerEmergencyOffload() {
	if m == nil {
		return
	}
	select {
	case m.offloadCh <- struct{}{}:
	default:
	}
}

func (m *S3TierManager) loop(ctx context.Context) {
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

// OffloadPartition streams one partition to S3 using the manager's shared
// StorageIOBudget and reports metrics to the configured TierObserver.
func (m *S3TierManager) OffloadPartition(
	ctx context.Context,
	store *colstore.Store,
	start time.Time,
	direction string,
	hooks *colstore.MoveTestHooks,
) (colstore.PartitionStats, error) {
	started := time.Now()
	var movedBytes int64
	st, err := store.MovePartition(ctx, start, manifest.LocationS3, colstore.MoveOptions{
		UploadFile: m.budget.UploadPartFile,
		OnMoved: func(moved colstore.PartitionStats) {
			movedBytes = moved.Bytes
		},
		Hooks: hooks,
	})
	if m != nil && m.cfg.Observer != nil {
		if direction == "" {
			direction = DirectionHotToS3
		}
		if err != nil {
			movedBytes = 0
		}
		m.cfg.Observer.ObserveTierMove(direction, time.Since(started), movedBytes, err)
	}
	return st, err
}

// RunOnce evaluates age, capacity, and emergency low-space S3 offload policies
// across all hybrid index stores and offloads qualifying closed partitions.
func (m *S3TierManager) RunOnce(ctx context.Context) ([]MovedPartition, error) {
	if m == nil || m.cfg.Provider == nil {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.cfg.S3Paused != nil && m.cfg.S3Paused() {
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
		if tgt.Store == nil || tgt.Store.Mode() != colstore.StorageModeHybrid || tgt.Store.ObjStore() == nil || tgt.Store.S3Manifest() == nil {
			continue
		}
		for _, p := range tgt.Store.StoredPartitions() {
			totalHotBytes += p.LocalHotBytes
			if p.LocalHotBytes+p.LocalColdBytes <= 0 || p.End.After(now) {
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

	var (
		moved []MovedPartition
		errs  []error
	)
	remainingHot := totalHotBytes
	freedAny := false
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return moved, errors.Join(append(errs, err)...)
		}
		if m.cfg.S3Paused != nil && m.cfg.S3Paused() {
			break
		}

		emergency := m.hotNeedsOffload()
		reason, ok := EvaluateS3Reason(c.part, c.store, now, m.cfg.Policy, remainingHot, emergency)
		if !ok {
			continue
		}

		dir := DirectionHotToS3
		if c.part.LocalHotBytes == 0 && c.part.LocalColdBytes > 0 {
			dir = DirectionColdToS3
		}

		st, err := m.OffloadPartition(ctx, c.store, c.part.Start, dir, nil)
		if err != nil {
			if errors.Is(err, colstore.ErrPartitionNotFound) || errors.Is(err, colstore.ErrClosed) {
				continue
			}
			errs = append(errs, fmt.Errorf("s3 tier offload %s/%s: %w", c.index, c.part.Start.Format(time.RFC3339), err))
			if errors.Is(err, colstore.ErrS3Unavailable) || objstore.IsUnavailable(err) {
				break
			}
			continue
		}
		remainingHot -= c.part.LocalHotBytes
		freedAny = true
		if reason == "low_space" {
			m.emergencyOffloads.Add(1)
		}
		moved = append(moved, MovedPartition{
			Index:  c.index,
			Reason: reason,
			Stats:  st,
		})
		m.cfg.Logger.Info("offloaded partition to s3",
			"index", c.index,
			"start", c.part.Start.Format(time.RFC3339),
			"bytes", c.part.LocalHotBytes+c.part.LocalColdBytes,
			"reason", reason,
		)
	}
	if freedAny && m.cfg.OnSpaceFreed != nil {
		m.cfg.OnSpaceFreed()
	}
	return moved, errors.Join(errs...)
}

func (m *S3TierManager) hotNeedsOffload() bool {
	if m.cfg.HotLowSpace != nil && m.cfg.HotLowSpace() {
		return true
	}
	if m.cfg.Policy.MinFreeSpace > 0 && m.cfg.FreeSpace != nil && m.cfg.HotDir != "" {
		if free, err := m.cfg.FreeSpace(m.cfg.HotDir); err == nil {
			return free < uint64(m.cfg.Policy.MinFreeSpace)
		}
	}
	return false
}
