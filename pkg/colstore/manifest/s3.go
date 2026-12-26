package manifest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// DefaultCheckpointInterval writes a full-state Zstd checkpoint every 256 commits.
	DefaultCheckpointInterval uint64 = 256
	// DefaultGCGracePeriod keeps retired S3 parts intact for 1h before physical deletion.
	DefaultGCGracePeriod = time.Hour
	// MinGCGracePeriod is the production safety floor validated against query.timeout.
	MinGCGracePeriod = 10 * time.Minute
	// DefaultOrphanGracePeriod is the age threshold before unreferenced part objects are reaped.
	DefaultOrphanGracePeriod = 24 * time.Hour
	// DefaultGCSweepInterval is the cadence for checking eligible pending_gc tombstones.
	DefaultGCSweepInterval = 5 * time.Minute
	// DefaultOrphanSweepInterval is the cadence for sweeping unreferenced S3 part objects.
	DefaultOrphanSweepInterval = 6 * time.Hour

	checkpointHintName = "_checkpoint"
	manifestSuffix     = ".manifest"
	ckptSuffix         = ".ckpt"

	maxCommitRetries       = 6
	discoverFetchWorkers   = 8
	baseCommitRetryBackoff = 5 * time.Millisecond
	maxCommitRetryBackoff  = 250 * time.Millisecond
)

type checkpointHint struct {
	CkptSeq uint64 `json:"ckpt_seq"`
	HeadSeq uint64 `json:"head_seq"`
}

// S3Options configures an S3Store backed by pkg/objstore.
type S3Options struct {
	Store               objstore.Store
	Prefix              string // e.g. "indexes/<index_id>" (normalized without trailing slash)
	ReadOnly            bool
	Lease               *LeaseManager // optional shared advisory _catalog/lease.json
	ForceTakeover       bool
	WriterID            [16]byte
	CheckpointInterval  uint64        // default 256
	GCGracePeriod       time.Duration // default 1h
	OrphanGracePeriod   time.Duration // default 24h
	GCSweepInterval     time.Duration // default 5m
	OrphanSweepInterval time.Duration // default 6h
	StartBackgroundGC   bool
	Clock               func() time.Time
	MemPool             *mem.BytePool
	OnFenced            func(error)
}

// S3Store implements lock-free LXMF v1 manifest persistence over S3-compatible
// object stores using If-None-Match: "*" CAS, monotonic WriterEpoch fencing,
// CommitNonce lost-success recovery, periodic Zstd checkpoints, and deferred GC.
type S3Store struct {
	store               objstore.Store
	prefix              string // "" or "indexes/<id>"
	manifestPrefix      string // "manifest/" or "<prefix>/manifest/"
	partsPrefix         string // "parts/" or "<prefix>/parts/"
	readOnly            bool
	lease               *LeaseManager
	forceTakeover       bool
	writerID            [16]byte
	checkpointInterval  uint64
	gcGracePeriod       time.Duration
	orphanGracePeriod   time.Duration
	gcSweepInterval     time.Duration
	orphanSweepInterval time.Duration
	startBackgroundGC   bool
	clock               func() time.Time
	memPool             *mem.BytePool
	onFenced            func(error)

	fenced    atomic.Bool
	closed    atomic.Bool
	epochAtom atomic.Uint64
	seqAtom   atomic.Uint64

	mu          sync.Mutex
	opened      bool
	localSeq    uint64
	lastCkptSeq uint64
	epoch       uint64
	walSeq      uint64
	gcSeq       uint64
	nextRunID   uint64
	live        map[string]orderedPart
	sidecarRefs map[string]int
	nextOrder   int
	pendingGC   map[string]RetiredEntry
	pinnedKeys  map[string]int
	extensions  []Extension

	bgMu     sync.Mutex
	bgStop   chan struct{}
	bgClosed bool
	bgWG     sync.WaitGroup
}

var _ Store = (*S3Store)(nil)

// NewS3Store constructs an S3Store for opts. Call Open before Commit or Poll.
func NewS3Store(opts S3Options) *S3Store {
	prefix := strings.Trim(opts.Prefix, "/")
	manifestPrefix := "manifest/"
	partsPrefix := "parts/"
	if prefix != "" {
		manifestPrefix = prefix + "/manifest/"
		partsPrefix = prefix + "/parts/"
	}
	wid := opts.WriterID
	if wid == ([16]byte{}) {
		wid = NewUUIDv7()
	}
	ckptInt := opts.CheckpointInterval
	if ckptInt == 0 {
		ckptInt = DefaultCheckpointInterval
	}
	gcGrace := opts.GCGracePeriod
	if gcGrace <= 0 {
		gcGrace = DefaultGCGracePeriod
	}
	orphanGrace := opts.OrphanGracePeriod
	if orphanGrace <= 0 {
		orphanGrace = DefaultOrphanGracePeriod
	}
	gcInterval := opts.GCSweepInterval
	if gcInterval <= 0 {
		gcInterval = DefaultGCSweepInterval
	}
	orphanInterval := opts.OrphanSweepInterval
	if orphanInterval <= 0 {
		orphanInterval = DefaultOrphanSweepInterval
	}
	clockFn := opts.Clock
	if clockFn == nil {
		clockFn = time.Now
	}

	return &S3Store{
		store:               opts.Store,
		prefix:              prefix,
		manifestPrefix:      manifestPrefix,
		partsPrefix:         partsPrefix,
		readOnly:            opts.ReadOnly,
		lease:               opts.Lease,
		forceTakeover:       opts.ForceTakeover,
		writerID:            wid,
		checkpointInterval:  ckptInt,
		gcGracePeriod:       gcGrace,
		orphanGracePeriod:   orphanGrace,
		gcSweepInterval:     gcInterval,
		orphanSweepInterval: orphanInterval,
		startBackgroundGC:   opts.StartBackgroundGC,
		clock:               clockFn,
		memPool:             opts.MemPool,
		onFenced:            opts.OnFenced,
		live:                make(map[string]orderedPart),
		sidecarRefs:         make(map[string]int),
		pendingGC:           make(map[string]RetiredEntry),
		nextRunID:           1,
	}
}

// FormatManifestKey returns the zero-padded 20-digit LXMF delta object key for seq.
func FormatManifestKey(manifestPrefix string, seq uint64) string {
	return fmt.Sprintf("%s%020d%s", manifestPrefix, seq, manifestSuffix)
}

// FormatCheckpointKey returns the zero-padded 20-digit LXMF checkpoint object key for seq.
func FormatCheckpointKey(manifestPrefix string, seq uint64) string {
	return fmt.Sprintf("%s%020d%s", manifestPrefix, seq, ckptSuffix)
}

// FormatPartKey returns a globally unique ULID-named part key under partsPrefix.
func FormatPartKey(partsPrefix string) string {
	return partsPrefix + NewULID() + ".part"
}

func (s *S3Store) manifestKey(seq uint64) string {
	return FormatManifestKey(s.manifestPrefix, seq)
}

func (s *S3Store) ckptKey(seq uint64) string {
	return FormatCheckpointKey(s.manifestPrefix, seq)
}

func (s *S3Store) hintKey() string {
	return s.manifestPrefix + checkpointHintName
}

func parseSeqKey(manifestPrefix, key string) (seq uint64, isCkpt bool, ok bool) {
	rel, trimmed := strings.CutPrefix(key, manifestPrefix)
	if !trimmed || strings.ContainsRune(rel, '/') {
		return 0, false, false
	}
	if num, has := strings.CutSuffix(rel, manifestSuffix); has && len(num) == 20 {
		v, err := strconv.ParseUint(num, 10, 64)
		if err != nil || v == 0 {
			return 0, false, false
		}

		return v, false, true
	}
	if num, has := strings.CutSuffix(rel, ckptSuffix); has && len(num) == 20 {
		v, err := strconv.ParseUint(num, 10, 64)
		if err != nil || v == 0 {
			return 0, false, false
		}

		return v, true, true
	}

	return 0, false, false
}

// DiscoverHead discovers and materializes the authoritative manifest Snapshot
// without acquiring write leadership or issuing any .part GET requests.
// It tolerates missing or corrupt _checkpoint hints and stale ListObjectsV2
// views by sequentially probing H+1, H+2, ... until ErrNotFound.
func (s *S3Store) DiscoverHead(ctx context.Context) (Snapshot, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, 0, err
	}
	if s.store == nil {
		return Snapshot{}, 0, fmt.Errorf("%w: nil object store", ErrCorrupt)
	}

	// Step 1: Read optional _checkpoint hint (best-effort; ignore 404 or corrupt JSON).
	var hint checkpointHint
	if hintBytes, _, err := objstore.GetObject(ctx, s.store, s.hintKey(), objstore.GetOptions{
		Class: objstore.ClassMetadata,
	}); err == nil {
		_ = json.Unmarshal(hintBytes, &hint)
	} else if !errors.Is(err, objstore.ErrNotFound) {
		return Snapshot{}, 0, err
	}

	// Step 2: ListAfter starting at hinted checkpoint to locate max checkpoint C
	// and max manifest H >= C in O(1) prefix scan.
	startAfter := ""
	if hint.CkptSeq > 0 {
		startAfter = s.ckptKey(hint.CkptSeq)
	}
	maxCkptSeq, maxManifestSeq, err := s.listManifestBounds(ctx, startAfter, hint.CkptSeq)
	if err != nil {
		return Snapshot{}, 0, err
	}

	// Step 3: Load checkpoint C (if C > 0). If the hinted checkpoint does not
	// exist (stale/corrupt hint), fall back to a full prefix scan from "".
	state := newManifestState()
	var ckptSeq uint64
	if maxCkptSeq > 0 {
		data, _, getErr := objstore.GetObject(ctx, s.store, s.ckptKey(maxCkptSeq), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if errors.Is(getErr, objstore.ErrNotFound) && startAfter != "" && maxCkptSeq == hint.CkptSeq {
			maxCkptSeq, maxManifestSeq, err = s.listManifestBounds(ctx, "", 0)
			if err != nil {
				return Snapshot{}, 0, err
			}
			if maxCkptSeq > 0 {
				data, _, getErr = objstore.GetObject(ctx, s.store, s.ckptKey(maxCkptSeq), objstore.GetOptions{
					Class: objstore.ClassMetadata,
				})
			}
		}
		if maxCkptSeq > 0 {
			if getErr != nil {
				return Snapshot{}, 0, getErr
			}
			rec, decErr := DecodeRecordWithPool(data, s.memPool)
			if decErr != nil {
				return Snapshot{}, 0, decErr
			}
			if !rec.IsCheckpoint || rec.Seq != maxCkptSeq {
				return Snapshot{}, 0, fmt.Errorf("%w: checkpoint %d header mismatch (seq=%d, isCkpt=%v)",
					ErrCorrupt, maxCkptSeq, rec.Seq, rec.IsCheckpoint)
			}
			state.applyCheckpoint(&rec)
			ckptSeq = maxCkptSeq
		}
	}

	// Step 4: Replay known deltas C+1 .. H (fetching in parallel when > 1 delta).
	headSeq := max(maxManifestSeq, ckptSeq)
	if headSeq > ckptSeq {
		deltas, err := s.fetchDeltaRange(ctx, ckptSeq+1, headSeq)
		if err != nil {
			return Snapshot{}, 0, err
		}
		for i := range deltas {
			if err := state.applyDelta(&deltas[i]); err != nil {
				return Snapshot{}, 0, err
			}
		}
	}

	// Step 5: Sequential forward probe H+1, H+2, ... until ErrNotFound so an
	// eventually-consistent ListObjectsV2 cache cannot hide a committed head.
	for probeSeq := headSeq + 1; ; probeSeq++ {
		data, _, getErr := objstore.GetObject(ctx, s.store, s.manifestKey(probeSeq), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if errors.Is(getErr, objstore.ErrNotFound) {
			break
		}
		if getErr != nil {
			return Snapshot{}, 0, getErr
		}
		rec, decErr := DecodeRecordWithPool(data, s.memPool)
		if decErr != nil {
			return Snapshot{}, 0, decErr
		}
		if err := state.applyDelta(&rec); err != nil {
			return Snapshot{}, 0, err
		}
	}

	return state.snapshot(), ckptSeq, nil
}

func (s *S3Store) listManifestBounds(ctx context.Context, startAfter string, initCkpt uint64) (maxCkpt, maxManifest uint64, err error) {
	maxCkpt = initCkpt
	err = objstore.ListAfter(ctx, s.store, s.manifestPrefix, startAfter, func(om objstore.ObjectMeta) error {
		seq, isCkpt, ok := parseSeqKey(s.manifestPrefix, om.Key)
		if !ok {
			return nil
		}
		if isCkpt {
			if seq > maxCkpt {
				maxCkpt = seq
			}
		} else {
			if seq > maxManifest {
				maxManifest = seq
			}
		}

		return nil
	})

	return maxCkpt, maxManifest, err
}

func (s *S3Store) fetchDeltaRange(ctx context.Context, fromSeq, toSeq uint64) ([]DeltaRecord, error) {
	count := int(toSeq - fromSeq + 1)
	if count <= 0 {
		return nil, nil
	}
	out := make([]DeltaRecord, count)
	if count == 1 {
		data, _, err := objstore.GetObject(ctx, s.store, s.manifestKey(fromSeq), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if err != nil {
			return nil, err
		}
		rec, err := DecodeRecordWithPool(data, s.memPool)
		if err != nil {
			return nil, err
		}
		out[0] = rec

		return out, nil
	}

	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(min(count, discoverFetchWorkers))
	for i := range count {
		seq := fromSeq + uint64(i)
		eg.Go(func() error {
			data, _, err := objstore.GetObject(egCtx, s.store, s.manifestKey(seq), objstore.GetOptions{
				Class: objstore.ClassMetadata,
			})
			if err != nil {
				return err
			}
			rec, err := DecodeRecordWithPool(data, s.memPool)
			if err != nil {
				return err
			}
			out[i] = rec

			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, err
	}

	return out, nil
}

// Open discovers the authoritative manifest head. For writable stores, it
// acquires any configured advisory lease, bumps WriterEpoch = head.WriterEpoch + 1,
// and commits a zero-part IsFenceOnly manifest at head.Seq + 1 via PutIfNoneMatch
// to fence any prior writer.
func (s *S3Store) Open(ctx context.Context) (Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	if s.closed.Load() {
		return Snapshot{}, ErrClosed
	}

	snap, ckptSeq, err := s.DiscoverHead(ctx)
	if err != nil {
		return Snapshot{}, err
	}

	s.mu.Lock()
	s.loadSnapshotLocked(snap, ckptSeq)
	if s.readOnly {
		s.opened = true
		s.mu.Unlock()

		return snap, nil
	}
	myEpoch := snap.WriterEpoch + 1
	s.epoch = myEpoch
	s.epochAtom.Store(myEpoch)
	s.mu.Unlock()

	if s.lease != nil {
		if err := s.lease.Acquire(ctx, myEpoch, s.forceTakeover); err != nil {
			return Snapshot{}, err
		}
	}

	s.mu.Lock()
	s.opened = true
	s.mu.Unlock()

	// Hard epoch fencing: commit an IsFenceOnly delta at head.Seq + 1.
	fenceSeq, err := s.Commit(ctx, CommitDelta{
		IsFenceOnly:     true,
		WALWatermarkSeq: snap.WALWatermarkSeq,
		GCWatermarkSeq:  snap.GCWatermarkSeq,
		NextRunID:       snap.NextRunID,
	})
	if err != nil {
		if s.lease != nil && !s.lease.catalogOwned {
			s.lease.Stop()
		}

		return Snapshot{}, err
	}

	if s.lease != nil {
		s.lease.StartRefresh()
	}
	if s.startBackgroundGC {
		s.StartGC()
	}

	snap.Seq = fenceSeq
	snap.WriterEpoch = myEpoch

	return snap, nil
}

func (s *S3Store) loadSnapshotLocked(snap Snapshot, ckptSeq uint64) {
	s.localSeq = snap.Seq
	s.seqAtom.Store(snap.Seq)
	s.lastCkptSeq = ckptSeq
	s.epoch = snap.WriterEpoch
	s.epochAtom.Store(snap.WriterEpoch)
	s.walSeq = snap.WALWatermarkSeq
	s.gcSeq = snap.GCWatermarkSeq
	s.nextRunID = max(snap.NextRunID, 1)
	if !s.readOnly {
		s.live = make(map[string]orderedPart, len(snap.Parts))
		s.sidecarRefs = make(map[string]int)
		s.nextOrder = 0
		for _, p := range snap.Parts {
			s.nextOrder++
			s.live[p.Key] = orderedPart{entry: p, order: s.nextOrder}
			if p.BlobSidecar != nil && p.BlobSidecar.Name != "" {
				s.sidecarRefs[p.BlobSidecar.Name]++
			}
		}
		s.pendingGC = make(map[string]RetiredEntry, len(snap.PendingGC))
		for _, r := range snap.PendingGC {
			s.pendingGC[r.Key] = r
		}
		s.extensions = compactExtensions(snap.Extensions)
	}
}

// Commit atomically publishes delta at localSeq + 1 using PutIfNoneMatch.
// On 412/409 or transient timeout/reset, it probes the target sequence key
// using CommitNonce to distinguish lost success from epoch fencing (ErrFenced).
func (s *S3Store) Commit(ctx context.Context, delta CommitDelta) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.readOnly {
		return 0, ErrReadOnly
	}
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if s.fenced.Load() {
		return 0, ErrFenced
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if s.fenced.Load() {
		return 0, ErrFenced
	}
	if !s.opened {
		return 0, fmt.Errorf("%w: store not opened", ErrCorrupt)
	}

	targetSeq := s.localSeq + 1
	nextRun := max(s.nextRunID, delta.NextRunID)
	for _, p := range delta.Add {
		if p.Run >= nextRun {
			nextRun = p.Run + 1
		}
	}
	walSeq := max(s.walSeq, delta.WALWatermarkSeq)
	gcSeq := max(s.gcSeq, delta.GCWatermarkSeq)
	nonce := NewUUIDv7()

	rec := DeltaRecord{
		Seq:             targetSeq,
		ParentSeq:       s.localSeq,
		WriterEpoch:     s.epoch,
		WriterID:        s.writerID,
		CommitNonce:     nonce,
		CommittedAtMs:   s.clock().UTC().UnixMilli(),
		WALWatermarkSeq: walSeq,
		GCWatermarkSeq:  gcSeq,
		NextRunID:       nextRun,
		IsFenceOnly:     delta.IsFenceOnly,
		Add:             delta.Add,
		Remove:          delta.Remove,
		PurgedGCKeys:    delta.PurgedGCKeys,
		Extensions:      delta.Extensions,
	}

	encoded, err := EncodeRecordWithPool(nil, &rec, false, s.memPool)
	if err != nil {
		return 0, err
	}
	key := s.manifestKey(targetSeq)
	putOpts := objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: int64(len(encoded)),
		CRC32C:        crc32.Checksum(encoded, castagnoli),
		HasCRC32C:     true,
	}

	for attempt := range maxCommitRetries {
		_, putErr := s.store.PutIfNoneMatch(ctx, key, bytes.NewReader(encoded), putOpts)
		if putErr == nil {
			s.applyCommittedLocked(&rec)
			s.maybeWriteCheckpointLocked(ctx)

			return targetSeq, nil
		}

		if errors.Is(putErr, objstore.ErrClosed) || errors.Is(putErr, objstore.ErrAccessDenied) {
			return 0, putErr
		}

		// On 412 PreconditionFailed / 409 Conflict / timeout / connection reset,
		// probe the target key to verify lost success vs fencing by a newer epoch.
		probeCtx := ctx
		var cancel context.CancelFunc
		if probeCtx.Err() != nil {
			probeCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		}
		gotBytes, _, getErr := objstore.GetObject(probeCtx, s.store, key, objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if cancel != nil {
			cancel()
		}

		if getErr == nil {
			got, decErr := DecodeRecordWithPool(gotBytes, s.memPool)
			if decErr != nil {
				return 0, decErr
			}
			if got.WriterID == s.writerID && got.CommitNonce == nonce {
				// Lost success: our exact commit landed before the timeout/drop.
				s.applyCommittedLocked(&rec)
				s.maybeWriteCheckpointLocked(ctx)

				return targetSeq, nil
			}
			if got.WriterEpoch > s.epoch || got.WriterID != s.writerID {
				s.signalFenced()

				return 0, fmt.Errorf("%w: seq %d owned by epoch %d", ErrFenced, targetSeq, got.WriterEpoch)
			}
		}

		if errors.Is(getErr, objstore.ErrNotFound) {
			// Write never landed; retry with the same CommitNonce under bounded
			// jittered backoff.
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if attempt == maxCommitRetries-1 {
				return 0, putErr
			}
			if err := sleepCommitBackoff(ctx, attempt); err != nil {
				return 0, err
			}

			continue
		}

		if attempt == maxCommitRetries-1 || ctx.Err() != nil {
			return 0, putErr
		}
		if err := sleepCommitBackoff(ctx, attempt); err != nil {
			return 0, err
		}
	}

	return 0, fmt.Errorf("manifest: commit seq %d exhausted retries", targetSeq)
}

func (s *S3Store) applyCommittedLocked(rec *DeltaRecord) {
	s.localSeq = rec.Seq
	s.seqAtom.Store(rec.Seq)
	s.walSeq = rec.WALWatermarkSeq
	s.gcSeq = rec.GCWatermarkSeq
	s.nextRunID = rec.NextRunID
	for _, p := range rec.Add {
		if prev, exists := s.live[p.Key]; exists && prev.entry.BlobSidecar != nil && prev.entry.BlobSidecar.Name != "" {
			name := prev.entry.BlobSidecar.Name
			if s.sidecarRefs[name] <= 1 {
				delete(s.sidecarRefs, name)
			} else {
				s.sidecarRefs[name]--
			}
		}
		s.nextOrder++
		s.live[p.Key] = orderedPart{entry: p, order: s.nextOrder}
		if p.BlobSidecar != nil && p.BlobSidecar.Name != "" {
			if s.sidecarRefs == nil {
				s.sidecarRefs = make(map[string]int)
			}
			s.sidecarRefs[p.BlobSidecar.Name]++
			delete(s.pendingGC, p.BlobSidecar.Name)
		}
		if p.Impacts != nil {
			delete(s.pendingGC, ImpactKey(p.Key))
		}
	}
	for _, r := range rec.Remove {
		old, existed := s.live[r.Key]
		delete(s.live, r.Key)
		if r.Location == LocationS3 {
			s.pendingGC[r.Key] = r
			if existed {
				retireImpacts(s.pendingGC, r, old.entry.Impacts)
			}
		}
		if existed && old.entry.BlobSidecar != nil && old.entry.BlobSidecar.Name != "" {
			name := old.entry.BlobSidecar.Name
			if s.sidecarRefs[name] <= 1 {
				delete(s.sidecarRefs, name)
				if r.Location == LocationS3 {
					s.pendingGC[name] = RetiredEntry{
						Key:          name,
						Location:     LocationS3,
						Size:         old.entry.BlobSidecar.Size,
						RetiredAtMs:  r.RetiredAtMs,
						RetiredAtSeq: r.RetiredAtSeq,
					}
				}
			} else {
				s.sidecarRefs[name]--
			}
		}
	}
	for _, k := range rec.PurgedGCKeys {
		delete(s.pendingGC, k)
	}
	if len(rec.Extensions) > 0 {
		s.extensions = compactExtensions(append(s.extensions, rec.Extensions...))
	}
}

func (s *S3Store) maybeWriteCheckpointLocked(ctx context.Context) {
	if s.checkpointInterval == 0 || s.localSeq-s.lastCkptSeq < s.checkpointInterval {
		return
	}
	_ = s.writeCheckpointLocked(ctx)
}

// WriteCheckpoint writes a full-state Zstd-compressed LXMF v1 checkpoint at the
// current localSeq and best-effort updates manifest/_checkpoint.
func (s *S3Store) WriteCheckpoint(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return 0, ErrClosed
	}
	if s.fenced.Load() {
		return 0, ErrFenced
	}
	if s.localSeq == 0 {
		return 0, nil
	}
	if err := s.writeCheckpointLocked(ctx); err != nil {
		return 0, err
	}

	return s.localSeq, nil
}

// PruneLoadLedger removes load ledger entries committed strictly before
// cutoffUnixNS and writes a fresh checkpoint so subsequent opens observe the
// pruned ledger.
func (s *S3Store) PruneLoadLedger(ctx context.Context, cutoffUnixNS int64) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		return 0, ErrClosed
	}
	if s.fenced.Load() {
		s.mu.Unlock()
		return 0, ErrFenced
	}
	entries, err := DecodeLoadLedgerEntries(s.extensions)
	if err != nil {
		s.mu.Unlock()
		return 0, err
	}
	kept, removed := PruneLoadLedgerEntries(entries, cutoffUnixNS)
	if removed == 0 {
		s.mu.Unlock()
		return 0, nil
	}
	s.extensions = ReplaceLoadLedgerExtensions(s.extensions, kept)
	needSeqBump := s.localSeq == 0 || s.localSeq == s.lastCkptSeq
	s.mu.Unlock()

	if needSeqBump {
		if _, err := s.Commit(ctx, CommitDelta{IsFenceOnly: true}); err != nil {
			return 0, err
		}
	}
	if _, err := s.WriteCheckpoint(ctx); err != nil {
		return 0, err
	}
	return removed, nil
}

func (s *S3Store) writeCheckpointLocked(ctx context.Context) error {
	if s.localSeq == 0 {
		return nil
	}
	rec := s.buildCheckpointLocked()
	encoded, err := EncodeRecordWithPool(nil, &rec, true, s.memPool)
	if err != nil {
		return err
	}
	putOpts := objstore.PutOptions{
		ContentType:   "application/octet-stream",
		ContentLength: int64(len(encoded)),
		CRC32C:        crc32.Checksum(encoded, castagnoli),
		HasCRC32C:     true,
	}
	_, err = s.store.PutIfNoneMatch(ctx, s.ckptKey(s.localSeq), bytes.NewReader(encoded), putOpts)
	if err != nil && !errors.Is(err, objstore.ErrPreconditionFailed) {
		return err
	}
	s.lastCkptSeq = s.localSeq

	hintPayload, merr := json.Marshal(checkpointHint{
		CkptSeq: s.localSeq,
		HeadSeq: s.localSeq,
	})
	if merr == nil {
		_, _ = s.store.Put(ctx, s.hintKey(), bytes.NewReader(hintPayload), objstore.PutOptions{
			ContentType:   "application/json",
			ContentLength: int64(len(hintPayload)),
			CRC32C:        crc32.Checksum(hintPayload, castagnoli),
			HasCRC32C:     true,
		})
	}

	return nil
}

func (s *S3Store) buildCheckpointLocked() DeltaRecord {
	ordered := make([]orderedPart, 0, len(s.live))
	for _, op := range s.live {
		ordered = append(ordered, op)
	}
	slices.SortFunc(ordered, func(a, b orderedPart) int {
		return cmp.Compare(a.order, b.order)
	})
	parts := make([]PartEntry, len(ordered))
	for i, op := range ordered {
		parts[i] = op.entry
	}
	var pending []RetiredEntry
	if len(s.pendingGC) > 0 {
		keys := slices.Sorted(maps.Keys(s.pendingGC))
		pending = make([]RetiredEntry, len(keys))
		for i, k := range keys {
			pending[i] = s.pendingGC[k]
		}
	}

	return DeltaRecord{
		Seq:             s.localSeq,
		ParentSeq:       s.localSeq - 1,
		WriterEpoch:     s.epoch,
		WriterID:        s.writerID,
		CommitNonce:     NewUUIDv7(),
		CommittedAtMs:   s.clock().UTC().UnixMilli(),
		WALWatermarkSeq: s.walSeq,
		GCWatermarkSeq:  s.gcSeq,
		NextRunID:       s.nextRunID,
		IsCheckpoint:    true,
		Add:             parts,
		PendingGC:       pending,
		Extensions:      slices.Clone(s.extensions),
	}
}

// PendingGC returns a snapshot of retired S3 manifest entries awaiting GC.
func (s *S3Store) PendingGC() []RetiredEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pendingGC) == 0 {
		return nil
	}
	keys := slices.Sorted(maps.Keys(s.pendingGC))
	out := make([]RetiredEntry, len(keys))
	for i, k := range keys {
		out[i] = s.pendingGC[k]
	}

	return out
}

// Poll fetches all committed DeltaRecords strictly after sinceSeq until
// ErrNotFound, verifying chain continuity and monotonic WriterEpoch.
func (s *S3Store) Poll(ctx context.Context, sinceSeq uint64) ([]DeltaRecord, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, sinceSeq, err
	}
	if s.closed.Load() {
		return nil, sinceSeq, ErrClosed
	}

	var deltas []DeltaRecord
	curSeq := sinceSeq
	var prevEpoch uint64
	for nextSeq := sinceSeq + 1; ; nextSeq++ {
		data, _, err := objstore.GetObject(ctx, s.store, s.manifestKey(nextSeq), objstore.GetOptions{
			Class: objstore.ClassMetadata,
		})
		if errors.Is(err, objstore.ErrNotFound) {
			break
		}
		if err != nil {
			return deltas, curSeq, err
		}
		rec, decErr := DecodeRecordWithPool(data, s.memPool)
		if decErr != nil {
			return deltas, curSeq, decErr
		}
		if rec.Seq != nextSeq || rec.ParentSeq != curSeq {
			return deltas, curSeq, fmt.Errorf("%w: polled seq %d has header seq=%d parent=%d",
				ErrCorrupt, nextSeq, rec.Seq, rec.ParentSeq)
		}
		if prevEpoch > 0 && rec.WriterEpoch < prevEpoch {
			return deltas, curSeq, fmt.Errorf("%w: polled seq %d epoch regressed from %d to %d",
				ErrCorrupt, nextSeq, prevEpoch, rec.WriterEpoch)
		}
		prevEpoch = rec.WriterEpoch
		curSeq = nextSeq
		deltas = append(deltas, rec)
	}

	return deltas, curSeq, nil
}

// Epoch returns this writer's active epoch (or the discovered head epoch for
// read-only stores) without blocking on in-flight S3 commits.
func (s *S3Store) Epoch() uint64 {
	return s.epochAtom.Load()
}

// HeadSeq returns the latest manifest sequence known to this store without
// blocking on in-flight S3 commits.
func (s *S3Store) HeadSeq() uint64 {
	return s.seqAtom.Load()
}

// Fenced reports whether this store has been fenced by a higher WriterEpoch.
func (s *S3Store) Fenced() bool {
	return s.fenced.Load()
}

func (s *S3Store) signalFenced() {
	if !s.fenced.Swap(true) {
		// Signal background GC loop without waiting on bgWG while s.mu is held
		// (a concurrent SweepGC tick may be waiting on s.mu). Close() awaits bgWG.
		s.signalBackgroundStop()
		if s.lease != nil && !s.lease.catalogOwned {
			s.lease.stopWithoutRelease()
		}
		if s.onFenced != nil {
			s.onFenced(ErrFenced)
		}
	}
}

// Close stops background GC and lease refresh loops and marks the store closed.
func (s *S3Store) Close() error {
	if s.closed.Swap(true) {
		return nil
	}
	s.stopBackground()
	if s.lease != nil && !s.lease.catalogOwned {
		s.lease.Stop()
	}

	return nil
}

func sleepCommitBackoff(ctx context.Context, attempt int) error {
	backoff := baseCommitRetryBackoff << min(attempt, 6)
	if backoff > maxCommitRetryBackoff {
		backoff = maxCommitRetryBackoff
	}
	jitter := time.Duration(rand.Int64N(int64(backoff/2 + 1)))
	timer := time.NewTimer(backoff/2 + jitter)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// manifestState replays checkpoints and deltas during DiscoverHead while
// enforcing ParentSeq continuity and monotonic WriterEpoch. Parts stay in a
// flat slice with a lazy key->index map built only when deltas follow a
// checkpoint, avoiding O(N) map churn and sorting on checkpoint-only cold boots.
type manifestState struct {
	seq         uint64
	epoch       uint64
	walSeq      uint64
	gcSeq       uint64
	nextRunID   uint64
	parts       []PartEntry
	liveIdx     map[string]int
	sidecarRefs map[string]int
	hasDead     bool
	pendingGC   map[string]RetiredEntry
	extensions  []Extension
}

func newManifestState() *manifestState {
	return &manifestState{
		nextRunID: 1,
	}
}

func (m *manifestState) applyCheckpoint(rec *DeltaRecord) {
	m.liveIdx = nil
	m.sidecarRefs = nil
	m.hasDead = false
	m.parts = rec.Add
	m.seq = rec.Seq
	m.epoch = rec.WriterEpoch
	m.walSeq = rec.WALWatermarkSeq
	m.gcSeq = rec.GCWatermarkSeq
	m.nextRunID = max(rec.NextRunID, 1)
	for i := range m.parts {
		if m.parts[i].Run >= m.nextRunID {
			m.nextRunID = m.parts[i].Run + 1
		}
		if bs := m.parts[i].BlobSidecar; bs != nil && bs.Name != "" {
			if m.sidecarRefs == nil {
				m.sidecarRefs = make(map[string]int)
			}
			m.sidecarRefs[bs.Name]++
		}
	}
	if len(rec.PendingGC) > 0 {
		m.pendingGC = make(map[string]RetiredEntry, len(rec.PendingGC))
		for _, r := range rec.PendingGC {
			m.pendingGC[r.Key] = r
		}
	} else {
		m.pendingGC = nil
	}
	m.extensions = slices.Clone(rec.Extensions)
}

func (m *manifestState) ensureIndex() {
	if m.liveIdx != nil {
		return
	}
	m.liveIdx = make(map[string]int, len(m.parts))
	for i := range m.parts {
		if m.parts[i].Key != "" {
			m.liveIdx[m.parts[i].Key] = i
		}
	}
}

func (m *manifestState) applyDelta(rec *DeltaRecord) error {
	if rec.Seq != m.seq+1 {
		return fmt.Errorf("%w: expected seq %d, got %d", ErrCorrupt, m.seq+1, rec.Seq)
	}
	if rec.ParentSeq != m.seq {
		return fmt.Errorf("%w: seq %d has parent %d, want %d", ErrCorrupt, rec.Seq, rec.ParentSeq, m.seq)
	}
	if rec.WriterEpoch < m.epoch {
		return fmt.Errorf("%w: seq %d epoch %d < previous epoch %d", ErrCorrupt, rec.Seq, rec.WriterEpoch, m.epoch)
	}
	m.seq = rec.Seq
	m.epoch = rec.WriterEpoch
	if rec.WALWatermarkSeq > m.walSeq {
		m.walSeq = rec.WALWatermarkSeq
	}
	if rec.GCWatermarkSeq > m.gcSeq {
		m.gcSeq = rec.GCWatermarkSeq
	}
	if rec.NextRunID > m.nextRunID {
		m.nextRunID = rec.NextRunID
	}
	if len(rec.Add) > 0 || len(rec.Remove) > 0 {
		m.ensureIndex()
	}
	for _, p := range rec.Add {
		if prev, exists := m.liveIdx[p.Key]; exists {
			if oldBS := m.parts[prev].BlobSidecar; oldBS != nil && oldBS.Name != "" {
				if m.sidecarRefs[oldBS.Name] <= 1 {
					delete(m.sidecarRefs, oldBS.Name)
				} else {
					m.sidecarRefs[oldBS.Name]--
				}
			}
			m.parts[prev].Key = ""
			m.hasDead = true
		}
		m.liveIdx[p.Key] = len(m.parts)
		m.parts = append(m.parts, p)
		if p.BlobSidecar != nil && p.BlobSidecar.Name != "" {
			if m.sidecarRefs == nil {
				m.sidecarRefs = make(map[string]int)
			}
			m.sidecarRefs[p.BlobSidecar.Name]++
			delete(m.pendingGC, p.BlobSidecar.Name)
		}
		if p.Impacts != nil {
			delete(m.pendingGC, ImpactKey(p.Key))
		}
		if p.Run >= m.nextRunID {
			m.nextRunID = p.Run + 1
		}
	}
	for _, r := range rec.Remove {
		var oldBS *BlobSidecarRef
		var impacts *ImpactRef
		if idx, ok := m.liveIdx[r.Key]; ok {
			oldBS = m.parts[idx].BlobSidecar
			impacts = m.parts[idx].Impacts
			m.parts[idx].Key = ""
			delete(m.liveIdx, r.Key)
			m.hasDead = true
		}
		if r.Location == LocationS3 {
			if m.pendingGC == nil {
				m.pendingGC = make(map[string]RetiredEntry)
			}
			m.pendingGC[r.Key] = r
			retireImpacts(m.pendingGC, r, impacts)
		}
		if oldBS != nil && oldBS.Name != "" {
			if m.sidecarRefs[oldBS.Name] <= 1 {
				delete(m.sidecarRefs, oldBS.Name)
				if r.Location == LocationS3 {
					if m.pendingGC == nil {
						m.pendingGC = make(map[string]RetiredEntry)
					}
					m.pendingGC[oldBS.Name] = RetiredEntry{
						Key:          oldBS.Name,
						Location:     LocationS3,
						Size:         oldBS.Size,
						RetiredAtMs:  r.RetiredAtMs,
						RetiredAtSeq: r.RetiredAtSeq,
					}
				}
			} else {
				m.sidecarRefs[oldBS.Name]--
			}
		}
	}
	for _, k := range rec.PurgedGCKeys {
		delete(m.pendingGC, k)
	}
	if len(rec.Extensions) > 0 {
		m.extensions = append(m.extensions, rec.Extensions...)
	}

	return nil
}

func (m *manifestState) snapshot() Snapshot {
	if m.hasDead {
		n := 0
		for i := range m.parts {
			if m.parts[i].Key != "" {
				m.parts[n] = m.parts[i]
				n++
			}
		}
		m.parts = m.parts[:n]
		m.hasDead = false
	}
	snap := Snapshot{
		Seq:             m.seq,
		WriterEpoch:     m.epoch,
		WALWatermarkSeq: m.walSeq,
		GCWatermarkSeq:  m.gcSeq,
		NextRunID:       m.nextRunID,
		Parts:           m.parts,
		Extensions:      m.extensions,
	}
	if len(m.pendingGC) > 0 {
		keys := slices.Sorted(maps.Keys(m.pendingGC))
		snap.PendingGC = make([]RetiredEntry, len(keys))
		for i, k := range keys {
			snap.PendingGC[i] = m.pendingGC[k]
		}
	}

	return snap
}

// PinKeys protects keys from deferred S3 GC sweeps until the returned release
// function is called. Safe for concurrent and overlapping backups.
func (s *S3Store) PinKeys(keys []string) func() {
	if s == nil || len(keys) == 0 {
		return func() {}
	}
	pinned := slices.Clone(keys)
	s.mu.Lock()
	if s.pinnedKeys == nil {
		s.pinnedKeys = make(map[string]int, len(pinned))
	}
	for _, k := range pinned {
		s.pinnedKeys[k]++
	}
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			for _, k := range pinned {
				if n := s.pinnedKeys[k]; n <= 1 {
					delete(s.pinnedKeys, k)
				} else {
					s.pinnedKeys[k] = n - 1
				}
			}
			s.mu.Unlock()
		})
	}
}

// CurrentMeta returns the current sequence, WAL watermark, and nextRunID held
// in memory without performing remote I/O.
func (s *S3Store) CurrentMeta() (seq, walSeq, nextRunID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.localSeq, s.walSeq, s.nextRunID
}

// The .lxidx object has the same lifetime and reader grace period as the
// part. Record its own key so retries and GC checkpoints are independent.
func retireImpacts(pending map[string]RetiredEntry, r RetiredEntry, ref *ImpactRef) {
	if ref != nil {
		r.Key = ImpactKey(r.Key)
		r.Size = ref.Size
		pending[r.Key] = r
	}
}
