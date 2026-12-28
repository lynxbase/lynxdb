package colstore

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// WriteObserver receives one observation per committed buffer flush or
// merge of live runs. Calls from different writers can overlap.
type WriteObserver interface {
	ObserveFlush(elapsed time.Duration)
	ObserveMerge(elapsed time.Duration, inputBytes, outputBytes int64)
}

// StoreOptions configures a Store.
type StoreOptions struct {
	WriteObserver WriteObserver
	// OnDiskFull reports flushes and merges that run out of disk space.
	// When set, the caller retries with Sync and ResumeMerges after recovery.
	OnDiskFull func(error)
	// DataDir is the server data directory, where partition archives cannot
	// be written or read. An empty value protects the store directory.
	DataDir string
	// ColdDir is the per-index directory on the optional second local volume
	// (<cold_local_dir>/indexes/<index_id>). Empty disables cold local tiering.
	ColdDir string
	// ColdOnMissing controls startup behavior when ColdDir is missing for
	// LocationLocalCold entries: ColdOnMissingFail (default) or ColdOnMissingSetAside.
	ColdOnMissing ColdVolumePolicy
	// Mode selects local (default), hybrid, or s3_primary storage.
	Mode StorageMode
	// ObjStore provides S3-compatible object storage for hybrid and s3_primary modes.
	ObjStore objstore.Store
	// ObjPrefix is the per-index S3 prefix (e.g. "indexes/<index_id>").
	ObjPrefix string
	// S3Manifest is the per-index S3 LXMF v1 manifest store.
	S3Manifest *manifest.S3Store
	// OpenRemoteSource constructs a part.PartSource (such as *cache.TieredReader)
	// for lazy LocationS3 handles.
	OpenRemoteSource func(entry manifest.PartEntry) part.PartSource
	// WarmCache optionally pre-warms L1/L2 caches directly from a local part
	// file before unlinking it after an S3 upload or offload.
	WarmCache func(ctx context.Context, meta objstore.ObjectMeta, localPath string)
	// StagingMaxBytes caps local NVMe outage staging in s3_primary mode.
	StagingMaxBytes int64
	// UploadPool bounds multipart upload memory reservations.
	UploadPool *mem.BytePool
	// UploadFile optionally overrides part uploads (e.g. paced StorageIOBudget).
	UploadFile UploadFileFunc
	// SortKey orders the rows of every run, rows equal in it by their
	// time; empty orders them by time alone.
	SortKey []string
	// TimeField is the path whose value becomes the row timestamp, and
	// TimeFields further paths tried in their order for a row without one
	// there; shred.Options says which values are times.
	TimeField  string
	TimeFields []string
	// BlockRows is the number of rows per block; zero means 16384.
	BlockRows int
	// BufferBytes caps buffered input bytes per store before Append applies
	// room backpressure; zero means eight times FlushBytes (1 GiB at the
	// default FlushBytes = 128 MiB), always clamped to IngestBudget headroom.
	// While runs are written Append takes up to flushSlots times this ceiling
	// (clamped to IngestBudget.Limit() / ingestMemoryFactor) across buffered
	// and in-flight runs together.
	BufferBytes int
	// FlushBytes sets the buffered input byte threshold that triggers an
	// asynchronous flush (clamped to effective BufferBytes) and sets
	// shred.Options.TargetBytes. Zero follows effective BufferBytes while
	// keeping defaultFlushBytes (128 MiB) as the default shred target and
	// BufferBytes derivation base.
	FlushBytes int
	// FlushPartMinRows sets the minimum rows per Tier-0 part cut from a
	// flushed partition run; zero uses runPartBlocks * BlockRows (65,536 at
	// default BlockRows).
	FlushPartMinRows int
	// FlushMaxParts caps the maximum Tier-0 parts cut from one flushed
	// partition run; zero uses 4 * GOMAXPROCS.
	FlushMaxParts int
	// MergeFanIn is the number of runs of one tier that are merged into a
	// run of the next tier; zero means 16, a negative value never merges.
	MergeFanIn int
	// FlushInterval is the longest that rows taken by Append stay in
	// memory before they are written; zero means one second, a negative
	// value writes them only when a buffer is full or on Sync.
	FlushInterval time.Duration
	// MergeBudget is shared by the stores of a server. Without one,
	// MergeMemory sets a private budget in bytes, zero for automatic.
	MergeBudget *MergeBudget
	MergeMemory int64
	// MergeWorkers optionally shares a server-wide merge worker semaphore
	// across stores. When nil (and MergeWorkerPool is nil), each store sizes
	// its own worker channel to GOMAXPROCS.
	MergeWorkers chan struct{}
	// MergeWorkerPool optionally provides adaptive server-wide merge worker
	// pacing backed by a shared permit channel. When set, it overrides
	// MergeWorkers with its backing channel.
	MergeWorkerPool *MergeWorkerPool
	// IngestActivity optionally tracks server-wide active and recent flushes
	// across all stores for dynamic query and merge worker pacing.
	IngestActivity *IngestActivity
	// Admission tracks committed debt across the open stores of a database.
	Admission *IngestAdmission
	// MergeBlocks limits the width of merge groups. When neither byte
	// setting is supplied, each unit also contributes 8 MiB to the budget.
	MergeBlocks int
	// MergeBacklog makes merges give way to the rows that wait in Append's
	// buffers and to flushes while fewer schedulable runs than half this
	// watermark are due. Worker permits ramp up from half this watermark to
	// the full boost ceiling here. Zero means 64, and a negative value lets
	// merges and flushes share the disk.
	MergeBacklog int
	// Partition is the span of time whose rows are kept and merged apart
	// from all others, so that a time range reads only the spans it meets
	// and old spans can be dropped whole; zero keeps one partition. A span
	// that ended an hour ago, or its own length ago when that is less, is
	// merged into one run, and again once rows that came later make up an
	// eighth of it.
	Partition time.Duration
	// ColdRecompactRatio triggers range-scoped cold re-compaction when delta
	// rows exceed this fraction of a cold base run's rows; zero means 0.125.
	ColdRecompactRatio float64
	// ColdRecompactMaxDeltas triggers range-scoped cold re-compaction when a
	// cold partition accumulates more than this many delta runs; zero means 8.
	ColdRecompactMaxDeltas int
	// ColdRecompactAfter triggers range-scoped cold re-compaction after this
	// much quiet time since the last arrival on a cold partition; zero means
	// 24h, and a negative value disables the quiet-time trigger.
	ColdRecompactAfter time.Duration
	// Part sets how parts are encoded; its ordering fields are overridden.
	// Text is stored at its smallest unless ValueSlack is set: on a volume
	// bound by throughput the bytes decide how long a scan of cold text
	// and a load take.
	Part part.Options
	// FlushLevel is the compression effort of the runs that flushes write,
	// which merges replace by parts of Part.Level.
	FlushLevel part.Level
	// OnPartRetire, when set, is called with the CacheID of each committed
	// part retired by compaction, retention, or store close.
	OnPartRetire func(cacheID uint64)
	// IngestBudget coordinates buffered, unwritten, in-flight, and spare
	// ingest memory across stores under a shared mem.BytePool. Nil keeps
	// per-store BufferBytes enforcement only.
	IngestBudget *IngestBudget
	// StoreID identifies this store (typically the index name) for
	// IngestBudget diagnostics and spill logs.
	StoreID string
	// MinPendingWALSeq, when set, returns the lowest WAL sequence number
	// durable in the shared WAL for this store that has not yet finished
	// AppendRowsWithSeq / AppendBatchWithSeq (0 if none).
	MinPendingWALSeq func() uint64
	// IsPendingWALSeq, when set, reports whether a specific WAL sequence number
	// for this store is still in flight between WAL commit and shard append.
	IsPendingWALSeq func(seq uint64) bool
	// OnWALSeqBuffered, when set, is invoked under the append shard lock once
	// the final piece of a WAL sequence has been buffered into the shard so the
	// transition from pending-in-WAL to buffered-in-store is atomic with flush take.
	OnWALSeqBuffered func(seq uint64)
	// MaxColumns bounds the physical columns per batch (256..65536; zero uses
	// shred.DefaultMaxColumns). Fields beyond it spill into _rest.
	MaxColumns int
	// FoldIndexedAttributes folds flattened numbered-array paths into
	// KindVariant arrays on ingest.
	FoldIndexedAttributes bool
	// Logger receives operational warnings (such as _rest column spill).
	// Nil falls back to slog.Default().
	Logger *slog.Logger
	// LedgerRetention controls how long committed LoadLedgerEntry records are
	// retained across manifest rewrites (zero uses default 30 days).
	LedgerRetention time.Duration
	// PartPool optionally bounds open local part FDs and active mmap mappings
	// across all stores of a server.
	PartPool *PartPool
}

const (
	defaultStoreBlockRows = 16384
	defaultFlushBytes     = 128 << 20
	defaultMergeFanIn     = 16
	defaultFlushInterval  = time.Second
	// mergedPartRows is the least a part of a merged run holds. Range merges
	// that are narrower decode the blocks at their borders several times
	// over and scatter the rows over many files.
	mergedPartRows = 1 << 17
	// maxMergedPartRows caps the target rows of one merged part when a run is
	// large enough that boundary blocks remain a small fraction of each range.
	maxMergedPartRows = 1 << 24
	maxMergeRanges    = 1024
	// Keep the historical fan-in target independent of byte admission.
	mergeBlocksPerCore = 128
	mergeBlockBytes    = 8 << 20
	// unknownMemoryPerCore stands in for the memory of a machine that does
	// not tell it.
	unknownMemoryPerCore = 2 << 30
	// DefaultMergeBacklog lets a burst of rows be written before merges stop
	// yielding to flushes and bounds the runs that queries then meet.
	DefaultMergeBacklog = 64
	defaultMergeBacklog = DefaultMergeBacklog
)

// FlushPolicy configures live-reloadable ingest flush thresholds, per-store
// buffer ceilings, and Tier-0 part-cutting bounds for a Store.
type FlushPolicy struct {
	// FlushInterval is the longest buffered rows wait before a timed flush.
	// Zero selects defaultFlushInterval (1s); negative disables timed flushes.
	FlushInterval time.Duration
	// FlushBytes triggers an asynchronous flush once buffered input reaches
	// this threshold (clamped to effective BufferBytes). Zero follows effective
	// BufferBytes while keeping defaultFlushBytes (128 MiB) as shred TargetBytes.
	FlushBytes int64
	// BufferBytes caps buffered input bytes per store before Append applies
	// room backpressure (always clamped to IngestBudget headroom). Zero derives
	// 8 * FlushBytes (1 GiB at default FlushBytes = 128 MiB).
	BufferBytes int64
	// FlushPartMinRows sets the minimum rows per Tier-0 part in cutRun.
	// Zero uses runPartBlocks * BlockRows (65,536 at default BlockRows).
	FlushPartMinRows int
	// FlushMaxParts caps the maximum Tier-0 parts cut from one flushed
	// partition run in cutRun. Zero uses 4 * GOMAXPROCS.
	FlushMaxParts int
}

// Store keeps a table in a directory, takes documents into buffers that
// flushes turn into sorted runs, and merges runs in the background so that
// queries meet few of them.
type Store struct {
	ingest ingestCounters
	dir    *Dir
	opts   StoreOptions
	// noWordIndex mirrors opts.Part.NoWordIndex and can be updated atomically
	// via SetWordIndex without racing with concurrent flushes, loads, or merges.
	noWordIndex atomic.Bool
	// writes counts, by tier, what the writes of parts held since the
	// store opened.
	writes [maxCountedTier + 1]tierCounts

	wake       chan struct{}
	done       chan struct{}
	stopped    chan struct{}
	cores      chan struct{}
	workerPool *MergeWorkerPool
	mergeCtx   context.Context
	stopMerges context.CancelFunc

	// dropping serializes partition changes and closing the directory.
	// merges counts the merges under way
	// for the merger to wait for when it stops.
	dropping sync.Mutex
	merges   sync.WaitGroup

	// shards are the buffers Append fills, allocated lazily up to maxShards
	// as concurrency demands, each behind its own lock.
	maxShards int
	shardsMu  sync.Mutex // guards growing shards; lock order: takeMu -> shardsMu -> sh.mu
	shards    atomic.Pointer[shardTable]
	next      atomic.Uint32
	flushing  chan struct{}
	// appending is held shared by every call of Append while it runs.
	appending sync.RWMutex
	// flushWrites counts the flushes of the buffers that are writing, and
	// due the runs in the table that merges are to take.
	flushWrites    atomic.Int32
	due            atomic.Int64
	committedParts atomic.Int64
	scheduled      atomic.Int64 // eligible tiered runs, before admission boosts
	// full asks the flusher to write buffers that hold their budget or were
	// selected by shared IngestBudget pressure. roomCh broadcasts to callers
	// waiting for room when buffers are taken, a flush ends, or the store
	// closes; flushErr is the error of the first flush whose rows are not
	// durable.
	full             chan struct{}
	flushCfgCh       chan struct{}
	pressureFlush    atomic.Bool
	flushInterval    atomic.Int64 // nanoseconds; < 0 disables timed flushes
	rawFlushBytes    atomic.Int64 // 0 tracks effective buffer; > 0 explicit flush trigger
	rawBufferBytes   atomic.Int64 // resolved positive buffer cap before IngestBudget clamp
	rawTotalBytes    atomic.Int64 // resolved flushSlots * rawBufferBytes before IngestBudget clamp
	rawFlushTrigger  atomic.Int64 // resolved positive flush trigger (<= rawBufferBytes) before IngestBudget clamp
	flushPartMinRows atomic.Int64 // 0 uses runPartBlocks * BlockRows
	flushMaxParts    atomic.Int64 // 0 uses 4 * GOMAXPROCS
	roomMu           sync.Mutex
	roomCh           chan struct{}
	flushErr         error
	// A panic in the in-place sort can leave different columns in
	// different row orders. Never read or retry that batch as intact.
	sortErr atomic.Pointer[error]
	// spare holds the batches of written buffers for the buffers to take
	// again, and cut those that the blocks of a part are gathered into.
	spare, cut spareBatches
	// Two flushes of the buffers write at once, one sorting and encoding
	// while the other waits for the disk; slots holds their turns, and
	// launched counts those the flusher started. takeMu orders them: each
	// takes the batches of the buffers and of unwritten, those that failed
	// flushes left for the next one, under it and gets the next number.
	// buffered counts the input bytes in the buffers and in unwritten, and
	// inflight those that flushes write.
	slots              chan struct{}
	flushSlots         int
	launched           atomic.Int32
	loopFlushes        sync.WaitGroup
	takeMu             sync.Mutex
	flushSeq           uint64
	reading            []*flushRecord // taken batches not yet published as disk parts, under takeMu
	unwritten          []*shred.Batch
	unwrittenBytes     int64
	unwrittenReserved  int64
	unwrittenSeqs      []uint64
	unwrittenWALSeqs   []uint64
	unwrittenMinWALSeq uint64
	unwrittenMaxWALSeq uint64
	committedMaxWALSeq uint64
	buffered           atomic.Int64
	inflight           atomic.Int64
	uncommittedRows    atomic.Int64
	uncommittedBytes   atomic.Int64
	// pending holds the flushes, by number, from the first whose rows are
	// not durable yet; pendingMu guards it and ended tells of a flush that
	// ended.
	pendingMu sync.Mutex
	ended     *sync.Cond
	pending   []*flushRecord

	// appended counts the calls of Append that buffered rows, and written
	// is the count that the flushes up to the last one durable together
	// with all before it found: while the two are equal a Sync has nothing
	// to wait for.
	appended, written atomic.Uint64

	// Callers of Sync share flushes: one flush runs at a time, and all who
	// asked while it ran are served by the next. syncBegun and syncEnded
	// count the flushes begun and ended, syncErr is the result of the last.
	syncMu               sync.Mutex
	synced               *sync.Cond
	syncing              bool
	syncBegun, syncEnded uint64
	syncErr              error

	// loads counts the calls of Load under way, which Close waits for.
	loads sync.WaitGroup

	// closed is set when Close begins; closing runs it once. closingCh is
	// closed as soon as Close begins so blocked AppendRowsContext callers
	// unblock immediately instead of stalling Close.
	closed          atomic.Bool
	closingCh       chan struct{}
	closeNotifyOnce sync.Once
	closing         sync.Once
	closeErr        error

	mu   sync.Mutex
	idle *sync.Cond
	// kicks counts requests to look for merges and seen the requests the
	// merger has answered by finding nothing left to do.
	kicks, seen uint64
	compact     bool
	err         error
	// over is set when the merger has stopped for good.
	over bool
	// busy holds the runs that the merges under way read, with the
	// partition of each; runningByPart tracks active merge jobs per partition,
	// running is the total active jobs, and activeJobs mirrors running for
	// lock-free range sizing in mergeRuns.
	busy          map[uint64]int64
	runningByPart map[int64]int
	running       int
	activeJobs    atomic.Int32
	// arrived holds, by partition, when rows were last flushed to it.
	arrived map[int64]int64
	// openedAt and startupQuiet defer automatic background merges (both tiered
	// and whole-partition) on pre-existing partitions for closedQuiet after
	// OpenStore so cold restarts do not contend with immediate queries.
	openedAt     int64
	startupQuiet map[int64]bool
	// coldQuietSince tracks first observation time for cold partitions that
	// had pre-existing deltas on startup (when arrived[p] == 0).
	coldQuietSince    map[int64]int64
	removedEvents     atomic.Uint64
	removedPartitions atomic.Uint64
	removedBytes      atomic.Int64
	// heldPartition selects the partitions a removal has reserved under
	// dropping. The merger skips them until the removal ends.
	heldPartition func(int64) bool
	// blocked keeps a panic or an oversized merge from retrying in a loop.
	// Retention or a partition replacement can remove them.
	blocked map[int64]blockedMerge
	// rewriteWaiter registers this store on MergeBudget when lone flushed-run
	// rewrites wait for a concurrency slot.
	rewriteWaiter rewriteWaiter
	// Cumulative range-scoped cold compaction telemetry.
	coldCompactions  atomic.Int64
	coldPartsSkipped atomic.Int64
	coldBytesRead    atomic.Int64
}

type blockedMerge struct {
	run uint64
	err error
}

// recoverWrite turns a panic into a write failure before the caller decides
// whether to publish a run, retry a flush or release a merge's inputs.
func recoverWrite(err *error) {
	if v := recover(); v != nil {
		*err = reportWritePanic(v)
	}
}

func reportWritePanic(v any) *panicerr.Error {
	p := panicerr.New(v)
	panicerr.Report(nil, "storage write panicked", p)
	return p
}

// OpenStore opens the table stored in path and starts its merger.
func OpenStore(path string, opts StoreOptions) (*Store, error) {
	origFlushBytes := int64(opts.FlushBytes)
	origBufferBytes := int64(opts.BufferBytes)
	if opts.BlockRows <= 0 || opts.BlockRows > shred.MaxRows {
		opts.BlockRows = defaultStoreBlockRows
	}
	if opts.MaxColumns <= 0 {
		opts.MaxColumns = shred.DefaultMaxColumns
	}
	if opts.FlushBytes <= 0 {
		opts.FlushBytes = defaultFlushBytes
	}
	if opts.BufferBytes <= 0 {
		opts.BufferBytes = 8 * opts.FlushBytes
	}
	if opts.MergeFanIn == 0 {
		opts.MergeFanIn = defaultMergeFanIn
	}
	if opts.FlushInterval == 0 {
		opts.FlushInterval = defaultFlushInterval
	}
	if opts.MergeMemory < 0 {
		return nil, errors.New("colstore: negative merge memory")
	}
	opts.MergeBudget = opts.MergeMemoryBudget()
	if opts.MergeBlocks <= 0 {
		opts.MergeBlocks = mergeBlocksPerCore * runtime.GOMAXPROCS(0)
	}
	if opts.MergeBacklog == 0 {
		opts.MergeBacklog = defaultMergeBacklog
	}
	opts.Part.Ordered, opts.Part.SortKey = true, opts.SortKey
	// The writers of the store's parts remember the columns they found not
	// worth sharing; those of another store do not see it.
	opts.Part.Skips = new(part.ShareSkips)
	// The time fields are times, which free-text search does not split
	// into words.
	opts.Part.NoWords = opts.TimeFields
	if opts.TimeField != "" {
		opts.Part.NoWords = append([]string{opts.TimeField}, opts.TimeFields...)
	}
	dir, err := OpenDirWithOptions(path, DirOptions{
		ColdDir:          opts.ColdDir,
		ColdOnMissing:    opts.ColdOnMissing,
		Mode:             opts.Mode,
		IndexName:        opts.StoreID,
		ObjStore:         opts.ObjStore,
		ObjPrefix:        opts.ObjPrefix,
		S3Manifest:       opts.S3Manifest,
		OpenRemoteSource: opts.OpenRemoteSource,
		WarmCache:        opts.WarmCache,
		StagingMaxBytes:  opts.StagingMaxBytes,
		UploadPool:       opts.UploadPool,
		UploadFile:       opts.UploadFile,
		LedgerRetention:  opts.LedgerRetention,
		PartPool:         opts.PartPool,
		Logger:           opts.Logger,
	})
	if err != nil {
		return nil, err
	}
	if opts.OnPartRetire != nil {
		dir.SetOnRetire(opts.OnPartRetire)
	}
	cores := opts.MergeWorkers
	if opts.MergeWorkerPool != nil {
		cores = opts.MergeWorkerPool.Channel()
	}
	if cores == nil {
		cores = make(chan struct{}, runtime.GOMAXPROCS(0))
	}
	s := &Store{
		dir: dir, opts: opts,
		wake: make(chan struct{}, 1), done: make(chan struct{}), stopped: make(chan struct{}),
		cores:              cores,
		workerPool:         opts.MergeWorkerPool,
		maxShards:          max(1, runtime.GOMAXPROCS(0)),
		roomCh:             make(chan struct{}),
		closingCh:          make(chan struct{}),
		committedMaxWALSeq: dir.MaxCommittedWALSeq(),
	}
	s.noWordIndex.Store(opts.Part.NoWordIndex)
	s.mergeCtx, s.stopMerges = context.WithCancel(context.Background())
	dir.SetOnFence(func(err error) {
		s.stopMerges()
		s.mu.Lock()
		if s.err == nil {
			s.err = err
		}
		s.idle.Broadcast()
		s.mu.Unlock()
		s.roomMu.Lock()
		close(s.roomCh)
		s.roomCh = make(chan struct{})
		s.roomMu.Unlock()
	})
	dir.SetOnDrain(s.countRuns)
	s.rewriteWaiter.wake = s.kick
	s.idle = sync.NewCond(&s.mu)
	s.busy = map[uint64]int64{}
	s.runningByPart = map[int64]int{}
	s.arrived = map[int64]int64{}
	s.startupQuiet = map[int64]bool{}
	s.countRuns()
	// Seed existing partitions with the startup timestamp so a cold restart
	// observes the closedQuiet grace window before starting automatic tiered or
	// whole-partition background compactions; new flushes and Compact() bypass it.
	if s.opts.Partition > 0 {
		snap := s.Table().Snapshot()
		if len(snap.Parts()) > 0 {
			now := timeNow().UnixNano()
			s.openedAt = now
			for _, h := range snap.Parts() {
				s.arrived[h.Partition] = now
				s.startupQuiet[h.Partition] = true
			}
		}
		snap.Release()
	}
	s.synced = sync.NewCond(&s.syncMu)
	s.ended = sync.NewCond(&s.pendingMu)
	s.flushSlots = defaultFlushSlots()
	s.slots = make(chan struct{}, s.flushSlots)
	s.full = make(chan struct{}, 1)
	s.flushCfgCh = make(chan struct{}, 1)
	s.applyFlushPolicy(FlushPolicy{
		FlushInterval:    opts.FlushInterval,
		FlushBytes:       origFlushBytes,
		BufferBytes:      origBufferBytes,
		FlushPartMinRows: opts.FlushPartMinRows,
		FlushMaxParts:    opts.FlushMaxParts,
	})
	s.flushing = make(chan struct{})
	go s.mergeLoop()
	go s.flushLoop()
	if opts.Mode != StorageModeS3Primary {
		s.kick()
	}

	return s, nil
}

// Table returns the table of live parts.
func (s *Store) Table() *Table { return s.dir.Table() }

// MaxColumns returns the configured per-batch column limit of this store.
func (s *Store) MaxColumns() int {
	if s.opts.MaxColumns > 0 {
		return s.opts.MaxColumns
	}

	return shred.DefaultMaxColumns
}

func (s *Store) logger() *slog.Logger {
	if s.opts.Logger != nil {
		return s.opts.Logger
	}

	return slog.Default()
}

// DirPath returns the store's primary (hot) directory path.
func (s *Store) DirPath() string { return s.dir.Path() }

// ColdDirPath returns the store's optional cold local directory path.
func (s *Store) ColdDirPath() string { return s.dir.ColdPath() }

// ColdUnavailable reports whether cold parts were set aside at startup.
func (s *Store) ColdUnavailable() bool { return s.dir.ColdUnavailable() }

// HasDamagedParts reports whether any live part failed to read at runtime.
func (s *Store) HasDamagedParts() bool { return s.dir.HasDamagedParts() }

// DamagedPartCount returns how many live parts failed to read at runtime.
func (s *Store) DamagedPartCount() int { return s.dir.DamagedPartCount() }

// Mode returns the configured storage mode of this store.
func (s *Store) Mode() StorageMode { return s.dir.Mode() }

// StagingBacklogBytes returns local NVMe staging bytes awaiting S3 drain in s3_primary mode.
func (s *Store) StagingBacklogBytes() int64 { return s.dir.StagingBacklogBytes() }

// StagingFull reports whether local NVMe outage staging hit staging_max_bytes.
func (s *Store) StagingFull() bool { return s.dir.StagingFull() }

// DrainStagingOnce synchronously drains queued s3_primary staged files FIFO.
func (s *Store) DrainStagingOnce(ctx context.Context) error { return s.dir.DrainStagingOnce(ctx) }

// WALWatermarkSeq returns the highest contiguous WAL sequence number committed
// in LXMF v1 for this store.
func (s *Store) WALWatermarkSeq() uint64 { return s.dir.WALWatermarkSeq() }

// IsWALSeqCommitted reports whether seq is already durably materialized in this
// store's committed parts.
func (s *Store) IsWALSeqCommitted(seq uint64) bool { return s.dir.IsWALSeqCommitted(seq) }

// MaxCommittedWALSeq returns the highest WAL sequence number committed in this
// store, including any sparse out-of-order entries above WALWatermarkSeq.
func (s *Store) MaxCommittedWALSeq() uint64 { return s.dir.MaxCommittedWALSeq() }

// MinUncommittedWALSeq returns the lowest WAL sequence number currently
// buffered, unwritten, or in-flight in a flush on this store (0 if none).
func (s *Store) MinUncommittedWALSeq() uint64 {
	s.takeMu.Lock()
	defer s.takeMu.Unlock()
	return s.minUncommittedWALSeqLocked(nil)
}

func minPosSeq(a, b uint64) uint64 {
	if a == 0 {
		return b
	}
	if b == 0 {
		return a
	}
	return min(a, b)
}

func (s *Store) minUncommittedWALSeqLocked(exclude *flushRecord) uint64 {
	best := s.unwrittenMinWALSeq
	for _, r := range s.reading {
		if r != exclude && r.minWALSeq > 0 {
			best = minPosSeq(best, r.minWALSeq)
		}
	}
	for _, sh := range s.loadShards() {
		sh.mu.Lock()
		if sh.minWALSeq > 0 {
			best = minPosSeq(best, sh.minWALSeq)
		}
		sh.mu.Unlock()
	}
	return best
}

func (s *Store) hasUncommittedWALSeqLocked(seq uint64, exclude *flushRecord) bool {
	if s.unwrittenMinWALSeq > 0 && seq >= s.unwrittenMinWALSeq && seq <= s.unwrittenMaxWALSeq {
		if slices.Contains(s.unwrittenWALSeqs, seq) {
			return true
		}
	}
	for _, r := range s.reading {
		if r != exclude && r.minWALSeq > 0 && seq >= r.minWALSeq && seq <= r.maxWALSeq {
			if slices.Contains(r.walSeqs, seq) {
				return true
			}
		}
	}
	for _, sh := range s.loadShards() {
		sh.mu.Lock()
		hit := sh.minWALSeq > 0 && seq >= sh.minWALSeq && seq <= sh.maxWALSeq && slices.Contains(sh.walSeqs, seq)
		sh.mu.Unlock()
		if hit {
			return true
		}
	}
	return false
}

// S3Manifest returns the configured S3 LXMF v1 manifest store, or nil.
func (s *Store) S3Manifest() *manifest.S3Store { return s.dir.S3Manifest() }

// ObjStore returns the configured object store, or nil.
func (s *Store) ObjStore() objstore.Store { return s.dir.ObjStore() }

// PartitionSpan returns the partition width configured on this store.
func (s *Store) PartitionSpan() time.Duration { return s.opts.Partition }

// SetWordIndex controls whether subsequent merges and loads build word lists
// for parts of this store. Existing parts continue to be read alike; call
// Compact to rewrite existing single-run partitions to match.
func (s *Store) SetWordIndex(on bool) {
	s.noWordIndex.Store(!on)
}

// WordIndex reports whether subsequent merges and loads build word lists.
func (s *Store) WordIndex() bool {
	return !s.noWordIndex.Load()
}

func (s *Store) partOptions() part.Options {
	opts := s.opts.Part
	opts.NoWordIndex = s.noWordIndex.Load()

	return opts
}

// MissingColdParts returns the LocationLocalCold manifest entries set aside at startup.
func (s *Store) MissingColdParts() []manifest.PartEntry { return s.dir.MissingColdParts() }

// Lost is Dir.Lost for the store's directory.
func (s *Store) Lost() []string { return s.dir.Lost() }

// Fenced reports whether this store's writer has been fenced by a higher
// manifest WriterEpoch.
func (s *Store) Fenced() bool {
	return s.dir.Fenced()
}

// Fence marks this store's directory fenced by err (wrapping manifest.ErrFenced),
// immediately halting background flush and merge loops.
func (s *Store) Fence(err error) {
	s.dir.Fence(err)
}

// WriteFailed reports a failed flush awaiting retry or a manifest that
// can no longer accept writes.
func (s *Store) WriteFailed() bool {
	s.roomMu.Lock()
	defer s.roomMu.Unlock()
	failure := s.dir.failed.Load()

	return s.flushErr != nil || (failure != nil && errors.Is(*failure, ErrFailed))
}

func (s *Store) mergePolicy() MergePolicy {
	var c MergePolicy
	if b := s.opts.MergeBudget; b != nil {
		c = b.Policy()
	}
	if c.FanIn == 0 {
		c.FanIn = s.opts.MergeFanIn
	}
	if c.Backlog == 0 {
		c.Backlog = s.opts.MergeBacklog
	}
	return c
}

// RefreshMerges re-evaluates merge debt and clears ErrMergeMemory blocks after
// a live compaction policy or memory limit update.
func (s *Store) RefreshMerges() {
	s.mu.Lock()
	for p, f := range s.blocked {
		if errors.Is(f.err, ErrMergeMemory) {
			delete(s.blocked, p)
		}
	}
	s.mu.Unlock()
	s.countRuns()
	s.kick()
}

// ScheduledRuns returns the number of committed runs currently eligible for
// immediate tiered merging (excluding runs waiting for quiet whole passes).
func (s *Store) ScheduledRuns() int {
	return int(s.scheduled.Load())
}

// MergesBehind reports whether schedulable tiered runs have reached the
// backlog threshold at which flushes coalesce writes and merges take full boost.
func (s *Store) MergesBehind() bool {
	backlog := s.mergePolicy().Backlog
	return backlog > 0 && s.ScheduledRuns() >= backlog
}

// RunsDue counts committed runs due for merge, including active inputs
// until their replacements commit.
func (s *Store) RunsDue() int {
	return int(s.due.Load())
}

// CommittedParts excludes buffered rows and outputs awaiting publication.
func (s *Store) CommittedParts() int { return int(s.committedParts.Load()) }

// MergePressure returns a [0, 1] backlog pressure fraction ramping smoothly
// from half of MergeBacklog up to MergeBacklog based on schedulable tiered runs.
func (s *Store) MergePressure() float64 {
	return MergePressureFor(s.ScheduledRuns(), s.mergePolicy().Backlog)
}

// MergePressureFor maps schedulable run debt against backlog into [0, 1],
// starting at half of backlog and saturating at backlog.
func MergePressureFor(scheduled, backlog int) float64 {
	if backlog <= 0 {
		return 0
	}
	start := max(1, backlog/2)
	if scheduled < start {
		return 0
	}
	if scheduled >= backlog {
		return 1
	}
	return float64(scheduled-start+1) / float64(backlog-start+1)
}

// HasMergeBacklog reports whether schedulable tiered merge runs have reached
// half of MergeBacklog, signaling adaptive merge worker boost under contention.
func (s *Store) HasMergeBacklog() bool {
	return s.MergePressure() > 0
}

// IsCompacting reports whether an explicit Compact() request is active.
func (s *Store) IsCompacting() bool {
	s.mu.Lock()
	c := s.compact
	s.mu.Unlock()
	return c
}

// Written is Dir.Written for the store's directory.
func (s *Store) Written() (flushed, merged int64) { return s.dir.Written() }

// ReleasePages is Dir.ReleasePages for the store's directory.
func (s *Store) ReleasePages() { s.dir.ReleasePages() }

// Close writes what Append buffered, stops the merger and closes the
// directory. Rows of an Append that returned nil are written, and from then
// on the store returns ErrClosed. Merges under way give up their output and
// leave their runs as they were. Closing again returns what the first Close
// returned.
func (s *Store) Close() error { return s.close(false) }

// Delete fences writers and manifest changes while detach removes this
// store from its catalog. A failed detach leaves the store usable. On
// success it drains all users of the old path without flushing doomed rows.
// The caller owns the store and must exclude concurrent Close calls.
func (s *Store) Delete(detach func() error) (events uint64, bytes int64, err error) {
	s.dropping.Lock()
	s.appending.Lock()
	s.dir.mu.Lock()
	if s.closed.Load() {
		err = ErrClosed
	} else if err = detach(); err == nil {
		s.closed.Store(true)
		s.dir.failed.Store(&ErrClosed)
		snap, buffered := s.StatsSnapshot()
		events = buffered.Rows
		for _, h := range snap.Parts() {
			events += h.MetaRows()
			bytes += int64(h.MetaSize())
		}
		snap.Release()
	}
	s.dir.mu.Unlock()
	s.appending.Unlock()
	s.dropping.Unlock()
	if err != nil {
		return 0, 0, err
	}
	return events, bytes, s.close(true)
}

func (s *Store) close(discard bool) error {
	s.closing.Do(func() {
		s.closed.Store(true)
		defer func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.publishDebt(0, 0)
		}()
		s.closeNotifyOnce.Do(func() { close(s.closingCh) })
		s.broadcastRoom()
		s.stopMerges()
		s.appending.Lock()
		//nolint:staticcheck // The lock is taken only to wait for the calls of Append under way.
		s.appending.Unlock()
		s.loads.Wait()
		close(s.done)
		<-s.flushing
		if discard {
			// A manual Sync runs outside the flusher. No new Sync can
			// start after closed is set.
			s.syncMu.Lock()
			for s.syncing {
				s.synced.Wait()
			}
			s.syncMu.Unlock()
			<-s.stopped
			s.releaseAllBuffers()
			s.closeErr = s.dir.Close()
			return
		}
		syncErr := s.flush(0)
		if syncErr != nil {
			var dropped int
			s.takeMu.Lock()
			for _, b := range s.unwritten {
				dropped += b.Rows
			}
			s.takeMu.Unlock()
			syncErr = fmt.Errorf("dropped %d buffered events on close: %w", dropped, syncErr)
		}
		<-s.stopped
		s.releaseAllBuffers()
		s.mu.Lock()
		err := s.mergeError()
		s.mu.Unlock()
		s.dropping.Lock()
		s.closeErr = errors.Join(syncErr, err, s.dir.Close())
		s.dropping.Unlock()
	})

	return s.closeErr
}

// releaseAllBuffers unwinds any buffered, unwritten, spare, or cut batch
// reservations held in IngestBudget when the store closes or is deleted.
func (s *Store) releaseAllBuffers() {
	var release int64
	s.takeMu.Lock()
	release += s.unwrittenReserved
	s.unwrittenReserved = 0
	s.unwrittenBytes = 0
	for i, b := range s.unwritten {
		shred.Put(b)
		s.unwritten[i] = nil
	}
	s.unwritten = nil
	s.unwrittenSeqs = nil
	s.unwrittenWALSeqs = nil
	s.unwrittenMinWALSeq = 0
	s.unwrittenMaxWALSeq = 0
	for _, sh := range s.loadShards() {
		sh.mu.Lock()
		release += sh.reserved
		sh.reserved = 0
		sh.buffered = 0
		sh.since = time.Time{}
		sh.minWALSeq = 0
		sh.maxWALSeq = 0
		sh.walSeqs = nil
		if sh.batch != nil {
			shred.Put(sh.batch)
			sh.batch = nil
		}
		sh.mu.Unlock()
	}
	s.takeMu.Unlock()
	s.buffered.Store(0)
	s.uncommittedRows.Store(0)
	s.uncommittedBytes.Store(0)
	s.opts.IngestBudget.Release(release)
	s.spare.discard(s.opts.IngestBudget)
	s.cut.discard(s.opts.IngestBudget)
}

type shardTable struct {
	list []*appendShard
}

// appendShard is one buffer of Append; since is when its oldest unwritten
// row arrived, and sizes what the columns of the last batch written from it
// held, for the next to reserve.
type appendShard struct {
	mu        sync.Mutex
	batch     *shred.Batch
	buffered  int   // input bytes in batch
	reserved  int64 // bytes reserved in IngestBudget for this shard's buffered rows
	since     time.Time
	errs      []shred.LineError
	sizes     []shred.ColumnSize
	view      batchView
	events    EventRange
	minWALSeq uint64
	maxWALSeq uint64
	walSeqs   []uint64
}

func (s *Store) loadShards() []*appendShard {
	if tbl := s.shards.Load(); tbl != nil {
		return tbl.list
	}
	return nil
}

func (s *Store) acquireShard() *appendShard {
	if tbl := s.shards.Load(); tbl != nil {
		for _, sh := range tbl.list {
			if sh.mu.TryLock() {
				return sh
			}
		}
		if len(tbl.list) >= s.maxShards {
			sh := tbl.list[int(s.next.Add(1))%len(tbl.list)]
			sh.mu.Lock()
			return sh
		}
	}
	return s.acquireShardSlow()
}

//go:noinline
func (s *Store) acquireShardSlow() *appendShard {
	s.shardsMu.Lock()
	tbl := s.shards.Load()
	var cur []*appendShard
	if tbl != nil {
		cur = tbl.list
		for _, sh := range cur {
			if sh.mu.TryLock() {
				s.shardsMu.Unlock()
				return sh
			}
		}
	}
	if len(cur) < s.maxShards {
		sh := &appendShard{}
		sh.mu.Lock()
		next := make([]*appendShard, len(cur)+1)
		copy(next, cur)
		next[len(cur)] = sh
		s.shards.Store(&shardTable{list: next})
		s.shardsMu.Unlock()
		return sh
	}
	s.shardsMu.Unlock()
	sh := cur[int(s.next.Add(1))%len(cur)]
	sh.mu.Lock()
	return sh
}

// appendPiece is the most input Append shreds before it looks at the
// budget of the buffers again.
const appendPiece = 4 << 20

// Append buffers the documents of lines, one per line, and returns the
// number of lines that are not JSON objects; AppendRows says when the rows
// become durable.
func (s *Store) Append(lines []byte) (rejected int64, err error) {
	return s.AppendAt(lines, 0)
}

// AppendAt is Append for lines that arrived at the time at, in unix
// nanoseconds, which becomes the time of every row that carries none.
func (s *Store) AppendAt(lines []byte, at int64) (rejected int64, err error) {
	done, err := s.AppendRows(lines, at, Intake{})

	return done.Rejected, err
}

// Intake says what AppendRows does with the lines it does not keep as rows
// of their own.
type Intake struct {
	// Text keeps a line that is not a JSON object as a row holding its
	// text; without it such a line is rejected.
	Text bool
	// Since drops the rows of the partitions that end at or before it, in
	// unix nanoseconds: the rows that DropBefore(Since) would remove at
	// once. Zero keeps every row.
	Since int64
	// TrackExpired records the zero-based non-empty line indices of expired
	// rows in Appended.ExpiredLines so callers like ES bulk can report
	// per-item retention outcomes.
	TrackExpired bool
}

// Appended counts what AppendRows did with the lines of a call: Rows became
// rows, Rejected are not JSON objects and were not kept as text, and Expired
// were dropped for Intake.Since. Unprocessed counts nonblank lines that
// an error prevented the store from reading. ExpiredLines holds zero-based
// non-empty line indices when Intake.TrackExpired is true.
type Appended struct {
	Rows, Rejected, Expired, Unprocessed int64
	ExpiredLines                         []int
}

// FirstRow returns the lines starting at the first row a new store would
// keep and counts the lines skipped before it. It uses the same decoder and
// partition boundary as AppendRows so a rejected body needs no store.
func (o *StoreOptions) FirstRow(lines []byte, at int64, in Intake) ([]byte, Appended) {
	b := shred.Get(shred.Options{
		TimeField:             o.TimeField,
		TimeFields:            o.TimeFields,
		MaxColumns:            o.MaxColumns,
		FoldIndexedAttributes: o.FoldIndexedAttributes,
	})
	defer shred.Put(b)
	how := shred.Intake{Text: in.Text, Since: o.partitionStart(in.Since)}
	var skipped Appended
	var errs []shred.LineError
	lineIdx := 0
	for len(lines) > 0 {
		line, rest := shred.SplitLines(lines, 1)
		var expired int
		errs, expired = b.AddNDJSON(line, at, how, errs[:0])
		if b.Rows != 0 {
			break
		}
		if len(errs) > 0 || expired > 0 {
			if in.TrackExpired && expired > 0 {
				skipped.ExpiredLines = append(skipped.ExpiredLines, lineIdx)
			}
			lineIdx++
		}
		skipped.Rejected += int64(len(errs))
		skipped.Expired += int64(expired)
		lines = rest
	}

	return lines, skipped
}

// CountLiveRows counts how many row timestamps survive the partition cutoff
// implied by since and how many are expired.
func (o *StoreOptions) CountLiveRows(times []int64, since int64) (live, expired int64) {
	cutoff := o.partitionStart(since)
	if cutoff == 0 {
		return int64(len(times)), 0
	}
	for _, t := range times {
		if t < cutoff {
			expired++
		} else {
			live++
		}
	}
	return live, expired
}

// AppendBatch buffers the rows of a pre-shredded batch, dropping rows older
// than the partition cutoff implied by since. ReadSnapshot sees the rows on
// return. The caller retains ownership of src.
func (s *Store) AppendBatch(src *shred.Batch, since int64) (Appended, error) {
	return s.AppendBatchContext(context.Background(), src, since)
}

// AppendBatchContext is AppendBatch honoring ctx cancellation while waiting
// for buffer room or shared IngestBudget headroom.
func (s *Store) AppendBatchContext(ctx context.Context, src *shred.Batch, since int64) (done Appended, err error) {
	return s.AppendBatchWithSeq(ctx, src, since, 0)
}

// AppendBatchWithSeq is AppendBatchContext tagging buffered rows with walSeq
// so committed LXMF v1 manifests advance WALWatermarkSeq accurately.
func (s *Store) AppendBatchWithSeq(ctx context.Context, src *shred.Batch, since int64, walSeq uint64) (done Appended, err error) {
	if src == nil || src.Rows == 0 {
		return Appended{}, nil
	}
	rows := min(src.Rows, len(src.Times))
	if rows == 0 {
		return Appended{}, nil
	}
	cutoff := s.opts.partitionStart(since)
	pos := 0
	defer func() {
		if v := recover(); v != nil {
			err = panicerr.New(v)
			done.Unprocessed = countLiveRows(src.Times[pos:rows], cutoff)
		}
	}()
	s.appending.RLock()
	defer s.appending.RUnlock()
	if s.closed.Load() {
		done.Unprocessed = countLiveRows(src.Times[:rows], cutoff)
		return done, ErrClosed
	}
	if failure := s.sortErr.Load(); failure != nil {
		done.Unprocessed = countLiveRows(src.Times[:rows], cutoff)
		return done, *failure
	}
	totalBytes := effectiveBatchBytes(src)
	budget := s.opts.IngestBudget
	for pos < rows {
		if cutoff != 0 {
			for pos < rows && src.Times[pos] < cutoff {
				done.Expired++
				pos++
			}
			if pos >= rows {
				break
			}
		}
		room := s.room()
		if room <= 0 {
			if err := s.makeRoom(ctx); err != nil {
				done.Unprocessed = countLiveRows(src.Times[pos:rows], cutoff)
				return done, err
			}

			continue
		}
		maxPiece := int64(appendPiece)
		if budget != nil {
			if lim := budget.Limit(); lim > 0 {
				maxPiece = min(maxPiece, max(int64(1), lim/(int64(s.flushSlots)*ingestMemoryFactor)))
			}
		}
		limit := min(room, maxPiece)
		var end, pieceBytes int
		if pos == 0 && int64(totalBytes) <= limit {
			end = rows
			pieceBytes = totalBytes
		} else {
			avgRow := max(1, totalBytes/rows)
			takeRows := max(1, int(limit)/avgRow)
			end = min(rows, pos+takeRows)
			pieceBytes = max(1, int(int64(totalBytes)*int64(end-pos)/int64(rows)))
		}
		var cost int64
		if budget != nil {
			cost = estimateIngestBytes(pieceBytes)
			var stopCh <-chan struct{}
			if done.Rows == 0 && done.Expired == 0 {
				stopCh = s.closingCh
			}
			if err := budget.reserve(ctx, stopCh, s.opts.StoreID, cost); err != nil {
				done.Unprocessed = countLiveRows(src.Times[pos:rows], cutoff)
				return done, err
			}
		}
		taken := s.appendBatchPiece(src, pos, end, cutoff, pieceBytes, cost, walSeq, walSeq != 0 && end == rows)
		done.Rows += taken.Rows
		done.Expired += taken.Expired
		pos = end
		if pos < rows && s.flushDue() {
			s.askFlush()
		}
	}
	if done.Rows > 0 {
		if spilled := src.TakeRestSpilled(); spilled > 0 {
			s.recordRestSpill(spilled)
		}
	}
	if s.flushDue() {
		s.askFlush()
	}

	return done, nil
}

func countLiveRows(times []int64, cutoff int64) int64 {
	if cutoff == 0 {
		return int64(len(times))
	}
	var live int64
	for _, t := range times {
		if t >= cutoff {
			live++
		}
	}
	return live
}

func effectiveBatchBytes(src *shred.Batch) int {
	if src.Bytes > 0 {
		return src.Bytes
	}
	est := src.Rows * 16
	for _, c := range src.Columns() {
		if c.Count == 0 {
			continue
		}
		switch c.Kind {
		case vec.KindBool:
			est += len(c.Bools)
		case vec.KindInt:
			est += len(c.Ints) * 8
		case vec.KindFloat:
			est += len(c.Floats) * 8
		case vec.KindString, vec.KindVariant:
			est += int(c.DataEnd())
		}
	}
	return max(src.Rows, est)
}

func (s *Store) appendBatchPiece(src *shred.Batch, from, to int, cutoff int64, pieceBytes int, cost int64, walSeq uint64, finalWALPiece bool) Appended {
	sh := s.acquireShard()
	defer sh.mu.Unlock()
	if sh.batch == nil {
		sh.batch = s.spare.take(s.shredOptions(), s.opts.IngestBudget)
		sh.batch.Reserve(sh.sizes)
	}
	before, size := sh.batch.Rows, sh.batch.Bytes
	copied := false
	defer func() {
		if !copied {
			kept := shred.NewBatch(s.shredOptions())
			sh.batch.CopyRows(kept, 0, before)
			kept.UpdateTimeFolds()
			kept.Bytes = size
			sh.batch = kept
			s.opts.IngestBudget.Release(cost)
		}
	}()
	var expired int64
	if cutoff == 0 {
		src.CopyRows(sh.batch, from, to)
	} else {
		runStart := -1
		for i := from; i < to; i++ {
			if src.Times[i] < cutoff {
				if runStart >= 0 {
					src.CopyRows(sh.batch, runStart, i)
					runStart = -1
				}
				expired++
			} else if runStart < 0 {
				runStart = i
			}
		}
		if runStart >= 0 {
			src.CopyRows(sh.batch, runStart, to)
		}
	}
	copied = true
	added := int64(sh.batch.Rows - before)
	if added > 0 {
		if sh.batch.Bytes == size {
			sh.batch.Bytes += pieceBytes
		}
		bytesDelta := int64(sh.batch.Bytes - size)
		if sh.buffered == 0 {
			sh.since = time.Now()
		}
		sh.batch.UpdateTimeFolds()
		sh.events.addTimes(sh.batch.Times[before:])
		sh.events.Bytes = int64(sh.batch.Bytes)
		sh.buffered += pieceBytes
		sh.reserved += cost
		if walSeq != 0 {
			sh.recordWALSeq(walSeq)
		}
		s.uncommittedRows.Add(added)
		s.uncommittedBytes.Add(bytesDelta)
		s.buffered.Add(int64(pieceBytes))
		s.appended.Add(1)
	} else if cost > 0 {
		s.opts.IngestBudget.Release(cost)
	}
	if finalWALPiece && s.opts.OnWALSeqBuffered != nil {
		s.opts.OnWALSeqBuffered(walSeq)
	}

	return Appended{Rows: added, Expired: expired}
}

// AppendRows buffers the documents of lines, one per line, that arrived at
// the time at, in unix nanoseconds, which becomes the time of every row that
// carries none. ReadSnapshot sees the rows on return. Sync, the flush interval
// or a full buffer makes them durable. Concurrent calls are safe.
func (s *Store) AppendRows(lines []byte, at int64, in Intake) (done Appended, err error) {
	return s.AppendRowsContext(context.Background(), lines, at, in)
}

// AppendRowsContext is AppendRows honoring ctx cancellation while waiting for
// buffer room or shared IngestBudget headroom.
func (s *Store) AppendRowsContext(ctx context.Context, lines []byte, at int64, in Intake) (done Appended, err error) {
	return s.AppendRowsWithSeq(ctx, lines, at, in, 0)
}

// AppendRowsWithSeq is AppendRowsContext tagging buffered rows with walSeq so
// committed LXMF v1 manifests advance WALWatermarkSeq accurately.
func (s *Store) AppendRowsWithSeq(ctx context.Context, lines []byte, at int64, in Intake, walSeq uint64) (done Appended, err error) {
	// A single request can span several pieces. Only the interrupted
	// piece and the lines that follow it still need to be sent.
	defer func() {
		if v := recover(); v != nil {
			err = panicerr.New(v)
			done.Unprocessed = UnprocessedLines(lines)
		}
	}()
	// Close waits for the calls under way, so that it writes all the rows
	// of a call or refuses the call whole.
	s.appending.RLock()
	defer s.appending.RUnlock()
	if s.closed.Load() {
		done.Unprocessed = UnprocessedLines(lines)
		return done, ErrClosed
	}
	if failure := s.sortErr.Load(); failure != nil {
		done.Unprocessed = UnprocessedLines(lines)
		return done, *failure
	}
	how := shred.Intake{Text: in.Text, Since: s.opts.partitionStart(in.Since)}
	budget := s.opts.IngestBudget
	lineOffset := 0
	for len(lines) > 0 {
		// Full buffers, or rows that a failed flush left, are written
		// before more lines are taken, so that a caller told of a failure
		// can send all again.
		room := s.room()
		if room <= 0 {
			if err := s.makeRoom(ctx); err != nil {
				done.Unprocessed = UnprocessedLines(lines)
				return done, err
			}

			continue
		}
		maxPiece := int64(appendPiece)
		if budget != nil {
			if lim := budget.Limit(); lim > 0 {
				maxPiece = min(maxPiece, max(int64(1), lim/(int64(s.flushSlots)*ingestMemoryFactor)))
			}
		}
		piece := lines
		if at := int(min(room, maxPiece)); len(piece) > at {
			// The buffers take whole lines, so the cut moves to a line end.
			if nl := bytes.IndexByte(piece[at:], '\n'); nl >= 0 {
				piece = piece[:at+nl+1]
			}
		}
		var cost int64
		if budget != nil {
			cost = estimateIngestBytes(len(piece))
			var stopCh <-chan struct{}
			if done.Rows == 0 && done.Rejected == 0 && done.Expired == 0 {
				stopCh = s.closingCh
			}
			if err := budget.reserve(ctx, stopCh, s.opts.StoreID, cost); err != nil {
				done.Unprocessed = UnprocessedLines(lines)
				return done, err
			}
		}
		taken := s.appendPieceWithSeq(piece, at, how, in.TrackExpired, cost, walSeq, walSeq != 0 && len(piece) == len(lines))
		done.Rows += taken.Rows
		done.Rejected += taken.Rejected
		done.Expired += taken.Expired
		if in.TrackExpired {
			for _, idx := range taken.ExpiredLines {
				done.ExpiredLines = append(done.ExpiredLines, lineOffset+idx)
			}
			lineOffset += int(taken.Rows + taken.Rejected + taken.Expired)
		}
		lines = lines[len(piece):]
		if len(lines) > 0 && s.flushDue() {
			s.askFlush()
		}
	}
	// Full buffers are written by the flusher; the caller does not wait.
	if s.flushDue() {
		s.askFlush()
	}

	return done, nil
}

// partitionStart returns the start of the partition that holds t, or zero
// for a store that is not partitioned by time or for a zero t: the rows
// before it are those of the partitions that end at or before t.
func (o *StoreOptions) partitionStart(t int64) int64 {
	width := int64(o.Partition)
	if width <= 0 || t == 0 {
		return 0
	}
	start := t - t%width
	if t < 0 && t%width != 0 {
		start -= width
	}

	return start
}

// BufferedBytes returns the raw input bytes currently held in append shards
// and failed-flush retry buffers without locking shards.
func (s *Store) BufferedBytes() int64 { return s.buffered.Load() }

// UncommittedBytes returns accepted input bytes awaiting a committed flush
// (across append shards and in-flight flushes) without taking any locks.
func (s *Store) UncommittedBytes() int64 { return max(s.uncommittedBytes.Load(), 0) }

// ActiveMerges returns the number of merges currently executing without taking s.mu.
func (s *Store) ActiveMerges() int { return int(s.activeJobs.Load()) }

// StoreMetrics holds lock-free O(1) aggregate storage counters for Prometheus
// /metrics scrapes.
type StoreMetrics struct {
	Rows           uint64
	Bytes          int64
	LocalHotBytes  int64
	LocalColdBytes int64
	S3Bytes        int64
	Parts          int
	Merges         int
	RunsToMerge    int
	BufferedBytes  int64
	Ingested       IngestTotals
	Removed        RemovalTotals
}

// MetricsSnapshot returns aggregate storage metrics in O(1) time without
// acquiring s.mu, takeMu, or any appendShard.mu.
func (s *Store) MetricsSnapshot() StoreMetrics {
	sum := s.Table().Summary()
	uncommittedRows := max(s.uncommittedRows.Load(), 0)
	uncommittedBytes := max(s.uncommittedBytes.Load(), 0)
	return StoreMetrics{
		Rows:           sum.Rows + uint64(uncommittedRows),
		Bytes:          sum.Bytes,
		LocalHotBytes:  sum.LocalHotBytes,
		LocalColdBytes: sum.LocalColdBytes,
		S3Bytes:        sum.S3Bytes,
		Parts:          sum.Parts,
		Merges:         int(s.activeJobs.Load()),
		RunsToMerge:    int(s.due.Load()),
		BufferedBytes:  uncommittedBytes,
		Ingested:       s.Ingested(),
		Removed:        s.Removed(),
	}
}

// InFlightBytes returns the raw input bytes currently being sorted and written
// by active flushes.
func (s *Store) InFlightBytes() int64 { return s.inflight.Load() }

// SpareBytes returns the bytes currently reserved in IngestBudget for retained
// idle spare and cut batches on this store.
func (s *Store) SpareBytes() int64 { return s.spare.bytes.Load() + s.cut.bytes.Load() }

// AskFlush triggers an asynchronous flush of this store's buffered rows even
// when they are below the store's own BufferBytes threshold, used by shared
// IngestBudget pressure relief.
func (s *Store) AskFlush() {
	s.pressureFlush.Store(true)
	s.askFlush()
}

// DropSpareNow immediately drops retained idle spare and cut batches so Go's
// GC can reclaim their backing slabs without pinning them in sync.Pool, and
// returns the bytes released from IngestBudget.
func (s *Store) DropSpareNow() int64 {
	shred.ReleaseSlabs(0)
	return s.spare.discard(s.opts.IngestBudget) + s.cut.discard(s.opts.IngestBudget)
}

// askFlush has the flusher write the buffers that are full.
func (s *Store) askFlush() {
	select {
	case s.full <- struct{}{}:
	default:
	}
}

func (s *Store) broadcastRoom() {
	s.roomMu.Lock()
	close(s.roomCh)
	s.roomCh = make(chan struct{})
	s.roomMu.Unlock()
}

func (s *Store) applyFlushPolicy(p FlushPolicy) {
	interval := p.FlushInterval
	if interval == 0 {
		interval = defaultFlushInterval
	}
	var rawFlush int64
	if p.FlushBytes > 0 {
		rawFlush = p.FlushBytes
	}
	rawBuf := p.BufferBytes
	if rawBuf <= 0 {
		base := rawFlush
		if base <= 0 {
			base = defaultFlushBytes
		}
		if base > math.MaxInt64/8 {
			rawBuf = math.MaxInt64
		} else {
			rawBuf = 8 * base
		}
	}
	rawBuf = max(int64(1), rawBuf)
	slots := int64(s.flushSlots)
	rawTotal := int64(math.MaxInt64)
	if slots > 0 && rawBuf <= math.MaxInt64/slots {
		rawTotal = slots * rawBuf
	}
	rawTrigger := rawBuf
	if rawFlush > 0 && rawFlush < rawBuf {
		rawTrigger = rawFlush
	}
	minRows := max(0, p.FlushPartMinRows)
	maxParts := max(0, p.FlushMaxParts)

	s.flushInterval.Store(int64(interval))
	s.rawFlushBytes.Store(rawFlush)
	s.rawBufferBytes.Store(rawBuf)
	s.rawTotalBytes.Store(rawTotal)
	s.rawFlushTrigger.Store(rawTrigger)
	s.flushPartMinRows.Store(int64(minRows))
	s.flushMaxParts.Store(int64(maxParts))
}

// SetFlushPolicy updates flush interval, byte thresholds, and Tier-0 part
// cutting bounds at runtime, waking flushLoop and room waiters immediately.
func (s *Store) SetFlushPolicy(p FlushPolicy) {
	s.applyFlushPolicy(p)
	select {
	case s.flushCfgCh <- struct{}{}:
	default:
	}
	s.RefreshFlush()
}

// FlushPolicy returns the active flush sizing and part-cutting policy.
func (s *Store) FlushPolicy() FlushPolicy {
	return FlushPolicy{
		FlushInterval:    time.Duration(s.flushInterval.Load()),
		FlushBytes:       s.rawFlushBytes.Load(),
		BufferBytes:      s.rawBufferBytes.Load(),
		FlushPartMinRows: int(s.flushPartMinRows.Load()),
		FlushMaxParts:    int(s.flushMaxParts.Load()),
	}
}

// RefreshFlush wakes blocked room waiters and triggers an asynchronous flush
// if buffered input now meets the active flush threshold (for example after
// hot-reloading FlushPolicy or ingest.max_buffer_bytes).
func (s *Store) RefreshFlush() {
	s.broadcastRoom()
	if s.flushDue() {
		s.askFlush()
	}
}

// effectiveBufferLimits computes the deadlock-free per-store byte bounds:
//   - bufCap:   max buffered input bytes before room() reaches 0
//   - flushAt:  buffered input bytes that trigger a flush (1 <= flushAt <= bufCap)
//   - totalCap: max buffered + inflight input bytes (bufCap <= totalCap)
//
// Under a shared IngestBudget, bufCap leaves at least 2x headroom for an active
// buffer plus concurrent in-flight flush under ingestMemoryFactor, and totalCap
// never exceeds IngestBudget.Limit() / ingestMemoryFactor.
func (s *Store) effectiveBufferLimits() (bufCap, flushAt, totalCap int64) {
	bufCap = s.rawBufferBytes.Load()
	flushAt = s.rawFlushTrigger.Load()
	totalCap = s.rawTotalBytes.Load()
	if b := s.opts.IngestBudget; b != nil {
		if limit := b.Limit(); limit > 0 {
			bufCap = min(bufCap, max(int64(1), limit/(2*ingestMemoryFactor)))
			totalCap = max(bufCap, min(totalCap, max(int64(1), limit/ingestMemoryFactor)))
			flushAt = min(flushAt, bufCap)
		}
	}
	return bufCap, flushAt, totalCap
}

func (s *Store) effectiveBufferBytes() int64 {
	bufCap, _, _ := s.effectiveBufferLimits()
	return bufCap
}

func (s *Store) effectiveFlushBytes() int64 {
	_, flushAt, _ := s.effectiveBufferLimits()
	return flushAt
}

// room returns the input the buffers take before Append waits: up to their
// per-store buffer ceiling, and up to totalCap together with in-flight flushes.
func (s *Store) room() int64 {
	bufCap, _, totalCap := s.effectiveBufferLimits()
	buffered := s.buffered.Load()

	return min(bufCap-buffered, totalCap-buffered-s.inflight.Load())
}

// flushDue reports whether buffered input should be flushed: it reached the
// active flush threshold, or in-flight flushes left no room while at least half
// the buffer (or flushAt) is already accumulated.
func (s *Store) flushDue() bool {
	bufCap, flushAt, totalCap := s.effectiveBufferLimits()
	buffered := s.buffered.Load()
	if buffered >= flushAt {
		return true
	}
	if buffered <= 0 {
		return false
	}
	room := min(bufCap-buffered, totalCap-buffered-s.inflight.Load())
	return room <= 0 && buffered >= min(flushAt, bufCap/2)
}

// makeRoom waits until the flusher has taken the full buffers, which it
// does before it writes them, and until the runs being written leave room.
// Rows that a flush could not write fill the buffers until one can: no more
// are taken then, and the caller is told so that it can send its lines
// again.
func (s *Store) makeRoom(ctx context.Context) error {
	var (
		timer     *time.Timer
		timeoutCh <-chan time.Time
		start     time.Time
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	for {
		s.roomMu.Lock()
		if s.room() > 0 {
			s.roomMu.Unlock()
			if !start.IsZero() && s.opts.IngestBudget != nil {
				s.opts.IngestBudget.recordWait(time.Since(start))
			}
			return nil
		}
		if s.flushDue() {
			s.askFlush()
		}
		if s.flushErr != nil {
			err := s.flushErr
			s.roomMu.Unlock()
			return err
		}
		ch := s.roomCh
		s.roomMu.Unlock()

		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if start.IsZero() {
			start = time.Now()
		}
		if timer == nil {
			if b := s.opts.IngestBudget; b != nil {
				wt := b.WaitTimeout()
				if wt <= 0 {
					b.recordReject("buffer_full")
					return b.fullError(0)
				}
				timer = time.NewTimer(wt)
				timeoutCh = timer.C
			}
		}
		select {
		case <-ch:
		case <-ctxDone:
			if s.opts.IngestBudget != nil {
				s.opts.IngestBudget.recordWait(time.Since(start))
			}
			return ctx.Err()
		case <-timeoutCh:
			if b := s.opts.IngestBudget; b != nil {
				b.recordWait(time.Since(start))
				b.recordReject("buffer_full")
				return b.fullError(0)
			}
			return ErrIngestBufferFull
		}
	}
}

func (s *Store) appendPiece(lines []byte, at int64, in shred.Intake, cost int64) Appended {
	return s.appendPieceWithSeq(lines, at, in, false, cost, 0, false)
}

func (s *Store) appendPieceWithSeq(lines []byte, at int64, in shred.Intake, trackExpired bool, cost int64, walSeq uint64, finalWALPiece bool) Appended {
	sh := s.acquireShard()
	defer sh.mu.Unlock()
	if sh.batch == nil {
		sh.batch = s.spare.take(s.shredOptions(), s.opts.IngestBudget)
		sh.batch.Reserve(sh.sizes)
	}
	before, size := sh.batch.Rows, sh.batch.Bytes
	decoded := false
	defer func() {
		if !decoded {
			// A panic can leave columns at different rows. Only the prefix
			// acknowledged before this piece is safe to copy or reuse.
			kept := shred.NewBatch(s.shredOptions())
			sh.batch.CopyRows(kept, 0, before)
			kept.UpdateTimeFolds()
			kept.Bytes = size
			sh.batch = kept
			s.opts.IngestBudget.Release(cost)
		}
	}()
	var expired int
	var expiredLines []int
	if trackExpired {
		sh.errs, expired, expiredLines = sh.batch.AddNDJSONTrackExpired(lines, at, in, sh.errs[:0], nil)
	} else {
		sh.errs, expired = sh.batch.AddNDJSON(lines, at, in, sh.errs[:0])
	}
	decoded = true
	if spilled := sh.batch.TakeRestSpilled(); spilled > 0 {
		s.recordRestSpill(spilled)
	}
	if sh.buffered == 0 {
		sh.since = time.Now()
	}
	sh.batch.UpdateTimeFolds()
	sh.events.addTimes(sh.batch.Times[before:])
	sh.events.Bytes = int64(sh.batch.Bytes)
	sh.buffered += len(lines)
	added := int64(sh.batch.Rows - before)
	bytesDelta := int64(sh.batch.Bytes - size)
	if added > 0 {
		sh.reserved += cost
		if walSeq != 0 {
			sh.recordWALSeq(walSeq)
		}
		s.uncommittedRows.Add(added)
		if bytesDelta != 0 {
			s.uncommittedBytes.Add(bytesDelta)
		}
	} else if cost > 0 {
		s.opts.IngestBudget.Release(cost)
	}
	if finalWALPiece && s.opts.OnWALSeqBuffered != nil {
		s.opts.OnWALSeqBuffered(walSeq)
	}
	s.buffered.Add(int64(len(lines)))
	s.appended.Add(1)

	return Appended{Rows: added, Rejected: int64(len(sh.errs)), Expired: int64(expired), ExpiredLines: expiredLines}
}

func (sh *appendShard) recordWALSeq(seq uint64) {
	if sh.minWALSeq == 0 || seq < sh.minWALSeq {
		sh.minWALSeq = seq
	}
	if seq > sh.maxWALSeq {
		sh.maxWALSeq = seq
	}
	if n := len(sh.walSeqs); n == 0 || sh.walSeqs[n-1] != seq {
		sh.walSeqs = append(sh.walSeqs, seq)
	}
}

type spareEntry struct {
	batch *shred.Batch
	bytes int64
}

// spareBatches keeps batches between the uses a store has for them. The
// pool lets go of what a collection finds in it, and a batch that grew to
// the size of its use is costly to grow again.
type spareBatches struct {
	mu   sync.Mutex
	held []spareEntry
	// used is when a batch was last asked for.
	used  time.Time
	bytes atomic.Int64 // bytes currently reserved in IngestBudget for held batches
}

// take returns a kept batch, with the room it grew to, or one of the pool.
func (sp *spareBatches) take(opts shred.Options, budget *IngestBudget) *shred.Batch {
	sp.mu.Lock()
	sp.used = time.Now()
	if n := len(sp.held); n > 0 {
		e := sp.held[n-1]
		sp.held[n-1] = spareEntry{}
		sp.held = sp.held[:n-1]
		if e.bytes > 0 {
			sp.bytes.Add(-e.bytes)
		}
		sp.mu.Unlock()
		budget.Release(e.bytes)
		return e.batch
	}
	sp.mu.Unlock()

	return shred.Get(opts)
}

// keep takes a batch back, emptied, unless it holds most already or the shared
// IngestBudget exceeds 50% utilization.
func (sp *spareBatches) keep(b *shred.Batch, most int, budget *IngestBudget) {
	b.Reset()
	var reserved int64
	if budget != nil {
		ret := int64(b.Retained())
		if !budget.TryReserveSpare(ret) {
			shred.Put(b)
			return
		}
		reserved = ret
	}
	sp.mu.Lock()
	if len(sp.held) >= most {
		sp.mu.Unlock()
		budget.Release(reserved)
		shred.Put(b)

		return
	}
	sp.held = append(sp.held, spareEntry{batch: b, bytes: reserved})
	if reserved > 0 {
		sp.bytes.Add(reserved)
	}
	sp.mu.Unlock()
}

// drop gives the batches up once none was asked for during idle and returns
// the bytes released from budget. When recycle is true, dropped batches go
// back to shred.Put; under pressure or Close (recycle == false), references
// are dropped directly so GC can reclaim them immediately.
func (sp *spareBatches) drop(idle time.Duration, budget *IngestBudget, recycle bool) int64 {
	sp.mu.Lock()
	if len(sp.held) == 0 || (idle > 0 && time.Since(sp.used) < idle) {
		sp.mu.Unlock()
		return 0
	}
	old := sp.held
	sp.held = nil
	var freed int64
	for _, e := range old {
		freed += e.bytes
	}
	if freed > 0 {
		sp.bytes.Add(-freed)
	}
	sp.mu.Unlock()
	for i, e := range old {
		if recycle {
			shred.Put(e.batch)
		}
		old[i] = spareEntry{}
	}
	budget.Release(freed)
	return freed
}

func (sp *spareBatches) discard(budget *IngestBudget) int64 {
	return sp.drop(0, budget, false)
}

// dropSpare gives the kept batches up once the store has not used them for
// spareIdle, and the buffers of sorting once no sort began for as long, so
// that a store nobody writes to holds no memory for writes.
func (s *Store) dropSpare() {
	s.spare.drop(spareIdle, s.opts.IngestBudget, true)
	s.cut.drop(spareIdle, s.opts.IngestBudget, true)
	shred.ReleaseSorting(spareIdle)
	shred.ReleaseSlabs(spareIdle)
}

func (s *Store) shredOptions() shred.Options {
	bufCap, _, _ := s.effectiveBufferLimits()
	target := s.rawFlushBytes.Load()
	if target <= 0 {
		target = defaultFlushBytes
	}
	target = min(target, bufCap)
	if target > math.MaxInt {
		target = math.MaxInt
	}
	return shred.Options{
		TargetBytes:           int(target),
		TimeField:             s.opts.TimeField,
		TimeFields:            s.opts.TimeFields,
		MaxColumns:            s.opts.MaxColumns,
		FoldIndexedAttributes: s.opts.FoldIndexedAttributes,
	}
}

// ShredOptions returns the store's NDJSON shredding options and partition
// boundary alignment function for callers that pre-shred batches ahead of
// AppendBatchWithSeq.
func (s *Store) ShredOptions() (shred.Options, int64) {
	return s.shredOptions(), int64(s.opts.Partition)
}

// Sync writes everything Append has buffered and returns once it is durable.
// Concurrent callers share a flush, so many small synchronous writes cost
// one part and one wait for the disk per flush, not one per caller.
func (s *Store) Sync() error {
	if s.written.Load() == s.appended.Load() && !s.closed.Load() {
		return nil
	}
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	// A flush under way may have passed a buffer before this caller's rows
	// reached it, so only one that begins from here on vouches for them.
	want := s.syncBegun + 1
	for s.syncEnded < want {
		if s.closed.Load() {
			return ErrClosed
		}
		if s.syncing {
			s.synced.Wait()

			continue
		}
		s.syncing = true
		s.syncBegun++
		flush := s.syncBegun
		s.syncMu.Unlock()
		err := s.flush(0)
		s.syncMu.Lock()
		s.syncing, s.syncEnded, s.syncErr = false, flush, err
		s.synced.Broadcast()
	}
	// A later flush that succeeded has written what an earlier one left.
	return s.syncErr
}

// defaultFlushSlots returns the number of concurrent buffer flushes for the
// host CPU count, scaling from 2 on <=16 cores up to 4 on >=32 cores while
// remaining bounded by IngestPool.
func defaultFlushSlots() int {
	return defaultFlushSlotsFor(runtime.GOMAXPROCS(0))
}

func defaultFlushSlotsFor(cpus int) int {
	return min(4, max(2, cpus/8))
}

// flushRecord follows a flush of the buffers until its rows are durable:
// found is the count of the calls of Append whose rows it or a flush before
// it took. durable is set once its rows are, by it or by a later flush that
// took them over; err is what it met while they are not.
type flushRecord struct {
	batches   []*shred.Batch
	sorted    chan struct{} // closed after the last in-place change to batches
	view      []readBlock
	events    EventRange
	seq       uint64
	found     uint64
	minWALSeq uint64
	maxWALSeq uint64
	walSeqs   []uint64
	ended     bool
	durable   bool
	err       error
}

// flushFull writes the buffers when they hold their budget; a caller that
// waited for another flush may find them written.
func (s *Store) flushFull() error { return s.writeBuffers(0, true) }

// flush writes the rows that Append has buffered when one of them has
// waited for age, and returns once they and the rows that every flush
// before it took are durable.
func (s *Store) flush(age time.Duration) error { return s.writeBuffers(age, false) }

// writeBuffers takes the batch of every buffer, and those that failed
// flushes left, and writes them all as one run per partition, committed in
// one manifest record. The buffers are free for Append while the run is
// written, and another flush may take them again meanwhile. Unless full is
// set it returns once the flushes that took the buffers before it have
// ended too, with the error of the first whose rows are not durable.
func (s *Store) writeBuffers(age time.Duration, full bool) (err error) {
	defer recoverWrite(&err)
	rec, err := s.flushBuffers(age, full)
	if rec == nil {
		return err
	}
	if err != nil && s.opts.OnDiskFull != nil && IsDiskFull(err) {
		s.opts.OnDiskFull(err)
	}
	// A flush that failed is tried again when Append, Sync or the flush
	// interval asks, not at once over and over.
	if err == nil && (s.flushDue() || s.pressureFlush.Load()) {
		s.askFlush()
	}
	if full {
		return err
	}

	return s.awaitFlushes(rec)
}

// Release the slot before waiting for earlier flushes.
func (s *Store) flushBuffers(age time.Duration, full bool) (*flushRecord, error) {
	s.slots <- struct{}{}
	defer func() { <-s.slots }()
	rec, taken, covers, size, reserved, again := s.takeBuffers(age, full)
	if rec == nil {
		if failure := s.sortErr.Load(); failure != nil {
			return nil, *failure
		}
		return nil, nil
	}
	var err error
	var flushedHandles []*Handle
	started := time.Now()
	if len(taken) > 0 {
		flushedHandles, err = s.writeFlush(rec)
	}
	if err != nil {
		s.takeMu.Lock()
		s.unwritten = append(s.unwritten, taken...)
		s.unwrittenBytes += size
		s.unwrittenReserved += reserved
		s.unwrittenSeqs = append(append(s.unwrittenSeqs, covers...), rec.seq)
		if len(rec.walSeqs) > 0 {
			s.unwrittenWALSeqs = append(s.unwrittenWALSeqs, rec.walSeqs...)
			s.unwrittenMinWALSeq = minPosSeq(s.unwrittenMinWALSeq, rec.minWALSeq)
			if rec.maxWALSeq > s.unwrittenMaxWALSeq {
				s.unwrittenMaxWALSeq = rec.maxWALSeq
			}
		}
		s.takeMu.Unlock()
	} else {
		// Clear batch rows and release the in-flight reservation before
		// keeping spare batches and scanning committed debt so TryReserveSpare
		// sees post-flush occupancy and waiters do not block behind countRuns.
		for _, b := range taken {
			b.Reset()
		}
		if reserved > 0 {
			s.opts.IngestBudget.ObserveFlush(reserved, time.Since(started))
			s.opts.IngestBudget.Release(reserved)
		}
		for _, b := range taken {
			s.spare.keep(b, s.maxShards, s.opts.IngestBudget)
		}
		if len(taken) > 0 {
			s.countRuns()
			s.kick()
		}
	}
	s.endFlush(rec, covers, err, size, again)
	if len(taken) > 0 {
		// A callback failure must never requeue already committed rows.
		if s.opts.WriteObserver != nil {
			elapsed := time.Since(started)
			if err == nil {
				s.opts.WriteObserver.ObserveFlush(elapsed)
			}
			s.emitPartHandles("flush", flushedHandles, nil, elapsed, reserved, err)
		}
	}
	return rec, err
}

func (s *Store) writeFlush(rec *flushRecord) (added []*Handle, err error) {
	s.flushWrites.Add(1)
	if s.opts.IngestActivity != nil {
		s.opts.IngestActivity.BeginFlush()
	}
	defer func() {
		s.flushWrites.Add(-1)
		if s.opts.IngestActivity != nil {
			s.opts.IngestActivity.EndFlush()
		}
	}()
	defer recoverWrite(&err)
	files, err := s.writeRuns(rec.batches, rec.sorted, nil, false)
	if err != nil {
		return nil, err
	}
	// Record arrival before the table shows the runs, so a merge
	// cannot mistake a partition still receiving rows for a quiet one.
	defer func() { abortFiles(files) }()
	s.noteArrival(files)
	owned := files
	files = nil
	return s.publishFlush(rec, owned)
}

// takeBuffers takes the batches of the buffers and of unwritten for a
// flush and numbers it, or returns a nil record when there is nothing to
// write: full buffers when full is set, or rows that waited for age. covers
// lists the failed flushes whose rows it takes over, and again is set while
// a flush has failed and its rows are not durable: the rows then count as
// buffered until they are written, or every failed attempt would let in as
// much again.
func (s *Store) takeBuffers(age time.Duration, full bool) (rec *flushRecord, taken []*shred.Batch, covers []uint64, size, reserved int64, again bool) {
	s.takeMu.Lock()
	defer s.takeMu.Unlock()
	if s.sortErr.Load() != nil || s.Fenced() {
		return nil, nil, nil, 0, 0, false
	}
	// A failed part may have taken the last free blocks. Leave retries to
	// the volume monitor instead of encoding it again on every timer tick.
	if (full || age > 0) && len(s.unwritten) > 0 && s.opts.OnDiskFull != nil {
		s.roomMu.Lock()
		paused := IsDiskFull(s.flushErr)
		s.roomMu.Unlock()
		if paused {
			return nil, nil, nil, 0, 0, false
		}
	}
	forced := full && s.pressureFlush.Load()
	if full && !forced && !s.flushDue() {
		return nil, nil, nil, 0, 0, false
	}
	if full && forced && !s.flushDue() && len(s.unwritten) == 0 && s.buffered.Load() == 0 {
		s.pressureFlush.Store(false)
		return nil, nil, nil, 0, 0, false
	}
	if age > 0 {
		due := len(s.unwritten) > 0
		for _, sh := range s.loadShards() {
			sh.mu.Lock()
			due = due || (sh.buffered > 0 && time.Since(sh.since) >= age)
			sh.mu.Unlock()
		}
		if !due {
			return nil, nil, nil, 0, 0, false
		}
	}
	s.pressureFlush.Store(false)
	// Rows of the calls counted so far are in the buffers taken below or in
	// those of the flushes before.
	rec = &flushRecord{
		found:     s.appended.Load(),
		minWALSeq: s.unwrittenMinWALSeq,
		maxWALSeq: s.unwrittenMaxWALSeq,
		walSeqs:   s.unwrittenWALSeqs,
	}
	taken, size, covers, reserved = s.unwritten, s.unwrittenBytes, s.unwrittenSeqs, s.unwrittenReserved
	s.unwritten, s.unwrittenBytes, s.unwrittenSeqs, s.unwrittenReserved = nil, 0, nil, 0
	s.unwrittenWALSeqs, s.unwrittenMinWALSeq, s.unwrittenMaxWALSeq = nil, 0, 0
	for _, sh := range s.loadShards() {
		sh.mu.Lock()
		if sh.buffered > 0 || sh.reserved > 0 {
			size += int64(sh.buffered)
			reserved += sh.reserved
			sh.reserved = 0
			if sh.batch != nil && sh.batch.Rows > 0 {
				sh.sizes = sh.batch.Sizes(sh.sizes[:0])
				taken = append(taken, sh.batch)
				rec.events.add(sh.events)
				sh.events, sh.view = EventRange{}, batchView{}
				sh.batch = nil
			}
			if sh.minWALSeq > 0 {
				rec.minWALSeq = minPosSeq(rec.minWALSeq, sh.minWALSeq)
				if sh.maxWALSeq > rec.maxWALSeq {
					rec.maxWALSeq = sh.maxWALSeq
				}
				rec.walSeqs = append(rec.walSeqs, sh.walSeqs...)
				sh.minWALSeq, sh.maxWALSeq = 0, 0
				sh.walSeqs = sh.walSeqs[:0]
			}
			sh.buffered, sh.since = 0, time.Time{}
		}
		sh.mu.Unlock()
	}
	reserved = s.opts.IngestBudget.TransferInFlight(reserved)
	s.flushSeq++
	rec.seq = s.flushSeq
	if len(taken) > 0 {
		rec.batches, rec.sorted = taken, make(chan struct{})
		for i := len(s.reading) - 1; i >= 0 && len(covers) > 0; i-- {
			old := s.reading[i]
			if slices.Contains(covers, old.seq) {
				rec.events.add(old.events)
				s.forgetFlush(old)
			}
		}
		s.reading = append(s.reading, rec)
	}
	s.pendingMu.Lock()
	s.pending = append(s.pending, rec)
	s.pendingMu.Unlock()
	s.roomMu.Lock()
	if again = s.flushErr != nil; !again {
		s.buffered.Add(-size)
	}
	s.inflight.Add(size)
	close(s.roomCh)
	s.roomCh = make(chan struct{})
	s.roomMu.Unlock()

	return rec, taken, covers, size, reserved, again
}

// endFlush records how a flush of size input bytes ended, and the rows of
// the calls that are durable once every flush up to one has made its rows
// durable. It gives the buffers back the room that the flush held, unless
// its rows come back to them, and sets flushErr to the error of the first
// flush whose rows are not durable.
func (s *Store) endFlush(rec *flushRecord, covers []uint64, err error, size int64, again bool) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	rec.ended, rec.err = true, err
	if err == nil {
		rec.durable = true
		for _, r := range s.pending {
			if slices.Contains(covers, r.seq) {
				r.durable, r.err = true, nil
			}
		}
	}
	n := 0
	for n < len(s.pending) && s.pending[n].durable {
		s.written.Store(s.pending[n].found)
		n++
	}
	s.pending = append(s.pending[:0], s.pending[n:]...)
	var failed error
	for _, r := range s.pending {
		if r.err != nil && !r.durable {
			failed = r.err

			break
		}
	}
	s.roomMu.Lock()
	s.inflight.Add(-size)
	switch {
	case err != nil && !again:
		s.buffered.Add(size)
	case err == nil && again:
		s.buffered.Add(-size)
	}
	s.flushErr = failed
	close(s.roomCh)
	s.roomCh = make(chan struct{})
	s.roomMu.Unlock()
	s.ended.Broadcast()
}

// awaitFlushes waits until the flushes up to rec have ended and returns the
// error of rec, or else of the first of them whose rows are not durable.
func (s *Store) awaitFlushes(rec *flushRecord) error {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	for {
		var first error
		waiting := false
		for _, r := range s.pending {
			if r.seq > rec.seq {
				break
			}
			if !r.ended && !r.durable {
				waiting = true

				break
			}
			if first == nil && !r.durable {
				first = r.err
			}
		}
		if !waiting {
			if rec.err != nil {
				return rec.err
			}

			return first
		}
		s.ended.Wait()
	}
}

func flushTickPeriod(interval time.Duration) time.Duration {
	period := max(interval/4, time.Millisecond)
	if period > closedLook {
		period = closedLook
	}
	return period
}

// flushLoop writes the buffers that are full, and those whose rows have
// waited for the flush interval, in flushes that it starts flushSlots at a
// time at most.
func (s *Store) flushLoop() {
	defer close(s.flushing)
	defer s.loopFlushes.Wait()
	interval := time.Duration(s.flushInterval.Load())
	var ticker *time.Ticker
	var tick <-chan time.Time
	if interval >= 0 {
		ticker = time.NewTicker(flushTickPeriod(interval))
		tick = ticker.C
	}
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()
	launchTimed := func(age time.Duration) {
		s.launch(func() {
			if err := s.flush(age); err != nil {
				// The outstanding flush tracks this error until retry.
				if s.opts.OnDiskFull != nil && IsDiskFull(err) {
					return
				}
				s.mu.Lock()
				if s.err == nil {
					s.err = err
				}
				s.idle.Broadcast()
				s.mu.Unlock()
			}
		})
	}
	looked := time.Now()
	rechecked := looked
	for {
		select {
		case <-s.done:
			return
		case <-s.flushCfgCh:
			next := time.Duration(s.flushInterval.Load())
			if next != interval {
				prev := interval
				interval = next
				if interval < 0 {
					if ticker != nil {
						ticker.Stop()
						ticker = nil
						tick = nil
					}
				} else {
					period := flushTickPeriod(interval)
					if ticker == nil {
						ticker = time.NewTicker(period)
						tick = ticker.C
					} else {
						ticker.Reset(period)
					}
					if prev < 0 || interval < prev {
						launchTimed(interval)
					}
				}
			}
			if s.flushDue() {
				s.launch(func() { _ = s.flushFull() })
			}
		case <-s.full:
			// Whoever waits for room learns of a failure from the buffers.
			s.launch(func() { _ = s.flushFull() })
		case <-tick:
			s.dropSpare()
			if time.Since(rechecked) >= recheckEvery {
				rechecked = time.Now()
				s.recheck()
			}
			// Partitions close as time passes, with or without new rows.
			if s.opts.Partition > 0 && time.Since(looked) >= closedLook {
				looked = time.Now()
				s.countRuns()
				s.kick()
			}
			launchTimed(interval)
		}
	}
}

// launch runs a flush of the flusher on its own, unless flushSlots of them
// run already: one that ends asks for another while the buffers are full,
// and the next tick brings the timed one again.
func (s *Store) launch(flush func()) {
	if int(s.launched.Load()) >= s.flushSlots {
		return
	}
	s.launched.Add(1)
	s.loopFlushes.Add(1)
	go func() {
		defer s.loopFlushes.Done()
		defer s.launched.Add(-1)
		flush()
	}()
}

// kick asks the merger to look for work.
func (s *Store) kick() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kickLocked()
}

// kickLocked commits the request with the state the merger should see.
func (s *Store) kickLocked() {
	s.kicks++
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Settle waits until no merge is due or running and returns the first error
// a merge or a timed flush met, or ErrClosed once the merger has stopped.
func (s *Store) Settle() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.seen != s.kicks && s.err == nil && !s.over {
		s.idle.Wait()
	}
	if s.err == nil && s.over {
		return ErrClosed
	}

	return s.mergeError()
}

// mergeError reports an outstanding failure under s.mu. A failure
// on one run must not stop other partitions from making progress.
func (s *Store) mergeError() error {
	if s.err == nil {
		for _, failure := range s.blocked {
			return failure.err
		}
	}
	return s.err
}

// DropBefore removes every partition that ends at or before the time t, in
// unix nanoseconds, and returns the number of rows removed. A store that is
// not partitioned keeps everything.
func (s *Store) DropBefore(t int64) (uint64, error) {
	dropped, err := s.DropStoredBefore(time.Unix(0, t))
	var rows uint64
	for _, p := range dropped {
		rows += p.Events
	}
	return rows, err
}

// RemovalTotals counts committed removals of old partitions.
type RemovalTotals struct {
	Events, Partitions uint64
	Bytes              int64
}

// Removed reports totals since the store opened without acquiring s.mu.
// Explicit drops of individual partitions do not count toward retention.
func (s *Store) Removed() RemovalTotals {
	return RemovalTotals{
		Events:     s.removedEvents.Load(),
		Partitions: s.removedPartitions.Load(),
		Bytes:      s.removedBytes.Load(),
	}
}

// DropStoredBefore removes committed partitions ending at or before cutoff
// in one manifest record. Rows still buffered belong to a later pass.
func (s *Store) DropStoredBefore(cutoff time.Time) ([]PartitionStats, error) {
	s.dropping.Lock()
	defer s.dropping.Unlock()
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if s.opts.Partition <= 0 {
		return nil, nil
	}
	matches := func(p int64) bool { return !s.span(p).End.After(cutoff) }
	resume := s.pauseMerges(context.Background(), matches)
	defer resume()
	snap := s.Table().Snapshot()
	defer snap.Release()
	var old []*Handle
	for _, h := range snap.Parts() {
		if matches(h.Partition) {
			old = append(old, h)
		}
	}
	if len(old) == 0 {
		return nil, nil
	}
	if _, err := s.dir.Commit(nil, old); err != nil {
		return nil, err
	}
	parts := s.partitionStats(old)
	var removedEvents uint64
	var removedBytes int64
	s.mu.Lock()
	for _, h := range old {
		delete(s.arrived, h.Partition)
		delete(s.startupQuiet, h.Partition)
		delete(s.coldQuietSince, h.Partition)
		removedEvents += h.MetaRows()
		removedBytes += int64(h.MetaSize())
	}
	s.mu.Unlock()
	s.removedEvents.Add(removedEvents)
	s.removedBytes.Add(removedBytes)
	s.removedPartitions.Add(uint64(len(parts)))
	s.countRuns()
	return parts, nil
}

// endsBy reports whether partition p ends at or before the time t; a
// partition near the end of the time range has no end to compare.
func (s *Store) endsBy(p, t int64) bool {
	width := int64(s.opts.Partition)
	end := (p + 1) * width

	return width > 0 && end/width == p+1 && end <= t
}

// pauseMerges reserves matching partitions and drains their current merges.
// The caller holds dropping and calls the returned function before releasing it.
func (s *Store) pauseMerges(ctx context.Context, matches func(int64) bool) func() {
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.idle.Broadcast()
		s.mu.Unlock()
	})
	s.mu.Lock()
	s.heldPartition = matches
	s.opts.MergeBudget.draining.Add(1)
	for s.hasMerge(matches) && ctx.Err() == nil {
		s.idle.Wait()
	}
	s.opts.MergeBudget.draining.Add(-1)
	s.mu.Unlock()
	stop()

	return func() {
		s.mu.Lock()
		s.heldPartition = nil
		s.kickLocked()
		s.mu.Unlock()
	}
}

// hasMerge reports whether a merge reads any matching partition, under mu.
func (s *Store) hasMerge(matches func(int64) bool) bool {
	for _, p := range s.busy {
		if matches(p) {
			return true
		}
	}
	return false
}

// MergeState returns the number of merges under way and of the runs that no
// merge reads yet and that the merger is still to merge, closed partitions
// that wait to go quiet included; the store is quiet when both are zero.
func (s *Store) MergeState() (running, due int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Under the lock the table holds no part that a committed merge
	// replaced, as in startMerges.
	snap := s.Table().Snapshot()
	defer snap.Release()
	free := make([]*Handle, 0, len(snap.Parts()))
	for _, h := range snap.Parts() {
		if _, busy := s.busy[h.Run]; !busy {
			free = append(free, h)
		}
	}
	due, _ = s.runCounts(free)
	return s.running, due
}

// runCounts distinguishes all merge debt from tiered runs eligible under
// leaveToWhole. Hold s.mu for the cold partition quiet timestamps.
func (s *Store) runCounts(free []*Handle) (due, scheduled int) {
	now := timeNow().UnixNano()
	var coldBase map[int64]uint64
	var coldDue map[int64]int
	var coldParts map[int64]bool
	if s.mayHaveColdParts() {
		coldBase = s.closedColdBaseRuns(free, now)
		coldDue, coldParts = s.coldWholeDue(free, now)
	}
	nonColdBase := free
	if len(coldBase) > 0 {
		nonColdBase = make([]*Handle, 0, len(free))
		for _, h := range free {
			if baseRun, ok := coldBase[h.Partition]; ok && h.Run == baseRun {
				continue
			}
			nonColdBase = append(nonColdBase, h)
		}
	}
	wholeCount, wholeSet, settled := s.wholeDue(free)
	// Only counts are needed here. Avoid materializing per-run part lists on
	// every stats read.
	type group struct {
		partition int64
		tier      int
	}
	type counts struct{ total, whole int }
	groups := map[group]counts{}
	seen := map[uint64]bool{}
	for _, h := range nonColdBase {
		if seen[h.Run] {
			continue
		}
		seen[h.Run] = true
		g := group{h.Partition, h.Tier}
		c := groups[g]
		c.total++
		if !coldParts[h.Partition] && wholeSet[partRun{h.Partition, h.Run}] {
			c.whole++
		}
		groups[g] = c
	}
	if fan := s.mergePolicy().FanIn; fan >= 2 {
		most := s.closedTieredThreshold()
		var closedGroups []group
		for g, c := range groups {
			p := g.partition
			if _, cold := coldDue[p]; !cold {
				// Settled partitions can still have complete higher tiers
				// alongside flushed or deferred runs. Charge each run once.
				due += max(c.whole, c.total/fan*fan)
			}
			if c.total < fan {
				continue
			}
			_, closed := wholeCount[p]
			if !closed || settled[p] || coldBase[p] != 0 {
				scheduled += c.total / fan * fan
			} else {
				closedGroups = append(closedGroups, g)
			}
		}
		if len(closedGroups) > 0 {
			slices.SortFunc(closedGroups, func(a, b group) int {
				if a.partition != b.partition {
					return cmp.Compare(a.partition, b.partition)
				}
				return cmp.Compare(a.tier, b.tier)
			})
			rem := make(map[int64]int, len(wholeCount))
			for _, g := range closedGroups {
				p := g.partition
				r, ok := rem[p]
				if !ok {
					r = wholeCount[p]
				}
				sets := groups[g].total / fan
				for sets > 0 && r >= most {
					scheduled += fan
					r -= fan - 1
					sets--
				}
				rem[p] = r
			}
		}
	}
	for _, runs := range coldDue {
		due += runs
	}

	return due, scheduled
}

// Compact merges the runs of every partition into one and waits for it.
func (s *Store) Compact() error {
	s.mu.Lock()
	s.compact = true
	s.kickLocked()
	s.mu.Unlock()

	return s.Settle()
}

func (s *Store) mergeLoop() {
	defer close(s.stopped)
	defer func() {
		s.opts.MergeBudget.cancelRewrite(&s.rewriteWaiter)
		s.merges.Wait()
		s.mu.Lock()
		s.over = true
		s.idle.Broadcast()
		s.mu.Unlock()
	}()
	for {
		select {
		case <-s.done:
			return
		case <-s.wake:
		}
		for {
			s.mu.Lock()
			kicks, compact := s.kicks, s.compact
			fenced := s.Fenced()
			s.mu.Unlock()
			if fenced {
				s.mu.Lock()
				if s.err == nil {
					s.err = manifest.ErrFenced
				}
				s.seen = kicks
				s.compact = false
				s.idle.Broadcast()
				s.mu.Unlock()

				break
			}
			started, deferred := s.startMerges(compact)
			s.mu.Lock()
			// A merge that ends asks for another look, so the merger is
			// idle only when it found nothing to start and none runs.
			// An explicit compaction must revisit a reserved partition after
			// the change commits or gives up. Its release kicks the merger.
			// Deferred lone rewrites also wake via the shared rewrite gate.
			waiting := deferred || (s.compact && s.heldPartition != nil)
			if (!started && s.running == 0 && !waiting) || s.err != nil {
				s.seen = kicks
				if s.kicks == kicks {
					s.compact = false
				}
				s.idle.Broadcast()
			}
			again := s.kicks != kicks && s.err == nil
			s.mu.Unlock()
			if !again {
				break
			}
			select {
			case <-s.done:
				return
			default:
			}
		}
	}
}

// sortedRun is the parts of one run.
type sortedRun struct {
	id        uint64
	tier      int
	partition int64
	parts     []*Handle
}

// pickMerges chooses the sets of runs to merge next, never mixing
// partitions: all runs of a partition as one set when compacting, otherwise
// the runs of each tier in sets of fanIn, oldest first, leaving out what
// does not fill a set.
func pickMerges(parts []*Handle, fanIn int, compact bool) [][]sortedRun {
	return pickMergesWith(parts, fanIn, compact, nil)
}

func pickMergesWith(parts []*Handle, fanIn int, compact bool, rewriteLone func(sortedRun) bool) [][]sortedRun {
	sets, _ := pickMergesAndRuns(parts, fanIn, compact, rewriteLone)
	return sets
}

func pickMergesAndRuns(parts []*Handle, fanIn int, compact bool, rewriteLone func(sortedRun) bool) ([][]sortedRun, []sortedRun) {
	if !compact && (fanIn < 2 || len(parts) < fanIn) {
		return nil, nil
	}
	if len(parts) == 0 {
		return nil, nil
	}
	// Preserve each run's part order in a single contiguous backing slice,
	// avoiding per-run map and slice allocations across thousands of parts.
	ordered := slices.Clone(parts)
	slices.SortStableFunc(ordered, func(a, b *Handle) int {
		if a.Partition != b.Partition {
			return cmp.Compare(a.Partition, b.Partition)
		}
		if !compact && a.Tier != b.Tier {
			return cmp.Compare(a.Tier, b.Tier)
		}
		return cmp.Compare(a.Run, b.Run)
	})
	n := 0
	for i, h := range ordered {
		if i == 0 || ordered[i-1].Run != h.Run || ordered[i-1].Partition != h.Partition {
			n++
		}
	}
	runs := make([]sortedRun, 0, n)
	for len(ordered) > 0 {
		h := ordered[0]
		end := 1
		for end < len(ordered) && ordered[end].Run == h.Run && ordered[end].Partition == h.Partition {
			end++
		}
		runs = append(runs, sortedRun{id: h.Run, tier: h.Tier, partition: h.Partition, parts: ordered[:end:end]})
		ordered = ordered[end:]
	}
	var sets [][]sortedRun
	for first := 0; first < len(runs); {
		end := first
		for end < len(runs) && runs[end].partition == runs[first].partition && (compact || runs[end].tier == runs[first].tier) {
			end++
		}
		if compact {
			// A flushed run alone in its partition is written again too: a
			// merge builds the lists of its words. A single higher-tier run is
			// rewritten when rewriteLone asks for it (e.g. deferred indexes or word_index changed).
			if end-first > 1 || runs[first].tier == 0 || (rewriteLone != nil && rewriteLone(runs[first])) {
				sets = append(sets, runs[first:end])
			}
		} else {
			for ; end-first >= fanIn; first += fanIn {
				sets = append(sets, runs[first:first+fanIn])
			}
		}
		first = end
	}

	return sets, runs
}

func deferredRun(run sortedRun) bool {
	for _, h := range run.parts {
		if h.MetaDeferredIndexes() {
			return true
		}
	}
	return false
}

func (s *Store) runWordIndexMismatch(run sortedRun) bool {
	if deferredRun(run) {
		return true
	}
	if s.opts.Part.NoTokenFilter {
		return false
	}
	wantWordIndex := !s.noWordIndex.Load()
	for _, h := range run.parts {
		p, lease, ok := h.TryPin()
		if !ok || p == nil {
			lease.Release()
			continue
		}
		var mismatch bool
		if wantWordIndex {
			mismatch = p.NoWordIndex() && p.HasStringColumns()
		} else {
			mismatch = p.HasWordIndex()
		}
		lease.Release()
		if mismatch {
			return true
		}
	}

	return false
}

// maxMergeWidth caps the default run fan-in derived from MergeBlocks/GOMAXPROCS
// so wide hosts merge in bounded batches rather than deferring compaction into
// hundred-run merges.
const maxMergeWidth = 32

// maxClosedTieredRuns caps how many runs a closed partition accumulates while
// rows are still arriving before incremental tiered merges run.
const maxClosedTieredRuns = 16

// defaultPerPartitionConcurrent bounds concurrent disjoint merges within any
// single partition when storage.merge_max_concurrent is 0 (auto), preventing
// one hot partition from over-fragmenting ranges while distinct partitions
// continue merging in parallel up to MergeWorkerPool and MergeBudget.
func defaultPerPartitionConcurrent() int {
	return max(2, min(4, runtime.GOMAXPROCS(0)/4))
}

// widest sets the target width before the range planner accounts for the
// actual blocks the merge reads.
func (s *Store) widest() int {
	return max(s.mergePolicy().FanIn, 4, min(maxMergeWidth, s.opts.MergeBlocks/runtime.GOMAXPROCS(0)))
}

// maxLoadFanIn caps how many staged Tier-0 runs a single-hop load merge takes
// at once so temporary disk usage and open mappings stay bounded on large
// loads without cascading across tiers.
const maxLoadFanIn = 64

// loadFanIn returns the single-hop fan-in for staged load merges, clamped so
// it never merges a single run into itself and never exceeds maxLoadFanIn or
// MergeBlocks.
func (s *Store) loadFanIn() int {
	return max(2, min(maxLoadFanIn, max(s.mergePolicy().FanIn, s.widest()), s.opts.MergeBlocks))
}

// narrowed cuts every set of more than twice most runs into sets of at most
// most runs of about equal size, which merge side by side; the runs those
// write are merged next. A set of up to twice most runs stays whole: one
// merge of it on half the cores or more writes the rows once, which takes no
// longer than writing them twice on every core.
func narrowed(sets [][]sortedRun, most int) [][]sortedRun {
	var out [][]sortedRun
	for _, set := range sets {
		if len(set) <= 2*most {
			out = append(out, set)

			continue
		}
		k := (len(set) + most - 1) / most
		for i := range k {
			out = append(out, set[i*len(set)/k:(i+1)*len(set)/k])
		}
	}

	return out
}

// beforeMergeCommit, when set, runs before a merge commits its run.
var beforeMergeCommit func(meta PartMeta)

// timeNow is the clock by which partitions close.
var timeNow = time.Now

// closedQuiet is how long a closed partition goes without rows before it
// is merged whole: rows that still arrive would have it merged again.
const closedQuiet = 10 * time.Second

// closedLook is how often a store with partitions looks for ones that have
// closed or gone quiet while no rows arrived.
const closedLook = closedQuiet / 2

// noteArrival records that rows were flushed to the partitions of files.
func (s *Store) noteArrival(files []*PartFile) {
	now := timeNow().UnixNano()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range files {
		s.arrived[f.Meta.Partition] = now
		delete(s.startupQuiet, f.Meta.Partition)
		delete(s.coldQuietSince, f.Meta.Partition)
	}
}

// wholeDue returns the closed partitions among parts that are due to be
// merged whole, each with the number of runs its whole merge takes, the set
// of those runs, and which closed partitions are settled by a dominant run.
func (s *Store) wholeDue(parts []*Handle) (runs map[int64]int, wholeSet map[partRun]bool, settled map[int64]bool) {
	width := int64(s.opts.Partition)
	if width <= 0 || s.mergePolicy().FanIn < 2 {
		return nil, nil, nil
	}
	now, grace := timeNow().UnixNano(), min(width, int64(time.Hour))
	var closed []*Handle
	for _, h := range parts {
		if s.endsBy(h.Partition, now-grace) {
			closed = append(closed, h)
		}
	}
	if len(closed) == 0 {
		return nil, nil, nil
	}
	wholeSet, settled = wholeRuns(closed)
	runs = make(map[int64]int, len(settled)+1)
	for k := range wholeSet {
		runs[k.partition]++
	}

	return runs, wholeSet, settled
}

// partRun names the parts of one run in one partition: the runs that
// flushes write span the partitions of their rows.
type partRun struct {
	partition int64
	run       uint64
}

// wholeRuns returns the runs that the whole merges of the partitions of
// parts take: every run of a partition, unless a merged run holds seven
// eighths of its rows, which settles the partition, and then only its flushed
// runs and runs with deferred indexes. A flushed or deferred run is taken even
// alone, as a final merge builds its word lists and dictionaries.
func wholeRuns(parts []*Handle) (map[partRun]bool, map[int64]bool) {
	rows, held := map[int64]uint64{}, map[partRun]uint64{}
	for _, h := range parts {
		r := h.MetaRows()
		rows[h.Partition] += r
		held[partRun{h.Partition, h.Run}] += r
	}
	settled := map[int64]bool{}
	for _, h := range parts {
		if h.Tier > 0 && held[partRun{h.Partition, h.Run}]*8 >= rows[h.Partition]*7 {
			settled[h.Partition] = true
		}
	}
	taken := map[partRun]bool{}
	for _, h := range parts {
		if h.Tier == 0 || !settled[h.Partition] || h.MetaDeferredIndexes() {
			taken[partRun{h.Partition, h.Run}] = true
		}
	}

	return taken, settled
}

func (s *Store) closedTieredThreshold() int {
	if b := s.opts.MergeBudget; b != nil {
		if fan := b.Policy().FanIn; fan >= 2 {
			return fan
		}
	}
	return max(s.opts.MergeFanIn, min(maxClosedTieredRuns, s.opts.MergeBlocks/runtime.GOMAXPROCS(0)))
}

// leaveToWhole drops tiered merges in closed partitions that still have fewer
// projected runs than closedTieredThreshold so small late-arriving partitions
// wait for quiet and write their rows once. Once a closed or historical
// partition reaches or exceeds the threshold, multiple disjoint tiered sets
// are kept in parallel until projected runs drop below the threshold.
// freeRuns is the deduplicated run list produced by pickMergesAndRuns.
func (s *Store) leaveToWhole(sets [][]sortedRun, allParts []*Handle, freeRuns []sortedRun, runningByPart map[int64]int, coldBase map[int64]uint64) [][]sortedRun {
	width := int64(s.opts.Partition)
	if len(sets) == 0 || width <= 0 || s.mergePolicy().FanIn < 2 {
		return sets
	}
	cutoff := timeNow().UnixNano() - min(width, int64(time.Hour))

	// Fast path: check only the partitions present in candidate sets.
	var singlePart int64
	singleClosed := false
	var closedParts map[int64]bool
	for _, set := range sets {
		p := set[0].partition
		if coldBase[p] != 0 || !s.endsBy(p, cutoff) {
			continue
		}
		if closedParts == nil {
			if !singleClosed {
				singlePart, singleClosed = p, true
				continue
			}
			if p == singlePart {
				continue
			}
			closedParts = map[int64]bool{singlePart: true, p: true}
		} else {
			closedParts[p] = true
		}
	}
	if !singleClosed {
		return sets
	}

	// Only Tier > 0 runs can settle a partition (>= 7/8 of its rows), so
	// Tier-0 runs never allocate map entries during large backlogs.
	most := s.closedTieredThreshold()
	if closedParts == nil {
		// Common single-closed-partition fast path (zero map allocations).
		var totalRows uint64
		var tierHeld map[uint64]uint64
		for _, h := range allParts {
			if h.Partition != singlePart {
				continue
			}
			r := h.MetaRows()
			totalRows += r
			if h.Tier > 0 {
				if tierHeld == nil {
					tierHeld = make(map[uint64]uint64, 4)
				}
				tierHeld[h.Run] += r
			}
		}
		settled := false
		for _, held := range tierHeld {
			if held*8 >= totalRows*7 {
				settled = true
				break
			}
		}
		if settled {
			return sets
		}
		freeDue := 0
		for i := range freeRuns {
			if freeRuns[i].partition == singlePart {
				freeDue++
			}
		}
		out := sets[:0]
		for _, set := range sets {
			if set[0].partition != singlePart {
				out = append(out, set)
				continue
			}
			if freeDue+runningByPart[singlePart] >= most {
				out = append(out, set)
				freeDue -= len(set) - 1
			}
		}
		return out
	}

	rows := make(map[int64]uint64, len(closedParts))
	var tierHeld map[partRun]uint64
	for _, h := range allParts {
		if !closedParts[h.Partition] {
			continue
		}
		r := h.MetaRows()
		rows[h.Partition] += r
		if h.Tier > 0 {
			if tierHeld == nil {
				tierHeld = make(map[partRun]uint64, len(closedParts)*2)
			}
			tierHeld[partRun{h.Partition, h.Run}] += r
		}
	}
	settled := make(map[int64]bool, len(closedParts))
	for k, held := range tierHeld {
		if held*8 >= rows[k.partition]*7 {
			settled[k.partition] = true
		}
	}
	freeDue := make(map[int64]int, len(closedParts))
	for i := range freeRuns {
		p := freeRuns[i].partition
		if closedParts[p] && !settled[p] {
			freeDue[p]++
		}
	}
	out := sets[:0]
	for _, set := range sets {
		p := set[0].partition
		if !closedParts[p] || settled[p] {
			out = append(out, set)
			continue
		}
		if freeDue[p]+runningByPart[p] >= most {
			out = append(out, set)
			freeDue[p] -= len(set) - 1
		}
	}

	return out
}

// orderTieredSets prioritizes shallow tiers under backlog and interleaves
// partitions round-robin within each tier so one hot partition cannot starve
// siblings.
func (s *Store) orderTieredSets(sets [][]sortedRun) [][]sortedRun {
	if len(sets) <= 1 {
		return sets
	}
	if s.HasMergeBacklog() {
		slices.SortStableFunc(sets, func(a, b []sortedRun) int {
			return cmp.Compare(a[0].tier, b[0].tier)
		})
	}
	// Fast path: all sets belong to a single partition (common backfill case).
	firstPart := sets[0][0].partition
	multiPart := false
	for _, set := range sets[1:] {
		if set[0].partition != firstPart {
			multiPart = true
			break
		}
	}
	if !multiPart {
		return sets
	}
	// Interleave partitions round-robin within each contiguous tier band so
	// tier priority stays intact while spreading concurrency across partitions.
	out := make([][]sortedRun, 0, len(sets))
	for i := 0; i < len(sets); {
		j := i + 1
		if s.HasMergeBacklog() {
			tier := sets[i][0].tier
			for j < len(sets) && sets[j][0].tier == tier {
				j++
			}
		} else {
			j = len(sets)
		}
		band := sets[i:j]
		type queue struct {
			part int64
			sets [][]sortedRun
		}
		byPart := make(map[int64]int, 8)
		var queues []queue
		for _, set := range band {
			p := set[0].partition
			idx, ok := byPart[p]
			if !ok {
				idx = len(queues)
				byPart[p] = idx
				queues = append(queues, queue{part: p})
			}
			queues[idx].sets = append(queues[idx].sets, set)
		}
		for remain := len(band); remain > 0; {
			for k := range queues {
				if len(queues[k].sets) == 0 {
					continue
				}
				out = append(out, queues[k].sets[0])
				queues[k].sets = queues[k].sets[1:]
				remain--
			}
		}
		i = j
	}
	return out
}

// recheckEvery is how often the parts are told to check what is read from
// them against its checksum again.
const recheckEvery = time.Hour

// recheck has every read of the parts check what it reads again.
func (s *Store) recheck() {
	snap := s.Table().metaSnapshot()
	defer snap.Release()
	for _, h := range snap.Parts() {
		if p, lease, ok := h.TryPin(); ok {
			p.Recheck()
			lease.Release()
		}
	}
}

// spareIdle is how long the batches of written buffers wait to be filled
// again before they are given up.
const spareIdle = 10 * time.Second

// closedSet returns, for every partition that has closed and gone quiet
// and that neither a merge under way nor a set of taken reads, the runs
// that its whole merge takes (wholeRuns), in sets of at most the widest a
// merge reads. They are merged side by side, under the byte budget of all
// merges.
func (s *Store) closedSet(free []*Handle, taken [][]sortedRun) [][]sortedRun {
	width := int64(s.opts.Partition)
	if width <= 0 || s.mergePolicy().FanIn < 2 {
		return nil
	}
	now, grace := timeNow().UnixNano(), min(width, int64(time.Hour))
	skip := map[int64]bool{}
	for _, set := range taken {
		skip[set[0].partition] = true
	}
	var closed []*Handle
	for _, h := range free {
		if skip[h.Partition] || !s.endsBy(h.Partition, now-grace) || now-s.arrived[h.Partition] < int64(closedQuiet) {
			continue
		}
		closed = append(closed, h)
	}
	whole, _ := wholeRuns(closed)
	var open []*Handle
	for _, h := range closed {
		if whole[partRun{h.Partition, h.Run}] {
			open = append(open, h)
		}
	}

	return narrowed(pickMergesWith(open, s.mergePolicy().FanIn, true, deferredRun), s.widest())
}

// ResumeMerges lets the merger retry after the volume has space again or
// after a transient object-store outage recovers.
func (s *Store) ResumeMerges() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if IsDiskFull(s.err) ||
		errors.Is(s.err, ErrS3Unavailable) ||
		objstore.IsUnavailable(s.err) ||
		errors.Is(s.err, objstore.ErrPreconditionFailed) {
		s.err = nil
		s.kickLocked()
	}
}

// isLoneRewrite reports whether runs is a single flushed (tier-0) or
// deferred-index run being rewritten alone to build its full indexes.
func isLoneRewrite(runs []sortedRun) bool {
	return len(runs) == 1 && (runs[0].tier == 0 || deferredRun(runs[0]))
}

// startMerges starts the merges that are due among the runs that no merge
// under way reads, each on its own, and reports whether any started and
// whether any lone rewrites were deferred for a rewrite slot. A merge that
// ends asks the merger to look again.
func (s *Store) startMerges(compact bool) (started, deferred bool) {
	s.mu.Lock()
	// Retrying a failed merge immediately would keep filling the disk
	// with temporary output, competing with retention and flush retries.
	if s.opts.OnDiskFull != nil && IsDiskFull(s.err) {
		s.mu.Unlock()
		return false, false
	}
	policy := s.mergePolicy()
	indexLimit := policy.MaxConcurrent
	partLimit := policy.MaxConcurrent
	if partLimit == 0 && !compact {
		partLimit = defaultPerPartitionConcurrent()
	}
	if indexLimit > 0 && s.running >= indexLimit {
		s.mu.Unlock()
		return false, false
	}
	// A merge lets go of its runs once it has committed, so the table as it
	// is under the lock holds no part that a merge has replaced and that
	// counts as free.
	snap := s.Table().Snapshot()
	defer snap.Release()
	// Compaction takes a partition whole, so it leaves a partition alone
	// while a merge reads one of its runs.
	held := map[int64]bool{}
	if len(s.blocked) > 0 {
		for _, h := range snap.Parts() {
			if failure, ok := s.blocked[h.Partition]; ok && failure.run == h.Run {
				held[h.Partition] = true
			}
		}
		for partition := range s.blocked {
			if !held[partition] {
				delete(s.blocked, partition)
			}
		}
	}
	for _, h := range snap.Parts() {
		if _, busy := s.busy[h.Run]; busy && compact {
			held[h.Partition] = true
		}
	}
	free := make([]*Handle, 0, len(snap.Parts()))
	for _, h := range snap.Parts() {
		_, busy := s.busy[h.Run]
		if dropped := s.heldPartition != nil && s.heldPartition(h.Partition); !busy && !held[h.Partition] && !dropped {
			free = append(free, h)
		}
	}
	type mergeJob struct {
		runs         []sortedRun
		cold         *coldCompactJob
		intermediate bool
		lone         bool
	}
	var jobs []mergeJob
	enqueuedByPart := map[int64]int{}
	indexFull := func(reserve int) bool {
		return indexLimit > 0 && s.running+len(jobs)+reserve >= indexLimit
	}
	partFull := func(p int64) bool {
		return partLimit > 0 && s.runningByPart[p]+enqueuedByPart[p] >= partLimit
	}
	enqueue := func(runs []sortedRun, intermediate bool, reserve int) bool {
		p := runs[0].partition
		if indexFull(reserve) || partFull(p) {
			return false
		}
		if isLoneRewrite(runs) {
			if deferred || !s.opts.MergeBudget.tryAcquireRewrite(&s.rewriteWaiter) {
				deferred = true
				return false
			}
			jobs = append(jobs, mergeJob{runs: runs, intermediate: intermediate, lone: true})
			enqueuedByPart[p]++
			return true
		}
		jobs = append(jobs, mergeJob{runs: runs, intermediate: intermediate})
		enqueuedByPart[p]++
		return true
	}
	enqueueCold := func(cj coldCompactJob) bool {
		if indexFull(0) || partFull(cj.partition) {
			return false
		}
		jobCopy := cj
		jobs = append(jobs, mergeJob{cold: &jobCopy})
		enqueuedByPart[cj.partition]++
		return true
	}
	if compact {
		if !s.mayHaveColdParts() {
			sets := pickMergesWith(free, policy.FanIn, true, s.runWordIndexMismatch)
			for _, runs := range narrowed(sets, s.widest()) {
				enqueue(runs, false, 0)
			}
		} else {
			byPart := map[int64][]*Handle{}
			var partitions []int64
			for _, h := range free {
				if _, seen := byPart[h.Partition]; !seen {
					partitions = append(partitions, h.Partition)
				}
				byPart[h.Partition] = append(byPart[h.Partition], h)
			}
			slices.Sort(partitions)
			for _, p := range partitions {
				ph := byPart[p]
				st := s.classifyColdPartition(p, ph)
				if st.hasColdBase && len(st.allDeltas) > 0 {
					if cj, ok := s.planColdCompact(&st); ok {
						enqueueCold(cj)
						continue
					}
				}
				for _, runs := range narrowed(pickMergesWith(ph, policy.FanIn, true, s.runWordIndexMismatch), s.widest()) {
					enqueue(runs, false, 0)
				}
			}
		}
	} else {
		// A partition some of whose runs a merge reads waits for whole passes.
		whole := free[:0:0]
		partial := map[int64]bool{}
		for _, h := range snap.Parts() {
			if _, busy := s.busy[h.Run]; busy {
				partial[h.Partition] = true
			}
		}
		now := timeNow().UnixNano()
		if len(s.startupQuiet) > 0 {
			if now-s.openedAt >= int64(closedQuiet) {
				clear(s.startupQuiet)
			} else {
				filtered := free[:0:0]
				for _, h := range free {
					if !s.startupQuiet[h.Partition] {
						filtered = append(filtered, h)
					}
				}
				free = filtered
			}
		}
		var coldBase map[int64]uint64
		nonColdBase := free
		if s.mayHaveColdParts() {
			coldBase = s.closedColdBaseRuns(snap.Parts(), now)
			if len(coldBase) > 0 {
				nonColdBase = make([]*Handle, 0, len(free))
				for _, h := range free {
					if baseRun, ok := coldBase[h.Partition]; ok && h.Run == baseRun {
						continue
					}
					nonColdBase = append(nonColdBase, h)
				}
			}
		}
		sets, freeRuns := pickMergesAndRuns(nonColdBase, policy.FanIn, false, nil)
		sets = s.leaveToWhole(sets, snap.Parts(), freeRuns, s.runningByPart, coldBase)
		sets = s.orderTieredSets(sets)

		// Compute ready closed/cold passes up front so a bounded per-index
		// MaxConcurrent (>= 2) reserves one slot and never starves quiet
		// closed partitions behind a continuous tiered stream.
		var coldWhole []*Handle
		for _, h := range free {
			if partial[h.Partition] {
				continue
			}
			if _, isCold := coldBase[h.Partition]; isCold {
				coldWhole = append(coldWhole, h)
			} else {
				whole = append(whole, h)
			}
		}
		closedSets := s.closedSet(whole, sets)
		var coldNormal [][]sortedRun
		var coldJobs []coldCompactJob
		if len(coldWhole) > 0 {
			skip := map[int64]bool{}
			for _, set := range sets {
				skip[set[0].partition] = true
			}
			coldNormal, coldJobs = s.coldClosedPlan(coldWhole, skip, now)
		}
		reserveForClosed := 0
		if indexLimit >= 2 && (len(closedSets) > 0 || len(coldNormal) > 0 || len(coldJobs) > 0) {
			reserveForClosed = 1
		}
		for _, runs := range sets {
			enqueue(runs, true, reserveForClosed)
		}
		for _, runs := range closedSets {
			enqueue(runs, false, 0)
		}
		for _, runs := range coldNormal {
			enqueue(runs, false, 0)
		}
		for i := range coldJobs {
			enqueueCold(coldJobs[i])
		}
	}
	if s.runningByPart == nil && len(jobs) > 0 {
		s.runningByPart = map[int64]int{}
	}
	for _, job := range jobs {
		if job.cold != nil {
			s.busy[job.cold.baseRun] = job.cold.partition
			for _, r := range job.cold.deltaRuns {
				s.busy[r.id] = r.partition
			}
			s.runningByPart[job.cold.partition]++
			continue
		}
		for _, r := range job.runs {
			s.busy[r.id] = r.partition
		}
		s.runningByPart[job.runs[0].partition]++
	}
	budgetGen := s.opts.MergeBudget.Generation()
	s.running += len(jobs)
	s.activeJobs.Store(int32(s.running))
	s.mu.Unlock()
	for _, job := range jobs {
		if job.cold != nil {
			cj := *job.cold
			kept := keep(cj.allInputs())
			s.merges.Add(1)
			go func() {
				defer s.merges.Done()
				defer s.kick()
				err := s.mergeColdOverlap(cj)
				kept.Release()
				s.mu.Lock()
				delete(s.busy, cj.baseRun)
				for _, r := range cj.deltaRuns {
					delete(s.busy, r.id)
				}
				s.finishJobLocked(cj.partition)
				s.recordMergeError(cj.partition, cj.baseRun, budgetGen, err)
				s.idle.Broadcast()
				s.mu.Unlock()
				if err != nil && s.opts.OnDiskFull != nil && IsDiskFull(err) {
					s.opts.OnDiskFull(err)
				}
			}()
			continue
		}
		runs := job.runs
		intermediate := job.intermediate
		lone := job.lone
		// A merge keeps the parts it reads; the others go as soon as the
		// merges that replace them commit.
		var parts []*Handle
		for _, r := range runs {
			parts = append(parts, r.parts...)
		}
		kept := keep(parts)
		s.merges.Add(1)
		go func() {
			defer s.merges.Done()
			defer s.kick()
			if lone {
				defer s.opts.MergeBudget.releaseRewrite()
			}
			err := s.mergeRuns(runs, intermediate, lone)
			kept.Release()
			s.mu.Lock()
			for _, r := range runs {
				delete(s.busy, r.id)
			}
			s.finishJobLocked(runs[0].partition)
			s.recordMergeError(runs[0].partition, runs[0].id, budgetGen, err)
			// A drop may wait for this merge.
			s.idle.Broadcast()
			s.mu.Unlock()
			if err != nil && s.opts.OnDiskFull != nil && IsDiskFull(err) {
				s.opts.OnDiskFull(err)
			}
		}()
	}

	return len(jobs) > 0, deferred
}

func (s *Store) finishJobLocked(partition int64) {
	s.running--
	s.activeJobs.Store(int32(s.running))
	if n := s.runningByPart[partition] - 1; n <= 0 {
		delete(s.runningByPart, partition)
	} else {
		s.runningByPart[partition] = n
	}
}

// recordMergeError runs under s.mu. If a live memory or policy resize raced
// past this job, leave the partition unblocked so the completion kick retries
// under the updated ceiling.
func (s *Store) recordMergeError(partition int64, run uint64, budgetGen uint64, err error) {
	if err == nil || errors.Is(err, errStopped) {
		return
	}
	memory, tooLarge := errors.AsType[*MergeMemoryError](err)
	_, panicked := errors.AsType[*panicerr.Error](err)
	if !tooLarge && !panicked {
		if s.err == nil {
			s.err = err
		}
		return
	}
	if tooLarge {
		if budgetGen != s.opts.MergeBudget.Generation() {
			return
		}
		if memory.run != 0 {
			run = memory.run
		}
	}
	if s.blocked == nil {
		s.blocked = make(map[int64]blockedMerge)
	}
	s.blocked[partition] = blockedMerge{run, err}
}

func mergeRangeCount(rows uint64, cores, runs, blockRows int) int {
	br := uint64(max(blockRows, defaultStoreBlockRows))
	byCores := int(min(uint64(max(cores, 1)), max(1, rows/mergedPartRows)))
	capRows := max(uint64(maxMergedPartRows), 16*uint64(max(runs, 1))*br)
	bySize := int(min(maxMergeRanges, max(1, (rows+capRows-1)/capRows)))

	return max(byCores, bySize)
}

func compareLowerBounds(a, b part.Bound) int {
	switch {
	case a.Empty() && b.Empty():
		return 0
	case a.Empty():
		return -1
	case b.Empty():
		return 1
	default:
		return a.Compare(b)
	}
}

// mergeRuns replaces runs by one run of the tier above the highest of them,
// cut into parts by (sort key, timestamp) range that are merged side by side.
func (s *Store) mergeRuns(runs []sortedRun, intermediate, lone bool) (err error) {
	defer recoverWrite(&err)
	started := time.Now()
	var inputs []*Handle
	var srcs []*part.Part
	var leases []PartLease
	defer func() { releaseLeases(leases) }()
	var rows uint64
	tier := 0
	targetLoc := manifest.LocationLocal
	if s.dir.mode == StorageModeS3Primary {
		targetLoc = manifest.LocationS3
	}
	canWriteCold := s.dir.ColdPath() != "" && !s.dir.ColdUnavailable()
	for _, r := range runs {
		tier = max(tier, r.tier)
		for _, h := range r.parts {
			p, lease, oerr := h.PinSoft(s.mergeCtx)
			if oerr != nil {
				return oerr
			}
			inputs = append(inputs, h)
			srcs = append(srcs, p)
			if lease.h != nil {
				leases = append(leases, lease)
			}
			rows += p.Rows
			if h.Entry.Location == manifest.LocationS3 && s.dir.objStore != nil && s.dir.s3Manifest != nil {
				targetLoc = manifest.LocationS3
			} else if targetLoc != manifest.LocationS3 && canWriteCold && h.Entry.Location == manifest.LocationLocalCold {
				targetLoc = manifest.LocationLocalCold
			}
		}
	}
	coresLimit := runtime.GOMAXPROCS(0)
	if s.workerPool != nil {
		coresLimit = max(1, s.workerPool.Limit())
	} else if s.opts.MergeWorkers != nil {
		coresLimit = max(1, cap(s.opts.MergeWorkers))
	}
	// Share the worker pool evenly across concurrent intermediate jobs without
	// starving single-job or idle drains.
	if intermediate {
		if concurrent := int(s.activeJobs.Load()); concurrent > 1 {
			coresLimit = max(1, coresLimit/concurrent)
		}
	}
	n := mergeRangeCount(rows, coresLimit, len(runs), s.opts.BlockRows)
	rm := &rangeMerges{s: s, srcs: srcs, runs: len(runs), opts: s.partOptions(), lone: lone, workerPool: s.workerPool, targetLoc: targetLoc}
	rm.opts.Intermediate = intermediate
	if intermediate && targetLoc == manifest.LocationLocal && tier+1 < s.mergePolicy().DeferWordIndexTier &&
		(!rm.opts.NoWordIndex || !rm.opts.NoNgramFilter || rm.opts.Dictionary || rm.opts.ZstdDict) {
		rm.opts.DeferredIndexes = true
		rm.opts.NoWordIndex = true
		rm.opts.NoNgramFilter = true
		rm.opts.Dictionary = false
		rm.opts.ZstdDict = false
		if s.opts.FlushLevel != 0 {
			rm.opts.Level = s.opts.FlushLevel
		}
	}
	if rm.opts.FilterGroupBlocks == 0 {
		rm.opts.FilterGroupBlocks = part.CompactFilterGroupBlocks
	}
	if rm.opts.FilterGroupBytes == 0 {
		rm.opts.FilterGroupBytes = part.CompactFilterGroupBytes
	}
	// Final or non-deferred writers must re-encode flushed blocks and any
	// deferred-index parts so word lists, n-gram filters, dictionaries, and
	// the configured compression level are built.
	if !rm.opts.DeferredIndexes {
		rewrite := make(map[*part.Part]bool, len(srcs))
		for i, h := range inputs {
			if h.Tier == 0 || h.MetaDeferredIndexes() || srcs[i].DeferredIndexes() {
				rewrite[srcs[i]] = true
			}
		}
		rm.opts.Stored = func(p *part.Part) bool { return !rewrite[p] }
	}
	if err := rm.plan(s.mergeCtx, n); err != nil {
		if errors.Is(err, ErrMergeMemory) && len(runs) > 2 {
			// Release input mapping leases before splitting into smaller sub-merges.
			releaseLeases(leases)
			leases = nil
			// Leave an unmatched run for the next turn. Each commit
			// replaces only its own inputs and strictly reduces the count.
			mid := (len(runs) + 1) / 2
			if err := s.mergeRuns(runs[:mid], intermediate, false); err != nil {
				return err
			}
			if len(runs)-mid < 2 {
				return nil
			}
			return s.mergeRuns(runs[mid:], intermediate, false)
		}
		if s.closed.Load() {
			return errStopped
		}
		var memory *MergeMemoryError
		if errors.As(err, &memory) {
			memory.run = runs[0].id
		}
		return err
	}
	rm.meta = PartMeta{Run: s.dir.NewRun(), Tier: tier + 1, Partition: runs[0].partition}
	// Commit takes ownership of all output files, even on failure.
	defer func() {
		abortFiles(rm.files)
	}()
	err = rm.run(s.mergeCtx, s.cores)
	if err != nil || s.closed.Load() {
		if err == nil || errors.Is(err, context.Canceled) {
			return errStopped
		}
		return err
	}
	if beforeMergeCommit != nil {
		beforeMergeCommit(rm.meta)
	}
	files := rm.files
	rm.files = nil
	added, err := s.dir.Commit(files, inputs)
	if err == nil {
		runsRetired := max(0, len(runs)-1)
		if lone && runsRetired == 0 {
			runsRetired = 1
		}
		s.opts.Admission.ObserveMergeDrain(time.Since(started), max(0, len(inputs)-len(added)), runsRetired)
		s.countRuns()
	}
	if s.opts.WriteObserver != nil {
		elapsed := time.Since(started)
		if err == nil {
			var read, written int64
			for _, h := range inputs {
				read += int64(h.Size())
			}
			for _, f := range files {
				written += f.size
			}
			s.opts.WriteObserver.ObserveMerge(elapsed, read, written)
		}
		s.emitPartHandles("merge", added, inputs, elapsed, 0, err)
	}

	return err
}

// minStolenRows is the least a range merge takes from another: as much as
// the least part of a merged run holds, in halves.
const minStolenRows = mergedPartRows / 2

// mergeRange is a (sort key, timestamp) range that one range merge covers:
// from lo to hi as it began, and up to end once others have taken the rest.
type mergeRange struct {
	lo, hi, end part.Bound
	limit       *part.RangeLimit
	bytes       int64
	blockRows   int
}

type rangedPartFile struct {
	lo   part.Bound
	file *PartFile
}

// rangeMerges is the range merges of one merge. A range merge that ends
// while no range is left to start takes the end of what the range merge with
// the most rows left still has to do, so that no core waits for the last
// range.
type rangeMerges struct {
	s           *Store
	srcs        []*part.Part
	runs        int
	samples     *part.KeySamples
	minPartRows int
	opts        part.Options
	meta        PartMeta
	targetLoc   manifest.Location
	// before, stop, onError and unparked customize staged load merges; zero
	// values keep the background merger's giveWay and open-file defaults.
	before      func() error
	stop        func() bool
	onError     func(error)
	unparked    bool
	lone        bool
	workerPool  *MergeWorkerPool
	acquireCore func() (func(), bool)

	// mu guards ranges, the ends of the ranges and started, which is set
	// once every first range has begun. A thief holds it while the range
	// merge it takes from answers, so a range merge does not take it before
	// it ends.
	mu      sync.Mutex
	ranges  []*mergeRange
	started bool

	filesMu sync.Mutex
	files   []*PartFile
	outputs []rangedPartFile
	errs    []error
}

// plan checks every initial range before creating output. A range that
// cannot run alone needs fewer inputs, not a longer wait for other ranges.
// A pair (or a single flushed run) can still use a smaller output block.
func (rm *rangeMerges) plan(ctx context.Context, n int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var acquire func(context.Context) (func(), error)
	planWorkers := runtime.GOMAXPROCS(0)
	if rm.workerPool != nil {
		planWorkers = max(1, rm.workerPool.MaxCap())
		acquire = func(ctx context.Context) (func(), error) {
			if err := rm.workerPool.Acquire(ctx); err != nil {
				return nil, err
			}
			return rm.workerPool.Release, nil
		}
	} else if rm.s.opts.MergeWorkers != nil {
		ch := rm.s.opts.MergeWorkers
		planWorkers = max(1, cap(ch))
		acquire = func(ctx context.Context) (func(), error) {
			select {
			case ch <- struct{}{}:
				return func() { <-ch }, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	var cuts []part.Bound
	if n > 1 {
		rm.samples = part.SampleMergeKeysWithOptions(ctx, rm.srcs, n, part.SampleOptions{
			Budget:  rm.s.opts.MergeBudget,
			Workers: planWorkers,
			Acquire: acquire,
		})
		if err := rm.samples.Err(); err != nil {
			return err
		}
		cuts = rm.samples.BoundCuts(n)
	}
	budget := rm.s.opts.MergeBudget
	rm.opts.DictionaryBudget = budget
	var lo part.Bound
	for _, hi := range append(cuts, part.Bound{}) {
		rm.ranges = append(rm.ranges, &mergeRange{
			lo: lo, hi: hi, end: hi,
			limit:     &part.RangeLimit{},
			blockRows: rm.s.opts.BlockRows,
		})
		lo = hi
	}
	if rm.samples != nil && len(rm.ranges) > 0 {
		rm.minPartRows = (rm.samples.Total() / len(rm.ranges)) / 3
	}
	estimates := make([]part.MergeEstimate, len(rm.ranges))
	err := sideBySide(len(rm.ranges), planWorkers, func(i int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if acquire != nil {
			release, aerr := acquire(ctx)
			if aerr != nil {
				return aerr
			}
			defer release()
		}
		var e error
		estimates[i], e = part.EstimateMergeBoundsWithContext(ctx, rm.srcs, rm.ranges[i].lo, rm.ranges[i].hi, rm.opts.Dictionary)

		return e
	})
	if err != nil {
		return err
	}
	rangeCap := budget.BaseLimit()
	if rangeCap <= 0 {
		rangeCap = budget.Limit()
	}
	for i, r := range rm.ranges {
		if rm.runs <= 2 {
			r.blockRows, r.bytes = estimates[i].Fit(r.blockRows, rangeCap)
		} else {
			r.bytes = estimates[i].Bytes(r.blockRows)
		}
		if r.bytes > rangeCap {
			return &MergeMemoryError{Need: r.bytes, Limit: rangeCap}
		}
	}

	return nil
}

// run uses the load's core gate for staged merges and the store's for
// background work. Neither holds a core while waiting for memory.
func (rm *rangeMerges) run(ctx context.Context, cores chan struct{}) (err error) {
	budget := rm.s.opts.MergeBudget
	pool := rm.workerPool
	if pool != nil {
		rm.acquireCore = pool.acquirer(budget)
	} else {
		rm.acquireCore = coreGate(cores).acquirer(budget)
	}
	var wg sync.WaitGroup
	// All writers must stop before any output can be aborted, even if
	// launching a later range panics.
	defer func() {
		wg.Wait()
		err = errors.Join(append(rm.errs, err)...)
		if err != nil {
			abortFiles(rm.files)
			rm.files = nil
			rm.outputs = nil

			return
		}
		slices.SortFunc(rm.outputs, func(a, b rangedPartFile) int {
			return compareLowerBounds(a.lo, b.lo)
		})
		rm.files = rm.files[:0]
		for _, out := range rm.outputs {
			rm.files = append(rm.files, out.file)
		}
	}()
	defer recoverWrite(&err)
	for _, r := range rm.ranges {
		if rm.stop != nil && rm.stop() {
			break
		}
		if err = budget.acquire(ctx, r.bytes); err != nil {
			break
		}
		if pool != nil {
			if err = pool.Acquire(ctx); err != nil {
				budget.Release(r.bytes)
				break
			}
		} else {
			select {
			case cores <- struct{}{}:
			case <-ctx.Done():
				budget.Release(r.bytes)
				err = ctx.Err()
			}
			if err != nil {
				break
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				if pool != nil {
					pool.Release()
				} else {
					<-cores
				}
			}()
			rm.work(r)
		}()
	}
	started := err == nil && rm.samples != nil && (rm.stop == nil || !rm.stop())
	rm.mu.Lock()
	rm.started = started
	rm.mu.Unlock()
	return err
}

// work merges r and then the ranges it takes from others.
func (rm *rangeMerges) work(r *mergeRange) {
	var err error
	defer func() {
		if err != nil {
			rm.filesMu.Lock()
			rm.errs = append(rm.errs, err)
			rm.filesMu.Unlock()
			if rm.onError != nil {
				rm.onError(err)
			}
		}
	}()
	defer recoverWrite(&err)
	for r != nil {
		if err = rm.merge(r); err != nil {
			return
		}
		r = rm.steal()
	}
}

// merge writes the rows of r to a part of its own.
func (rm *rangeMerges) merge(r *mergeRange) error {
	defer rm.s.opts.MergeBudget.Release(r.bytes)
	// A thief may be waiting even if we never reach MergeBoundsLimit.
	defer r.limit.End()
	pf, err := rm.s.dir.CreateAt(rm.targetLoc)
	if err != nil {
		return err
	}
	pf.Meta = rm.meta
	before := rm.before
	if before == nil {
		before = rm.s.giveWay
	}
	pf.BeforeWrite(before)
	rm.filesMu.Lock()
	rm.files = append(rm.files, pf)
	rm.filesMu.Unlock()
	opts := rm.opts
	opts.MergeBytes = r.bytes
	if !rm.lone && !(rm.opts.Intermediate && rm.s.activeJobs.Load() > 1) {
		opts.AcquireCore = rm.acquireCore
	}
	opts.RecentRows = len(opts.SortKey) > 0
	var out io.Writer = pf
	var aw *asyncPartWriter
	if rm.s.opts.MergeBudget.TryAcquire(asyncWriteReserve) {
		aw = newAsyncPartWriter(pf)
		aw.admission = rm.s.opts.Admission
		out = aw
		defer func() {
			aw.Abort()
			rm.s.opts.MergeBudget.Release(asyncWriteReserve)
		}()
	}
	w, _ := runWriters.Get().(*part.Writer)
	if w == nil {
		w = part.NewWriter(out, opts)
	} else {
		w.Reset(out, opts)
	}
	if err := part.MergeBoundsLimit(w, rm.srcs, r.blockRows, r.lo, r.hi, r.limit); err != nil {
		return err
	}

	if err := w.Close(); err != nil {
		return err
	}
	if aw != nil {
		if err := aw.Close(); err != nil {
			return err
		}
	}
	rows, _, _, _ := w.Counts()
	if rows == 0 {
		runWriters.Put(w)
		rm.filesMu.Lock()
		if idx := slices.Index(rm.files, pf); idx >= 0 {
			rm.files = slices.Delete(rm.files, idx, idx+1)
		}
		rm.filesMu.Unlock()
		pf.Abort()

		return nil
	}
	rm.s.countWrites(rm.meta.Tier, w)
	needsRecent := w.NeedsRecentFallback()
	runWriters.Put(w)
	if needsRecent {
		if err := pf.writeRecentFields(); err != nil {
			return err
		}
	}
	if rm.unparked {
		if err := pf.closeUnparked(); err != nil {
			return err
		}
	}
	rm.filesMu.Lock()
	rm.outputs = append(rm.outputs, rangedPartFile{lo: r.lo, file: pf})
	rm.filesMu.Unlock()

	return nil
}

// steal returns the end of the rows left to the range merge that has the
// most of them, which it gives up, sized so that both finish together, or
// nil when every first range has not begun yet or none has rows enough left.
func (rm *rangeMerges) steal() *mergeRange {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	if !rm.started {
		return nil
	}
	below := func(b part.Bound) int {
		if b.Empty() {
			return 0
		}

		return rm.samples.RowsBelowBound(b)
	}
	minTake := max(minStolenRows, rm.minPartRows)
	// A range merge refuses a bound it has passed, and has passed more of its
	// range at the next try.
	for range len(rm.ranges) {
		if rm.s.closed.Load() || (rm.stop != nil && rm.stop()) {
			return nil
		}
		var victim *mergeRange
		most := 0
		for _, r := range rm.ranges {
			left := rm.samples.RowsBelowBound(r.end) - below(r.lo) - int(r.limit.Rows())
			if left > most {
				victim, most = r, left
			}
		}
		if victim == nil {
			return nil
		}
		// A range merge begins by decoding a block of every run, which costs
		// about what merging an eighth of a block's rows does.
		take := (most - rm.runs*rm.s.opts.BlockRows/8) / 2
		if take < minTake {
			return nil
		}
		cut := rm.samples.BoundNear(below(victim.lo)+int(victim.limit.Rows())+most-take, take/16)
		if cut.Empty() || (!victim.lo.Empty() && cut.Compare(victim.lo) <= 0) || (!victim.end.Empty() && cut.Compare(victim.end) >= 0) {
			return nil
		}
		// The tail is a subset of the victim's original range. Secure
		// the same allowance before asking it to give up that tail.
		if !rm.s.opts.MergeBudget.TryAcquire(victim.bytes) {
			return nil
		}
		if victim.limit.LowerBound(cut) {
			r := &mergeRange{lo: cut, hi: victim.end, end: victim.end, limit: &part.RangeLimit{}, bytes: victim.bytes, blockRows: victim.blockRows}
			victim.end = cut
			rm.ranges = append(rm.ranges, r)

			return r
		}
		rm.s.opts.MergeBudget.Release(victim.bytes)
	}

	return nil
}

// countRuns notes the number of runs in the table that merges are to take.
func (s *Store) countRuns() {
	// Serialize the snapshot with publication so concurrent flushes cannot
	// restore stale counts after a later merge or partition drop.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	due, scheduled := s.runCounts(snap.Parts())
	s.scheduled.Store(int64(scheduled))
	s.publishDebt(len(snap.Parts()), due)
	if s.workerPool != nil && s.HasMergeBacklog() {
		s.workerPool.Notify()
	}
}

func (s *Store) publishDebt(parts, runs int) {
	previousParts, previousRuns := s.CommittedParts(), s.RunsDue()
	s.committedParts.Store(int64(parts))
	s.due.Store(int64(runs))
	s.opts.Admission.change(parts-previousParts, runs-previousRuns)
}

// pressingBytes is the input in Append's buffers from which a flush is
// near enough for merges to leave it the disk.
const pressingBytes = 16 << 20

// errStopped is what a merge returns when the store closed while it ran.
var errStopped = errors.New("colstore: merge stopped by Close")

// giveWay runs before every write of a merge: it holds the merge back while
// rows wait in the buffers for a flush or a flush is writing them, until
// schedulable tiered runs reach half the backlog watermark (where worker
// permits begin ramping up), and stops the merge once the store closes.
func (s *Store) giveWay() error {
	for (s.flushWrites.Load() > 0 || s.buffered.Load() >= pressingBytes) && !s.closed.Load() {
		backlog := s.mergePolicy().Backlog
		if backlog <= 0 || s.ScheduledRuns() >= max(1, backlog/2) || s.opts.Admission.Active() || s.opts.MergeBudget.draining.Load() != 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if s.closed.Load() {
		return errStopped
	}

	return nil
}

// maxCountedTier is the highest tier whose writes are counted apart; higher
// tiers count with it.
const maxCountedTier = 7

// tierCounts holds what the parts written at one tier held.
type tierCounts struct {
	parts, rows, blocks, copied, indexed atomic.Int64
}

// TierWrites tells what the parts written at a tier since the store opened
// held: their rows and blocks, the blocks taken over as their source stored
// them, and those whose lists of words were built.
type TierWrites struct {
	Tier                                 int
	Parts, Rows, Blocks, Copied, Indexed int64
}

// countWrites adds the part that w wrote at tier to the counts.
func (s *Store) countWrites(tier int, w *part.Writer) {
	rows, blocks, copied, indexed := w.Counts()
	c := &s.writes[min(max(tier, 0), maxCountedTier)]
	c.parts.Add(1)
	c.rows.Add(int64(rows))
	c.blocks.Add(int64(blocks))
	c.copied.Add(int64(copied))
	c.indexed.Add(int64(indexed))
}

// Writes returns, by tier, what the parts that the store wrote since it
// opened held, for the tiers it wrote at.
func (s *Store) Writes() []TierWrites {
	var out []TierWrites
	for t := range s.writes {
		c := &s.writes[t]
		if n := c.parts.Load(); n > 0 {
			out = append(out, TierWrites{Tier: t, Parts: n, Rows: c.rows.Load(), Blocks: c.blocks.Load(),
				Copied: c.copied.Load(), Indexed: c.indexed.Load()})
		}
	}

	return out
}
