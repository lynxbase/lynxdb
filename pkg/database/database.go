// Package database is the database of a LynxDB server: indexes kept by the
// columnar core, PPL queries run as jobs, and retention.
package database

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// DefaultSource is the index that a query without a source reads and that
// ingest without an index writes.
const DefaultSource = "main"

// DefaultTimeFields are the fields whose value becomes the time of an event,
// tried in their order.
var DefaultTimeFields = []string{"_time", "timestamp", "@timestamp", "time", "ts"}

// DefaultPartition is the span of time whose events are kept apart, so that
// retention drops whole spans.
const DefaultPartition = 24 * time.Hour

// Config sets up a database.
type Config struct {
	// WriteObserver receives flush and merge observations across all indexes.
	WriteObserver colstore.WriteObserver
	// Dir holds the indexes; an empty Dir keeps them in a temporary
	// directory that Close removes.
	Dir string
	// DataDir is the enclosing server data directory, excluded from partition
	// archive paths. When empty, the directory holding the indexes is excluded.
	DataDir string
	// Retention is the default age limit. Zero disables age-based expiry.
	Retention time.Duration
	// MaxBytes limits the combined size of committed index parts. Zero disables the limit.
	MaxBytes int64
	// MinFreeSpace pauses ingest below this many available bytes. Zero checks only after a full disk.
	MinFreeSpace int64
	// SpillDir holds out-of-core spill scratch chunks; empty defaults to <data_dir>/spill.
	SpillDir string
	// MaxSpillBytes caps disk bytes held by out-of-core spill files; zero auto-sizes to
	// min(64 GiB, 50% of free space on SpillDir).
	MaxSpillBytes int64
	// ColdLocalDir is an optional second local volume for older partitions. Empty disables cold local tiering.
	ColdLocalDir string
	// ColdLocalAfter moves closed partitions older than this duration to ColdLocalDir (0 = disabled).
	ColdLocalAfter time.Duration
	// ColdLocalOnMissing selects fail (default) or set_aside when ColdLocalDir is missing at startup.
	ColdLocalOnMissing colstore.ColdVolumePolicy
	// HotMaxBytes triggers hot-to-cold offload above HotMaxBytes*(1-MoveFactor) (0 = disabled).
	HotMaxBytes int64
	// MoveFactor sets the headroom fraction on HotMaxBytes (0.0 <= MoveFactor < 1.0).
	MoveFactor float64
	// TierBandwidthLimit optionally caps partition copy throughput in bytes/sec (0 = unlimited).
	TierBandwidthLimit int64
	// TierObserver optionally receives partition tier move observations for Prometheus metrics.
	TierObserver tier.TierObserver
	// MergeMemory sets the byte budget shared by merges across all indexes. Zero selects it automatically.
	MergeMemory int64
	// MergeWorkers sets the explicit server-wide background merge worker cap
	// across all indexes. Zero enables automatic adaptive pacing.
	MergeWorkers int
	// MergePolicy configures live-reloadable merge concurrency, fan-in,
	// backlog pacing, and deferred indexing controls.
	MergePolicy colstore.MergePolicy
	// MaxOpenFDs bounds open local part and sidecar file descriptors across all indexes (0 = unlimited).
	MaxOpenFDs int
	// MaxMappedParts bounds active local mapped parts and sidecars across all indexes (0 = unlimited).
	MaxMappedParts int
	// Catalog optionally binds index creation, deletion, and settings updates
	// to an S3 CAS catalog assigning immutable ULID index_id directories.
	Catalog *manifest.S3Catalog
	// StorageMode selects local (default), hybrid, or s3_primary storage.
	StorageMode colstore.StorageMode
	// ObjStore provides S3-compatible object storage for hybrid and s3_primary modes.
	ObjStore objstore.Store
	// CircuitBreaker tracks object store availability for health checks and tier pacing.
	CircuitBreaker *objstore.CircuitBreaker
	// L1Cache and NVMeCache back remote TieredReader reads and write-through warming.
	L1Cache      *cache.L1Cache
	NVMeCache    *cache.NVMeCache
	WriteThrough bool
	// OnUnavailable selects fail (default) or partial when cold S3 parts are unreachable.
	OnUnavailable colstore.OnUnavailablePolicy
	// S3ColdAfter offloads quiet closed partitions older than this to S3 in hybrid mode.
	S3ColdAfter time.Duration
	// StagingMaxBytes caps local NVMe outage staging in s3_primary mode.
	StagingMaxBytes int64
	// GCGracePeriod sets the S3 manifest deferred GC grace period (0 = default 1h).
	GCGracePeriod time.Duration
	// LedgerRetention controls how long committed LoadLedgerEntry records are
	// retained across manifest rewrites (0 = default 30d).
	LedgerRetention time.Duration
	// ColdRecompactRatio triggers range-scoped cold re-compaction when delta rows
	// exceed this fraction of cold rows (0 = default 0.125).
	ColdRecompactRatio float64
	// ColdRecompactMaxDeltas triggers range-scoped cold re-compaction above this
	// many delta runs in one cold partition (0 = default 8).
	ColdRecompactMaxDeltas int
	// ColdRecompactAfter triggers range-scoped cold re-compaction after this
	// quiet duration on a cold partition (0 = default 24h, negative disables).
	ColdRecompactAfter time.Duration
	// StorageIOBudget optionally supplies a shared server-wide tier copy/upload budget.
	StorageIOBudget *tier.StorageIOBudget
	// MaxQueryWorkers caps per-query scan parallelism. Zero uses GOMAXPROCS
	// when idle and 3/4 of GOMAXPROCS under active ingest pressure.
	MaxQueryWorkers int
	// Partition, TimeFields, SortKey, PartDictionary and NoWordIndex are
	// the settings that an index created by ingest, or with a request that
	// leaves them out, takes; an index keeps its settings from then on.
	//
	// Partition is the span of time whose events are kept apart; zero
	// means DefaultPartition.
	Partition time.Duration
	// FlushInterval is the longest that appended events wait before they
	// are written; zero means the store's own default.
	FlushInterval time.Duration
	// FlushBytes triggers an asynchronous flush once buffered input reaches
	// this threshold (clamped to effective BufferBytes); zero follows effective
	// BufferBytes while keeping defaultFlushBytes (128 MiB) as shred target.
	FlushBytes int64
	// BufferBytes caps buffered input bytes per index store before room
	// backpressure (clamped to RootPool.Ingest headroom); zero derives 8 * FlushBytes.
	BufferBytes int64
	// FlushPartMinRows sets the minimum rows per Tier-0 part cut from a
	// flushed partition run; zero uses 4 * BlockRows (65,536).
	FlushPartMinRows int
	// FlushMaxParts caps the maximum Tier-0 parts cut from one flushed
	// partition run; zero uses 4 * GOMAXPROCS.
	FlushMaxParts int
	// TimeFields name the fields whose value becomes the time of an event;
	// nil means DefaultTimeFields.
	TimeFields []string
	// SortKey names the fields that order the rows of an index; empty
	// keeps the order of time.
	SortKey []string
	// PartDictionary gives the parts of an index a dictionary of their own
	// for the string columns whose values repeat across their blocks.
	PartDictionary bool
	ZstdDict       bool
	ZstdDictSize   int
	// NoWordIndex leaves the large text columns of the parts of an index
	// without lists of their frequent words.
	NoWordIndex bool
	// NoNgramFilter leaves the blocks of the parts of an index without 4-gram
	// filters for substring searches.
	NoNgramFilter bool
	// MaxColumns bounds physical columns per batch for new indexes (256..65536;
	// zero uses shred.DefaultMaxColumns).
	MaxColumns int
	// FoldIndexedAttributes folds flattened numbered-array keys into KindVariant
	// arrays for new indexes.
	FoldIndexedAttributes bool
	// DefaultPresetForIndex, when set, returns a named preset applied when an
	// append auto-creates a missing index without an explicit context preset.
	DefaultPresetForIndex func(index string) string
	// MaxConcurrent bounds the queries that run at once; zero means no
	// bound.
	MaxConcurrent int
	// MaxConcurrentPerKey sets the server-wide work-conserving per-key cap;
	// zero leaves keys without an explicit override uncapped.
	MaxConcurrentPerKey int
	// MaxQueued caps the queries waiting for an execution slot; zero restores
	// immediate rejection when MaxConcurrent is reached.
	MaxQueued int
	// QueueTimeout limits how long a query waits in the admission queue before
	// failing with ErrQueryQueueTimeout; zero restores immediate rejection.
	QueueTimeout time.Duration
	// KeyQuota resolves per-key strict concurrency caps and names for FairQueueScheduler.
	KeyQuota KeyQuotaProvider
	// Scheduler optionally overrides the default FairQueueScheduler.
	// Reserved for downstream open-core multi-tenant SLA/RBAC schedulers.
	Scheduler AdmissionScheduler
	// AdmissionObserver optionally receives admission wait and rejection events.
	AdmissionObserver AdmissionObserver
	// MaxMemory caps the memory a single query may hold; zero means no limit.
	MaxMemory int64
	// ResultCacheBytes caps the memory reused partial aggregates may hold;
	// zero disables result reuse.
	ResultCacheBytes int64
	// QueryTimeout limits execution after admission. Zero means unlimited.
	QueryTimeout time.Duration
	// MaxTimeRange limits the widest time range any scan of a query may cover.
	// Zero disables the server-wide limit (per-index overrides still apply).
	MaxTimeRange time.Duration
	// JobTTL is how long a finished job stays; zero means five minutes.
	JobTTL time.Duration
	// RootPool anchors server-wide memory pools (Ingest, Merge, Cache,
	// Query) to the process effective memory limit. Nil leaves standalone
	// callers without server-wide pool accounting.
	RootPool *mem.RootPool
	// IngestBufferWaitTimeout bounds how long ingest waits when RootPool.Ingest
	// is full. Zero uses colstore.DefaultIngestBufferWaitTimeout (5s); a
	// negative value rejects immediately.
	IngestBufferWaitTimeout time.Duration
	// IngestBudgetObserver optionally receives ingest buffer wait and
	// rejection observations.
	IngestBudgetObserver colstore.IngestBudgetObserver
	Backpressure         colstore.BackpressureConfig
	BackpressureObserver colstore.BackpressureObserver
	// MaxIndexes optionally caps the number of indexes in the database;
	// zero leaves index count unlimited.
	MaxIndexes int
	// Durability selects the server-wide default ingest durability mode
	// (DurabilityMemory, DurabilityLocalWAL, or DurabilityS3Durable).
	Durability wal.Durability
	// WALDir overrides the local WAL directory (empty defaults to <DataDir>/wal).
	WALDir string
	// WALBatchBytes overrides WAL group-commit uncompressed byte threshold (0 = mode default).
	WALBatchBytes int
	// WALCommitInterval overrides WAL group-commit wait interval (0 = mode default).
	WALCommitInterval time.Duration
	// WALSegmentBytes overrides local WAL segment rotation size (0 = 64 MiB).
	WALSegmentBytes int64
	// WALObjStore optionally supplies a dedicated S3 object store for s3_durable
	// WAL (e.g., an S3 Express One Zone directory bucket); nil falls back to ObjStore.
	WALObjStore objstore.Store
	// WALS3Bucket and WALS3Endpoint select S3 Express One Zone defaults when applicable.
	WALS3Bucket   string
	WALS3Endpoint string
	// WALS3Prefix optionally scopes _wal/ keys under a bucket prefix.
	WALS3Prefix string
	// WALObserver optionally receives WAL commit, error, and truncation telemetry.
	WALObserver wal.Observer
	// CustomWAL optionally overrides the WAL implementation (open-core extension seam
	// for enterprise KMS-encrypted or Raft-replicated WAL wrappers).
	CustomWAL wal.WAL
	// SystemTables configures the system.* catalog and operational log tables (#486).
	SystemTables config.SystemTablesConfig
	// RegisterSystemTables optionally registers additional declarative TableSpecs
	// into the database's system.* catalog prior to Bootstrap.
	RegisterSystemTables func(reg *sysdb.Registry)
	// ShutdownTimeout bounds how long Close waits to flush persisted system.*
	// log buffers (0 defaults to 30s).
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
}

// ErrTooManyQueries reports a query refused because MaxConcurrent queries
// run.
var ErrTooManyQueries = errors.New("database: too many concurrent queries")

// DB is an open database.
type DB struct {
	cfg  Config
	core *columnar.DB
	log  *slog.Logger

	ingestBudget        *colstore.IngestBudget
	mergeBudget         *colstore.MergeBudget
	walTracker          *walTracker
	walMu               sync.Mutex
	walClosed           atomic.Bool
	localWAL            atomic.Pointer[wal.LocalWAL]
	s3WAL               atomic.Pointer[wal.S3WAL]
	lastLocalTruncated  atomic.Uint64
	lastS3Truncated     atomic.Uint64
	lastCustomTruncated atomic.Uint64
	spillQuota          *spill.DiskQuota
	spillStore          *spill.LocalStore
	tierManager         *tier.Manager
	ioBudgetMu          sync.Mutex
	storageIOBudget     *tier.StorageIOBudget
	scheduler           AdmissionScheduler
	fastScheduler       *FairQueueScheduler
	resultCache         *exec.ResultCache
	jobs                jobs
	storageJobs         storageJobs
	maxMemory           atomic.Int64
	queryTimeout        atomic.Int64
	maxTimeRange        atomic.Int64
	timeRangeActive     atomic.Int64
	timeRangeMu         sync.Mutex
	retentionMu         sync.Mutex
	retention           RetentionStats
	pressure            atomic.Pointer[pressure]
	spaceUnknown        atomic.Bool
	coldLowSpace        atomic.Bool
	coldSpaceUnk        atomic.Bool
	freeSpaceFn         func(dir string) (uint64, error)
	// expired counts the events refused for being older than the
	// retention, and told how many of them the log has reported.
	expired atomic.Int64
	told    int64

	stop            chan struct{}
	wg              sync.WaitGroup
	once            sync.Once
	lakeMu          sync.RWMutex
	lakeCatalog     lake.Catalog
	lakeIndexers    *indexer.LakeIndexerManager
	lakeCleanupFn   func()
	startedAt       time.Time
	sysMgr          atomic.Pointer[sysdb.Manager]
	sysSources      atomic.Pointer[sysdb.DataSources]
	directProcs     directProcTracker
	logQueriesMinMs atomic.Int64
}

// Open opens the database in cfg.Dir and starts its retention.
func Open(cfg Config) (*DB, error) {
	if cfg.Partition <= 0 {
		cfg.Partition = DefaultPartition
	}
	if cfg.TimeFields == nil {
		cfg.TimeFields = DefaultTimeFields
	}
	if cfg.JobTTL <= 0 {
		cfg.JobTTL = 5 * time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	db := &DB{cfg: cfg, walTracker: newWALTracker(), stop: make(chan struct{}), freeSpaceFn: freeSpace, startedAt: time.Now().UTC()}
	db.log = slog.New(&sysErrorSlogHandler{inner: cfg.Logger.Handler(), db: db})
	writeObs := &combinedWriteObserver{base: cfg.WriteObserver, db: db}
	var cachePool *mem.BytePool
	var ingestBudget *colstore.IngestBudget
	var mergeBudget *colstore.MergeBudget
	if cfg.RootPool != nil {
		cachePool = cfg.RootPool.Cache
		if cfg.RootPool.Ingest != nil {
			ingestBudget = colstore.NewIngestBudget(colstore.IngestBudgetConfig{
				Pool:        cfg.RootPool.Ingest,
				WaitTimeout: cfg.IngestBufferWaitTimeout,
				Observer:    cfg.IngestBudgetObserver,
			})
		}
		if cfg.RootPool.Merge != nil {
			if cfg.MergeMemory > 0 {
				if clamped := cfg.RootPool.ConfigureMergeLimit(cfg.MergeMemory); clamped {
					cfg.Logger.Warn("storage.merge_memory exceeds effective memory limit; clamping",
						"configured_bytes", cfg.MergeMemory,
						"effective_limit_bytes", cfg.RootPool.EffectiveLimit)
				}
			}
			mergeBudget = colstore.NewMergeBudgetWithPool(cfg.RootPool.Merge)
		}
	}
	db.ingestBudget = ingestBudget
	db.mergeBudget = mergeBudget
	db.resultCache = exec.NewResultCache(cfg.ResultCacheBytes, cachePool)
	if cachePool != nil {
		cachePool.SetEvictor(mem.ChainEvictor(cachePool.Evictor(), db.resultCache))
	}
	var mergePool *mem.BytePool
	if cfg.RootPool != nil {
		mergePool = cfg.RootPool.Merge
	}
	ioBudget := cfg.StorageIOBudget
	if ioBudget == nil && (cfg.ColdLocalDir != "" || (cfg.StorageMode != colstore.StorageModeLocal && cfg.ObjStore != nil)) {
		ioBudget = tier.NewStorageIOBudget(tier.DefaultIOBudgetBytes, mergePool, cfg.TierBandwidthLimit)
	}
	db.storageIOBudget = ioBudget
	var uploadFileFn colstore.UploadFileFunc
	if ioBudget != nil {
		uploadFileFn = ioBudget.UploadPartFile
	}
	core, err := columnar.Open(columnar.Config{
		Dir:                   cfg.Dir,
		ColdLocalDir:          cfg.ColdLocalDir,
		ColdLocalOnMissing:    cfg.ColdLocalOnMissing,
		Retention:             cfg.Retention,
		MaxIndexes:            cfg.MaxIndexes,
		MergeWorkers:          cfg.MergeWorkers,
		MergePolicy:           cfg.MergePolicy,
		MaxQueryWorkers:       cfg.MaxQueryWorkers,
		Catalog:               cfg.Catalog,
		StorageMode:           cfg.StorageMode,
		ObjStore:              cfg.ObjStore,
		L1Cache:               cfg.L1Cache,
		NVMeCache:             cfg.NVMeCache,
		WriteThrough:          cfg.WriteThrough,
		StagingMaxBytes:       cfg.StagingMaxBytes,
		GCGracePeriod:         cfg.GCGracePeriod,
		UploadPool:            mergePool,
		UploadFile:            uploadFileFn,
		MinPendingWALSeq:      db.walTracker.MinPending,
		IsPendingWALSeq:       db.walTracker.IsPending,
		OnWALSeqBuffered:      db.walTracker.Complete,
		DefaultPresetForIndex: cfg.DefaultPresetForIndex,
		Logger:                db.log,
		OnDamagedIndex: func(name string, err error) {
			db.log.Error("index unavailable at startup", "index", name, "error", err)
		},
		Backpressure:         cfg.Backpressure,
		BackpressureObserver: cfg.BackpressureObserver,
		MaxOpenFDs:           cfg.MaxOpenFDs,
		MaxMappedParts:       cfg.MaxMappedParts,
		Store: colstore.StoreOptions{
			WriteObserver:          writeObs,
			OnDiskFull:             db.noteFull,
			OnPartRetire:           db.resultCache.InvalidatePart,
			IngestBudget:           ingestBudget,
			MergeBudget:            mergeBudget,
			DataDir:                cfg.DataDir,
			MergeMemory:            cfg.MergeMemory,
			TimeFields:             cfg.TimeFields,
			SortKey:                cfg.SortKey,
			Partition:              cfg.Partition,
			ColdRecompactRatio:     cfg.ColdRecompactRatio,
			ColdRecompactMaxDeltas: cfg.ColdRecompactMaxDeltas,
			ColdRecompactAfter:     cfg.ColdRecompactAfter,
			FlushInterval:          cfg.FlushInterval,
			FlushBytes:             int(cfg.FlushBytes),
			BufferBytes:            int(cfg.BufferBytes),
			FlushPartMinRows:       cfg.FlushPartMinRows,
			FlushMaxParts:          cfg.FlushMaxParts,
			MaxColumns:             cfg.MaxColumns,
			FoldIndexedAttributes:  cfg.FoldIndexedAttributes,
			LedgerRetention:        cfg.LedgerRetention,
			Logger:                 db.log,
			// Merges rewrite flushed runs soon, at the level of merged parts.
			FlushLevel: part.LevelFastest,
			Part:       part.Options{Dictionary: cfg.PartDictionary, ZstdDict: cfg.ZstdDict, ZstdDictSize: cfg.ZstdDictSize, NoWordIndex: cfg.NoWordIndex, NoNgramFilter: cfg.NoNgramFilter},
		},
	})
	if err != nil {
		return nil, err
	}
	// Bodies kept for a load that a stop cut short are not loaded again.
	if err := os.RemoveAll(filepath.Join(core.Dir(), spoolDir)); err != nil {
		return nil, errors.Join(err, core.Close())
	}
	db.core = core
	if err := db.initAndReplayWAL(); err != nil {
		return nil, errors.Join(err, db.closeWAL(false), core.Close())
	}
	spillDataDir := cfg.DataDir
	if spillDataDir == "" {
		spillDataDir = core.Dir()
	}
	db.spillQuota = spill.NewDiskQuota(spill.QuotaConfig{
		SpillDir:      cfg.SpillDir,
		DataDir:       spillDataDir,
		MaxSpillBytes: cfg.MaxSpillBytes,
		MinFreeSpace:  cfg.MinFreeSpace,
	})
	db.spillStore = spill.NewLocalStore(spill.Config{
		Dir:        db.spillQuota.Dir(),
		ChunkBytes: spill.DefaultChunkBytes,
		Compress:   true,
		Quota:      db.spillQuota,
	})
	if removed, reclaimed, serr := db.spillStore.SweepStale(); serr != nil {
		db.log.Warn("spill stale sweep failed", "dir", db.spillStore.Dir(), "error", serr)
	} else if removed > 0 {
		db.log.Info("reclaimed orphaned spill files on startup",
			"dir", db.spillStore.Dir(), "files", removed, "bytes", reclaimed)
	}
	var localTier *tier.TierManager
	if cfg.ColdLocalDir != "" {
		localTier = tier.NewTierManager(tier.LocalTierConfig{
			Provider:       db.core,
			HotDir:         db.core.Dir(),
			ColdLocalDir:   cfg.ColdLocalDir,
			ColdLocalAfter: cfg.ColdLocalAfter,
			HotMaxBytes:    cfg.HotMaxBytes,
			MoveFactor:     cfg.MoveFactor,
			MinFreeSpace:   cfg.MinFreeSpace,
			Budget:         ioBudget,
			ColdPaused:     func() bool { return db.coldLowSpace.Load() || db.core.HasUnavailableColdVolume() },
			HotLowSpace:    func() bool { return db.pressure.Load() != nil },
			FreeSpace:      db.sampleFreeSpace,
			Observer:       cfg.TierObserver,
			Logger:         db.log,
		})
	}
	var s3Tier *tier.S3TierManager
	if cfg.StorageMode == colstore.StorageModeHybrid && cfg.ObjStore != nil {
		s3HotMax := cfg.HotMaxBytes
		// When cold_local_dir is also active, let cold_local_dir handle hot_max_bytes
		// unless s3.cold_after or emergency low-space triggers S3 offload.
		if cfg.ColdLocalDir != "" {
			s3HotMax = 0
		}
		s3Tier = tier.NewS3TierManager(tier.S3TierConfig{
			Provider: db.core,
			HotDir:   db.core.Dir(),
			Policy: tier.S3OffloadPolicy{
				ColdAfter:    cfg.S3ColdAfter,
				HotMaxBytes:  s3HotMax,
				MoveFactor:   cfg.MoveFactor,
				MinFreeSpace: cfg.MinFreeSpace,
			},
			Budget: ioBudget,
			S3Paused: func() bool {
				return cfg.CircuitBreaker != nil && cfg.CircuitBreaker.IsOpen()
			},
			HotLowSpace:  func() bool { return db.pressure.Load() != nil },
			FreeSpace:    db.sampleFreeSpace,
			Observer:     cfg.TierObserver,
			Logger:       db.log,
			OnSpaceFreed: db.checkSpace,
		})
	}
	if localTier != nil || s3Tier != nil {
		db.tierManager = tier.NewManager(ioBudget, localTier, s3Tier)
	}
	db.checkSpace()
	if db.tierManager != nil {
		db.tierManager.Start()
	}
	db.maxMemory.Store(cfg.MaxMemory)
	db.SetQueryTimeout(cfg.QueryTimeout)
	db.SetMaxTimeRange(cfg.MaxTimeRange)
	db.jobs.byID = map[string]*Job{}
	if cfg.Scheduler != nil {
		db.scheduler = cfg.Scheduler
		if fq, ok := cfg.Scheduler.(*FairQueueScheduler); ok {
			db.fastScheduler = fq
		}
	} else {
		var queryPool *mem.BytePool
		if cfg.RootPool != nil {
			queryPool = cfg.RootPool.Query
		}
		fq := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent:       cfg.MaxConcurrent,
			MaxConcurrentPerKey: cfg.MaxConcurrentPerKey,
			MaxQueued:           cfg.MaxQueued,
			QueueTimeout:        cfg.QueueTimeout,
			KeyQuota:            cfg.KeyQuota,
			QueryPool:           queryPool,
		})
		db.scheduler = fq
		db.fastScheduler = fq
	}
	db.core.SetQueryBusyProbe(func() bool { return db.ActiveQueries() > 0 })
	if err := db.initSysDB(); err != nil {
		if db.tierManager != nil {
			db.tierManager.Close()
		}
		if db.scheduler != nil {
			db.scheduler.Close()
		}
		if db.spillStore != nil {
			_ = db.spillStore.Close()
		}

		return nil, errors.Join(err, db.closeWAL(false), core.Close())
	}
	db.wg.Add(2)
	go db.watchSpace()
	go db.maintain()

	return db, nil
}

// AppendObjects adds the events of ndjson, one JSON object per line, to an
// index and returns what became of the lines; a line that is not a JSON
// object is rejected. An event whose partition the retention would drop at
// once is not stored and counts as expired.
func (db *DB) AppendObjects(index string, ndjson []byte) (colstore.Appended, error) {
	return db.appendRows(context.Background(), index, ndjson, colstore.Intake{})
}

// AppendObjectsContext is AppendObjects honoring ctx cancellation while
// waiting for shared ingest buffer headroom.
func (db *DB) AppendObjectsContext(ctx context.Context, index string, ndjson []byte) (colstore.Appended, error) {
	return db.appendRows(ctx, index, ndjson, colstore.Intake{})
}

// AppendLines is AppendObjects that keeps a line that is not a JSON object
// as an event holding the text in _raw.
func (db *DB) AppendLines(index string, lines []byte) (colstore.Appended, error) {
	return db.appendRows(context.Background(), index, lines, colstore.Intake{Text: true})
}

// AppendLinesContext is AppendLines honoring ctx cancellation while waiting
// for shared ingest buffer headroom.
func (db *DB) AppendLinesContext(ctx context.Context, index string, lines []byte) (colstore.Appended, error) {
	return db.appendRows(ctx, index, lines, colstore.Intake{Text: true})
}

// AppendLinesWithIntakeContext is AppendLinesContext with explicit intake options.
func (db *DB) AppendLinesWithIntakeContext(ctx context.Context, index string, lines []byte, in colstore.Intake) (colstore.Appended, error) {
	return db.appendRows(ctx, index, lines, in)
}

func (db *DB) appendRows(ctx context.Context, index string, lines []byte, in colstore.Intake) (colstore.Appended, error) {
	if index == "" {
		index = DefaultSource
	}
	if db.pressure.Load() != nil {
		done := colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}
		db.core.RecordIngest(index, done.IngestTotals(len(lines)))
		return done, ErrLowSpace
	}
	if db.cfg.StorageMode == colstore.StorageModeS3Primary && db.cfg.StagingMaxBytes > 0 &&
		(db.core.StagingFull() || db.core.StagingBacklogBytes() >= db.cfg.StagingMaxBytes) {
		done := colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}
		db.core.RecordIngest(index, done.IngestTotals(len(lines)))
		return done, colstore.ErrStagingFull
	}
	done, err := db.core.AppendRowsContext(ctx, index, lines, in)
	if err != nil {
		panicerr.ReportAll(db.log, "ingest panicked", err, "index", index)
	}
	if done.Expired > 0 {
		db.expired.Add(done.Expired)
	}

	return done, db.writeError(err)
}

// IngestBudget returns the shared ingest buffer budget, or nil when RootPool
// is not configured.
func (db *DB) IngestBudget() *colstore.IngestBudget { return db.ingestBudget }

// MergeBudget returns the shared merge memory budget backed by RootPool.Merge,
// or nil when RootPool is not configured.
func (db *DB) MergeBudget() *colstore.MergeBudget { return db.mergeBudget }

// SpillQuota returns the shared NVMe spill disk quota and free-space headroom
// guard coordinated with storage.min_free_space.
func (db *DB) SpillQuota() *spill.DiskQuota { return db.spillQuota }

// SetMaxQueryWorkers updates the explicit per-query scan worker cap; values
// <= 0 restore automatic adaptive sizing.
func (db *DB) SetMaxQueryWorkers(limit int) { db.core.SetMaxQueryWorkers(limit) }

// QueryWorkersCap returns the current effective per-query scan worker cap.
func (db *DB) QueryWorkersCap() int { return db.core.QueryWorkersCap() }

// MergeWorkersActive returns the number of active background merge workers.
func (db *DB) MergeWorkersActive() int { return db.core.MergeWorkersActive() }

// MergeWorkersLimit returns the current dynamic or explicit merge worker limit.
func (db *DB) MergeWorkersLimit() int { return db.core.MergeWorkersLimit() }

// MergeRunsBacklog counts runs due across open indexes, including inputs
// of active merges until their replacements commit.
func (db *DB) MergeRunsBacklog() int { return db.core.MergeRunsBacklog() }

// SetBackpressure replaces the live compaction admission thresholds.
func (db *DB) SetBackpressure(c colstore.BackpressureConfig) { db.core.SetBackpressure(c) }

// SetMergePolicy updates live merge scheduling policy, worker cap, and memory
// budget across open and future stores, returning whether memory was clamped.
func (db *DB) SetMergePolicy(policy colstore.MergePolicy, workers int, memory int64) (clamped bool) {
	if db.cfg.RootPool != nil {
		clamped = db.cfg.RootPool.ConfigureMergeLimit(memory)
	} else if db.mergeBudget != nil {
		if pool := db.mergeBudget.Pool(); pool != nil {
			if memory > 0 {
				pool.SetFixedLimit(memory)
			} else {
				pool.SetLimit(0)
			}
		}
	}
	db.mergeBudget.NotifyLimitChanged()
	db.core.SetMergePolicy(policy, workers)
	return clamped
}

// SetIngestBufferWaitTimeout updates the maximum wait when the shared ingest
// buffer pool is full. Values <= 0 reject immediately.
func (db *DB) SetIngestBufferWaitTimeout(d time.Duration) {
	db.ingestBudget.SetWaitTimeout(d)
}

// SetFlushPolicy applies live flush interval, byte threshold, and Tier-0 part
// cutting policy updates to all open and newly created index stores.
func (db *DB) SetFlushPolicy(policy colstore.FlushPolicy) {
	db.core.SetFlushPolicy(policy)
}

// RefreshFlushThresholds re-evaluates buffer headroom and flush triggers on
// all open stores after an ingest pool limit update.
func (db *DB) RefreshFlushThresholds() {
	db.core.RefreshFlushThresholds()
}

// SetPartPoolLimits dynamically updates the server-wide open local part FD
// and active mapped part limits, evicting excess unpinned mappings immediately.
func (db *DB) SetPartPoolLimits(maxOpenFDs, maxMappedParts int) {
	db.core.SetPartPoolLimits(maxOpenFDs, maxMappedParts)
}

// PartPoolStats returns live server-wide local part mapping pool statistics.
func (db *DB) PartPoolStats() colstore.PartPoolStats {
	return db.core.PartPoolStats()
}

// SetMaxIndexes updates the maximum allowed index count (0 = unlimited).
func (db *DB) SetMaxIndexes(limit int) {
	db.core.SetMaxIndexes(limit)
}

// RecordRefused counts events a receiver refused before appending to an existing index.
func (db *DB) RecordRefused(index string, count int64) {
	db.core.RecordIngest(index, colstore.IngestTotals{Refused: count})
}

// Expired returns the number of events refused since the database opened
// for being older than the retention.
func (db *DB) Expired() int64 { return db.expired.Load() }

// RetentionStats summarizes completed passes since open, including
// partitions removed by passes that failed on another index.
type RetentionStats struct {
	colstore.RemovalTotals
	Passes, FailedPasses uint64
	LastFinished         time.Time
	LastFailed           bool
	sizeEvents           uint64
	sizeBytes            int64
}

// RetentionStats returns a snapshot as of the last completed pass.
func (db *DB) RetentionStats() RetentionStats {
	db.retentionMu.Lock()
	defer db.retentionMu.Unlock()

	return db.retention
}

func (db *DB) recordRetention(removed []columnar.Removal, err error) {
	db.retentionMu.Lock()
	defer db.retentionMu.Unlock()
	st := &db.retention
	st.Passes++
	st.LastFinished = time.Now()
	st.LastFailed = err != nil
	if st.LastFailed {
		st.FailedPasses++
	}
	st.Partitions += uint64(len(removed))
	for _, p := range removed {
		st.Events += p.Events
		st.Bytes += p.Bytes
		if p.Reason != "age" {
			st.sizeEvents += p.Events
			st.sizeBytes += p.Bytes
		}
	}
}

// RemovedBySize reports events and bytes removed by both size limits since open.
func (db *DB) RemovedBySize() (uint64, int64) {
	st := db.RetentionStats()
	return st.sizeEvents, st.sizeBytes
}

// Sync makes the events appended so far durable.
func (db *DB) Sync() error { return db.writeError(db.core.Sync()) }

// SyncIndex makes the events appended to index so far durable.
func (db *DB) SyncIndex(index string) error { return db.writeError(db.core.SyncIndex(index)) }

// BufferedBytes counts input bytes waiting for a committed flush across all indexes.
func (db *DB) BufferedBytes() int64 { return db.core.BufferedBytes() }

// LargestIndexes returns statistics for the largest indexes and the number omitted.
func (db *DB) LargestIndexes(limit int) ([]columnar.IndexStats, int) {
	return db.core.LargestIndexes(limit)
}

// LargestIndexMetrics returns lock-free O(1) aggregate metrics for up to limit
// indexes ordered by committed bytes descending and reports how many were omitted.
func (db *DB) LargestIndexMetrics(limit int) ([]columnar.IndexMetrics, int) {
	return db.core.LargestIndexMetrics(limit)
}

// Stats describes every index in the order of their names.
func (db *DB) Stats() []columnar.IndexStats { return db.core.Stats() }

// Index describes an index; it reports false when there is no such index.
func (db *DB) Index(name string) (columnar.IndexStats, bool) { return db.core.Index(name) }

// UnavailableIndexes returns indexes set aside at startup, sorted by name.
func (db *DB) UnavailableIndexes() []columnar.UnavailableIndex { return db.core.UnavailableIndexes() }

// UnavailableIndexCount returns how many indexes were set aside at startup.
func (db *DB) UnavailableIndexCount() int { return db.core.UnavailableIndexCount() }

// UnavailableIndexError returns the error for a set-aside index, or nil if open/missing.
func (db *DB) UnavailableIndexError(name string) error { return db.core.UnavailableError(name) }

// DamagedPartCount returns how many live parts failed to read at runtime.
func (db *DB) DamagedPartCount() int { return db.core.DamagedPartCount() }

// DeleteIndex removes the index and reports its events and committed bytes.
func (db *DB) DeleteIndex(index string) (columnar.DeletedIndex, bool, error) {
	removed, found, err := db.core.DeleteIndex(index)
	if found {
		db.refreshTimeRangeActive()
		if db.hasAnyOpenWAL() {
			if serr := db.core.Sync(); serr == nil {
				db.truncateWAL(context.Background())
			}
		}
	}
	return removed, found, db.writeError(err)
}

// SetRetention changes an existing index's age limit. Nil restores the server default.
func (db *DB) SetRetention(index string, retention *time.Duration) (bool, error) {
	found, err := db.core.SetRetention(index, retention)
	return found, db.writeError(err)
}

// CreateIndex is columnar.DB.Create: the settings that want leaves unset
// are the database's Partition, TimeFields, SortKey, PartDictionary and
// NoWordIndex.
func (db *DB) CreateIndex(index string, want columnar.Settings) (columnar.Settings, bool, error) {
	settings, created, err := db.core.Create(index, want)
	if created {
		db.refreshTimeRangeActive()
	}
	return settings, created, db.writeError(err)
}

// Usage is columnar.DB.Usage.
func (db *DB) Usage(index string, sections func(path string) bool) (columnar.IndexUsage, bool, error) {
	return db.core.Usage(index, sections)
}

// ExplainColumn is columnar.DB.ExplainColumn.
func (db *DB) ExplainColumn(index, path string, blocks int) (part.ColumnExplain, bool, error) {
	return db.core.ExplainColumn(index, path, blocks)
}

// Names lists the indexes in the order of their names.
func (db *DB) Names() []string { return db.core.Names() }

// Fields lists the paths of the fields that an index holds, sorted and
// without repeats; it reports false when there is no such index.
func (db *DB) Fields(index string) ([]string, bool) {
	snap, ok := db.core.Snapshot(index)
	if !ok {
		return nil, false
	}
	defer snap.Release()
	seen := map[string]bool{}
	var out []string
	var b part.Block
	defer b.Release()
	var restCol vec.Column
	for _, h := range snap.Parts() {
		p, lease, err := h.Pin(context.Background())
		if err != nil {
			continue
		}
		for _, path := range p.Paths() {
			if !seen[path] {
				seen[path] = true
				out = append(out, path)
			}
		}
		restID, hasRest := p.PathID(shred.RestPath)
		if !hasRest {
			lease.Release()
			continue
		}
		for i := 0; i < p.NumBlocks(); i++ {
			has, err := p.HasColumnKindContext(context.Background(), i, restID, vec.KindVariant)
			if err != nil || !has {
				continue
			}
			if err := p.OpenBlock(i, &b); err != nil {
				continue
			}
			ref, ok := b.Column(restID, vec.KindVariant)
			if !ok || ref.Count == 0 {
				continue
			}
			if err := b.Decode(ref, &restCol); err != nil {
				continue
			}
			for row := 0; row < restCol.Rows; row++ {
				if !restCol.IsValid(row) {
					continue
				}
				variant.ForEachObjectKey(restCol.Bytes(row), func(k []byte, _ byte) bool {
					ks := string(k)
					if !seen[ks] {
						seen[ks] = true
						out = append(out, ks)
					}

					return true
				})
			}
		}
		b.Release()
		lease.Release()
	}
	sort.Strings(out)

	return out, true
}

// Snapshot returns the parts that an index holds now, for the caller to
// release; it reports false when there is no such index.
func (db *DB) Snapshot(index string) (*colstore.Snapshot, bool) { return db.core.Snapshot(index) }

// Drop removes an index and its events; it reports whether there was one.
func (db *DB) Drop(index string) (bool, error) {
	dropped, err := db.core.Drop(index)
	if dropped {
		db.refreshTimeRangeActive()
	}
	return dropped, err
}

// Compact makes the events appended to an index durable and merges each of
// its partitions into one sorted run, and returns once that is done; it
// reports false when there is no such index.
func (db *DB) Compact(index string) (columnar.Compaction, bool, error) {
	if index == "" {
		index = DefaultSource
	}

	c, found, err := db.core.Compact(index)
	return c, found, db.writeError(err)
}

// QueryOptions sets how a query runs.
type QueryOptions struct {
	// KeyID identifies the API key submitting a job.
	KeyID string
	// Principal carries the authenticated caller identity for row-level and
	// policy-scoped system.* queries across sync, async job, and /ch transports.
	Principal *auth.Principal
	// QueryID optionally overrides the auto-generated query identifier.
	QueryID string
	// Class separates interactive queries from background jobs in the admission queue.
	Class QueryClass
	// NoCache bypasses result reuse for this query execution.
	NoCache bool
	// Weight is an optional relative cost hint for AdmissionScheduler (0 defaults to 1).
	Weight int
	// EstBytes is an optional planner memory hint for AdmissionScheduler.
	EstBytes int64
	// PageBound limits the retained prefix of an eligible event query.
	PageBound  int
	acceptPage func() bool
	// From and To narrow every scan of the query to [From, To); a zero
	// time leaves that end as the query sets it.
	From, To time.Time
	// Now is the time that relative times count from; zero means the time
	// of the call.
	Now time.Time
	// MaxMemory overrides the database's per-query memory limit for this
	// query: > 0 sets the limit in bytes, < 0 disables it, 0 uses the
	// database default.
	MaxMemory int64
	// Timeout caps the database execution limit. Zero inherits it and a
	// negative value exempts an internal caller from the limit.
	Timeout time.Duration
	// MaxTimeRange overrides the database's query.max_time_range limit for
	// this query: > 0 sets the limit, < 0 disables it (exempting internal
	// callers or configured exceptions), 0 uses the database default and
	// per-index overrides.
	MaxTimeRange time.Duration
	// IOStats optionally accumulates per-query object-store and tiered-cache
	// I/O counters (#409). Nil in local-disk mode for zero overhead.
	IOStats *objstore.IOStats
	// AllowIndex optionally filters which indexes wildcard scans may expand to
	// for index-scoped API keys (#175). Nil leaves all non-system indexes eligible.
	AllowIndex func(name string) bool
	// OnStreamSchema receives projected footer kinds before direct scan batches.
	OnStreamSchema func(exec.StreamSchema)
	// OnIdleFlush, when set, is invoked by QueryStream when waiting for the
	// next columnar batch exceeds the idle flush delay.
	OnIdleFlush func() error
	// OnStreamComplete, when set, is invoked by QueryStream after execution
	// succeeds and the execution deadline is disarmed while the query slot is
	// still held (for example, to flush the terminal __meta frame).
	OnStreamComplete func(meta columnar.StreamMeta) error
}

// SetMaxMemory updates the per-query memory limit used for subsequent queries;
// zero disables the limit.
func (db *DB) SetMaxMemory(limit int64) { db.maxMemory.Store(limit) }

// MaxMemory returns the current per-query memory limit in bytes, or 0 if
// unlimited.
func (db *DB) MaxMemory() int64 { return db.maxMemory.Load() }

func (db *DB) queryPool() *mem.BytePool {
	if db.cfg.RootPool == nil {
		return nil
	}
	return db.cfg.RootPool.Query
}

// SetResultCacheBytes updates the result cache byte limit; zero disables reuse
// and evicts all cached entries.
func (db *DB) SetResultCacheBytes(limit int64) {
	if db.resultCache != nil {
		db.resultCache.SetMaxBytes(limit)
	}
}

// ResultCacheBytes returns the configured result cache byte limit.
func (db *DB) ResultCacheBytes() int64 {
	if db.resultCache == nil {
		return 0
	}
	return db.resultCache.MaxBytes()
}

// ResultCacheStats returns current occupancy and cumulative reuse counters.
func (db *DB) ResultCacheStats() exec.ResultCacheStats {
	if db.resultCache == nil {
		return exec.ResultCacheStats{}
	}
	return db.resultCache.Stats()
}

func (db *DB) queryMemoryLimit(opts QueryOptions) int64 {
	if opts.MaxMemory < 0 {
		return 0
	}
	if opts.MaxMemory > 0 {
		return opts.MaxMemory
	}
	if limit := db.maxMemory.Load(); limit > 0 {
		return limit
	}
	if qp := db.queryPool(); qp != nil {
		return mem.AutoQueryMaxMemory(qp.ElasticLimit())
	}

	return 0
}

// Query runs a compiled query and returns its rows.
func (db *DB) Query(ctx context.Context, c *query.Compiled, opts QueryOptions) (*columnar.Result, error) {
	var result *columnar.Result
	err := db.QueryInto(ctx, c, opts, func(res *columnar.Result) {
		result = res
	})
	return result, err
}

// QueryInto runs a query and calls consume on success. Its slot and result
// reservation stay held until consume returns, including during stream writes.
// The execution deadline ends before consume starts.
func (db *DB) QueryInto(ctx context.Context, c *query.Compiled, opts QueryOptions, consume func(*columnar.Result)) (err error) {
	if db.timeRangeLimitActive(opts) {
		if err := db.checkTimeRangeAdmission(c, &opts); err != nil {
			return err
		}
	}
	release, queueWait, err := db.acquireWithWait(ctx, opts)
	if err != nil {
		return err
	}
	defer release()
	start := time.Now()
	queryID := opts.QueryID
	if queryID == "" {
		queryID = newJobID()
	}
	limit := db.executionLimit(opts.Timeout)
	ctx, cancel, budget := db.queryContext(ctx, opts, start, limit)
	defer budget.Close()

	keyID := opts.KeyID
	if keyID == "" {
		if p := auth.PrincipalFromContext(ctx); p != nil {
			keyID = p.ID
		}
	}
	dialect := "ppl"
	var querySrc string
	if c != nil {
		dialect = c.Dialect.String()
		querySrc = c.Source
	}
	proc := &directQueryProc{
		id:        queryID,
		dialect:   dialect,
		keyID:     keyID,
		query:     querySrc,
		started:   start,
		queueWait: queueWait,
		budget:    budget,
		ioStats:   opts.IOStats,
	}
	db.directProcs.add(proc)
	defer db.directProcs.remove(queryID)

	db.recordQueryStart(ctx, c, opts, queryID, queueWait)

	defer func() {
		if v := recover(); v != nil {
			cancel()
			err = db.QueryPanic(queryID, v)
			db.recordQueryFinish(ctx, c, opts, queryID, time.Since(start), queueWait, budget, opts.IOStats, nil, err)
		}
	}()
	res, held, err := db.query(ctx, c, opts, budget, queryID)
	defer budget.Release(held)
	elapsed := time.Since(start)
	if db.fastScheduler != nil && err == nil {
		db.fastScheduler.ObserveDuration(elapsed)
	}
	err = limit.queryError(ctx, budget, err, elapsed, "")
	db.recordQueryFinish(ctx, c, opts, queryID, elapsed, queueWait, budget, opts.IOStats, res, err)
	cancel()
	if err != nil {
		return err
	}
	consume(res)
	return nil
}

// Jobs have an independent lifetime, while direct queries inherit their caller's deadline.
func (db *DB) queryContext(parent context.Context, opts QueryOptions, start time.Time, limit executionLimit) (context.Context, context.CancelFunc, *mem.Budget) {
	var ctx context.Context
	var cancel context.CancelFunc
	if limit.duration > 0 {
		ctx, cancel = context.WithDeadlineCause(parent, start.Add(limit.duration), errExecutionTimeout)
	} else {
		ctx, cancel = context.WithCancel(parent)
	}
	budget := mem.BudgetFrom(ctx)
	if budget == nil {
		memLimit := db.queryMemoryLimit(opts)
		qp := db.queryPool()
		if memLimit > 0 || qp != nil {
			budget = mem.NewBudgetWithPool(memLimit, qp, cancel)
			ctx = mem.WithBudget(ctx, budget)
		}
	}
	if opts.Principal != nil && auth.PrincipalFromContext(ctx) == nil {
		ctx = auth.WithPrincipal(ctx, opts.Principal)
	}
	if opts.IOStats != nil && objstore.IOStatsFrom(ctx) == nil {
		ctx = objstore.WithIOStats(ctx, opts.IOStats)
	}
	if db.spillStore != nil && spill.StoreFrom(ctx) == nil {
		ctx = spill.WithStore(ctx, db.spillStore)
	}
	return ctx, cancel, budget
}

func (l executionLimit) queryError(ctx context.Context, budget *mem.Budget, err error, elapsed time.Duration, jobID string) error {
	// A concurrent cancellation must not hide a recovered worker panic.
	if _, ok := err.(*QueryInternalError); ok {
		return err
	}
	// A worker can finish after the deadline but before the timer runs.
	// A cause already recorded by the caller or memory budget wins that race.
	cause := context.Cause(ctx)
	if cause == errExecutionTimeout || (cause == nil && l.expired(elapsed)) {
		return &TimeoutError{Limit: l.duration, Source: l.source, Elapsed: elapsed, JobID: jobID}
	}
	if cause != nil {
		err = cause
	}
	return budget.Check(err)
}

// ActiveQueries counts admitted queries, including direct callers and jobs still stopping.
func (db *DB) ActiveQueries() int {
	if db.fastScheduler != nil {
		return db.fastScheduler.Active()
	}
	return db.scheduler.Stats().Active
}

// QueuedQueries counts queries currently waiting in the admission queue.
func (db *DB) QueuedQueries() int {
	if db.fastScheduler != nil {
		return db.fastScheduler.Queued()
	}
	return db.scheduler.Stats().Queued
}

// AdmissionStats returns a snapshot of the database's admission scheduler state.
func (db *DB) AdmissionStats() AdmissionStats {
	return db.scheduler.Stats()
}

// NotifyKeyQuotaChanged wakes queued waiters after an API key's concurrency cap changes.
func (db *DB) NotifyKeyQuotaChanged() {
	if db.fastScheduler != nil {
		db.fastScheduler.NotifyKeyQuotaChanged()
	}
}

// SpillStore returns the server's local out-of-core spill store.
func (db *DB) SpillStore() *spill.LocalStore { return db.spillStore }

// RootPool returns the server-wide memory pool hierarchy configured on db, or nil.
func (db *DB) RootPool() *mem.RootPool { return db.cfg.RootPool }

func (db *DB) admissionRequest(opts QueryOptions) AdmissionRequest {
	weight := opts.Weight
	if weight <= 0 {
		weight = 1
	}
	req := AdmissionRequest{
		KeyID:    opts.KeyID,
		Class:    opts.Class,
		Weight:   weight,
		EstBytes: opts.EstBytes,
	}
	if db.fastScheduler == nil {
		req.Submitted = time.Now()
	}
	return req
}

func (db *DB) observeAdmission(wait time.Duration, err error) {
	obs := db.cfg.AdmissionObserver
	if obs == nil {
		return
	}
	if err == nil {
		obs.ObserveAdmissionWait(wait)
		return
	}
	if reason := admissionRejectReason(err); reason != "" {
		obs.ObserveAdmissionReject(reason)
	}
}

// acquire takes a query slot from the admission scheduler and returns its release.
func (db *DB) acquire(ctx context.Context, opts QueryOptions) (func(), error) {
	rel, _, err := db.acquireWithWait(ctx, opts)
	return rel, err
}

func (db *DB) acquireWithWait(ctx context.Context, opts QueryOptions) (func(), time.Duration, error) {
	if fq := db.fastScheduler; fq != nil && opts.KeyID == "" && db.cfg.AdmissionObserver == nil {
		if ctx == nil || ctx.Err() == nil {
			if rel, ok := fq.tryAcquireFast(); ok {
				return rel, 0, nil
			}
		}
	}
	return db.acquireSlow(ctx, opts)
}

//go:noinline
func (db *DB) acquireSlow(ctx context.Context, opts QueryOptions) (func(), time.Duration, error) {
	req := db.admissionRequest(opts)
	var (
		release func()
		wait    time.Duration
		err     error
	)
	if db.fastScheduler != nil {
		release, wait, err = db.fastScheduler.Acquire(ctx, req)
	} else {
		release, wait, err = db.scheduler.Acquire(ctx, req)
	}
	if db.cfg.AdmissionObserver != nil {
		db.observeAdmission(wait, err)
	}
	if err != nil {
		return nil, 0, err
	}
	return release, wait, nil
}

func (db *DB) query(ctx context.Context, c *query.Compiled, opts QueryOptions, budget *mem.Budget, id string) (*columnar.Result, int64, error) {
	if c != nil && c.SystemFlushLogs {
		if p := auth.PrincipalFromContext(ctx); p != nil && !p.IsRoot && !p.Allows(auth.ScopeAdmin) {
			return nil, 0, ErrSystemFlushForbidden
		}
		if err := db.FlushSystemLogs(ctx); err != nil {
			return nil, 0, err
		}

		return columnar.NewTableResult(&exec.Result{}, c.Plan.Root.Schema(), c.Plan.Root.Schema().Names()), 0, nil
	}
	if c != nil && c.LakeIndexerOp != nil {
		tbl, schema, cols, err := db.execLakeIndexerOp(ctx, c.LakeIndexerOp)
		if err != nil {
			return nil, 0, err
		}

		return columnar.NewTableResult(tbl, schema, cols), 0, nil
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	plan := c.Plan
	if !opts.From.IsZero() || !opts.To.IsZero() {
		plan = plan.WithRoot(db.narrowNode(plan.Root, opts.From, opts.To, opts.Now))
	}

	maxWorkers := db.core.QueryWorkersCap()
	if opts.Class == ClassBackground {
		maxWorkers = db.core.QueryWorkersCapForBackground()
	}
	res, err := db.core.QueryPage(ctx, plan, columnar.Options{
		DefaultSource: DefaultSource,
		Now:           opts.Now,
		MaxWorkers:    maxWorkers,
		ResultCache:   db.resultCache,
		ResultScope:   c.PolicyID,
		NoCache:       opts.NoCache,
		OnUnavailable: db.cfg.OnUnavailable,
		AllowIndex:    opts.AllowIndex,
	}, opts.PageBound, opts.acceptPage)
	if err != nil {
		if _, ok := errors.AsType[*panicerr.Error](err); ok {
			err = db.reportPanics(id, err)
		}
		return nil, 0, err
	}
	var held int64
	if budget != nil && res != nil {
		held = res.RetainedBytes()
		if err := budget.Reserve(held, "result"); err != nil {
			return nil, 0, err
		}
	}
	return res, held, nil
}

func (db *DB) narrowNode(n ir.Node, from, to, now time.Time) ir.Node {
	switch x := n.(type) {
	case *ir.Filter:
		c := *x
		c.Cond = db.narrowSubqueriesNode(x.Cond, from, to, now)
		n = &c
	case *ir.Compute:
		c := *x
		c.Assigns = append([]ir.Assign(nil), x.Assigns...)
		for i := range c.Assigns {
			c.Assigns[i].Expr = db.narrowSubqueriesNode(c.Assigns[i].Expr, from, to, now)
		}
		n = &c
	}
	if s, ok := n.(*ir.Scan); ok {
		if db.isTimelessSystemScan(s) {
			return s
		}
		return narrow(s, from, to, now)
	}
	ins := n.Inputs()
	if len(ins) == 0 {
		return n
	}
	outs := make([]ir.Node, len(ins))
	for i, in := range ins {
		outs[i] = db.narrowNode(in, from, to, now)
	}

	return n.WithInputs(outs)
}

func (db *DB) narrowSubqueriesNode(e ir.Expr, from, to, now time.Time) ir.Expr {
	return ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
		sq, ok := x.(*ir.Subquery)
		if !ok {
			return x
		}
		c := *sq
		c.Plan = db.narrowNode(sq.Plan, from, to, now)

		return &c
	})
}

// narrow returns the plan under n with every scan restricted to [from, to),
// those of the subqueries in its filters and computed columns included.
func narrow(n ir.Node, from, to, now time.Time) ir.Node {
	switch x := n.(type) {
	case *ir.Filter:
		c := *x
		c.Cond = narrowSubqueries(x.Cond, from, to, now)
		n = &c
	case *ir.Compute:
		c := *x
		c.Assigns = append([]ir.Assign(nil), x.Assigns...)
		for i := range c.Assigns {
			c.Assigns[i].Expr = narrowSubqueries(c.Assigns[i].Expr, from, to, now)
		}
		n = &c
	}
	if s, ok := n.(*ir.Scan); ok {
		earliest, latest := s.Time.Resolve(now)
		if !from.IsZero() && (earliest.IsZero() || from.After(earliest)) {
			earliest = from
		}
		if !to.IsZero() && (latest.IsZero() || to.Before(latest)) {
			latest = to
		}
		c := s.WithInputs(nil).(*ir.Scan)
		c.Time = &ir.TimeRange{}
		if !earliest.IsZero() {
			c.Time.Earliest = ir.AbsoluteBound(earliest)
		}
		if !latest.IsZero() {
			c.Time.Latest = ir.AbsoluteBound(latest)
		}

		return c
	}
	ins := n.Inputs()
	if len(ins) == 0 {
		return n
	}
	outs := make([]ir.Node, len(ins))
	for i, in := range ins {
		outs[i] = narrow(in, from, to, now)
	}

	return n.WithInputs(outs)
}

func narrowSubqueries(e ir.Expr, from, to, now time.Time) ir.Expr {
	return ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
		sq, ok := x.(*ir.Subquery)
		if !ok {
			return x
		}
		c := *sq
		c.Plan = narrow(sq.Plan, from, to, now)

		return &c
	})
}

// maintain drops expired events and finished jobs until Close.
func (db *DB) maintain() {
	defer db.wg.Done()
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		db.expire(time.Now())
		select {
		case <-db.stop:
			return
		case <-tick.C:
		}
	}
}

// expire drops the events older than the retention and the jobs that
// finished longer than JobTTL before now, and reports the events that
// ingest refused since the last call.
func (db *DB) expire(now time.Time) {
	if n := db.expired.Load(); n > db.told {
		db.log.Warn("ingest refused events older than the retention",
			"events", n-db.told)
		db.told = n
	}
	removed, err := db.core.ApplyRetentionAt(now, db.cfg.MaxBytes)
	db.recordRetention(removed, err)
	if err != nil {
		db.log.Warn("retention failed", "error", db.writeError(err))
	}
	for _, p := range removed {
		args := []any{"index", p.Index, "start", p.Start, "events", p.Events, "bytes", p.Bytes, "reason", p.Reason}
		if p.Reason == "age" {
			args = append(args, "cutoff", p.Cutoff.UTC().Format(time.RFC3339))
		}
		db.log.Warn("retention removed partition", args...)
		if !auth.IsSystemIndex(p.Index) {
			if sink := db.sysLogSink("part_log"); sink != nil && sink.Enabled() {
				partStr := "default"
				if !p.Start.IsZero() {
					partStr = p.Start.UTC().Format(time.RFC3339)
				}
				row := sysdb.PartLogRow{
					Time:        now.UTC(),
					EventType:   "retention_drop",
					Table:       p.Index,
					Partition:   partStr,
					Rows:        int64(p.Events),
					BytesOnDisk: p.Bytes,
				}
				sysdb.AppendPartLog(sink, &row)
			}
		}
	}
	if mgr := db.sysMgr.Load(); mgr != nil {
		_ = mgr.ApplyRetention(now.UTC())
	}
	db.jobs.expire(now.Add(-db.cfg.JobTTL))
	db.storageJobs.expire(now.Add(-db.cfg.JobTTL))
}

// Close cancels the running jobs, makes the appended events durable and
// closes the indexes.
func (db *DB) Close() error {
	var err error
	db.once.Do(func() {
		close(db.stop)
		db.wg.Wait()
		if db.tierManager != nil {
			db.tierManager.Close()
		}
		if mgr := db.LakeIndexerManager(); mgr != nil {
			err = errors.Join(err, mgr.Close())
		}
		db.lakeMu.Lock()
		cleanupLake := db.lakeCleanupFn
		db.lakeCleanupFn = nil
		db.lakeMu.Unlock()
		if cleanupLake != nil {
			cleanupLake()
		}
		db.storageJobs.cancelAll()
		db.jobs.cancelAll()
		if db.scheduler != nil {
			db.scheduler.Close()
		}
		err = db.core.Close()
		err = errors.Join(err, db.closeWAL(err == nil))
		if mgr := db.sysMgr.Load(); mgr != nil {
			timeout := db.cfg.ShutdownTimeout
			if timeout <= 0 {
				timeout = 30 * time.Second
			}
			flushCtx, cancel := context.WithTimeout(context.Background(), timeout)
			err = errors.Join(err, mgr.Close(flushCtx))
			cancel()
		}
		if db.resultCache != nil {
			db.resultCache.Clear()
		}
		if db.spillStore != nil {
			_ = db.spillStore.Close()
		}
	})

	return err
}
