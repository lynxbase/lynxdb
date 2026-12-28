package rest

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lynxbase/lynxdb/pkg/api/chhttp"
	"github.com/lynxbase/lynxdb/pkg/api/transport"
	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/export"
	"github.com/lynxbase/lynxdb/pkg/ingest/limits"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/eshttp"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpcommon"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlpgrpc"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/otlphttp"
	"github.com/lynxbase/lynxdb/pkg/ingest/receiver/splunkhec"
	syslogrecv "github.com/lynxbase/lynxdb/pkg/ingest/receiver/syslog"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
)

// Server is the main LynxDB API server.
type Server struct {
	db                     *database.DB
	activeDB               atomic.Pointer[database.DB]
	dbCfg                  database.Config
	storageCfg             config.StorageConfig
	objStore               objstore.Store
	walObjStore            objstore.Store
	circuitBreaker         *objstore.CircuitBreaker
	s3Catalog              *manifest.S3Catalog
	storageIOBudget        *tier.StorageIOBudget
	l1Cache                *cache.L1Cache
	nvmeCache              *cache.NVMeCache
	ownsObjStore           bool
	ownsWALObjStore        bool
	ownsL1Cache            bool
	ownsNVMeCache          bool
	rootPool               *mem.RootPool
	started                time.Time
	keyStore               *auth.KeyStore // Nil when local key store is disabled.
	authenticator          auth.Authenticator
	policyResolver         auth.PolicyResolver
	quotaEnforcer          auth.QuotaEnforcer
	auditSink              auth.AuditSink
	runtimeCfg             *config.Config
	configPath             string
	cliOverrides           []config.CLIOverride
	cfgMu                  sync.RWMutex
	httpServer             *http.Server
	observeHTTP            func(http.Handler) http.Handler
	listenAddr             atomic.Value  // stores resolved listen address (string)
	ready                  chan struct{} // closed when server is ready to accept requests
	stopping               chan struct{} // closed when shutdown begins
	requestMu              sync.Mutex    // orders request admission before the shutdown wait
	requests               sync.WaitGroup
	queryCfg               config.QueryConfig
	ingestCfg              config.IngestConfig
	exportCfg              config.ExportConfig
	shutdownTimeout        time.Duration
	rateLimiter            *RateLimiter // nil if rate limiting is disabled
	tlsConfig              *tls.Config  // non-nil when TLS is enabled
	syslogReceiver         *syslogrecv.Receiver
	otlpHTTPReceiver       *otlphttp.Receiver
	otlpGRPCReceiver       *otlpgrpc.Receiver
	chListener             *chhttp.Listener
	listeners              []transport.Listener
	defaultTracesIndex     atomic.Pointer[string]
	esHandshake            *eshttp.Handshake
	esStubs                *eshttp.Stubs
	promMetrics            *PrometheusMetrics
	indexRegistry          *prometheus.Registry
	splunkAuth             splunkhec.AuthConfig
	splunkAckStore         *splunkhec.AckStore
	levelVar               *slog.LevelVar
	logger                 *slog.Logger
	extraRoutes            []func(*http.ServeMux, *Server)
	extraMiddleware        []func(http.Handler) http.Handler
	restrictionAwareRoutes map[string]struct{}
	loadManager            *load.Manager
	loadPolicyGuard        load.PolicyGuard
	loadS3Factory          load.S3ClientFactory
	exportPolicyGuard      export.PolicyGuard
	exportS3Factory        export.S3ClientFactory
	icebergHTTPClient      *http.Client
	lakeCatalog            lake.Catalog
	lakeIndexerMgr         *indexer.LakeIndexerManager
	ephemeralLakeDir       string
	lakeS3Factory          indexer.S3StoreFactory
	lakeSQSFactory         indexer.SQSFactory
	lakeKafkaFactory       indexer.KafkaFactory
	beforeQuery            func(*query.Compiled) // tests can inject a fault into a private plan
	beforeSubmit           func(*compiledQuery)  // tests can inspect or exercise per-query options

	lakeJobsMu       sync.RWMutex
	lakeJobs         map[string]*lakeIndexJob
	lakeJobsWG       sync.WaitGroup
	lakeStoreFactory func(ctx context.Context, req LakeIndexRequest) (sourceStore, indexStore objstore.Store, cleanup func(), err error)

	exportJobsMu sync.RWMutex
	exportJobs   map[string]*exportJob
	exportSem    chan struct{}
	exportJobsWG sync.WaitGroup
}

// Config configures the API server.
type Config struct {
	Addr          string
	DataDir       string               // Root directory of the indexes. Empty keeps them in a temporary directory.
	Retention     time.Duration        // How long events are kept; zero keeps them all.
	RuntimeConfig *config.Config       // Optional full runtime snapshot used by reload/get-config paths.
	ConfigPath    string               // Optional resolved config file path for system.settings source tracking.
	CLIOverrides  []config.CLIOverride // Optional active CLI flag overrides for system.settings source tracking.

	KeyStore     *auth.KeyStore
	TLSConfig    *tls.Config // If non-nil, server listens with TLS.
	RootPool     *mem.RootPool
	Logger       *slog.Logger
	LevelVar     *slog.LevelVar // Optional. When set, ReloadConfig adjusts the log level through it.
	Storage      config.StorageConfig
	Query        config.QueryConfig
	Ingest       config.IngestConfig
	Export       config.ExportConfig
	HTTP         config.HTTPConfig
	Syslog       config.SyslogConfig
	SystemTables config.SystemTablesConfig
	Lake         config.LakeConfig

	// ObjectStore, WALObjStore, L1Cache, NVMeCache, and StorageIOBudget optionally
	// supply pre-configured remote storage, cache, and I/O budget instances.
	ObjectStore     objstore.Store
	WALObjStore     objstore.Store
	L1Cache         *cache.L1Cache
	NVMeCache       *cache.NVMeCache
	StorageIOBudget *tier.StorageIOBudget
}

// NewServer opens the database in cfg.DataDir and builds the API server.
func NewServer(cfg Config) (*Server, error) {
	return NewServerWithOptions(cfg)
}

// PrepareServer builds a server that opens its indexes in Start, after the
// HTTP listener can answer liveness and readiness probes.
func PrepareServer(cfg Config) (*Server, error) {
	return PrepareServerWithOptions(cfg)
}

// PrepareServerWithOptions builds a server with optional composition hooks
// that opens its indexes in Start, after the HTTP listener can answer liveness
// and readiness probes.
func PrepareServerWithOptions(cfg Config, opts ...ServerOption) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	// Build the runtime config snapshot used by GET/PATCH /config and reload
	// diffing. Prefer the fully loaded config when the caller has it.
	runtimeCfg := config.DefaultConfig()
	if cfg.RuntimeConfig != nil {
		snapshot := *cfg.RuntimeConfig
		runtimeCfg = &snapshot
	} else {
		runtimeCfg.Listen = cfg.Addr
		runtimeCfg.DataDir = cfg.DataDir
		runtimeCfg.Retention = config.Duration(cfg.Retention)
		runtimeCfg.Storage.MaxBytes = cfg.Storage.MaxBytes
		runtimeCfg.Storage.MinFreeSpace = cfg.Storage.MinFreeSpace
		runtimeCfg.Storage.MergeMemory = cfg.Storage.MergeMemory
		runtimeCfg.Storage.MergeWorkers = cfg.Storage.MergeWorkers
		runtimeCfg.Storage.MergeFanIn = cfg.Storage.MergeFanIn
		runtimeCfg.Storage.MergeMaxConcurrent = cfg.Storage.MergeMaxConcurrent
		runtimeCfg.Storage.MergeBacklog = cfg.Storage.MergeBacklog
		runtimeCfg.Storage.MergeBoostWorkers = cfg.Storage.MergeBoostWorkers
		runtimeCfg.Storage.LoneRewriteWorkers = cfg.Storage.LoneRewriteWorkers
		runtimeCfg.Storage.MergeDeferWordIndexTier = cfg.Storage.MergeDeferWordIndexTier
		runtimeCfg.Storage.MaxOpenFDs = cfg.Storage.MaxOpenFDs
		runtimeCfg.Storage.MaxMappedParts = cfg.Storage.MaxMappedParts
		runtimeCfg.Storage.FlushInterval = cfg.Storage.FlushInterval
		runtimeCfg.Storage.FlushBytes = cfg.Storage.FlushBytes
		runtimeCfg.Storage.BufferBytes = cfg.Storage.BufferBytes
		runtimeCfg.Storage.FlushPartMinRows = cfg.Storage.FlushPartMinRows
		runtimeCfg.Storage.FlushMaxParts = cfg.Storage.FlushMaxParts
		runtimeCfg.Storage.SpillDir = cfg.Storage.SpillDir
		runtimeCfg.Storage.MaxSpillBytes = cfg.Storage.MaxSpillBytes
		if cfg.Storage.Partition > 0 {
			runtimeCfg.Storage = cfg.Storage
		} else if cfg.Storage.EffectiveObjectStore().URI != "" || cfg.Storage.Mode != "" {
			runtimeCfg.Storage.Mode = cfg.Storage.Mode
			runtimeCfg.Storage.StagingMaxBytes = cfg.Storage.StagingMaxBytes
			runtimeCfg.Storage.ObjectStore = cfg.Storage.ObjectStore
			runtimeCfg.Storage.S3 = cfg.Storage.S3
			runtimeCfg.Storage.Cache = cfg.Storage.Cache
		}
		runtimeCfg.Query.Timeout = cfg.Query.Timeout
		if cfg.Query.SyncTimeout > 0 {
			runtimeCfg.Query = cfg.Query
		} else {
			if cfg.Query.MaxMemory > 0 {
				runtimeCfg.Query.MaxMemory = cfg.Query.MaxMemory
			}
			if cfg.Query.MaxTotalMemory > 0 {
				runtimeCfg.Query.MaxTotalMemory = cfg.Query.MaxTotalMemory
			}
			if cfg.Query.ResultCacheBytes > 0 {
				runtimeCfg.Query.ResultCacheBytes = cfg.Query.ResultCacheBytes
			}
			if cfg.Query.MaxConcurrent > 0 {
				runtimeCfg.Query.MaxConcurrent = cfg.Query.MaxConcurrent
			}
			if cfg.Query.MaxConcurrentPerKey > 0 {
				runtimeCfg.Query.MaxConcurrentPerKey = cfg.Query.MaxConcurrentPerKey
			}
			if cfg.Query.MaxWorkers > 0 {
				runtimeCfg.Query.MaxWorkers = cfg.Query.MaxWorkers
			}
			if cfg.Query.MaxQueued > 0 {
				runtimeCfg.Query.MaxQueued = cfg.Query.MaxQueued
			}
			if cfg.Query.QueueTimeout > 0 {
				runtimeCfg.Query.QueueTimeout = cfg.Query.QueueTimeout
			}
			if cfg.Query.MaxTimeRange > 0 {
				runtimeCfg.Query.MaxTimeRange = cfg.Query.MaxTimeRange
			}
		}
		if cfg.Ingest.MaxBodySize > 0 {
			runtimeCfg.Ingest = cfg.Ingest
			if runtimeCfg.Ingest.BufferWaitTimeout == 0 {
				runtimeCfg.Ingest.BufferWaitTimeout = config.DefaultConfig().Ingest.BufferWaitTimeout
			}
			if runtimeCfg.Ingest.BackpressureWaitTimeout == 0 {
				runtimeCfg.Ingest.BackpressureWaitTimeout = config.DefaultConfig().Ingest.BackpressureWaitTimeout
			}
		} else {
			if cfg.Ingest.MaxBufferBytes > 0 {
				runtimeCfg.Ingest.MaxBufferBytes = cfg.Ingest.MaxBufferBytes
			}
			if cfg.Ingest.BufferWaitTimeout > 0 {
				runtimeCfg.Ingest.BufferWaitTimeout = cfg.Ingest.BufferWaitTimeout
			}
			runtimeCfg.Ingest.ThrottleParts = cfg.Ingest.ThrottleParts
			runtimeCfg.Ingest.MaxParts = cfg.Ingest.MaxParts
			runtimeCfg.Ingest.ThrottleRunsToMerge = cfg.Ingest.ThrottleRunsToMerge
			runtimeCfg.Ingest.MaxRunsToMerge = cfg.Ingest.MaxRunsToMerge
			if cfg.Ingest.BackpressureWaitTimeout > 0 {
				runtimeCfg.Ingest.BackpressureWaitTimeout = cfg.Ingest.BackpressureWaitTimeout
			}
			if cfg.Ingest.MaxIndexes > 0 {
				runtimeCfg.Ingest.MaxIndexes = cfg.Ingest.MaxIndexes
			}
			if cfg.Ingest.OTLP.HTTPListen != "" || cfg.Ingest.OTLP.GRPCListen != "" {
				runtimeCfg.Ingest.OTLP = cfg.Ingest.OTLP
			}
			if cfg.Ingest.Durability != "" {
				runtimeCfg.Ingest.Durability = cfg.Ingest.Durability
			}
			if cfg.Ingest.WAL != (config.WALConfig{}) {
				runtimeCfg.Ingest.WAL = cfg.Ingest.WAL
			}
		}
		if cfg.HTTP.IdleTimeout > 0 {
			runtimeCfg.HTTP = cfg.HTTP
		} else if cfg.HTTP.CHListen != "" {
			runtimeCfg.HTTP.CHListen = cfg.HTTP.CHListen
		}
		runtimeCfg.Syslog = cfg.Syslog
		if cfg.SystemTables.DefaultLogMode != "" || cfg.SystemTables.FlushInterval > 0 ||
			cfg.SystemTables.FlushBatchRows > 0 || cfg.SystemTables.MaxBufferRows > 0 ||
			cfg.SystemTables.Tables != nil {
			runtimeCfg.SystemTables = cfg.SystemTables
			if runtimeCfg.SystemTables.DefaultLogMode == "" {
				runtimeCfg.SystemTables.DefaultLogMode = config.DefaultConfig().SystemTables.DefaultLogMode
			}
			if runtimeCfg.SystemTables.FlushInterval == 0 {
				runtimeCfg.SystemTables.FlushInterval = config.DefaultConfig().SystemTables.FlushInterval
			}
			if runtimeCfg.SystemTables.FlushBatchRows == 0 {
				runtimeCfg.SystemTables.FlushBatchRows = config.DefaultConfig().SystemTables.FlushBatchRows
			}
			if runtimeCfg.SystemTables.MaxBufferRows == 0 {
				runtimeCfg.SystemTables.MaxBufferRows = config.DefaultConfig().SystemTables.MaxBufferRows
			}
		}
		if cfg.Lake.MaxTotalMemory > 0 || cfg.Lake.ShutdownTimeout > 0 ||
			len(cfg.Lake.Credentials) > 0 || len(cfg.Lake.Indexers) > 0 {
			runtimeCfg.Lake = cfg.Lake
			if runtimeCfg.Lake.ShutdownTimeout == 0 {
				runtimeCfg.Lake.ShutdownTimeout = config.DefaultConfig().Lake.ShutdownTimeout
			}
		}
		runtimeCfg.Auth.Enabled = cfg.KeyStore != nil
	}
	if runtimeCfg.Auth.Enabled && cfg.KeyStore == nil {
		return nil, errors.New("auth is enabled but the server has no key store")
	}

	rootPool := cfg.RootPool
	if rootPool == nil {
		rootPool = mem.NewRootPool(mem.EffectiveMemoryLimit())
	}
	if cfg.Query.MaxTotalMemory > 0 {
		rootPool.ConfigureQueryLimit(int64(cfg.Query.MaxTotalMemory))
	}
	if runtimeCfg.Ingest.MaxBufferBytes > 0 {
		rootPool.ConfigureIngestLimit(int64(runtimeCfg.Ingest.MaxBufferBytes))
	}
	if runtimeCfg.Storage.MergeMemory > 0 {
		if clamped := rootPool.ConfigureMergeLimit(int64(runtimeCfg.Storage.MergeMemory)); clamped && cfg.Logger != nil {
			cfg.Logger.Warn("storage.merge_memory exceeds effective memory limit; clamping",
				"configured_bytes", int64(runtimeCfg.Storage.MergeMemory),
				"effective_limit_bytes", rootPool.EffectiveLimit)
		}
	}
	ingestWaitTimeout := runtimeCfg.Ingest.BufferWaitTimeout.Duration()
	if cfg.RuntimeConfig != nil && runtimeCfg.Ingest.BufferWaitTimeout == 0 {
		// Explicit 0s in loaded config means reject immediately when full.
		ingestWaitTimeout = -1
	}

	maxPerKey := cfg.Query.MaxConcurrentPerKey
	if maxPerKey == 0 && cfg.KeyStore != nil && cfg.Query.MaxConcurrent > 0 {
		maxPerKey = max(4, cfg.Query.MaxConcurrent/2)
	}
	var keyQuota database.KeyQuotaProvider
	if cfg.KeyStore != nil {
		keyQuota = cfg.KeyStore
	}

	defaultDurability, err := wal.ParseDurability(runtimeCfg.Ingest.Durability)
	if err != nil {
		return nil, fmt.Errorf("invalid ingest.durability: %w", err)
	}

	var defaultAuth auth.Authenticator
	if cfg.KeyStore != nil {
		defaultAuth = auth.NewKeyStoreAuthenticator(cfg.KeyStore)
	}

	s := &Server{
		dbCfg: database.Config{
			Dir:                     indexDir(cfg.DataDir),
			DataDir:                 cfg.DataDir,
			Retention:               cfg.Retention,
			MaxBytes:                cfg.Storage.MaxBytes.Int64(),
			MinFreeSpace:            cfg.Storage.MinFreeSpace.Int64(),
			SpillDir:                cfg.Storage.SpillDir,
			MaxSpillBytes:           cfg.Storage.MaxSpillBytes.Int64(),
			ColdLocalDir:            cfg.Storage.ColdLocalDir,
			ColdLocalAfter:          cfg.Storage.ColdLocalAfter.Duration(),
			ColdLocalOnMissing:      parseColdOnMissing(cfg.Storage.ColdLocalOnMissing),
			HotMaxBytes:             cfg.Storage.HotMaxBytes.Int64(),
			MoveFactor:              cfg.Storage.MoveFactor,
			TierBandwidthLimit:      cfg.Storage.TierBandwidthLimit.Int64(),
			MergeMemory:             runtimeCfg.Storage.MergeMemory.Int64(),
			MergeWorkers:            runtimeCfg.Storage.MergeWorkers,
			MergePolicy:             mergePolicy(runtimeCfg.Storage),
			MaxOpenFDs:              runtimeCfg.Storage.MaxOpenFDs,
			MaxMappedParts:          runtimeCfg.Storage.MaxMappedParts,
			MaxQueryWorkers:         runtimeCfg.Query.MaxWorkers,
			Partition:               cfg.Storage.Partition.Duration(),
			ColdRecompactRatio:      cfg.Storage.ColdRecompactRatio,
			ColdRecompactMaxDeltas:  cfg.Storage.ColdRecompactMaxDeltas,
			ColdRecompactAfter:      cfg.Storage.ColdRecompactAfter.Duration(),
			FlushInterval:           runtimeCfg.Storage.FlushInterval.Duration(),
			FlushBytes:              runtimeCfg.Storage.FlushBytes.Int64(),
			BufferBytes:             runtimeCfg.Storage.BufferBytes.Int64(),
			FlushPartMinRows:        runtimeCfg.Storage.FlushPartMinRows,
			FlushMaxParts:           runtimeCfg.Storage.FlushMaxParts,
			TimeFields:              cfg.Storage.TimeFields,
			SortKey:                 cfg.Storage.SortKey,
			PartDictionary:          cfg.Storage.PartDictionary,
			ZstdDict:                cfg.Storage.ZstdDictOn(),
			ZstdDictSize:            int(cfg.Storage.ZstdDictSize),
			NoWordIndex:             !cfg.Storage.WordIndexOn(),
			NoNgramFilter:           !cfg.Storage.NgramFilterOn(),
			MaxColumns:              cfg.Storage.MaxColumns,
			FoldIndexedAttributes:   cfg.Storage.FoldIndexedAttributes,
			MaxConcurrent:           cfg.Query.MaxConcurrent,
			MaxConcurrentPerKey:     maxPerKey,
			MaxQueued:               cfg.Query.MaxQueued,
			QueueTimeout:            cfg.Query.QueueTimeout.Duration(),
			MaxTimeRange:            runtimeCfg.Query.MaxTimeRange.Duration(),
			KeyQuota:                keyQuota,
			JobTTL:                  cfg.Query.JobTTL,
			RootPool:                rootPool,
			IngestBufferWaitTimeout: ingestWaitTimeout,
			Backpressure:            backpressureConfig(runtimeCfg.Ingest),
			MaxIndexes:              runtimeCfg.Ingest.MaxIndexes,
			Durability:              defaultDurability,
			WALBatchBytes:           int(runtimeCfg.Ingest.WAL.BatchBytes.Int64()),
			WALCommitInterval:       runtimeCfg.Ingest.WAL.CommitInterval.Duration(),
			WALSegmentBytes:         runtimeCfg.Ingest.WAL.SegmentBytes.Int64(),
			WALS3Bucket:             runtimeCfg.Ingest.WAL.S3Bucket,
			WALS3Endpoint:           runtimeCfg.Ingest.WAL.S3Endpoint,
			WALS3Prefix:             runtimeCfg.Ingest.WAL.S3Prefix,
			SystemTables:            runtimeCfg.SystemTables,
			ShutdownTimeout:         defaultShutdownTimeout(cfg.HTTP.ShutdownTimeout),
			Logger:                  cfg.Logger,
		},
		storageCfg:      cfg.Storage,
		objStore:        cfg.ObjectStore,
		walObjStore:     cfg.WALObjStore,
		storageIOBudget: cfg.StorageIOBudget,
		l1Cache:         cfg.L1Cache,
		nvmeCache:       cfg.NVMeCache,
		rootPool:        rootPool,
		started:         time.Now(),
		keyStore:        cfg.KeyStore,
		authenticator:   defaultAuth,
		runtimeCfg:      runtimeCfg,
		configPath:      cfg.ConfigPath,
		cliOverrides:    cfg.CLIOverrides,
		ready:           make(chan struct{}),
		stopping:        make(chan struct{}),
		queryCfg:        cfg.Query,
		ingestCfg:       cfg.Ingest,
		exportCfg:       cfg.Export,
		shutdownTimeout: defaultShutdownTimeout(cfg.HTTP.ShutdownTimeout),
		tlsConfig:       cfg.TLSConfig,
		splunkAckStore:  splunkhec.NewAckStore(10000),
		lakeJobs:        make(map[string]*lakeIndexJob),
		exportJobs:      make(map[string]*exportJob),
		exportSem:       make(chan struct{}, max(cfg.Export.MaxConcurrentJobs, defaultExportMaxJobs)),
		levelVar:        cfg.LevelVar,
		logger:          cfg.Logger,
	}

	s.logger = slog.New(&serverErrorSlogHandler{inner: cfg.Logger.Handler(), srv: s})

	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(s); err != nil {
			return nil, err
		}
	}

	if s.authEnabled() {
		s.splunkAuth.Authenticate = s.authenticateSplunkToken
	}
	s.splunkAuth.AuthorizeIndex = func(ctx context.Context, index string) bool {
		if !s.canWriteIndexCtx(ctx, index) {
			s.emitAudit(ctx, nil, auth.AuditEvent{
				Action:     "ingest.reject",
				Resource:   index,
				StatusCode: http.StatusForbidden,
				ErrorCode:  string(ErrCodeForbidden),
			})
			return false
		}
		return true
	}

	promMetrics := NewPrometheusMetrics()
	promMetrics.RegisterMemoryPools(rootPool)
	s.promMetrics = promMetrics
	httpMetrics := newHTTPMetrics(promMetrics)
	s.dbCfg.WriteObserver = promMetrics
	s.dbCfg.TierObserver = promMetrics
	s.dbCfg.AdmissionObserver = promMetrics
	s.dbCfg.IngestBudgetObserver = promMetrics
	s.dbCfg.BackpressureObserver = promMetrics
	s.dbCfg.WALObserver = promMetrics
	defaultTraces := runtimeCfg.Ingest.OTLP.Routing.DefaultTracesIndex
	if defaultTraces == "" {
		defaultTraces = otlpcommon.DefaultTracesIndex
	}
	s.defaultTracesIndex.Store(&defaultTraces)
	s.dbCfg.DefaultPresetForIndex = func(index string) string {
		if p := s.defaultTracesIndex.Load(); p != nil && index == *p {
			return columnar.PresetTraces
		}
		return columnar.PresetDefault
	}
	promMetrics.SetListenerUp("es", false)
	promMetrics.SetListenerUp("otlp_http", false)
	promMetrics.SetListenerUp("otlp_grpc", false)

	if runtimeCfg.HTTP.CHListen != "" {
		chLn := chhttp.NewListener(chhttp.ListenerConfig{
			Addr:              runtimeCfg.HTTP.CHListen,
			TLSConfig:         cfg.TLSConfig,
			MaxQueryLength:    runtimeCfg.Query.MaxQueryLength,
			IdleTimeout:       defaultIdleTimeout(runtimeCfg.HTTP.IdleTimeout),
			ReadHeaderTimeout: defaultReadHeaderTimeout(runtimeCfg.HTTP.ReadHeaderTimeout),
			Logger:            s.logger,
		})
		s.chListener = chLn
		s.listeners = append(s.listeners, chLn)
	}

	if cfg.Syslog.Enabled() {
		tlsCfg := cfg.TLSConfig
		if !cfg.Syslog.TLS {
			tlsCfg = nil
		}
		metrics := syslogrecv.NewMetrics(promMetrics.Registry())
		metrics.ObserveBatch = func(d time.Duration) { promMetrics.observeIngestDuration("syslog", d) }
		metrics.RecordRefused = func(index string, n int) { s.recordRefused("syslog", index, n) }
		metrics.RecordDroppedRecords = promMetrics.RecordDroppedRecords
		syslogReceiver, err := syslogrecv.New(
			cfg.Syslog,
			dbSink{s: s},
			ingestPipelineForConfig(cfg.Ingest),
			tlsCfg,
			s.logger,
			metrics,
		)
		if err != nil {
			return nil, fmt.Errorf("syslog receiver: %w", err)
		}
		s.syslogReceiver = syslogReceiver
	}

	if cfg.Ingest.OTLP.HTTPListen != "" {
		routing := cfg.Ingest.OTLP.Routing
		otlpCfg := otlphttp.Config{
			RecordRefused:         s.recordOTLPRefused,
			Listen:                cfg.Ingest.OTLP.HTTPListen,
			Routing:               &routing,
			MaxSpanBytes:          int(cfg.Ingest.OTLP.MaxSpanBytes),
			MaxColumns:            cfg.Storage.MaxColumns,
			FoldIndexedAttributes: cfg.Storage.FoldIndexedAttributes,
			Limits: limits.Config{
				MaxCompressedBytes:   int64(cfg.Ingest.Limits.MaxCompressedBodyBytes),
				MaxDecompressedBytes: int64(cfg.Ingest.Limits.MaxDecompressedBodyBytes),
			},
		}
		otlpCfg.Middleware = func(next http.Handler) http.Handler {
			if s.authEnabled() {
				next = s.otlpHTTPAuth(next)
			}
			return httpMetrics.observe(nil, RecoveryMiddleware(s.logger, next))
		}
		otlpCfg.AuthorizeIndex = func(ctx context.Context, index string) bool {
			if !s.canWriteIndexCtx(ctx, index) {
				s.emitAudit(ctx, nil, auth.AuditEvent{
					Action:     "ingest.reject",
					Resource:   index,
					StatusCode: http.StatusForbidden,
					ErrorCode:  string(ErrCodeForbidden),
				})
				return false
			}
			return true
		}
		otlpReceiver, err := otlphttp.New(
			otlpCfg,
			s.submitOTLPBatch,
			s.logger,
			promMetrics,
		)
		if err != nil {
			return nil, fmt.Errorf("otlp http receiver: %w", err)
		}
		s.otlpHTTPReceiver = otlpReceiver
	}
	if cfg.Ingest.OTLP.GRPCListen != "" {
		grpcMaxRecvBytes := int64(cfg.Ingest.OTLP.GRPCMaxRecvBytes)
		if grpcMaxRecvBytes < 0 || grpcMaxRecvBytes > math.MaxInt32 {
			return nil, fmt.Errorf("invalid ingest.otlp.grpc_max_recv_bytes %d: must be between 0 and %d", grpcMaxRecvBytes, math.MaxInt32)
		}
		routing := cfg.Ingest.OTLP.Routing
		otlpCfg := otlpgrpc.Config{
			RecordRefused:         s.recordOTLPRefused,
			ObserveExport:         func(d time.Duration) { promMetrics.observeIngestDuration("otlp", d) },
			Listen:                cfg.Ingest.OTLP.GRPCListen,
			MaxRecvBytes:          int(grpcMaxRecvBytes),
			Routing:               &routing,
			MaxSpanBytes:          int(cfg.Ingest.OTLP.MaxSpanBytes),
			MaxColumns:            cfg.Storage.MaxColumns,
			FoldIndexedAttributes: cfg.Storage.FoldIndexedAttributes,
		}
		if s.authEnabled() {
			otlpCfg.UnaryInterceptor = s.otlpGRPCAuth
		}
		otlpCfg.AuthorizeIndex = func(ctx context.Context, index string) bool {
			if !s.canWriteIndexCtx(ctx, index) {
				s.emitAudit(ctx, nil, auth.AuditEvent{
					Action:     "ingest.reject",
					Resource:   index,
					StatusCode: http.StatusForbidden,
					ErrorCode:  string(ErrCodeForbidden),
				})
				return false
			}
			return true
		}
		otlpReceiver, err := otlpgrpc.New(
			otlpCfg,
			func(ctx context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
				res, err := s.submitOTLPBatch(ctx, index, b)
				if errors.Is(err, database.ErrLowSpace) ||
					errors.Is(err, wal.ErrUnavailable) ||
					errors.Is(err, wal.ErrFenced) ||
					errors.Is(err, manifest.ErrFenced) ||
					errors.Is(err, colstore.ErrS3Unavailable) ||
					errors.Is(err, colstore.ErrStagingFull) ||
					errors.Is(err, columnar.ErrIndexUnavailable) {
					return otlpcommon.SubmitBatchResult{}, status.Error(codes.Unavailable, err.Error())
				}
				return res, err
			},
			s.logger,
			promMetrics,
		)
		if err != nil {
			return nil, fmt.Errorf("otlp grpc receiver: %w", err)
		}
		s.otlpGRPCReceiver = otlpReceiver
	}

	esCfg := normalizedESCompatConfig(cfg.Ingest)
	esHandshake, err := eshttp.NewHandshake(eshttp.Config{
		AdvertisedVersion: esCfg.AdvertisedVersion,
		ClusterName:       esCfg.ClusterName,
		DataDir:           cfg.DataDir,
	})
	if err != nil {
		return nil, err
	}
	s.esHandshake = esHandshake
	esStubs, err := eshttp.NewStubs(eshttp.Config{
		AdvertisedVersion: esCfg.AdvertisedVersion,
		ClusterName:       esCfg.ClusterName,
		DataDir:           cfg.DataDir,
	})
	if err != nil {
		return nil, err
	}
	s.esStubs = esStubs

	mux := http.NewServeMux()
	s.observeHTTP = func(next http.Handler) http.Handler { return httpMetrics.observe(mux, next) }

	mux.Handle("GET /metrics", s.metricsHandler())

	// Profiles show what the server runs, so they take an admin key.
	profile := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if s.requireScope(w, r, auth.ScopeAdmin) {
				h(w, r)
			}
		}
	}
	mux.HandleFunc("GET /api/v1/debug/pprof/", profile(pprof.Index))
	mux.HandleFunc("GET /api/v1/debug/pprof/cmdline", profile(pprof.Cmdline))
	mux.HandleFunc("GET /api/v1/debug/pprof/profile", profile(pprof.Profile))
	mux.HandleFunc("GET /api/v1/debug/pprof/symbol", profile(pprof.Symbol))
	mux.HandleFunc("GET /api/v1/debug/pprof/trace", profile(pprof.Trace))
	for _, name := range []string{"heap", "allocs", "goroutine", "mutex", "block", "threadcreate"} {
		mux.HandleFunc("GET /api/v1/debug/pprof/"+name, profile(pprof.Handler(name).ServeHTTP))
	}

	// Query endpoint (three-mode: sync/hybrid/async).
	mux.HandleFunc("POST /api/v1/query", compressMiddleware(s.handleQuery))
	mux.HandleFunc("GET /api/v1/query", compressMiddleware(s.handleQueryGet))
	mux.HandleFunc("POST /api/v1/query/stream", compressMiddleware(s.handleQueryStream))
	mux.HandleFunc("GET /api/v1/query/explain", compressMiddleware(s.handleQueryExplain))

	// SQL REST endpoints.
	mux.HandleFunc("POST /api/v1/sql", compressMiddleware(s.handleSQL))
	mux.HandleFunc("GET /api/v1/sql", compressMiddleware(s.handleSQLGet))
	mux.HandleFunc("POST /api/v1/sql/explain", compressMiddleware(s.handleSQLExplain))
	mux.HandleFunc("GET /api/v1/sql/explain", compressMiddleware(s.handleSQLExplain))

	// ClickHouse HTTP protocol adapter.
	chHandler := chhttp.NewHandler(chhttp.Config{
		Executor:           s.QueryExecutor(),
		Authenticator:      s.SessionAuthenticator(),
		MaxQueryLength:     runtimeCfg.Query.MaxQueryLength,
		Logger:             s.logger,
		SessionFromRequest: s.chSessionFromRequest,
	})
	mux.Handle("GET /ch/ping", chHandler)
	mux.Handle("HEAD /ch/ping", chHandler)
	mux.Handle("GET /ch", chHandler)
	mux.Handle("POST /ch", chHandler)
	mux.Handle("GET /ch/{$}", chHandler)
	mux.Handle("POST /ch/{$}", chHandler)

	// Job management (for async/hybrid jobs).
	mux.HandleFunc("GET /api/v1/query/jobs/{id}", compressMiddleware(s.handleGetJob))
	mux.HandleFunc("DELETE /api/v1/query/jobs/{id}", s.handleCancelJob)
	mux.HandleFunc("GET /api/v1/query/jobs", compressMiddleware(s.handleListJobs))

	// Streaming columnar export jobs.
	mux.HandleFunc("POST /api/v1/export", s.handleCreateExport)
	mux.HandleFunc("GET /api/v1/export/{id}", s.handleGetExport)
	mux.HandleFunc("DELETE /api/v1/export/{id}", s.handleCancelExport)

	// External Parquet/Iceberg lake indexing and event-driven workers.
	mux.HandleFunc("POST /api/v1/lake/index", s.handleLakeIndex)
	mux.HandleFunc("GET /api/v1/lake/indexers", s.handleListLakeIndexers)
	mux.HandleFunc("GET /api/v1/lake/indexers/{name}", s.handleGetLakeIndexer)
	mux.HandleFunc("PUT /api/v1/lake/indexers/{name}", s.handleUpsertLakeIndexer)
	mux.HandleFunc("DELETE /api/v1/lake/indexers/{name}", s.handleDeleteLakeIndexer)
	mux.HandleFunc("POST /api/v1/lake/indexers/{name}/pause", s.handlePauseLakeIndexer)
	mux.HandleFunc("POST /api/v1/lake/indexers/{name}/resume", s.handleResumeLakeIndexer)
	mux.HandleFunc("POST /api/v1/lake/indexers/{name}/flush", s.handleFlushLakeIndexer)
	mux.HandleFunc("POST /api/v1/lake/indexers/{name}/backfill", s.handleBackfillLakeIndexer)

	mux.HandleFunc("GET /api/v1/indexes", s.handleListIndexes)
	mux.HandleFunc("GET /api/v1/indexes/{index}", s.handleGetIndex)
	mux.HandleFunc("PUT /api/v1/indexes/{index}", s.handleCreateIndex)
	mux.HandleFunc("PATCH /api/v1/indexes/{index}", s.handlePatchIndex)
	mux.HandleFunc("DELETE /api/v1/indexes/{index}", s.handleDeleteIndex)
	mux.HandleFunc("GET /api/v1/indexes/{index}/columns", s.handleIndexColumns)
	mux.HandleFunc("POST /api/v1/indexes/{index}/compact", s.handleCompactIndex)
	mux.HandleFunc("GET /api/v1/indexes/{index}/partitions", s.handleListPartitions)
	mux.HandleFunc("DELETE /api/v1/indexes/{index}/partitions/{start}", s.handleDropPartition)
	mux.HandleFunc("POST /api/v1/indexes/{index}/partitions/{start}/detach", s.handleDetachPartition)
	mux.HandleFunc("POST /api/v1/indexes/{index}/partitions/{start}/move", s.handleMovePartition)
	mux.HandleFunc("POST /api/v1/indexes/{index}/partitions/attach", s.handleAttachPartition)

	// Online backup and restore (admin scope).
	mux.HandleFunc("POST /api/v1/backups", s.handleCreateBackup)
	mux.HandleFunc("GET /api/v1/backups", s.handleListBackups)
	mux.HandleFunc("GET /api/v1/backups/jobs/{id}", s.handleGetBackupJob)
	mux.HandleFunc("DELETE /api/v1/backups/jobs/{id}", s.handleCancelBackupJob)
	mux.HandleFunc("POST /api/v1/restore", s.handleRestore)

	mux.HandleFunc("POST /api/v1/ingest", s.handleIngestEvents)
	mux.HandleFunc("POST /api/v1/ingest/raw", s.handleIngestRaw)
	mux.HandleFunc("POST /api/v1/load", s.handleCreateLoad)
	mux.HandleFunc("GET /api/v1/load/{id}", s.handleGetLoad)
	mux.HandleFunc("DELETE /api/v1/load/{id}", s.handleCancelLoad)
	mux.HandleFunc("GET /api/v1/loads", s.handleListLoads)
	mux.HandleFunc("POST /api/v1/indexes/{index}/load-ledger/prune", s.handlePruneLoadLedger)
	mux.HandleFunc("POST /api/v1/tables/external", s.handleCreateExternalTable)
	mux.HandleFunc("GET /api/v1/tables/external", s.handleListExternalTables)
	mux.HandleFunc("DELETE /api/v1/tables/external/{name}", s.handleDeleteExternalTable)
	mux.HandleFunc("POST /services/collector/event", s.handleSplunkHECEvent)
	mux.HandleFunc("POST /services/collector", s.handleSplunkHECEvent)
	mux.HandleFunc("POST /services/collector/event/1.0", s.handleSplunkHECEvent)
	mux.HandleFunc("OPTIONS /services/collector", s.handleSplunkHECOptions)
	mux.HandleFunc("OPTIONS /services/collector/event", s.handleSplunkHECOptions)
	mux.HandleFunc("OPTIONS /services/collector/event/1.0", s.handleSplunkHECOptions)
	mux.HandleFunc("POST /services/collector/raw", s.handleSplunkHECRaw)
	mux.HandleFunc("POST /services/collector/ack", s.handleSplunkHECAck)
	mux.HandleFunc("GET /services/collector/health", s.handleSplunkHECHealth)
	mux.HandleFunc("GET /services/collector/health/1.0", s.handleSplunkHECHealth)
	// PPL command and function catalog.
	mux.HandleFunc("GET /api/v1/catalog", s.handleCatalog)

	mux.HandleFunc("GET /api/v1/fields", compressMiddleware(s.handleListFields))
	mux.HandleFunc("GET /api/v1/fields/{name}/values", compressMiddleware(s.handleFieldValues))

	mux.HandleFunc("GET /api/v1/stats", compressMiddleware(s.handleStats))

	mux.HandleFunc("GET /api/v1/config", s.handleGetConfig)
	mux.HandleFunc("PATCH /api/v1/config", s.handlePatchConfig)
	mux.HandleFunc("POST /api/v1/system/flush-logs", s.handleFlushSystemLogs)

	mux.HandleFunc("GET /api/v1/histogram", compressMiddleware(s.handleHistogram))

	// Elasticsearch compatibility.
	mux.Handle("GET /{$}", s.esCompatibilityHandler("root", esHandshake))
	mux.Handle("GET /_xpack", s.esCompatibilityHandler("xpack", http.HandlerFunc(esStubs.XPackInfo)))
	mux.Handle("GET /_xpack/license", s.esCompatibilityHandler("license", http.HandlerFunc(esStubs.XPackLicense)))
	mux.Handle("GET /_license", s.esCompatibilityHandler("license", http.HandlerFunc(esStubs.XPackLicense)))
	mux.Handle("GET /_cat/templates", s.esCompatibilityHandler("templates", http.HandlerFunc(esStubs.EmptyArray)))
	mux.Handle("GET /_cat/indices", s.esCompatibilityHandler("cat_indices", http.HandlerFunc(esStubs.EmptyArray)))
	mux.Handle("GET /_cluster/health", s.esCompatibilityHandler("cluster_health", http.HandlerFunc(esStubs.ClusterHealth)))
	mux.Handle("PUT /_index_template/{name...}", s.esCompatibilityHandler("template", http.HandlerFunc(esStubs.Acknowledged)))
	mux.Handle("GET /_index_template/{name...}", s.esCompatibilityHandler("template", http.HandlerFunc(esStubs.IndexTemplates)))
	mux.Handle("GET /_ilm/policy/{name...}", s.esCompatibilityHandler("ilm", http.HandlerFunc(esStubs.NotFound)))
	mux.Handle("GET /_ingest/pipeline/{name...}", s.esCompatibilityHandler("pipeline", http.HandlerFunc(esStubs.NotFound)))
	mux.Handle("GET /_nodes/{path...}", s.esCompatibilityHandler("nodes", http.HandlerFunc(esStubs.NodesHTTP)))
	mux.Handle("GET /_alias", s.esCompatibilityHandler("alias", http.HandlerFunc(esStubs.EmptyAliases)))
	mux.Handle("GET /_data_stream/{name...}", s.esCompatibilityHandler("datastream", http.HandlerFunc(esStubs.EmptyDataStreams)))
	mux.Handle("PUT /_data_stream/{name...}", s.esCompatibilityHandler("datastream", http.HandlerFunc(esStubs.Acknowledged)))
	mux.Handle("GET /_search", s.esCompatibilityHandler("search", http.HandlerFunc(esStubs.EmptySearch)))
	mux.Handle("POST /_security/user/_authenticate", s.esCompatibilityHandler("security", http.HandlerFunc(esStubs.Authenticated)))
	mux.HandleFunc("POST /_bulk", s.handleESBulk)
	mux.HandleFunc("POST /_data_stream/{data_stream}/_bulk", s.handleESBulk)
	mux.HandleFunc("POST /{index}/_bulk", s.handleESBulk)
	mux.HandleFunc("POST /{index}/_doc", s.handleESIndexDoc)

	mux.HandleFunc("GET /api/v1/status", s.handleStatus)

	// Auth management — only registered when auth is enabled, 404 otherwise.
	if cfg.KeyStore != nil {
		mux.HandleFunc("POST /api/v1/auth/keys", s.handleCreateKey)
		mux.HandleFunc("GET /api/v1/auth/keys", s.handleListKeys)
		mux.HandleFunc("PATCH /api/v1/auth/keys/{id}", s.handleUpdateKey)
		mux.HandleFunc("DELETE /api/v1/auth/keys/{id}", s.handleRevokeKey)
		mux.HandleFunc("POST /api/v1/auth/rotate-root", s.handleRotateRoot)
	} else {
		disabled := authDisabledHandler()
		mux.HandleFunc("POST /api/v1/auth/keys", disabled)
		mux.HandleFunc("GET /api/v1/auth/keys", disabled)
		mux.HandleFunc("PATCH /api/v1/auth/keys/{id}", disabled)
		mux.HandleFunc("DELETE /api/v1/auth/keys/{id}", disabled)
		mux.HandleFunc("POST /api/v1/auth/rotate-root", disabled)
	}

	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /ready", s.handleReady)

	for _, register := range s.extraRoutes {
		register(mux, s)
	}

	// Build middleware chain (execution order, outer → inner):
	// Recovery → RequestID → Logging → Auth → RateLimit → MaxBody → DualLimit → [custom] → esIndexHead → policyResolver → restrictRoutes → mux.
	// Auth runs before rate limiting so unauthenticated requests don't consume quota.
	var handler http.Handler = restrictRoutes(mux, s.restrictionAwareRoutes)
	handler = s.policyResolverMiddleware(mux, handler)
	handler = s.esIndexHeadMiddleware(handler)
	for i := len(s.extraMiddleware) - 1; i >= 0; i-- {
		handler = s.extraMiddleware[i](handler)
	}
	handler = bodyLimits(cfg.Ingest, promMetrics, handler)
	handler = MaxBodyMiddleware(int64(cfg.Ingest.MaxBodySize), handler)
	if cfg.HTTP.RateLimit > 0 {
		s.rateLimiter = NewRateLimiter(cfg.HTTP.RateLimit, int(cfg.HTTP.RateLimit)*2)
		handler = RateLimitMiddleware(s.rateLimiter, handler)
	}
	handler = AuthMiddleware(s.authenticator, s.auditSink, handler)
	handler = LoggingMiddleware(s.logger, handler)
	handler = RequestIDMiddleware(handler)
	handler = RecoveryMiddleware(s.logger, handler)

	s.httpServer = &http.Server{
		Addr:              cfg.Addr,
		Handler:           handler,
		IdleTimeout:       defaultIdleTimeout(cfg.HTTP.IdleTimeout),
		ReadHeaderTimeout: defaultReadHeaderTimeout(cfg.HTTP.ReadHeaderTimeout),
	}

	return s, nil
}

func (s *Server) esIndexHeadMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead && isESIndexHeadProbe(r.URL.Path) {
			s.esCompatibilityHandler("index_head", http.HandlerFunc(s.esStubs.HeadOK)).ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isESIndexHeadProbe(path string) bool {
	trimmed := strings.Trim(path, "/")
	if trimmed == "health" || trimmed == "ready" || trimmed == "metrics" || trimmed == "ch" {
		return false
	}
	return trimmed != "" && !strings.Contains(trimmed, "/") && !strings.HasPrefix(trimmed, "_")
}

func normalizedESCompatConfig(ingest config.IngestConfig) config.ESCompatConfig {
	defaults := config.DefaultConfig().Ingest.ESCompat
	out := ingest.ESCompat
	if out.AdvertisedVersion == "" {
		out.AdvertisedVersion = defaults.AdvertisedVersion
	}
	if out.ClusterName == "" {
		out.ClusterName = defaults.ClusterName
	}
	return out
}

func (s *Server) remoteStorageActive() bool {
	return s.objStore != nil ||
		s.l1Cache != nil ||
		s.nvmeCache != nil ||
		strings.TrimSpace(s.storageCfg.EffectiveObjectStore().URI) != ""
}

// ObjectStore returns the active object store when remote storage is configured, or nil.
// Serves remote manifest, lake scanner, and server telemetry integration (#405, #409, #411).
func (s *Server) ObjectStore() objstore.Store {
	return s.objStore
}

// L1Cache returns the active Tier-1 RAM block cache in remote storage mode, or nil.
func (s *Server) L1Cache() *cache.L1Cache {
	return s.l1Cache
}

// NVMeCache returns the active Tier-2 local NVMe segment cache in remote storage mode, or nil.
func (s *Server) NVMeCache() *cache.NVMeCache {
	return s.nvmeCache
}

func (s *Server) initRemoteStorage() error {
	oc := s.storageCfg.EffectiveObjectStore()
	uri := strings.TrimSpace(oc.URI)
	walCfg := s.runtimeCfg.Ingest.WAL
	if s.walObjStore == nil && strings.TrimSpace(walCfg.S3Bucket) != "" {
		walEndpoint := strings.TrimSpace(walCfg.S3Endpoint)
		if walEndpoint == "" {
			walEndpoint = oc.Endpoint
		}
		walRegion := strings.TrimSpace(walCfg.S3Region)
		if walRegion == "" {
			walRegion = oc.Region
		}
		walClient, err := s3.New(context.Background(), s3.Config{
			Bucket:          strings.TrimSpace(walCfg.S3Bucket),
			Prefix:          strings.TrimSpace(walCfg.S3Prefix),
			Endpoint:        walEndpoint,
			Region:          walRegion,
			ForcePathStyle:  oc.ForcePathStyle,
			Anonymous:       oc.Anonymous,
			AllowAnonymous:  oc.Anonymous,
			AccessKeyID:     oc.AccessKeyID,
			SecretAccessKey: oc.SecretAccessKey,
		})
		if err != nil {
			return fmt.Errorf("init wal object store: %w", err)
		}
		s.walObjStore = walClient
		s.ownsWALObjStore = true
	}
	if s.walObjStore != nil {
		s.dbCfg.WALObjStore = s.walObjStore
	}
	if uri == "" && s.objStore == nil {
		if s.rootPool != nil {
			s.rootPool.DisableCachePool()
		}
		return nil
	}
	mode, err := colstore.ParseStorageMode(s.storageCfg.EffectiveMode())
	if err != nil {
		return fmt.Errorf("init storage mode: %w", err)
	}
	onUnavail, err := colstore.ParseOnUnavailablePolicy(s.storageCfg.EffectiveOnUnavailable())
	if err != nil {
		return fmt.Errorf("init on_unavailable: %w", err)
	}
	if s.objStore == nil && uri != "" {
		uploadPartBytes := s.storageCfg.S3.UploadPartBytes.Int64()
		if uploadPartBytes <= 0 {
			uploadPartBytes = 16 << 20
		}
		uploadWorkers := s.storageCfg.S3.UploadConcurrency
		if uploadWorkers <= 0 {
			uploadWorkers = 4
		}
		client, err := s3.New(context.Background(), s3.Config{
			URI:                     oc.URI,
			Endpoint:                oc.Endpoint,
			Region:                  oc.Region,
			ForcePathStyle:          oc.ForcePathStyle,
			Anonymous:               oc.Anonymous,
			AllowAnonymous:          oc.Anonymous,
			AccessKeyID:             oc.AccessKeyID,
			SecretAccessKey:         oc.SecretAccessKey,
			MaxInflightGets:         oc.MaxInflightGets,
			PerQueryMaxInflightGets: oc.PerQueryMaxInflightGets,
			HedgeEnabled:            oc.HedgeEnabled,
			HedgeMinDelay:           oc.HedgeMinDelay.Duration(),
			CoalesceGapMetadata:     oc.CoalesceGapMetadata.Int64(),
			CoalesceGapData:         oc.CoalesceGapData.Int64(),
			MaxCoalescedRange:       oc.MaxCoalescedRange.Int64(),
			SinglePutMaxBytes:       uploadPartBytes,
			MultipartPartBytes:      uploadPartBytes,
			MultipartWorkers:        uploadWorkers,
		})
		if err != nil {
			return fmt.Errorf("init object store: %w", err)
		}
		s.objStore = client
		s.ownsObjStore = true
	}

	if s.objStore != nil && mode != colstore.StorageModeLocal {
		if cbStore, ok := s.objStore.(*objstore.CircuitBreakerStore); ok {
			s.circuitBreaker = cbStore.Breaker()
		} else {
			cb := objstore.NewCircuitBreaker(objstore.CircuitBreakerConfig{})
			s.objStore = objstore.NewCircuitBreakerStore(s.objStore, cb)
			s.circuitBreaker = cb
		}
	}

	cc := s.storageCfg.Cache
	if s.l1Cache == nil && (uri != "" || cc.RAMBytes > 0) {
		var cachePool *mem.BytePool
		if s.rootPool != nil {
			cachePool = s.rootPool.Cache
		}
		l1, err := cache.NewL1(cache.L1Config{
			MaxBytes:       cc.RAMBytes.Int64(),
			ObjectStoreURI: uri,
			Pool:           cachePool,
		})
		if err != nil {
			s.closeRemoteStorage()
			return fmt.Errorf("init l1 cache: %w", err)
		}
		s.l1Cache = l1
		s.ownsL1Cache = l1 != nil
	}

	if s.nvmeCache == nil && (uri != "" || strings.TrimSpace(cc.Dir) != "") {
		l2, err := cache.OpenNVMe(cache.NVMeConfig{
			Dir:            cc.Dir,
			DataDir:        s.dbCfg.DataDir,
			ObjectStoreURI: uri,
			DiskBytes:      cc.DiskBytes.Int64(),
			SegmentBytes:   cc.SegmentBytes.Int64(),
			DirectIO:       cc.DirectIO,
			MinFreeSpace:   s.dbCfg.MinFreeSpace,
		})
		if err != nil {
			s.closeRemoteStorage()
			return fmt.Errorf("init nvme cache: %w", err)
		}
		s.nvmeCache = l2
		s.ownsNVMeCache = l2 != nil
	}

	if s.objStore != nil {
		s.dbCfg.ObjStore = s.objStore
	}
	if mode != colstore.StorageModeLocal && s.objStore != nil {
		if mode == colstore.StorageModeS3Primary && s.dbCfg.Catalog == nil {
			s.s3Catalog = manifest.NewS3Catalog(manifest.S3CatalogOptions{
				Store:         s.objStore,
				ForceTakeover: s.storageCfg.S3.ForceTakeover,
			})
			s.dbCfg.Catalog = s.s3Catalog
		}
		s.dbCfg.StorageMode = mode
		s.dbCfg.ObjStore = s.objStore
		s.dbCfg.CircuitBreaker = s.circuitBreaker
		s.dbCfg.L1Cache = s.l1Cache
		s.dbCfg.NVMeCache = s.nvmeCache
		s.dbCfg.WriteThrough = cc.WriteThrough || (!cc.DirectIO && cc.RAMBytes == 0 && cc.DiskBytes == 0 && s.storageCfg.Mode != "")
		s.dbCfg.OnUnavailable = onUnavail
		s.dbCfg.S3ColdAfter = s.storageCfg.S3.ColdAfter.Duration()
		s.dbCfg.StagingMaxBytes = s.storageCfg.StagingMaxBytes.Int64()
		s.dbCfg.GCGracePeriod = s.storageCfg.S3.GCGracePeriod.Duration()
		if s.storageIOBudget != nil {
			s.dbCfg.StorageIOBudget = s.storageIOBudget
		}
	}
	return nil
}

func (s *Server) closeRemoteStorage() {
	if s.s3Catalog != nil {
		if err := s.s3Catalog.Close(); err != nil {
			s.logger.Error("s3 catalog close error", "error", err)
		}
		s.s3Catalog = nil
	}
	if s.ownsNVMeCache && s.nvmeCache != nil {
		if err := s.nvmeCache.Close(); err != nil {
			s.logger.Error("nvme cache close error", "error", err)
		}
		s.ownsNVMeCache = false
	}
	if s.ownsL1Cache && s.l1Cache != nil {
		if err := s.l1Cache.Close(); err != nil {
			s.logger.Error("l1 cache close error", "error", err)
		}
		s.ownsL1Cache = false
	}
	if s.ownsWALObjStore && s.walObjStore != nil {
		if err := s.walObjStore.Close(); err != nil {
			s.logger.Error("wal object store close error", "error", err)
		}
		s.ownsWALObjStore = false
	}
	if s.ownsObjStore && s.objStore != nil {
		if err := s.objStore.Close(); err != nil {
			s.logger.Error("object store close error", "error", err)
		}
		s.ownsObjStore = false
	}
}

func (s *Server) openDatabase() error {
	// A reload during startup must apply to the opened database.
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	if s.db != nil {
		return nil
	}
	if err := s.initRemoteStorage(); err != nil {
		return err
	}
	s.dbCfg.MaxMemory = int64(s.queryCfg.MaxMemory)
	s.dbCfg.ResultCacheBytes = int64(s.queryCfg.ResultCacheBytes)
	s.dbCfg.QueryTimeout = s.queryCfg.Timeout.Duration()
	s.dbCfg.MaxTimeRange = s.queryCfg.MaxTimeRange.Duration()
	s.dbCfg.MaxQueryWorkers = s.queryCfg.MaxWorkers
	s.dbCfg.LedgerRetention = s.ingestCfg.Load.LedgerRetention.Duration()
	db, err := database.Open(s.dbCfg)
	if err != nil {
		s.closeRemoteStorage()
		return fmt.Errorf("open database: %w", err)
	}
	s.db = db
	s.activeDB.Store(db)
	s.loadManager = load.NewManager(load.ManagerOptions{
		Config:      s.ingestCfg.Load,
		Target:      db,
		PolicyGuard: s.loadPolicyGuard,
		S3Factory:   s.loadS3Factory,
		Logger:      s.logger,
		OnJobComplete: func(snap *load.JobSnapshot) {
			if snap == nil {
				return
			}
			var dur time.Duration
			if snap.CompletedAt != nil && !snap.StartedAt.IsZero() {
				dur = snap.CompletedAt.Sub(snap.StartedAt)
			}
			db.RecordIngestLog(sysdb.IngestLogRow{
				Time:         time.Now().UTC(),
				Protocol:     "parquet_load",
				Table:        snap.Index,
				KeyID:        snap.KeyID,
				Rows:         snap.RowsLoaded,
				Bytes:        snap.BytesRead,
				RejectedRows: snap.RowsFailed + snap.RowsExpired,
				DurationMs:   max(int64(0), dur.Milliseconds()),
				Error:        snap.Error,
			})
		},
	})
	if s.lakeCatalog == nil {
		guard := s.loadPolicyGuard
		if guard == nil {
			guard = load.NewDefaultPolicyGuard(s.ingestCfg.Load)
		}
		provider := parquetscan.NewProvider(parquetscan.ProviderOptions{
			PolicyGuard: guard,
			S3Factory:   s.loadS3Factory,
			L1Cache:     s.l1Cache,
			NVMeCache:   s.nvmeCache,
		})
		icebergProvider := parquetscan.NewIcebergProvider(parquetscan.IcebergProviderOptions{
			PolicyGuard: guard,
			S3Factory:   s.loadS3Factory,
			HTTPClient:  s.icebergHTTPClient,
			MetaCache:   provider.MetaCache(),
			L1Cache:     s.l1Cache,
			NVMeCache:   s.nvmeCache,
		})
		var persistPath string
		if s.dbCfg.Dir != "" {
			persistPath = filepath.Join(s.dbCfg.Dir, "external_tables.json")
		}
		reg, regErr := lake.NewRegistry(lake.RegistryOptions{
			PolicyGuard: guard,
			PersistPath: persistPath,
			Providers:   []lake.TableProvider{provider, icebergProvider},
		})
		if regErr != nil {
			s.loadManager.Close()
			_ = db.Close()
			s.closeRemoteStorage()
			return fmt.Errorf("open external table registry: %w", regErr)
		}
		s.lakeCatalog = reg
	}
	db.SetLakeCatalog(s.lakeCatalog)

	lakeDataDir := s.dbCfg.DataDir
	var lakePersistPath string
	var cleanupEphemeralLake func()
	if strings.TrimSpace(lakeDataDir) != "" {
		lakePersistPath = filepath.Join(lakeDataDir, "lake_indexers.json")
	} else {
		tmpLakeDir, terr := os.MkdirTemp("", "lynxdb-lake-*")
		if terr != nil {
			s.loadManager.Close()
			_ = db.Close()
			s.closeRemoteStorage()
			return fmt.Errorf("create ephemeral lake dir: %w", terr)
		}
		s.ephemeralLakeDir = tmpLakeDir
		lakeDataDir = tmpLakeDir
		cleanupEphemeralLake = func() { _ = os.RemoveAll(tmpLakeDir) }
	}
	var lakeCfg config.LakeConfig
	if s.runtimeCfg != nil {
		lakeCfg = s.runtimeCfg.Lake
	}
	lakeMgr, lmErr := indexer.NewLakeIndexerManager(indexer.LakeIndexerManagerOptions{
		LakeConfig:      lakeCfg,
		DefaultObjStore: s.storageCfg.EffectiveObjectStore(),
		DataDir:         lakeDataDir,
		PersistPath:     lakePersistPath,
		SpillDir:        s.dbCfg.SpillDir,
		FileObserver:    s.promMetrics,
		Logger:          s.logger,
		S3Factory:       s.lakeS3Factory,
		SQSFactory:      s.lakeSQSFactory,
		KafkaFactory:    s.lakeKafkaFactory,
	})
	if lmErr != nil {
		if cleanupEphemeralLake != nil {
			cleanupEphemeralLake()
		}
		s.loadManager.Close()
		_ = db.Close()
		s.closeRemoteStorage()
		return fmt.Errorf("init lake indexer manager: %w", lmErr)
	}
	if startErr := lakeMgr.Start(context.Background()); startErr != nil {
		_ = lakeMgr.Close()
		if cleanupEphemeralLake != nil {
			cleanupEphemeralLake()
		}
		s.loadManager.Close()
		_ = db.Close()
		s.closeRemoteStorage()
		return fmt.Errorf("start lake indexer manager: %w", startErr)
	}
	s.lakeIndexerMgr = lakeMgr
	db.SetLakeIndexerManager(lakeMgr, cleanupEphemeralLake)
	s.promMetrics.registry.MustRegister(lakeMgr.Metrics())
	s.promMetrics.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_queries_running",
		Help: "Queries holding an execution slot, including jobs and streams.",
	}, func() float64 { return float64(db.ActiveQueries()) }))
	s.promMetrics.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "lynxdb_query_queue_depth",
		Help: "Queries currently waiting in the admission queue.",
	}, func() float64 { return float64(db.QueuedQueries()) }))
	s.promMetrics.CountExpired(db.Expired)
	s.promMetrics.CountRemovedBySize(db.RemovedBySize)
	s.promMetrics.registerStorage(db)
	s.promMetrics.registerResultCache(db)
	s.promMetrics.registerSystemTables(db)
	if s.objStore != nil || s.l1Cache != nil || s.nvmeCache != nil {
		s.promMetrics.registerObjStore(s.objStore, s.l1Cache, s.nvmeCache)
	}
	s.indexRegistry.MustRegister(indexCollector{db: db})
	s.indexRegistry.MustRegister(activeByKeyCollector{db: db})
	s.promMetrics.registry.MustRegister(healthCollector{db: db, desc: prometheus.NewDesc(
		"lynxdb_health_reason", "Whether a server health problem is active.", []string{"reason"}, nil,
	)})
	s.attachSystemHooks(db)

	return nil
}

// Start serves probes while opening indexes and starting receivers. It
// accepts other requests until ctx is canceled, then drains and closes.
func (s *Server) Start(ctx context.Context) error {
	if s.rateLimiter != nil {
		defer s.rateLimiter.Stop()
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.httpServer.Addr)
	if err != nil {
		s.closeDB()
		return fmt.Errorf("api: listen: %w", err)
	}
	if s.tlsConfig != nil {
		ln = tls.NewListener(ln, s.tlsConfig)
	}
	s.listenAddr.Store(ln.Addr().String())
	s.httpServer.Handler = s.observeHTTP(s.admitRequests(s.httpServer.Handler))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	served := make(chan error, 1)
	go func() {
		err := s.httpServer.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		served <- err
		cancel()
	}()

	if err := s.openDatabase(); err != nil {
		return errors.Join(err, s.httpServer.Close(), <-served)
	}
	if ctx.Err() == nil {
		err = s.startReceivers(ctx)
	}
	if err == nil && ctx.Err() == nil {
		s.promMetrics.SetListenerUp("es", true)
		close(s.ready)
		s.logger.Info("API server started", "addr", s.Addr())
		<-ctx.Done()
	}
	s.shutdown()

	return errors.Join(err, <-served)
}

// startReceivers starts the syslog and OTLP listeners and waits until each
// is bound.
func (s *Server) startReceivers(ctx context.Context) error {
	if s.syslogReceiver != nil {
		go func() {
			if err := s.syslogReceiver.Start(ctx); err != nil {
				s.logger.Error("syslog receiver stopped with error", "error", err)
			}
		}()
		s.syslogReceiver.WaitReady()
		if err := s.syslogReceiver.ReadyError(); err != nil {
			return fmt.Errorf("syslog: %w", err)
		}
	}
	if s.otlpHTTPReceiver != nil {
		go func() {
			if err := s.otlpHTTPReceiver.Start(ctx); err != nil {
				s.logger.Error("OTLP HTTP receiver stopped with error", "error", err)
			}
		}()
		s.otlpHTTPReceiver.WaitReady()
		if err := s.otlpHTTPReceiver.ReadyError(); err != nil {
			return fmt.Errorf("otlp http: %w", err)
		}
		s.promMetrics.SetListenerUp("otlp_http", true)
	}
	if s.otlpGRPCReceiver != nil {
		go func() {
			if err := s.otlpGRPCReceiver.Start(ctx); err != nil {
				s.logger.Error("OTLP gRPC receiver stopped with error", "error", err)
			}
		}()
		s.otlpGRPCReceiver.WaitReady()
		if err := s.otlpGRPCReceiver.ReadyError(); err != nil {
			return fmt.Errorf("otlp grpc: %w", err)
		}
		s.promMetrics.SetListenerUp("otlp_grpc", true)
	}
	if len(s.listeners) > 0 {
		qExec := s.QueryExecutor()
		sessAuth := s.SessionAuthenticator()
		for _, ln := range s.listeners {
			if err := ln.Start(ctx, qExec, sessAuth); err != nil {
				return fmt.Errorf("listener %s: %w", ln.Name(), err)
			}
			s.promMetrics.SetListenerUp(ln.Name(), true)
		}
	}

	return nil
}

func (s *Server) stopReceivers() {
	if s.syslogReceiver != nil {
		s.syslogReceiver.Stop()
	}
	if s.otlpHTTPReceiver != nil {
		_ = s.otlpHTTPReceiver.Stop(context.Background())
		s.promMetrics.SetListenerUp("otlp_http", false)
	}
	if s.otlpGRPCReceiver != nil {
		_ = s.otlpGRPCReceiver.Stop(context.Background())
		s.promMetrics.SetListenerUp("otlp_grpc", false)
	}
	if len(s.listeners) > 0 {
		shutCtx, cancel := context.WithTimeout(context.Background(), s.currentShutdownTimeout())
		defer cancel()
		for i := len(s.listeners) - 1; i >= 0; i-- {
			ln := s.listeners[i]
			if err := ln.Shutdown(shutCtx); err != nil {
				s.logger.Error("transport listener shutdown error", "listener", ln.Name(), "error", err)
			}
			s.promMetrics.SetListenerUp(ln.Name(), false)
		}
	}
}

// shutdown stops the receivers, drains the HTTP requests in flight and
// closes the database.
func (s *Server) shutdown() {
	s.requestMu.Lock()
	close(s.stopping)
	s.requestMu.Unlock()
	s.stopReceivers()
	s.cancelLakeJobs()
	s.cancelExportJobs()

	timeout := s.currentShutdownTimeout()
	s.logger.Info("shutting down: draining in-flight requests", "timeout", timeout)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// Shutdown closes the listener immediately. Keep it open for probes
	// until the requests admitted before stopping have drained.
	drained := make(chan struct{})
	go func() {
		s.requests.Wait()
		close(drained)
	}()
	select {
	case <-drained:
		// During the final flush the listener still serves both probes.
		s.closeDB()
	case <-ctx.Done():
		defer s.closeDB()
	}
	if err := s.httpServer.Shutdown(ctx); err != nil {
		s.logger.Error("HTTP server shutdown error", "error", err)
		// A partition transfer can still hold its store open. Closing the
		// connections cancels those requests before we wait for the stores.
		if err := s.httpServer.Close(); err != nil {
			s.logger.Error("HTTP server close error", "error", err)
		}
	}
	s.promMetrics.SetListenerUp("es", false)
}

// syncForRead makes the events appended so far count in the stats and fields
// of the indexes, which see only written events.
func (s *Server) syncForRead() {
	if err := s.db.Sync(); err != nil {
		s.logger.Warn("database sync failed", "error", err)
	}
}

func (s *Server) closeDB() {
	s.activeDB.Store(nil)
	if s.lakeIndexerMgr != nil {
		if err := s.lakeIndexerMgr.Close(); err != nil {
			s.logger.Error("lake indexer manager close error", "error", err)
		}
	}
	if s.loadManager != nil {
		if err := s.loadManager.Close(); err != nil {
			s.logger.Error("load manager close error", "error", err)
		}
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil {
			s.logger.Error("database close error", "error", err)
		}
	}
	s.closeRemoteStorage()
}

// dbSink hands the events of the syslog receiver to the database.
type dbSink struct{ s *Server }

func (d dbSink) Write(events []*event.Event) error {
	return d.s.submitEvents(context.Background(), "syslog", events)
}

// recordRefused counts only events that never reached an append.
func (s *Server) recordRefused(protocol, index string, count int) {
	s.promMetrics.protocolRefused.WithLabelValues(protocol).Add(float64(count))
	s.db.RecordRefused(index, int64(count))
}

func (s *Server) recordOTLPRefused(n int) { s.recordRefused("otlp", database.DefaultSource, n) }

func (s *Server) submitOTLPBatch(ctx context.Context, index string, b *shred.Batch) (otlpcommon.SubmitBatchResult, error) {
	if !s.canWriteIndexCtx(ctx, index) {
		s.emitAudit(ctx, nil, auth.AuditEvent{
			Action:     "ingest.reject",
			Resource:   index,
			StatusCode: http.StatusForbidden,
			ErrorCode:  string(ErrCodeForbidden),
		})
		return otlpcommon.SubmitBatchResult{}, status.Errorf(codes.PermissionDenied, "the API key is not authorized for index %s", index)
	}
	if err := s.admitIngestQuota(ctx, nil, index, int64(b.Bytes)); err != nil {
		return otlpcommon.SubmitBatchResult{}, fmt.Errorf("%w: %v", colstore.ErrIngestBufferFull, err)
	}
	protocol := "otlp_logs"
	if otlpcommon.SignalFromContext(ctx) == otlpcommon.SignalTraces {
		protocol = "otlp_traces"
		ctx = columnar.WithAutoCreatePreset(ctx, columnar.PresetTraces)
	}
	ingestStart := time.Now()
	dur, ok := wal.DurabilityFromContext(ctx)
	if !ok {
		dur = s.db.DefaultDurability()
	}
	var done colstore.Appended
	var err error
	if dur == wal.DurabilityMemory {
		done, err = s.db.AppendBatch(ctx, index, b)
	} else {
		done, _, err = s.db.AppendBatchWithDurability(ctx, index, b, dur)
	}
	totals := done.IngestTotals(b.Bytes)
	s.promMetrics.recordProtocol("otlp", totals)
	s.recordIngestOutcome(ctx, protocol, index, done.Rows, int64(b.Bytes), done.Expired+done.Rejected, time.Since(ingestStart), err)
	if err != nil {
		s.promMetrics.RecordIngestError()
		if errors.Is(err, database.ErrLowSpace) {
			return otlpcommon.SubmitBatchResult{}, database.ErrLowSpace
		}
		return otlpcommon.SubmitBatchResult{}, err
	}
	if done.Rows > 0 {
		s.promMetrics.RecordIngest(int(done.Rows), 0)
		s.emitAudit(ctx, nil, auth.AuditEvent{
			Action:       "ingest.write",
			Resource:     index,
			StatusCode:   http.StatusOK,
			RowsReturned: done.Rows,
		})
	}
	res := otlpcommon.SubmitBatchResult{
		Accepted: int(done.Rows),
		Refused:  int(done.Expired + done.Rejected),
	}
	if done.Expired > 0 {
		res.Reason = "records older than index retention"
	}
	return res, nil
}

// submitEvents adds decoded events to the indexes they name using the
// database's default durability mode.
func (s *Server) submitEvents(ctx context.Context, protocol string, events []*event.Event) error {
	_, err := s.submitEventsWithDurability(ctx, protocol, events, s.db.DefaultDurability())
	return err
}

func (s *Server) submitEventsWithDurability(ctx context.Context, protocol string, events []*event.Event, dur wal.Durability) (colstore.IngestTotals, error) {
	ingestStart := time.Now()
	var totals colstore.IngestTotals
	var err error
	if dur == wal.DurabilityMemory {
		totals, err = s.db.AppendEventsWithStatsContext(ctx, events)
	} else {
		totals, err = s.db.AppendEventsWithDurability(ctx, events, dur)
	}
	s.promMetrics.recordProtocol(protocol, totals)
	s.recordEventsIngestOutcome(ctx, protocol, events, totals, time.Since(ingestStart), err)
	if err != nil {
		s.promMetrics.RecordIngestError()
		if errors.Is(err, database.ErrLowSpace) {
			return totals, database.ErrLowSpace
		}
		return totals, err
	}
	if totals.Events > 0 {
		s.promMetrics.RecordIngest(int(totals.Events), 0)
	}

	return totals, nil
}

func (s *Server) submitPipelineEventsWithDurability(ctx context.Context, protocol string, events []*event.Event, dur wal.Durability) (colstore.IngestTotals, error) {
	processed, err := ingestPipelineForConfig(s.currentIngestConfig()).Process(events)
	if err != nil {
		for _, e := range events {
			s.recordRefused(protocol, e.Index, 1)
		}
		return colstore.IngestTotals{}, err
	}
	return s.submitEventsWithDurability(ctx, protocol, processed, dur)
}

// authenticateSplunkToken authenticates a Splunk HEC token via s.authenticator
// and attaches the resolved Principal to r's context.
func (s *Server) authenticateSplunkToken(r *http.Request, token string) (context.Context, error) {
	p, err := s.authenticator.Authenticate(r.Context(), auth.Credentials{
		Scheme: "Splunk",
		Secret: token,
		Header: r.Header.Get("Authorization"),
	})
	if err != nil || p == nil {
		s.emitAudit(r.Context(), r, auth.AuditEvent{
			Action:     "auth.fail",
			Resource:   r.URL.Path,
			StatusCode: http.StatusUnauthorized,
			ErrorCode:  string(ErrCodeInvalidToken),
		})
		return nil, splunkhec.ErrInvalidToken
	}
	ctx := auth.WithPrincipal(r.Context(), p)
	if !p.Allows(auth.ScopeIngest) {
		s.emitAudit(ctx, r, auth.AuditEvent{
			Action:     "ingest.reject",
			Resource:   r.URL.Path,
			StatusCode: http.StatusForbidden,
			ErrorCode:  string(ErrCodeForbidden),
		})
		return nil, splunkhec.ErrForbidden
	}

	return ctx, nil
}

func (s *Server) splunkHECHandler() *splunkhec.Handler {
	return s.splunkHECHandlerFor(wal.DurabilityMemory)
}

func (s *Server) splunkHECHandlerFor(dur wal.Durability) *splunkhec.Handler {
	ingestCfg := s.currentIngestConfig()
	var ackFlush func(context.Context) error
	if dur == wal.DurabilityMemory {
		ackFlush = func(context.Context) error { return s.db.Sync() }
	}
	submitWithStats := func(ctx context.Context, events []*event.Event) (splunkhec.SubmitResult, error) {
		for _, ev := range events {
			idx := ev.Index
			if idx == "" {
				idx = database.DefaultSource
			}
			if !s.canWriteIndexCtx(ctx, idx) {
				s.emitAudit(ctx, nil, auth.AuditEvent{
					Action:     "ingest.reject",
					Resource:   idx,
					StatusCode: http.StatusForbidden,
					ErrorCode:  string(ErrCodeForbidden),
				})
				return splunkhec.SubmitResult{}, splunkhec.ErrForbiddenIndex
			}
		}
		if s.quotaEnforcer != nil && len(events) > 0 {
			var totalBytes int64
			for _, ev := range events {
				totalBytes += int64(len(ev.Raw))
			}
			idx := events[0].Index
			if idx == "" {
				idx = database.DefaultSource
			}
			if err := s.admitIngestQuota(ctx, nil, idx, totalBytes); err != nil {
				return splunkhec.SubmitResult{}, fmt.Errorf("%w: %v", colstore.ErrIngestBufferFull, err)
			}
		}
		totals, err := s.submitPipelineEventsWithDurability(ctx, "hec", events, dur)
		if err != nil {
			return splunkhec.SubmitResult{Accepted: totals.Events, Expired: totals.Expired}, err
		}
		s.emitAudit(ctx, nil, auth.AuditEvent{
			Action:       "ingest.write",
			Resource:     database.DefaultSource,
			StatusCode:   http.StatusOK,
			RowsReturned: totals.Events,
		})
		return splunkhec.SubmitResult{Accepted: totals.Events, Expired: totals.Expired}, nil
	}
	return splunkhec.NewHandler(splunkhec.Config{
		Auth:               s.splunkAuth,
		MaxBatchSize:       ingestCfg.MaxBatchSize,
		MaxLineBytes:       ingestCfg.MaxLineBytes,
		AckStore:           s.splunkAckStore,
		AckFlush:           ackFlush,
		RespondIngestError: func(w http.ResponseWriter, err error) { respondIngestError(w, err) },
		RecordRefused:      func(n int) { s.recordRefused("hec", database.DefaultSource, n) },
		SubmitWithStats:    submitWithStats,
	}, nil)
}

func (s *Server) handleSplunkHECEvent(w http.ResponseWriter, r *http.Request) {
	if !s.currentIngestConfig().SplunkHEC.Enabled {
		respondJSON(w, http.StatusNotFound, map[string]interface{}{"text": "HEC is disabled", "code": 4})
		return
	}
	dur, err := s.requestDurability(r)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	s.splunkHECHandlerFor(dur).HandleEvent(w, r)
}

// handleSplunkHECOptions answers the connection check that Docker's Splunk
// logging driver sends without a token before it posts events.
func (s *Server) handleSplunkHECOptions(w http.ResponseWriter, r *http.Request) {
	if !s.currentIngestConfig().SplunkHEC.Enabled {
		respondJSON(w, http.StatusNotFound, map[string]interface{}{"text": "HEC is disabled", "code": 4})
		return
	}
	w.Header().Set("Allow", "POST, OPTIONS")
	w.WriteHeader(http.StatusOK)
}

func (s *Server) handleSplunkHECRaw(w http.ResponseWriter, r *http.Request) {
	if !s.currentIngestConfig().SplunkHEC.Enabled {
		respondJSON(w, http.StatusNotFound, map[string]interface{}{"text": "HEC is disabled", "code": 4})
		return
	}
	dur, err := s.requestDurability(r)
	if err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return
	}
	s.splunkHECHandlerFor(dur).HandleRaw(w, r)
}

func (s *Server) handleSplunkHECHealth(w http.ResponseWriter, r *http.Request) {
	if !s.currentIngestConfig().SplunkHEC.Enabled {
		respondJSON(w, http.StatusNotFound, map[string]interface{}{"text": "HEC is disabled", "code": 4})
		return
	}
	s.splunkHECHandler().HandleHealth(w, r)
}

func (s *Server) handleSplunkHECAck(w http.ResponseWriter, r *http.Request) {
	if !s.currentIngestConfig().SplunkHEC.Enabled {
		respondJSON(w, http.StatusNotFound, map[string]interface{}{"text": "HEC is disabled", "code": 4})
		return
	}
	s.splunkHECHandler().HandleAck(w, r)
}

// WaitReady blocks until the server has completed initialization and is ready.
func (s *Server) WaitReady() {
	<-s.ready
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string {
	if v := s.listenAddr.Load(); v != nil {
		return v.(string)
	}

	return s.httpServer.Addr
}

// OTLPHTTPAddr returns the resolved canonical OTLP/HTTP listener address.
// It is empty when the listener is disabled.
func (s *Server) OTLPHTTPAddr() string {
	if s.otlpHTTPReceiver == nil {
		return ""
	}
	return s.otlpHTTPReceiver.Addr()
}

// OTLPGRPCAddr returns the resolved canonical OTLP/gRPC listener address.
// It is empty when the listener is disabled.
func (s *Server) OTLPGRPCAddr() string {
	if s.otlpGRPCReceiver == nil {
		return ""
	}
	return s.otlpGRPCReceiver.Addr()
}

// CHHTTPAddr returns the resolved canonical ClickHouse HTTP listener address
// when http.ch_listen is configured, or empty when disabled.
func (s *Server) CHHTTPAddr() string {
	if s.chListener == nil {
		return ""
	}
	return s.chListener.Addr()
}

// TLSEnabled reports whether the server is listening with TLS.
func (s *Server) TLSEnabled() bool {
	return s.tlsConfig != nil
}

// DB returns the database the server serves. For a server built by
// PrepareServer, call WaitReady before accessing the database.
func (s *Server) DB() *database.DB {
	return s.db
}

// RootPool returns the server's hierarchical memory pool.
func (s *Server) RootPool() *mem.RootPool {
	return s.rootPool
}

// indexDir is the directory of the indexes under a data directory, apart
// from the server's keys and certificates; an empty data directory keeps
// the indexes in a temporary one.
func indexDir(dataDir string) string {
	if dataDir == "" {
		return ""
	}

	return filepath.Join(dataDir, "indexes")
}

// bodyLimits bounds request bodies: the native ingest endpoints by
// ingest.max_body_size, every other route by the shipper limits.
func bodyLimits(cfg config.IngestConfig, hook limits.Hook, next http.Handler) http.Handler {
	maxBody := int64(cfg.MaxBodySize)
	native := limits.DualLimitMiddleware(limits.Config{
		MaxCompressedBytes:   maxBody,
		MaxDecompressedBytes: maxBody,
		CompressedSetting:    "ingest.max_body_size",
		DecompressedSetting:  "ingest.max_body_size",
	}, hook)(next)
	shipper := limits.DualLimitMiddleware(limits.Config{
		MaxCompressedBytes:   int64(cfg.Limits.MaxCompressedBodyBytes),
		MaxDecompressedBytes: int64(cfg.Limits.MaxDecompressedBodyBytes),
		CompressedSetting:    "ingest.limits.max_compressed_body_bytes",
		DecompressedSetting:  "ingest.limits.max_decompressed_body_bytes",
	}, hook)(next)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/ingest", "/api/v1/ingest/raw":
			native.ServeHTTP(w, r)
		default:
			shipper.ServeHTTP(w, r)
		}
	})
}

func defaultIdleTimeout(d time.Duration) time.Duration {
	if d == 0 {
		return 120 * time.Second
	}

	return d
}

func defaultReadHeaderTimeout(d time.Duration) time.Duration {
	if d == 0 {
		return 10 * time.Second
	}

	return d
}

func defaultShutdownTimeout(d time.Duration) time.Duration {
	if d == 0 {
		return 30 * time.Second
	}

	return d
}

func (s *Server) currentQueryConfig() config.QueryConfig {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()

	return s.queryCfg
}

func (s *Server) currentIngestConfig() config.IngestConfig {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()

	return s.ingestCfg
}

func (s *Server) currentShutdownTimeout() time.Duration {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()

	return s.shutdownTimeout
}

// requirePathValue extracts a named path parameter and validates it is non-empty.
// Returns the value and true on success. On failure, writes a 400 error response
// and returns ("", false).
func requirePathValue(r *http.Request, w http.ResponseWriter, key string) (string, bool) {
	val := r.PathValue(key)
	if val == "" {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest,
			fmt.Sprintf("missing required path parameter: %s", key))

		return "", false
	}

	return val, true
}

func mergePolicy(s config.StorageConfig) colstore.MergePolicy {
	return colstore.MergePolicy{
		FanIn:              s.MergeFanIn,
		MaxConcurrent:      s.MergeMaxConcurrent,
		Backlog:            s.MergeBacklog,
		BoostWorkers:       s.MergeBoostWorkers,
		LoneRewriteWorkers: s.LoneRewriteWorkers,
		DeferWordIndexTier: s.MergeDeferWordIndexTier,
	}
}

func backpressureConfig(i config.IngestConfig) colstore.BackpressureConfig {
	return colstore.BackpressureConfig{
		ThrottleParts: i.ThrottleParts, MaxParts: i.MaxParts,
		ThrottleRunsToMerge: i.ThrottleRunsToMerge, MaxRunsToMerge: i.MaxRunsToMerge,
		WaitTimeout: i.BackpressureWaitTimeout.Duration(),
	}
}
