package indexer

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer/kafkaproto"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

// Control-plane sentinel errors returned by LakeIndexerManager.
var (
	ErrIndexerNotFound = errors.New("lake indexer not found")
	ErrIndexerExists   = errors.New("lake indexer already exists")
	ErrIndexerReadOnly = errors.New("lake indexer is declared in server config (origin: config) and cannot be mutated or deleted dynamically")
	ErrInvalidIndexer  = errors.New("invalid lake indexer configuration")
)

// WorkerSnapshot is the redacted control-plane representation returned by REST
// endpoints (GET /api/v1/lake/indexers/*) and system.lake_indexers.
type WorkerSnapshot struct {
	Name         string                 `json:"name"`
	Origin       Origin                 `json:"origin"`
	Enabled      bool                   `json:"enabled"`
	State        WorkerState            `json:"state"`
	Queue        WorkerQueueView        `json:"queue"`
	Source       WorkerSourceView       `json:"source"`
	SidecarStore WorkerSidecarStoreView `json:"sidecar_store"`
	Options      WorkerOptionsView      `json:"options"`
	Runtime      WorkerRuntimeStatus    `json:"runtime"`
}

// WorkerQueueView is the flattened, secret-redacted queue configuration view.
type WorkerQueueView struct {
	Type                string   `json:"type"`
	QueueURL            string   `json:"queue_url,omitempty"`
	Region              string   `json:"region,omitempty"`
	Endpoint            string   `json:"endpoint,omitempty"`
	Brokers             []string `json:"brokers,omitempty"`
	Topic               string   `json:"topic,omitempty"`
	GroupID             string   `json:"group_id,omitempty"`
	Format              string   `json:"format,omitempty"`
	StartOffset         string   `json:"start_offset,omitempty"`
	DLQTopic            string   `json:"dlq_topic,omitempty"`
	MaxDeliveryAttempts int      `json:"max_delivery_attempts,omitempty"`
	WaitTime            string   `json:"wait_time,omitempty"`
	VisibilityTimeout   string   `json:"visibility_timeout,omitempty"`
	HeartbeatInterval   string   `json:"heartbeat_interval,omitempty"`
	MaxLeaseDuration    string   `json:"max_lease_duration,omitempty"`
	Credentials         string   `json:"credentials,omitempty"`
	AccessKeyID         string   `json:"access_key_id,omitempty"`
	SecretAccessKey     string   `json:"secret_access_key,omitempty"`
	SASLMechanism       string   `json:"sasl_mechanism,omitempty"`
	SASLUsername        string   `json:"sasl_username,omitempty"`
	SASLPassword        string   `json:"sasl_password,omitempty"`
	TLSEnabled          bool     `json:"tls_enabled,omitempty"`
	TLSCAFile           string   `json:"tls_ca_file,omitempty"`
}

// WorkerSourceView is the secret-redacted source S3 bucket configuration view.
type WorkerSourceView struct {
	Bucket          string `json:"bucket"`
	Prefix          string `json:"prefix"`
	Region          string `json:"region,omitempty"`
	Endpoint        string `json:"endpoint,omitempty"`
	ForcePathStyle  bool   `json:"force_path_style,omitempty"`
	Anonymous       bool   `json:"anonymous,omitempty"`
	Credentials     string `json:"credentials,omitempty"`
	AccessKeyID     string `json:"access_key_id,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
}

// WorkerSidecarStoreView is the flattened, secret-redacted sidecar destination view.
type WorkerSidecarStoreView struct {
	Type            string `json:"type"`
	Dir             string `json:"dir,omitempty"`
	Bucket          string `json:"bucket,omitempty"`
	Prefix          string `json:"prefix,omitempty"`
	Region          string `json:"region,omitempty"`
	Endpoint        string `json:"endpoint,omitempty"`
	ForcePathStyle  bool   `json:"force_path_style,omitempty"`
	Credentials     string `json:"credentials,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
}

// WorkerOptionsView is the resolved options view of a registered worker.
type WorkerOptionsView struct {
	Workers               int      `json:"workers"`
	MaxMemory             string   `json:"max_memory"`
	MaxOverhead           float64  `json:"max_overhead,omitempty"`
	VBlockRows            uint32   `json:"vblock_rows,omitempty"`
	Puffin                bool     `json:"puffin"`
	BinaryAsString        bool     `json:"binary_as_string,omitempty"`
	TimeFields            []string `json:"time_fields,omitempty"`
	AckMode               string   `json:"ack_mode"`
	ManifestFlushEvery    int      `json:"manifest_flush_every"`
	ManifestFlushInterval string   `json:"manifest_flush_interval"`
}

// S3StoreFactory opens an S3-compatible objstore.Store for bucket.
type S3StoreFactory func(ctx context.Context, cfg s3.Config) (objstore.Store, error)

// SQSFactory constructs an SQSClient for an SQS worker.
type SQSFactory func(cfg HTTPSQSClientConfig) (SQSClient, error)

// KafkaFactory constructs a KafkaConsumer wired with rebalance callbacks.
type KafkaFactory func(cfg kafkaproto.ConsumerConfig) (KafkaConsumer, error)

// LakeIndexerManagerOptions configures LakeIndexerManager.
type LakeIndexerManagerOptions struct {
	LakeConfig      config.LakeConfig
	DefaultObjStore config.ObjectStoreConfig
	DataDir         string
	PersistPath     string // defaults to <DataDir>/lake_indexers.json when DataDir != ""
	SpillDir        string
	FileObserver    MetricsObserver
	Logger          *slog.Logger

	// Optional overrides for deterministic unit/integration testing.
	S3Factory      S3StoreFactory
	SQSFactory     SQSFactory
	KafkaFactory   KafkaFactory
	RetryAttempts  int
	RetryBase      time.Duration
	RetryMax       time.Duration
	ProbeBaseDelay time.Duration
	ProbeMaxDelay  time.Duration
	OutageTrips    int
}

type managedEntry struct {
	cfg    config.LakeIndexerConfig
	origin Origin
	worker *Worker
}

// LakeIndexerManager is the server-side hybrid control plane managing both
// YAML-declared ("config") and persisted runtime ("dynamic") Lake Indexer workers.
type LakeIndexerManager struct {
	opts            LakeIndexerManagerOptions
	persistPath     string
	credentials     map[string]config.LakeCredentialConfig
	defaultObjStore config.ObjectStoreConfig
	metrics         *IndexerMetrics

	maxTotalMemory  atomic.Int64
	shutdownTimeout atomic.Int64
	memWakeCh       chan struct{}

	mu      sync.RWMutex
	entries map[string]*managedEntry
	started bool
	closed  bool
}

// NewLakeIndexerManager constructs a LakeIndexerManager, loading any persisted
// dynamic workers from <DataDir>/lake_indexers.json and merging them with
// read-only YAML definitions in opts.LakeConfig.Indexers.
func NewLakeIndexerManager(opts LakeIndexerManagerOptions) (*LakeIndexerManager, error) {
	persistPath := strings.TrimSpace(opts.PersistPath)
	if persistPath == "" && strings.TrimSpace(opts.DataDir) != "" {
		persistPath = filepath.Join(strings.TrimSpace(opts.DataDir), "lake_indexers.json")
	}

	creds := make(map[string]config.LakeCredentialConfig, len(opts.LakeConfig.Credentials))
	for k, v := range opts.LakeConfig.Credentials {
		creds[k] = v
	}

	if opts.S3Factory == nil {
		opts.S3Factory = func(ctx context.Context, cfg s3.Config) (objstore.Store, error) {
			return s3.New(ctx, cfg)
		}
	}
	if opts.SQSFactory == nil {
		opts.SQSFactory = func(cfg HTTPSQSClientConfig) (SQSClient, error) {
			return NewHTTPSQSClient(cfg)
		}
	}
	if opts.KafkaFactory == nil {
		opts.KafkaFactory = func(cfg kafkaproto.ConsumerConfig) (KafkaConsumer, error) {
			return kafkaproto.NewGroupConsumer(cfg)
		}
	}

	m := &LakeIndexerManager{
		opts:            opts,
		persistPath:     persistPath,
		credentials:     creds,
		defaultObjStore: opts.DefaultObjStore,
		memWakeCh:       make(chan struct{}, 1),
		entries:         make(map[string]*managedEntry),
	}
	m.maxTotalMemory.Store(int64(opts.LakeConfig.MaxTotalMemory))
	st := opts.LakeConfig.ShutdownTimeout.Duration()
	if st <= 0 {
		st = config.DefaultLakeShutdownTimeout
	}
	m.shutdownTimeout.Store(int64(st))
	m.metrics = NewIndexerMetrics(m.List)

	// 1. Register YAML-declared (origin: "config") indexers.
	for _, spec := range opts.LakeConfig.Indexers {
		if err := config.ValidateLakeIndexer("lake.indexers."+spec.Name, spec, creds, opts.DataDir); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidIndexer, err)
		}
		m.entries[spec.Name] = &managedEntry{
			cfg:    spec.Clone(),
			origin: OriginConfig,
		}
		m.metrics.InitIndexer(spec.Name)
	}

	// 2. Load persisted dynamic (origin: "dynamic") indexers.
	if persistPath != "" {
		dynSpecs, err := loadPersistedIndexers(persistPath)
		if err != nil {
			return nil, err
		}
		for _, spec := range dynSpecs {
			if _, existsInYAML := m.entries[spec.Name]; existsInYAML {
				if opts.Logger != nil {
					opts.Logger.Warn("ignoring persisted dynamic lake indexer shadowed by YAML config", "indexer", spec.Name)
				}

				continue
			}
			if err := config.ValidateLakeIndexer("lake.indexers."+spec.Name, spec, creds, opts.DataDir); err != nil {
				return nil, fmt.Errorf("persisted lake indexer %q: %w", spec.Name, err)
			}
			m.entries[spec.Name] = &managedEntry{
				cfg:    spec.Clone(),
				origin: OriginDynamic,
			}
			m.metrics.InitIndexer(spec.Name)
		}
	}

	return m, nil
}

// Metrics returns the Prometheus collector for all registered lake indexers.
func (m *LakeIndexerManager) Metrics() *IndexerMetrics {
	if m == nil {
		return nil
	}

	return m.metrics
}

// SetMaxTotalMemory updates lake.max_total_memory dynamically on config reload.
func (m *LakeIndexerManager) SetMaxTotalMemory(bytes int64) {
	if m == nil {
		return
	}
	m.maxTotalMemory.Store(max(int64(0), bytes))
	notifyNonBlocking(m.memWakeCh)
}

// SetShutdownTimeout updates lake.shutdown_timeout dynamically on config reload.
func (m *LakeIndexerManager) SetShutdownTimeout(d time.Duration) {
	if m == nil || d <= 0 {
		return
	}
	m.shutdownTimeout.Store(int64(d))
}

// TotalMemoryUsed returns aggregate RAM currently reserved across all workers.
func (m *LakeIndexerManager) TotalMemoryUsed() int64 {
	m.mu.RLock()
	var sum int64
	for _, e := range m.entries {
		if e.worker != nil {
			sum += e.worker.MemoryUsed()
		}
	}
	m.mu.RUnlock()

	return sum
}

func (m *LakeIndexerManager) waitForMemoryHeadroom(ctx context.Context, want int64) error {
	for {
		capBytes := m.maxTotalMemory.Load()
		if capBytes <= 0 {
			return nil
		}
		used := m.TotalMemoryUsed()
		if used == 0 || used+min(want, capBytes) <= capBytes {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.memWakeCh:
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (m *LakeIndexerManager) notifyMemoryFreed() {
	notifyNonBlocking(m.memWakeCh)
}

// Start instantiates and launches all enabled workers.
func (m *LakeIndexerManager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("lake indexer manager is closed")
	}
	if m.started {
		return nil
	}
	m.started = true

	names := make([]string, 0, len(m.entries))
	for name := range m.entries {
		names = append(names, name)
	}
	slices.SortFunc(names, cmp.Compare)

	for _, name := range names {
		e := m.entries[name]
		if !e.cfg.IsEnabled() {
			continue
		}
		w, err := m.buildWorker(ctx, e.cfg, e.origin)
		if err != nil {
			// Stop any workers already started before returning startup error.
			for _, prevName := range names {
				if pe := m.entries[prevName]; pe != nil && pe.worker != nil {
					_ = pe.worker.Stop(5 * time.Second)
					pe.worker = nil
				}
			}
			m.started = false

			return fmt.Errorf("start lake indexer %q: %w", name, err)
		}
		e.worker = w
		w.Start()
	}

	return nil
}

// Close stops queue intake across all active workers concurrently, drains
// in-flight tasks up to lake.shutdown_timeout, flushes manifests, and commits offsets.
func (m *LakeIndexerManager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()

		return nil
	}
	m.closed = true
	workers := make([]*Worker, 0, len(m.entries))
	for _, e := range m.entries {
		if e.worker != nil {
			workers = append(workers, e.worker)
		}
	}
	m.mu.Unlock()

	timeout := time.Duration(m.shutdownTimeout.Load())
	if timeout <= 0 {
		timeout = config.DefaultLakeShutdownTimeout
	}

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	wg.Add(len(workers))
	for _, w := range workers {
		go func(wk *Worker) {
			defer wg.Done()
			if err := wk.Stop(timeout); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	return firstErr
}

// List returns redacted snapshots of all registered workers sorted by name.
func (m *LakeIndexerManager) List() []WorkerSnapshot {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	out := make([]WorkerSnapshot, 0, len(m.entries))
	for _, e := range m.entries {
		out = append(out, m.snapshotEntryLocked(e))
	}
	m.mu.RUnlock()

	slices.SortFunc(out, func(a, b WorkerSnapshot) int {
		return cmp.Compare(a.Name, b.Name)
	})

	return out
}

// Get returns a redacted snapshot of the named worker.
func (m *LakeIndexerManager) Get(name string) (WorkerSnapshot, bool) {
	if m == nil {
		return WorkerSnapshot{}, false
	}
	m.mu.RLock()
	e, ok := m.entries[name]
	var snap WorkerSnapshot
	if ok {
		snap = m.snapshotEntryLocked(e)
	}
	m.mu.RUnlock()

	return snap, ok
}

// ShowCreateSQL formats a runnable, secret-redacted CREATE LAKE INDEXER SQL
// DDL statement for the named worker.
func (m *LakeIndexerManager) ShowCreateSQL(name string) (string, error) {
	if m == nil {
		return "", fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	m.mu.RLock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.RUnlock()

		return "", fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	cfg := e.cfg.Clone()
	m.mu.RUnlock()

	return FormatCreateLakeIndexerSQL(cfg), nil
}

func (m *LakeIndexerManager) snapshotEntryLocked(e *managedEntry) WorkerSnapshot {
	if e.worker != nil {
		return e.worker.formatRedactedSnapshot(m.credentials, m.opts.DataDir)
	}
	return buildWorkerSnapshot(e.cfg, e.origin, StateStopped, WorkerRuntimeStatus{
		RecentErrors: []RecentErrorEntry{},
	}, m.credentials, m.opts.DataDir)
}

// CreateDynamic registers and starts a new dynamic indexer (failing with
// ErrIndexerExists if name already exists unless orReplace / ifNotExists is set).
func (m *LakeIndexerManager) CreateDynamic(
	ctx context.Context,
	spec config.LakeIndexerConfig,
	orReplace bool,
	ifNotExists bool,
) (WorkerSnapshot, bool, error) {
	if err := config.ValidateLakeIndexer("lake.indexers."+spec.Name, spec, m.credentials, m.opts.DataDir); err != nil {
		return WorkerSnapshot{}, false, fmt.Errorf("%w: %w", ErrInvalidIndexer, err)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()

		return WorkerSnapshot{}, false, errors.New("lake indexer manager is closed")
	}
	if existing, ok := m.entries[spec.Name]; ok {
		if ifNotExists && !orReplace {
			snap := m.snapshotEntryLocked(existing)
			m.mu.Unlock()

			return snap, false, nil
		}
		if existing.origin == OriginConfig {
			m.mu.Unlock()

			return WorkerSnapshot{}, false, fmt.Errorf("%w: %q", ErrIndexerReadOnly, spec.Name)
		}
		if !orReplace {
			m.mu.Unlock()

			return WorkerSnapshot{}, false, fmt.Errorf("%w: %q", ErrIndexerExists, spec.Name)
		}
	}
	m.mu.Unlock()

	return m.UpsertDynamic(ctx, spec)
}

// UpsertDynamic creates or updates a dynamic worker, persists <data_dir>/lake_indexers.json,
// and starts (or restarts) the worker cleanly.
func (m *LakeIndexerManager) UpsertDynamic(
	ctx context.Context,
	spec config.LakeIndexerConfig,
) (WorkerSnapshot, bool, error) {
	if err := config.ValidateLakeIndexer("lake.indexers."+spec.Name, spec, m.credentials, m.opts.DataDir); err != nil {
		return WorkerSnapshot{}, false, fmt.Errorf("%w: %w", ErrInvalidIndexer, err)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()

		return WorkerSnapshot{}, false, errors.New("lake indexer manager is closed")
	}
	existing, existed := m.entries[spec.Name]
	if existed && existing.origin == OriginConfig {
		m.mu.Unlock()

		return WorkerSnapshot{}, false, fmt.Errorf("%w: %q", ErrIndexerReadOnly, spec.Name)
	}
	var oldWorker *Worker
	var prevCfg config.LakeIndexerConfig
	if existed {
		oldWorker = existing.worker
		prevCfg = existing.cfg.Clone()
	}
	shouldStart := m.started && spec.IsEnabled()
	m.mu.Unlock()

	if oldWorker != nil {
		_ = oldWorker.Stop(time.Duration(m.shutdownTimeout.Load()))
	}

	var newW *Worker
	if shouldStart {
		var err error
		newW, err = m.buildWorker(ctx, spec, OriginDynamic)
		if err != nil {
			// Restore previous worker if replacement failed to build.
			if existed && prevCfg.IsEnabled() && m.started {
				if rw, rerr := m.buildWorker(ctx, prevCfg, OriginDynamic); rerr == nil {
					m.mu.Lock()
					if cur := m.entries[spec.Name]; cur != nil {
						cur.worker = rw
					}
					m.mu.Unlock()
					rw.Start()
				}
			}

			return WorkerSnapshot{}, false, err
		}
	}

	m.mu.Lock()
	m.entries[spec.Name] = &managedEntry{
		cfg:    spec.Clone(),
		origin: OriginDynamic,
		worker: newW,
	}
	if err := m.saveDynamicLocked(); err != nil {
		if existed {
			m.entries[spec.Name] = &managedEntry{cfg: prevCfg, origin: OriginDynamic}
		} else {
			delete(m.entries, spec.Name)
		}
		m.mu.Unlock()
		if newW != nil {
			_ = newW.Stop(5 * time.Second)
		}

		return WorkerSnapshot{}, false, err
	}
	m.metrics.InitIndexer(spec.Name)
	if newW != nil {
		newW.Start()
	}
	snap := m.snapshotEntryLocked(m.entries[spec.Name])
	m.mu.Unlock()

	return snap, !existed, nil
}

// AlterDynamic mutates a dynamic indexer's configuration via fn, validates,
// persists, and restarts the worker.
func (m *LakeIndexerManager) AlterDynamic(
	ctx context.Context,
	name string,
	fn func(*config.LakeIndexerConfig) error,
) (WorkerSnapshot, error) {
	m.mu.RLock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.RUnlock()

		return WorkerSnapshot{}, fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	if e.origin == OriginConfig {
		m.mu.RUnlock()

		return WorkerSnapshot{}, fmt.Errorf("%w: %q", ErrIndexerReadOnly, name)
	}
	nextCfg := e.cfg.Clone()
	m.mu.RUnlock()

	if err := fn(&nextCfg); err != nil {
		return WorkerSnapshot{}, fmt.Errorf("%w: %w", ErrInvalidIndexer, err)
	}
	nextCfg.Name = name
	snap, _, err := m.UpsertDynamic(ctx, nextCfg)

	return snap, err
}

// DeleteDynamic drains, stops, and removes a dynamic worker.
func (m *LakeIndexerManager) DeleteDynamic(_ context.Context, name string, ifExists bool) error {
	m.mu.Lock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.Unlock()
		if ifExists {
			return nil
		}

		return fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	if e.origin == OriginConfig {
		m.mu.Unlock()

		return fmt.Errorf("%w: %q", ErrIndexerReadOnly, name)
	}
	wk := e.worker
	prev := *e
	delete(m.entries, name)
	if err := m.saveDynamicLocked(); err != nil {
		m.entries[name] = &prev
		m.mu.Unlock()

		return err
	}
	m.mu.Unlock()

	var stopErr error
	if wk != nil {
		stopErr = wk.Stop(time.Duration(m.shutdownTimeout.Load()))
	}
	m.metrics.RemoveIndexer(name)

	return stopErr
}

// Pause transitions the named worker to paused state.
func (m *LakeIndexerManager) Pause(name string) (WorkerSnapshot, error) {
	m.mu.RLock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.RUnlock()

		return WorkerSnapshot{}, fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	wk := e.worker
	m.mu.RUnlock()

	if wk != nil {
		wk.Pause()
	}

	m.mu.RLock()
	snap := m.snapshotEntryLocked(e)
	m.mu.RUnlock()

	return snap, nil
}

// Resume resumes queue consumption on a paused worker.
func (m *LakeIndexerManager) Resume(name string) (WorkerSnapshot, error) {
	m.mu.RLock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.RUnlock()

		return WorkerSnapshot{}, fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	wk := e.worker
	m.mu.RUnlock()

	if wk != nil {
		wk.Resume()
	}

	m.mu.RLock()
	snap := m.snapshotEntryLocked(e)
	m.mu.RUnlock()

	return snap, nil
}

// Flush immediately compacts pending manifest entries for the named worker.
func (m *LakeIndexerManager) Flush(ctx context.Context, name string) (WorkerSnapshot, error) {
	m.mu.RLock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.RUnlock()

		return WorkerSnapshot{}, fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	wk := e.worker
	m.mu.RUnlock()

	if wk != nil {
		if err := wk.Flush(ctx); err != nil {
			return WorkerSnapshot{}, err
		}
	}

	m.mu.RLock()
	snap := m.snapshotEntryLocked(e)
	m.mu.RUnlock()

	return snap, nil
}

// Backfill runs a one-shot prefix scan backfill using the named worker's
// source, sidecar store, and ShadowPrefixRegistry.
func (m *LakeIndexerManager) Backfill(ctx context.Context, name string) (*Summary, error) {
	m.mu.RLock()
	e, ok := m.entries[name]
	if !ok {
		m.mu.RUnlock()

		return nil, fmt.Errorf("%w: %q", ErrIndexerNotFound, name)
	}
	wk := e.worker
	cfg := e.cfg.Clone()
	origin := e.origin
	m.mu.RUnlock()

	if wk != nil {
		return wk.Backfill(ctx)
	}

	// Disabled worker: build temporary stores + registry to execute backfill cleanly.
	tempW, err := m.buildWorker(ctx, cfg, origin)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tempW.Stop(5 * time.Second) }()

	return tempW.Backfill(ctx)
}

func (m *LakeIndexerManager) buildWorker(ctx context.Context, rawCfg config.LakeIndexerConfig, origin Origin) (*Worker, error) {
	exp := rawCfg.ExpandEnv(nil)

	// 1. Open read-only source S3 store.
	srcStore, err := m.openSourceStore(ctx, exp.Source)
	if err != nil {
		return nil, fmt.Errorf("source s3 store: %w", err)
	}

	// 2. Open sidecar store (LocalFSStore or S3) + ShadowPrefixRegistry.
	var (
		idxStore     objstore.Store
		idxBucket    string
		idxPrefix    string
		idxKeyPrefix string
	)
	switch strings.ToLower(strings.TrimSpace(exp.SidecarStore.Type)) {
	case "local":
		localDir := exp.SidecarStore.ResolveLocalDir(m.opts.DataDir, exp.Name)
		lfs, lerr := objstore.NewLocalFSStore(localDir)
		if lerr != nil {
			_ = srcStore.Close()

			return nil, fmt.Errorf("local sidecar store %q: %w", localDir, lerr)
		}
		idxStore = lfs

	case "s3":
		s3c := exp.SidecarStore.S3
		st, serr := m.openSidecarS3Store(ctx, *s3c, exp.Source)
		if serr != nil {
			_ = srcStore.Close()

			return nil, fmt.Errorf("s3 sidecar store: %w", serr)
		}
		idxStore = st
		idxBucket = strings.TrimSpace(s3c.Bucket)
		idxPrefix = normalizeKeyPrefix(s3c.Prefix)
		idxKeyPrefix = idxPrefix

	default:
		_ = srcStore.Close()

		return nil, fmt.Errorf("unsupported sidecar_store.type %q", exp.SidecarStore.Type)
	}

	cleanupStores := func() {
		_ = srcStore.Close()
		_ = idxStore.Close()
	}

	shadowReg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        idxBucket,
		IndexPrefix:        idxPrefix,
		KeyPrefix:          idxKeyPrefix,
		DeferManifestFlush: true,
		FallbackHeadProbe:  exp.Options.EffectiveAckMode() == "sidecar",
		FallbackPuffin:     exp.Options.Puffin,
	})
	if err != nil {
		cleanupStores()

		return nil, err
	}

	// 3. Construct EventWorkQueue (SQS or Kafka) wired to worker telemetry hooks.
	var wkRef atomic.Pointer[Worker]
	onIgnored := func(n int) {
		if w := wkRef.Load(); w != nil {
			w.recordIgnored(n)
		}
	}
	onPoison := func(uri string, attempts int, action string, perr error) {
		if w := wkRef.Load(); w != nil {
			w.recordQueuePoisonPill(uri, attempts, action, perr)
		}
	}

	maxInflight := exp.Options.EffectiveWorkers() * 2
	var queue EventWorkQueue
	switch strings.ToLower(strings.TrimSpace(exp.Queue.Type)) {
	case "sqs":
		sq := exp.Queue.SQS
		ak, sk, tok := resolveEffectiveAWSCreds(sq.Credentials, sq.AccessKeyID, sq.SecretAccessKey, sq.SessionToken, m.credentials)
		anon := sq.Anonymous
		region := sq.Region
		if sq.Credentials != "" {
			if p, ok := m.credentials[sq.Credentials]; ok {
				ep := p.ExpandEnv(nil)
				if region == "" {
					region = ep.Region
				}
				anon = anon || ep.Anonymous
			}
		}
		if region == "" {
			region = exp.Source.Region
		}
		sqsClient, cerr := m.opts.SQSFactory(HTTPSQSClientConfig{
			QueueURL:        sq.QueueURL,
			Region:          region,
			Endpoint:        sq.Endpoint,
			AccessKeyID:     ak,
			SecretAccessKey: sk,
			SessionToken:    tok,
			Anonymous:       anon,
		})
		if cerr != nil {
			cleanupStores()

			return nil, fmt.Errorf("sqs client: %w", cerr)
		}
		queue, err = NewSQSWorkQueue(SQSWorkQueueOptions{
			Client:              sqsClient,
			QueueURL:            sq.QueueURL,
			Format:              sq.EffectiveFormat(),
			SourceBucket:        exp.Source.Bucket,
			SourcePrefix:        exp.Source.Prefix,
			MaxInflight:         maxInflight,
			WaitTime:            sq.EffectiveWaitTime(),
			VisibilityTimeout:   sq.EffectiveVisibilityTimeout(),
			HeartbeatInterval:   sq.EffectiveHeartbeatInterval(),
			MaxLeaseDuration:    sq.EffectiveMaxLeaseDuration(),
			MaxDeliveryAttempts: sq.EffectiveMaxDeliveryAttempts(),
			OnIgnored:           onIgnored,
			OnPoisonPill:        onPoison,
		})
		if err != nil {
			cleanupStores()

			return nil, err
		}

	case "kafka":
		kf := exp.Queue.Kafka
		tlsOpts, saslOpts := m.resolveKafkaTransport(*kf)
		queue, err = NewKafkaWorkQueue(KafkaWorkQueueOptions{
			IndexerName:         exp.Name,
			Topic:               kf.Topic,
			GroupID:             kf.GroupID,
			DLQTopic:            kf.DLQTopic,
			Format:              kf.EffectiveFormat(),
			SourceBucket:        exp.Source.Bucket,
			SourcePrefix:        exp.Source.Prefix,
			MaxInflight:         maxInflight,
			MaxDeliveryAttempts: kf.EffectiveMaxDeliveryAttempts(),
			ConsumerFactory: func(cb KafkaRebalanceCallbacks) (KafkaConsumer, error) {
				return m.opts.KafkaFactory(kafkaproto.ConsumerConfig{
					Brokers:              slices.Clone(kf.Brokers),
					Topic:                kf.Topic,
					GroupID:              kf.GroupID,
					ClientID:             "lynxdb-lake-indexer-" + exp.Name,
					StartOffset:          kf.EffectiveStartOffset(),
					TLS:                  tlsOpts,
					SASL:                 saslOpts,
					OnPartitionsAssigned: cb.OnPartitionsAssigned,
					OnPartitionsRevoked:  cb.OnPartitionsRevoked,
				})
			},
			OnIgnored:    onIgnored,
			OnPoisonPill: onPoison,
		})
		if err != nil {
			cleanupStores()

			return nil, err
		}

	default:
		cleanupStores()

		return nil, fmt.Errorf("unsupported queue.type %q", exp.Queue.Type)
	}

	wk := newWorker(WorkerRuntimeOptions{
		Config:         rawCfg,
		Origin:         origin,
		SourceStore:    srcStore,
		IndexStore:     idxStore,
		CleanupStores:  cleanupStores,
		Registry:       shadowReg,
		Queue:          queue,
		SpillDir:       m.opts.SpillDir,
		Metrics:        m.metrics,
		FileObserver:   m.opts.FileObserver,
		Logger:         m.opts.Logger,
		CanReserveMem:  m.waitForMemoryHeadroom,
		OnMemoryFreed:  m.notifyMemoryFreed,
		RetryAttempts:  m.opts.RetryAttempts,
		RetryBase:      m.opts.RetryBase,
		RetryMax:       m.opts.RetryMax,
		ProbeBaseDelay: m.opts.ProbeBaseDelay,
		ProbeMaxDelay:  m.opts.ProbeMaxDelay,
		OutageTrips:    m.opts.OutageTrips,
	})
	wkRef.Store(wk)

	return wk, nil
}

func (m *LakeIndexerManager) openSourceStore(ctx context.Context, src config.LakeSourceConfig) (objstore.Store, error) {
	ak, sk, tok := resolveEffectiveAWSCreds(src.Credentials, src.AccessKeyID, src.SecretAccessKey, src.SessionToken, m.credentials)
	region := src.Region
	anon := src.Anonymous
	if src.Credentials != "" {
		if p, ok := m.credentials[src.Credentials]; ok {
			ep := p.ExpandEnv(nil)
			if region == "" {
				region = ep.Region
			}
			anon = anon || ep.Anonymous
		}
	}
	endpoint := src.Endpoint
	forcePath := src.ForcePathStyle
	if endpoint == "" {
		endpoint = m.defaultObjStore.Endpoint
	}
	if region == "" {
		region = m.defaultObjStore.Region
	}
	if !anon && ak == "" && sk == "" && src.Credentials == "" {
		ak = m.defaultObjStore.AccessKeyID
		sk = m.defaultObjStore.SecretAccessKey
		anon = m.defaultObjStore.Anonymous
	}
	forcePath = forcePath || m.defaultObjStore.ForcePathStyle

	return m.opts.S3Factory(ctx, s3.Config{
		Bucket:          strings.TrimSpace(src.Bucket),
		Endpoint:        strings.TrimSpace(endpoint),
		Region:          strings.TrimSpace(region),
		ForcePathStyle:  forcePath,
		Anonymous:       anon,
		AllowAnonymous:  anon,
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    tok,
	})
}

func (m *LakeIndexerManager) openSidecarS3Store(ctx context.Context, dst config.LakeS3SidecarStoreConfig, src config.LakeSourceConfig) (objstore.Store, error) {
	credRef := dst.Credentials
	if credRef == "" {
		credRef = src.Credentials
	}
	ak, sk, tok := resolveEffectiveAWSCreds(credRef, dst.AccessKeyID, dst.SecretAccessKey, dst.SessionToken, m.credentials)
	region := dst.Region
	anon := dst.Anonymous
	if credRef != "" {
		if p, ok := m.credentials[credRef]; ok {
			ep := p.ExpandEnv(nil)
			if region == "" {
				region = ep.Region
			}
			anon = anon || ep.Anonymous
		}
	}
	if region == "" {
		region = src.Region
	}
	if region == "" {
		region = m.defaultObjStore.Region
	}
	endpoint := dst.Endpoint
	if endpoint == "" {
		endpoint = src.Endpoint
	}
	if endpoint == "" {
		endpoint = m.defaultObjStore.Endpoint
	}
	if !anon && ak == "" && sk == "" && credRef == "" {
		ak = m.defaultObjStore.AccessKeyID
		sk = m.defaultObjStore.SecretAccessKey
		anon = m.defaultObjStore.Anonymous
	}
	forcePath := dst.ForcePathStyle || src.ForcePathStyle || m.defaultObjStore.ForcePathStyle

	return m.opts.S3Factory(ctx, s3.Config{
		Bucket:          strings.TrimSpace(dst.Bucket),
		Endpoint:        strings.TrimSpace(endpoint),
		Region:          strings.TrimSpace(region),
		ForcePathStyle:  forcePath,
		Anonymous:       anon,
		AllowAnonymous:  anon,
		AccessKeyID:     ak,
		SecretAccessKey: sk,
		SessionToken:    tok,
	})
}

func (m *LakeIndexerManager) resolveKafkaTransport(kf config.LakeKafkaQueueConfig) (kafkaproto.TLSOptions, kafkaproto.SASLOptions) {
	var tlsOpts kafkaproto.TLSOptions
	var saslOpts kafkaproto.SASLOptions

	if kf.Credentials != "" {
		if p, ok := m.credentials[kf.Credentials]; ok {
			ep := p.ExpandEnv(nil)
			saslOpts.Mechanism = ep.SASLMechanism
			saslOpts.Username = ep.SASLUsername
			saslOpts.Password = ep.SASLPassword
			tlsOpts.Enabled = ep.TLSEnabled
			tlsOpts.CAFile = ep.TLSCAFile
			tlsOpts.CertFile = ep.TLSCertFile
			tlsOpts.KeyFile = ep.TLSKeyFile
			tlsOpts.KeyPEM = ep.TLSKeyPEM
			tlsOpts.InsecureSkipVerify = ep.TLSInsecureSkipVerify
		}
	}
	if kf.SASLMechanism != "" {
		saslOpts.Mechanism = kf.SASLMechanism
	}
	if kf.SASLUsername != "" {
		saslOpts.Username = kf.SASLUsername
	}
	if kf.SASLPassword != "" {
		saslOpts.Password = kf.SASLPassword
	}
	if kf.TLSEnabled {
		tlsOpts.Enabled = true
	}
	if kf.TLSCAFile != "" {
		tlsOpts.CAFile = kf.TLSCAFile
	}
	if kf.TLSCertFile != "" {
		tlsOpts.CertFile = kf.TLSCertFile
	}
	if kf.TLSKeyFile != "" {
		tlsOpts.KeyFile = kf.TLSKeyFile
	}
	if kf.TLSKeyPEM != "" {
		tlsOpts.KeyPEM = kf.TLSKeyPEM
	}
	if kf.TLSInsecureSkipVerify {
		tlsOpts.InsecureSkipVerify = true
	}

	return tlsOpts, saslOpts
}

func loadPersistedIndexers(path string) ([]config.LakeIndexerConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}

		return nil, fmt.Errorf("read persisted lake indexers %s: %w", path, err)
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, nil
	}
	var specs []config.LakeIndexerConfig
	if err := json.Unmarshal(data, &specs); err != nil {
		return nil, fmt.Errorf("parse persisted lake indexers %s: %w", path, err)
	}

	return specs, nil
}

func (m *LakeIndexerManager) saveDynamicLocked() error {
	if m.persistPath == "" {
		return nil
	}
	dyn := make([]config.LakeIndexerConfig, 0, len(m.entries))
	for _, e := range m.entries {
		if e.origin == OriginDynamic {
			dyn = append(dyn, e.cfg.Clone())
		}
	}
	slices.SortFunc(dyn, func(a, b config.LakeIndexerConfig) int {
		return cmp.Compare(a.Name, b.Name)
	})

	data, err := json.MarshalIndent(dyn, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(m.persistPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".lake-indexers-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, m.persistPath); err != nil {
		return err
	}
	keep = true

	return nil
}

// FormatCreateLakeIndexerSQL renders a runnable CREATE LAKE INDEXER SQL
// statement from cfg, preserving named credential profiles and env('VAR')
// references while masking any raw secret values as '****'.
func FormatCreateLakeIndexerSQL(cfg config.LakeIndexerConfig) string {
	var b strings.Builder
	b.WriteString("CREATE LAKE INDEXER ")
	b.WriteString(cfg.Name)
	b.WriteByte('\n')

	writeKV := func(first *bool, k, rawVal string, isSecret bool) {
		if rawVal == "" {
			return
		}
		if !*first {
			b.WriteString(",\n")
		}
		*first = false
		b.WriteString("    ")
		b.WriteString(k)
		b.WriteString(" = ")
		if envVar, ok := config.ExtractSingleEnvVarRef(rawVal); ok {
			b.WriteString("env(")
			b.WriteString(quoteSQLString(envVar))
			b.WriteByte(')')

			return
		}
		if isSecret {
			b.WriteString(quoteSQLString(config.RedactedSecret))

			return
		}
		b.WriteString(quoteSQLString(rawVal))
	}
	writeRaw := func(first *bool, k, expr string) {
		if !*first {
			b.WriteString(",\n")
		}
		*first = false
		b.WriteString("    ")
		b.WriteString(k)
		b.WriteString(" = ")
		b.WriteString(expr)
	}

	switch strings.ToLower(strings.TrimSpace(cfg.Queue.Type)) {
	case "kafka":
		b.WriteString("SOURCE KAFKA (\n")
		first := true
		if kf := cfg.Queue.Kafka; kf != nil {
			writeKV(&first, "brokers", strings.Join(kf.Brokers, ","), false)
			writeKV(&first, "topic", kf.Topic, false)
			writeKV(&first, "group_id", kf.GroupID, false)
			writeKV(&first, "format", kf.EffectiveFormat(), false)
			if kf.StartOffset != "" {
				writeKV(&first, "start_offset", kf.EffectiveStartOffset(), false)
			}
			writeKV(&first, "dlq_topic", kf.DLQTopic, false)
			if kf.MaxDeliveryAttempts > 0 {
				writeRaw(&first, "max_delivery_attempts", fmt.Sprintf("%d", kf.MaxDeliveryAttempts))
			}
			writeKV(&first, "credentials", kf.Credentials, false)
			writeKV(&first, "sasl_mechanism", kf.SASLMechanism, false)
			writeKV(&first, "sasl_username", kf.SASLUsername, false)
			writeKV(&first, "sasl_password", kf.SASLPassword, true)
			if kf.TLSEnabled {
				writeRaw(&first, "tls_enabled", "true")
			}
			writeKV(&first, "tls_ca_file", kf.TLSCAFile, false)
			writeKV(&first, "tls_key_pem", kf.TLSKeyPEM, true)
		}
		b.WriteString("\n)\n")

	case "sqs":
		b.WriteString("SOURCE SQS (\n")
		first := true
		if sq := cfg.Queue.SQS; sq != nil {
			writeKV(&first, "queue_url", sq.QueueURL, false)
			writeKV(&first, "region", sq.Region, false)
			writeKV(&first, "endpoint", sq.Endpoint, false)
			writeKV(&first, "format", sq.EffectiveFormat(), false)
			if sq.WaitTime > 0 {
				writeKV(&first, "wait_time", sq.WaitTime.String(), false)
			}
			if sq.VisibilityTimeout > 0 {
				writeKV(&first, "visibility_timeout", sq.VisibilityTimeout.String(), false)
			}
			if sq.HeartbeatInterval > 0 {
				writeKV(&first, "heartbeat_interval", sq.HeartbeatInterval.String(), false)
			}
			if sq.MaxLeaseDuration > 0 {
				writeKV(&first, "max_lease_duration", sq.MaxLeaseDuration.String(), false)
			}
			if sq.MaxDeliveryAttempts > 0 {
				writeRaw(&first, "max_delivery_attempts", fmt.Sprintf("%d", sq.MaxDeliveryAttempts))
			}
			writeKV(&first, "credentials", sq.Credentials, false)
			writeKV(&first, "access_key_id", sq.AccessKeyID, false)
			writeKV(&first, "secret_access_key", sq.SecretAccessKey, true)
		}
		b.WriteString("\n)\n")
	}

	b.WriteString("READ FROM S3 (\n")
	firstSrc := true
	writeKV(&firstSrc, "bucket", cfg.Source.Bucket, false)
	writeKV(&firstSrc, "prefix", cfg.Source.Prefix, false)
	writeKV(&firstSrc, "region", cfg.Source.Region, false)
	writeKV(&firstSrc, "endpoint", cfg.Source.Endpoint, false)
	if cfg.Source.ForcePathStyle {
		writeRaw(&firstSrc, "force_path_style", "true")
	}
	if cfg.Source.Anonymous {
		writeRaw(&firstSrc, "anonymous", "true")
	}
	writeKV(&firstSrc, "credentials", cfg.Source.Credentials, false)
	writeKV(&firstSrc, "access_key_id", cfg.Source.AccessKeyID, false)
	writeKV(&firstSrc, "secret_access_key", cfg.Source.SecretAccessKey, true)
	b.WriteString("\n)\n")

	switch strings.ToLower(strings.TrimSpace(cfg.SidecarStore.Type)) {
	case "local":
		b.WriteString("STORE SIDECARS LOCAL (\n")
		firstSt := true
		dir := ""
		if cfg.SidecarStore.Local != nil {
			dir = cfg.SidecarStore.Local.Dir
		}
		if dir == "" {
			dir = cfg.Name
		}
		writeKV(&firstSt, "dir", dir, false)
		b.WriteString("\n)\n")

	case "s3":
		b.WriteString("STORE SIDECARS S3 (\n")
		firstSt := true
		if s3c := cfg.SidecarStore.S3; s3c != nil {
			writeKV(&firstSt, "bucket", s3c.Bucket, false)
			writeKV(&firstSt, "prefix", s3c.Prefix, false)
			writeKV(&firstSt, "region", s3c.Region, false)
			writeKV(&firstSt, "endpoint", s3c.Endpoint, false)
			if s3c.ForcePathStyle {
				writeRaw(&firstSt, "force_path_style", "true")
			}
			writeKV(&firstSt, "credentials", s3c.Credentials, false)
			writeKV(&firstSt, "secret_access_key", s3c.SecretAccessKey, true)
		}
		b.WriteString("\n)\n")
	}

	b.WriteString("SETTINGS (\n")
	firstOpt := true
	o := cfg.Options
	writeRaw(&firstOpt, "workers", fmt.Sprintf("%d", o.EffectiveWorkers()))
	writeKV(&firstOpt, "max_memory", o.EffectiveMaxMemory().String(), false)
	writeRaw(&firstOpt, "max_overhead", fmt.Sprintf("%g", o.EffectiveMaxOverhead()))
	writeRaw(&firstOpt, "vblock_rows", fmt.Sprintf("%d", o.EffectiveVBlockRows()))
	writeRaw(&firstOpt, "puffin", fmt.Sprintf("%t", o.Puffin))
	if o.BinaryAsString {
		writeRaw(&firstOpt, "binary_as_string", "true")
	}
	if len(o.TimeFields) > 0 {
		writeKV(&firstOpt, "time_fields", strings.Join(o.TimeFields, ","), false)
	}
	writeKV(&firstOpt, "ack_mode", o.EffectiveAckMode(), false)
	writeRaw(&firstOpt, "manifest_flush_every", fmt.Sprintf("%d", o.EffectiveManifestFlushEvery()))
	writeKV(&firstOpt, "manifest_flush_interval", config.Duration(o.EffectiveManifestFlushInterval()).String(), false)
	b.WriteString("\n)")

	return b.String()
}

func quoteSQLString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}
