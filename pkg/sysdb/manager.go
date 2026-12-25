package sysdb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TableRuntimeStatus summarizes the live mode, storage parameters, and sink
// counters of a registered system table for system.system_tables.
type TableRuntimeStatus struct {
	Name          string
	Mode          TableMode
	Format        string
	SchemaVersion uint32
	MinScope      auth.Scope
	Retention     string
	MaxBytes      int64
	BufferedRows  int64
	DroppedRows   int64
	Description   string
}

// ManagerOptions configures a system tables Manager.
type ManagerOptions struct {
	// DataDir is the server root data_dir. Persisted system tables live under
	// <DataDir>/system/<name>/. When DataDir is empty, persisted tables
	// automatically fall back to ModeRing.
	DataDir string
	Config  config.SystemTablesConfig

	RootPool         *mem.RootPool
	IngestBudget     *colstore.IngestBudget
	MergeBudget      *colstore.MergeBudget
	StorageMode      colstore.StorageMode
	ObjStore         objstore.Store
	ObjPrefix        string
	L1Cache          *cache.L1Cache
	NVMeCache        *cache.NVMeCache
	WriteThrough     bool
	StagingMaxBytes  int64
	GCGracePeriod    time.Duration
	UploadPool       *mem.BytePool
	UploadFile       colstore.UploadFileFunc
	OpenRemoteSource func(entry manifest.PartEntry) part.PartSource
	Logger           *slog.Logger

	// OnDrop is invoked whenever a log sink drops a row due to buffer saturation.
	OnDrop func(table string)
	// OnDamaged is invoked when a corrupt persisted system table directory is
	// set aside and recreated during Bootstrap.
	OnDamaged func(table string, asidePath string, err error)
}

type managedTable struct {
	spec      TableSpec
	mode      TableMode
	format    string
	retention time.Duration
	maxBytes  int64
	provider  VirtualProvider
	sink      *LogSink
	store     *colstore.Store
	s3MStore  *manifest.S3Store
}

// Manager coordinates lifecycle, manifest persistence, schema evolution,
// retention, and query resolution for all registered system.* tables.
type Manager struct {
	reg  *Registry
	opts ManagerOptions
	log  *slog.Logger

	mu          sync.RWMutex
	tables      map[string]*managedTable
	order       []string
	emptyTable  *colstore.Table
	bootstraped bool
	closed      bool

	samplerStop chan struct{}
	samplerWG   sync.WaitGroup
}

// NewManager creates a Manager backed by reg and opts. Call Bootstrap during
// database startup to open persisted stores and bind virtual/ring providers.
func NewManager(reg *Registry, opts ManagerOptions) *Manager {
	if reg == nil {
		reg = NewRegistry()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	// When callers pass a zero-value SystemTablesConfig (e.g. database.Config{}
	// in unit tests), treat Enabled as true unless DefaultLogMode == "disabled"
	// with explicit disabled overrides.
	if !opts.Config.Enabled && opts.Config.DefaultLogMode == "" &&
		opts.Config.FlushInterval == 0 && opts.Config.FlushBatchRows == 0 &&
		opts.Config.MaxBufferRows == 0 && len(opts.Config.Tables) == 0 {
		opts.Config.Enabled = true
		opts.Config.DefaultLogMode = string(ModePersisted)
		opts.Config.FlushInterval = config.Duration(defaultFlushInterval)
		opts.Config.FlushBatchRows = defaultFlushBatchRows
		opts.Config.MaxBufferRows = defaultMaxBufferRows
	}

	return &Manager{
		reg:        reg,
		opts:       opts,
		log:        logger,
		tables:     make(map[string]*managedTable),
		emptyTable: colstore.NewTable(),
	}
}

// Registry returns the Manager's underlying TableSpec registry.
func (m *Manager) Registry() *Registry {
	if m == nil {
		return nil
	}

	return m.reg
}

// SystemDir returns <DataDir>/system when DataDir is non-empty, or "" in ephemeral mode.
func (m *Manager) SystemDir() string {
	if m == nil || strings.TrimSpace(m.opts.DataDir) == "" {
		return ""
	}

	return filepath.Join(m.opts.DataDir, "system")
}

// Bootstrap initializes all registered system tables deterministically from
// <data_dir>/system/manifest.json, performing zero-downtime schema version
// upgrades and damaged-directory recovery.
func (m *Manager) Bootstrap(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bootstraped {
		return nil
	}

	specs := m.reg.List()
	sysDir := m.SystemDir()
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339)

	var mf *Manifest
	manifestDirty := false
	if sysDir != "" && m.opts.Config.Enabled {
		if err := os.MkdirAll(sysDir, 0o755); err != nil {
			return fmt.Errorf("sysdb: create system dir: %w", err)
		}
		loaded, existed, err := LoadManifest(sysDir)
		if err != nil {
			// Corrupt manifest.json: set aside and rebuild deterministically from disk + specs.
			aside := filepath.Join(sysDir, fmt.Sprintf(".manifest.json.corrupt-%d", now.UnixNano()))
			_ = os.Rename(filepath.Join(sysDir, ManifestFileName), aside)
			m.log.Error("system manifest damaged at startup; set aside and rebuilding", "aside", aside, "error", err)
			if m.opts.OnDamaged != nil {
				m.opts.OnDamaged("manifest.json", aside, err)
			}
			existed = false
		}
		if !existed || loaded == nil {
			mf = &Manifest{
				ManifestVersion: ManifestVersion,
				LynxDBVersion:   buildinfo.Version,
				UpdatedAt:       nowStr,
				Tables:          make(map[string]ManifestTableEntry),
			}
			manifestDirty = true
		} else {
			mf = loaded
			if mf.LynxDBVersion != buildinfo.Version {
				mf.LynxDBVersion = buildinfo.Version
				manifestDirty = true
			}
		}
	}

	var ingestPool *mem.BytePool
	if m.opts.RootPool != nil {
		ingestPool = m.opts.RootPool.Ingest
	}

	for _, spec := range specs {
		mode, prof := m.resolveModeAndProfile(spec, sysDir)
		mt := &managedTable{
			spec: spec,
			mode: mode,
		}
		if prof != nil {
			mt.retention = prof.Retention
			mt.maxBytes = prof.MaxBytes
		}

		switch mode {
		case ModeVirtual:
			mt.format = FormatForMode(ModeVirtual)
			mt.provider = spec.Provider

		case ModeRing:
			mt.format = FormatForMode(ModeRing)
			capRows := defaultRingCapacity
			if prof != nil && prof.RingCapacity > 0 {
				capRows = prof.RingCapacity
			}
			ring := newRingBuffer(spec, capRows, ingestPool)
			mt.provider = ring
			mt.sink = newLogSink(spec, sinkConfig{
				mode:   ModeRing,
				ring:   ring,
				pool:   ingestPool,
				onDrop: m.opts.OnDrop,
			})

		case ModePersisted:
			mt.format = FormatForMode(ModePersisted)
			tableDir := filepath.Join(sysDir, spec.Name)
			store, s3MStore, err := m.openOrRecoverPersistedStore(ctx, spec, prof, tableDir, now)
			if err != nil {
				_ = m.closeAllLocked(ctx)

				return err
			}
			mt.store = store
			mt.s3MStore = s3MStore
			mt.sink = newLogSink(spec, sinkConfig{
				mode:           ModePersisted,
				store:          store,
				retention:      mt.retention,
				flushInterval:  m.opts.Config.FlushInterval.Duration(),
				flushBatchRows: m.opts.Config.FlushBatchRows,
				maxBufferRows:  m.opts.Config.MaxBufferRows,
				pool:           ingestPool,
				onDrop:         m.opts.OnDrop,
			})

			if mf != nil {
				prev, hadPrev := mf.Tables[spec.Name]
				createdAt := nowStr
				if hadPrev && prev.CreatedAt != "" {
					createdAt = prev.CreatedAt
				}
				schemaVer := spec.SchemaVersion
				if hadPrev && prev.SchemaVersion > schemaVer {
					schemaVer = prev.SchemaVersion
				}
				nextEntry := ManifestTableEntry{
					Mode:          ModePersisted,
					Format:        "lxpt_v1",
					SchemaVersion: schemaVer,
					Dir:           spec.Name,
					Partition:     config.Duration(prof.Partition).String(),
					Retention:     config.Duration(prof.Retention).String(),
					MaxBytes:      prof.MaxBytes,
					SortKey:       slices.Clone(prof.SortKey),
					WordIndex:     prof.WordIndex,
					NgramFilter:   prof.NgramFilter,
					CreatedAt:     createdAt,
				}
				if !hadPrev || !manifestEntriesEqual(prev, nextEntry) {
					mf.Tables[spec.Name] = nextEntry
					manifestDirty = true
				}
			}

		case ModeDisabled:
			mt.format = FormatForMode(ModeDisabled)
			mt.sink = newLogSink(spec, sinkConfig{mode: ModeDisabled})
			// Switching a previously persisted table to disabled never deletes
			// existing files on disk; if an on-disk directory exists, open it
			// read-only/quiescent or record disabled state in manifest.json.
			if mf != nil && sysDir != "" && spec.DefaultMode == ModePersisted {
				prev, hadPrev := mf.Tables[spec.Name]
				tableDir := filepath.Join(sysDir, spec.Name)
				if _, statErr := os.Stat(tableDir); statErr == nil || hadPrev {
					createdAt := nowStr
					if hadPrev && prev.CreatedAt != "" {
						createdAt = prev.CreatedAt
					}
					schemaVer := spec.SchemaVersion
					if hadPrev && prev.SchemaVersion > schemaVer {
						schemaVer = prev.SchemaVersion
					}
					var partStr, retStr string
					var maxB int64
					var sk []string
					var wi, ng bool
					if prof != nil {
						partStr = config.Duration(prof.Partition).String()
						retStr = config.Duration(prof.Retention).String()
						maxB = prof.MaxBytes
						sk = slices.Clone(prof.SortKey)
						wi = prof.WordIndex
						ng = prof.NgramFilter
					}
					nextEntry := ManifestTableEntry{
						Mode:          ModeDisabled,
						Format:        "lxpt_v1",
						SchemaVersion: schemaVer,
						Dir:           spec.Name,
						Partition:     partStr,
						Retention:     retStr,
						MaxBytes:      maxB,
						SortKey:       sk,
						WordIndex:     wi,
						NgramFilter:   ng,
						CreatedAt:     createdAt,
					}
					if !hadPrev || !manifestEntriesEqual(prev, nextEntry) {
						mf.Tables[spec.Name] = nextEntry
						manifestDirty = true
					}
					// If historical data exists on disk, open existing store so
					// historical rows remain queryable without writing new rows.
					if statErr == nil && prof != nil {
						if st, s3m, oerr := m.openPersistedStoreOnce(spec, prof, tableDir); oerr == nil {
							mt.store = st
							mt.s3MStore = s3m
						}
					}
				}
			}
			if mt.store == nil {
				// Disabled table with no historical store emits 0 rows cleanly.
				mt.provider = VirtualProviderFunc(func(context.Context, ScanRequest, func(*vec.Batch) error) error {
					return nil
				})
			}
		}

		m.tables[spec.Name] = mt
		m.order = append(m.order, spec.Name)
	}

	if mf != nil && manifestDirty {
		mf.UpdatedAt = nowStr
		if err := WriteManifestAtomic(sysDir, mf); err != nil {
			_ = m.closeAllLocked(ctx)

			return err
		}
	}

	m.bootstraped = true

	return nil
}

func manifestEntriesEqual(a, b ManifestTableEntry) bool {
	return a.Mode == b.Mode &&
		a.Format == b.Format &&
		a.SchemaVersion == b.SchemaVersion &&
		a.Dir == b.Dir &&
		a.Partition == b.Partition &&
		a.Retention == b.Retention &&
		a.MaxBytes == b.MaxBytes &&
		slices.Equal(a.SortKey, b.SortKey) &&
		a.WordIndex == b.WordIndex &&
		a.NgramFilter == b.NgramFilter &&
		a.CreatedAt == b.CreatedAt
}

func (m *Manager) resolveModeAndProfile(spec TableSpec, sysDir string) (TableMode, *PersistedProfile) {
	var prof *PersistedProfile
	if spec.Profile != nil {
		cp := *spec.Profile
		cp.SortKey = slices.Clone(cp.SortKey)
		prof = &cp
	}
	if spec.DefaultMode == ModeVirtual {
		return ModeVirtual, prof
	}
	if !m.opts.Config.Enabled {
		return ModeDisabled, prof
	}

	mode := spec.DefaultMode
	if dflt := strings.ToLower(strings.TrimSpace(m.opts.Config.DefaultLogMode)); dflt != "" {
		mode = TableMode(dflt)
	}
	if ov, ok := m.opts.Config.Tables[spec.Name]; ok {
		if ov.Mode != "" {
			mode = TableMode(strings.ToLower(strings.TrimSpace(ov.Mode)))
		}
		if prof != nil {
			if ov.Partition.Duration() > 0 {
				prof.Partition = ov.Partition.Duration()
			}
			if ov.Retention.Duration() > 0 {
				prof.Retention = ov.Retention.Duration()
			}
			if ov.MaxBytes > 0 {
				prof.MaxBytes = int64(ov.MaxBytes)
			}
			if ov.RingCapacity > 0 {
				prof.RingCapacity = ov.RingCapacity
			}
		}
	}
	if mode == ModePersisted && sysDir == "" {
		mode = ModeRing
	}

	return mode, prof
}

func (m *Manager) openOrRecoverPersistedStore(ctx context.Context, spec TableSpec, prof *PersistedProfile, tableDir string, now time.Time) (*colstore.Store, *manifest.S3Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	store, s3m, err := m.openPersistedStoreOnce(spec, prof, tableDir)
	if err == nil {
		return store, s3m, nil
	}
	// Apply OnDamagedIndex-style set-aside recovery so a corrupt operational
	// log table never prevents the main database from starting.
	aside := filepath.Join(filepath.Dir(tableDir), fmt.Sprintf(".%s.corrupt-%d", spec.Name, now.UnixNano()))
	if renErr := os.Rename(tableDir, aside); renErr != nil && !errors.Is(renErr, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("sysdb: recover damaged table %s (%v): %w", spec.FullName(), err, renErr)
	}
	_ = syncDir(filepath.Dir(tableDir))
	m.log.Error("persisted system table damaged at startup; set aside and recreating",
		"table", spec.FullName(), "aside", aside, "error", err)
	if m.opts.OnDamaged != nil {
		m.opts.OnDamaged(spec.FullName(), aside, err)
	}

	return m.openPersistedStoreOnce(spec, prof, tableDir)
}

func (m *Manager) openPersistedStoreOnce(spec TableSpec, prof *PersistedProfile, tableDir string) (*colstore.Store, *manifest.S3Store, error) {
	storeSortKey := normalizeColstoreSortKey(prof.SortKey)
	mode := m.opts.StorageMode
	var (
		s3MStore   *manifest.S3Store
		objPrefix  string
		uploadPool *mem.BytePool
		openRemote func(manifest.PartEntry) part.PartSource
		warmCache  func(context.Context, objstore.ObjectMeta, string)
	)
	if (mode == colstore.StorageModeHybrid || mode == colstore.StorageModeS3Primary) && m.opts.ObjStore != nil {
		base := strings.Trim(m.opts.ObjPrefix, "/")
		if base != "" {
			objPrefix = base + "/system/" + spec.Name
		} else {
			objPrefix = "system/" + spec.Name
		}
		uploadPool = m.opts.UploadPool
		if uploadPool == nil && m.opts.RootPool != nil {
			uploadPool = m.opts.RootPool.Merge
		}
		s3MStore = manifest.NewS3Store(manifest.S3Options{
			Store:             m.opts.ObjStore,
			Prefix:            objPrefix,
			GCGracePeriod:     m.opts.GCGracePeriod,
			StartBackgroundGC: true,
			MemPool:           uploadPool,
		})
		openRemote = m.opts.OpenRemoteSource
		if openRemote == nil {
			objStore := m.opts.ObjStore
			l1 := m.opts.L1Cache
			l2 := m.opts.NVMeCache
			openRemote = func(entry manifest.PartEntry) part.PartSource {
				return cache.NewTieredReader(objStore, l1, l2, objstore.ObjectMeta{
					Key:  entry.Key,
					Size: int64(entry.Size),
					ETag: entry.ETag,
				})
			}
		}
		if m.opts.WriteThrough && (m.opts.L1Cache != nil || m.opts.NVMeCache != nil) {
			l1 := m.opts.L1Cache
			l2 := m.opts.NVMeCache
			warmCache = func(ctx context.Context, meta objstore.ObjectMeta, localPath string) {
				cache.AdmitLocalFile(ctx, l1, l2, meta, localPath, nil)
			}
		}
	} else {
		mode = colstore.StorageModeLocal
	}

	opts := colstore.StoreOptions{
		StoreID:          spec.FullName(),
		Partition:        prof.Partition,
		SortKey:          storeSortKey,
		FlushInterval:    -1, // LogSink controls batching and Sync timing explicitly
		IngestBudget:     m.opts.IngestBudget,
		MergeBudget:      m.opts.MergeBudget,
		Logger:           m.log,
		Mode:             mode,
		ObjStore:         m.opts.ObjStore,
		ObjPrefix:        objPrefix,
		S3Manifest:       s3MStore,
		StagingMaxBytes:  m.opts.StagingMaxBytes,
		UploadPool:       uploadPool,
		UploadFile:       m.opts.UploadFile,
		OpenRemoteSource: openRemote,
		WarmCache:        warmCache,
		Part: part.Options{
			Dictionary:    true,
			NoWordIndex:   !prof.WordIndex,
			NoNgramFilter: !prof.NgramFilter,
		},
	}
	store, err := colstore.OpenStore(tableDir, opts)
	if err != nil {
		if s3MStore != nil {
			_ = s3MStore.Close()
		}

		return nil, nil, err
	}

	return store, s3MStore, nil
}

// normalizeColstoreSortKey maps TableSpec.Profile.SortKey to colstore's physical
// SortKey. In colstore, _time is stored in Batch.Times and always acts as the
// trailing sort key; stripping leading or trailing _time preserves primary
// time-ordering on ["_time", ...] for fast block time pruning while keeping
// ["table", "_time"] and ["component", "_time"] ordered by (col, _time).
func normalizeColstoreSortKey(sortKey []string) []string {
	if len(sortKey) == 0 || sortKey[0] == ir.TimeColumn {
		return nil
	}
	out := make([]string, 0, len(sortKey))
	for _, k := range sortKey {
		if k == ir.TimeColumn {
			break
		}
		out = append(out, k)
	}
	if len(out) == 0 {
		return nil
	}

	return out
}

// LogSink returns the non-blocking LogSink for table name (accepting "query_log"
// or "system.query_log"), or nil when unknown or virtual.
func (m *Manager) LogSink(name string) *LogSink {
	if m == nil {
		return nil
	}
	short := NormalizeName(name)
	m.mu.RLock()
	mt := m.tables[short]
	m.mu.RUnlock()
	if mt == nil {
		return nil
	}

	return mt.sink
}

// Flush synchronously flushes all persisted system log buffers to disk/object store.
func (m *Manager) Flush(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	sinks := make([]*LogSink, 0, len(m.order))
	for _, name := range m.order {
		if mt := m.tables[name]; mt != nil && mt.sink != nil && mt.mode == ModePersisted {
			sinks = append(sinks, mt.sink)
		}
	}
	m.mu.RUnlock()

	var errs []error
	for _, s := range sinks {
		if err := s.Flush(ctx); err != nil {
			errs = append(errs, fmt.Errorf("sysdb: flush %s: %w", s.name, err))
		}
	}

	return errors.Join(errs...)
}

// ApplyRetention enforces age retention and max_bytes budgets across all
// persisted system log stores.
func (m *Manager) ApplyRetention(now time.Time) error {
	if m == nil {
		return nil
	}
	type target struct {
		name      string
		store     *colstore.Store
		retention time.Duration
		maxBytes  int64
	}
	m.mu.RLock()
	var targets []target
	for _, name := range m.order {
		mt := m.tables[name]
		if mt == nil || mt.store == nil {
			continue
		}
		if mt.retention > 0 || mt.maxBytes > 0 {
			targets = append(targets, target{
				name:      name,
				store:     mt.store,
				retention: mt.retention,
				maxBytes:  mt.maxBytes,
			})
		}
	}
	m.mu.RUnlock()

	var errs []error
	for _, t := range targets {
		var cutoff time.Time
		if t.retention > 0 {
			cutoff = now.Add(-t.retention)
		}
		if t.maxBytes > 0 {
			parts := t.store.StoredPartitions()
			for len(parts) > 0 && !cutoff.IsZero() && !parts[0].End.After(cutoff) {
				parts = parts[1:]
			}
			var size int64
			for _, p := range parts {
				size += p.Bytes
			}
			for size > t.maxBytes && len(parts) > 0 {
				cutoff = parts[0].End
				size -= parts[0].Bytes
				parts = parts[1:]
			}
		}
		if cutoff.IsZero() {
			continue
		}
		if _, err := t.store.DropStoredBefore(cutoff); err != nil && !errors.Is(err, colstore.ErrClosed) {
			errs = append(errs, fmt.Errorf("sysdb: retention %s: %w", t.name, err))
		}
	}

	return errors.Join(errs...)
}

// TableNames returns sorted "system.<name>" identifiers for all registered tables.
func (m *Manager) TableNames() []string {
	if m == nil || !m.opts.Config.Enabled {
		return nil
	}

	return m.reg.FullNames()
}

// Schema returns the closed ir.Schema of name if name is a registered system.* table.
func (m *Manager) Schema(name string) (ir.Schema, bool) {
	if m == nil || !auth.IsSystemIndex(name) || !m.opts.Config.Enabled {
		return ir.Schema{}, false
	}
	spec, ok := m.reg.Lookup(name)
	if !ok {
		return ir.Schema{}, false
	}

	return spec.IRSchema(), true
}

// MinScope returns the minimum auth.Scope required to query name if registered.
func (m *Manager) MinScope(name string) (auth.Scope, bool) {
	if m == nil || !auth.IsSystemIndex(name) {
		return "", false
	}
	spec, ok := m.reg.Lookup(name)
	if !ok {
		return "", false
	}

	return spec.MinScope, true
}

// Snapshot returns a pinned *colstore.Snapshot for persisted system.* tables
// backed by an open colstore.Store. Returns (nil, false) for virtual/ring tables.
func (m *Manager) Snapshot(ctx context.Context, name string) (*colstore.Snapshot, bool, error) {
	if m == nil || !auth.IsSystemIndex(name) || !m.opts.Config.Enabled {
		return nil, false, nil
	}
	short := NormalizeName(name)
	m.mu.RLock()
	mt := m.tables[short]
	m.mu.RUnlock()
	if mt == nil || mt.store == nil {
		return nil, false, nil
	}
	snap, err := mt.store.ReadSnapshot(ctx)
	if err != nil {
		return nil, true, err
	}

	return snap, true, nil
}

// ExternalSource returns a vectorized exec.ExternalSource for virtual, ring,
// and empty-disabled system.* tables.
func (m *Manager) ExternalSource(_ context.Context, name string, scan *ir.Scan) (exec.ExternalSource, bool, error) {
	if m == nil || !auth.IsSystemIndex(name) || !m.opts.Config.Enabled {
		return nil, false, nil
	}
	short := NormalizeName(name)
	m.mu.RLock()
	mt := m.tables[short]
	m.mu.RUnlock()
	if mt == nil || mt.store != nil || mt.provider == nil {
		return nil, false, nil
	}

	return newProviderExternalSource(mt.spec, mt.provider, scan), true, nil
}

// TableStatuses returns live status rows for all registered system tables in
// registration order (consumed by system.system_tables).
func (m *Manager) TableStatuses() []TableRuntimeStatus {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]TableRuntimeStatus, 0, len(m.order))
	for _, name := range m.order {
		mt := m.tables[name]
		if mt == nil {
			continue
		}
		var retStr string
		if mt.retention > 0 {
			retStr = config.Duration(mt.retention).String()
		}
		var bufRows, dropRows int64
		if mt.sink != nil {
			bufRows = mt.sink.BufferedRows()
			dropRows = mt.sink.DroppedRows()
		}
		out = append(out, TableRuntimeStatus{
			Name:          mt.spec.Name,
			Mode:          mt.mode,
			Format:        mt.format,
			SchemaVersion: mt.spec.SchemaVersion,
			MinScope:      mt.spec.MinScope,
			Retention:     retStr,
			MaxBytes:      mt.maxBytes,
			BufferedRows:  bufRows,
			DroppedRows:   dropRows,
			Description:   mt.spec.Description,
		})
	}

	return out
}

// StartSampler launches a background ticker calling fn every interval until Close.
func (m *Manager) StartSampler(interval time.Duration, fn func(now time.Time)) {
	if m == nil || interval <= 0 || fn == nil {
		return
	}
	m.mu.Lock()
	if m.closed || m.samplerStop != nil {
		m.mu.Unlock()

		return
	}
	stop := make(chan struct{})
	m.samplerStop = stop
	m.samplerWG.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.samplerWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case now := <-ticker.C:
				fn(now.UTC())
			}
		}
	}()
}

// Close stops background samplers, flushes all persisted system log buffers
// within ctx, and closes all persisted colstore stores.
func (m *Manager) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()

		return nil
	}
	m.closed = true
	stop := m.samplerStop
	m.samplerStop = nil
	m.mu.Unlock()

	if stop != nil {
		close(stop)
		m.samplerWG.Wait()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	return m.closeAllLocked(ctx)
}

func (m *Manager) closeAllLocked(ctx context.Context) error {
	var errs []error
	for _, name := range m.order {
		mt := m.tables[name]
		if mt == nil {
			continue
		}
		if mt.sink != nil {
			if err := mt.sink.Close(ctx); err != nil {
				errs = append(errs, err)
			}
		}
		if mt.store != nil {
			if err := mt.store.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if mt.s3MStore != nil {
			if err := mt.s3MStore.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}

	return errors.Join(errs...)
}
