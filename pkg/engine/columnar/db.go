package columnar

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

// Config sets up a database.
type Config struct {
	// Retention sets the age limit of indexes without an override.
	Retention time.Duration
	// Dir holds one directory per index; an empty Dir keeps the database in
	// a temporary directory that Close removes.
	Dir string
	// ColdLocalDir is an optional second local volume storing moved cold
	// partitions under <ColdLocalDir>/indexes/<index_id>. Empty disables it.
	ColdLocalDir string
	// ColdLocalOnMissing selects fail (default) or set_aside when ColdLocalDir
	// is missing for LocationLocalCold manifest entries at startup.
	ColdLocalOnMissing colstore.ColdVolumePolicy
	// Logger optionally receives startup and operational diagnostics (e.g.
	// explicit errors when an index entry is a symlink). Defaults to slog.Default().
	Logger *slog.Logger
	// Store configures the store of every index; its sort key, time fields,
	// partition span and the dictionaries of its parts are the settings of
	// an index created without its own.
	Store colstore.StoreOptions
	// OnDamagedIndex sets aside indexes with a damaged manifest at open
	// and reports each one. With nil, Open returns the first error.
	OnDamagedIndex func(name string, err error)
	// MaxIndexes optionally caps the number of indexes in the database;
	// zero leaves index count unlimited.
	MaxIndexes int
	// MergeWorkers sets the explicit server-wide background merge worker cap
	// across all stores; zero enables automatic adaptive pacing.
	MergeWorkers         int
	MergePolicy          colstore.MergePolicy
	Backpressure         colstore.BackpressureConfig
	BackpressureObserver colstore.BackpressureObserver
	// MaxOpenFDs bounds open local part and sidecar file descriptors across all indexes (0 = unlimited).
	MaxOpenFDs int
	// MaxMappedParts bounds active local mapped parts and sidecars across all indexes (0 = unlimited).
	MaxMappedParts int
	// MaxQueryWorkers caps per-query scan parallelism; zero uses GOMAXPROCS
	// when idle and 3/4 of GOMAXPROCS under active ingest pressure.
	MaxQueryWorkers int
	// Catalog optionally binds index lifecycle (create, settings update, delete)
	// to an S3 CAS catalog assigning immutable 26-char ULID index_id directories
	// in _catalog/*.cman so deleting and recreating an index never collides.
	Catalog *manifest.S3Catalog
	// StorageMode selects local (default), hybrid, or s3_primary storage.
	StorageMode colstore.StorageMode
	// ObjStore provides S3-compatible object storage for hybrid and s3_primary modes.
	ObjStore objstore.Store
	// L1Cache and NVMeCache back remote TieredReader reads and write-through warming.
	L1Cache      *cache.L1Cache
	NVMeCache    *cache.NVMeCache
	WriteThrough bool
	// StagingMaxBytes caps local NVMe outage staging in s3_primary mode.
	StagingMaxBytes int64
	// GCGracePeriod sets the S3 manifest deferred GC grace period (0 = default 1h).
	GCGracePeriod time.Duration
	// UploadPool bounds multipart upload memory reservations.
	UploadPool *mem.BytePool
	// UploadFile optionally overrides part uploads (e.g. paced StorageIOBudget).
	UploadFile colstore.UploadFileFunc
	// MinPendingWALSeq, when set, returns the lowest WAL sequence number
	// durable in the shared WAL for index that has not yet finished applying.
	MinPendingWALSeq func(index string) uint64
	// IsPendingWALSeq, when set, reports whether seq for index is still in
	// flight between WAL commit and shard append.
	IsPendingWALSeq func(index string, seq uint64) bool
	// OnWALSeqBuffered, when set, is called under the append shard lock once
	// the final piece of seq is buffered in index's store.
	OnWALSeqBuffered func(index string, seq uint64)
	// DefaultPresetForIndex, when set, returns a named preset (such as
	// PresetTraces) applied when an append auto-creates a missing index and
	// the context does not already carry an explicit preset.
	DefaultPresetForIndex func(index string) string
}

// ErrClosed reports the use of a database after Close.
var ErrClosed = errors.New("columnar: database is closed")

// ErrMaxIndexes reports an attempt to create an index past Config.MaxIndexes.
var ErrMaxIndexes = errors.New("columnar: maximum index count reached")

// ErrIndexName reports an index name that cannot name a directory.
var ErrIndexName = errors.New("columnar: index names hold letters, digits, dots, dashes and underscores and do not start with a dot")

// ErrIndexUnavailable reports an index set aside because it could not be opened.
var ErrIndexUnavailable = errors.New("columnar: index unavailable")

// ErrIndexExists reports an attempt to restore or create an index whose name is already taken.
var ErrIndexExists = errors.New("columnar: index already exists")

// UnavailableIndexError identifies a set-aside index and the reason it failed to open.
type UnavailableIndexError struct {
	Index string
	Cause error
}

func (e *UnavailableIndexError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("columnar: index %s is unavailable: %v", e.Index, e.Cause)
	}
	return fmt.Sprintf("columnar: index %s is unavailable", e.Index)
}

func (e *UnavailableIndexError) Unwrap() error { return e.Cause }

func (e *UnavailableIndexError) Is(target error) bool { return target == ErrIndexUnavailable }

// UnavailableIndex describes an index set aside at startup because it failed to open.
type UnavailableIndex struct {
	Name  string
	Error string
}

// MaxTimeRangeSnapshot is an immutable lock-free view of per-index
// max_time_range overrides. A nil snapshot means no index sets an override.
type MaxTimeRangeSnapshot struct {
	Overrides   map[string]time.Duration
	HasPositive bool
}

// DB is a database: indexes that each keep their events in a store of
// their own under one directory. An index comes into being with its first
// events or with Create; its directory holds its settings.
type DB struct {
	cfg              Config
	temporary        bool
	createFailed     atomic.Pointer[error]
	maxIndexes       atomic.Int64
	maxQueryWorkers  atomic.Int64
	maxTimeRangeSnap atomic.Pointer[MaxTimeRangeSnapshot]
	flushPolicy      atomic.Pointer[colstore.FlushPolicy]
	mergeWorkers     *colstore.MergeWorkerPool
	ingestActivity   *colstore.IngestActivity
	queryBusy        atomic.Pointer[func() bool]

	retentionMu sync.RWMutex // retention passes exclude deletions and policy changes
	closeMu     sync.Mutex   // serializes Close without holding mu across Store.Close
	mu          sync.RWMutex
	stores      map[string]*colstore.Store
	settings    map[string]Settings
	indexIDs    map[string]string // logical index name -> immutable ULID when Catalog is active
	creating    map[string]chan struct{}
	closed      bool
	unavailable map[string]error // immutable after Open
	extResolver func(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error)
	sysTables   SystemTablesProvider
}

// SetExternalResolver installs an optional resolver for external URIs and
// registered external tables.
func (db *DB) SetExternalResolver(fn func(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error)) {
	db.mu.Lock()
	db.extResolver = fn
	db.mu.Unlock()
}

// SetSystemTables installs the system.* catalog and provider bridge on db.
func (db *DB) SetSystemTables(p SystemTablesProvider) {
	db.mu.Lock()
	db.sysTables = p
	db.mu.Unlock()
}

// Open opens the database in cfg.Dir with the indexes it holds.
func Open(cfg Config) (*DB, error) {
	if cfg.Store.MergeMemory < 0 {
		return nil, errors.New("columnar: merge memory must not be negative")
	}
	if cfg.MergeWorkers < 0 {
		return nil, errors.New("columnar: merge workers must not be negative")
	}
	if cfg.MaxQueryWorkers < 0 {
		return nil, errors.New("columnar: max query workers must not be negative")
	}
	if cfg.MaxOpenFDs < 0 {
		return nil, errors.New("columnar: max open fds must not be negative")
	}
	if cfg.MaxMappedParts < 0 {
		return nil, errors.New("columnar: max mapped parts must not be negative")
	}
	if cfg.Store.PartPool == nil {
		cfg.Store.PartPool = colstore.NewPartPool(cfg.MaxOpenFDs, cfg.MaxMappedParts)
	} else if cfg.MaxOpenFDs > 0 || cfg.MaxMappedParts > 0 {
		cfg.Store.PartPool.SetLimits(cfg.MaxOpenFDs, cfg.MaxMappedParts)
	}
	cfg.Store.MergeBudget = cfg.Store.MergeMemoryBudget()
	if cfg.MergePolicy != (colstore.MergePolicy{}) {
		cfg.Store.MergeBudget.SetPolicy(cfg.MergePolicy)
	}
	if cfg.Store.IngestActivity == nil {
		cfg.Store.IngestActivity = &colstore.IngestActivity{}
	}
	mergeWorkers := cfg.Store.MergeWorkerPool
	if mergeWorkers == nil && cfg.Store.MergeWorkers == nil {
		mergeWorkers = colstore.NewMergeWorkerPool(cfg.MergeWorkers)
		cfg.Store.MergeWorkerPool = mergeWorkers
		cfg.Store.MergeWorkers = mergeWorkers.Channel()
	} else if mergeWorkers != nil && cfg.Store.MergeWorkers == nil {
		cfg.Store.MergeWorkers = mergeWorkers.Channel()
	}
	if mergeWorkers != nil && cfg.MergePolicy.BoostWorkers != 0 {
		mergeWorkers.Configure(cfg.MergeWorkers, cfg.MergePolicy.BoostWorkers)
	}
	cfg.Store.Admission = colstore.NewIngestAdmission(cfg.Backpressure, mergeWorkers, cfg.BackpressureObserver)
	db := &DB{
		cfg:            cfg,
		mergeWorkers:   mergeWorkers,
		ingestActivity: cfg.Store.IngestActivity,
		stores:         map[string]*colstore.Store{},
		settings:       map[string]Settings{},
		indexIDs:       map[string]string{},
		creating:       map[string]chan struct{}{},
		unavailable:    map[string]error{},
	}
	if cfg.MaxIndexes > 0 {
		db.maxIndexes.Store(int64(cfg.MaxIndexes))
	}
	if cfg.MaxQueryWorkers > 0 {
		db.maxQueryWorkers.Store(int64(cfg.MaxQueryWorkers))
	}
	initFlush := colstore.FlushPolicy{
		FlushInterval:    cfg.Store.FlushInterval,
		FlushBytes:       int64(cfg.Store.FlushBytes),
		BufferBytes:      int64(cfg.Store.BufferBytes),
		FlushPartMinRows: cfg.Store.FlushPartMinRows,
		FlushMaxParts:    cfg.Store.FlushMaxParts,
	}
	db.flushPolicy.Store(&initFlush)
	if mergeWorkers != nil {
		mergeWorkers.SetPressureProbes(db.mergeBusy, db.mergePressure)
	}
	if cfg.Store.IngestBudget != nil {
		cfg.Store.IngestBudget.SetOnPressure(db.flushLargestStores)
	}
	if cfg.Dir == "" {
		dir, err := os.MkdirTemp("", "lynxdb-")
		if err != nil {
			return nil, err
		}
		db.cfg.Dir, db.temporary = dir, true
	}
	if db.cfg.Store.DataDir == "" {
		db.cfg.Store.DataDir = db.cfg.Dir
	}
	if err := os.MkdirAll(db.cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	if cfg.Catalog != nil {
		if err := db.openFromCatalog(); err != nil {
			return nil, errors.Join(err, db.Close())
		}

		return db, nil
	}
	entries, err := os.ReadDir(db.cfg.Dir)
	if err != nil {
		return nil, err
	}
	var coldMissing []string
	var coldMissingErr error
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() {
			if e.Type()&os.ModeSymlink != 0 && validIndex(name) {
				db.logger().Error("symlinked index directory is not supported; use storage.cold_local_dir instead",
					"index", name,
					"path", filepath.Join(db.cfg.Dir, name))
			}
			continue
		}
		if hidden, ok := strings.CutPrefix(name, "."); ok {
			// Incomplete creations and committed deletions never reopen.
			index, creating := strings.CutSuffix(hidden, newSuffix)
			if (creating && validIndex(index)) || deletedDir(name) {
				if err := os.RemoveAll(filepath.Join(db.cfg.Dir, name)); err != nil {
					return nil, errors.Join(err, db.Close())
				}
			}

			continue
		}
		if !validIndex(name) {
			continue
		}
		s, settings, err := db.open(name)
		if errors.Is(err, colstore.ErrColdVolumeUnavailable) {
			coldMissing = append(coldMissing, name)
			if coldMissingErr == nil {
				coldMissingErr = err
			}
			continue
		}
		if cfg.OnDamagedIndex != nil && err != nil {
			db.unavailable[name] = &UnavailableIndexError{Index: name, Cause: err}
			cfg.OnDamagedIndex(name, err)
			continue
		}
		if err != nil {
			return nil, errors.Join(err, db.Close())
		}
		db.stores[name], db.settings[name] = s, settings
		if settings.IndexID != "" {
			db.indexIDs[name] = settings.IndexID
		}
	}
	if len(coldMissing) > 0 {
		sort.Strings(coldMissing)
		return nil, errors.Join(
			fmt.Errorf("%w: storage.cold_local_dir %q is unavailable for index(es) %s: %w",
				colstore.ErrColdVolumeUnavailable, db.cfg.ColdLocalDir, strings.Join(coldMissing, ", "), coldMissingErr),
			db.Close(),
		)
	}
	db.refreshMaxTimeRangeLocked()

	return db, nil
}

func (db *DB) logger() *slog.Logger {
	if db.cfg.Logger != nil {
		return db.cfg.Logger
	}
	return slog.Default()
}

// ColdLocalDir returns the configured second local volume path, or empty when disabled.
func (db *DB) ColdLocalDir() string { return db.cfg.ColdLocalDir }

// HasUnavailableColdVolume reports whether any open index has cold parts set
// aside at startup because storage.cold_local_dir was missing or unmounted.
func (db *DB) HasUnavailableColdVolume() bool {
	for _, s := range db.all() {
		if s.ColdUnavailable() {
			return true
		}
	}
	return false
}

// TierTargets returns all currently open indexes for background tier scheduling.
func (db *DB) TierTargets() []tier.IndexTarget {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]tier.IndexTarget, 0, len(db.stores))
	for name, s := range db.stores {
		out = append(out, tier.IndexTarget{Name: name, Store: s})
	}
	return out
}

// StagingBacklogBytes returns combined local NVMe outage staging bytes across
// all open stores in s3_primary mode.
func (db *DB) StagingBacklogBytes() int64 {
	var total int64
	for _, s := range db.all() {
		total += s.StagingBacklogBytes()
	}
	return total
}

// StagingFull reports whether any open s3_primary store reached staging_max_bytes.
func (db *DB) StagingFull() bool {
	for _, s := range db.all() {
		if s.StagingFull() {
			return true
		}
	}
	return false
}

// DrainStagingOnce synchronously drains queued s3_primary staged files across
// all open stores.
func (db *DB) DrainStagingOnce(ctx context.Context) error {
	var errs []error
	for _, s := range db.all() {
		if err := s.DrainStagingOnce(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// HasUnavailableIndexes reports whether Open set any indexes aside.
func (db *DB) HasUnavailableIndexes() bool { return len(db.unavailable) != 0 }

// UnavailableIndexCount returns the number of indexes set aside at startup.
func (db *DB) UnavailableIndexCount() int { return len(db.unavailable) }

// IsUnavailable reports whether name was set aside at startup.
func (db *DB) IsUnavailable(name string) bool {
	_, ok := db.unavailable[name]
	return ok
}

// UnavailableError returns the error for a set-aside index, or nil if it is not set aside.
func (db *DB) UnavailableError(name string) error { return db.unavailable[name] }

// UnavailableIndexes returns all set-aside indexes sorted by name.
func (db *DB) UnavailableIndexes() []UnavailableIndex {
	if len(db.unavailable) == 0 {
		return nil
	}
	out := make([]UnavailableIndex, 0, len(db.unavailable))
	for name, err := range db.unavailable {
		msg := ""
		if err != nil {
			var ue *UnavailableIndexError
			if errors.As(err, &ue) && ue.Cause != nil {
				msg = ue.Cause.Error()
			} else {
				msg = err.Error()
			}
		}
		out = append(out, UnavailableIndex{Name: name, Error: msg})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// HasDamagedParts reports whether any open index detected an unreadable part at runtime.
func (db *DB) HasDamagedParts() bool {
	for _, s := range db.all() {
		if s.HasDamagedParts() {
			return true
		}
	}
	return false
}

// DamagedPartCount returns the total number of live parts marked unreadable at runtime.
func (db *DB) DamagedPartCount() int {
	total := 0
	for _, s := range db.all() {
		total += s.DamagedPartCount()
	}
	return total
}

func validIndex(name string) bool {
	if name == "" || len(name) > 255 || name[0] == '.' || strings.HasPrefix(name, "system.") {
		return false
	}
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '-', c == '_':
		default:
			return false
		}
	}

	return true
}

// openFromCatalog discovers active indexes from the S3 CAS catalog using each
// index's immutable ULID index_id directory, ensuring deleted-and-recreated
// index names remain isolated from stale objects.
func (db *DB) openFromCatalog() error {
	var catalogEntries []manifest.CatalogEntry
	if db.cfg.Catalog.Epoch() == 0 {
		var err error
		catalogEntries, err = db.cfg.Catalog.Open(context.Background())
		if err != nil {
			return err
		}
	} else {
		catalogEntries = db.cfg.Catalog.List()
	}
	root, err := os.OpenRoot(db.cfg.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, entry := range catalogEntries {
		if entry.State != manifest.IndexStateActive || !validIndex(entry.Name) || !manifest.IsValidULID(entry.IndexID) {
			continue
		}
		dir := filepath.Join(db.cfg.Dir, entry.IndexID)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		if len(entry.Settings) > 0 {
			s, decErr := decodeSettingsJSON(entry.Settings)
			if decErr != nil {
				err := fmt.Errorf("columnar: catalog index %s (%s): %w", entry.Name, entry.IndexID, decErr)
				if db.cfg.OnDamagedIndex != nil {
					db.unavailable[entry.Name] = &UnavailableIndexError{Index: entry.Name, Cause: err}
					db.cfg.OnDamagedIndex(entry.Name, err)
					continue
				}
				return err
			}
			if _, werr := writeSettings(root, entry.IndexID, s); werr != nil {
				err := fmt.Errorf("columnar: catalog index %s (%s): %w", entry.Name, entry.IndexID, werr)
				if db.cfg.OnDamagedIndex != nil {
					db.unavailable[entry.Name] = &UnavailableIndexError{Index: entry.Name, Cause: err}
					db.cfg.OnDamagedIndex(entry.Name, err)
					continue
				}
				return err
			}
		}
		s, settings, openErr := db.openAt(entry.Name, entry.IndexID)
		if db.cfg.OnDamagedIndex != nil && openErr != nil && !errors.Is(openErr, colstore.ErrColdVolumeUnavailable) {
			db.unavailable[entry.Name] = &UnavailableIndexError{Index: entry.Name, Cause: openErr}
			db.cfg.OnDamagedIndex(entry.Name, openErr)
			continue
		}
		if openErr != nil {
			return openErr
		}
		db.stores[entry.Name] = s
		db.settings[entry.Name] = settings
		db.indexIDs[entry.Name] = entry.IndexID
	}
	db.refreshMaxTimeRangeLocked()

	return nil
}

// IndexID returns the immutable 26-char ULID index_id for name when an S3
// catalog is active, or ("", false) in local-only mode.
func (db *DB) IndexID(name string) (string, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	id, ok := db.indexIDs[name]

	return id, ok
}

// dirNameLocked returns the on-disk directory name for index (its immutable
// ULID index_id when Catalog is active, else the index name).
func (db *DB) dirNameLocked(index string) string {
	if db.cfg.Catalog != nil {
		if id, ok := db.indexIDs[index]; ok && id != "" {
			return id
		}
	}

	return index
}

// safeSubdir joins base and name only when name is a single local path
// component contained strictly beneath base.
func safeSubdir(base, name string) (string, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." || name == ".." {
		return "", fmt.Errorf("%w: %q", ErrIndexName, name)
	}
	cleanBase := filepath.Clean(base)
	joined := filepath.Join(cleanBase, name)
	prefix := cleanBase
	if !strings.HasSuffix(prefix, string(filepath.Separator)) {
		prefix += string(filepath.Separator)
	}
	if !strings.HasPrefix(joined, prefix) {
		return "", fmt.Errorf("%w: %q", ErrIndexName, name)
	}
	return joined, nil
}

func (db *DB) coldIndexDir(indexID string) string {
	if db.cfg.ColdLocalDir == "" || !manifest.IsValidULID(indexID) {
		return ""
	}
	dir, err := safeSubdir(filepath.Join(db.cfg.ColdLocalDir, "indexes"), indexID)
	if err != nil {
		return ""
	}
	return dir
}

// open opens the store with the settings its directory holds.
func (db *DB) open(index string) (*colstore.Store, Settings, error) {
	return db.openAt(index, index)
}

func (db *DB) storeOptions(s Settings) colstore.StoreOptions {
	opts := s.options(db.cfg.Store)
	if fp := db.flushPolicy.Load(); fp != nil {
		opts.FlushInterval = fp.FlushInterval
		opts.FlushBytes = int(fp.FlushBytes)
		opts.BufferBytes = int(fp.BufferBytes)
		opts.FlushPartMinRows = fp.FlushPartMinRows
		opts.FlushMaxParts = fp.FlushMaxParts
	}
	if opts.Logger == nil {
		opts.Logger = db.logger()
	}
	return opts
}

func (db *DB) openAt(index, dirName string) (*colstore.Store, Settings, error) {
	dir, err := safeSubdir(db.cfg.Dir, dirName)
	if err != nil {
		return nil, Settings{}, fmt.Errorf("columnar: index %s: %w", index, err)
	}
	settings, err := readSettings(dir)
	if err != nil {
		return nil, Settings{}, fmt.Errorf("columnar: index %s: %w", index, err)
	}
	if db.cfg.Catalog != nil && settings.IndexID == "" {
		settings.IndexID = dirName
	}
	needIndexID := db.cfg.ColdLocalDir != "" || (db.cfg.StorageMode != colstore.StorageModeLocal && db.cfg.ObjStore != nil)
	mintedIndexID := false
	if needIndexID && settings.IndexID == "" {
		settings.IndexID = manifest.NewULID()
		mintedIndexID = true
	}
	opts := db.storeOptions(settings)
	opts.StoreID = index
	if db.cfg.MinPendingWALSeq != nil {
		idxName := index
		minFn := db.cfg.MinPendingWALSeq
		opts.MinPendingWALSeq = func() uint64 { return minFn(idxName) }
	}
	if db.cfg.IsPendingWALSeq != nil {
		idxName := index
		isFn := db.cfg.IsPendingWALSeq
		opts.IsPendingWALSeq = func(seq uint64) bool { return isFn(idxName, seq) }
	}
	if db.cfg.OnWALSeqBuffered != nil {
		idxName := index
		bufFn := db.cfg.OnWALSeqBuffered
		opts.OnWALSeqBuffered = func(seq uint64) { bufFn(idxName, seq) }
	}
	if db.cfg.ColdLocalDir != "" {
		opts.ColdDir = db.coldIndexDir(settings.IndexID)
	}
	opts.ColdOnMissing = db.cfg.ColdLocalOnMissing

	var s3Manifest *manifest.S3Store
	if db.cfg.StorageMode != colstore.StorageModeLocal && db.cfg.ObjStore != nil {
		objPrefix := "indexes/" + settings.IndexID
		if db.cfg.Catalog != nil {
			objPrefix = db.cfg.Catalog.IndexPrefix(settings.IndexID)
		}
		var lease *manifest.LeaseManager
		if db.cfg.Catalog != nil {
			lease = db.cfg.Catalog.Lease()
		}
		s3Manifest = manifest.NewS3Store(manifest.S3Options{
			Store:             db.cfg.ObjStore,
			Prefix:            objPrefix,
			Lease:             lease,
			GCGracePeriod:     db.cfg.GCGracePeriod,
			StartBackgroundGC: true,
			MemPool:           db.cfg.UploadPool,
		})
		opts.Mode = db.cfg.StorageMode
		opts.ObjStore = db.cfg.ObjStore
		opts.ObjPrefix = objPrefix
		opts.S3Manifest = s3Manifest
		opts.StagingMaxBytes = db.cfg.StagingMaxBytes
		opts.UploadPool = db.cfg.UploadPool
		opts.UploadFile = db.cfg.UploadFile
		opts.OpenRemoteSource = func(entry manifest.PartEntry) part.PartSource {
			return cache.NewTieredReader(db.cfg.ObjStore, db.cfg.L1Cache, db.cfg.NVMeCache, objstore.ObjectMeta{
				Key:  entry.Key,
				Size: int64(entry.Size),
				ETag: entry.ETag,
			})
		}
		if db.cfg.WriteThrough && (db.cfg.L1Cache != nil || db.cfg.NVMeCache != nil) {
			opts.WarmCache = func(ctx context.Context, meta objstore.ObjectMeta, localPath string) {
				cache.AdmitLocalFile(ctx, db.cfg.L1Cache, db.cfg.NVMeCache, meta, localPath, nil)
			}
		}
	}

	s, err := colstore.OpenStore(dir, opts)
	if err != nil {
		if s3Manifest != nil {
			_ = s3Manifest.Close()
		}
		return nil, Settings{}, fmt.Errorf("columnar: index %s: %w", index, err)
	}
	if mintedIndexID {
		if root, rerr := os.OpenRoot(db.cfg.Dir); rerr == nil {
			_, _ = writeSettings(root, dirName, settings)
			_ = root.Close()
		}
	}

	return s, settings, nil
}

func (db *DB) recordCreateFailure(err error) {
	db.createFailed.Store(&err)
}

// create opens a new store after its settings and any initial load are
// in place. The caller publishes it once the first write has finished.
func (db *DB) create(index string, settings Settings, load func(string) (bool, error)) (*colstore.Store, Settings, string, error) {
	dirName := index
	var catalogID string
	if db.cfg.Catalog != nil {
		rawSettings, err := encodeSettingsJSON(settings)
		if err != nil {
			return nil, Settings{}, "", fmt.Errorf("columnar: index %s: %w", index, err)
		}
		entry, _, err := db.cfg.Catalog.CreateIndex(context.Background(), index, rawSettings)
		if err != nil {
			return nil, Settings{}, "", fmt.Errorf("columnar: index %s: %w", index, err)
		}
		dirName = entry.IndexID
		catalogID = entry.IndexID
		settings.IndexID = entry.IndexID
	} else if (db.cfg.ColdLocalDir != "" || (db.cfg.StorageMode != colstore.StorageModeLocal && db.cfg.ObjStore != nil)) && settings.IndexID == "" {
		settings.IndexID = manifest.NewULID()
		catalogID = settings.IndexID
	}

	root, err := os.OpenRoot(db.cfg.Dir)
	if err != nil {
		db.recordCreateFailure(err)
		return nil, Settings{}, "", fmt.Errorf("columnar: index %s: %w", index, err)
	}
	defer root.Close()
	created, err := makeIndexDir(root, dirName, settings, load)
	if err != nil {
		// A rejected load or an invalid name says nothing about the volume.
		if colstore.IsDiskFull(err) || errors.Is(err, syscall.EIO) || errors.Is(err, syscall.EROFS) || errors.Is(err, os.ErrPermission) {
			db.recordCreateFailure(err)
		}
		err = fmt.Errorf("columnar: index %s: %w", index, err)
	}
	if !created {
		return nil, Settings{}, "", err
	}
	var s *colstore.Store
	if err == nil {
		s, settings, err = db.openAt(index, dirName)
		if err != nil {
			db.recordCreateFailure(err)
		} else {
			db.createFailed.Store(nil)
		}
	}
	if err != nil && load == nil {
		// Only an empty directory can be discarded after the rename.
		err = errors.Join(err, root.RemoveAll(dirName))
	}

	return s, settings, catalogID, err
}

// lockCreate takes the write lock once any first write to this name has
// finished. Readers see no index until that write publishes it.
func (db *DB) lockCreate(ctx context.Context, index string) error {
	if !validIndex(index) {
		return fmt.Errorf("%w: %q", ErrIndexName, index)
	}
	if err := db.unavailable[index]; err != nil {
		return err
	}
	for {
		db.mu.Lock()
		if db.closed {
			db.mu.Unlock()
			return ErrClosed
		}
		ready := db.creating[index]
		if ready == nil {
			return nil
		}
		db.mu.Unlock()
		select {
		case <-ready:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// forWrite returns an existing store or reserves the name for its first
// write. In the latter case the caller must call finishCreate, even when
// the write keeps no rows. Other indexes remain available during a load.
func (db *DB) forWrite(ctx context.Context, index string) (*colstore.Store, time.Duration, error) {
	// Resolve the policy and the store together. A replacement under the
	// same name may have a different retention.
	db.mu.RLock()
	s := db.stores[index]
	if db.closed {
		db.mu.RUnlock()
		return nil, 0, ErrClosed
	}
	if s != nil {
		retention := db.settings[index].EffectiveRetention(db.cfg.Retention)
		db.mu.RUnlock()
		return s, retention, nil
	}
	db.mu.RUnlock()
	if err := db.lockCreate(ctx, index); err != nil {
		return nil, 0, err
	}
	defer db.mu.Unlock()
	s = db.stores[index]
	if s == nil {
		if limit := db.maxIndexes.Load(); limit > 0 && int64(len(db.stores)+len(db.creating)) >= limit {
			return nil, 0, fmt.Errorf("%w (%d)", ErrMaxIndexes, limit)
		}
		db.creating[index] = make(chan struct{})
	}

	return s, db.settings[index].EffectiveRetention(db.cfg.Retention), nil
}

func (db *DB) finishCreate(index string, s *colstore.Store, settings Settings, indexID string) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if s != nil {
		if fp := db.flushPolicy.Load(); fp != nil {
			s.SetFlushPolicy(*fp)
		}
		db.stores[index], db.settings[index] = s, settings
		if indexID != "" {
			db.indexIDs[index] = indexID
		}
		db.refreshMaxTimeRangeLocked()
	}
	close(db.creating[index])
	delete(db.creating, index)
}

// Create creates an index with the settings of want, those that want
// leaves unset taken from the store options, and returns its settings and
// whether it created it. An index that exists keeps its settings: Create
// returns them when they agree with every setting that want sets, else an
// error wrapping ErrSettingsConflict. Settings that an index cannot take
// return an error wrapping ErrSettings.
func (db *DB) Create(index string, want Settings) (Settings, bool, error) {
	if err := want.Validate(); err != nil {
		return Settings{}, false, err
	}
	if err := db.lockCreate(context.Background(), index); err != nil {
		return Settings{}, false, err
	}
	defer db.mu.Unlock()
	if db.stores[index] != nil {
		has := db.settings[index].clone()
		if c := want.conflict(has); c != "" {
			return has, false, fmt.Errorf("%w: index %s has %s", ErrSettingsConflict, index, c)
		}

		return has, false, nil
	}
	if limit := db.maxIndexes.Load(); limit > 0 && int64(len(db.stores)+len(db.creating)) >= limit {
		return Settings{}, false, fmt.Errorf("%w (%d)", ErrMaxIndexes, limit)
	}
	s, settings, indexID, err := db.create(index, want.fill(storeSettings(db.cfg.Store)), nil)
	if err != nil {
		return Settings{}, false, err
	}
	db.stores[index], db.settings[index] = s, settings
	if indexID != "" {
		db.indexIDs[index] = indexID
	}
	db.refreshMaxTimeRangeLocked()

	return settings.clone(), true, nil
}

// MaxTimeRangeSnapshot returns the current lock-free snapshot of per-index
// max_time_range overrides, or nil when no index sets an override.
func (db *DB) MaxTimeRangeSnapshot() *MaxTimeRangeSnapshot {
	return db.maxTimeRangeSnap.Load()
}

// ResolveMaxTimeRange returns the strictest effective max_time_range limit for
// a scan reading sources against server default fallback. A zero limit means
// unlimited. Index is non-empty when the returned limit comes strictly from an
// index override rather than fallback.
// ResolveMaxTimeRange computes the strictest effective max_time_range across
// all indexes resolved by sources.
func (db *DB) ResolveMaxTimeRange(sources []ir.Source, defaultSource string, fallback time.Duration) (limit time.Duration, index string) {
	return db.ResolveMaxTimeRangeAllowed(sources, defaultSource, fallback, nil)
}

// ResolveMaxTimeRangeAllowed is ResolveMaxTimeRange filtered by allowIndex
// when expanding wildcard patterns.
func (db *DB) ResolveMaxTimeRangeAllowed(sources []ir.Source, defaultSource string, fallback time.Duration, allowIndex func(string) bool) (limit time.Duration, index string) {
	snap := db.maxTimeRangeSnap.Load()
	if snap == nil {
		return fallback, ""
	}
	if len(sources) == 0 {
		name := defaultSource
		if name == "" {
			name = defaultIndex
		}
		if ov, ok := snap.Overrides[name]; ok {
			if ov == fallback {
				return ov, ""
			}
			return ov, name
		}
		return fallback, ""
	}

	var hasPattern bool
	for _, s := range sources {
		if s.Pattern || s.Name == "*" {
			hasPattern = true
			break
		}
	}
	if !hasPattern {
		for _, s := range sources {
			var lim time.Duration
			var srcIdx string
			if ov, ok := snap.Overrides[s.Name]; ok {
				lim = ov
				if ov != fallback {
					srcIdx = s.Name
				}
			} else {
				lim = fallback
			}
			limit, index = stricterTimeRange(limit, index, lim, srcIdx)
		}
		return limit, index
	}

	db.mu.RLock()
	defer db.mu.RUnlock()
	for _, s := range sources {
		if !s.Pattern && s.Name != "*" {
			var lim time.Duration
			var srcIdx string
			if ov, ok := snap.Overrides[s.Name]; ok {
				lim = ov
				if ov != fallback {
					srcIdx = s.Name
				}
			} else {
				lim = fallback
			}
			limit, index = stricterTimeRange(limit, index, lim, srcIdx)
			continue
		}
		matched := false
		explicitSystem := strings.HasPrefix(s.Name, "system.")
		for name, st := range db.settings {
			if !explicitSystem && strings.HasPrefix(name, "system.") {
				continue
			}
			if allowIndex != nil && !allowIndex(name) {
				continue
			}
			if s.Name != "*" && !ir.MatchName(s.Name, name) {
				continue
			}
			matched = true
			var lim time.Duration
			var srcIdx string
			if st.MaxTimeRange != nil {
				lim = *st.MaxTimeRange
				if lim != fallback {
					srcIdx = name
				}
			} else {
				lim = fallback
			}
			limit, index = stricterTimeRange(limit, index, lim, srcIdx)
		}
		if !matched {
			limit, index = stricterTimeRange(limit, index, fallback, "")
		}
	}
	return limit, index
}

func stricterTimeRange(curLim time.Duration, curIdx string, candLim time.Duration, candIdx string) (time.Duration, string) {
	if candLim <= 0 {
		return curLim, curIdx
	}
	if curLim <= 0 || candLim < curLim {
		return candLim, candIdx
	}
	if candLim == curLim && curIdx != "" && (candIdx == "" || candIdx < curIdx) {
		return candLim, candIdx
	}
	return curLim, curIdx
}

func (db *DB) refreshMaxTimeRangeLocked() {
	var overrides map[string]time.Duration
	hasPositive := false
	for name, st := range db.settings {
		if st.MaxTimeRange == nil {
			continue
		}
		if overrides == nil {
			overrides = make(map[string]time.Duration, 4)
		}
		v := *st.MaxTimeRange
		overrides[name] = v
		if v > 0 {
			hasPositive = true
		}
	}
	if overrides == nil {
		db.maxTimeRangeSnap.Store(nil)
		return
	}
	db.maxTimeRangeSnap.Store(&MaxTimeRangeSnapshot{
		Overrides:   overrides,
		HasPositive: hasPositive,
	})
}

// store returns the store of an index, or nil if it does not exist.
func (db *DB) store(index string) (*colstore.Store, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}

	return db.stores[index], db.unavailable[index]
}

// SetMaxIndexes updates the maximum number of indexes allowed; values <= 0
// disable the limit.
func (db *DB) SetMaxIndexes(limit int) {
	if limit < 0 {
		limit = 0
	}
	db.maxIndexes.Store(int64(limit))
}

// SetMaxQueryWorkers updates the explicit per-query scan worker cap; values
// <= 0 restore automatic adaptive sizing.
func (db *DB) SetMaxQueryWorkers(limit int) {
	if limit < 0 {
		limit = 0
	}
	db.maxQueryWorkers.Store(int64(limit))
}

// SetQueryBusyProbe registers a callback reporting whether any queries are
// currently executing, so auto-paced background merges yield CPU to queries.
func (db *DB) SetQueryBusyProbe(fn func() bool) {
	if fn == nil {
		db.queryBusy.Store(nil)
		return
	}
	db.queryBusy.Store(&fn)
}

// IngestPressure reports whether sustained ingest or recent flush activity is
// active (IngestPool.Used() > 25% of Limit or a flush active/completed within
// the last 2 seconds).
func (db *DB) IngestPressure() bool {
	if b := db.cfg.Store.IngestBudget; b != nil {
		if limit := b.Limit(); limit > 0 && b.Used() > limit/4 {
			return true
		}
	}
	return db.ingestActivity != nil && db.ingestActivity.Active(colstore.DefaultIngestPressureWindow)
}

// QueryWorkersCap returns the effective per-query scan worker ceiling right
// now, honoring explicit query.max_workers or dynamically reserving >= 25% CPU
// headroom when ingest pressure is active.
func (db *DB) QueryWorkersCap() int {
	cpus := max(1, runtime.GOMAXPROCS(0))
	if configured := int(db.maxQueryWorkers.Load()); configured > 0 {
		return min(cpus, configured)
	}
	if db.IngestPressure() {
		return colstore.DefaultQueryWorkersUnderPressure(cpus)
	}
	return cpus
}

// QueryWorkersCapForBackground returns the effective scan worker ceiling for
// background query jobs. Under ingest pressure or active interactive queries,
// background jobs yield more CPU than interactive queries unless query.max_workers
// is explicitly configured.
func (db *DB) QueryWorkersCapForBackground() int {
	capW := db.QueryWorkersCap()
	if db.maxQueryWorkers.Load() > 0 {
		return capW
	}
	queryActive := false
	if fn := db.queryBusy.Load(); fn != nil && (*fn)() {
		queryActive = true
	}
	if db.IngestPressure() || queryActive {
		cpus := max(1, runtime.GOMAXPROCS(0))
		return min(capW, colstore.DefaultBackgroundQueryWorkersUnderPressure(cpus))
	}
	return capW
}

// MergeWorkersActive returns the number of background merge workers currently
// holding a server-wide worker permit.
func (db *DB) MergeWorkersActive() int {
	if db.mergeWorkers != nil {
		return db.mergeWorkers.Active()
	}
	if db.cfg.Store.MergeWorkers != nil {
		return len(db.cfg.Store.MergeWorkers)
	}
	return 0
}

// MergeWorkersLimit returns the current server-wide merge worker permit limit.
func (db *DB) MergeWorkersLimit() int {
	if db.mergeWorkers != nil {
		return db.mergeWorkers.Limit()
	}
	if db.cfg.Store.MergeWorkers != nil {
		return cap(db.cfg.Store.MergeWorkers)
	}
	return max(1, runtime.GOMAXPROCS(0))
}

// MergeRunsBacklog includes inputs of in-flight jobs until commit.
func (db *DB) MergeRunsBacklog() int { return db.cfg.Store.Admission.RunsDue() }

// SetBackpressure replaces the admission thresholds for all indexes.
func (db *DB) SetBackpressure(c colstore.BackpressureConfig) { db.cfg.Store.Admission.Configure(c) }

// SetMergePolicy applies live compaction policy and worker limit updates to
// open and future stores and retries memory-blocked partitions.
func (db *DB) SetMergePolicy(policy colstore.MergePolicy, workers int) {
	db.cfg.Store.MergeBudget.SetPolicy(policy)
	db.mergeWorkers.Configure(workers, policy.BoostWorkers)
	for _, store := range db.all() {
		store.RefreshMerges()
	}
}

// SetFlushPolicy applies live flush interval, byte threshold, and Tier-0 part
// cutting policy updates to all open and newly created stores.
func (db *DB) SetFlushPolicy(policy colstore.FlushPolicy) {
	p := policy
	db.flushPolicy.Store(&p)
	for _, store := range db.all() {
		store.SetFlushPolicy(p)
	}
}

// RefreshFlushThresholds re-evaluates buffer headroom and flush triggers on
// all open stores after an IngestBudget limit change.
func (db *DB) RefreshFlushThresholds() {
	for _, store := range db.all() {
		store.RefreshFlush()
	}
}

// SetPartPoolLimits dynamically updates server-wide local part FD and active
// mapping caps and evicts excess unpinned LRU entries immediately.
func (db *DB) SetPartPoolLimits(maxOpenFDs, maxMappedParts int) {
	if db.cfg.Store.PartPool != nil {
		db.cfg.Store.PartPool.SetLimits(maxOpenFDs, maxMappedParts)
	}
}

// PartPoolStats returns live server-wide local part mapping pool statistics.
func (db *DB) PartPoolStats() colstore.PartPoolStats {
	if db.cfg.Store.PartPool == nil {
		return colstore.PartPoolStats{}
	}
	return db.cfg.Store.PartPool.Stats()
}

// AdmitIngest checks pressure before a durable write enters the WAL.
// Replay and application of admitted records must not reject them again.
func (db *DB) AdmitIngest(ctx context.Context) error { return db.cfg.Store.Admission.Admit(ctx) }

func (db *DB) mergePressure() float64 {
	if db.cfg.Store.Admission.Active() {
		return 1
	}
	backlog := db.cfg.Store.MergeBudget.Policy().Backlog
	if backlog == 0 {
		backlog = db.cfg.Store.MergeBacklog
	}
	if backlog == 0 {
		backlog = colstore.DefaultMergeBacklog
	}
	if backlog < 0 {
		return 0
	}
	// Read only atomic per-store counters under the map lock so permit
	// acquisition never allocates a slice or acquires a store mutex.
	db.mu.RLock()
	maxScheduled := 0
	for _, s := range db.stores {
		if n := s.ScheduledRuns(); n > maxScheduled {
			maxScheduled = n
		}
		if maxScheduled >= backlog {
			break
		}
	}
	db.mu.RUnlock()
	return colstore.MergePressureFor(maxScheduled, backlog)
}

func (db *DB) mergeBusy() bool {
	if fn := db.queryBusy.Load(); fn != nil && (*fn)() {
		return true
	}
	if db.cfg.Store.Admission.Active() {
		return false
	}
	if db.ingestActivity != nil && db.ingestActivity.ActiveFlushes() > 0 {
		return true
	}
	if b := db.cfg.Store.IngestBudget; b != nil {
		if limit := b.Limit(); limit > 0 && b.Used() > limit/4 {
			return true
		}
	}
	if db.ingestActivity != nil && db.ingestActivity.Active(colstore.DefaultIngestPressureWindow) {
		// Preserve idle single-index Compact() throughput when explicit
		// compaction runs right after Sync() with no active queries, no
		// active flushes, and no buffered ingest data.
		stores := db.all()
		compacting := false
		for _, s := range stores {
			if s.BufferedBytes() > 0 {
				return true
			}
			if s.IsCompacting() {
				compacting = true
			}
		}
		if !compacting {
			return true
		}
	}
	return false
}

// flushLargestStores reclaims idle spare/cut batches first, then triggers
// asynchronous flushes on the stores with the most buffered bytes until
// projected reclaimable bytes cover targetBytes.
func (db *DB) flushLargestStores(targetBytes int64) {
	if targetBytes <= 0 {
		return
	}
	stores := db.all()
	var reclaimed int64
	for _, s := range stores {
		if s.SpareBytes() > 0 {
			reclaimed += s.DropSpareNow()
		}
	}
	if reclaimed >= targetBytes {
		return
	}
	type candidate struct {
		store    *colstore.Store
		buffered int64
	}
	cands := make([]candidate, 0, len(stores))
	for _, s := range stores {
		if b := s.BufferedBytes(); b > 0 {
			cands = append(cands, candidate{store: s, buffered: b})
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].buffered > cands[j].buffered })
	for _, c := range cands {
		c.store.AskFlush()
		reclaimed += c.buffered * 2
		if reclaimed >= targetBytes {
			return
		}
	}
}

func (db *DB) autoCreateSettings(ctx context.Context, index string) Settings {
	base := storeSettings(db.cfg.Store)
	preset := autoCreatePresetFromContext(ctx)
	if preset == "" && db.cfg.DefaultPresetForIndex != nil {
		preset = db.cfg.DefaultPresetForIndex(index)
	}
	if preset != "" {
		if applied, err := ApplyPreset(preset, Settings{}); err == nil {
			return applied.fill(base)
		}
	}
	return base
}

// AppendRows adds the events of lines, one per line, creating an index
// with the first event kept. An event that carries no time gets the time
// of the call. The events are durable after Sync or the flush interval of
// the store.
func (db *DB) AppendRows(index string, lines []byte, in colstore.Intake) (colstore.Appended, error) {
	return db.AppendRowsContext(context.Background(), index, lines, in)
}

// AppendRowsContext is AppendRows honoring ctx cancellation while waiting for
// index creation or shared IngestBudget headroom.
func (db *DB) AppendRowsContext(ctx context.Context, index string, lines []byte, in colstore.Intake) (colstore.Appended, error) {
	return db.AppendRowsWithSeq(ctx, index, lines, 0, in, 0)
}

// AppendRowsWithSeq is AppendRowsContext with an explicit arrival timestamp at
// (0 uses current time) and WAL sequence tag walSeq (0 disables WAL tracking).
func (db *DB) AppendRowsWithSeq(ctx context.Context, index string, lines []byte, at int64, in colstore.Intake, walSeq uint64) (colstore.Appended, error) {
	if walSeq == 0 {
		if err := db.cfg.Store.Admission.Admit(ctx); err != nil {
			done := colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}
			db.RecordIngest(index, done.IngestTotals(len(lines)))
			return done, err
		}
	}
	s, retention, err := db.forWrite(ctx, index)
	if err != nil {
		return colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}, err
	}
	if at == 0 {
		at = time.Now().UnixNano()
	}
	if in.Since == 0 && retention > 0 {
		in.Since = at - int64(retention)
	}
	if s != nil {
		done, err := s.AppendRowsWithSeq(ctx, lines, at, in, walSeq)
		s.RecordIngest(done.IngestTotals(len(lines)))
		return done, err
	}

	settings := db.autoCreateSettings(ctx, index)
	var indexID string
	defer func() { db.finishCreate(index, s, settings, indexID) }()
	opts := db.storeOptions(settings)
	rest, skipped := opts.FirstRow(lines, at, in)
	if len(rest) == 0 {
		return skipped, nil
	}
	s, settings, indexID, err = db.create(index, settings, nil)
	if err != nil {
		return colstore.Appended{Unprocessed: colstore.UnprocessedLines(lines)}, err
	}
	done, err := s.AppendRowsWithSeq(ctx, rest, at, in, walSeq)
	if in.TrackExpired && (len(skipped.ExpiredLines) > 0 || len(done.ExpiredLines) > 0) {
		shift := int(skipped.Rejected + skipped.Expired)
		merged := make([]int, 0, len(skipped.ExpiredLines)+len(done.ExpiredLines))
		merged = append(merged, skipped.ExpiredLines...)
		for _, idx := range done.ExpiredLines {
			merged = append(merged, shift+idx)
		}
		done.ExpiredLines = merged
	}
	done.Rejected += skipped.Rejected
	done.Expired += skipped.Expired
	s.RecordIngest(done.IngestTotals(len(lines)))

	return done, err
}

// AppendBatchContext adds the rows of b to index, creating the index only when
// at least one row survives retention.
func (db *DB) AppendBatchContext(ctx context.Context, index string, b *shred.Batch) (colstore.Appended, error) {
	return db.AppendBatchWithSeq(ctx, index, b, 0, 0)
}

// AppendBatchWithSeq is AppendBatchContext with an explicit retention cutoff
// since (0 computes from index retention) and WAL sequence tag walSeq.
func (db *DB) AppendBatchWithSeq(ctx context.Context, index string, b *shred.Batch, since int64, walSeq uint64) (colstore.Appended, error) {
	if b == nil || b.Rows == 0 {
		return colstore.Appended{}, nil
	}
	if walSeq == 0 {
		if err := db.cfg.Store.Admission.Admit(ctx); err != nil {
			done := colstore.Appended{Unprocessed: int64(b.Rows)}
			db.RecordIngest(index, done.IngestTotals(b.Bytes))
			return done, err
		}
	}
	s, retention, err := db.forWrite(ctx, index)
	if err != nil {
		return colstore.Appended{Unprocessed: int64(b.Rows)}, err
	}
	if since == 0 && retention > 0 {
		since = time.Now().UnixNano() - int64(retention)
	}
	if s != nil {
		done, err := s.AppendBatchWithSeq(ctx, b, since, walSeq)
		s.RecordIngest(done.IngestTotals(b.Bytes))
		return done, err
	}

	settings := db.autoCreateSettings(ctx, index)
	var indexID string
	defer func() { db.finishCreate(index, s, settings, indexID) }()
	opts := db.storeOptions(settings)
	rows := min(b.Rows, len(b.Times))
	live, expired := opts.CountLiveRows(b.Times[:rows], since)
	if live == 0 {
		return colstore.Appended{Expired: expired}, nil
	}
	s, settings, indexID, err = db.create(index, settings, nil)
	if err != nil {
		return colstore.Appended{Unprocessed: int64(b.Rows)}, err
	}
	done, err := s.AppendBatchWithSeq(ctx, b, since, walSeq)
	s.RecordIngest(done.IngestTotals(b.Bytes))

	return done, err
}

// ValidateIndexName reports whether index is a valid index name.
func (db *DB) ValidateIndexName(index string) error {
	if !validIndex(index) {
		return fmt.Errorf("%w: %q", ErrIndexName, index)
	}
	return nil
}

// CanWriteIndex checks cheap admission invariants (index name, closed,
// unavailable, max_indexes) before committing a record to the WAL.
func (db *DB) CanWriteIndex(index string) error {
	if !validIndex(index) {
		return fmt.Errorf("%w: %q", ErrIndexName, index)
	}
	if err := db.unavailable[index]; err != nil {
		return err
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	if db.stores[index] != nil {
		return nil
	}
	if limit := db.maxIndexes.Load(); limit > 0 && int64(len(db.stores)+len(db.creating)) >= limit {
		return fmt.Errorf("%w (%d)", ErrMaxIndexes, limit)
	}
	return nil
}

// ResolveRetentionSince computes the effective retention cutoff timestamp (Unix
// nanos) for index at arrival time at, or 0 if retention is disabled.
func (db *DB) ResolveRetentionSince(index string, at int64) int64 {
	db.mu.RLock()
	var retention time.Duration
	if st, ok := db.settings[index]; ok {
		retention = st.EffectiveRetention(db.cfg.Retention)
	} else {
		retention = db.cfg.Retention
	}
	db.mu.RUnlock()
	if retention <= 0 {
		return 0
	}
	return at - int64(retention)
}

// ShredOptions returns the NDJSON shredder options and partition width (in
// nanoseconds) for an existing open index so durable ingest can overlap pure-CPU
// shredding with background WAL fdatasync or S3 PUT.
func (db *DB) ShredOptions(index string) (shred.Options, int64, bool) {
	s, err := db.store(index)
	if err != nil || s == nil {
		return shred.Options{}, 0, false
	}
	opts, width := s.ShredOptions()
	return opts, width, true
}

// WALWatermarkSeq returns the committed WALWatermarkSeq for index (0 if index
// does not exist).
func (db *DB) WALWatermarkSeq(index string) uint64 {
	s, err := db.store(index)
	if err != nil || s == nil {
		return 0
	}
	return s.WALWatermarkSeq()
}

// IsWALSeqCommitted reports whether seq is already durably committed in index's
// LXMF v1 manifest (false if index does not exist).
func (db *DB) IsWALSeqCommitted(index string, seq uint64) bool {
	s, err := db.store(index)
	if err != nil || s == nil {
		return false
	}
	return s.IsWALSeqCommitted(seq)
}

// MaxCommittedWALSeq returns the highest WAL sequence number committed across
// all open indexes, used to initialize monotonic WAL sequences after restart.
func (db *DB) MaxCommittedWALSeq() uint64 {
	var best uint64
	for _, s := range db.all() {
		if seq := s.MaxCommittedWALSeq(); seq > best {
			best = seq
		}
	}
	return best
}

// MinUncommittedWALSeq returns the lowest WAL sequence number currently
// buffered, unwritten, or in-flight in a flush across all open indexes (0 if none).
func (db *DB) MinUncommittedWALSeq() uint64 {
	var best uint64
	for _, s := range db.all() {
		seq := s.MinUncommittedWALSeq()
		if seq > 0 && (best == 0 || seq < best) {
			best = seq
		}
	}
	return best
}

// RecordIngest attributes events refused before admission to an existing
// index. Refusals alone never create an index.
func (db *DB) RecordIngest(index string, totals colstore.IngestTotals) {
	if s, _ := db.store(index); s != nil {
		s.RecordIngest(totals)
	}
}

// Load makes the rows of fill visible together, creating a missing index
// only if the load commits rows. See colstore.Store.Load.
func (db *DB) Load(ctx context.Context, index string, since int64, cores int, fill func(*colstore.Loader) error) error {
	return db.LoadWithStats(ctx, index, since, cores, func(l *colstore.Loader) (colstore.IngestTotals, error) {
		return colstore.IngestTotals{}, fill(l)
	})
}

// LoadWithStats records the input reported by fill on the store that commits
// the load. A concurrent drop can release its name for another store.
func (db *DB) LoadWithStats(ctx context.Context, index string, since int64, cores int, fill func(*colstore.Loader) (colstore.IngestTotals, error)) error {
	return db.LoadWithStatsAndLedger(ctx, index, since, cores, nil, fill)
}

// LoadWithStatsAndLedger is like LoadWithStats, atomically committing entry
// (when non-nil with a non-empty URI) alongside the produced parts in one
// LXMF v1 manifest record.
func (db *DB) LoadWithStatsAndLedger(ctx context.Context, index string, since int64, cores int, entry *manifest.LoadLedgerEntry, fill func(*colstore.Loader) (colstore.IngestTotals, error)) error {
	if err := db.cfg.Store.Admission.Admit(ctx); err != nil {
		return err
	}
	s, retention, err := db.forWrite(ctx, index)
	if err != nil {
		return err
	}
	if since == 0 && retention > 0 {
		since = time.Now().Add(-retention).UnixNano()
	}
	var totals colstore.IngestTotals
	load := func(l *colstore.Loader) error {
		var err error
		totals, err = fill(l)
		return err
	}
	if s != nil {
		if err := s.LoadWithLedger(ctx, since, cores, entry, load); err != nil {
			return err
		}
		s.RecordIngest(totals)
		return nil
	}

	settings := storeSettings(db.cfg.Store)
	var indexID string
	defer func() { db.finishCreate(index, s, settings, indexID) }()
	opts := db.storeOptions(settings)
	hasLedger := entry != nil && entry.URI != ""
	s, settings, indexID, err = db.create(index, settings, func(dir string) (bool, error) {
		opts.Admission = nil // Only the published store contributes committed debt.
		staged, err := colstore.OpenStore(dir, opts)
		if err != nil {
			return false, err
		}
		err = staged.LoadWithLedger(ctx, since, cores, entry, load)
		snap := staged.Table().Snapshot()
		kept := len(snap.Parts()) != 0 || (err == nil && hasLedger)
		snap.Release()

		return kept, errors.Join(err, staged.Close())
	})
	if err == nil && s != nil {
		s.RecordIngest(totals)
	}

	return err
}

// LoadedEntries returns all persisted LoadLedgerEntry records for index, or
// nil when the index does not exist yet.
func (db *DB) LoadedEntries(index string) []manifest.LoadLedgerEntry {
	s, err := db.store(index)
	if err != nil || s == nil {
		return nil
	}
	return s.LoadedEntries()
}

// PruneLoadLedger removes LoadLedgerEntry records older than olderThan from
// index's manifest.
func (db *DB) PruneLoadLedger(index string, olderThan time.Duration) (int, error) {
	s, err := db.store(index)
	if err != nil {
		return 0, err
	}
	if s == nil {
		return 0, nil
	}
	return s.PruneLoadLedger(olderThan)
}

// Dir returns the directory that holds the indexes.
func (db *DB) Dir() string { return db.cfg.Dir }

// WriteHealth reports outstanding write failures and merge backlogs
// across all open indexes without taking snapshots or flushing rows.
func (db *DB) WriteHealth() (failed, behind bool) {
	failed = db.createFailed.Load() != nil
	for _, s := range db.all() {
		failed = failed || s.WriteFailed()
		behind = behind || s.MergesBehind()
	}

	return failed, behind
}

// WriterFenced reports whether the S3 catalog or any open index store has been
// fenced by a higher manifest WriterEpoch.
func (db *DB) WriterFenced() bool {
	if db.cfg.Catalog != nil && db.cfg.Catalog.Fenced() {
		return true
	}
	for _, s := range db.all() {
		if s.Fenced() {
			return true
		}
	}

	return false
}

// ResumeWrites clears full disk errors after a successful write probe.
func (db *DB) ResumeWrites() {
	if err := db.createFailed.Load(); err != nil && colstore.IsDiskFull(*err) {
		db.createFailed.CompareAndSwap(err, nil)
	}
	for _, s := range db.all() {
		s.ResumeMerges()
	}
}

// Sync makes the events appended so far durable.
func (db *DB) Sync() error {
	var errs []error
	for _, s := range db.all() {
		errs = append(errs, s.Sync())
	}

	return errors.Join(errs...)
}

// SyncIndex makes the events appended to index so far durable.
func (db *DB) SyncIndex(index string) error {
	s, err := db.store(index)
	if err != nil || s == nil {
		return err
	}
	return s.Sync()
}

// all returns the stores of the indexes.
func (db *DB) all() []*colstore.Store {
	db.mu.RLock()
	defer db.mu.RUnlock()
	out := make([]*colstore.Store, 0, len(db.stores))
	for _, s := range db.stores {
		out = append(out, s)
	}

	return out
}

// MaxColumns returns the configured per-batch column limit of index, or
// shred.DefaultMaxColumns when the index is not open.
func (db *DB) MaxColumns(index string) int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if s, ok := db.settings[index]; ok {
		return s.EffectiveMaxColumns()
	}
	if db.cfg.Store.MaxColumns > 0 {
		return db.cfg.Store.MaxColumns
	}

	return shred.DefaultMaxColumns
}

// Snapshot returns the events that an index holds now, for the caller to
// release.
func (db *DB) Snapshot(name string) (*colstore.Snapshot, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	s := db.stores[name]
	if db.closed || s == nil {
		return nil, false
	}

	return s.Table().Snapshot(), true
}

// Names lists the indexes in the order of their names.
func (db *DB) Names() []string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	names := make([]string, 0, len(db.stores))
	for name := range db.stores {
		names = append(names, name)
	}
	sort.Strings(names)

	return names
}

// Query runs a plan over the disk parts and buffered rows of its indexes.
func (db *DB) Query(ctx context.Context, plan *ir.Plan, opts Options) (*Result, error) {
	if opts.Workers <= 0 && opts.MaxWorkers <= 0 {
		opts.MaxWorkers = db.QueryWorkersCap()
	}
	sources, err := db.querySourcesAllowed(ctx, plan, opts.DefaultSource, opts.AllowIndex)
	defer sources.release()
	if err != nil {
		return nil, err
	}
	return Run(ctx, plan, sources, opts)
}

// QueryStream runs a plan over the disk parts and buffered rows of its
// indexes, invoking consume incrementally for each produced batch.
func (db *DB) QueryStream(ctx context.Context, plan *ir.Plan, opts Options, consume BatchConsumer) (StreamMeta, error) {
	if opts.Workers <= 0 && opts.MaxWorkers <= 0 {
		opts.MaxWorkers = db.QueryWorkersCap()
	}
	sources, err := db.querySourcesAllowed(ctx, plan, opts.DefaultSource, opts.AllowIndex)
	defer sources.release()
	if err != nil {
		return StreamMeta{}, err
	}
	return Stream(ctx, plan, sources, opts, consume)
}

// QueryStreamParallel runs a plan over the disk parts and buffered rows of its
// indexes, invoking consume concurrently from scan workers with stable workerIDs.
func (db *DB) QueryStreamParallel(ctx context.Context, plan *ir.Plan, opts Options, consume ParallelBatchConsumer) (StreamMeta, error) {
	if opts.Workers <= 0 && opts.MaxWorkers <= 0 {
		opts.MaxWorkers = db.QueryWorkersCap()
	}
	sources, err := db.querySourcesAllowed(ctx, plan, opts.DefaultSource, opts.AllowIndex)
	defer sources.release()
	if err != nil {
		return StreamMeta{}, err
	}
	return StreamParallel(ctx, plan, sources, opts, consume)
}

// queryTables pins one version of each source for every scan of the query,
// including later reads by joins, schema discovery and subqueries.
type queryTables struct {
	parts              map[string]*colstore.Snapshot
	missingCold        map[string][]manifest.PartEntry
	skippedUnavailable map[string]error
	coldDir            string
	names              func() []string
	maxColumns         func(string) int
	external           func(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error)
	sysTables          SystemTablesProvider
}

func (t queryTables) Schema(name string) (ir.Schema, bool) {
	if t.sysTables == nil {
		return ir.Schema{}, false
	}

	return t.sysTables.Schema(name)
}

func (t queryTables) External(ctx context.Context, name string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error) {
	if t.sysTables != nil && strings.HasPrefix(name, "system.") {
		if src, ok, err := t.sysTables.ExternalSource(ctx, name, scan); err != nil || ok {
			return src, ok, err
		}
	}
	if t.external == nil {
		return nil, false, nil
	}

	return t.external(ctx, name, scan, now)
}

func (t queryTables) Names() []string { return t.names() }

func (t queryTables) MaxColumns(name string) int {
	if t.maxColumns != nil {
		return t.maxColumns(name)
	}

	return shred.DefaultMaxColumns
}

func (t queryTables) Snapshot(name string) (*colstore.Snapshot, bool) {
	s := t.parts[name]
	if s == nil {
		return nil, false
	}

	return s.Narrow(colstore.KeyFilter{}), true
}

func (t queryTables) MissingCold(name string) ([]manifest.PartEntry, string) {
	if len(t.missingCold) == 0 {
		return nil, ""
	}
	return t.missingCold[name], t.coldDir
}

func (t queryTables) SkippedUnavailable() map[string]error {
	return t.skippedUnavailable
}

func (t queryTables) IsSkippedUnavailable(name string) bool {
	if len(t.skippedUnavailable) == 0 {
		return false
	}
	_, ok := t.skippedUnavailable[name]
	return ok
}

func (t queryTables) release() {
	for _, s := range t.parts {
		if s != nil {
			s.Release()
		}
	}
}

// Keep the catalog entry live until the snapshot owns its parts. After
// that deletion can unlink them while the query continues reading.
func (db *DB) pinSource(ctx context.Context, name string) (*colstore.Snapshot, []manifest.PartEntry, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, nil, ErrClosed
	}
	s := db.stores[name]
	if s == nil {
		return nil, nil, db.unavailable[name]
	}
	snap, err := s.ReadSnapshot(ctx)
	if err != nil {
		return nil, nil, err
	}
	var missing []manifest.PartEntry
	if s.ColdUnavailable() {
		missing = s.MissingColdParts()
	}
	return snap, missing, nil
}

func (db *DB) querySources(ctx context.Context, plan *ir.Plan, defaultSource string) (queryTables, error) {
	return db.querySourcesAllowed(ctx, plan, defaultSource, nil)
}

func (db *DB) querySourcesAllowed(ctx context.Context, plan *ir.Plan, defaultSource string, allowIndex func(string) bool) (out queryTables, err error) {
	db.mu.RLock()
	extResolver := db.extResolver
	sysTables := db.sysTables
	db.mu.RUnlock()
	tables := queryTables{
		parts:      make(map[string]*colstore.Snapshot),
		coldDir:    db.cfg.ColdLocalDir,
		maxColumns: db.MaxColumns,
		external:   extResolver,
		sysTables:  sysTables,
		names: sync.OnceValue(func() []string {
			p := auth.PrincipalFromContext(ctx)
			var names []string
			if p == nil || p.Allows(auth.ScopeQuery) {
				// Include unavailable indexes so scans either fail (when only
				// unavailable indexes match) or emit an explicit incomplete warning.
				names = db.Names()
				for name := range db.unavailable {
					names = append(names, name)
				}
			}
			if sysTables != nil {
				for _, sysName := range sysTables.TableNames() {
					minScope, ok := sysTables.MinScope(sysName)
					if !ok || minScope == "" {
						minScope = auth.ScopeAdmin
					}
					if p != nil && !p.CanReadSystemTable(sysName, minScope) {
						continue
					}
					names = append(names, sysName)
				}
			}
			if allowIndex == nil {
				return names
			}
			filtered := names[:0]
			for _, name := range names {
				if auth.IsSystemIndex(name) || allowIndex(name) {
					filtered = append(filtered, name)
				}
			}
			return filtered
		}),
	}
	// A panic while pinning a later source leaves no caller to release
	// the snapshots already pinned.
	defer func() {
		if out.parts == nil {
			tables.release()
		}
	}()
	var pinErr error
	pin := func(sources []ir.Source) {
		names, _ := sourceNames(sources, defaultSource, tables.Names)
		var unavail []string
		available := 0
		for _, name := range names {
			if pinErr = ctx.Err(); pinErr != nil {
				return
			}
			if _, isUnavail := db.unavailable[name]; isUnavail {
				unavail = append(unavail, name)
				continue
			}
			if isExternalURISource(name) {
				available++
				continue
			}
			if snap, seen := tables.parts[name]; seen {
				if snap != nil {
					available++
				}
				continue
			}
			if sysTables != nil && strings.HasPrefix(name, "system.") {
				var sysSnap *colstore.Snapshot
				var hasSysSnap bool
				sysSnap, hasSysSnap, pinErr = sysTables.Snapshot(ctx, name)
				if pinErr != nil {
					return
				}
				if hasSysSnap {
					tables.parts[name] = sysSnap
					if sysSnap != nil {
						available++
					}
					continue
				}
				if _, hasSysSchema := sysTables.Schema(name); hasSysSchema {
					available++
					continue
				}
			}
			var snap *colstore.Snapshot
			var missing []manifest.PartEntry
			snap, missing, pinErr = db.pinSource(ctx, name)
			if pinErr != nil {
				return
			}
			tables.parts[name] = snap
			if snap != nil {
				available++
			}
			if len(missing) > 0 {
				if tables.missingCold == nil {
					tables.missingCold = make(map[string][]manifest.PartEntry)
				}
				tables.missingCold[name] = missing
			}
		}
		if len(unavail) > 0 {
			if available == 0 {
				// Every resolved index for this scan is unavailable: fail the query.
				sort.Strings(unavail)
				pinErr = db.unavailable[unavail[0]]
				return
			}
			// Multi-index scan with at least one healthy index: run on the healthy
			// indexes and warn in meta.warnings about each skipped unavailable index.
			if tables.skippedUnavailable == nil {
				tables.skippedUnavailable = make(map[string]error, len(unavail))
			}
			for _, name := range unavail {
				tables.skippedUnavailable[name] = db.unavailable[name]
			}
		}
	}
	ir.WalkPlan(plan.Root, func(n ir.Node) bool {
		if pinErr != nil {
			return false
		}
		switch x := n.(type) {
		case *ir.Scan:
			if x.TableFunc == nil {
				pin(x.Sources)
			}
		case *ir.SourceSchema:
			pin([]ir.Source{x.Source})
		}

		return true
	})

	return tables, pinErr
}

// IndexStats describes what an index holds.
type IndexStats struct {
	// FoldedIntoTime lists the paths whose non-null timestamps all
	// equal their event time truncated to one common unit per path.
	FoldedIntoTime []string
	// Retention is the effective age limit, zero if disabled.
	Retention      time.Duration
	Name           string
	Rows           uint64
	Bytes          int64
	LocalHotBytes  int64
	LocalColdBytes int64
	S3Bytes        int64
	// BufferedBytes counts input bytes waiting for a committed flush.
	BufferedBytes int64
	Removed       colstore.RemovalTotals
	Ingested      colstore.IngestTotals
	// FilterBytes is the part of Bytes that the token filters take, and
	// NgramBytes is the payload portion spent on per-block n-gram filters.
	FilterBytes int64
	NgramBytes  int64
	Parts       int
	// First and Last are the times of the earliest and the latest event;
	// both are zero for an index without events.
	First, Last time.Time
	// Merges is the number of merges under way and RunsToMerge the number
	// of sorted runs still to be merged; the index is quiet when both are
	// zero.
	Merges, RunsToMerge int
	// Writes tells, by tier, what the parts written since the index was
	// opened held.
	Writes   []colstore.TierWrites
	Settings Settings
}

// IndexMetrics holds lock-free O(1) aggregate metrics for one index,
// dedicated to Prometheus /metrics scrapes without O(parts) work or lock contention.
type IndexMetrics struct {
	Name string
	colstore.StoreMetrics
}

// BufferedBytes counts accepted input awaiting a committed flush across
// all indexes, including those with no disk parts, without locking shards.
func (db *DB) BufferedBytes() int64 {
	var total int64
	for _, s := range db.all() {
		total += s.UncommittedBytes()
	}
	return total
}

// LargestIndexMetrics returns lock-free O(1) aggregate metrics for up to limit
// indexes ordered by committed bytes descending (ties broken by name ascending)
// and reports how many indexes were omitted.
func (db *DB) LargestIndexMetrics(limit int) ([]IndexMetrics, int) {
	type namedStore struct {
		name  string
		store *colstore.Store
	}
	db.mu.RLock()
	if db.closed || len(db.stores) == 0 {
		db.mu.RUnlock()
		return nil, 0
	}
	total := len(db.stores)
	if limit <= 0 {
		db.mu.RUnlock()
		return nil, total
	}
	items := make([]namedStore, 0, total)
	for name, s := range db.stores {
		items = append(items, namedStore{name: name, store: s})
	}
	db.mu.RUnlock()

	metrics := make([]IndexMetrics, len(items))
	for i, it := range items {
		metrics[i] = IndexMetrics{
			Name:         it.name,
			StoreMetrics: it.store.MetricsSnapshot(),
		}
	}
	if len(metrics) <= limit {
		sort.Slice(metrics, func(i, j int) bool { return metrics[i].Name < metrics[j].Name })
		return metrics, 0
	}
	sort.Slice(metrics, func(i, j int) bool {
		if metrics[i].Bytes != metrics[j].Bytes {
			return metrics[i].Bytes > metrics[j].Bytes
		}
		return metrics[i].Name < metrics[j].Name
	})
	return metrics[:limit], len(metrics) - limit
}

// LargestIndexes describes up to limit indexes by committed bytes and
// reports how many were omitted. Equal sizes favor earlier names.
func (db *DB) LargestIndexes(limit int) ([]IndexStats, int) {
	names := db.Names()
	if limit <= 0 {
		return nil, len(names)
	}
	if len(names) <= limit {
		return db.stats(names), 0
	}
	// Rank by part size before computing merge plans and tier statistics.
	sizes := make(map[string]int64, len(names))
	for _, name := range names {
		if s, _ := db.store(name); s != nil {
			_, sizes[name] = partsAndBytes(s)
		}
	}
	sort.SliceStable(names, func(i, j int) bool { return sizes[names[i]] > sizes[names[j]] })
	return db.stats(names[:limit]), len(names) - limit
}

// Stats describes every index, in the order of their names.
func (db *DB) Stats() []IndexStats { return db.stats(db.Names()) }

func (db *DB) stats(names []string) []IndexStats {
	out := make([]IndexStats, 0, len(names))
	for _, name := range names {
		if st, ok := db.Index(name); ok {
			out = append(out, st)
		}
	}

	return out
}

// Index describes an index; it reports false when there is no such index.
func (db *DB) Index(name string) (IndexStats, bool) {
	db.mu.RLock()
	s, settings := db.stores[name], db.settings[name]
	if db.closed || s == nil {
		db.mu.RUnlock()
		return IndexStats{}, false
	}
	snap, buffered, folded := s.IndexSnapshot()
	db.mu.RUnlock()
	defer snap.Release()
	st := IndexStats{Name: name, FoldedIntoTime: folded, Rows: buffered.Rows, BufferedBytes: buffered.Bytes, Settings: settings.clone(),
		Retention: settings.EffectiveRetention(db.cfg.Retention)}
	st.Merges, st.RunsToMerge = s.MergeState()
	st.Writes = s.Writes()
	st.Removed = s.Removed()
	st.Ingested = s.Ingested()
	first, last := buffered.First, buffered.Last
	for _, h := range snap.Parts() {
		lo, hi := h.MetaTimeBounds()
		if st.Rows == 0 || lo < first {
			first = lo
		}
		if st.Rows == 0 || hi > last {
			last = hi
		}
		st.Rows += h.MetaRows()
		sz := int64(h.MetaSize())
		st.Bytes += sz
		switch h.Entry.Location {
		case manifest.LocationLocalCold:
			st.LocalColdBytes += sz
		case manifest.LocationS3:
			st.S3Bytes += sz
		default:
			st.LocalHotBytes += sz
		}
		if h.Entry.Location != manifest.LocationS3 {
			if p, lease, err := h.Pin(context.Background()); err == nil && p != nil {
				st.FilterBytes += p.FilterBytes()
				st.NgramBytes += p.NgramBytes()
				lease.Release()
			}
		} else if p, lease, ok := h.TryPin(); ok {
			st.FilterBytes += p.FilterBytes()
			st.NgramBytes += p.NgramBytes()
			lease.Release()
		}
		st.Parts++
	}
	if st.Rows != 0 {
		st.First, st.Last = time.Unix(0, first).UTC(), time.Unix(0, last).UTC()
	}

	return st, true
}

// IndexUsage tells where the bytes of an index go.
type IndexUsage struct {
	part.Usage
	// Tiers holds by merge tier the parts, rows and bytes; tier 0 holds the
	// runs as flushed.
	Tiers map[int]*TierUsage
}

// TierUsage sums the parts of one merge tier.
type TierUsage struct {
	Parts int
	Rows  uint64
	Bytes int64
}

// Usage tells where the bytes of the parts of an index go, see
// part.Part.AddUsage for sections; ok is false when there is no such index.
func (db *DB) Usage(index string, sections func(path string) bool) (u IndexUsage, ok bool, err error) {
	snap, ok := db.Snapshot(index)
	if !ok {
		return u, false, nil
	}
	defer snap.Release()
	u.Tiers = map[int]*TierUsage{}
	for _, h := range snap.Parts() {
		p, lease, err := h.Pin(context.Background())
		if err != nil {
			return u, true, fmt.Errorf("columnar: index %s: %w", index, err)
		}
		aerr := p.AddUsage(&u.Usage, sections)
		rows := p.Rows
		size := int64(p.Size())
		lease.Release()
		if aerr != nil {
			return u, true, fmt.Errorf("columnar: index %s: %w", index, aerr)
		}
		t := u.Tiers[h.Tier]
		if t == nil {
			t = &TierUsage{}
			u.Tiers[h.Tier] = t
		}
		t.Parts++
		t.Rows += rows
		t.Bytes += size
	}

	return u, true, nil
}

// PartsDiag returns diagnostic metadata for active and retired parts of index
// without opening cold S3 objects. ok is false when there is no such index.
func (db *DB) PartsDiag(index string, wantActive, wantInactive, wantFilters, wantCreatedAt bool) ([]colstore.PartDiag, bool) {
	db.mu.RLock()
	store := db.stores[index]
	db.mu.RUnlock()
	if store == nil {
		return nil, false
	}

	return store.PartsDiag(wantActive, wantInactive, wantFilters, wantCreatedAt), true
}

// OpenPartsUsage accumulates footer and directory column usage across currently
// open in-memory/local parts of index without issuing S3 GETs on unopened cold
// remote handles.
func (db *DB) OpenPartsUsage(index string) (u part.Usage, settings Settings, ok bool, err error) {
	db.mu.RLock()
	store := db.stores[index]
	st := db.settings[index].clone()
	db.mu.RUnlock()
	if store == nil {
		return u, Settings{}, false, nil
	}
	snap := store.Table().Snapshot()
	defer snap.Release()
	for _, h := range snap.Parts() {
		var p *part.Part
		var lease colstore.PartLease
		if h.Entry.Location != manifest.LocationS3 {
			var oerr error
			p, lease, oerr = h.Pin(context.Background())
			if oerr != nil {
				return u, st, true, fmt.Errorf("columnar: index %s: %w", index, oerr)
			}
		} else {
			var ok bool
			p, lease, ok = h.TryPin()
			if !ok {
				continue
			}
		}
		aerr := p.AddUsage(&u, nil)
		lease.Release()
		if aerr != nil {
			return u, st, true, fmt.Errorf("columnar: index %s: %w", index, aerr)
		}
	}

	return u, st, true, nil
}

// Compaction describes what Compact did to an index.
type Compaction struct {
	PartsBefore, Parts int
	BytesBefore, Bytes int64
	Took               time.Duration
}

// Compact makes the events appended to an index durable and merges each of
// its partitions into one sorted run, and returns once that is done; it
// reports false when there is no such index.
func (db *DB) Compact(index string) (Compaction, bool, error) {
	s, err := db.store(index)
	if err != nil || s == nil {
		return Compaction{}, false, err
	}
	begin := time.Now()
	if err := s.Sync(); err != nil {
		return Compaction{}, true, err
	}
	var c Compaction
	c.PartsBefore, c.BytesBefore = partsAndBytes(s)
	if err := s.Compact(); err != nil {
		return Compaction{}, true, err
	}
	c.Parts, c.Bytes = partsAndBytes(s)
	c.Took = time.Since(begin)

	return c, true, nil
}

func partsAndBytes(s *colstore.Store) (parts int, bytes int64) {
	sum := s.Table().Summary()
	return sum.Parts, sum.Bytes
}

// ExplainColumn tells, for the string column of path, what an even sample
// of at most blocks blocks of an index takes in every form the writer has
// and why the writer chose as it did, see part.Part.ExplainColumn; ok is
// false when there is no such index.
func (db *DB) ExplainColumn(index, path string, blocks int) (e part.ColumnExplain, ok bool, err error) {
	snap, ok := db.Snapshot(index)
	if !ok {
		return e, false, nil
	}
	defer snap.Release()
	total := 0
	for _, h := range snap.Parts() {
		p, lease, perr := h.Pin(context.Background())
		if perr != nil {
			return e, true, fmt.Errorf("columnar: index %s: %w", index, perr)
		}
		total += p.NumBlocks()
		lease.Release()
	}
	every := max((total+blocks-1)/max(blocks, 1), 1)
	seen := 0
	pick := func() bool {
		seen++

		return (seen-1)%every == 0
	}
	e.Path = path
	for _, h := range snap.Parts() {
		p, lease, perr := h.Pin(context.Background())
		if perr != nil {
			return e, true, fmt.Errorf("columnar: index %s: %w", index, perr)
		}
		xerr := p.ExplainColumn(&e, pick)
		lease.Release()
		if xerr != nil {
			return e, true, fmt.Errorf("columnar: index %s: %w", index, xerr)
		}
	}

	return e, true, nil
}

// DropBefore removes from every index the partitions that end at or before
// t and returns the number of events removed. Indexes that are not
// partitioned by time keep everything.
func (db *DB) DropBefore(t time.Time) (uint64, error) {
	var rows uint64
	var errs []error
	for _, s := range db.all() {
		n, err := s.DropBefore(t.UnixNano())
		rows += n
		errs = append(errs, err)
	}

	return rows, errors.Join(errs...)
}

// Drop removes an index and its events; it reports whether there was one.
func (db *DB) Drop(index string) (bool, error) {
	_, found, err := db.DeleteIndex(index)
	return found, err
}

// Close makes the appended events durable and closes every index.
func (db *DB) Close() error {
	db.closeMu.Lock()
	defer db.closeMu.Unlock()

	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	db.cfg.Store.Admission.Close()
	// No more names can be reserved. Let the first writes publish their
	// stores before closing them or removing the temporary directory.
	for len(db.creating) > 0 {
		var ready chan struct{}
		for _, ch := range db.creating {
			ready = ch
			break
		}
		db.mu.Unlock()
		<-ready
		db.mu.Lock()
	}
	// Release db.mu before closing stores so in-flight merge workers
	// calling mergeBusy -> all() cannot deadlock waiting for db.mu.
	stores := db.stores
	db.stores, db.settings = nil, nil
	db.mu.Unlock()

	var errs []error
	for name, s := range stores {
		if err := s.Close(); err != nil {
			errs = append(errs, fmt.Errorf("columnar: index %s: %w", name, err))
		}
	}
	if db.temporary {
		errs = append(errs, os.RemoveAll(db.cfg.Dir))
	}

	return errors.Join(errs...)
}
