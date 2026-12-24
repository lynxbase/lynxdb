// Package lakeexec implements three-tier sidecar-accelerated query execution
// over external S3 Apache Parquet and Apache Iceberg lakes without rehydrating
// raw data into LynxDB .part files:
//
//   - Tier 0: zero-Parquet-GET metadata counts (Counts, TimeCounts, WORD_DIRS,
//     with Iceberg positional/Puffin deletion-vector subtraction and equality-
//     delete safety guards).
//   - Tier 1: striped filter pruning, exact WORD_LISTS row-ID narrowing,
//     two-stage late materialization over parquetpage.Reader, and Slim Teddy
//     SIMD verification.
//   - Tier 2: automatic per-file hybrid fallback to direct raw Parquet scanning
//     on missing sidecars, ETag/size drift, or .lxidx CRC32C mismatches.
package lakeexec

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// BlockBatch is one decoded virtual-block batch delivered to pkg/colstore/exec.
type BlockBatch struct {
	Rows    int
	Times   []int64
	Columns map[string]*vec.Column
	Tier    uint8 // 0, 1, or 2
}

// BlockStream is the unified contract implemented by IndexedSplit (Tier 0/1)
// and RawParquetSplit (Tier 2).
type BlockStream interface {
	Next(ctx context.Context, dst *BlockBatch) (bool, error)
	Close() error
}

// Default timestamp column candidate names matching pkg/lake/indexer.
var defaultTimeFields = []string{
	"_time",
	"Timestamp",
	"timestamp",
	"time",
	"TimeUnixNano",
	"observed_time_unix_nano",
	"eventTime",
}

// Telemetry label constants matching the Prometheus metric schema.
const (
	tierLabel0 = "0"
	tierLabel1 = "1"
	tierLabel2 = "2"

	kindManifest    = "manifest"
	kindHotcache    = "hotcache"
	kindFilter      = "filter"
	kindWordDir     = "worddir"
	kindWordLists   = "wordlists"
	kindParquetDict = "parquet_dict"
	kindParquetPage = "parquet_page"
	kindRawParquet  = "raw_parquet"

	fallbackReasonMissing   = "missing"
	fallbackReasonETagDrift = "etag_drift"
	fallbackReasonCorrupt   = "corrupt"
)

// Metrics holds the Prometheus counters exported by lakeexec.
type Metrics struct {
	S3GetTotal           *prometheus.CounterVec
	S3BytesTotal         *prometheus.CounterVec
	TierBlocksTotal      *prometheus.CounterVec
	SidecarFallbackTotal *prometheus.CounterVec
}

// NewMetrics allocates a fresh Metrics set and registers it with reg (if non-nil).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		S3GetTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_lake_s3_get_total",
			Help: "Total S3 GET requests issued by lake query execution by tier and read kind.",
		}, []string{"tier", "kind"}),
		S3BytesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_lake_s3_bytes_total",
			Help: "Total S3 bytes fetched by lake query execution by tier and read kind.",
		}, []string{"tier", "kind"}),
		TierBlocksTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_lake_tier_blocks_total",
			Help: "Total virtual blocks processed per execution tier (0, 1, or 2).",
		}, []string{"tier"}),
		SidecarFallbackTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "lynxdb_lake_sidecar_fallback_total",
			Help: "Total per-file sidecar fallbacks to raw Parquet scanning by reason.",
		}, []string{"reason"}),
	}
	if reg != nil {
		reg.MustRegister(
			m.S3GetTotal,
			m.S3BytesTotal,
			m.TierBlocksTotal,
			m.SidecarFallbackTotal,
		)
	}

	return m
}

var (
	defaultMetricsOnce sync.Once
	defaultMetricsInst *Metrics
)

// DefaultMetrics returns the process-global Prometheus metrics registered with
// prometheus.DefaultRegisterer.
func DefaultMetrics() *Metrics {
	defaultMetricsOnce.Do(func() {
		m := NewMetrics(nil)
		// Register defensively so duplicate test registries never panic.
		for _, c := range []prometheus.Collector{
			m.S3GetTotal,
			m.S3BytesTotal,
			m.TierBlocksTotal,
			m.SidecarFallbackTotal,
		} {
			if err := prometheus.DefaultRegisterer.Register(c); err != nil {
				var already prometheus.AlreadyRegisteredError
				if !errors.As(err, &already) {
					panic(err)
				}
			}
		}
		defaultMetricsInst = m
	})

	return defaultMetricsInst
}

// QueryTelemetry captures per-query S3 GET, byte, block-tier, and fallback
// counters for CLI analysis, benchmarks, and differential verification.
type QueryTelemetry struct {
	S3Gets             atomic.Int64
	S3Bytes            atomic.Int64
	ParquetGets        atomic.Int64
	ParquetBytes       atomic.Int64
	SidecarGets        atomic.Int64
	SidecarBytes       atomic.Int64
	ManifestGets       atomic.Int64
	ManifestBytes      atomic.Int64
	Tier0Blocks        atomic.Int64
	Tier1Blocks        atomic.Int64
	Tier2Blocks        atomic.Int64
	FallbackMissing    atomic.Int64
	FallbackETagDrift  atomic.Int64
	FallbackCorrupt    atomic.Int64
	Stage1PagesDecoded atomic.Int64
	Stage2PagesDecoded atomic.Int64
}

// LakeSource plugs external S3 Parquet and Apache Iceberg lakes into
// pkg/colstore/exec without modifying the local *colstore.Snapshot fast path.
type LakeSource struct {
	Catalog           catalog.Catalog
	Registry          indexer.SidecarRegistry
	SourceStore       objstore.Store
	IndexStore        objstore.Store // defaults to SourceStore when nil
	TableURI          string
	SnapshotID        int64
	L1Cache           *cache.L1Cache
	L2Cache           *cache.NVMeCache
	SourceKey         func(uri string) string
	IndexKey          func(uri string) string
	StripSourcePrefix string
	StripIndexPrefix  string
	DisableSidecars   bool
	BinaryAsString    bool
	TimeFields        []string
	CoalesceGap       int64
	MaxRangeBytes     int64
	Budget            *mem.Budget
	RetryMaxAttempts  int
	RetryBaseBackoff  time.Duration
	RetryMaxBackoff   time.Duration

	// OnCorruptSidecar is an optional hook invoked when an .lxidx sidecar fails
	// CRC32C/integrity validation and falls back to Tier 2, allowing callers to
	// schedule asynchronous re-indexing.
	OnCorruptSidecar func(file catalog.LakeFile, ref indexer.SidecarRef, err error)

	// Metrics overrides the default global Prometheus registry counters.
	Metrics *Metrics

	// Telemetry receives per-query S3 and tier counters when non-nil.
	Telemetry *QueryTelemetry

	// Cached file list for repeated LakeColumns + OpenStream/RunParallel calls
	// during a single exec.RunLake invocation.
	filesMu     sync.Mutex
	cachedFiles []catalog.LakeFile
	cachedCols  []string
}

var (
	_ exec.LakeSource         = (*LakeSource)(nil)
	_ exec.LakeSchemaProvider = (*LakeSource)(nil)
	_ exec.LakeParallelSource = (*LakeSource)(nil)
)

// Run executes plan over s using exec.RunLake.
func (s *LakeSource) Run(ctx context.Context, plan exec.Node, opts exec.Options) (*exec.Result, error) {
	return exec.RunLake(ctx, s, plan, opts)
}

func (s *LakeSource) metrics() *Metrics {
	if s.Metrics != nil {
		return s.Metrics
	}

	return DefaultMetrics()
}

func (s *LakeSource) indexStore() objstore.Store {
	if s.IndexStore != nil {
		return s.IndexStore
	}

	return s.SourceStore
}

func (s *LakeSource) timeFields() []string {
	if len(s.TimeFields) > 0 {
		return s.TimeFields
	}

	return defaultTimeFields
}

func (s *LakeSource) coalesceGap() int64 {
	if s.CoalesceGap > 0 {
		return s.CoalesceGap
	}

	return parquetpage.DefaultCoalesceGap
}

func (s *LakeSource) maxRangeBytes() int64 {
	if s.MaxRangeBytes > 0 {
		return s.MaxRangeBytes
	}

	return parquetpage.DefaultMaxRangeBytes
}

func (s *LakeSource) recordTierBlocks(tier uint8, n int64) {
	if n <= 0 {
		return
	}
	m := s.metrics()
	switch tier {
	case 0:
		m.TierBlocksTotal.WithLabelValues(tierLabel0).Add(float64(n))
		if s.Telemetry != nil {
			s.Telemetry.Tier0Blocks.Add(n)
		}
	case 1:
		m.TierBlocksTotal.WithLabelValues(tierLabel1).Add(float64(n))
		if s.Telemetry != nil {
			s.Telemetry.Tier1Blocks.Add(n)
		}
	default:
		m.TierBlocksTotal.WithLabelValues(tierLabel2).Add(float64(n))
		if s.Telemetry != nil {
			s.Telemetry.Tier2Blocks.Add(n)
		}
	}
}

func (s *LakeSource) recordFallback(reason string) {
	s.metrics().SidecarFallbackTotal.WithLabelValues(reason).Inc()
	if s.Telemetry == nil {
		return
	}
	switch reason {
	case fallbackReasonMissing:
		s.Telemetry.FallbackMissing.Add(1)
	case fallbackReasonETagDrift:
		s.Telemetry.FallbackETagDrift.Add(1)
	case fallbackReasonCorrupt:
		s.Telemetry.FallbackCorrupt.Add(1)
	}
}

func (s *LakeSource) resolveFiles(ctx context.Context) ([]catalog.LakeFile, error) {
	s.filesMu.Lock()
	if s.cachedFiles != nil {
		files := s.cachedFiles
		s.filesMu.Unlock()

		return files, nil
	}
	s.filesMu.Unlock()

	if s.Catalog == nil {
		return nil, fmt.Errorf("lakeexec: LakeSource requires a non-nil Catalog")
	}
	files, err := catalog.ResolveSnapshot(ctx, s.Catalog, s.TableURI, s.SnapshotID)
	if err != nil {
		return nil, err
	}

	s.filesMu.Lock()
	s.cachedFiles = files
	s.filesMu.Unlock()

	return files, nil
}

// ResetCache clears cached snapshot file and schema metadata on s so subsequent
// queries re-discover files from Catalog.
func (s *LakeSource) ResetCache() {
	s.filesMu.Lock()
	s.cachedFiles = nil
	s.cachedCols = nil
	s.filesMu.Unlock()
}

// LakeColumns returns the sorted union of logical column names across the lake
// for Project.Rest expansion.
func (s *LakeSource) LakeColumns(ctx context.Context) ([]string, error) {
	s.filesMu.Lock()
	if s.cachedCols != nil {
		cols := s.cachedCols
		s.filesMu.Unlock()

		return cols, nil
	}
	s.filesMu.Unlock()

	files, err := s.resolveFiles(ctx)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, nil
	}

	colSet := make(map[string]struct{}, 32)
	colSet[part.TimePath] = struct{}{}

	// Collect partition keys and Iceberg evolved schema names first.
	for _, f := range files {
		for k := range f.PartitionValues {
			colSet[k] = struct{}{}
		}
		for name := range f.FieldIDByName {
			colSet[name] = struct{}{}
		}
	}

	// If no Iceberg schema map was provided, inspect the first file (via sidecar
	// Hotcache if indexed, or Parquet footer otherwise) to discover columns.
	if len(colSet) <= 1 {
		f := files[0]
		if !s.DisableSidecars && s.Registry != nil {
			refs, lerr := s.Registry.Lookup(withIOKind(ctx, tierLabel0, kindManifest), []indexer.Task{{
				SourceURI:  f.URI,
				SourceSize: f.Size,
				SourceETag: f.ETag,
			}})
			if lerr == nil {
				if ref, ok := refs[f.URI]; ok {
					ix, src, oerr := s.openSidecar(withIOKind(ctx, tierLabel1, kindHotcache), f, ref, s.Budget)
					if oerr == nil {
						for i := range ix.NumColumns() {
							if p := ix.Column(i).Path; p != "" {
								colSet[p] = struct{}{}
							}
						}
						_ = ix.Close()
						_ = src.Close()
					}
				}
			}
		}
		if len(colSet) <= 1 && s.SourceStore != nil {
			src := s.openParquetPartSource(f, tierLabel2, kindRawParquet)
			_, schema, perr := readParquetFooterFromSource(ctx, src, 0, 0, s.BinaryAsString)
			_ = src.Close()
			if perr == nil && schema != nil {
				for _, node := range schema.Sources() {
					if node.Path != "" {
						colSet[node.Path] = struct{}{}
					}
				}
			}
		}
	}

	cols := make([]string, 0, len(colSet))
	for k := range colSet {
		cols = append(cols, k)
	}
	slices.SortFunc(cols, cmp.Compare)

	s.filesMu.Lock()
	s.cachedCols = cols
	s.filesMu.Unlock()

	return cols, nil
}

func (s *LakeSource) resolveSourceKey(uri string) string {
	return resolveObjKey(uri, s.SourceKey, s.StripSourcePrefix)
}

func (s *LakeSource) resolveIndexKey(uri string) string {
	return resolveObjKey(uri, s.IndexKey, s.StripIndexPrefix)
}

func resolveObjKey(rawURI string, fn func(string) string, stripPrefix string) string {
	canon := indexer.CanonicalURI(rawURI)
	if fn != nil {
		return fn(canon)
	}
	key := canon
	if strings.HasPrefix(key, "s3://") {
		rest := key[len("s3://"):]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			key = rest[slash+1:]
		} else {
			key = ""
		}
	}
	key = strings.TrimPrefix(key, "/")
	if stripPrefix != "" {
		pfx := strings.TrimPrefix(strings.TrimSpace(stripPrefix), "/")
		if pfx != "" && !strings.HasSuffix(pfx, "/") {
			pfx += "/"
		}
		key = strings.TrimPrefix(key, pfx)
	}

	return key
}

// ioKindCtxKey attaches (tier, kind) telemetry labels to ctx for taggedStore.
type ioKindCtxKey struct{}

type ioKindTag struct {
	tier string
	kind string
}

func withIOKind(ctx context.Context, tier, kind string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}

	return context.WithValue(ctx, ioKindCtxKey{}, ioKindTag{tier: tier, kind: kind})
}

func ioKindFromCtx(ctx context.Context, defTier, defKind string) (string, string) {
	if ctx != nil {
		if tag, ok := ctx.Value(ioKindCtxKey{}).(ioKindTag); ok {
			return tag.tier, tag.kind
		}
	}

	return defTier, defKind
}

// taggedStore wraps an objstore.Store with Prometheus + QueryTelemetry
// accounting and exponential-backoff retries on transient S3 503 SlowDown /
// unavailable errors.
type taggedStore struct {
	inner       objstore.Store
	metrics     *Metrics
	tel         *QueryTelemetry
	defaultTier string
	defaultKind string
	maxAttempts int
	baseBackoff time.Duration
	maxBackoff  time.Duration
}

var (
	_ objstore.Store        = (*taggedStore)(nil)
	_ objstore.ObjectGetter = (*taggedStore)(nil)
)

func (s *LakeSource) wrapStore(inner objstore.Store, defTier, defKind string) *taggedStore {
	attempts := s.RetryMaxAttempts
	if attempts <= 0 {
		attempts = 6
	}
	base := s.RetryBaseBackoff
	if base <= 0 {
		base = 10 * time.Millisecond
	}
	maxB := s.RetryMaxBackoff
	if maxB <= 0 {
		maxB = 500 * time.Millisecond
	}

	return &taggedStore{
		inner:       inner,
		metrics:     s.metrics(),
		tel:         s.Telemetry,
		defaultTier: defTier,
		defaultKind: defKind,
		maxAttempts: attempts,
		baseBackoff: base,
		maxBackoff:  maxB,
	}
}

func (t *taggedStore) recordGet(ctx context.Context, nBytes int64) {
	tier, kind := ioKindFromCtx(ctx, t.defaultTier, t.defaultKind)
	t.metrics.S3GetTotal.WithLabelValues(tier, kind).Inc()
	if nBytes > 0 {
		t.metrics.S3BytesTotal.WithLabelValues(tier, kind).Add(float64(nBytes))
	}
	if t.tel == nil {
		return
	}
	t.tel.S3Gets.Add(1)
	if nBytes > 0 {
		t.tel.S3Bytes.Add(nBytes)
	}
	switch kind {
	case kindParquetDict, kindParquetPage, kindRawParquet:
		t.tel.ParquetGets.Add(1)
		if nBytes > 0 {
			t.tel.ParquetBytes.Add(nBytes)
		}
	case kindManifest:
		t.tel.ManifestGets.Add(1)
		if nBytes > 0 {
			t.tel.ManifestBytes.Add(nBytes)
		}
	default:
		t.tel.SidecarGets.Add(1)
		if nBytes > 0 {
			t.tel.SidecarBytes.Add(nBytes)
		}
	}
}

func (t *taggedStore) retry(ctx context.Context, op func() error) error {
	var lastErr error
	for attempt := range t.maxAttempts {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op()
		if err == nil {
			return nil
		}
		lastErr = err
		if !isRetryableS3Err(err) || attempt == t.maxAttempts-1 {
			return err
		}
		capDur := min(t.baseBackoff<<min(attempt, 16), t.maxBackoff)
		delay := time.Duration(mrand.Int64N(int64(capDur) + 1))
		if delay > 0 {
			tm := time.NewTimer(delay)
			select {
			case <-tm.C:
			case <-ctx.Done():
				tm.Stop()

				return ctx.Err()
			}
		}
	}

	return lastErr
}

func isRetryableS3Err(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, objstore.ErrNotFound) ||
		errors.Is(err, objstore.ErrPreconditionFailed) ||
		errors.Is(err, objstore.ErrAccessDenied) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return false
	}

	return errors.Is(err, objstore.ErrThrottled) ||
		errors.Is(err, objstore.ErrUnavailable) ||
		objstore.IsUnavailable(err)
}

func (t *taggedStore) Get(ctx context.Context, key string, opts objstore.GetOptions) ([]byte, objstore.ObjectMeta, error) {
	var data []byte
	var meta objstore.ObjectMeta
	err := t.retry(ctx, func() error {
		var e error
		data, meta, e = objstore.GetObject(ctx, t.inner, key, opts)

		return e
	})
	if err == nil {
		t.recordGet(ctx, int64(len(data)))
	}

	return data, meta, err
}

func (t *taggedStore) GetRange(ctx context.Context, key string, r objstore.ByteRange, dst []byte, opts objstore.GetOptions) (int, error) {
	var n int
	err := t.retry(ctx, func() error {
		var e error
		n, e = t.inner.GetRange(ctx, key, r, dst, opts)

		return e
	})
	if err == nil {
		t.recordGet(ctx, int64(n))
	}

	return n, err
}

func (t *taggedStore) GetRangesCoalesced(ctx context.Context, key string, ranges []objstore.ByteRange, opts objstore.GetOptions, onRange func(idx int, data []byte) error) error {
	var bytesRead int64
	err := t.retry(ctx, func() error {
		bytesRead = 0

		return t.inner.GetRangesCoalesced(ctx, key, ranges, opts, func(idx int, data []byte) error {
			bytesRead += int64(len(data))

			return onRange(idx, data)
		})
	})
	if err == nil && len(ranges) > 0 {
		// Each coalesced batch corresponds to at least 1 logical GET.
		t.recordGet(ctx, bytesRead)
	}

	return err
}

func (t *taggedStore) Put(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	return t.inner.Put(ctx, key, body, opts)
}

func (t *taggedStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	return t.inner.PutIfNoneMatch(ctx, key, body, opts)
}

func (t *taggedStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts objstore.PutOptions) (objstore.ObjectMeta, error) {
	return t.inner.PutIfMatch(ctx, key, etag, body, opts)
}

func (t *taggedStore) Head(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	var meta objstore.ObjectMeta
	err := t.retry(ctx, func() error {
		var e error
		meta, e = t.inner.Head(ctx, key)

		return e
	})

	return meta, err
}

func (t *taggedStore) List(ctx context.Context, prefix string, fn func(objstore.ObjectMeta) error) error {
	return t.inner.List(ctx, prefix, fn)
}

func (t *taggedStore) Delete(ctx context.Context, key string) error {
	return t.inner.Delete(ctx, key)
}

func (t *taggedStore) Close() error { return nil }

func (s *LakeSource) openParquetPartSource(file catalog.LakeFile, defTier, defKind string) *cache.TieredReader {
	key := s.resolveSourceKey(file.URI)
	ts := s.wrapStore(s.SourceStore, defTier, defKind)
	tr := cache.NewTieredReader(ts, s.L1Cache, s.L2Cache, objstore.ObjectMeta{
		Key:  key,
		Size: file.Size,
		ETag: objstore.NormalizeETag(file.ETag),
	})
	tr.SetIOPolicy(part.IOPolicy{
		CoalesceGap:       s.coalesceGap(),
		MinReadSize:       16 << 10,
		MaxReadSize:       s.maxRangeBytes(),
		PrefetchGroups:    4,
		WholeDictRatio:    0.40,
		DictMacroPageSize: 256 << 10,
		SkipHeaderCheck:   true,
	})

	return tr
}

func (s *LakeSource) openSidecarPartSource(ref indexer.SidecarRef, defTier, defKind string) *cache.TieredReader {
	key := s.resolveIndexKey(ref.SidecarURI)
	ts := s.wrapStore(s.indexStore(), defTier, defKind)
	// SidecarRef.SourceETag is the Parquet source object's ETag, not the
	// .lxidx sidecar object's ETag; the sidecar key itself is content-addressed
	// by (sha256_uri, source_size, source_etag), so leave ETag empty here.
	tr := cache.NewTieredReader(ts, s.L1Cache, s.L2Cache, objstore.ObjectMeta{
		Key:  key,
		Size: ref.SidecarSize,
	})

	return tr
}

func (s *LakeSource) openSidecar(ctx context.Context, file catalog.LakeFile, ref indexer.SidecarRef, budget *mem.Budget) (*lxidx.Index, part.PartSource, error) {
	src := s.openSidecarPartSource(ref, tierLabel1, kindHotcache)
	expected := lxidx.SourceBinding{
		URI:  indexer.CanonicalURI(file.URI),
		Size: file.Size,
		ETag: objstore.NormalizeETag(file.ETag),
	}

	var ix *lxidx.Index
	var err error
	if ref.IsPuffin {
		ix, err = lxidx.OpenPuffin(ctx, src, expected, budget)
	} else {
		ix, err = lxidx.Open(ctx, src, expected, int64(ref.HotcacheLen), budget)
	}
	if err != nil {
		if errors.Is(err, lxidx.ErrSidecarInvalid) || errors.Is(err, lxidx.ErrUnsupportedVersion) || errors.Is(err, part.ErrCorrupt) {
			evictSidecarCache(src)
		}
		_ = src.Close()

		return nil, nil, err
	}

	return ix, src, nil
}

func evictSidecarCache(src part.PartSource) {
	if src == nil {
		return
	}
	if inv, ok := src.(part.RangeInvalidator); ok {
		sz := src.Size()
		if sz <= 0 {
			sz = lxidx.DefaultSpeculativeTailBytes
		}
		inv.InvalidateRange(0, sz)
	}
}
