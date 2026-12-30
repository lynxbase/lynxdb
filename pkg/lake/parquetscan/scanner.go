package parquetscan

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

// SourceOptions configures a Parquet external Source.
type SourceOptions struct {
	BinaryAsString bool
	TimeFields     []string
	MetaCache      *MetadataCache
	L1Cache        *cache.L1Cache
	NVMeCache      *cache.NVMeCache
	Filter         lake.RowFilter
}

// fileTarget describes one resolved local or remote Parquet file before its
// footer is opened.
type fileTarget struct {
	uri        string
	localPath  string
	store      objstore.Store
	bucket     string
	key        string
	size       int64
	etag       string
	hiveParts  map[string]string
	posDeletes *roaring64.Bitmap
	eqDeletes  []*catalog.EqualityDeleteFilter
}

// Source implements exec.ExternalSource over one or more local or remote S3
// Parquet files with 4-level pruning, two-stage late materialization, and
// zero-copy unsorted dictionary bridging.
type Source struct {
	files          []fileTarget
	schemaPaths    []string
	icebergSchema  *catalog.TableSchema
	binaryAsString bool
	timeFields     []string
	metaCache      *MetadataCache
	l1Cache        *cache.L1Cache
	nvmeCache      *cache.NVMeCache
	rowFilter      lake.RowFilter
	// firstHandle caches the first opened file handle from SchemaPaths discovery
	// so Scan reuses it without opening it twice.
	initMu     sync.Mutex
	openCache  map[string]*openFileHandle
	closeStore func() error
}

// OpenLocal constructs an exec.ExternalSource over one or more local Parquet
// file paths (or glob patterns) using zero-copy mmap reads.
func OpenLocal(ctx context.Context, paths []string, opts SourceOptions) (*Source, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var targets []fileTarget
	for _, p := range paths {
		clean := p
		if strings.HasPrefix(strings.ToLower(p), "file://") {
			u, err := url.Parse(p)
			if err != nil {
				return nil, fmt.Errorf("parquetscan: invalid file URI %q: %w", p, err)
			}
			clean = u.Path
		}
		var matched []string
		if strings.ContainsAny(clean, "*?[") {
			m, err := filepath.Glob(clean)
			if err != nil {
				return nil, fmt.Errorf("parquetscan: invalid glob %q: %w", clean, err)
			}
			matched = m
		} else {
			matched = []string{clean}
		}
		for _, mp := range matched {
			abs, err := filepath.Abs(mp)
			if err != nil {
				return nil, err
			}
			st, err := os.Stat(abs)
			if err != nil {
				return nil, err
			}
			if st.IsDir() {
				continue
			}
			uri := "file://" + filepath.ToSlash(abs)
			targets = append(targets, fileTarget{
				uri:       uri,
				localPath: abs,
				size:      st.Size(),
				hiveParts: ParseHivePartitions(uri),
			})
		}
	}
	if len(targets) == 0 {
		return nil, load.ErrNoMatch
	}
	slices.SortFunc(targets, func(a, b fileTarget) int {
		return strings.Compare(a.uri, b.uri)
	})

	return newSource(ctx, targets, opts, nil)
}

// OpenStore constructs an exec.ExternalSource over one or more Parquet object
// keys stored in store (used for S3 tables, mock objstore tests, and benchmarks).
// Each key entry may include an optional known Size/ETag via ObjectMeta; if
// omitted, OpenStore opens footers with a 1-GET speculative tail read.
func OpenStore(ctx context.Context, store objstore.Store, bucket string, objects []objstore.ObjectMeta, opts SourceOptions) (*Source, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if store == nil {
		return nil, errors.New("parquetscan: nil object store")
	}
	if len(objects) == 0 {
		return nil, load.ErrNoMatch
	}
	targets := make([]fileTarget, len(objects))
	for i, obj := range objects {
		uri := obj.Key
		if bucket != "" {
			uri = "s3://" + bucket + "/" + strings.TrimPrefix(obj.Key, "/")
		}
		targets[i] = fileTarget{
			uri:       uri,
			store:     store,
			bucket:    bucket,
			key:       obj.Key,
			size:      obj.Size,
			etag:      objstore.NormalizeETag(obj.ETag),
			hiveParts: ParseHivePartitions(uri),
		}
	}
	slices.SortFunc(targets, func(a, b fileTarget) int {
		return strings.Compare(a.uri, b.uri)
	})

	return newSource(ctx, targets, opts, nil)
}

func newSource(ctx context.Context, targets []fileTarget, opts SourceOptions, closeStore func() error) (*Source, error) {
	mc := opts.MetaCache
	if mc == nil {
		mc = NewMetadataCache(DefaultMetadataCacheBytes)
	}
	s := &Source{
		files:          targets,
		binaryAsString: opts.BinaryAsString,
		timeFields:     opts.TimeFields,
		metaCache:      mc,
		l1Cache:        opts.L1Cache,
		nvmeCache:      opts.NVMeCache,
		rowFilter:      opts.Filter,
		openCache:      make(map[string]*openFileHandle, 1),
		closeStore:     closeStore,
	}

	// Level 0 Hive partition pre-filter before inspecting schema so queries
	// that prune files via ir.Scan.Prune never touch pruned files' footers!
	tree := buildPredTree(nil, opts.Filter.Prune)
	var schemaTarget *fileTarget
	for i := range s.files {
		if !PruneHive(s.files[i].hiveParts, tree) {
			schemaTarget = &s.files[i]

			break
		}
	}
	if schemaTarget == nil {
		// All files pruned by Hive partition hints -> empty schema, 0 footers opened.
		return s, nil
	}

	fh, err := s.openFile(ctx, *schemaTarget, opts.Filter.Budget)
	if err != nil {
		_ = s.Close()

		return nil, err
	}
	s.openCache[schemaTarget.uri] = fh
	s.schemaPaths = collectSchemaPaths(fh.meta.Schema, s.timeFields, schemaTarget.hiveParts)

	return s, nil
}

// SchemaPaths returns the sorted logical column paths exposed by this Parquet
// source (matching pkg/ingest/parquet's dotted struct paths + Hive partitions).
func (s *Source) SchemaPaths() []string {
	if s == nil {
		return nil
	}

	return s.schemaPaths
}

// Close releases cached file handles and any owned object store client.
func (s *Source) Close() error {
	if s == nil {
		return nil
	}
	s.initMu.Lock()
	var firstErr error
	for k, fh := range s.openCache {
		if err := fh.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(s.openCache, k)
	}
	s.initMu.Unlock()
	if s.closeStore != nil {
		if err := s.closeStore(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

// Scan implements exec.ExternalSource, running 4-level pruning and two-stage
// late materialization across parallel workers.
func (s *Source) Scan(ctx context.Context, req exec.ExternalScanReq, fn func(workerID int, batch *exec.ExternalBatch) error) (err error) {
	defer panicerr.Recover(&err)
	if s == nil || len(s.files) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	budget := req.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	if budget == nil {
		budget = s.rowFilter.Budget
	}
	req.Budget = budget

	metrics := MetricsFrom(ctx)
	tree := buildPredTree(req.Filter, s.rowFilter.Prune)

	// Merge _time bounds from req and RowFilter.
	if s.rowFilter.HasMinTime && (!req.HasMinTime || s.rowFilter.MinTime > req.MinTime) {
		req.MinTime = s.rowFilter.MinTime
		req.HasMinTime = true
	}
	if s.rowFilter.HasMaxTime && (!req.HasMaxTime || s.rowFilter.MaxTime < req.MaxTime) {
		req.MaxTime = s.rowFilter.MaxTime
		req.HasMaxTime = true
	}

	// Level 0: Hive partition pruning across all files BEFORE opening footers.
	var liveFiles []fileTarget
	for _, ft := range s.files {
		if metrics != nil {
			metrics.FilesTotal.Add(1)
		}
		if PruneHive(ft.hiveParts, tree) {
			if metrics != nil {
				metrics.FilesPrunedHive.Add(1)
			}

			continue
		}
		liveFiles = append(liveFiles, ft)
	}
	if len(liveFiles) == 0 {
		return nil
	}

	type rgWork struct {
		fileIdx int
		rgIdx   int
	}
	type preparedFile struct {
		fh            *openFileHandle
		owned         bool
		timeLeaf      *parquetpage.Leaf
		bindings      []colBinding
		hasTimeSlot   bool
		reader        *parquetpage.Reader
		rgBaseOffsets []int64
		posDeletes    *roaring64.Bitmap
		eqDeletes     []*catalog.EqualityDeleteFilter
	}

	prepared := make([]*preparedFile, len(liveFiles))
	defer func() {
		for _, pf := range prepared {
			if pf == nil {
				continue
			}
			if pf.reader != nil {
				_ = pf.reader.Close()
			}
			if pf.owned && pf.fh != nil {
				_ = pf.fh.Close()
			}
		}
	}()

	var work []rgWork
	for fi, ft := range liveFiles {
		if err := ctx.Err(); err != nil {
			return budget.Check(err)
		}
		fh, owned, err := s.acquireFile(ctx, ft, budget)
		if err != nil {
			return budget.Check(err)
		}
		timeLeaf := resolveTimeLeafForIceberg(fh.meta.Schema, fh.meta.HasFieldIDs, s.icebergSchema, s.timeFields)
		bindings, hasTimeSlot := bindColumns(fh, timeLeaf, s.icebergSchema, req)

		coalesceGap := LocalCoalesceGapBytes
		if fh.isRemote {
			coalesceGap = S3CoalesceGapBytes
		}
		reader := parquetpage.NewReader(fh.src, fh.meta.Schema, parquetpage.DecodeOptions{
			CoalesceGap:    coalesceGap,
			MaxRangeBytes:  MaxCoalescedRangeBytes,
			BinaryAsString: s.binaryAsString,
			PreserveDict:   true,
			Budget:         budget,
		})
		rgs := fh.meta.Meta.RowGroups
		rgBaseOffsets := make([]int64, len(rgs))
		var rowOff int64
		for i := range rgs {
			rgBaseOffsets[i] = rowOff
			rowOff += rgs[i].NumRows
		}
		pf := &preparedFile{
			fh:            fh,
			owned:         owned,
			timeLeaf:      timeLeaf,
			bindings:      bindings,
			hasTimeSlot:   hasTimeSlot,
			reader:        reader,
			rgBaseOffsets: rgBaseOffsets,
			posDeletes:    ft.posDeletes,
			eqDeletes:     ft.eqDeletes,
		}
		prepared[fi] = pf

		// Level 1a: RowGroup min/max/nullCount statistics pruning.
		survivingRGs := make([]int, 0, len(rgs))
		for rgIdx := range rgs {
			if metrics != nil {
				metrics.RowGroupsTotal.Add(1)
			}
			if pruneRowGroupStats(&rgs[rgIdx], fh.meta.Schema, fh.meta.HasFieldIDs, fh.meta.DupNodes, s.icebergSchema, timeLeaf, tree, req.MinTime, req.MaxTime, req.HasMinTime, req.HasMaxTime) {
				if metrics != nil {
					metrics.RowGroupsPrunedStats.Add(1)
				}

				continue
			}
			survivingRGs = append(survivingRGs, rgIdx)
		}
		if len(survivingRGs) == 0 {
			continue
		}

		// Level 1b: Coalesced XXH64 Split-Block Bloom filter pruning.
		if targets := collectBloomTargets(tree, fh.meta.Schema, fh.meta.HasFieldIDs, fh.meta.DupNodes, s.icebergSchema); len(targets) > 0 {
			var prunedBloom int
			survivingRGs, prunedBloom, err = pruneRowGroupsBloom(ctx, fh, survivingRGs, targets)
			if err != nil {
				return budget.Check(err)
			}
			if metrics != nil && prunedBloom > 0 {
				metrics.RowGroupsPrunedBloom.Add(int64(prunedBloom))
			}
			if len(survivingRGs) == 0 {
				continue
			}
		}

		// Level 2 prefetch: Coalesce ColumnIndex + OffsetIndex for all referenced
		// filter + projected columns across surviving row groups in 1 GET batch.
		neededLeaves := collectNeededLeaves(bindings, timeLeaf, fh.meta.Schema, pf.eqDeletes)
		if err := prefetchPageIndexes(ctx, fh, survivingRGs, neededLeaves); err != nil {
			return budget.Check(err)
		}

		for _, rgIdx := range survivingRGs {
			work = append(work, rgWork{fileIdx: fi, rgIdx: rgIdx})
		}
	}

	if len(work) == 0 {
		return nil
	}

	workers := req.Workers
	if workers <= 0 {
		workers = 1
	}
	if workers > len(work) {
		workers = len(work)
	}

	// Single-worker fast path avoids goroutine startup overhead.
	if workers == 1 {
		st := newRGWorkerState(req)
		defer st.Close()
		for _, w := range work {
			pf := prepared[w.fileIdx]
			err := scanRowGroup(
				ctx, 0, pf.fh, w.rgIdx, pf.rgBaseOffsets[w.rgIdx], pf.timeLeaf, pf.bindings, pf.hasTimeSlot,
				s.icebergSchema, tree, req, s.rowFilter.Deletes, pf.posDeletes, pf.eqDeletes, pf.reader, st, fn,
			)
			if err != nil {
				return budget.Check(err)
			}
		}

		return budget.Err()
	}

	// Parallel row-group execution with atomic work stealing.
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var nextIdx atomic.Int64
	var firstErr atomic.Pointer[error]
	setErr := func(err error) {
		if err == nil {
			return
		}
		if firstErr.CompareAndSwap(nil, &err) {
			cancel()
		}
	}

	var panics panicerr.Group
	var wg sync.WaitGroup
	wg.Add(workers)
	for wid := 0; wid < workers; wid++ {
		go func(workerID int) {
			defer wg.Done()
			defer panics.Recover(setErr)
			st := newRGWorkerState(req)
			defer st.Close()
			for {
				i := int(nextIdx.Add(1) - 1)
				if i >= len(work) {
					return
				}
				if firstErr.Load() != nil {
					return
				}
				w := work[i]
				pf := prepared[w.fileIdx]
				err := scanRowGroup(
					scanCtx, workerID, pf.fh, w.rgIdx, pf.rgBaseOffsets[w.rgIdx], pf.timeLeaf, pf.bindings, pf.hasTimeSlot,
					s.icebergSchema, tree, req, s.rowFilter.Deletes, pf.posDeletes, pf.eqDeletes, pf.reader, st, fn,
				)
				if err != nil {
					setErr(err)

					return
				}
			}
		}(wid)
	}
	wg.Wait()

	if err := panics.Err(); err != nil {
		return err
	}
	if p := firstErr.Load(); p != nil {
		return budget.Check(*p)
	}

	return budget.Err()
}

func (s *Source) acquireFile(ctx context.Context, ft fileTarget, budget *mem.Budget) (*openFileHandle, bool, error) {
	s.initMu.Lock()
	fh, ok := s.openCache[ft.uri]
	s.initMu.Unlock()
	if ok {
		return fh, false, nil
	}
	opened, err := s.openFile(ctx, ft, budget)
	if err != nil {
		return nil, false, err
	}

	return opened, true, nil
}

func (s *Source) openFile(ctx context.Context, ft fileTarget, budget *mem.Budget) (*openFileHandle, error) {
	if ft.localPath != "" {
		return openLocalParquet(ctx, ft.localPath, ft.uri, s.binaryAsString, s.metaCache, budget)
	}

	return openRemoteParquet(
		ctx, ft.store, ft.bucket, ft.key, ft.uri, ft.size, ft.etag,
		s.binaryAsString, s.l1Cache, s.nvmeCache, s.metaCache, budget,
	)
}

func collectNeededLeaves(bindings []colBinding, timeLeaf *parquetpage.Leaf, pqSchema *parquetpage.Schema, eqDeletes []*catalog.EqualityDeleteFilter) []uint32 {
	seen := make(map[uint32]bool, len(bindings)+1)
	var out []uint32
	add := func(idx uint32) {
		if !seen[idx] {
			seen[idx] = true
			out = append(out, idx)
		}
	}
	if timeLeaf != nil {
		add(timeLeaf.ColIdx)
	}
	for _, b := range bindings {
		switch b.kind {
		case bindTime:
			if b.timeLeaf != nil {
				add(b.timeLeaf.ColIdx)
			}
		case bindNode, bindMapSubkey:
			if b.node != nil {
				for _, lf := range b.node.Leaves {
					add(lf.ColIdx)
				}
			}
		}
	}
	if pqSchema != nil {
		for _, eq := range eqDeletes {
			for _, fid := range eq.FieldIDs {
				if lf, ok := pqSchema.LeafByFieldID(fid); ok {
					add(lf.ColIdx)
				}
			}
		}
	}
	slices.Sort(out)

	return out
}

func collectSchemaPaths(schema *parquetpage.Schema, timeFields []string, hiveParts map[string]string) []string {
	if schema == nil {
		return nil
	}
	seen := make(map[string]bool, len(schema.Sources())+len(hiveParts))
	out := make([]string, 0, len(schema.Sources())+len(hiveParts))
	timeLeaf := resolveTimeLeaf(schema, timeFields)
	for _, src := range schema.Sources() {
		if src.Shape == parquetpage.ShapeLeaf && src.Leaf != nil && src.Leaf.Conv.Op == parquetpage.OpNull {
			continue
		}
		// Match pkg/ingest/parquet: a column literally named "_time" that supplies
		// _time is represented via _time rather than duplicated.
		if src.Path == "_time" && timeLeaf != nil && src.Leaf == timeLeaf {
			continue
		}
		if !seen[src.Path] {
			seen[src.Path] = true
			out = append(out, src.Path)
		}
	}
	for k := range hiveParts {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	slices.Sort(out)

	return out
}

// --- Provider (lake.TableProvider for FormatParquet) ---

// ProviderOptions configures a Parquet TableProvider.
type ProviderOptions struct {
	PolicyGuard load.PolicyGuard
	S3Factory   load.S3ClientFactory
	MetaCache   *MetadataCache
	L1Cache     *cache.L1Cache
	NVMeCache   *cache.NVMeCache
}

// Provider implements lake.TableProvider for local and S3 Parquet files,
// sharing a MetadataCache and pkg/objstore/cache L1/NVMe tiers across queries.
type Provider struct {
	guard     load.PolicyGuard
	s3Factory load.S3ClientFactory
	metaCache *MetadataCache
	l1Cache   *cache.L1Cache
	nvmeCache *cache.NVMeCache
}

// NewProvider creates a Parquet TableProvider.
func NewProvider(opts ProviderOptions) *Provider {
	mc := opts.MetaCache
	if mc == nil {
		mc = NewMetadataCache(DefaultMetadataCacheBytes)
	}
	factory := opts.S3Factory
	if factory == nil {
		factory = defaultS3Factory
	}

	return &Provider{
		guard:     opts.PolicyGuard,
		s3Factory: factory,
		metaCache: mc,
		l1Cache:   opts.L1Cache,
		nvmeCache: opts.NVMeCache,
	}
}

// Format returns lake.FormatParquet.
func (p *Provider) Format() string { return lake.FormatParquet }

// MetaCache returns the provider's shared MetadataCache.
func (p *Provider) MetaCache() *MetadataCache { return p.metaCache }

// OpenTable authorizes spec.URI through PolicyGuard, expands any local or S3
// glob pattern, and returns a zero-copy Parquet exec.ExternalSource.
func (p *Provider) OpenTable(
	ctx context.Context,
	principal auth.KeyInfo,
	spec lake.ExternalTableSpec,
	filter lake.RowFilter,
) (exec.ExternalSource, error) {
	if p.guard == nil {
		return nil, fmt.Errorf("%w: policy guard not configured", load.ErrForbidden)
	}
	res, err := p.guard.AuthorizeSource(ctx, principal, spec.URI)
	if err != nil {
		return nil, err
	}

	opts := SourceOptions{
		BinaryAsString: spec.BinaryAsString,
		TimeFields:     spec.TimeFields,
		MetaCache:      p.metaCache,
		L1Cache:        p.l1Cache,
		NVMeCache:      p.nvmeCache,
		Filter:         filter,
	}

	switch res.Scheme {
	case load.SchemeLocal:
		return p.openLocalResolved(ctx, principal, res, opts)
	case load.SchemeS3:
		return p.openS3Resolved(ctx, principal, res, spec, opts)
	default:
		return nil, fmt.Errorf("%w: unsupported external parquet scheme %q", lake.ErrInvalidTable, res.Scheme)
	}
}

func (p *Provider) openLocalResolved(
	ctx context.Context,
	principal auth.KeyInfo,
	res load.ResolvedURI,
	opts SourceOptions,
) (exec.ExternalSource, error) {
	var paths []string
	if res.HasGlob {
		matched, err := filepath.Glob(res.LocalPath)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid glob: %v", load.ErrInvalidSpec, err)
		}
		for _, m := range matched {
			// Re-authorize every glob match after symlink canonicalization.
			if _, err := p.guard.AuthorizeSource(ctx, principal, "file://"+filepath.ToSlash(m)); err != nil {
				return nil, err
			}
			paths = append(paths, m)
		}
	} else {
		paths = []string{res.LocalPath}
	}
	if len(paths) == 0 {
		return nil, load.ErrNoMatch
	}

	return OpenLocal(ctx, paths, opts)
}

func (p *Provider) openS3Resolved(
	ctx context.Context,
	principal auth.KeyInfo,
	res load.ResolvedURI,
	spec lake.ExternalTableSpec,
	opts SourceOptions,
) (exec.ExternalSource, error) {
	store, err := p.s3Factory(ctx, res.Bucket, spec.Endpoint, spec.Region, spec.Anonymous)
	if err != nil {
		return nil, err
	}
	var objects []objstore.ObjectMeta
	switch {
	case res.HasGlob:
		prefix := staticGlobPrefix(res.Key)
		err := store.List(ctx, prefix, func(obj objstore.ObjectMeta) error {
			if strings.HasSuffix(obj.Key, "/") && obj.Size == 0 {
				return nil
			}
			if matchGlobPath(res.Key, obj.Key) {
				objects = append(objects, obj)
			}

			return nil
		})
		if err != nil {
			_ = store.Close()

			return nil, err
		}
		if len(objects) == 0 {
			_ = store.Close()

			return nil, load.ErrNoMatch
		}
	case strings.HasSuffix(res.Key, "/"):
		err := store.List(ctx, res.Key, func(obj objstore.ObjectMeta) error {
			if isExternalParquetKey(obj.Key, obj.Size) {
				objects = append(objects, obj)
			}
			return nil
		})
		if err != nil {
			_ = store.Close()
			return nil, err
		}
		if len(objects) == 0 {
			_ = store.Close()
			return nil, load.ErrNoMatch
		}
	case strings.HasSuffix(strings.ToLower(res.Key), ".parquet"):
		// Concrete Parquet object key: 0 HEADs / 0 LISTs — openRemoteParquet fetches tail in 1 GET.
		objects = []objstore.ObjectMeta{{Key: res.Key, Size: -1}}
	default:
		// Ambiguous non-glob key without .parquet suffix: check for an exact object
		// or a bare prefix (key + "/"), re-authorizing prefix expansion against policy.
		var exact *objstore.ObjectMeta
		var children []objstore.ObjectMeta
		childPrefix := res.Key + "/"
		err := store.List(ctx, res.Key, func(obj objstore.ObjectMeta) error {
			if obj.Key == res.Key && obj.Size > 0 {
				cp := obj
				exact = &cp
				return nil
			}
			if strings.HasPrefix(obj.Key, childPrefix) && isExternalParquetKey(obj.Key, obj.Size) {
				children = append(children, obj)
			}
			return nil
		})
		if err != nil {
			_ = store.Close()
			return nil, err
		}
		switch {
		case exact != nil:
			objects = []objstore.ObjectMeta{*exact}
		case len(children) > 0:
			if p.guard != nil {
				if _, aerr := p.guard.AuthorizeSource(ctx, principal, "s3://"+res.Bucket+"/"+childPrefix); aerr != nil {
					_ = store.Close()
					return nil, aerr
				}
			}
			objects = children
		default:
			_ = store.Close()
			return nil, load.ErrNoMatch
		}
	}

	targets := make([]fileTarget, len(objects))
	for i, obj := range objects {
		uri := "s3://" + res.Bucket + "/" + strings.TrimPrefix(obj.Key, "/")
		targets[i] = fileTarget{
			uri:       uri,
			store:     store,
			bucket:    res.Bucket,
			key:       obj.Key,
			size:      obj.Size,
			etag:      objstore.NormalizeETag(obj.ETag),
			hiveParts: ParseHivePartitions(uri),
		}
	}
	slices.SortFunc(targets, func(a, b fileTarget) int {
		return strings.Compare(a.uri, b.uri)
	})

	return newSource(ctx, targets, opts, store.Close)
}

func isExternalParquetKey(key string, size int64) bool {
	if size <= 0 || strings.HasSuffix(key, "/") {
		return false
	}
	for s := key; s != ""; {
		seg, rest, _ := strings.Cut(s, "/")
		if strings.HasPrefix(seg, ".") || strings.HasPrefix(seg, "_") {
			return false
		}
		s = rest
	}
	base := path.Base(key)
	if base == "" {
		return false
	}
	return strings.HasSuffix(strings.ToLower(base), ".parquet")
}

func defaultS3Factory(ctx context.Context, bucket, endpoint, region string, anonymous bool) (objstore.Store, error) {
	return s3.New(ctx, s3.Config{
		Bucket:         bucket,
		Endpoint:       endpoint,
		Region:         region,
		Anonymous:      anonymous,
		AllowAnonymous: anonymous,
	})
}

func staticGlobPrefix(pattern string) string {
	idx := strings.IndexAny(pattern, "*?[")
	if idx < 0 {
		return pattern
	}

	return pattern[:idx]
}

// matchGlobPath matches an S3 key against a glob pattern supporting *, **, ?, [...].
func matchGlobPath(pattern, name string) bool {
	return matchDoublestar(strings.Split(pattern, "/"), strings.Split(name, "/"))
}

func matchDoublestar(pat, name []string) bool {
	for len(pat) > 0 {
		if pat[0] == "**" {
			pat = pat[1:]
			if len(pat) == 0 {
				return true
			}
			for i := 0; i <= len(name); i++ {
				if matchDoublestar(pat, name[i:]) {
					return true
				}
			}

			return false
		}
		if len(name) == 0 {
			return false
		}
		ok, err := filepath.Match(pat[0], name[0])
		if err != nil || !ok {
			return false
		}
		pat = pat[1:]
		name = name[1:]
	}

	return len(name) == 0
}
