package parquetscan

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/load"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type planStatsCtxKey struct{}

// WithPlanStats attaches dst to ctx so IcebergProvider records Tier 1 / Tier 2
// manifest and file pruning counters during OpenTable.
func WithPlanStats(ctx context.Context, dst *catalog.PlanStats) context.Context {
	if dst == nil {
		return ctx
	}

	return context.WithValue(ctx, planStatsCtxKey{}, dst)
}

func planStatsFrom(ctx context.Context) *catalog.PlanStats {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(planStatsCtxKey{}).(*catalog.PlanStats)

	return s
}

// IcebergSourceOptions configures an Iceberg-backed zero-copy Parquet Source.
type IcebergSourceOptions struct {
	Store          objstore.Store
	Bucket         string
	KeyPrefix      string
	IsLocal        bool
	BinaryAsString bool
	TimeFields     []string
	MetaCache      *MetadataCache
	IcebergCache   *catalog.MetadataCache
	L1Cache        *cache.L1Cache
	NVMeCache      *cache.NVMeCache
	Filter         lake.RowFilter
	CloseStore     func() error
}

// OpenIceberg builds a zero-copy exec.ExternalSource directly from planned
// Apache Iceberg v2/v3 FileScanTasks, mapping columns strictly by Iceberg
// FieldID, honoring Iceberg v3 initial-default values, loading v2 positional
// deletes + v3 Puffin deletion-vector-v1 Roaring64 bitmaps, and building
// exec.ValueSet anti-filters for v2 equality deletes.
func OpenIceberg(
	ctx context.Context,
	tasks []catalog.FileScanTask,
	snap *catalog.TableSnapshot,
	opts IcebergSourceOptions,
) (*Source, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mc := opts.MetaCache
	if mc == nil {
		mc = NewMetadataCache(DefaultMetadataCacheBytes)
	}

	var schemaPaths []string
	var iceSchema *catalog.TableSchema
	if snap != nil && snap.Schema != nil {
		iceSchema = snap.Schema
		schemaPaths = collectIcebergSchemaPaths(iceSchema, opts.TimeFields)
	}

	if len(tasks) == 0 {
		return &Source{
			schemaPaths:    schemaPaths,
			icebergSchema:  iceSchema,
			binaryAsString: opts.BinaryAsString,
			timeFields:     opts.TimeFields,
			metaCache:      mc,
			l1Cache:        opts.L1Cache,
			nvmeCache:      opts.NVMeCache,
			rowFilter:      opts.Filter,
			openCache:      make(map[string]*openFileHandle),
			closeStore:     opts.CloseStore,
		}, nil
	}

	posDeletes, err := catalog.LoadPositionDeletes(ctx, opts.Store, opts.Bucket, opts.KeyPrefix, opts.IcebergCache, tasks, opts.Filter.Budget)
	if err != nil {
		if opts.CloseStore != nil {
			_ = opts.CloseStore()
		}

		return nil, err
	}
	eqDeletes, releaseEq, err := catalog.LoadEqualityDeletes(ctx, opts.Store, opts.Bucket, opts.KeyPrefix, opts.IcebergCache, tasks, opts.Filter.Budget)
	if err != nil {
		if opts.CloseStore != nil {
			_ = opts.CloseStore()
		}

		return nil, err
	}

	targets := make([]fileTarget, len(tasks))
	for i, t := range tasks {
		ft := fileTarget{
			uri:        t.DataFilePath,
			size:       t.FileSizeBytes,
			posDeletes: posDeletes[t.DataFilePath],
			eqDeletes:  eqDeletes[t.DataFilePath],
		}
		if opts.IsLocal || strings.HasPrefix(strings.ToLower(t.DataFilePath), "file://") || strings.HasPrefix(t.DataFilePath, "/") {
			p := t.DataFilePath
			if strings.HasPrefix(strings.ToLower(p), "file://") {
				if u, uerr := url.Parse(p); uerr == nil && u.Path != "" {
					p = u.Path
				}
			}
			ft.localPath = p
		} else {
			bucket, key := splitS3URI(t.DataFilePath, opts.Bucket, opts.KeyPrefix)
			ft.store = opts.Store
			ft.bucket = bucket
			ft.key = key
		}
		targets[i] = ft
	}

	closeAll := func() error {
		releaseEq()
		if opts.CloseStore != nil {
			return opts.CloseStore()
		}

		return nil
	}

	return &Source{
		files:          targets,
		schemaPaths:    schemaPaths,
		icebergSchema:  iceSchema,
		binaryAsString: opts.BinaryAsString,
		timeFields:     opts.TimeFields,
		metaCache:      mc,
		l1Cache:        opts.L1Cache,
		nvmeCache:      opts.NVMeCache,
		rowFilter:      opts.Filter,
		openCache:      make(map[string]*openFileHandle),
		closeStore:     closeAll,
	}, nil
}

func splitS3URI(rawURI, defaultBucket, keyPrefix string) (bucket, key string) {
	trimmed := strings.TrimSpace(rawURI)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "s3://") {
		rest := trimmed[len("s3://"):]
		b, k, _ := strings.Cut(rest, "/")
		bucket = b
		key = k
	} else {
		bucket = defaultBucket
		key = strings.TrimPrefix(trimmed, "/")
	}
	if keyPrefix != "" {
		pfx := strings.TrimPrefix(strings.TrimSpace(keyPrefix), "/")
		if pfx != "" && !strings.HasSuffix(pfx, "/") {
			pfx += "/"
		}
		key = strings.TrimPrefix(key, pfx)
	}

	return bucket, key
}

func collectIcebergSchemaPaths(schema *catalog.TableSchema, timeFields []string) []string {
	if schema == nil || len(schema.Paths) == 0 {
		return nil
	}
	out := make([]string, 0, len(schema.Paths))
	for _, p := range schema.Paths {
		if p == "_time" {
			// Match parquetscan convention: _time is exposed via the engine's
			// canonical time slot rather than duplicated in SchemaPaths.
			continue
		}
		out = append(out, p)
	}
	_ = timeFields
	slices.Sort(out)

	return out
}

// --- FieldID Schema Resolution, Type Promotion & Constant Defaults ---

func schemaHasFieldIDs(s *parquetpage.Schema) bool {
	if s == nil {
		return false
	}
	for _, lf := range s.Leaves() {
		if lf.FieldID > 0 {
			return true
		}
	}

	return false
}

// resolveLogicalNode resolves a logical dotted column path against pqSchema.
// When icebergSchema is non-nil, resolution matches strictly by Iceberg FieldID
// so renamed columns map transparently and dropped+re-added columns never
// misread stale FieldIDs.
func resolveLogicalNode(
	pqSchema *parquetpage.Schema,
	hasFieldIDs bool,
	dupNodes map[string][]*parquetpage.Node,
	icebergSchema *catalog.TableSchema,
	path string,
) (node *parquetpage.Node, multi []*parquetpage.Node, iceField *catalog.SchemaField, absent bool) {
	if icebergSchema == nil {
		if dups := dupNodes[path]; len(dups) > 1 {
			return nil, dups, nil, false
		}
		n, ok := pqSchema.ByPath(path)
		if !ok {
			return nil, nil, nil, true
		}

		return n, nil, nil, false
	}

	f := icebergSchema.ByPath[path]
	if f == nil {
		return nil, nil, nil, true
	}
	if n, ok := pqSchema.ByFieldID(f.ID); ok {
		return n, nil, f, false
	}
	if hasFieldIDs {
		// Parquet file carries Iceberg FieldIDs and lacks f.ID: do NOT fall back
		// to string name (protects against dropped+re-added column name reuse).
		return nil, nil, f, true
	}
	if n, ok := pqSchema.ByPath(path); ok {
		return n, nil, f, false
	}

	return nil, nil, f, true
}

func resolveTimeLeafForIceberg(
	pqSchema *parquetpage.Schema,
	hasFieldIDs bool,
	icebergSchema *catalog.TableSchema,
	timeFields []string,
) *parquetpage.Leaf {
	if icebergSchema == nil {
		return resolveTimeLeaf(pqSchema, timeFields)
	}
	candidates := timeFields
	if len(candidates) == 0 {
		candidates = []string{
			"_time",
			"Timestamp",
			"timestamp",
			"time",
			"TimeUnixNano",
			"observed_time_unix_nano",
			"eventTime",
			"event_time",
		}
	}
	for _, name := range candidates {
		node, _, _, absent := resolveLogicalNode(pqSchema, hasFieldIDs, nil, icebergSchema, name)
		if !absent && node != nil && node.Shape == parquetpage.ShapeLeaf && node.Leaf != nil && node.Leaf.MaxRepLevel == 0 {
			return node.Leaf
		}
	}
	for _, f := range icebergSchema.Fields {
		switch f.Type {
		case "timestamp", "timestamptz", "timestamp_ns", "timestamptz_ns", "date":
			if lf, ok := pqSchema.LeafByFieldID(f.ID); ok && lf.MaxRepLevel == 0 {
				return lf
			}
		}
	}

	return nil
}

// makeConstDefaultColumn populates dst as an O(1) vec.Const column carrying an
// Iceberg v3 initial-default value.
func makeConstDefaultColumn(dst *vec.Column, dv *catalog.DefaultValue, rows int) {
	if dst.Layout == vec.Dict {
		dst.Data = nil
		dst.Offsets = nil
	}
	if dv == nil || dv.IsNull {
		*dst = vec.Column{}

		return
	}
	dst.Kind = dv.Kind
	dst.Layout = vec.Const
	dst.Rows = rows
	dst.Valid = nil
	dst.Ints = dst.Ints[:0]
	dst.Floats = dst.Floats[:0]
	dst.Bools = dst.Bools[:0]
	dst.Codes8 = dst.Codes8[:0]
	dst.Codes16 = dst.Codes16[:0]
	dst.Data = dst.Data[:0]
	dst.Offsets = dst.Offsets[:0]

	switch dv.Kind {
	case vec.KindBool:
		dst.Bools = make(vec.Bitmap, 1)
		if dv.Bool {
			dst.Bools.Set(0)
		}
	case vec.KindInt:
		dst.Ints = append(dst.Ints[:0], dv.Int)
	case vec.KindFloat:
		dst.Floats = append(dst.Floats[:0], dv.Float)
	case vec.KindString:
		dst.Data = append(dst.Data[:0], dv.String...)
		dst.Offsets = append(dst.Offsets[:0], 0, uint32(len(dv.String)))
	}
}

// promoteFloatDecimalToString widens a decimal(P<=15, S) column decoded as
// vec.KindFloat into fixed-scale text (vec.KindString) to match an evolved
// Iceberg schema decimal(P'>15, S).
func promoteFloatDecimalToString(col *vec.Column, scale int) {
	n := col.Rows
	if n == 0 {
		col.Kind = vec.KindString
		col.Layout = vec.Flat

		return
	}
	offs := make([]uint32, n+1)
	var data []byte
	for i := range n {
		offs[i] = uint32(len(data))
		if col.IsValid(i) {
			data = strconv.AppendFloat(data, col.Float(i), 'f', scale, 64)
		}
	}
	offs[n] = uint32(len(data))
	col.Kind = vec.KindString
	col.Layout = vec.Flat
	col.Floats = col.Floats[:0]
	col.Data = data
	col.Offsets = offs
}

// pruneConstDefault evaluates a RowGroup pruning predicate against a column
// that is absent from an older Parquet file in an Iceberg table (taking either
// its Iceberg v3 initial-default value or NULL).
func pruneConstDefault(n *predNode, sf *catalog.SchemaField) bool {
	if sf == nil || sf.InitialDefault == nil || sf.InitialDefault.IsNull {
		switch n.op {
		case pIsNull:
			return false
		default:
			return true
		}
	}
	dv := sf.InitialDefault
	switch n.op {
	case pIsNull:
		return true
	case pIsNotNull:
		return false
	case pIn:
		if n.vset != nil {
			if dv.Kind == vec.KindString {
				return !n.vset.ContainsBytes([]byte(dv.String))
			}

			return false
		}
		for _, item := range n.set {
			if c, ok := compareDefaultWithExecVal(dv, item); ok && c == 0 {
				return false
			}
		}

		return true
	default:
		c, ok := compareDefaultWithExecVal(dv, n.lit)
		if !ok {
			return false
		}
		switch n.op {
		case pEq:
			return c != 0
		case pNe:
			return c == 0
		case pLt:
			return c >= 0
		case pLe:
			return c > 0
		case pGt:
			return c <= 0
		case pGe:
			return c < 0
		}
	}

	return false
}

func compareDefaultWithExecVal(dv *catalog.DefaultValue, lit exec.Value) (int, bool) {
	switch dv.Kind {
	case vec.KindBool:
		if lit.Kind != vec.KindBool {
			return 0, false
		}
		switch {
		case dv.Bool == lit.Bool:
			return 0, true
		case !dv.Bool && lit.Bool:
			return -1, true
		default:
			return 1, true
		}
	case vec.KindInt:
		switch lit.Kind {
		case vec.KindInt:
			switch {
			case dv.Int < lit.Int:
				return -1, true
			case dv.Int > lit.Int:
				return 1, true
			default:
				return 0, true
			}
		case vec.KindFloat:
			f := float64(dv.Int)
			switch {
			case f < lit.Float:
				return -1, true
			case f > lit.Float:
				return 1, true
			default:
				return 0, true
			}
		}
	case vec.KindFloat:
		switch lit.Kind {
		case vec.KindFloat:
			switch {
			case dv.Float < lit.Float:
				return -1, true
			case dv.Float > lit.Float:
				return 1, true
			default:
				return 0, true
			}
		case vec.KindInt:
			lf := float64(lit.Int)
			switch {
			case dv.Float < lf:
				return -1, true
			case dv.Float > lf:
				return 1, true
			default:
				return 0, true
			}
		}
	case vec.KindString:
		if lit.Kind == vec.KindString {
			return strings.Compare(dv.String, string(lit.Bytes)), true
		}
	}

	return 0, false
}

// --- IcebergProvider (lake.TableProvider for FormatIceberg) ---

// IcebergProviderOptions configures an Iceberg TableProvider.
type IcebergProviderOptions struct {
	PolicyGuard  load.PolicyGuard
	S3Factory    load.S3ClientFactory
	HTTPClient   *http.Client
	MetaCache    *MetadataCache
	IcebergCache *catalog.MetadataCache
	L1Cache      *cache.L1Cache
	NVMeCache    *cache.NVMeCache
}

// IcebergProvider implements lake.TableProvider for Apache Iceberg v2/v3 tables
// over direct S3, local directories, and Iceberg REST Catalogs.
type IcebergProvider struct {
	guard        load.PolicyGuard
	s3Factory    load.S3ClientFactory
	httpClient   *http.Client
	metaCache    *MetadataCache
	icebergCache *catalog.MetadataCache
	l1Cache      *cache.L1Cache
	nvmeCache    *cache.NVMeCache

	restMu      sync.Mutex
	restClients map[string]*catalog.RESTCatalog
}

var _ lake.TableProvider = (*IcebergProvider)(nil)

// NewIcebergProvider constructs an Iceberg TableProvider sharing caches with
// the server's L1 RAM, NVMe, and Parquet footer caches.
func NewIcebergProvider(opts IcebergProviderOptions) *IcebergProvider {
	mc := opts.MetaCache
	if mc == nil {
		mc = NewMetadataCache(DefaultMetadataCacheBytes)
	}
	ic := opts.IcebergCache
	if ic == nil {
		ic = catalog.NewMetadataCache(catalog.DefaultIcebergMetaCacheBytes, opts.L1Cache, opts.NVMeCache)
	}
	factory := opts.S3Factory
	if factory == nil {
		factory = defaultS3Factory
	}

	return &IcebergProvider{
		guard:        opts.PolicyGuard,
		s3Factory:    factory,
		httpClient:   opts.HTTPClient,
		metaCache:    mc,
		icebergCache: ic,
		l1Cache:      opts.L1Cache,
		nvmeCache:    opts.NVMeCache,
		restClients:  make(map[string]*catalog.RESTCatalog),
	}
}

// Format returns lake.FormatIceberg.
func (p *IcebergProvider) Format() string { return lake.FormatIceberg }

// IcebergCache returns the shared Iceberg metadata and deletion-vector cache.
func (p *IcebergProvider) IcebergCache() *catalog.MetadataCache { return p.icebergCache }

// OpenTable authorizes spec.URI, resolves the Iceberg snapshot (via direct S3,
// local directory, or Iceberg REST Catalog), runs two-tier manifest & column-
// bound pruning, and opens a zero-copy Parquet Source over surviving tasks.
func (p *IcebergProvider) OpenTable(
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
	parsed, err := catalog.ParseIcebergURI(spec.URI)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", lake.ErrInvalidTable, err)
	}

	snapshotID := parsed.SnapshotID
	if optSnap := strings.TrimSpace(spec.Options["snapshot_id"]); optSnap != "" {
		id, perr := strconv.ParseInt(optSnap, 10, 64)
		if perr != nil || id <= 0 {
			return nil, fmt.Errorf("%w: invalid snapshot_id %q", lake.ErrInvalidTable, optSnap)
		}
		snapshotID = id
	}

	loadOpts := catalog.LoadOptions{
		SnapshotID: snapshotID,
		Predicate:  filter.Prune,
		MinTime:    filter.MinTime,
		MaxTime:    filter.MaxTime,
		HasMinTime: filter.HasMinTime,
		HasMaxTime: filter.HasMaxTime,
		Now:        filter.Now,
		Budget:     filter.Budget,
		TimeFields: spec.TimeFields,
	}

	var (
		snap       *catalog.TableSnapshot
		store      objstore.Store
		bucket     string
		isLocal    bool
		closeStore func() error
	)

	if parsed.IsREST {
		scheme := parsed.Scheme
		if res.Scheme == load.SchemeHTTP {
			scheme = "http"
		} else if res.Scheme == load.SchemeHTTPS {
			scheme = "https"
		}
		if s := strings.ToLower(strings.TrimSpace(spec.Options["scheme"])); s == "http" || s == "https" {
			scheme = s
		}
		baseURL := scheme + "://" + parsed.Host
		rc, rerr := p.getRESTCatalog(baseURL, spec, principal)
		if rerr != nil {
			return nil, rerr
		}
		snap, err = rc.LoadTable(ctx, catalog.TableIdent{
			Namespace: parsed.Namespace,
			Name:      parsed.Table,
		}, loadOpts)
		if err != nil {
			return nil, err
		}

		// Open underlying data store for snap.Location (and authorize via PolicyGuard).
		loc := snap.Location
		if loc == "" {
			loc = snap.ManifestListPath
		}
		store, bucket, isLocal, closeStore, err = p.openStoreForLocation(ctx, principal, loc, spec, snap.VendedCredentials)
		if err != nil {
			return nil, err
		}
	} else if res.Scheme == load.SchemeLocal || parsed.IsLocal {
		isLocal = true
		localPath := res.LocalPath
		if localPath == "" {
			localPath = parsed.Key
		}
		store = &catalog.LocalFileStore{}
		direct := &catalog.DirectS3Catalog{
			Store: store,
			Cache: p.icebergCache,
		}
		snap, err = direct.LoadTable(ctx, catalog.TableIdent{Location: "file://" + filepath.ToSlash(localPath)}, loadOpts)
		if err != nil {
			return nil, err
		}
	} else {
		bucket = res.Bucket
		store, err = p.s3Factory(ctx, bucket, spec.Endpoint, spec.Region, spec.Anonymous)
		if err != nil {
			return nil, err
		}
		closeStore = store.Close
		direct := &catalog.DirectS3Catalog{
			Store:  store,
			Bucket: bucket,
			Cache:  p.icebergCache,
		}
		snap, err = direct.LoadTable(ctx, catalog.TableIdent{Location: "s3://" + bucket + "/" + res.Key}, loadOpts)
		if err != nil {
			_ = store.Close()

			return nil, err
		}
	}

	tasks, stats, err := catalog.PlanScan(ctx, snap, store, bucket, "", p.icebergCache, loadOpts)
	if err != nil {
		if closeStore != nil {
			_ = closeStore()
		}

		return nil, err
	}
	if dst := planStatsFrom(ctx); dst != nil {
		*dst = stats
	}

	return OpenIceberg(ctx, tasks, snap, IcebergSourceOptions{
		Store:          store,
		Bucket:         bucket,
		IsLocal:        isLocal,
		BinaryAsString: spec.BinaryAsString,
		TimeFields:     spec.TimeFields,
		MetaCache:      p.metaCache,
		IcebergCache:   p.icebergCache,
		L1Cache:        p.l1Cache,
		NVMeCache:      p.nvmeCache,
		Filter:         filter,
		CloseStore:     closeStore,
	})
}

func (p *IcebergProvider) openStoreForLocation(
	ctx context.Context,
	principal auth.KeyInfo,
	loc string,
	spec lake.ExternalTableSpec,
	vended *catalog.S3Credentials,
) (store objstore.Store, bucket string, isLocal bool, closeFn func() error, err error) {
	if loc == "" {
		return nil, "", false, nil, errors.New("parquetscan: iceberg REST table returned empty location")
	}
	lower := strings.ToLower(loc)
	if strings.HasPrefix(lower, "file://") || strings.HasPrefix(loc, "/") {
		checkURI := loc
		if !strings.HasPrefix(lower, "file://") {
			checkURI = "file://" + filepath.ToSlash(loc)
		}
		if _, err := p.guard.AuthorizeSource(ctx, principal, checkURI); err != nil {
			return nil, "", false, nil, err
		}

		return &catalog.LocalFileStore{}, "", true, nil, nil
	}

	if _, err := p.guard.AuthorizeSource(ctx, principal, loc); err != nil {
		return nil, "", false, nil, err
	}
	b, _ := splitS3URI(loc, "", "")
	if b == "" {
		return nil, "", false, nil, fmt.Errorf("parquetscan: invalid iceberg table location %q", loc)
	}
	if vended != nil && vended.AccessKeyID != "" && vended.SecretAccessKey != "" {
		ep := vended.Endpoint
		if ep == "" {
			ep = spec.Endpoint
		}
		rg := vended.Region
		if rg == "" {
			rg = spec.Region
		}
		st, serr := s3.New(ctx, s3.Config{
			Bucket:          b,
			Endpoint:        ep,
			Region:          rg,
			AccessKeyID:     vended.AccessKeyID,
			SecretAccessKey: vended.SecretAccessKey,
			SessionToken:    vended.SessionToken,
			ForcePathStyle:  vended.ForcePathStyle,
		})
		if serr != nil {
			return nil, "", false, nil, serr
		}

		return st, b, false, st.Close, nil
	}

	ep := spec.Endpoint
	rg := spec.Region
	if vended != nil {
		if ep == "" {
			ep = vended.Endpoint
		}
		if rg == "" {
			rg = vended.Region
		}
	}
	st, serr := p.s3Factory(ctx, b, ep, rg, spec.Anonymous)
	if serr != nil {
		return nil, "", false, nil, serr
	}

	return st, b, false, st.Close, nil
}

func (p *IcebergProvider) getRESTCatalog(baseURL string, spec lake.ExternalTableSpec, principal auth.KeyInfo) (*catalog.RESTCatalog, error) {
	opts := spec.Options
	key := baseURL + "\x00" + opts["warehouse"] + "\x00" + opts["prefix"] + "\x00" +
		opts["bearer_token"] + "\x00" + opts["oauth2_client_id"] + "\x00" + opts["oauth2_token_url"]

	p.restMu.Lock()
	if rc, ok := p.restClients[key]; ok {
		p.restMu.Unlock()

		return rc, nil
	}
	p.restMu.Unlock()

	httpClient := p.httpClient
	if httpClient == nil {
		guard := p.guard
		httpClient = &http.Client{
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 10 {
					return fmt.Errorf("%w: too many redirects", load.ErrForbidden)
				}
				if guard != nil {
					if _, err := guard.AuthorizeSource(req.Context(), principal, req.URL.String()); err != nil {
						return fmt.Errorf("%w: redirect to %s blocked: %v", load.ErrForbidden, req.URL.String(), err)
					}
				}

				return nil
			},
		}
	}

	rc, err := catalog.NewRESTCatalog(catalog.RESTCatalogConfig{
		BaseURL:            baseURL,
		Warehouse:          opts["warehouse"],
		Prefix:             opts["prefix"],
		BearerToken:        opts["bearer_token"],
		OAuth2ClientID:     opts["oauth2_client_id"],
		OAuth2ClientSecret: opts["oauth2_client_secret"],
		OAuth2Scope:        opts["oauth2_scope"],
		OAuth2TokenURL:     opts["oauth2_token_url"],
		HTTPClient:         httpClient,
		Cache:              p.icebergCache,
		StoreFactory: func(ctx context.Context, bucket string, creds *catalog.S3Credentials) (objstore.Store, error) {
			if bucket == "" {
				return &catalog.LocalFileStore{}, nil
			}
			if creds != nil && creds.AccessKeyID != "" && creds.SecretAccessKey != "" {
				return s3.New(ctx, s3.Config{
					Bucket:          bucket,
					Endpoint:        creds.Endpoint,
					Region:          creds.Region,
					AccessKeyID:     creds.AccessKeyID,
					SecretAccessKey: creds.SecretAccessKey,
					SessionToken:    creds.SessionToken,
					ForcePathStyle:  creds.ForcePathStyle,
				})
			}

			return p.s3Factory(ctx, bucket, spec.Endpoint, spec.Region, spec.Anonymous)
		},
	})
	if err != nil {
		return nil, err
	}

	p.restMu.Lock()
	if existing, ok := p.restClients[key]; ok {
		p.restMu.Unlock()

		return existing, nil
	}
	p.restClients[key] = rc
	p.restMu.Unlock()

	return rc, nil
}
