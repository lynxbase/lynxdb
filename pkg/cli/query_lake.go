package cli

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	lakeexec "github.com/lynxbase/lynxdb/pkg/lake/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/stats"
	"github.com/lynxbase/lynxdb/pkg/timerange"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type lakeQueryOptions struct {
	query          string
	dialect        query.Dialect
	limit          int
	earliest       string
	latest         string
	outputFile     string
	failEmpty      bool
	analyze        bool
	binaryAsString bool

	lakeURI        string
	indexPrefix    string
	indexDir       string
	snapshotID     int64
	noSidecar      bool
	workers        int
	endpoint       string
	region         string
	indexEndpoint  string
	indexRegion    string
	forcePathStyle bool
	anonymous      bool
	cacheDir       string
	timeFields     []string
}

func registerLakeQueryFlags(f *pflag.FlagSet, opts *lakeQueryOptions) {
	f.StringVar(&opts.lakeURI, "lake", "", "Query an external S3 Parquet prefix or Apache Iceberg table URI directly")
	f.StringVar(&opts.indexPrefix, "index-prefix", "", "Shadow S3 prefix containing .lxidx sidecars and manifest for --lake")
	f.StringVar(&opts.indexDir, "index-dir", "", "Local directory containing .lxidx sidecars and manifest for --lake")
	f.Int64Var(&opts.snapshotID, "lake-snapshot", 0, "Apache Iceberg snapshot ID to query (0 selects current snapshot)")
	f.BoolVar(&opts.noSidecar, "no-sidecar", false, "Disable .lxidx sidecars and scan raw Parquet via Tier 2 (for A/B comparison)")
	f.IntVar(&opts.workers, "workers", 0, "Maximum concurrent lake query workers (0 defaults to GOMAXPROCS)")
	f.StringVar(&opts.endpoint, "endpoint", "", "Custom S3 endpoint URL for --lake source bucket (MinIO, R2, GCS)")
	f.StringVar(&opts.region, "region", "", "AWS region for --lake source bucket")
	f.StringVar(&opts.indexEndpoint, "index-endpoint", "", "Custom S3 endpoint URL for --index-prefix (defaults to --endpoint)")
	f.StringVar(&opts.indexRegion, "index-region", "", "AWS region for --index-prefix (defaults to --region)")
	f.BoolVar(&opts.forcePathStyle, "force-path-style", false, "Use path-style S3 URLs for --lake")
	f.BoolVar(&opts.anonymous, "anonymous", false, "Send unsigned S3 requests for --lake")
	f.StringVar(&opts.cacheDir, "cache-dir", "", "Local NVMe L2 cache directory for --lake (empty disables disk cache)")
	f.StringSliceVar(&opts.timeFields, "time-field", nil, "Parquet column names to use as event timestamp for --lake")
}

func validateLakeQueryOptions(opts lakeQueryOptions) (srcBucket, idxBucket, idxPrefix string, err error) {
	srcBucket, _, err = indexer.ParseS3Prefix(opts.lakeURI)
	if err != nil {
		return "", "", "", usageError(fmt.Sprintf("invalid --lake URI: %v", err))
	}
	if opts.snapshotID < 0 {
		return "", "", "", usageError(fmt.Sprintf("--lake-snapshot must be non-negative (got %d)", opts.snapshotID))
	}
	if opts.workers < 0 {
		return "", "", "", usageError(fmt.Sprintf("--workers must be non-negative (got %d)", opts.workers))
	}
	hasPrefix := strings.TrimSpace(opts.indexPrefix) != ""
	hasDir := strings.TrimSpace(opts.indexDir) != ""
	if hasPrefix && hasDir {
		return "", "", "", usageError("--index-prefix and --index-dir are mutually exclusive")
	}
	if hasDir && strings.HasPrefix(strings.ToLower(strings.TrimSpace(opts.indexDir)), "file://") {
		return "", "", "", usageError("--index-dir must be a filesystem path, not a file:// URI")
	}
	if hasPrefix {
		idxBucket, idxPrefix, err = indexer.ParseS3Prefix(opts.indexPrefix)
		if err != nil {
			return "", "", "", usageError(fmt.Sprintf("invalid --index-prefix: %v", err))
		}
	}

	return srcBucket, idxBucket, idxPrefix, nil
}

func runQueryLake(ctx context.Context, opts lakeQueryOptions) error {
	srcBucket, idxBucket, idxPrefix, err := validateLakeQueryOptions(opts)
	if err != nil {
		return err
	}
	if done, err := checkLocalQuery(opts.query, query.Options{DefaultSource: database.DefaultSource, Dialect: opts.dialect}); done || err != nil {
		return err
	}

	defer mem.BoundGarbage(queryGarbageAllowance(mem.PhysicalMemory()))()

	srcClient, err := s3.New(ctx, s3.Config{
		Bucket:         srcBucket,
		Endpoint:       opts.endpoint,
		Region:         opts.region,
		ForcePathStyle: opts.forcePathStyle,
		Anonymous:      opts.anonymous,
		AllowAnonymous: opts.anonymous,
	})
	if err != nil {
		return fmt.Errorf("init lake source s3 store: %w", err)
	}
	defer func() { _ = srcClient.Close() }()

	var idxStore objstore.Store
	var reg indexer.SidecarRegistry
	if strings.TrimSpace(opts.indexDir) != "" && !opts.noSidecar {
		lfs, err := objstore.NewLocalFSStore(opts.indexDir)
		if err != nil {
			return fmt.Errorf("init local lake index store: %w", err)
		}
		defer func() { _ = lfs.Close() }()
		idxStore = lfs

		reg, err = indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
			Store: lfs,
		})
		if err != nil {
			return fmt.Errorf("init local sidecar registry: %w", err)
		}
	} else if idxBucket != "" && !opts.noSidecar {
		idxEndpoint := opts.indexEndpoint
		if idxEndpoint == "" {
			idxEndpoint = opts.endpoint
		}
		idxRegion := opts.indexRegion
		if idxRegion == "" {
			idxRegion = opts.region
		}
		idxClient, err := s3.New(ctx, s3.Config{
			Bucket:         idxBucket,
			Endpoint:       idxEndpoint,
			Region:         idxRegion,
			ForcePathStyle: opts.forcePathStyle,
			Anonymous:      opts.anonymous,
			AllowAnonymous: opts.anonymous,
		})
		if err != nil {
			return fmt.Errorf("init lake index s3 store: %w", err)
		}
		defer func() { _ = idxClient.Close() }()
		idxStore = idxClient

		reg, err = indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
			Store:       idxClient,
			IndexBucket: idxBucket,
			IndexPrefix: idxPrefix,
			KeyPrefix:   idxPrefix,
		})
		if err != nil {
			return fmt.Errorf("init sidecar registry: %w", err)
		}
	}

	var l1 *cache.L1Cache
	var l2 *cache.NVMeCache
	l1, err = cache.NewL1(cache.L1Config{ObjectStoreURI: opts.lakeURI})
	if err != nil {
		return fmt.Errorf("init lake l1 cache: %w", err)
	}
	if l1 != nil {
		defer l1.Close()
	}
	if strings.TrimSpace(opts.cacheDir) != "" {
		l2, err = cache.OpenNVMe(cache.NVMeConfig{Dir: opts.cacheDir})
		if err != nil {
			return fmt.Errorf("init lake nvme cache: %w", err)
		}
		if l2 != nil {
			defer func() { _ = l2.Close() }()
		}
	}

	return executeLakeQuery(ctx, srcBucket, srcClient, idxStore, reg, l1, l2, opts)
}

func executeLakeQuery(
	ctx context.Context,
	srcBucket string,
	srcStore objstore.Store,
	idxStore objstore.Store,
	reg indexer.SidecarRegistry,
	l1 *cache.L1Cache,
	l2 *cache.NVMeCache,
	opts lakeQueryOptions,
) error {
	start := time.Now()
	st := &stats.QueryStats{}

	compileStart := time.Now()
	c, err := query.CompileWith(opts.query, query.Options{DefaultSource: database.DefaultSource, Dialect: opts.dialect})
	if err != nil {
		return compileError(opts.query, err)
	}
	now := time.Now()
	plan, err := irplan.Plan(c.Plan, irplan.Options{Now: now, Ctx: ctx})
	if err != nil {
		return fmt.Errorf("plan lake query: %w", err)
	}
	if opts.earliest != "" || opts.latest != "" {
		tr, err := timerange.ParseOptionalRange(opts.earliest, opts.latest, now)
		if err != nil {
			return err
		}
		if tr != nil {
			applyTimeRangeToExecPlan(plan, tr.Earliest, tr.Latest)
		}
	}
	st.ParseDuration = time.Since(compileStart)

	tel := &lakeexec.QueryTelemetry{}
	lakeSrc := &lakeexec.LakeSource{
		Catalog: &catalog.AutoCatalog{
			Store:  srcStore,
			Bucket: srcBucket,
		},
		Registry:        reg,
		SourceStore:     srcStore,
		IndexStore:      idxStore,
		TableURI:        opts.lakeURI,
		SnapshotID:      opts.snapshotID,
		L1Cache:         l1,
		L2Cache:         l2,
		DisableSidecars: opts.noSidecar,
		BinaryAsString:  opts.binaryAsString,
		TimeFields:      opts.timeFields,
		Telemetry:       tel,
	}

	execStart := time.Now()
	res, err := exec.RunLake(ctx, lakeSrc, plan, exec.Options{Workers: opts.workers})
	if err != nil {
		return err
	}
	st.ExecDuration = time.Since(execStart)
	st.TotalDuration = time.Since(start)
	st.ScannedRows = res.Stats.RowsMatched

	if wantsStreamingParquetExport(opts.outputFile) {
		if err := exportLakeExecResult(ctx, res, c.Plan.Schema(), opts.outputFile, opts.limit, opts.failEmpty, opts.analyze, st); err != nil {
			return err
		}
	} else {
		rows := execResultToMaps(ctx, res)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if opts.limit > 0 && len(rows) > opts.limit {
			rows = rows[:opts.limit]
		}

		if len(rows) == 0 {
			if opts.failEmpty {
				printMeta("No results found.")

				return noResultsError{}
			}
			printHint("No results. Try a broader query.")
		}

		if err := printLocalResults(rows, nil, st, opts.outputFile, opts.analyze); err != nil {
			return err
		}
	}

	if (opts.analyze || globalVerbose) && !globalQuiet {
		fmt.Fprintf(os.Stderr, "lake: tier0_blocks=%d tier1_blocks=%d tier2_blocks=%d s3_gets=%d s3_bytes=%d parquet_gets=%d parquet_bytes=%d sidecar_gets=%d fallbacks(missing=%d,etag=%d,corrupt=%d)\n",
			tel.Tier0Blocks.Load(), tel.Tier1Blocks.Load(), tel.Tier2Blocks.Load(),
			tel.S3Gets.Load(), tel.S3Bytes.Load(),
			tel.ParquetGets.Load(), tel.ParquetBytes.Load(),
			tel.SidecarGets.Load(),
			tel.FallbackMissing.Load(), tel.FallbackETagDrift.Load(), tel.FallbackCorrupt.Load(),
		)
	}

	return nil
}

func applyTimeRangeToExecPlan(plan exec.Node, from, to time.Time) {
	if from.IsZero() && to.IsZero() {
		return
	}
	var scan *exec.Scan
	for cur := plan; cur != nil; {
		switch n := cur.(type) {
		case *exec.Scan:
			scan = n
			cur = nil
		case *exec.Aggregate:
			cur = n.Input
		case *exec.Filter:
			cur = n.Input
		case *exec.Project:
			cur = n.Input
		case *exec.Sort:
			cur = n.Input
		default:
			cur = nil
		}
	}
	if scan == nil {
		return
	}
	var bounds []*exec.Expr
	var tr ir.TimeRange
	if !from.IsZero() {
		tr.Earliest = ir.AbsoluteBound(from)
	}
	if !to.IsZero() {
		tr.Latest = ir.AbsoluteBound(to)
	}
	hasLo, lo, hasHi, hi, empty := tr.ResolveNanos(time.Time{})
	if empty {
		bounds = append(bounds, exec.Bool(false))
	} else {
		if hasLo {
			bounds = append(bounds, &exec.Expr{
				Op: exec.OpGe,
				Args: []*exec.Expr{
					exec.ColumnExpr(part.TimePath, vec.KindInt),
					{Op: exec.OpLiteral, Value: exec.Value{Kind: vec.KindInt, Int: lo}},
				},
			})
		}
		if hasHi {
			bounds = append(bounds, &exec.Expr{
				Op: exec.OpLt,
				Args: []*exec.Expr{
					exec.ColumnExpr(part.TimePath, vec.KindInt),
					{Op: exec.OpLiteral, Value: exec.Value{Kind: vec.KindInt, Int: hi}},
				},
			})
		}
	}
	if scan.Filter != nil {
		bounds = append(bounds, scan.Filter)
	}
	if len(bounds) == 1 {
		scan.Filter = bounds[0]
	} else if len(bounds) > 1 {
		scan.Filter = &exec.Expr{Op: exec.OpAnd, Args: bounds}
	}
}

func execResultToMaps(ctx context.Context, res *exec.Result) []map[string]interface{} {
	if res == nil || res.Rows == 0 {
		return nil
	}
	rows := make([]map[string]interface{}, 0, res.Rows)
	for r := range res.Rows {
		if r&1023 == 0 && ctx.Err() != nil {
			return nil
		}
		m := make(map[string]interface{}, len(res.Columns))
		for c, col := range res.Columns {
			v := res.Value(r, c)
			switch v.Kind {
			case vec.KindBool:
				m[col.Name] = v.Bool
			case vec.KindInt:
				if col.Name == part.TimePath {
					m[col.Name] = time.Unix(0, v.Int).UTC().Format(time.RFC3339Nano)
				} else {
					m[col.Name] = v.Int
				}
			case vec.KindFloat:
				m[col.Name] = v.Float
			case vec.KindString, vec.KindVariant:
				m[col.Name] = string(v.Bytes)
			case vec.KindNull:
				m[col.Name] = nil
			default:
				if !col.Field {
					m[col.Name] = nil
				}
			}
		}
		rows = append(rows, m)
	}

	return rows
}
