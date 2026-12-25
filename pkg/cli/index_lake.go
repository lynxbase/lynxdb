package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

type indexLakeOptions struct {
	indexPrefix    string
	indexDir       string
	workers        int
	maxMemory      string
	maxOverhead    float64
	vblockRows     uint32
	puffin         bool
	dryRun         bool
	remote         bool
	wait           bool
	endpoint       string
	region         string
	indexEndpoint  string
	indexRegion    string
	forcePathStyle bool
	anonymous      bool
	binaryAsString bool
	timeFields     []string
}

func newIndexLakeCmd() *cobra.Command {
	var opts indexLakeOptions

	cmd := &cobra.Command{
		Use:   "index-lake <s3-prefix-or-iceberg-uri>",
		Short: "Index external Parquet or Iceberg objects into .lxidx sidecars",
		Long: `Index immutable Apache Parquet or Apache Iceberg objects on S3 in place
into .lxidx sidecars under a deterministic 4-hex-sharded shadow prefix without
modifying the source bucket.

Runs embedded in the CLI by default (no running server required). Pass --remote
(or an explicit --server) to submit an asynchronous indexing job to a running
LynxDB server via POST /api/v1/lake/index, pollable with lynxdb jobs.`,
		Example: `  lynxdb index-lake s3://my-lake/otel/ --index-prefix s3://my-indexes/otel/
  lynxdb index-lake s3://my-lake/otel/ --index-dir /var/lib/lynxdb/lake-indexes/otel
  lynxdb index-lake s3://my-lake/otel/ --index-prefix s3://my-indexes/otel/ --workers 16 --max-memory 2gb
  lynxdb index-lake s3://my-lake/iceberg/data/ --index-prefix s3://my-indexes/iceberg/ --puffin
  lynxdb index-lake s3://my-lake/otel/ --index-prefix s3://my-indexes/otel/ --remote --wait`,
		Args: func(_ *cobra.Command, args []string) error {
			if len(args) != 1 {
				return usageError("index-lake requires exactly one source URI argument (for example s3://bucket/prefix/)")
			}

			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return runIndexLake(cmd, args[0], opts)
		},
	}

	f := cmd.Flags()
	f.StringVar(&opts.indexPrefix, "index-prefix", "", "Destination shadow S3 prefix for .lxidx sidecars and manifest (mutually exclusive with --index-dir)")
	f.StringVar(&opts.indexDir, "index-dir", "", "Local filesystem directory for .lxidx sidecars and manifest (mutually exclusive with --index-prefix)")
	f.IntVar(&opts.workers, "workers", 16, "Maximum concurrent file indexing workers")
	f.StringVar(&opts.maxMemory, "max-memory", "2gb", "Aggregate memory budget across indexing workers (e.g. 512mb, 2gb)")
	f.Float64Var(&opts.maxOverhead, "max-overhead", lxidx.DefaultMaxOverheadRatio, "Maximum .lxidx byte overhead relative to source Parquet size")
	f.Uint32Var(&opts.vblockRows, "vblock-rows", lxidx.DefaultVBlockRows, "Target rows per non-straddling virtual block (4096..65536)")
	f.BoolVar(&opts.puffin, "puffin", false, "Wrap emitted LXIX v1 sidecars in Apache Iceberg Puffin (PFA1) containers")
	f.BoolVar(&opts.dryRun, "dry-run", false, "Scan and check manifest without building or uploading sidecars")
	f.BoolVar(&opts.remote, "remote", false, "Dispatch an asynchronous indexing job to --server instead of running locally")
	f.BoolVar(&opts.wait, "wait", false, "Wait for a remote indexing job to finish before returning")
	f.StringVar(&opts.endpoint, "endpoint", "", "Custom S3 endpoint URL for source bucket (MinIO, R2, GCS)")
	f.StringVar(&opts.region, "region", "", "AWS region for source bucket")
	f.StringVar(&opts.indexEndpoint, "index-endpoint", "", "Custom S3 endpoint URL for --index-prefix (defaults to --endpoint)")
	f.StringVar(&opts.indexRegion, "index-region", "", "AWS region for --index-prefix (defaults to --region)")
	f.BoolVar(&opts.forcePathStyle, "force-path-style", false, "Use path-style S3 URLs")
	f.BoolVar(&opts.anonymous, "anonymous", false, "Send unsigned S3 requests")
	f.BoolVar(&opts.binaryAsString, "binary-as-string", false, "Read unannotated Parquet binary columns as UTF-8 text")
	f.StringSliceVar(&opts.timeFields, "time-field", nil, "Parquet column names to use as event timestamp")

	return cmd
}

func validateIndexLakeOptions(sourceURI string, opts indexLakeOptions) (srcBucket, srcPrefix, idxBucket, idxPrefix string, maxMem int64, err error) {
	srcBucket, srcPrefix, err = indexer.ParseS3Prefix(sourceURI)
	if err != nil {
		return "", "", "", "", 0, usageError(fmt.Sprintf("invalid source URI: %v", err))
	}
	hasPrefix := strings.TrimSpace(opts.indexPrefix) != ""
	hasDir := strings.TrimSpace(opts.indexDir) != ""
	if !hasPrefix && !hasDir {
		return "", "", "", "", 0, usageError("specify exactly one of --index-prefix or --index-dir")
	}
	if hasPrefix && hasDir {
		return "", "", "", "", 0, usageError("--index-prefix and --index-dir are mutually exclusive")
	}
	if hasDir {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(opts.indexDir)), "file://") {
			return "", "", "", "", 0, usageError("--index-dir must be a filesystem path, not a file:// URI")
		}
	} else {
		idxBucket, idxPrefix, err = indexer.ParseS3Prefix(opts.indexPrefix)
		if err != nil {
			return "", "", "", "", 0, usageError(fmt.Sprintf("invalid --index-prefix: %v", err))
		}
	}
	if opts.workers <= 0 {
		return "", "", "", "", 0, usageError(fmt.Sprintf("--workers must be positive (got %d)", opts.workers))
	}
	bs, perr := config.ParseByteSize(opts.maxMemory)
	if perr != nil || bs <= 0 {
		return "", "", "", "", 0, usageError(fmt.Sprintf("invalid --max-memory %q", opts.maxMemory))
	}
	if opts.maxOverhead <= 0 || opts.maxOverhead > 1 {
		return "", "", "", "", 0, usageError(fmt.Sprintf("--max-overhead must be in (0, 1] (got %g)", opts.maxOverhead))
	}
	if opts.vblockRows < lxidx.MinVBlockRows || opts.vblockRows > lxidx.MaxVBlockRows {
		return "", "", "", "", 0, usageError(fmt.Sprintf("--vblock-rows must be in [%d..%d] (got %d)",
			lxidx.MinVBlockRows, lxidx.MaxVBlockRows, opts.vblockRows))
	}

	return srcBucket, srcPrefix, idxBucket, idxPrefix, bs.Int64(), nil
}

func runIndexLake(cmd *cobra.Command, sourceURI string, opts indexLakeOptions) error {
	srcBucket, srcPrefix, idxBucket, idxPrefix, maxMem, err := validateIndexLakeOptions(sourceURI, opts)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	useRemote := opts.remote || cmd.Root().PersistentFlags().Changed("server")
	if useRemote {
		return runIndexLakeRemote(ctx, sourceURI, opts)
	}

	return runIndexLakeEmbedded(ctx, srcBucket, srcPrefix, idxBucket, idxPrefix, maxMem, opts)
}

func runIndexLakeRemote(ctx context.Context, sourceURI string, opts indexLakeOptions) error {
	job, err := apiClient().StartLakeIndex(ctx, client.LakeIndexRequest{
		SourceURI:      sourceURI,
		IndexPrefix:    opts.indexPrefix,
		IndexDir:       opts.indexDir,
		Endpoint:       opts.endpoint,
		Region:         opts.region,
		IndexEndpoint:  opts.indexEndpoint,
		IndexRegion:    opts.indexRegion,
		ForcePathStyle: opts.forcePathStyle,
		Anonymous:      opts.anonymous,
		Workers:        opts.workers,
		MaxMemory:      opts.maxMemory,
		MaxOverhead:    opts.maxOverhead,
		VBlockRows:     opts.vblockRows,
		Puffin:         opts.puffin,
		DryRun:         opts.dryRun,
		BinaryAsString: opts.binaryAsString,
		TimeFields:     opts.timeFields,
	})
	if err != nil {
		return err
	}

	if !opts.wait {
		if jsonOutput() {
			return printJSON(job)
		}
		destKey, destVal := "index_prefix", job.IndexPrefix
		if destVal == "" && job.IndexDir != "" {
			destKey, destVal = "index_dir", job.IndexDir
		}
		rows := [][2]any{
			{"job_id", job.JobID},
			{"status", job.Status},
			{"source_uri", job.SourceURI},
			{destKey, destVal},
		}
		if err := renderKeyValues(os.Stdout, rows, ui.Stdout); err != nil {
			return err
		}
		printHint("Poll with: lynxdb jobs %s", job.JobID)

		return nil
	}

	summary, err := apiClient().PollLakeIndexJob(ctx, job.JobID)
	if err != nil {
		return err
	}

	return renderIndexLakeSummary(summary)
}

func runIndexLakeEmbedded(
	ctx context.Context,
	srcBucket, srcPrefix, idxBucket, idxPrefix string,
	maxMem int64,
	opts indexLakeOptions,
) error {
	idxEndpoint := opts.indexEndpoint
	if idxEndpoint == "" {
		idxEndpoint = opts.endpoint
	}
	idxRegion := opts.indexRegion
	if idxRegion == "" {
		idxRegion = opts.region
	}

	srcClient, err := s3.New(ctx, s3.Config{
		Bucket:         srcBucket,
		Endpoint:       opts.endpoint,
		Region:         opts.region,
		ForcePathStyle: opts.forcePathStyle,
		Anonymous:      opts.anonymous,
		AllowAnonymous: opts.anonymous,
	})
	if err != nil {
		return fmt.Errorf("init source s3 store: %w", err)
	}
	defer func() { _ = srcClient.Close() }()

	var idxStore objstore.Store
	if strings.TrimSpace(opts.indexDir) != "" {
		lfs, lerr := objstore.NewLocalFSStore(opts.indexDir)
		if lerr != nil {
			return fmt.Errorf("init local index store: %w", lerr)
		}
		idxStore = lfs
	} else {
		idxClient, ierr := s3.New(ctx, s3.Config{
			Bucket:         idxBucket,
			Endpoint:       idxEndpoint,
			Region:         idxRegion,
			ForcePathStyle: opts.forcePathStyle,
			Anonymous:      opts.anonymous,
			AllowAnonymous: opts.anonymous,
		})
		if ierr != nil {
			return fmt.Errorf("init index s3 store: %w", ierr)
		}
		idxStore = idxClient
	}
	defer func() { _ = idxStore.Close() }()

	summary, runErr := indexer.IndexLake(ctx, indexer.IndexLakeConfig{
		SourceStore:      srcClient,
		IndexStore:       idxStore,
		SourceBucket:     srcBucket,
		SourcePrefix:     srcPrefix,
		IndexBucket:      idxBucket,
		IndexPrefix:      idxPrefix,
		IndexKeyPrefix:   idxPrefix,
		Workers:          opts.workers,
		MaxMemory:        maxMem,
		MaxOverheadRatio: opts.maxOverhead,
		VBlockRows:       opts.vblockRows,
		Puffin:           opts.puffin,
		DryRun:           opts.dryRun,
		BinaryAsString:   opts.binaryAsString,
		TimeFields:       opts.timeFields,
	})
	if summary != nil {
		if rerr := renderIndexLakeSummary(summary); rerr != nil && runErr == nil {
			runErr = rerr
		}
	}
	if runErr != nil {
		return runErr
	}
	if summary != nil && summary.FilesFailed > 0 {
		return fmt.Errorf("%d of %d lake files failed to index", summary.FilesFailed, summary.FilesScanned)
	}

	return nil
}

func renderIndexLakeSummary(sum *indexer.Summary) error {
	if sum == nil {
		return nil
	}
	if jsonOutput() {
		return printJSON(sum)
	}

	rows := [][2]any{
		{"files_scanned", sum.FilesScanned},
		{"files_indexed", sum.FilesIndexed},
		{"files_skipped_existing", sum.FilesSkippedExisting},
		{"files_raced_412", sum.FilesRaced412},
		{"files_failed", sum.FilesFailed},
		{"source_bytes", sum.SourceBytes},
		{"sidecar_bytes", sum.SidecarBytes},
		{"overhead_ratio", fmt.Sprintf("%.4f", sum.OverheadRatio)},
		{"throughput_mb_s", fmt.Sprintf("%.2f", sum.ThroughputMBS)},
		{"peak_rss_bytes", sum.PeakRSSBytes},
		{"s3_gets", sum.S3Gets},
		{"s3_puts", sum.S3Puts},
	}
	if humanOutputActive() {
		rows = [][2]any{
			{"Files Scanned", formatCount(sum.FilesScanned)},
			{"Files Indexed", formatCount(sum.FilesIndexed)},
			{"Files Skipped", formatCount(sum.FilesSkippedExisting)},
			{"Files Raced (412)", formatCount(sum.FilesRaced412)},
			{"Files Failed", formatCount(sum.FilesFailed)},
			{"Source Bytes", formatBytes(sum.SourceBytes)},
			{"Sidecar Bytes", formatBytes(sum.SidecarBytes)},
			{"Overhead Ratio", fmt.Sprintf("%.2f%%", sum.OverheadRatio*100)},
			{"Throughput", fmt.Sprintf("%.1f MB/s", sum.ThroughputMBS)},
			{"Peak RSS", formatBytes(sum.PeakRSSBytes)},
			{"S3 GETs", formatCount(sum.S3Gets)},
			{"S3 PUTs", formatCount(sum.S3Puts)},
		}
	}

	return renderKeyValues(os.Stdout, rows, ui.Stdout)
}
