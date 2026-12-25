package cli

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/export"
	pqexport "github.com/lynxbase/lynxdb/pkg/export/parquet"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/stats"
)

func isS3Output(path string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(path)), "s3://")
}

func wantsStreamingParquetExport(outputFile string) bool {
	return output.Format(globalFormat) == output.FormatParquet || isS3Output(outputFile)
}

func openCLIExportSink(ctx context.Context, outputFile string, format string, preferSingleFile bool) (export.Sink, bool, func(), error) {
	if outputFile == "" {
		return export.NewWriterSink(os.Stdout, "stdout"), true, func() {}, nil
	}
	resolved, err := export.ParseDestination(outputFile)
	if err != nil {
		return nil, false, func() {}, err
	}
	switch resolved.Scheme {
	case export.SchemeLocal:
		trailingSlash := strings.HasSuffix(outputFile, "/") || strings.HasSuffix(outputFile, string(os.PathSeparator))
		if resolved.SingleFile || (preferSingleFile && !trailingSlash) {
			sink, err := export.NewLocalFileSink(resolved.LocalPath)
			if err != nil {
				return nil, false, func() {}, err
			}
			return sink, true, func() {}, nil
		}
		sink, err := export.NewLocalDirSink(resolved.LocalPath)
		if err != nil {
			return nil, false, func() {}, err
		}
		return sink, false, func() {}, nil
	case export.SchemeS3:
		st, err := s3.New(ctx, s3.Config{Bucket: resolved.Bucket})
		if err != nil {
			return nil, false, func() {}, fmt.Errorf("init export s3 store: %w", err)
		}
		cleanup := func() { _ = st.Close() }
		ct := "application/vnd.apache.parquet"
		if format == export.FormatNDJSON {
			ct = "application/x-ndjson"
		}
		sink, err := export.NewS3MultipartSink(export.S3SinkOptions{
			Store:        st,
			Prefix:       resolved.Prefix,
			SingleObject: resolved.SingleFile,
			Budget:       mem.BudgetFrom(ctx),
			ContentType:  ct,
		})
		if err != nil {
			cleanup()
			return nil, false, func() {}, err
		}
		return sink, resolved.SingleFile, cleanup, nil
	default:
		return nil, false, func() {}, fmt.Errorf("unsupported export destination %q", outputFile)
	}
}

// streamLocalParquetDB streams a local database query directly through
// pkg/export/parquet without materializing []map[string]interface{}.
func streamLocalParquetDB(
	ctx context.Context,
	db *database.DB,
	c *query.Compiled,
	opts database.QueryOptions,
	lq localQuery,
	st *stats.QueryStats,
	start time.Time,
) error {
	if expNode, ok := c.Plan.Root.(*ir.Export); ok {
		return runLocalIntoDB(ctx, db, c, opts, expNode, st, start, lq.analyze)
	}

	sink, singleFile, cleanup, err := openCLIExportSink(ctx, lq.outputFile, export.FormatParquet, true)
	if err != nil {
		return err
	}
	defer cleanup()

	execCompiled := c
	if lq.limit > 0 {
		cp := *c
		cp.Plan = &ir.Plan{Root: &ir.Limit{Input: c.Plan.Root, Count: int64(lq.limit)}}
		execCompiled = &cp
	}

	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination:          lq.outputFile,
		Compression:          export.CompressionZstd,
		SingleFile:           singleFile,
		WriteSuccessManifest: !singleFile,
	})
	if err != nil {
		return err
	}
	exp.LockInitialSchema(execCompiled.Plan.Schema())

	execStart := time.Now()
	meta, streamErr := db.QueryStreamParallel(ctx, execCompiled, opts, func(workerID int, batch *exec.Result, schema ir.Schema) error {
		return exp.ConsumeBatch(ctx, workerID, batch, schema)
	})
	if streamErr != nil {
		_ = exp.Abort(ctx)
		return compileError(lq.query, streamErr)
	}
	res, err := exp.Finish(ctx, execCompiled.Plan.Schema())
	if err != nil {
		_ = exp.Abort(ctx)
		return fmt.Errorf("format output: %w", err)
	}
	st.ExecDuration = time.Since(execStart)
	st.TotalDuration = time.Since(start)
	st.ResultRows = res.Rows

	return finishCLIExportOutput(res, meta.Warnings, st, lq.failEmpty, lq.analyze)
}

func runLocalIntoDB(
	ctx context.Context,
	db *database.DB,
	c *query.Compiled,
	opts database.QueryOptions,
	expNode *ir.Export,
	st *stats.QueryStats,
	start time.Time,
	analyze bool,
) error {
	format, err := export.NormalizeFormat(expNode.Format)
	if err != nil {
		return err
	}
	comp := expNode.Compression
	if comp == "" && format == export.FormatNDJSON {
		comp = export.CompressionUncompressed
	}
	comp, err = export.NormalizeCompression(comp)
	if err != nil {
		return err
	}

	sink, singleFile, cleanup, err := openCLIExportSink(ctx, expNode.Destination, format, false)
	if err != nil {
		return err
	}
	defer cleanup()

	cp := *c
	cp.Plan = &ir.Plan{Root: expNode.Input}

	var (
		pqExp     *pqexport.Exporter
		ndjsonExp *export.NDJSONExporter
	)
	if format == export.FormatParquet {
		pqExp, err = pqexport.NewExporter(sink, pqexport.Options{
			Destination:          expNode.Destination,
			Compression:          comp,
			PartitionBy:          expNode.PartitionBy,
			MaxFileSize:          expNode.MaxFileSize,
			RowGroupRows:         expNode.RowGroupRows,
			BloomColumns:         expNode.BloomColumns,
			MaxOpenWriters:       expNode.MaxOpenWriters,
			WriteSuccessManifest: expNode.WriteSuccessManifest && !singleFile,
			SingleFile:           singleFile,
		})
		if err != nil {
			return err
		}
		pqExp.LockInitialSchema(cp.Plan.Schema())
	} else {
		ndjsonExp, err = export.NewNDJSONExporter(sink, export.NDJSONOptions{
			Destination:          expNode.Destination,
			Compression:          comp,
			MaxFileSize:          expNode.MaxFileSize,
			WriteSuccessManifest: expNode.WriteSuccessManifest && !singleFile,
			SingleFile:           singleFile,
		})
		if err != nil {
			return err
		}
	}

	execStart := time.Now()
	meta, streamErr := db.QueryStreamParallel(ctx, &cp, opts, func(workerID int, batch *exec.Result, schema ir.Schema) error {
		if pqExp != nil {
			return pqExp.ConsumeBatch(ctx, workerID, batch, schema)
		}
		return ndjsonExp.ConsumeBatch(ctx, workerID, batch, schema)
	})
	if streamErr != nil {
		if pqExp != nil {
			_ = pqExp.Abort(ctx)
		} else {
			_ = ndjsonExp.Abort(ctx)
		}
		return streamErr
	}
	var res export.Result
	if pqExp != nil {
		res, err = pqExp.Finish(ctx, cp.Plan.Schema())
	} else {
		res, err = ndjsonExp.Finish(ctx)
	}
	if err != nil {
		if pqExp != nil {
			_ = pqExp.Abort(ctx)
		} else {
			_ = ndjsonExp.Abort(ctx)
		}
		return err
	}
	st.ExecDuration = time.Since(execStart)
	st.TotalDuration = time.Since(start)
	rows := []map[string]interface{}{{
		"destination": res.Destination,
		"format":      res.Format,
		"compression": res.Compression,
		"rows":        res.Rows,
		"bytes":       res.Bytes,
		"files":       len(res.Parts),
		"manifest":    res.ManifestPath,
	}}
	return printLocalResults(rows, meta.Warnings, st, "", analyze)
}

// streamLocalParquetDirect streams a direct local Parquet scan through
// columnar.StreamParallel -> pkg/export/parquet with zero row-map boxing.
func streamLocalParquetDirect(
	ctx context.Context,
	plan *ir.Plan,
	tables columnar.Tables,
	now time.Time,
	lq localQuery,
	st *stats.QueryStats,
	start time.Time,
) error {
	var expNode *ir.Export
	if n, ok := plan.Root.(*ir.Export); ok {
		expNode = n
		plan = &ir.Plan{Root: n.Input}
	}
	dest := lq.outputFile
	format := export.FormatParquet
	comp := export.CompressionZstd
	var partBy, bloomCols []string
	var maxFileSize, rowGroupRows int64
	var maxOpen int
	writeManifest := false
	if expNode != nil {
		dest = expNode.Destination
		var err error
		if format, err = export.NormalizeFormat(expNode.Format); err != nil {
			return err
		}
		comp = expNode.Compression
		if comp == "" && format == export.FormatNDJSON {
			comp = export.CompressionUncompressed
		}
		if comp, err = export.NormalizeCompression(comp); err != nil {
			return err
		}
		partBy = expNode.PartitionBy
		bloomCols = expNode.BloomColumns
		maxFileSize = expNode.MaxFileSize
		rowGroupRows = expNode.RowGroupRows
		maxOpen = expNode.MaxOpenWriters
		writeManifest = expNode.WriteSuccessManifest
	} else if lq.limit > 0 {
		plan = &ir.Plan{Root: &ir.Limit{Input: plan.Root, Count: int64(lq.limit)}}
	}

	sink, singleFile, cleanup, err := openCLIExportSink(ctx, dest, format, expNode == nil)
	if err != nil {
		return err
	}
	defer cleanup()

	var (
		pqExp     *pqexport.Exporter
		ndjsonExp *export.NDJSONExporter
	)
	if format == export.FormatParquet {
		pqExp, err = pqexport.NewExporter(sink, pqexport.Options{
			Destination:          dest,
			Compression:          comp,
			PartitionBy:          partBy,
			MaxFileSize:          maxFileSize,
			RowGroupRows:         rowGroupRows,
			BloomColumns:         bloomCols,
			MaxOpenWriters:       maxOpen,
			WriteSuccessManifest: (writeManifest || expNode == nil) && !singleFile,
			SingleFile:           singleFile,
		})
		if err != nil {
			return err
		}
		pqExp.LockInitialSchema(plan.Schema())
	} else {
		ndjsonExp, err = export.NewNDJSONExporter(sink, export.NDJSONOptions{
			Destination:          dest,
			Compression:          comp,
			MaxFileSize:          maxFileSize,
			WriteSuccessManifest: writeManifest && !singleFile,
			SingleFile:           singleFile,
		})
		if err != nil {
			return err
		}
	}

	execStart := time.Now()
	meta, streamErr := columnar.StreamParallel(ctx, plan, tables, columnar.Options{
		DefaultSource: database.DefaultSource,
		Now:           now,
	}, func(workerID int, batch *exec.Result, schema ir.Schema) error {
		if pqExp != nil {
			return pqExp.ConsumeBatch(ctx, workerID, batch, schema)
		}
		return ndjsonExp.ConsumeBatch(ctx, workerID, batch, schema)
	})
	if streamErr != nil {
		if pqExp != nil {
			_ = pqExp.Abort(ctx)
		} else {
			_ = ndjsonExp.Abort(ctx)
		}
		return compileError(lq.query, streamErr)
	}
	var res export.Result
	if pqExp != nil {
		res, err = pqExp.Finish(ctx, plan.Schema())
	} else {
		res, err = ndjsonExp.Finish(ctx)
	}
	if err != nil {
		if pqExp != nil {
			_ = pqExp.Abort(ctx)
		} else {
			_ = ndjsonExp.Abort(ctx)
		}
		return fmt.Errorf("format output: %w", err)
	}
	st.ExecDuration = time.Since(execStart)
	st.TotalDuration = time.Since(start)
	st.ResultRows = res.Rows

	if expNode != nil {
		rows := []map[string]interface{}{{
			"destination": res.Destination,
			"format":      res.Format,
			"compression": res.Compression,
			"rows":        res.Rows,
			"bytes":       res.Bytes,
			"files":       len(res.Parts),
			"manifest":    res.ManifestPath,
		}}
		return printLocalResults(rows, meta.Warnings, st, "", lq.analyze)
	}
	return finishCLIExportOutput(res, meta.Warnings, st, lq.failEmpty, lq.analyze)
}

// exportLakeExecResult streams an *exec.Result from RunLake directly into
// pkg/export/parquet without boxing rows into maps.
func exportLakeExecResult(
	ctx context.Context,
	res *exec.Result,
	schema ir.Schema,
	outputFile string,
	limit int,
	failEmpty bool,
	analyze bool,
	st *stats.QueryStats,
) error {
	sink, singleFile, cleanup, err := openCLIExportSink(ctx, outputFile, export.FormatParquet, true)
	if err != nil {
		return err
	}
	defer cleanup()

	if limit > 0 && res != nil && res.Rows > limit {
		res = res.Slice(0, limit)
	}

	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination:          outputFile,
		Compression:          export.CompressionZstd,
		SingleFile:           singleFile,
		WriteSuccessManifest: !singleFile,
	})
	if err != nil {
		return err
	}
	exp.LockInitialSchema(schema)

	serStart := time.Now()
	if res != nil && res.Rows > 0 {
		if err := exp.ConsumeBatch(ctx, 0, res, schema); err != nil {
			_ = exp.Abort(ctx)
			return fmt.Errorf("format output: %w", err)
		}
	}
	out, err := exp.Finish(ctx, schema)
	if err != nil {
		_ = exp.Abort(ctx)
		return fmt.Errorf("format output: %w", err)
	}
	st.SerializeDuration = time.Since(serStart)
	st.ResultRows = out.Rows

	return finishCLIExportOutput(out, nil, st, failEmpty, analyze)
}

func finishCLIExportOutput(res export.Result, warnings []string, st *stats.QueryStats, failEmpty, analyze bool) error {
	if len(res.StringFields) > 0 {
		printWarning("fields written as strings: %s", strings.Join(res.StringFields, ", "))
	}
	if res.Rows == 0 {
		if failEmpty {
			printQueryWarnings(warnings)
			printMeta("No results found.")
			return noResultsError{}
		}
		printHint("No results. Try a broader query.")
	}
	printQueryWarnings(warnings)
	if analyze {
		if isJSONFormat() {
			return stats.FormatProfileJSON(os.Stderr, st)
		}
		stats.FormatProfile(os.Stderr, st)
		return nil
	}
	if !globalNoStats {
		fmt.Fprintln(os.Stderr)
		if isTTY() {
			printQueryInsightFooter(st)
		} else if !globalQuiet {
			_ = stats.FormatJSON(os.Stderr, st)
		}
	}
	return nil
}

// runQueryServerExport submits a server-side streaming export job when the CLI
// is invoked against a remote server with -o s3://... .
func runQueryServerExport(
	parent context.Context,
	queryText string,
	dialect query.Dialect,
	langStr string,
	tr timeRange,
	timeout time.Duration,
	outputFile string,
	failEmpty bool,
	analyze bool,
) error {
	if timeout == 0 {
		timeout = defaultQueryTimeout
	}
	start := time.Now()
	ctx, cancel := context.WithDeadline(parent, start.Add(timeout))
	defer cancel()

	c := newAPIClient(client.WithTimeout(0))
	if langStr == "" && dialect == query.DialectSQL {
		langStr = "sql"
	}
	format := export.FormatParquet
	if output.Format(globalFormat) == output.FormatNDJSON {
		format = export.FormatNDJSON
	}

	job, err := c.CreateExport(ctx, client.ExportRequest{
		Query:       queryText,
		Lang:        langStr,
		From:        tr.from,
		To:          tr.to,
		Destination: outputFile,
		Format:      format,
	})
	if err != nil {
		return &queryError{inner: err, query: queryText}
	}

	done, err := c.PollExport(ctx, job.JobID)
	if err != nil {
		if ctx.Err() != nil {
			cancelCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = c.CancelExport(cancelCtx, job.JobID)
			stop()
			return interruptedQuery(ctx.Err(), timeout, job.JobID, c)
		}
		return err
	}
	if done.Status != "done" {
		return fmt.Errorf("export %s %s: %s", done.JobID, done.Status, done.Error)
	}
	st := &stats.QueryStats{
		ResultRows:    done.Rows,
		TotalDuration: time.Since(start),
	}
	res := export.Result{
		Destination:  done.Destination,
		Format:       done.Format,
		Compression:  done.Compression,
		Rows:         done.Rows,
		Bytes:        done.Bytes,
		ManifestPath: done.ManifestPath,
		StringFields: done.StringFields,
	}
	return finishCLIExportOutput(res, done.Warnings, st, failEmpty, analyze)
}
