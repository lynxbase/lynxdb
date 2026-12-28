package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/muesli/cancelreader"
	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/output"
	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ingest/compress"
	"github.com/lynxbase/lynxdb/pkg/ingest/ndjson"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
	ingestpipeline "github.com/lynxbase/lynxdb/pkg/ingest/pipeline"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/stats"
	"github.com/lynxbase/lynxdb/pkg/timerange"
)

// defaultQueryTimeout bounds a server-backed CLI query when the user passes no
// --timeout. It matches the client's poll ceiling so an async-promoted query
// cannot poll indefinitely.
const defaultQueryTimeout = 6 * time.Minute

// noResultsError is a sentinel error for --fail-on-empty.
type noResultsError struct{}

func (noResultsError) Error() string { return "no results found" }

func newQueryCmd() *cobra.Command {
	return newQueryCommand(query.DialectPPL)
}

func newQueryCommand(defaultDialect query.Dialect) *cobra.Command {
	var (
		file           string
		inputFormat    string
		sourcetype     string
		source         string
		outputFile     string
		timeout        string
		lang           string
		limitRaw       string
		sqlMode        bool
		analyze        bool
		failEmpty      bool
		copyFlag       bool
		explain        bool
		rawMode        bool
		binaryAsString bool
		lakeOpts       lakeQueryOptions
	)

	isSQLCmd := defaultDialect == query.DialectSQL
	use := "query [PPL query]"
	aliases := []string{"q"}
	short := "Run a PPL or SQL query"
	long := `Run a PPL (or SQL via --sql / --lang sql) query against a LynxDB server,
with --file against local files, or with --lake directly against S3 Apache
Parquet and Apache Iceberg lakes (optionally accelerated by .lxidx sidecars
via --index-prefix or --index-dir).
--file - reads standard input. Local input is loaded into the index main,
and a local or lake query that names no source reads main.`
	example := `  lynxdb query 'source=main | where level = "error"'                     Search errors
  lynxdb query --sql 'SELECT host, count(*) FROM main GROUP BY host'     Run a SQL query
  lynxdb query 'source=main | where level = "error" | stats count() by host'
  lynxdb query 'source=main | where status >= 500 | top 10 uri' --since 1h
  lynxdb query 'source=main level=ERROR' --from -1d@d --to @d             Yesterday, in UTC
  lynxdb query --file app.log 'stats count() by level'                    Query a local file
  cat app.log | lynxdb query --file - 'where duration_ms > 1000'          Query standard input
  lynxdb query --lake s3://my-lake/otel/ --index-prefix s3://my-idx/otel/ 'stats count() by severity_text'`
	if isSQLCmd {
		use = "sql [SQL query]"
		aliases = nil
		short = "Run a SQL query"
		long = `Run a SQL query against a LynxDB server, with --file against local
files, or with --lake directly against S3 Apache Parquet and Apache Iceberg
lakes. --file - reads standard input. Local input is loaded into table main.`
		example = `  lynxdb sql 'SELECT host, count(*) AS cnt FROM main GROUP BY host ORDER BY cnt DESC LIMIT 10'
  lynxdb sql --since 1h 'SELECT status, count(*) FROM main GROUP BY status'
  lynxdb sql --file app.ndjson 'SELECT level, count(*) FROM main GROUP BY level'
  lynxdb sql --file hits.parquet 'SELECT count(*) FROM main' -o out.parquet
  lynxdb sql --explain 'SELECT count(*) FROM main WHERE status >= 500'`
	}

	cmd := &cobra.Command{
		Use:     use,
		Aliases: aliases,
		Short:   short,
		Long:    long,
		Example: example,
		Args:    cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if len(args) == 0 {
				if isSQLCmd {
					return fmt.Errorf("requires a SQL query")
				}
				return fmt.Errorf("requires a PPL query")
			}
			dialect, langStr, err := resolveQueryDialect(sqlMode, lang, defaultDialect)
			if err != nil {
				return err
			}
			limit, limitAll, err := parseLimitFlag(limitRaw)
			if err != nil {
				return err
			}
			if lakeOpts.lakeURI != "" && file != "" {
				return usageError("--lake and --file cannot be used together")
			}
			if lakeOpts.lakeURI == "" {
				if cmd.Flags().Changed("index-prefix") {
					return usageError("--index-prefix requires --lake")
				}
				if cmd.Flags().Changed("index-dir") {
					return usageError("--index-dir requires --lake")
				}
				if cmd.Flags().Changed("lake-snapshot") {
					return usageError("--lake-snapshot requires --lake")
				}
				if cmd.Flags().Changed("no-sidecar") {
					return usageError("--no-sidecar requires --lake")
				}
			}
			if cmd.Flags().Changed("input-format") {
				if file == "" {
					return usageError("--input-format requires --file")
				}
				if rawMode {
					return usageError("--raw and --input-format cannot be used together")
				}
				switch inputFormat {
				case ingestFormatAuto, ingestFormatText, ingestFormatJSON, ingestFormatNDJSON, ingestFormatCSV, "tsv", ingestFormatParquet:
				default:
					return usageError(fmt.Sprintf("unknown input format %q", inputFormat))
				}
			}
			queryText := strings.Join(args, " ")
			if projectRC != nil && projectRC.DefaultSource != "" && !cmd.Flags().Changed("source") {
				source = projectRC.DefaultSource
			}
			var defaultSince string
			if file == "" && lakeOpts.lakeURI == "" && projectRC != nil {
				// default_since of .lynxdbrc bounds server queries only:
				// local files and external lakes hold data of any age.
				defaultSince = projectRC.DefaultSince
			}
			tr, err := timeRangeOf(cmd.Flags(), defaultSince, time.Now())
			if err != nil {
				return err
			}
			// An output file named *.parquet or s3://... gets Parquet unless
			// --format names another format.
			if (isParquetFile(outputFile) || isS3Output(outputFile)) && (globalFormat == string(output.FormatAuto) || !cmd.Flags().Changed("format")) {
				globalFormat = string(output.FormatParquet)
			}
			if err := checkParquetStdout(outputFile); err != nil {
				return err
			}

			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			var dur time.Duration
			if timeout != "" {
				dur, err = time.ParseDuration(timeout)
				if err != nil || dur <= 0 {
					return usageError("--timeout requires a positive duration")
				}
			}
			localOpts := query.Options{DefaultSource: database.DefaultSource, Dialect: dialect}
			serverOpts := query.Options{Dialect: dialect}
			if lakeOpts.lakeURI != "" {
				if copyFlag {
					return fmt.Errorf("--copy is only supported in server mode")
				}
				if explain {
					return runLocalExplain(queryText, localOpts)
				}
				if timeout != "" {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, dur)
					defer cancel()
				}
				lakeOpts.query = queryText
				lakeOpts.dialect = dialect
				lakeOpts.limit = limit
				lakeOpts.earliest = tr.from
				lakeOpts.latest = tr.to
				lakeOpts.outputFile = outputFile
				lakeOpts.failEmpty = failEmpty
				lakeOpts.analyze = analyze
				lakeOpts.binaryAsString = binaryAsString
				err = runQueryLake(ctx, lakeOpts)
				if ctx.Err() != nil {
					return interruptedQuery(ctx.Err(), dur, "", nil)
				}

				return err
			}
			if file == "" {
				if explain {
					return runLocalExplain(queryText, serverOpts)
				}
				err := runQueryServer(ctx, queryText, dialect, langStr, tr, dur, limit, limitAll, outputFile, failEmpty, analyze, copyFlag)
				if err != nil {
					return err
				}
				if copyFlag {
					return copyLastResultToClipboard()
				}
				return nil
			}

			if copyFlag {
				return fmt.Errorf("--copy is only supported in server mode")
			}
			if explain {
				return runLocalExplain(queryText, localOpts)
			}
			lq := localQuery{
				query:          queryText,
				dialect:        dialect,
				limit:          limit,
				earliest:       tr.from,
				latest:         tr.to,
				source:         source,
				sourcetype:     sourcetype,
				outputFile:     outputFile,
				failEmpty:      failEmpty,
				analyze:        analyze,
				raw:            rawMode,
				inputFormat:    inputFormat,
				binaryAsString: binaryAsString,
			}
			if timeout != "" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, dur)
				defer cancel()
			}
			if file == "-" {
				err = runQueryStdin(ctx, lq)
			} else {
				err = runQueryFile(ctx, lq, file)
			}
			if ctx.Err() != nil {
				return interruptedQuery(ctx.Err(), dur, "", nil)
			}
			return err
		},
	}

	f := cmd.Flags()
	f.StringP("since", "s", "", "Read events from this time until now: 15m, -1h, -1d@d, @d, 2026-11-24")
	f.String("from", "", "Start of the time range: -1h, -1d@d, @d, now, 2026-11-24T09:00:00Z")
	f.String("to", "", "End of the time range, exclusive: -1h, @d, now, 2026-11-24T09:00:00Z")
	f.StringVarP(&file, "file", "f", "", "Query local files (path or glob) instead of the server; - reads standard input")
	f.StringVar(&inputFormat, "input-format", ingestFormatAuto, "Local input format: auto, text, json, ndjson, csv, tsv, parquet")
	f.StringVar(&sourcetype, "sourcetype", "", "Override source type detection")
	f.StringVar(&source, "source", "", "Set source metadata")
	f.StringVarP(&outputFile, "output", "o", "", "Write results to file")
	f.StringVar(&timeout, "timeout", "", "Limit client wait and request a server execution limit (e.g., 10s, 5m)")
	f.StringVar(&limitRaw, "limit", "", "Maximum number of result rows to return (0 = default, all = stream all rows)")
	if !isSQLCmd {
		f.BoolVar(&sqlMode, "sql", false, "Compile and run the query as SQL (shorthand for --lang sql)")
		f.StringVar(&lang, "lang", "", "Query language dialect: ppl, sql, or auto (default: ppl)")
	}
	f.BoolVar(&analyze, "analyze", false, "Profile query execution")
	f.BoolVar(&failEmpty, "fail-on-empty", false, "Exit with code 6 if no results")
	f.BoolVar(&copyFlag, "copy", false, "Copy results to clipboard as TSV")
	f.BoolVar(&explain, "explain", false, "Show query plan without executing")
	f.BoolVar(&rawMode, "raw", false, "Disable auto-format detection (treat input as plain text)")
	f.BoolVar(&binaryAsString, "binary-as-string", false, "Read Parquet binary columns without a string annotation as UTF-8 text, not hex")
	registerLakeQueryFlags(f, &lakeOpts)

	return cmd
}

// localQuery is a query over local files or standard input.
type localQuery struct {
	query   string
	dialect query.Dialect
	limit   int
	// earliest and latest bound the time of the events the query reads.
	earliest, latest string
	// source and sourcetype are the metadata of the loaded events.
	source      string
	sourcetype  string
	outputFile  string
	failEmpty   bool
	analyze     bool
	inputFormat string
	// raw disables format detection for text files.
	raw bool
	// binaryAsString reads binary Parquet columns as text.
	binaryAsString bool
}

func (lq localQuery) compileOptions() query.Options {
	return query.Options{DefaultSource: database.DefaultSource, Dialect: lq.dialect}
}

func runQueryFile(ctx context.Context, lq localQuery, file string) error {
	matches, err := filepath.Glob(file)
	if err != nil {
		return fmt.Errorf("invalid file pattern: %w", err)
	}
	if len(matches) == 0 {
		return noFilesMatchingError{pattern: file}
	}
	if done, err := checkLocalQuery(lq.query, lq.compileOptions()); done || err != nil {
		return err
	}

	defer mem.BoundGarbage(queryGarbageAllowance(mem.PhysicalMemory()))()

	// Zero-copy direct Parquet scan: bypass ephemeral database.Open and .part
	// disk writes when all matched inputs are uncompressed Parquet files and no
	// log-source metadata overrides were requested.
	if lq.detectParquet() && lq.source == "" && lq.sourcetype == "" && allStartAsParquet(matches) {
		return runLocalParquetDirect(ctx, matches, lq)
	}

	db, err := database.Open(database.Config{})
	if err != nil {
		return err
	}
	defer db.Close()
	start := time.Now()

	for _, path := range matches {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("open %s: %w", path, err)
		}
		if lq.detectParquet() && startsAsParquet(f) {
			err = loadLocalParquet(ctx, db, f, lq)
		} else {
			err = loadLocal(ctx, db, f, path, lq)
		}
		if closeErr := f.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
		if err != nil {
			return fmt.Errorf("load %s: %w", path, err)
		}
	}

	return runLocalQuery(ctx, db, lq, start)
}

// startsAsParquet reports whether f starts as a Parquet file, and leaves it
// at its start.
func startsAsParquet(f *os.File) bool {
	head := make([]byte, len(parquet.Magic))
	n, _ := f.ReadAt(head, 0)

	return parquet.IsParquet(head[:n])
}

// allStartAsParquet reports whether every path in matches is an uncompressed
// Parquet file (starts with the PAR1 magic bytes).
func allStartAsParquet(matches []string) bool {
	if len(matches) == 0 {
		return false
	}
	for _, path := range matches {
		f, err := os.Open(path)
		if err != nil {
			return false
		}
		ok := startsAsParquet(f)
		_ = f.Close()
		if !ok {
			return false
		}
	}

	return true
}

// localParquetTables implements columnar.Tables and columnar.ExternalTables
// for direct zero-copy CLI queries over local Parquet files.
type localParquetTables struct {
	paths          []string
	binaryAsString bool
	metaCache      *parquetscan.MetadataCache
}

func (localParquetTables) Snapshot(string) (*colstore.Snapshot, bool) { return nil, false }
func (localParquetTables) Names() []string                            { return []string{database.DefaultSource} }

func (t localParquetTables) External(ctx context.Context, _ string, scan *ir.Scan, now time.Time) (exec.ExternalSource, bool, error) {
	filter := lake.RowFilter{
		Prune:   scan.Prune,
		Columns: scan.Columns,
		Limit:   scan.Limit,
		Now:     now,
		Budget:  mem.BudgetFrom(ctx),
	}
	if scan.Time != nil && !scan.Time.IsZero() {
		hasLo, lo, hasHi, hi, empty := scan.Time.ResolveNanos(now)
		if empty {
			filter.MinTime = math.MaxInt64
			filter.MaxTime = math.MinInt64
			filter.HasMinTime = true
			filter.HasMaxTime = true
		} else {
			if hasLo {
				filter.MinTime = lo
				filter.HasMinTime = true
			}
			if hasHi {
				filter.MaxTime = hi - 1
				filter.HasMaxTime = true
			}
		}
	}
	src, err := parquetscan.OpenLocal(ctx, t.paths, parquetscan.SourceOptions{
		BinaryAsString: t.binaryAsString,
		MetaCache:      t.metaCache,
		Filter:         filter,
	})
	if err != nil {
		return nil, true, err
	}

	return src, true, nil
}

// runLocalParquetDirect executes a CLI --file query directly over local
// Parquet files via pkg/lake/parquetscan with zero ephemeral .part writes.
func runLocalParquetDirect(ctx context.Context, matches []string, lq localQuery) error {
	start := time.Now()
	st := &stats.QueryStats{}
	compileStart := time.Now()
	compileOpts := lq.compileOptions()
	if wantsStreamingParquetExport(lq.outputFile) {
		compileOpts.Unordered = true
	}
	c, err := query.CompileWith(lq.query, compileOpts)
	if err != nil {
		return compileError(lq.query, err)
	}
	st.ParseDuration = time.Since(compileStart)
	opts, err := lq.options()
	if err != nil {
		return err
	}
	plan := c.Plan
	if !opts.From.IsZero() || !opts.To.IsZero() {
		plan = plan.WithRoot(ir.Transform(plan.Root, func(n ir.Node) ir.Node {
			sc, ok := n.(*ir.Scan)
			if !ok {
				return n
			}
			cp := *sc
			var earliest, latest time.Time
			if cp.Time != nil && !cp.Time.IsZero() {
				earliest, latest = cp.Time.Resolve(opts.Now)
			}
			if !opts.From.IsZero() && (earliest.IsZero() || opts.From.After(earliest)) {
				earliest = opts.From
			}
			if !opts.To.IsZero() && (latest.IsZero() || opts.To.Before(latest)) {
				latest = opts.To
			}
			tr := &ir.TimeRange{}
			if !earliest.IsZero() {
				tr.Earliest = ir.AbsoluteBound(earliest)
			}
			if !latest.IsZero() {
				tr.Latest = ir.AbsoluteBound(latest)
			}
			cp.Time = tr

			return &cp
		}))
	}

	tables := localParquetTables{
		paths:          matches,
		binaryAsString: lq.binaryAsString,
		metaCache:      parquetscan.NewMetadataCache(parquetscan.DefaultMetadataCacheBytes),
	}
	if _, isExport := plan.Root.(*ir.Export); isExport || wantsStreamingParquetExport(lq.outputFile) {
		return streamLocalParquetDirect(ctx, plan, tables, opts.Now, lq, st, start)
	}
	execStart := time.Now()
	res, err := columnar.Run(ctx, plan, tables, columnar.Options{
		DefaultSource: database.DefaultSource,
		Now:           opts.Now,
	})
	if err != nil {
		return compileError(lq.query, err)
	}
	st.ExecDuration = time.Since(execStart)
	st.TotalDuration = time.Since(start)

	return emitLocalResult(ctx, res, st, lq)
}

// loadLocalParquet loads a Parquet file into the index main, reading only
// the columns that the query of lq can use.
func loadLocalParquet(ctx context.Context, db *database.DB, f *os.File, lq localQuery) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	_, err = db.LoadParquet(ctx, database.DefaultSource, f, st.Size(), lq.parquetOptions())

	return err
}

// parquetOptions returns how lq loads Parquet input: only the columns that
// its scans read.
func (lq localQuery) parquetOptions() database.ParquetOptions {
	opts := database.ParquetOptions{BinaryAsString: lq.binaryAsString}
	if c, err := query.CompileWith(lq.query, lq.compileOptions()); err == nil {
		opts.Fields = scannedFields(c.Plan)
	}

	return opts
}

// scannedFields returns the fields that the scans of plan read, those of
// subqueries included, or nil when one of them reads every field.
func scannedFields(plan *ir.Plan) []string {
	fields := []string{}
	all := false
	ir.WalkPlan(plan.Root, func(n ir.Node) bool {
		if sc, ok := n.(*ir.Scan); ok {
			if sc.Columns == nil {
				all = true
			}
			fields = append(fields, sc.Columns...)
		}

		return !all
	})
	if all {
		return nil
	}

	return fields
}

// garbageAllowance bounds the heap awaiting collection in a one-shot CLI query
// unless host or cgroup RAM is smaller.
const garbageAllowance = 512 << 20

func queryGarbageAllowance(hostBytes uint64) int64 {
	if hostBytes > 0 && hostBytes < uint64(garbageAllowance) {
		return max(1, int64(hostBytes/2))
	}
	return garbageAllowance
}

func (lq localQuery) detectParquet() bool {
	return lq.inputFormat == "" || lq.inputFormat == ingestFormatAuto || lq.inputFormat == ingestFormatParquet
}

// loadLocal appends one file or standard input to the index main.
func loadLocal(ctx context.Context, db *database.DB, r io.Reader, path string, lq localQuery) error {
	name := path
	if name == "" {
		name = "stdin"
	}
	stream, err := compress.Open(r, name, compress.Options{})
	if err != nil {
		return err
	}
	defer stream.Close()

	innerPath, extCodec := compress.StripExtension(path)
	if extCodec != compress.CodecNone && extCodec != stream.Codec {
		warnCompressionMismatch(path, extCodec, stream.Codec)
	}
	if stream.IsParquet {
		if lq.detectParquet() {
			_, err := db.LoadParquetFrom(ctx, database.DefaultSource, stream, lq.parquetOptions())
			return err
		}
		return fmt.Errorf("input is a Parquet file; use --input-format parquet")
	}
	r = stream

	appendLines := func(b []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := db.AppendLines(database.DefaultSource, b)
		return err
	}

	input := fileInput{format: lq.inputFormat, source: lq.source, sourcetype: lq.sourcetype, delimiter: ","}
	if lq.raw {
		input.format = ingestFormatText
	} else if input.format == "" || input.format == ingestFormatAuto {
		var err error
		input.format, r, err = detectIngestFormat(innerPath, r)
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		if input.format == ingestFormatCSV && strings.EqualFold(filepath.Ext(innerPath), ".tsv") {
			input.delimiter = "\t"
		}
	}
	if input.format == "tsv" {
		input.format, input.delimiter = ingestFormatCSV, "\t"
	}
	switch input.format {
	case ingestFormatParquet:
		return fmt.Errorf("the input is not a Parquet file: it does not start with %s", parquet.Magic)
	case ingestFormatCSV, ingestFormatJSON, ingestFormatNDJSON:
		return input.readBatches(r, path, 0, func(b []byte, _ int) error { return appendLines(b) })
	}

	format := ""
	if !lq.raw && input.format == ingestFormatText {
		var err error
		format, r, err = detectReaderFormat(r)
		if err != nil {
			return err
		}
	}
	// A mixed log can contain syslog messages even when the sample
	// did not identify a single format.
	if !lq.raw && format == "" {
		format = "syslog"
	}
	conv, err := ndjson.NewText(format)
	if err != nil {
		return err
	}
	conv.Source, conv.SourceType = lq.source, lq.sourcetype
	if conv.Source == "" {
		conv.Source = path
		if path == "" {
			conv.Source = "stdin"
		}
	}

	return conv.ReadScanner(scanFile(r, path).Scanner, appendLines)
}

func runQueryStdin(ctx context.Context, lq localQuery) error {
	if done, err := checkLocalQuery(lq.query, lq.compileOptions()); done || err != nil {
		return err
	}

	defer mem.BoundGarbage(queryGarbageAllowance(mem.PhysicalMemory()))()
	db, err := database.Open(database.Config{})
	if err != nil {
		return err
	}
	defer db.Close()
	start := time.Now()

	// Close alone cannot wake a blocking read on an inherited pipe.
	var input io.Reader = os.Stdin
	info, err := os.Stdin.Stat()
	if err != nil {
		return err
	}
	if info.Mode()&(os.ModeNamedPipe|os.ModeSocket) != 0 || isStdinTTY() {
		reader, err := cancelreader.NewReader(os.Stdin)
		if err != nil {
			return err
		}
		defer reader.Close()
		done := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			reader.Cancel()
			close(done)
		})
		defer func() {
			if !stop() {
				<-done
			}
		}()
		input = reader
	}
	if err := loadLocal(ctx, db, input, "", lq); err != nil {
		return fmt.Errorf("load stdin: %w", err)
	}

	return runLocalQuery(ctx, db, lq, start)
}

// checkLocalQuery compiles a local query before any input is read, so a bad
// query fails fast with its position and hint. A query that asks for its
// plan with explain gets it here, and done reports that nothing is left to
// run.
func checkLocalQuery(q string, opts query.Options) (done bool, err error) {
	c, err := query.CompileWith(q, opts)
	if err != nil {
		return true, compileError(q, err)
	}
	if c.Explain {
		fmt.Print(query.Explain(c))
		return true, nil
	}
	return false, nil
}

// options returns the options that bound lq to its time range. Relative
// bounds count from now, which is after the input loaded: a line without a
// timestamp has its load time.
func (lq localQuery) options() (database.QueryOptions, error) {
	now := time.Now()
	tr, err := timerange.ParseOptionalRange(lq.earliest, lq.latest, now)
	if err != nil || tr == nil {
		return database.QueryOptions{Now: now}, err
	}
	return database.QueryOptions{From: tr.Earliest, To: tr.Latest, Now: now}, nil
}

// runLocalQuery runs a query over the events loaded into a local database
// and prints the result.
func runLocalQuery(ctx context.Context, db *database.DB, lq localQuery, start time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := db.Sync(); err != nil {
		return err
	}
	st := &stats.QueryStats{}
	for _, ix := range db.Stats() {
		st.ScannedRows += int64(ix.Rows)
	}
	compileStart := time.Now()
	compileOpts := lq.compileOptions()
	if wantsStreamingParquetExport(lq.outputFile) {
		compileOpts.Unordered = true
	}
	c, err := query.CompileWith(lq.query, compileOpts)
	if err != nil {
		return compileError(lq.query, err)
	}
	st.ParseDuration = time.Since(compileStart)
	opts, err := lq.options()
	if err != nil {
		return err
	}
	if _, isExport := c.Plan.Root.(*ir.Export); isExport || wantsStreamingParquetExport(lq.outputFile) {
		return streamLocalParquetDB(ctx, db, c, opts, lq, st, start)
	}
	execStart := time.Now()
	res, err := db.Query(ctx, c, opts)
	if err != nil {
		return compileError(lq.query, err)
	}
	st.ExecDuration = time.Since(execStart)
	st.TotalDuration = time.Since(start)

	return emitLocalResult(ctx, res, st, lq)
}

func emitLocalResult(ctx context.Context, res *columnar.Result, st *stats.QueryStats, lq localQuery) error {
	maps, err := res.MapsContext(ctx)
	if err != nil {
		return err
	}
	rows := make([]map[string]interface{}, len(maps))
	for i, m := range maps {
		if i&1023 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		row := make(map[string]interface{}, len(m))
		for k, v := range m {
			row[k] = v.Interface()
		}
		rows[i] = row
	}
	if lq.limit > 0 && len(rows) > lq.limit {
		rows = rows[:lq.limit]
	}
	if len(rows) == 0 {
		if lq.failEmpty {
			printQueryWarnings(res.Warnings)
			printMeta("No results found.")
			return noResultsError{}
		}
		printHint("No results. Try a broader query.")
	}

	return printLocalResults(rows, res.Warnings, st, lq.outputFile, lq.analyze)
}

// printQueryWarnings prints, on stderr, what a query could not know to be
// an error.
func printQueryWarnings(warnings []string) {
	for _, w := range warnings {
		printWarning("%s", w)
	}
}

// compileError wraps a PPL or SQL compile error with its query text so that
// renderError renders its code, caret position and suggestion; other
// errors pass through.
func compileError(q string, err error) error {
	var ce query.CompileError
	if !errors.As(err, &ce) {
		return err
	}
	return &queryError{inner: ce, query: q}
}

// runLocalExplain prints the logical and optimized plans of a query without
// running it.
func runLocalExplain(q string, opts query.Options) error {
	c, err := query.CompileWith(q, opts)
	if err != nil {
		return compileError(q, err)
	}
	fmt.Print(query.Explain(c))
	return nil
}

const formatPeekLines = 20

// detectReaderFormat replays the sample before the rest of the input.
// Stop sampling at the first line that does not fit the read buffer.
func detectReaderFormat(r io.Reader) (string, io.Reader, error) {
	br := bufio.NewReaderSize(r, 64<<10)
	var peek bytes.Buffer
	var lines []string
	for len(lines) < formatPeekLines && peek.Len() < br.Size() {
		line, err := br.ReadSlice('\n')
		peek.Write(line)
		if errors.Is(err, bufio.ErrBufferFull) {
			break
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return "", nil, fmt.Errorf("read: %w", err)
		}
		if len(line) > 0 {
			lines = append(lines, string(bytes.TrimRight(line, "\r\n")))
		}
		if err != nil {
			break
		}
	}
	return extractedFormat(lines), io.MultiReader(&peek, br), nil
}

func extractedFormat(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	format, ratio := ingestpipeline.DetectFormatWithRatio(lines)
	name := ingestpipeline.ExtractFormatName(format)
	if name != "" {
		fmt.Fprintf(os.Stderr, "  ℹ Detected %s (%d%% of lines); fields are extracted while loading. Use --raw to disable.\n",
			ingestpipeline.FormatDisplayName(format), int(ratio*100+0.5))
	}
	return name
}

// printLocalResults prints rows, then the warnings of the query, then its
// statistics.
func printLocalResults(rows []map[string]interface{}, warnings []string, st *stats.QueryStats, outputFile string, analyze bool) error {
	var w io.Writer = os.Stdout
	if outputFile != "" {
		f, err := os.Create(outputFile)
		if err != nil {
			return fmt.Errorf("create output file: %w", err)
		}
		defer f.Close()
		w = f
	}

	tableTheme := ui.Stdout
	if outputFile != "" {
		tableTheme = nil
	}
	f := output.DetectFormatWithOptions(output.Format(globalFormat), rows, output.HumanTableOptions{
		Theme:     tableTheme,
		Compact:   globalCompact,
		MaxRows:   globalMaxRows,
		NullValue: globalNullValue,
		MaxWidth:  globalMaxWidth,
	})

	serStart := time.Now()
	if err := f.Format(w, rows); err != nil {
		return fmt.Errorf("format output: %w", err)
	}
	printStringFields(f)

	st.SerializeDuration = time.Since(serStart)
	st.ResultRows = int64(len(rows))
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

func parseLimitFlag(raw string) (limit int, all bool, err error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false, nil
	}
	if strings.EqualFold(s, "all") {
		return 0, true, nil
	}
	n, convErr := strconv.Atoi(s)
	if convErr != nil {
		return 0, false, usageError(fmt.Sprintf("invalid --limit %q: expected a non-negative integer or \"all\"", raw))
	}
	if n < 0 {
		return 0, false, usageError("--limit must not be negative")
	}
	return n, false, nil
}

func resolveServerStreamFormat(format output.Format, outputFile string) output.Format {
	switch output.Format(strings.ToLower(string(format))) {
	case output.FormatNDJSON, output.FormatJSON:
		return output.FormatNDJSON
	case output.FormatCSV:
		return output.FormatCSV
	case output.FormatTSV:
		return output.FormatTSV
	case output.FormatRaw:
		return output.FormatRaw
	case "", output.FormatAuto:
		if outputFile != "" || !isTTY() {
			return output.FormatNDJSON
		}
		return output.FormatAuto
	default:
		return format
	}
}

func runQueryServer(parent context.Context, queryText string, dialect query.Dialect, langStr string, tr timeRange, timeout time.Duration, limit int, limitAll bool, outputFile string, failEmpty, analyze, copyFlag bool) error {
	if isS3Output(outputFile) {
		return runQueryServerExport(parent, queryText, dialect, langStr, tr, timeout, outputFile, failEmpty, analyze)
	}
	nativeParquet := output.Format(globalFormat) == output.FormatParquet && !copyFlag && !analyze
	if limitAll && !nativeParquet {
		return runQueryServerStream(parent, queryText, dialect, langStr, tr, timeout, outputFile, failEmpty, analyze, copyFlag)
	}
	var requestTimeout string
	if timeout == 0 {
		timeout = defaultQueryTimeout
	} else {
		requestTimeout = timeout.String()
	}
	start := time.Now()
	deadline := start.Add(timeout)
	// Allow the handle to arrive even when wait reaches the CLI deadline.
	// Signals still abort the HTTP request immediately.
	request, cancel := context.WithDeadline(parent, deadline.Add(250*time.Millisecond))
	defer cancel()
	c := newAPIClient(client.WithUseNumber(), client.WithTimeout(0))
	wait := min(timeout, 30*time.Second).Seconds()
	req := client.QueryRequest{Q: queryText, From: tr.from, To: tr.to, Limit: limit, Wait: &wait, Timeout: requestTimeout}
	var (
		result *client.QueryResult
		err    error
	)
	if nativeParquet {
		req.Lang = langStr
		if req.Lang == "" && dialect == query.DialectSQL {
			req.Lang = "sql"
		}
		result, err = c.QueryParquet(request, req, limitAll, func(src io.Reader) error {
			if outputFile == "" {
				_, err := io.Copy(os.Stdout, src)
				return err
			}
			f, err := os.Create(outputFile)
			if err != nil {
				return err
			}
			_, err = io.Copy(f, src)
			return errors.Join(err, f.Close())
		})
	} else if dialect == query.DialectSQL {
		result, err = c.QuerySQL(request, req)
	} else {
		req.Lang = langStr
		result, err = c.Query(request, req)
	}
	if err != nil {
		if request.Err() != nil {
			return interruptedQuery(request.Err(), timeout, "", c)
		}
		return &queryError{inner: err, query: queryText}
	}
	ctx, stop := context.WithDeadline(parent, deadline)
	defer stop()
	if result.Type == client.ResultTypeJob && result.Job != nil {
		return handleAsyncFallback(ctx, c, result.Job.JobID, timeout, outputFile, failEmpty, analyze)
	}
	if ctx.Err() != nil {
		return interruptedQuery(ctx.Err(), timeout, result.Meta.QueryID, c)
	}
	since := tr.since
	rows := queryResultToRows(result)
	n := len(rows)
	if result.Type == client.ResultTypeParquet {
		n = result.Meta.Rows
	}
	if n == 0 {
		printQueryWarnings(result.Meta.Warnings)
		printEmptyResultGuidance(queryText, since)

		if failEmpty {
			return noResultsError{}
		}

		return nil
	}

	if result.Type != client.ResultTypeParquet {
		setClipboardRows(rows)
		if err := printFormattedRows(rows, outputFile); err != nil {
			return err
		}
	}
	printQueryWarnings(result.Meta.Warnings)

	st := buildQueryStatsFromMeta(result.Meta, int64(n), time.Since(start))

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

func runQueryServerStream(parent context.Context, queryText string, dialect query.Dialect, langStr string, tr timeRange, timeout time.Duration, outputFile string, failEmpty, analyze, copyFlag bool) error {
	var requestTimeout string
	if timeout == 0 {
		timeout = defaultQueryTimeout
	} else {
		requestTimeout = timeout.String()
	}
	start := time.Now()
	ctx, cancel := context.WithDeadline(parent, start.Add(timeout))
	defer cancel()

	c := newAPIClient(client.WithUseNumber(), client.WithTimeout(0))
	if langStr == "" && dialect == query.DialectSQL {
		langStr = "sql"
	}
	req := client.QueryRequest{
		Q:       queryText,
		Lang:    langStr,
		From:    tr.from,
		To:      tr.to,
		Timeout: requestTimeout,
	}

	effFormat := resolveServerStreamFormat(output.Format(globalFormat), outputFile)
	incremental := !copyFlag && (effFormat == output.FormatNDJSON || effFormat == output.FormatCSV || effFormat == output.FormatTSV || effFormat == output.FormatRaw)

	var (
		outFile   *os.File
		bw        *bufio.Writer
		rowWriter *output.StreamRowWriter
		collected []map[string]interface{}
		rowCount  int64
	)

	openWriter := func() (io.Writer, error) {
		if outputFile == "" {
			return os.Stdout, nil
		}
		if outFile == nil {
			f, err := os.Create(outputFile)
			if err != nil {
				return nil, fmt.Errorf("create output file: %w", err)
			}
			outFile = f
		}
		return outFile, nil
	}
	defer func() {
		if outFile != nil {
			_ = outFile.Close()
		}
	}()

	decodeRow := func(line json.RawMessage) (map[string]interface{}, error) {
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		var row map[string]interface{}
		if err := dec.Decode(&row); err != nil {
			return nil, fmt.Errorf("decode stream row: %w", err)
		}
		return row, nil
	}

	meta, err := c.QueryStream(ctx, req, func(line json.RawMessage) error {
		rowCount++
		if !incremental {
			row, decErr := decodeRow(line)
			if decErr != nil {
				return decErr
			}
			collected = append(collected, row)
			return nil
		}
		if effFormat == output.FormatNDJSON {
			if bw == nil {
				w, wErr := openWriter()
				if wErr != nil {
					return wErr
				}
				bw = bufio.NewWriterSize(w, 64<<10)
			}
			if _, wErr := bw.Write(line); wErr != nil {
				return wErr
			}
			if wErr := bw.WriteByte('\n'); wErr != nil {
				return wErr
			}
			if bw.Buffered() >= 32<<10 {
				return bw.Flush()
			}
			return nil
		}
		if rowWriter == nil {
			w, wErr := openWriter()
			if wErr != nil {
				return wErr
			}
			rowWriter = output.NewStreamRowWriter(w, effFormat)
		}
		row, decErr := decodeRow(line)
		if decErr != nil {
			return decErr
		}
		if wErr := rowWriter.WriteRow(row); wErr != nil {
			return wErr
		}
		return nil
	})
	if bw != nil {
		if flushErr := bw.Flush(); flushErr != nil && err == nil {
			err = flushErr
		}
	}
	if rowWriter != nil {
		if flushErr := rowWriter.Flush(); flushErr != nil && err == nil {
			err = flushErr
		}
	}
	if outFile != nil {
		closeErr := outFile.Close()
		outFile = nil
		if closeErr != nil && err == nil {
			err = closeErr
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return interruptedQuery(ctx.Err(), timeout, "", c)
		}
		return &queryError{inner: err, query: queryText}
	}

	var warnings []string
	var tookMS float64
	var ioSnap *objstore.IOStatsSnapshot
	if meta != nil {
		warnings = meta.Warnings
		tookMS = float64(meta.TookMS)
		ioSnap = meta.IO
	}

	if rowCount == 0 {
		printQueryWarnings(warnings)
		printEmptyResultGuidance(queryText, tr.since)
		if failEmpty {
			return noResultsError{}
		}
		return nil
	}

	if !incremental {
		setClipboardRows(collected)
		if err := printFormattedRows(collected, outputFile); err != nil {
			return err
		}
	}
	printQueryWarnings(warnings)

	st := stats.FromMetaWithIO(tookMS, 0, rowCount, ioSnap)
	st.TotalDuration = time.Since(start)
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

// printFormattedRows formats the rows of a server query with --format and
// writes them to stdout, or to outputFile when it is set.
func printFormattedRows(rows []map[string]interface{}, outputFile string) error {
	if outputFile == "" {
		f := output.DetectFormatWithOptions(output.Format(globalFormat), rows, humanOutputOptions(ui.Stdout))
		if err := f.Format(os.Stdout, rows); err != nil {
			return err
		}
		printStringFields(f)

		return nil
	}
	file, err := os.Create(outputFile)
	if err != nil {
		return fmt.Errorf("create output file: %w", err)
	}
	f := output.DetectFormatWithOptions(output.Format(globalFormat), rows, humanOutputOptions(nil))
	if err := f.Format(file, rows); err != nil {
		file.Close()
		return fmt.Errorf("format output: %w", err)
	}
	printStringFields(f)

	return file.Close()
}

// isParquetFile reports whether path is named *.parquet.
func isParquetFile(path string) bool {
	return strings.EqualFold(filepath.Ext(path), ".parquet")
}

// checkParquetStdout refuses to write Parquet, which is binary, to a
// terminal.
func checkParquetStdout(outputFile string) error {
	if outputFile == "" && output.Format(globalFormat) == output.FormatParquet && isTTY() {
		return usageError("parquet output is binary; write it to a file with -o results.parquet")
	}

	return nil
}

// printStringFields names, on stderr, the fields that Parquet output wrote
// as strings although their values were not all strings.
func printStringFields(f output.Formatter) {
	if pf, ok := f.(*output.ParquetFormatter); ok && len(pf.StringFields) > 0 {
		printWarning("fields written as strings: %s", strings.Join(pf.StringFields, ", "))
	}
}

func printQueryInsightFooter(st *stats.QueryStats) {
	if globalQuiet || st == nil {
		return
	}

	fmt.Fprintln(os.Stderr, ui.HRuleSep())

	metrics := []ui.Metric{
		{Label: "Rows", Value: formatCount(st.ResultRows)},
		{Label: "Took", Value: formatElapsed(st.TotalDuration)},
	}
	if st.ScannedRows > 0 {
		metrics = append(metrics, ui.Metric{Label: "Scanned", Value: formatCount(st.ScannedRows)})
	}

	fmt.Fprintln(os.Stderr, ui.Stderr.MetricGrid(metrics, globalCompact))

	if globalVerbose {
		var statsBuf bytes.Buffer
		stats.FormatTTY(&statsBuf, st, true, false)
		detail := strings.TrimRight(statsBuf.String(), "\n")
		if detail != "" {
			fmt.Fprintln(os.Stderr)
			fmt.Fprintln(os.Stderr, ui.Stderr.Dim.Render(detail))
		}
	}
}

// queryResultToRows converts a typed *client.QueryResult to []map[string]interface{}.
func queryResultToRows(result *client.QueryResult) []map[string]interface{} {
	if result == nil {
		return nil
	}

	switch result.Type {
	case client.ResultTypeEvents:
		if result.Events != nil {
			return result.Events.Events
		}
	case client.ResultTypeAggregate:
		if result.Aggregate != nil {
			rows := make([]map[string]interface{}, 0, len(result.Aggregate.Rows))
			for _, row := range result.Aggregate.Rows {
				m := make(map[string]interface{}, len(result.Aggregate.Columns))
				for j, col := range result.Aggregate.Columns {
					if j < len(row) {
						m[col] = row[j]
					}
				}

				rows = append(rows, m)
			}

			return rows
		}
	}

	return nil
}

// buildQueryStatsFromMeta turns the meta of a REST API response into a
// *stats.QueryStats for FormatTTY / FormatJSON / FormatProfile display.
func buildQueryStatsFromMeta(meta client.Meta, rowsReturned int64, totalDuration time.Duration) *stats.QueryStats {
	st := stats.FromMetaWithIO(meta.TookMS, 0, rowsReturned, meta.IO)
	st.TotalDuration = totalDuration

	return st
}

func handleAsyncFallback(ctx context.Context, c *client.Client, jobID string, timeout time.Duration, outputFile string, failEmpty, analyze bool) error {
	start := time.Now()

	result, err := c.PollJob(ctx, jobID, nil)
	if ctx.Err() != nil {
		return interruptedQuery(ctx.Err(), timeout, jobID, c)
	}
	if err != nil {
		var apiErr *client.APIError
		if errors.As(err, &apiErr) {
			return apiErr
		}

		return err
	}

	rows := queryResultToRows(result)
	if failEmpty && len(rows) == 0 {
		printQueryWarnings(result.Meta.Warnings)
		printMeta("No results found.")

		return noResultsError{}
	}

	setClipboardRows(rows)

	if err := printFormattedRows(rows, outputFile); err != nil {
		return err
	}
	printQueryWarnings(result.Meta.Warnings)

	st := buildQueryStatsFromMeta(result.Meta, int64(len(rows)), time.Since(start))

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
			fmt.Fprintln(os.Stderr, ui.HRuleSep())
			var statsBuf bytes.Buffer
			stats.FormatTTY(&statsBuf, st, globalVerbose, globalQuiet)
			fmt.Fprintln(os.Stderr, ui.Stderr.Dim.Render(strings.TrimRight(statsBuf.String(), "\n")))
		} else if !globalQuiet {
			_ = stats.FormatJSON(os.Stderr, st)
		}
	}

	return nil
}
