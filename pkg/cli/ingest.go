package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/progress"
	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/pkg/cli/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/ingest/compress"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
)

// ingestOptions holds the flags of lynxdb ingest.
type ingestOptions struct {
	fileInput
	index     string
	batchSize int
	// binaryAsString reads binary Parquet columns as text, and cores bounds
	// the cores the server loads a Parquet file on.
	binaryAsString bool
	cores          int
	// delimiterSet reports that --delimiter was given.
	delimiterSet bool
}

func newIngestCmd() *cobra.Command {
	var opts ingestOptions

	cmd := &cobra.Command{
		Use:     "ingest [file ...]",
		Aliases: []string{"i"},
		Short:   "Ingest logs from files or stdin",
		Long: `Ingest data into a running LynxDB server, from files, or from standard
input when the file is - or absent. A file may be a glob pattern, such as
'logs/*.parquet'.

--format names the input format:
  text     log lines; the server extracts their time and fields (POST /api/v1/ingest/raw)
  json     a JSON array or a stream of objects, including multiline objects
  ndjson   one JSON object per line (POST /api/v1/ingest)
  csv      a header row, then one event per row with the header names as keys
           and numbers as numbers (POST /api/v1/ingest)
  esbulk   an Elasticsearch bulk request body (POST /_bulk)
  parquet  a Parquet file, loaded whole or not at all (POST /api/v1/ingest)
  auto     a Parquet file by its content, else by the file extension (.ndjson,
           .jsonl, .csv, .tsv), else by the first non-empty line: a bulk action,
           a JSON object, an array, or text (the default)

The server takes each event's time from its configured time fields. With
several files, a file that fails does not stop the others; the command lists
the files that failed and exits with a non-zero code.`,
		Example: `  lynxdb ingest access.log
  lynxdb ingest access.log --source web-01 --sourcetype nginx
  lynxdb ingest events.ndjson --index web
  lynxdb ingest export.csv --index orders
  lynxdb ingest export.tsv --format csv --delimiter '\t'
  lynxdb ingest dump.json --format esbulk
  lynxdb ingest 'otel/part_*.parquet' --index otel_logs
  cat events.json | lynxdb ingest --format ndjson`,
		Args: cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if projectRC != nil && projectRC.DefaultSource != "" && !cmd.Flags().Changed("source") {
				opts.source = projectRC.DefaultSource
			}
			opts.delimiterSet = cmd.Flags().Changed("delimiter")
			paths, err := ingestPaths(args)
			if err != nil {
				return err
			}
			if len(paths) == 1 {
				in, err := runIngest(paths[0], opts)
				if err == nil {
					if err := in.summary(true); err != nil {
						printError("%v", err)

						return err
					}
				}

				return err
			}

			return runIngestFiles(paths, opts)
		},
	}

	f := cmd.Flags()
	f.StringVar(&opts.format, "format", ingestFormatAuto, "Input format: auto, json, ndjson, csv, esbulk, text, parquet")
	f.StringVar(&opts.source, "source", "", "Source of the events; for json, ndjson and csv, set where an event has none")
	f.StringVar(&opts.sourcetype, "sourcetype", "", "Sourcetype of the events; for json, ndjson and csv, set where an event has none")
	f.StringVar(&opts.index, "index", "", "Target index name")
	f.StringVar(&opts.delimiter, "delimiter", ",", `Field delimiter of CSV input, one character or \t`)
	f.IntVar(&opts.batchSize, "batch-size", 5000, "Number of events per request")
	f.BoolVar(&opts.binaryAsString, "binary-as-string", false, "Read Parquet binary columns without a string annotation as UTF-8 text, not hex")
	f.IntVar(&opts.cores, "cores", 0, "Cores the server may keep busy loading a Parquet file; 0 means all")

	return cmd
}

// ingestPaths returns the files that args name, each glob pattern expanded
// to the files it matches, or one empty path for standard input.
func ingestPaths(args []string) ([]string, error) {
	if len(args) == 0 {
		return []string{""}, nil
	}
	var paths []string
	for _, arg := range args {
		if arg == "-" {
			paths = append(paths, "")

			continue
		}
		if !strings.ContainsAny(arg, "*?[") {
			paths = append(paths, arg)

			continue
		}
		matches, err := filepath.Glob(arg)
		if err != nil {
			return nil, fmt.Errorf("invalid file pattern: %w", err)
		}
		if len(matches) == 0 {
			return nil, noFilesMatchingError{pattern: arg}
		}
		paths = append(paths, matches...)
	}

	return paths, nil
}

// runIngestFiles ingests several files one after another. A file that fails
// is reported and the rest are ingested; the error lists the files that
// failed. A Parquet file loads whole or not at all, so loading the failed
// files again stores no event twice.
func runIngestFiles(paths []string, opts ingestOptions) error {
	start := time.Now()
	total := &ingester{opts: opts, start: start}
	var failed []string
	for _, path := range paths {
		name := path
		if name == "" {
			name = "standard input"
		}
		in, err := runIngest(path, opts)
		if err != nil {
			if !globalQuiet {
				printError("%s: %v", name, err)
			}
			failed = append(failed, name)

			continue
		}
		if err := in.summary(false); err != nil {
			printError("%v", err)
			failed = append(failed, name)

			continue
		}
		total.add(in)
	}
	if err := total.summary(true); err != nil {
		printError("%v", err)

		return err
	}
	if len(failed) > 0 {
		return fmt.Errorf("%d of %d files did not load: %s", len(failed), len(paths), strings.Join(failed, ", "))
	}

	return nil
}

// runIngest sends the input at path, or standard input when path is empty,
// to the server, and returns what it sent for the caller to sum up.
func runIngest(path string, opts ingestOptions) (*ingester, error) {
	if opts.batchSize <= 0 {
		return nil, fmt.Errorf("--batch-size must be a positive integer (got %d)", opts.batchSize)
	}
	if opts.batchSize > 1_000_000 {
		return nil, fmt.Errorf("--batch-size exceeds maximum (1,000,000)")
	}

	var input io.Reader = os.Stdin
	fileSize := int64(-1)
	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("open file: %w", err)
		}
		defer f.Close()
		input = f
		if fi, err := f.Stat(); err == nil && fi.Mode().IsRegular() {
			fileSize = fi.Size()
		}
	}
	counted := &countingReader{r: input}
	in := &ingester{opts: opts, read: counted, fileSize: max(fileSize, 0), start: time.Now()}

	name := path
	if name == "" {
		name = "stdin"
	}
	stream, err := compress.Open(counted, name, compress.Options{})
	if err != nil {
		return nil, err
	}
	defer stream.Close()

	innerPath, extCodec := compress.StripExtension(path)
	if extCodec != compress.CodecNone && extCodec != stream.Codec {
		warnCompressionMismatch(path, extCodec, stream.Codec)
	}

	r := io.Reader(stream)
	isParquet := stream.IsParquet
	format := opts.format
	switch {
	case format == ingestFormatParquet && !isParquet:
		return nil, fmt.Errorf("the input is not a Parquet file: it does not start with %s", parquet.Magic)
	case format != ingestFormatAuto && format != ingestFormatParquet && isParquet:
		return nil, fmt.Errorf("%s: input is a Parquet file; use --format parquet", name)
	case format == ingestFormatAuto && isParquet:
		format = ingestFormatParquet
		printHint("Detected format %s. Use --format to override.", format)
	case format == ingestFormatAuto:
		if format, r, err = detectIngestFormat(innerPath, stream); err != nil {
			return nil, fmt.Errorf("read: %w", err)
		}
		if format == ingestFormatCSV && strings.EqualFold(filepath.Ext(innerPath), ".tsv") && !opts.delimiterSet {
			in.opts.delimiter = `\t`
		}
		printHint("Detected format %s. Use --format to override.", format)
	}
	if err := checkIngestFlags(format, in.opts); err != nil {
		return nil, err
	}

	switch format {
	case ingestFormatText, ingestFormatNDJSON, ingestFormatJSON, ingestFormatCSV:
		in.opts.format = format
		err = in.opts.readBatches(r, path, in.opts.batchSize, in.sendBatch)
	case ingestFormatESBulk:
		err = in.bulk(scanFile(r, path))
	case ingestFormatParquet:
		err = in.parquet(r, fileSize)
	default:
		return nil, fmt.Errorf("unknown format %q; use auto, json, ndjson, csv, esbulk, text or parquet", format)
	}
	if err != nil {
		return nil, err
	}

	return in, nil
}

// checkIngestFlags rejects flags that do not apply to format.
func checkIngestFlags(format string, opts ingestOptions) error {
	if opts.delimiterSet && format != ingestFormatCSV {
		return fmt.Errorf("--delimiter applies to CSV input; the input is %s", format)
	}
	if opts.binaryAsString && format != ingestFormatParquet {
		return fmt.Errorf("--binary-as-string applies to Parquet input; the input is %s", format)
	}
	if opts.cores != 0 && format != ingestFormatParquet {
		return fmt.Errorf("--cores applies to Parquet input; the input is %s", format)
	}
	if opts.cores < 0 {
		return fmt.Errorf("--cores must not be negative (got %d)", opts.cores)
	}
	if format == ingestFormatParquet && (opts.source != "" || opts.sourcetype != "") {
		return fmt.Errorf("--source and --sourcetype do not apply to Parquet input")
	}
	if format == ingestFormatESBulk && (opts.source != "" || opts.sourcetype != "") {
		return fmt.Errorf("--source and --sourcetype do not apply to Elasticsearch bulk input")
	}
	if format == ingestFormatCSV {
		if _, err := csvDelimiter(opts.delimiter); err != nil {
			return err
		}
	}

	return nil
}

// bulkActions maps each Elasticsearch bulk action to whether a document
// line follows it.
var bulkActions = map[string]bool{"index": true, "create": true, "update": true, "delete": false}

// bulkAction returns the action that line, an object with one member, names
// and the value of that member.
func bulkAction(line []byte) (action string, meta json.RawMessage, ok bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(line, &m) != nil || len(m) != 1 {
		return "", nil, false
	}
	for action, meta = range m {
	}
	_, ok = bulkActions[action]

	return action, bytes.TrimSpace(meta), ok
}

// isBulkAction reports whether line is the action line of an Elasticsearch
// bulk request: an object whose one member, an action, holds an object.
func isBulkAction(line []byte) bool {
	_, meta, ok := bulkAction(line)

	return ok && len(meta) > 0 && meta[0] == '{'
}

// ingester sends the events of one input in batches and adds up the
// server's answers.
type ingester struct {
	opts     ingestOptions
	read     *countingReader
	fileSize int64
	start    time.Time

	sent, accepted, failed, expired, dropped int
	// combined lists the fields of Parquet input whose values some rows
	// held under a dotted name and a nested path.
	combined []string
}

// add sums up the totals of another input.
func (in *ingester) add(o *ingester) {
	in.sent += o.sent
	in.accepted += o.accepted
	in.failed += o.failed
	in.expired += o.expired
	in.dropped += o.dropped
	for _, f := range o.combined {
		if !slices.Contains(in.combined, f) {
			in.combined = append(in.combined, f)
		}
	}
}

// parquet sends a Parquet file in one request, size bytes long or of a
// length not known when size is negative; the server loads it whole or not
// at all. The request has no timeout: the server answers once the file is
// loaded.
func (in *ingester) parquet(r io.Reader, size int64) error {
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				in.uploadProgress(size)
			}
		}
	}()
	result, err := newAPIClient(client.WithTimeout(0)).IngestParquet(context.Background(), in.opts.index, r, size, client.ParquetOpts{
		BinaryAsString: in.opts.binaryAsString, Cores: in.opts.cores,
	})
	close(done)
	<-stopped
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	in.accepted, in.expired = result.Accepted, result.Expired
	in.sent = result.Accepted + result.Failed + result.Expired
	in.failed = result.Failed
	in.combined = result.CombinedFields

	return nil
}

// flush sends one batch of n events and adds up its result.
func (in *ingester) flush(n int, send func() (*client.IngestResult, error)) error {
	result, err := send()
	if err != nil {
		return fmt.Errorf("send batch: %w", err)
	}
	in.sent += n
	in.accepted += result.Accepted
	in.expired += result.Expired
	// The server stops reading a body it cuts short, so what it neither
	// accepted nor expired was dropped.
	if result.Truncated {
		in.dropped += n - result.Accepted - result.Expired
	} else {
		in.failed += result.Failed
	}
	in.progress()

	return nil
}

func (in *ingester) sendBatch(body []byte, count int) error {
	return in.flush(count, func() (*client.IngestResult, error) {
		if in.opts.format == ingestFormatText {
			return apiClient().IngestRaw(context.Background(), bytes.NewReader(body), client.IngestOpts{
				Source: in.opts.source, Sourcetype: in.opts.sourcetype, Index: in.opts.index,
			})
		}
		return apiClient().Ingest(context.Background(), in.opts.index, bytes.NewReader(body))
	})
}

// bulk sends an Elasticsearch bulk body in batches of --batch-size actions,
// keeping each action with its document line.
func (in *ingester) bulk(scanner *fileScanner) error {
	var body bytes.Buffer
	actions := 0
	send := func() (*client.IngestResult, error) {
		res, err := apiClient().ESBulk(context.Background(), in.opts.index, bytes.NewReader(body.Bytes()))
		if err != nil {
			return nil, err
		}
		result := &client.IngestResult{}
		for _, item := range res.Items {
			if s := item.Status(); s >= 200 && s < 300 {
				result.Accepted++
			} else {
				result.Failed++
			}
		}

		return result, nil
	}
	// A skipped action may have had a document. Resume at the next action.
	resync := false
	for scanner.Scan() {
		if scanner.skipped {
			resync = true
			continue
		}
		action := bytes.TrimSpace(scanner.Bytes())
		if len(action) == 0 {
			continue
		}
		if resync && !isBulkAction(action) {
			continue
		}
		resync = false
		start := body.Len()
		body.Write(action)
		body.WriteByte('\n')
		if bulkActionHasDocument(action) && scanner.Scan() {
			if scanner.skipped {
				body.Truncate(start)
				continue
			}
			body.Write(bytes.TrimSpace(scanner.Bytes()))
			body.WriteByte('\n')
		}
		actions++
		if actions >= in.opts.batchSize {
			if err := in.flush(actions, send); err != nil {
				return err
			}
			body.Reset()
			actions = 0
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if actions == 0 {
		return nil
	}

	return in.flush(actions, send)
}

// bulkActionHasDocument reports whether a document line follows the bulk
// action line: every action but delete has one, and so has a line that
// names no action, as the server reads it.
func bulkActionHasDocument(line []byte) bool {
	action, _, ok := bulkAction(line)

	return !ok || bulkActions[action]
}

// progress renders a progress bar or counter on stderr.
func (in *ingester) progress() {
	if globalQuiet || !isTTY() {
		return
	}

	elapsed := time.Since(in.start)
	eps := int64(0)
	if elapsed.Seconds() > 0 {
		eps = int64(float64(in.accepted) / elapsed.Seconds())
	}

	if in.fileSize > 0 {
		pct := float64(in.read.n) / float64(in.fileSize)
		if pct > 1 {
			pct = 1
		}
		bar := progress.New(
			progress.WithDefaultBlend(),
			progress.WithWidth(30),
			progress.WithoutPercentage(),
		)
		fmt.Fprintf(os.Stderr, "\r  Ingesting %s %3.0f%%  %s events  %s/sec",
			bar.ViewAs(pct), pct*100, formatCount(int64(in.accepted)), formatCount(eps))

		return
	}

	fmt.Fprintf(os.Stderr, "\r  %s %s events (%s/sec)",
		ui.Stderr.Dim.Render("Ingesting..."), formatCount(int64(in.accepted)), formatCount(eps))
}

// uploadProgress renders, on stderr, how much of a file of size bytes, or
// of unknown size when it is negative, was sent, and then that the server
// is loading it.
func (in *ingester) uploadProgress(size int64) {
	if globalQuiet || !isTTY() {
		return
	}
	sent := in.read.n
	switch {
	case size > 0 && sent >= size:
		fmt.Fprintf(os.Stderr, "\r  %s%s", ui.Stderr.Dim.Render("Sent the file; the server is loading it..."), strings.Repeat(" ", 20))
	case size > 0:
		bar := progress.New(progress.WithDefaultBlend(), progress.WithWidth(30), progress.WithoutPercentage())
		pct := float64(sent) / float64(size)
		fmt.Fprintf(os.Stderr, "\r  Sending %s %3.0f%%  %s of %s", bar.ViewAs(pct), pct*100, formatBytes(sent), formatBytes(size))
	default:
		fmt.Fprintf(os.Stderr, "\r  %s %s", ui.Stderr.Dim.Render("Sending..."), formatBytes(sent))
	}
}

// summary prints the totals of the ingest, and with next the commands to
// run next. When the server stored none of the events, it prints an error
// that says why and how to load the file anyway, and returns it for the
// caller to fail the command with.
func (in *ingester) summary(next bool) error {
	if !globalQuiet && isTTY() {
		fmt.Fprintf(os.Stderr, "\r%s\r", strings.Repeat(" ", 80))
	}

	elapsed := time.Since(in.start)
	if in.accepted > 0 && elapsed > 0 {
		eps := float64(in.accepted) / elapsed.Seconds()
		printSuccess("Ingested %s events in %s (%s events/sec)",
			formatCount(int64(in.accepted)), formatElapsed(elapsed), formatCount(int64(eps)))
	} else if in.expired > 0 && in.accepted == 0 {
		printError(
			"none of the %s events was stored: all are older than %s. "+
				"To load old data, start the server with LYNXDB_RETENTION=0 (keeps every event), or raise the retention and restart it.",
			formatCount(int64(in.sent)), in.retentionName())
	} else {
		printSuccess("Ingested %s events", formatCount(int64(in.accepted)))
	}

	if in.failed > 0 || in.expired > 0 {
		printWarning("%s of %s events were not stored: %s failed, %s expired (older than the server's retention).",
			formatCount(int64(in.failed+in.expired)), formatCount(int64(in.sent)),
			formatCount(int64(in.failed)), formatCount(int64(in.expired)))
	}

	if in.dropped > 0 {
		printWarning("%s of %s events were dropped: the server cut a request body short. "+
			"Reduce --batch-size or raise the server's ingest.max_body_size.",
			formatCount(int64(in.dropped)), formatCount(int64(in.sent)))
	}

	if next && len(in.combined) > 0 {
		printWarning("Some rows held values of %s under a dotted name and a nested path; each such row keeps all of them as an array.",
			strings.Join(in.combined, ", "))
	}

	if next {
		printNextSteps(
			"lynxdb query 'source=main | stats count() by level'   Query your data",
			"lynxdb fields                            Explore field names",
		)
	}

	if in.expired > 0 && in.accepted == 0 {
		return fmt.Errorf("none of the %s events was stored: all are older than %s. "+
			"To load old data, start the server with LYNXDB_RETENTION=0 (keeps every event), or raise the retention and restart it.",
			formatCount(int64(in.sent)), in.retentionName())
	}

	return nil
}

// retentionName returns the human-readable retention that expired the events,
// naming the index it went to when the server reports it. When the lookup
// fails it says where to look instead of hiding the cause.
func (in *ingester) retentionName() string {
	ctx := context.Background()
	c := apiClient()

	target := in.opts.index
	if target == "" {
		target = "main"
	}
	if idxs, err := c.Indexes(ctx); err == nil {
		for _, ix := range idxs {
			if ix.Name == target && ix.Retention != "" {
				return "the " + target + " index retention of " + ix.Retention
			}
		}
	}
	if st, err := c.Status(ctx); err == nil && st.Retention != nil && st.Retention.Policy != "" {
		return "the server retention of " + st.Retention.Policy
	}

	return "the server retention (see lynxdb status)"
}

// countingReader counts the bytes read through it.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)

	return n, err
}
