package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/progress"
	"github.com/spf13/cobra"

	"github.com/lynxbase/lynxdb/internal/ui"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/ingest/parquet"
)

func init() {
	rootCmd.AddCommand(newIngestCmd())
}

// Input formats of lynxdb ingest.
const (
	ingestFormatAuto    = "auto"
	ingestFormatNDJSON  = "ndjson"
	ingestFormatCSV     = "csv"
	ingestFormatESBulk  = "esbulk"
	ingestFormatText    = "text"
	ingestFormatParquet = "parquet"
)

// maxIngestLine bounds a line of input.
const maxIngestLine = 1 << 20

// ingestOptions holds the flags of lynxdb ingest.
type ingestOptions struct {
	format     string
	source     string
	sourcetype string
	index      string
	delimiter  string
	batchSize  int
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
  ndjson   one JSON object per line (POST /api/v1/ingest)
  csv      a header row, then one event per row with the header names as keys
           and numbers as numbers (POST /api/v1/ingest)
  esbulk   an Elasticsearch bulk request body (POST /_bulk)
  parquet  a Parquet file, loaded whole or not at all (POST /api/v1/ingest)
  auto     a Parquet file by its content, else by the file extension (.ndjson,
           .jsonl, .csv, .tsv), else by the first non-empty line: a bulk action,
           a JSON object, or text (the default)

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
					in.summary(true)
				}

				return err
			}

			return runIngestFiles(paths, opts)
		},
	}

	f := cmd.Flags()
	f.StringVar(&opts.format, "format", ingestFormatAuto, "Input format: auto, ndjson, csv, esbulk, text, parquet")
	f.StringVar(&opts.source, "source", "", "Source of the events; for ndjson and csv, set where an event has none")
	f.StringVar(&opts.sourcetype, "sourcetype", "", "Sourcetype of the events; for ndjson and csv, set where an event has none")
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
			printWarning("%s: %v", name, err)
			failed = append(failed, name)

			continue
		}
		in.summary(false)
		total.add(in)
	}
	total.summary(true)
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

	// A Parquet file is told by its first bytes, whatever its name.
	br := bufio.NewReaderSize(counted, 64*1024)
	head, _ := br.Peek(len(parquet.Magic))
	isParquet := parquet.IsParquet(head)
	r := io.Reader(br)
	format := opts.format
	switch {
	case format == ingestFormatParquet && !isParquet:
		return nil, fmt.Errorf("the input is not a Parquet file: it does not start with %s", parquet.Magic)
	case format == ingestFormatAuto && isParquet:
		format = ingestFormatParquet
		printHint("Detected format %s. Use --format to override.", format)
	case format == ingestFormatAuto:
		var err error
		if format, r, err = detectIngestFormat(path, br); err != nil {
			return nil, fmt.Errorf("read: %w", err)
		}
		if format == ingestFormatCSV && strings.EqualFold(filepath.Ext(path), ".tsv") && !opts.delimiterSet {
			in.opts.delimiter = `\t`
		}
		printHint("Detected format %s. Use --format to override.", format)
	}
	if err := checkIngestFlags(format, in.opts); err != nil {
		return nil, err
	}

	var err error
	switch format {
	case ingestFormatText:
		err = in.lines(scanFile(r, path), in.sendText)
	case ingestFormatNDJSON:
		err = in.lines(scanFile(r, path), in.sendNDJSON)
	case ingestFormatCSV:
		err = in.csv(r)
	case ingestFormatESBulk:
		err = in.bulk(scanFile(r, path))
	case ingestFormatParquet:
		err = in.parquet(r, fileSize)
	default:
		return nil, fmt.Errorf("unknown format %q; use auto, ndjson, csv, esbulk, text or parquet", format)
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

// detectIngestFormat names the format of the input at path by its
// extension, else by its first non-empty line, and returns a reader that
// still yields every byte of r.
func detectIngestFormat(path string, r io.Reader) (string, io.Reader, error) {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".ndjson", ".jsonl":
		return ingestFormatNDJSON, r, nil
	case ".csv", ".tsv":
		return ingestFormatCSV, r, nil
	}

	br := bufio.NewReaderSize(io.LimitReader(r, maxIngestLine+2), 64*1024)
	var peeked bytes.Buffer
	format := ingestFormatText
	for {
		line, err := br.ReadBytes('\n')
		peeked.Write(line)
		if err != nil && !errors.Is(err, io.EOF) {
			return "", nil, err
		}
		if t := bytes.TrimSpace(line); len(t) > 0 {
			switch {
			case isBulkAction(t):
				format = ingestFormatESBulk
			case t[0] == '{' && json.Valid(t):
				format = ingestFormatNDJSON
			}
			break
		}
		if err != nil {
			break
		}
	}

	return format, io.MultiReader(&peeked, br, r), nil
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

// lines sends the non-empty lines of r in batches of --batch-size.
func (in *ingester) lines(scanner *fileScanner, send func([][]byte) (*client.IngestResult, error)) error {
	var batch [][]byte
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		batch = append(batch, bytes.Clone(line))
		if len(batch) >= in.opts.batchSize {
			if err := in.flush(len(batch), func() (*client.IngestResult, error) { return send(batch) }); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if len(batch) == 0 {
		return nil
	}

	return in.flush(len(batch), func() (*client.IngestResult, error) { return send(batch) })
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

func (in *ingester) sendText(lines [][]byte) (*client.IngestResult, error) {
	return apiClient().IngestRaw(context.Background(), bytes.NewReader(bytes.Join(lines, []byte{'\n'})), client.IngestOpts{
		Source:     in.opts.source,
		Sourcetype: in.opts.sourcetype,
		Index:      in.opts.index,
	})
}

func (in *ingester) sendNDJSON(lines [][]byte) (*client.IngestResult, error) {
	var body bytes.Buffer
	for _, line := range lines {
		body.Write(withOrigin(line, in.opts.source, in.opts.sourcetype))
		body.WriteByte('\n')
	}

	return apiClient().Ingest(context.Background(), in.opts.index, &body)
}

// withOrigin sets the members source and sourcetype of the object line to
// the values given where the object has none. A line that is not a JSON
// object is returned as it is, for the server to count as failed.
func withOrigin(line []byte, source, sourcetype string) []byte {
	if source == "" && sourcetype == "" {
		return line
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(line, &obj) != nil || obj == nil {
		return line
	}
	for key, value := range map[string]string{"source": source, "sourcetype": sourcetype} {
		if _, ok := obj[key]; value != "" && !ok {
			obj[key], _ = json.Marshal(value)
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return line
	}

	return out
}

// csv sends each row of CSV input as a JSON object keyed by the header row.
func (in *ingester) csv(r io.Reader) error {
	reader := csv.NewReader(r)
	reader.LazyQuotes = true
	reader.FieldsPerRecord = -1
	reader.Comma, _ = csvDelimiter(in.opts.delimiter)

	header, err := reader.Read()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read CSV header: %w", err)
	}
	if len(header) > 0 {
		header[0] = strings.TrimPrefix(header[0], "\xef\xbb\xbf")
	}

	var batch [][]byte
	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read CSV: %w", err)
		}
		line, err := json.Marshal(csvObject(header, record, in.opts.source, in.opts.sourcetype))
		if err != nil {
			return err
		}
		batch = append(batch, line)
		if len(batch) >= in.opts.batchSize {
			if err := in.flush(len(batch), func() (*client.IngestResult, error) { return in.sendNDJSON(batch) }); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) == 0 {
		return nil
	}

	return in.flush(len(batch), func() (*client.IngestResult, error) { return in.sendNDJSON(batch) })
}

// csvDelimiter returns the rune of --delimiter.
func csvDelimiter(s string) (rune, error) {
	if s == `\t` {
		return '\t', nil
	}
	if r := []rune(s); len(r) == 1 && r[0] != '"' && r[0] != '\r' && r[0] != '\n' {
		return r[0], nil
	}

	return 0, fmt.Errorf("--delimiter must be one character or \\t (got %q)", s)
}

// jsonNumber matches the text of a JSON number.
var jsonNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

// csvObject returns a row as an object keyed by the header: a value that is
// a JSON number stays a number, an empty value is left out, and source and
// sourcetype are set where the row has no such column.
func csvObject(header, record []string, source, sourcetype string) map[string]any {
	obj := make(map[string]any, len(header)+2)
	for i, value := range record {
		if i >= len(header) || value == "" {
			continue
		}
		if jsonNumber.MatchString(value) {
			obj[header[i]] = json.Number(value)
		} else {
			obj[header[i]] = value
		}
	}
	for key, value := range map[string]string{"source": source, "sourcetype": sourcetype} {
		if _, ok := obj[key]; value != "" && !ok {
			obj[key] = value
		}
	}

	return obj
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
// run next.
func (in *ingester) summary(next bool) {
	if !globalQuiet && isTTY() {
		fmt.Fprintf(os.Stderr, "\r%s\r", strings.Repeat(" ", 80))
	}

	elapsed := time.Since(in.start)
	if in.accepted > 0 && elapsed > 0 {
		eps := float64(in.accepted) / elapsed.Seconds()
		printSuccess("Ingested %s events in %s (%s events/sec)",
			formatCount(int64(in.accepted)), formatElapsed(elapsed), formatCount(int64(eps)))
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
