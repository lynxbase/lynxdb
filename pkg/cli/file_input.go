package cli

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ingest/compress"
)

// Input formats of local queries and lynxdb ingest.
const (
	ingestFormatAuto    = "auto"
	ingestFormatJSON    = "json"
	ingestFormatNDJSON  = "ndjson"
	ingestFormatCSV     = "csv"
	ingestFormatESBulk  = "esbulk"
	ingestFormatText    = "text"
	ingestFormatParquet = "parquet"
)

// maxIngestLine bounds a line of input.
const maxIngestLine = 1 << 20

// detectIngestFormat names the format of the input at path by its
// extension, else by its first non-empty line, and returns a reader that
// still yields every byte of r.
func detectIngestFormat(path string, r io.Reader) (string, io.Reader, error) {
	innerPath, _ := compress.StripExtension(path)
	ext := strings.ToLower(filepath.Ext(innerPath))
	switch ext {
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
			case t[0] == '{' && isBulkAction(t):
				format = ingestFormatESBulk
			case ext == ".json" && (t[0] == '[' || t[0] == '{'):
				format = ingestFormatJSON
			case t[0] == '{' && json.Valid(t):
				format = ingestFormatNDJSON
			case t[0] == '[' || (t[0] == '{' && len(t) <= maxIngestLine):
				// A valid prefix can continue on the next line. Bracketed
				// log levels such as [INFO] are not JSON prefixes.
				var value json.RawMessage
				err := json.NewDecoder(bytes.NewReader(t)).Decode(&value)
				if errors.Is(err, io.ErrUnexpectedEOF) || err == nil && json.Valid(t) {
					format = ingestFormatJSON
				}
			}
			break
		}
		if err != nil {
			break
		}
	}

	return format, io.MultiReader(&peeked, br, r), nil
}

// warnCompressionMismatch logs a warning when a filename's compression suffix
// disagrees with the stream's detected magic bytes.
func warnCompressionMismatch(path string, extCodec, actual compress.Codec) {
	if actual == compress.CodecNone {
		printWarning("%s: filename extension suggests %s, but content is uncompressed; reading as plain input", path, extCodec)
		return
	}
	printWarning("%s: filename extension suggests %s, but content is %s; reading as %s", path, extCodec, actual, actual)
}

// fileScanner returns an empty token for a skipped line so a bulk action
// cannot take the next action as its document.
type fileScanner struct {
	*bufio.Scanner
	skipped bool
}

func scanFile(r io.Reader, path string) *fileScanner {
	if path == "" {
		path = "stdin"
	}
	s := &fileScanner{Scanner: bufio.NewScanner(r)}
	// Allow a full line followed by CRLF. Once the buffer fills, drain
	// through LF without retaining any more of the line.
	s.Buffer(make([]byte, 64<<10), maxIngestLine+2)
	line := 1
	draining := false
	s.Split(func(data []byte, atEOF bool) (int, []byte, error) {
		n, token, err := bufio.ScanLines(data, atEOF)
		if token == nil && !atEOF {
			if !draining && len(data) < maxIngestLine+2 {
				return 0, nil, nil
			}
			draining = true
			return len(data), nil, nil
		}
		s.skipped = draining || len(token) > maxIngestLine
		if s.skipped {
			printWarning("%s: line %d exceeds 1 MiB, skipped", path, line)
			draining = false
			token = []byte{}
		}
		line++
		return n, token, err
	})
	return s
}

type fileInput struct {
	format, delimiter  string
	source, sourcetype string
}

// A CSV record or JSON object can span lines. Dropping bytes before the
// decoder sees them could join two records or break the surrounding array.
// Track oversized lines by byte offset because both decoders read ahead.
type recordReader struct {
	io.Reader
	path          string
	offset, start int64
	line          int
	long          []longLine
}

type longLine struct {
	start, end int64
	line       int
}

func (r *recordReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	for data := p[:n]; len(data) > 0; {
		part, rest, lf := bytes.Cut(data, []byte{'\n'})
		r.offset += int64(len(part))
		end := r.offset
		if bytes.HasSuffix(part, []byte{'\r'}) {
			end--
		}
		if len(part) > 0 && end-r.start > maxIngestLine {
			if last := len(r.long) - 1; last >= 0 && r.long[last].line == r.line {
				r.long[last].end = end
			} else {
				r.long = append(r.long, longLine{r.start, end, r.line})
			}
		}
		if lf {
			r.offset++
			r.start = r.offset
			r.line++
		}
		data = rest
	}
	return n, err
}

// skip checks the part of each long line inside [start, end). A compact
// array may put many short elements on a single line.
func (r *recordReader) skip(start, end int64) bool {
	skip := false
	for len(r.long) > 0 && r.long[0].start < end {
		line := r.long[0]
		if min(line.end, end)-max(line.start, start) > maxIngestLine {
			printWarning("%s: line %d exceeds 1 MiB, skipped record", r.path, line.line)
			skip = true
		}
		if line.end > end {
			break
		}
		r.long = r.long[1:]
	}
	return skip
}

// readBatches emits complete records, one per line. A local load (batchSize
// zero) batches by bytes. Server requests follow --batch-size.
func (in fileInput) readBatches(r io.Reader, path string, batchSize int, send func([]byte, int) error) error {
	var body bytes.Buffer
	count := 0
	emit := func(line []byte) error {
		if in.format == ingestFormatJSON || in.format == ingestFormatNDJSON {
			line = withOrigin(line, in.source, in.sourcetype)
		}
		body.Write(line)
		body.WriteByte('\n')
		count++
		if count == batchSize || batchSize == 0 && body.Len() >= 4<<20 {
			if err := send(body.Bytes(), count); err != nil {
				return err
			}
			body.Reset()
			count = 0
		}
		return nil
	}

	var err error
	if path == "" {
		path = "stdin"
	}
	records := &recordReader{Reader: r, path: path, line: 1}
	switch in.format {
	case ingestFormatCSV:
		err = in.readCSV(records, emit)
	case ingestFormatJSON:
		err = readJSON(records, emit)
	default:
		sc := scanFile(r, path)
		for sc.Scan() {
			if line := bytes.TrimSpace(sc.Bytes()); len(line) > 0 {
				if err := emit(line); err != nil {
					return err
				}
			}
		}
		if sc.Err() != nil {
			return fmt.Errorf("read: %w", sc.Err())
		}
	}
	if err != nil || count == 0 {
		return err
	}
	return send(body.Bytes(), count)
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

// readCSV emits each row of CSV input as a JSON object keyed by the header row.
func (in fileInput) readCSV(r *recordReader, emit func([]byte) error) error {
	// A BOM before the opening quote would make csv.Reader treat it as data.
	br := bufio.NewReader(r)
	const bom = "\xef\xbb\xbf"
	head, err := br.Peek(len(bom))
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read CSV header: %w", err)
	}
	if string(head) == bom {
		_, _ = br.Discard(len(bom))
	}
	start := r.offset - int64(br.Buffered())
	reader := csv.NewReader(br)
	reader.LazyQuotes = true
	reader.FieldsPerRecord = 0
	reader.Comma, _ = csvDelimiter(in.delimiter)

	header, err := reader.Read()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read CSV header: %w", err)
	}
	if r.skip(0, start+reader.InputOffset()) {
		return fmt.Errorf("CSV header exceeds 1 MiB")
	}
	seenHeaders := make(map[string]struct{}, len(header))
	for _, col := range header {
		if _, dup := seenHeaders[col]; dup {
			return fmt.Errorf("duplicate CSV header column %q", col)
		}
		seenHeaders[col] = struct{}{}
	}
	reader.FieldsPerRecord = len(header)

	for {
		record, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read CSV: %w", err)
		}
		if r.skip(0, start+reader.InputOffset()) {
			continue
		}
		line, err := json.Marshal(csvObject(header, record, in.source, in.sourcetype))
		if err != nil {
			return err
		}
		if err := emit(line); err != nil {
			return err
		}
	}
	return nil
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

// readJSON streams an array one element at a time, or successive objects.
// Keep the original number literals when removing formatting newlines.
func readJSON(r *recordReader, emit func([]byte) error) error {
	br := bufio.NewReader(r)
	var array bool
	for {
		c, err := br.ReadByte()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read JSON: %w", err)
		}
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			continue
		}
		array = c == '['
		if err := br.UnreadByte(); err != nil {
			return err
		}
		break
	}

	start := r.offset - int64(br.Buffered())
	dec := json.NewDecoder(br)
	if array {
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("read JSON array: %w", err)
		}
	}
	var raw json.RawMessage
	var line bytes.Buffer
	for !array || dec.More() {
		err := dec.Decode(&raw)
		if !array && errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read JSON after byte %d: %w", start+dec.InputOffset(), err)
		}
		end := start + dec.InputOffset()
		if r.skip(end-int64(len(raw)), end) {
			continue
		}
		line.Reset()
		if raw[0] != '{' {
			if !array {
				return fmt.Errorf("expected a JSON object at byte %d", end-int64(len(raw)))
			}
			line.WriteString(`{"value":`)
		}
		if err := json.Compact(&line, raw); err != nil {
			return fmt.Errorf("compact JSON: %w", err)
		}
		if raw[0] != '{' {
			line.WriteByte('}')
		}
		if err := emit(line.Bytes()); err != nil {
			return err
		}
	}
	if _, err := dec.Token(); err != nil {
		return fmt.Errorf("read end of JSON array: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return fmt.Errorf("read after JSON array: %w", err)
		}
		return fmt.Errorf("unexpected data after JSON array")
	}
	return nil
}
