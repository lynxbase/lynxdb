package load

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ingest/compress"
	"github.com/lynxbase/lynxdb/pkg/ingest/ndjson"
)

const (
	maxTextLineBytes   = 1 << 20 // 1 MiB max line length
	textChunkThreshold = 4 << 20 // 4 MiB NDJSON batch threshold into shred.Batch
)

type textLoadStats struct {
	Rows    int64
	Failed  int64
	Expired int64
}

// loadTextStream decompresses r (auto/gzip/zstd/none via pkg/ingest/compress),
// detects or validates the format (ndjson, json, csv, esbulk, text), and feeds
// shredded batches directly into loader for atomic commit.
func loadTextStream(
	ctx context.Context,
	r io.Reader,
	uri string,
	spec SourceSpec,
	loader *colstore.Loader,
) (textLoadStats, error) {
	forcedCodec, err := parseCompression(spec.Compression)
	if err != nil {
		return textLoadStats{}, err
	}
	stream, err := compress.Open(r, uri, compress.Options{
		Forced: forcedCodec,
	})
	if err != nil {
		return textLoadStats{}, fmt.Errorf("open %s: %w", uri, err)
	}
	defer stream.Close()

	if stream.IsParquet {
		return textLoadStats{}, fmt.Errorf("%w: %s is a Parquet file; use format=parquet or auto", ErrInvalidSpec, uri)
	}

	format := strings.ToLower(strings.TrimSpace(spec.Format))
	var reader io.Reader = stream
	if format == "" || format == "auto" {
		format, reader, err = detectTextFormat(uri, stream)
		if err != nil {
			return textLoadStats{}, fmt.Errorf("detect format of %s: %w", uri, err)
		}
	}

	var stats textLoadStats
	flushNDJSON := func(data []byte, isText bool) error {
		if len(data) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		for len(data) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk, rest := shred.SplitLines(data, shred.MaxRows)
			b := loader.Batch()
			loader.Enter()
			errs, expired := b.AddNDJSON(chunk, loader.At, shred.Intake{
				Text:  isText,
				Since: loader.Since,
			}, nil)
			loader.Leave()
			stats.Rows += int64(b.Rows)
			stats.Expired += int64(expired)
			stats.Failed += int64(len(errs))
			if b.Rows > 0 {
				if err := loader.Put(b); err != nil {
					return err
				}
			} else {
				b.Reset()
				if err := loader.Put(b); err != nil {
					return err
				}
			}
			data = rest
		}
		return nil
	}

	switch format {
	case "ndjson":
		err = streamNDJSONLines(ctx, reader, func(chunk []byte) error {
			return flushNDJSON(chunk, false)
		})
	case "text":
		tx, terr := ndjson.NewText("")
		if terr != nil {
			return stats, terr
		}
		err = tx.Read(reader, func(chunk []byte) error {
			return flushNDJSON(chunk, true)
		})
	case "json":
		err = streamJSONRecords(ctx, reader, func(chunk []byte) error {
			return flushNDJSON(chunk, false)
		})
	case "csv":
		delim := spec.Delimiter
		if delim == "" {
			inner, _ := compress.StripExtension(uri)
			if strings.EqualFold(filepath.Ext(inner), ".tsv") {
				delim = `\t`
			} else {
				delim = ","
			}
		}
		err = streamCSVRecords(ctx, reader, delim, func(chunk []byte) error {
			return flushNDJSON(chunk, false)
		})
	case "esbulk":
		err = streamESBulkRecords(ctx, reader, func(chunk []byte) error {
			return flushNDJSON(chunk, false)
		})
	default:
		return stats, fmt.Errorf("%w: unsupported format %q", ErrInvalidSpec, format)
	}
	return stats, err
}

func parseCompression(s string) (compress.Codec, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "auto":
		return compress.CodecNone, nil
	case "none", "plain":
		return compress.CodecNone, nil
	case "gzip", "gz":
		return compress.CodecGzip, nil
	case "zstd", "zst":
		return compress.CodecZstd, nil
	default:
		return compress.CodecNone, fmt.Errorf("%w: unsupported compression %q (want auto, none, gzip, zstd)", ErrInvalidSpec, s)
	}
}

func isParquetURI(uri string, format string) bool {
	f := strings.ToLower(strings.TrimSpace(format))
	if f == "parquet" {
		return true
	}
	if f != "" && f != "auto" {
		return false
	}
	// Strip query/fragment for HTTPS URLs.
	clean := uri
	if idx := strings.IndexAny(clean, "?#"); idx >= 0 {
		clean = clean[:idx]
	}
	return strings.EqualFold(filepath.Ext(clean), ".parquet")
}

func detectTextFormat(uri string, r io.Reader) (string, io.Reader, error) {
	clean := uri
	if idx := strings.IndexAny(clean, "?#"); idx >= 0 {
		clean = clean[:idx]
	}
	innerPath, _ := compress.StripExtension(clean)
	ext := strings.ToLower(filepath.Ext(innerPath))
	switch ext {
	case ".ndjson", ".jsonl":
		return "ndjson", r, nil
	case ".csv", ".tsv":
		return "csv", r, nil
	}

	br := bufio.NewReaderSize(r, 64<<10)
	var peeked bytes.Buffer
	format := "text"
	for {
		line, err := br.ReadBytes('\n')
		peeked.Write(line)
		if err != nil && !errors.Is(err, io.EOF) {
			return "", nil, err
		}
		if t := bytes.TrimSpace(line); len(t) > 0 {
			switch {
			case t[0] == '{' && isESBulkActionLine(t):
				format = "esbulk"
			case ext == ".json" && (t[0] == '[' || t[0] == '{'):
				format = "json"
			case t[0] == '{' && json.Valid(t):
				format = "ndjson"
			case t[0] == '[' || (t[0] == '{' && len(t) <= maxTextLineBytes):
				var v json.RawMessage
				derr := json.NewDecoder(bytes.NewReader(t)).Decode(&v)
				if errors.Is(derr, io.ErrUnexpectedEOF) || (derr == nil && json.Valid(t)) {
					format = "json"
				}
			}
			break
		}
		if err != nil {
			break
		}
	}
	return format, io.MultiReader(&peeked, br), nil
}

func isESBulkActionLine(line []byte) bool {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(line, &m); err != nil || len(m) != 1 {
		return false
	}
	for k := range m {
		switch k {
		case "index", "create", "update", "delete":
			return true
		}
	}
	return false
}

func streamNDJSONLines(ctx context.Context, r io.Reader, emit func([]byte) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxTextLineBytes+2)
	var buf bytes.Buffer
	buf.Grow(textChunkThreshold)
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		buf.Write(line)
		buf.WriteByte('\n')
		if buf.Len() >= textChunkThreshold {
			if err := emit(buf.Bytes()); err != nil {
				return err
			}
			buf.Reset()
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if buf.Len() > 0 {
		return emit(buf.Bytes())
	}
	return nil
}

func streamESBulkRecords(ctx context.Context, r io.Reader, emit func([]byte) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxTextLineBytes+2)
	var buf bytes.Buffer
	buf.Grow(textChunkThreshold)
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		actionLine := bytes.TrimSpace(sc.Bytes())
		if len(actionLine) == 0 {
			continue
		}
		var action map[string]json.RawMessage
		if err := json.Unmarshal(actionLine, &action); err != nil || len(action) != 1 {
			return fmt.Errorf("invalid esbulk action line: %w", ErrInvalidSpec)
		}
		var op string
		for k := range action {
			op = k
		}
		if op == "delete" {
			continue
		}
		if op != "index" && op != "create" && op != "update" {
			return fmt.Errorf("unsupported esbulk action %q", op)
		}
		if !sc.Scan() {
			if err := sc.Err(); err != nil {
				return err
			}
			return fmt.Errorf("esbulk action %q missing document line", op)
		}
		doc := bytes.TrimSpace(sc.Bytes())
		if op == "update" {
			var wrapper struct {
				Doc json.RawMessage `json:"doc"`
			}
			if err := json.Unmarshal(doc, &wrapper); err == nil && len(wrapper.Doc) > 0 {
				doc = bytes.TrimSpace(wrapper.Doc)
			}
		}
		if len(doc) == 0 {
			continue
		}
		buf.Write(doc)
		buf.WriteByte('\n')
		if buf.Len() >= textChunkThreshold {
			if err := emit(buf.Bytes()); err != nil {
				return err
			}
			buf.Reset()
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if buf.Len() > 0 {
		return emit(buf.Bytes())
	}
	return nil
}

func streamJSONRecords(ctx context.Context, r io.Reader, emit func([]byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	var isArray bool
	for {
		c, err := br.ReadByte()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			continue
		}
		isArray = c == '['
		if err := br.UnreadByte(); err != nil {
			return err
		}
		break
	}

	dec := json.NewDecoder(br)
	if isArray {
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("read JSON array: %w", err)
		}
	}
	var raw json.RawMessage
	var buf bytes.Buffer
	buf.Grow(textChunkThreshold)
	for !isArray || dec.More() {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := dec.Decode(&raw)
		if !isArray && errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("decode JSON: %w", err)
		}
		if len(raw) == 0 {
			continue
		}
		if raw[0] != '{' {
			if !isArray {
				return fmt.Errorf("expected JSON object")
			}
			buf.WriteString(`{"value":`)
		}
		if err := json.Compact(&buf, raw); err != nil {
			return fmt.Errorf("compact JSON: %w", err)
		}
		if raw[0] != '{' {
			buf.WriteByte('}')
		}
		buf.WriteByte('\n')
		if buf.Len() >= textChunkThreshold {
			if err := emit(buf.Bytes()); err != nil {
				return err
			}
			buf.Reset()
		}
	}
	if isArray {
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("read end of JSON array: %w", err)
		}
		if _, err := dec.Token(); !errors.Is(err, io.EOF) {
			if err == nil {
				return errors.New("unexpected data after JSON array")
			}
			return fmt.Errorf("read after JSON array: %w", err)
		}
	}
	if buf.Len() > 0 {
		return emit(buf.Bytes())
	}
	return nil
}

var csvJSONNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

func parseCSVDelimiter(s string) (rune, error) {
	if s == "" || s == "," {
		return ',', nil
	}
	if s == `\t` || s == "\t" {
		return '\t', nil
	}
	runes := []rune(s)
	if len(runes) == 1 && runes[0] != '"' && runes[0] != '\r' && runes[0] != '\n' {
		return runes[0], nil
	}
	return 0, fmt.Errorf("%w: delimiter must be one character or \\t (got %q)", ErrInvalidSpec, s)
}

func streamCSVRecords(ctx context.Context, r io.Reader, delimiter string, emit func([]byte) error) error {
	comma, err := parseCSVDelimiter(delimiter)
	if err != nil {
		return err
	}
	br := bufio.NewReaderSize(r, 64<<10)
	const bom = "\xef\xbb\xbf"
	if head, perr := br.Peek(len(bom)); perr == nil && string(head) == bom {
		_, _ = br.Discard(len(bom))
	}
	cr := csv.NewReader(br)
	cr.LazyQuotes = true
	cr.FieldsPerRecord = 0
	cr.Comma = comma

	header, err := cr.Read()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read CSV header: %w", err)
	}
	seenHeaders := make(map[string]struct{}, len(header))
	for _, col := range header {
		if _, dup := seenHeaders[col]; dup {
			return fmt.Errorf("duplicate CSV header column %q", col)
		}
		seenHeaders[col] = struct{}{}
	}
	cr.FieldsPerRecord = len(header)

	var buf bytes.Buffer
	buf.Grow(textChunkThreshold)
	obj := make(map[string]any, len(header))
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read CSV: %w", err)
		}
		clear(obj)
		for i, val := range rec {
			if val == "" {
				continue
			}
			if csvJSONNumber.MatchString(val) {
				obj[header[i]] = json.Number(val)
			} else {
				obj[header[i]] = val
			}
		}
		line, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		buf.Write(line)
		buf.WriteByte('\n')
		if buf.Len() >= textChunkThreshold {
			if err := emit(buf.Bytes()); err != nil {
				return err
			}
			buf.Reset()
		}
	}
	if buf.Len() > 0 {
		return emit(buf.Bytes())
	}
	return nil
}
