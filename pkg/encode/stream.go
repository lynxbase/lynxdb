package encode

import (
	"context"
	"encoding/binary"
	"io"
	"math"
	"strconv"
	"sync"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// streamChunkCap is the pooled 64 KiB write chunk buffer size used by
	// streaming formatters so large exports keep heap usage O(1).
	streamChunkCap = 64 << 10
	// streamFlushThreshold flushes before a typical row forces the 64 KiB
	// buffer to reallocate.
	streamFlushThreshold = 60 << 10
	// maxStreamPoolCap avoids retaining outlier buffers after huge rows.
	maxStreamPoolCap = 256 << 10
)

type streamBuffer struct {
	b []byte
}

var streamBufPool = sync.Pool{
	New: func() any {
		return &streamBuffer{b: make([]byte, 0, streamChunkCap)}
	},
}

func getStreamBuffer() *streamBuffer {
	sb := streamBufPool.Get().(*streamBuffer)
	sb.b = sb.b[:0]
	return sb
}

func putStreamBuffer(sb *streamBuffer) {
	if sb == nil || cap(sb.b) > maxStreamPoolCap {
		return
	}
	sb.b = sb.b[:0]
	streamBufPool.Put(sb)
}

// StreamOptions configures zero-map streaming serialization for TSV, CSV,
// JSONEachRow, JSONCompact, and JSON output formats.
type StreamOptions struct {
	Columns        []string
	Schema         ir.Schema
	Start          int
	End            int
	WithNames      bool
	Locked         bool   // Use exactly Columns for fixed-schema table exports.
	NullText       string // e.g. `\N` for ClickHouse TSV/CSV, "" for REST CSV
	ElapsedSeconds float64
	RowsRead       int64
	BytesRead      int64
}

// WriteTSV streams table (or rows when table is nil) as TabSeparated values
// directly into w using a pooled 64 KiB chunk buffer.
func WriteTSV(ctx context.Context, w io.Writer, table *exec.Result, rows []map[string]event.Value, opts StreamOptions) error {
	start, end := clampRange(resultLen(table, rows), opts.Start, opts.End)
	nullText := opts.NullText

	sb := getStreamBuffer()
	defer putStreamBuffer(sb)
	buf := sb.b
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err
	}

	if table != nil {
		var stackNames [stackColLimit]string
		var stackSpecs [stackColLimit]colSpec
		names, specs := resolveTableColumns(table, opts.Columns, start, end, stackNames[:0], stackSpecs[:0])
		if opts.Locked {
			names, specs = names[:len(opts.Columns)], specs[:len(opts.Columns)]
		}
		for j := range specs {
			initColSpec(&specs[j], names[j], table, opts.Schema, end)
		}
		if opts.WithNames {
			for j, name := range names {
				if j > 0 {
					buf = append(buf, '\t')
				}
				buf = appendTSVString(buf, unsafe.Slice(unsafe.StringData(name), len(name)))
			}
			buf = append(buf, '\n')
		}
		for i := start; i < end; i++ {
			if i&255 == 0 && ctx.Err() != nil {
				sb.b = buf
				return ctx.Err()
			}
			for j := range specs {
				if j > 0 {
					buf = append(buf, '\t')
				}
				s := &specs[j]
				switch s.mode {
				case modeInt:
					buf = strconv.AppendInt(buf, s.ints[i], 10)
				case modeStringFlat:
					buf = appendTSVString(buf, s.strData[s.strEnds[i]:s.strEnds[i+1]])
				case modeFloat:
					buf = appendPlainFloat(buf, s.floats[i])
				case modeTime:
					buf = timestamp.AppendRFC3339(buf, s.ints[i])
				case modeBool:
					buf = strconv.AppendBool(buf, s.bools.Get(i))
				default:
					buf = appendTSVCellSlow(buf, s, i, nullText)
				}
			}
			buf = append(buf, '\n')
			if len(buf) >= streamFlushThreshold {
				if err := flush(); err != nil {
					sb.b = buf
					return err
				}
			}
		}
		err := flush()
		sb.b = buf
		return err
	}

	page := rows[start:end]
	var stackCols [stackColLimit]string
	cols := resolveRowColumns(opts.Columns, page, stackCols[:0])
	if opts.WithNames {
		for j, name := range cols {
			if j > 0 {
				buf = append(buf, '\t')
			}
			buf = appendTSVString(buf, unsafe.Slice(unsafe.StringData(name), len(name)))
		}
		buf = append(buf, '\n')
	}
	for i, row := range page {
		if i&255 == 0 && ctx.Err() != nil {
			sb.b = buf
			return ctx.Err()
		}
		for j, c := range cols {
			if j > 0 {
				buf = append(buf, '\t')
			}
			v, ok := row[c]
			if !ok {
				buf = append(buf, nullText...)
				continue
			}
			buf = appendTSVValue(buf, v, nullText)
		}
		buf = append(buf, '\n')
		if len(buf) >= streamFlushThreshold {
			if err := flush(); err != nil {
				sb.b = buf
				return err
			}
		}
	}
	err := flush()
	sb.b = buf
	return err
}

// WriteCSV streams table (or rows when table is nil) as RFC 4180 CSV directly
// into w using a pooled 64 KiB chunk buffer.
func WriteCSV(ctx context.Context, w io.Writer, table *exec.Result, rows []map[string]event.Value, opts StreamOptions) error {
	start, end := clampRange(resultLen(table, rows), opts.Start, opts.End)
	nullText := opts.NullText

	sb := getStreamBuffer()
	defer putStreamBuffer(sb)
	buf := sb.b
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err
	}

	if table != nil {
		var stackNames [stackColLimit]string
		var stackSpecs [stackColLimit]colSpec
		names, specs := resolveTableColumns(table, opts.Columns, start, end, stackNames[:0], stackSpecs[:0])
		if opts.Locked {
			names, specs = names[:len(opts.Columns)], specs[:len(opts.Columns)]
		}
		for j := range specs {
			initColSpec(&specs[j], names[j], table, opts.Schema, end)
		}
		if opts.WithNames {
			for j, name := range names {
				if j > 0 {
					buf = append(buf, ',')
				}
				buf = appendCSVString(buf, unsafe.Slice(unsafe.StringData(name), len(name)), nullText)
			}
			buf = append(buf, '\n')
		}
		for i := start; i < end; i++ {
			if i&255 == 0 && ctx.Err() != nil {
				sb.b = buf
				return ctx.Err()
			}
			for j := range specs {
				if j > 0 {
					buf = append(buf, ',')
				}
				s := &specs[j]
				switch s.mode {
				case modeInt:
					buf = strconv.AppendInt(buf, s.ints[i], 10)
				case modeStringFlat:
					buf = appendCSVString(buf, s.strData[s.strEnds[i]:s.strEnds[i+1]], nullText)
				case modeFloat:
					buf = appendPlainFloat(buf, s.floats[i])
				case modeTime:
					buf = timestamp.AppendRFC3339(buf, s.ints[i])
				case modeBool:
					buf = strconv.AppendBool(buf, s.bools.Get(i))
				default:
					buf = appendCSVCellSlow(buf, s, i, nullText)
				}
			}
			buf = append(buf, '\n')
			if len(buf) >= streamFlushThreshold {
				if err := flush(); err != nil {
					sb.b = buf
					return err
				}
			}
		}
		err := flush()
		sb.b = buf
		return err
	}

	page := rows[start:end]
	var stackCols [stackColLimit]string
	cols := resolveRowColumns(opts.Columns, page, stackCols[:0])
	if opts.WithNames {
		for j, name := range cols {
			if j > 0 {
				buf = append(buf, ',')
			}
			buf = appendCSVString(buf, unsafe.Slice(unsafe.StringData(name), len(name)), nullText)
		}
		buf = append(buf, '\n')
	}
	for i, row := range page {
		if i&255 == 0 && ctx.Err() != nil {
			sb.b = buf
			return ctx.Err()
		}
		for j, c := range cols {
			if j > 0 {
				buf = append(buf, ',')
			}
			v, ok := row[c]
			if !ok {
				buf = append(buf, nullText...)
				continue
			}
			buf = appendCSVValue(buf, v, nullText)
		}
		buf = append(buf, '\n')
		if len(buf) >= streamFlushThreshold {
			if err := flush(); err != nil {
				sb.b = buf
				return err
			}
		}
	}
	err := flush()
	sb.b = buf
	return err
}

// WriteJSONEachRow streams table (or rows when table is nil) as NDJSON
// (one JSON object per line) directly into w using a pooled 64 KiB buffer.
// Column key prefixes are pre-encoded once before entering the row loop.
func WriteJSONEachRow(ctx context.Context, w io.Writer, table *exec.Result, rows []map[string]event.Value, opts StreamOptions) error {
	start, end := clampRange(resultLen(table, rows), opts.Start, opts.End)

	sb := getStreamBuffer()
	defer putStreamBuffer(sb)
	buf := sb.b
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err
	}

	if table != nil {
		var stackNames [stackColLimit]string
		var stackSpecs [stackColLimit]colSpec
		names, specs := resolveTableColumns(table, opts.Columns, start, end, stackNames[:0], stackSpecs[:0])
		hasSparseField := false
		for j := range specs {
			initColSpec(&specs[j], names[j], table, opts.Schema, end)
			if specs[j].col != nil && specs[j].col.Field && (specs[j].valid != nil || specs[j].col.Kinds != nil || specs[j].col.Kind == exec.KindAny) {
				hasSparseField = true
			}
		}

		if !hasSparseField {
			var stackPrefixData [512]byte
			var stackPrefixEnds [stackColLimit + 1]int
			prefixData, prefixEnds := buildDenseJSONPrefixes(names, stackPrefixData[:0], stackPrefixEnds[:0])
			for i := start; i < end; i++ {
				if i&255 == 0 && ctx.Err() != nil {
					sb.b = buf
					return ctx.Err()
				}
				if len(specs) == 0 {
					buf = append(buf, '{', '}', '\n')
				} else {
					for j := range specs {
						buf = append(buf, prefixData[prefixEnds[j]:prefixEnds[j+1]]...)
						s := &specs[j]
						switch s.mode {
						case modeInt:
							buf = strconv.AppendInt(buf, s.ints[i], 10)
						case modeStringFlat:
							buf = variant.AppendJSONString(buf, s.strData[s.strEnds[i]:s.strEnds[i+1]])
						case modeFloat:
							buf = variant.AppendJSONFloat(buf, s.floats[i])
						case modeTime:
							buf = appendTime(buf, s.ints[i])
						case modeBool:
							buf = strconv.AppendBool(buf, s.bools.Get(i))
						default:
							buf = appendCellSlow(buf, s, i)
						}
					}
					buf = append(buf, '}', '\n')
				}
				if len(buf) >= streamFlushThreshold {
					if err := flush(); err != nil {
						sb.b = buf
						return err
					}
				}
			}
			err := flush()
			sb.b = buf
			return err
		}

		var stackKeyData [512]byte
		var stackKeyEnds [stackColLimit + 1]int
		keyData, keyEnds := buildSparseJSONKeys(names, stackKeyData[:0], stackKeyEnds[:0])
		for i := start; i < end; i++ {
			if i&255 == 0 && ctx.Err() != nil {
				sb.b = buf
				return ctx.Err()
			}
			buf = append(buf, '{')
			wrote := false
			for j := range specs {
				s := &specs[j]
				if isMissingFieldCell(s, i) {
					continue
				}
				if wrote {
					buf = append(buf, ',')
				}
				wrote = true
				buf = append(buf, keyData[keyEnds[j]:keyEnds[j+1]]...)
				buf = appendCell(buf, s, i)
			}
			buf = append(buf, '}', '\n')
			if len(buf) >= streamFlushThreshold {
				if err := flush(); err != nil {
					sb.b = buf
					return err
				}
			}
		}
		err := flush()
		sb.b = buf
		return err
	}

	page := rows[start:end]
	var stackCols [stackColLimit]string
	cols := resolveRowColumns(opts.Columns, page, stackCols[:0])
	var stackKeyData [512]byte
	var stackKeyEnds [stackColLimit + 1]int
	keyData, keyEnds := buildSparseJSONKeys(cols, stackKeyData[:0], stackKeyEnds[:0])
	for i, row := range page {
		if i&255 == 0 && ctx.Err() != nil {
			sb.b = buf
			return ctx.Err()
		}
		buf = append(buf, '{')
		wrote := false
		for j, c := range cols {
			v, ok := row[c]
			if !ok {
				continue
			}
			if wrote {
				buf = append(buf, ',')
			}
			wrote = true
			buf = append(buf, keyData[keyEnds[j]:keyEnds[j+1]]...)
			buf = AppendValue(buf, v)
		}
		buf = append(buf, '}', '\n')
		if len(buf) >= streamFlushThreshold {
			if err := flush(); err != nil {
				sb.b = buf
				return err
			}
		}
	}
	err := flush()
	sb.b = buf
	return err
}

// WriteClickHouseJSON streams ClickHouse JSON or JSONCompact format directly
// into w using a pooled 64 KiB chunk buffer:
// {"meta":[{"name":"...","type":"..."}],"data":[...],"rows":N,"statistics":{"elapsed":...,"rows_read":...,"bytes_read":...}}
func WriteClickHouseJSON(ctx context.Context, w io.Writer, table *exec.Result, rows []map[string]event.Value, opts StreamOptions, compact bool) error {
	start, end := clampRange(resultLen(table, rows), opts.Start, opts.End)

	sb := getStreamBuffer()
	defer putStreamBuffer(sb)
	buf := sb.b
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		_, err := w.Write(buf)
		buf = buf[:0]
		return err
	}

	buf = append(buf, `{"meta":[`...)
	if table != nil {
		var stackNames [stackColLimit]string
		var stackSpecs [stackColLimit]colSpec
		names, specs := resolveTableColumns(table, opts.Columns, start, end, stackNames[:0], stackSpecs[:0])
		for j := range specs {
			initColSpec(&specs[j], names[j], table, opts.Schema, end)
			if j > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, `{"name":`...)
			buf = appendJSONStr(buf, names[j])
			buf = append(buf, `,"type":`...)
			buf = appendJSONStr(buf, clickHouseTypeForSpec(&specs[j], opts.Schema, names[j]))
			buf = append(buf, '}')
		}
		buf = append(buf, `],"data":[`...)

		if compact {
			for i := start; i < end; i++ {
				if i&255 == 0 && ctx.Err() != nil {
					sb.b = buf
					return ctx.Err()
				}
				if i > start {
					buf = append(buf, ',')
				}
				buf = append(buf, '[')
				for j := range specs {
					if j > 0 {
						buf = append(buf, ',')
					}
					s := &specs[j]
					switch s.mode {
					case modeInt:
						buf = strconv.AppendInt(buf, s.ints[i], 10)
					case modeStringFlat:
						buf = variant.AppendJSONString(buf, s.strData[s.strEnds[i]:s.strEnds[i+1]])
					case modeFloat:
						buf = variant.AppendJSONFloat(buf, s.floats[i])
					case modeTime:
						buf = appendTime(buf, s.ints[i])
					case modeBool:
						buf = strconv.AppendBool(buf, s.bools.Get(i))
					default:
						buf = appendCellSlow(buf, s, i)
					}
				}
				buf = append(buf, ']')
				if len(buf) >= streamFlushThreshold {
					if err := flush(); err != nil {
						sb.b = buf
						return err
					}
				}
			}
		} else {
			var stackPrefixData [512]byte
			var stackPrefixEnds [stackColLimit + 1]int
			prefixData, prefixEnds := buildDenseJSONPrefixes(names, stackPrefixData[:0], stackPrefixEnds[:0])
			for i := start; i < end; i++ {
				if i&255 == 0 && ctx.Err() != nil {
					sb.b = buf
					return ctx.Err()
				}
				if i > start {
					buf = append(buf, ',')
				}
				if len(specs) == 0 {
					buf = append(buf, '{', '}')
				} else {
					for j := range specs {
						buf = append(buf, prefixData[prefixEnds[j]:prefixEnds[j+1]]...)
						s := &specs[j]
						switch s.mode {
						case modeInt:
							buf = strconv.AppendInt(buf, s.ints[i], 10)
						case modeStringFlat:
							buf = variant.AppendJSONString(buf, s.strData[s.strEnds[i]:s.strEnds[i+1]])
						case modeFloat:
							buf = variant.AppendJSONFloat(buf, s.floats[i])
						case modeTime:
							buf = appendTime(buf, s.ints[i])
						case modeBool:
							buf = strconv.AppendBool(buf, s.bools.Get(i))
						default:
							buf = appendCellSlow(buf, s, i)
						}
					}
					buf = append(buf, '}')
				}
				if len(buf) >= streamFlushThreshold {
					if err := flush(); err != nil {
						sb.b = buf
						return err
					}
				}
			}
		}
	} else {
		page := rows[start:end]
		var stackCols [stackColLimit]string
		cols := resolveRowColumns(opts.Columns, page, stackCols[:0])
		for j, c := range cols {
			if j > 0 {
				buf = append(buf, ',')
			}
			buf = append(buf, `{"name":`...)
			buf = appendJSONStr(buf, c)
			buf = append(buf, `,"type":`...)
			buf = appendJSONStr(buf, clickHouseTypeForRowCol(c, opts.Schema, page))
			buf = append(buf, '}')
		}
		buf = append(buf, `],"data":[`...)
		if compact {
			for i, row := range page {
				if i&255 == 0 && ctx.Err() != nil {
					sb.b = buf
					return ctx.Err()
				}
				if i > 0 {
					buf = append(buf, ',')
				}
				buf = append(buf, '[')
				for j, c := range cols {
					if j > 0 {
						buf = append(buf, ',')
					}
					v, ok := row[c]
					if !ok {
						buf = append(buf, "null"...)
						continue
					}
					buf = AppendValue(buf, v)
				}
				buf = append(buf, ']')
				if len(buf) >= streamFlushThreshold {
					if err := flush(); err != nil {
						sb.b = buf
						return err
					}
				}
			}
		} else {
			var stackPrefixData [512]byte
			var stackPrefixEnds [stackColLimit + 1]int
			prefixData, prefixEnds := buildDenseJSONPrefixes(cols, stackPrefixData[:0], stackPrefixEnds[:0])
			for i, row := range page {
				if i&255 == 0 && ctx.Err() != nil {
					sb.b = buf
					return ctx.Err()
				}
				if i > 0 {
					buf = append(buf, ',')
				}
				if len(cols) == 0 {
					buf = append(buf, '{', '}')
				} else {
					for j, c := range cols {
						buf = append(buf, prefixData[prefixEnds[j]:prefixEnds[j+1]]...)
						v, ok := row[c]
						if !ok {
							buf = append(buf, "null"...)
							continue
						}
						buf = AppendValue(buf, v)
					}
					buf = append(buf, '}')
				}
				if len(buf) >= streamFlushThreshold {
					if err := flush(); err != nil {
						sb.b = buf
						return err
					}
				}
			}
		}
	}

	buf = append(buf, `],"rows":`...)
	buf = strconv.AppendInt(buf, int64(end-start), 10)
	buf = append(buf, `,"statistics":{"elapsed":`...)
	buf = strconv.AppendFloat(buf, opts.ElapsedSeconds, 'f', 6, 64)
	buf = append(buf, `,"rows_read":`...)
	buf = strconv.AppendInt(buf, opts.RowsRead, 10)
	buf = append(buf, `,"bytes_read":`...)
	buf = strconv.AppendInt(buf, opts.BytesRead, 10)
	buf = append(buf, "}}\n"...)

	err := flush()
	sb.b = buf
	return err
}

func resultLen(table *exec.Result, rows []map[string]event.Value) int {
	if table != nil {
		return table.Rows
	}
	return len(rows)
}

func clampRange(n, start, end int) (int, int) {
	if start < 0 {
		start = 0
	}
	if start > n {
		start = n
	}
	if end <= 0 || end > n {
		end = n
	}
	if end < start {
		end = start
	}
	return start, end
}

// buildDenseJSONPrefixes pre-encodes `{"col0":`, `,"col1":`, ... into one
// contiguous byte slice (stack-backed when small) so hot row loops emit keys
// via single appends with zero heap allocations.
func buildDenseJSONPrefixes(names []string, dataBuf []byte, endsBuf []int) ([]byte, []int) {
	total := 0
	for _, n := range names {
		total += len(n) + 5
	}
	data := dataBuf
	if cap(data) < total {
		data = make([]byte, 0, total)
	}
	var ends []int
	if cap(endsBuf) >= len(names)+1 {
		ends = endsBuf[:len(names)+1]
		ends[0] = 0
	} else {
		ends = make([]int, len(names)+1)
	}
	for j, name := range names {
		if j == 0 {
			data = append(data, '{')
		} else {
			data = append(data, ',')
		}
		data = appendJSONStr(data, name)
		data = append(data, ':')
		ends[j+1] = len(data)
	}
	return data, ends
}

// buildSparseJSONKeys pre-encodes `"col":` for each column into one contiguous
// byte slice (stack-backed when small) for sparse event objects.
func buildSparseJSONKeys(names []string, dataBuf []byte, endsBuf []int) ([]byte, []int) {
	total := 0
	for _, n := range names {
		total += len(n) + 4
	}
	data := dataBuf
	if cap(data) < total {
		data = make([]byte, 0, total)
	}
	var ends []int
	if cap(endsBuf) >= len(names)+1 {
		ends = endsBuf[:len(names)+1]
		ends[0] = 0
	} else {
		ends = make([]int, len(names)+1)
	}
	for j, name := range names {
		data = appendJSONStr(data, name)
		data = append(data, ':')
		ends[j+1] = len(data)
	}
	return data, ends
}

func isMissingFieldCell(s *colSpec, row int) bool {
	if s.col == nil || !s.col.Field {
		return false
	}
	if s.valid != nil && !s.valid.Get(row) {
		return true
	}
	if s.col.Kinds != nil {
		return s.col.Kinds[row] == exec.KindAny
	}
	return s.col.Kind == exec.KindAny
}

func appendPlainFloat(dst []byte, f float64) []byte {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return appendPlainFloatSlow(dst, f)
	}
	return strconv.AppendFloat(dst, f, 'g', -1, 64)
}

//go:noinline
func appendPlainFloatSlow(dst []byte, f float64) []byte {
	if math.IsNaN(f) {
		return append(dst, "nan"...)
	}
	if f > 0 {
		return append(dst, "inf"...)
	}
	return append(dst, "-inf"...)
}

var tsvNeedEscape = [256]bool{
	0:    true,
	'\t': true,
	'\n': true,
	'\r': true,
	'\\': true,
}

var csvNeedQuote = [256]bool{
	',':  true,
	'"':  true,
	'\n': true,
	'\r': true,
}

// appendTSVString appends b in ClickHouse TabSeparated encoding using an
// 8-byte SWAR scan on the common no-escape path (copying in one memmove).
func appendTSVString(dst, b []byte) []byte {
	const (
		lo8    = 0x0101010101010101
		hi8    = 0x8080808080808080
		ctrl8  = 0x2020202020202020
		slash8 = 0x5c5c5c5c5c5c5c5c
	)
	rem := b
	for len(rem) >= 8 {
		w := binary.LittleEndian.Uint64(rem)
		bs := w ^ slash8
		if ((((w - ctrl8) &^ w) | ((bs - lo8) &^ bs)) & hi8) != 0 {
			break
		}
		rem = rem[8:]
	}
	for j, c := range rem {
		if tsvNeedEscape[c] {
			return appendTSVStringSlow(dst, b, len(b)-len(rem)+j)
		}
	}
	return append(dst, b...)
}

//go:noinline
func appendTSVStringSlow(dst, b []byte, i int) []byte {
	dst = append(dst, b[:i]...)
	for ; i < len(b); i++ {
		switch b[i] {
		case '\t':
			dst = append(dst, '\\', 't')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\\':
			dst = append(dst, '\\', '\\')
		case 0:
			dst = append(dst, '\\', '0')
		default:
			dst = append(dst, b[i])
		}
	}
	return dst
}

func appendTSVCellSlow(dst []byte, s *colSpec, row int, nullText string) []byte {
	switch s.mode {
	case modeIntNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return strconv.AppendInt(dst, s.ints[row], 10)
	case modeStringFlatNull:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendTSVString(dst, s.strData[s.strEnds[row]:s.strEnds[row+1]])
	case modeFloatNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendPlainFloat(dst, s.floats[row])
	case modeTimeNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return timestamp.AppendRFC3339(dst, s.ints[row])
	case modeBoolNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return strconv.AppendBool(dst, s.bools.Get(row))
	case modeStringWrap:
		if s.valid != nil && !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendTSVString(dst, s.col.Bytes(row))
	case modeVariant:
		if s.valid != nil && !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendTSVVariant(dst, s.col.Bytes(row), nullText)
	case modeNull:
		return append(dst, nullText...)
	default:
		return appendTSVAnyCell(dst, s.col, row, s.isTimestamp, nullText)
	}
}

func appendTSVVariant(dst, raw []byte, nullText string) []byte {
	var scratch [256]byte
	encoded, err := variant.AppendJSON(scratch[:0], raw)
	if err != nil {
		return append(dst, nullText...)
	}
	return appendTSVString(dst, encoded)
}

func appendTSVAnyCell(dst []byte, col *exec.Column, row int, isTimestamp bool, nullText string) []byte {
	if valid := col.Valid(); valid != nil && !valid.Get(row) {
		return append(dst, nullText...)
	}
	kind := col.Kind
	if col.Kinds != nil {
		kind = col.Kinds[row]
	}
	switch kind {
	case vec.KindBool:
		return strconv.AppendBool(dst, col.Bools().Get(row))
	case vec.KindInt:
		if isTimestamp {
			return timestamp.AppendRFC3339(dst, col.Ints()[row])
		}
		return strconv.AppendInt(dst, col.Ints()[row], 10)
	case vec.KindFloat:
		return appendPlainFloat(dst, col.Floats()[row])
	case vec.KindString:
		return appendTSVString(dst, col.Bytes(row))
	case vec.KindVariant:
		return appendTSVVariant(dst, col.Bytes(row), nullText)
	default:
		return append(dst, nullText...)
	}
}

func appendTSVValue(dst []byte, v event.Value, nullText string) []byte {
	switch v.Type() {
	case event.FieldTypeBool:
		return strconv.AppendBool(dst, v.AsBool())
	case event.FieldTypeInt:
		return strconv.AppendInt(dst, v.AsInt(), 10)
	case event.FieldTypeFloat:
		return appendPlainFloat(dst, v.AsFloat())
	case event.FieldTypeString:
		s := v.AsString()
		return appendTSVString(dst, unsafe.Slice(unsafe.StringData(s), len(s)))
	case event.FieldTypeTimestamp:
		return timestamp.AppendRFC3339(dst, v.AsTimestamp().UnixNano())
	case event.FieldTypeDuration:
		return strconv.AppendInt(dst, int64(v.AsDuration()), 10)
	case event.FieldTypeArray, event.FieldTypeObject:
		var scratch [256]byte
		return appendTSVString(dst, AppendValue(scratch[:0], v))
	default:
		return append(dst, nullText...)
	}
}

// appendCSVString appends b in RFC 4180 CSV encoding using an 8-byte SWAR scan
// on the common unquoted fast path.
func appendCSVString(dst, b []byte, nullText string) []byte {
	const (
		lo8    = 0x0101010101010101
		hi8    = 0x8080808080808080
		ctrl8  = 0x2020202020202020
		comma8 = 0x2c2c2c2c2c2c2c2c
		quote8 = 0x2222222222222222
	)
	if len(nullText) > 0 && len(b) == len(nullText) && string(b) == nullText {
		return appendCSVStringSlow(dst, b)
	}
	rem := b
	for len(rem) >= 8 {
		w := binary.LittleEndian.Uint64(rem)
		cm := w ^ comma8
		qt := w ^ quote8
		if ((((w - ctrl8) &^ w) | ((cm - lo8) &^ cm) | ((qt - lo8) &^ qt)) & hi8) != 0 {
			break
		}
		rem = rem[8:]
	}
	for _, c := range rem {
		if csvNeedQuote[c] {
			return appendCSVStringSlow(dst, b)
		}
	}
	return append(dst, b...)
}

//go:noinline
func appendCSVStringSlow(dst, b []byte) []byte {
	dst = append(dst, '"')
	start := 0
	for i, c := range b {
		if c == '"' {
			dst = append(dst, b[start:i]...)
			dst = append(dst, '"', '"')
			start = i + 1
		}
	}
	dst = append(dst, b[start:]...)
	return append(dst, '"')
}

func appendCSVCellSlow(dst []byte, s *colSpec, row int, nullText string) []byte {
	switch s.mode {
	case modeIntNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return strconv.AppendInt(dst, s.ints[row], 10)
	case modeStringFlatNull:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendCSVString(dst, s.strData[s.strEnds[row]:s.strEnds[row+1]], nullText)
	case modeFloatNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendPlainFloat(dst, s.floats[row])
	case modeTimeNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return timestamp.AppendRFC3339(dst, s.ints[row])
	case modeBoolNullable:
		if !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return strconv.AppendBool(dst, s.bools.Get(row))
	case modeStringWrap:
		if s.valid != nil && !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendCSVString(dst, s.col.Bytes(row), nullText)
	case modeVariant:
		if s.valid != nil && !s.valid.Get(row) {
			return append(dst, nullText...)
		}
		return appendCSVVariant(dst, s.col.Bytes(row), nullText)
	case modeNull:
		return append(dst, nullText...)
	default:
		return appendCSVAnyCell(dst, s.col, row, s.isTimestamp, nullText)
	}
}

func appendCSVVariant(dst, raw []byte, nullText string) []byte {
	var scratch [256]byte
	encoded, err := variant.AppendJSON(scratch[:0], raw)
	if err != nil {
		return append(dst, nullText...)
	}
	return appendCSVString(dst, encoded, nullText)
}

func appendCSVAnyCell(dst []byte, col *exec.Column, row int, isTimestamp bool, nullText string) []byte {
	if valid := col.Valid(); valid != nil && !valid.Get(row) {
		return append(dst, nullText...)
	}
	kind := col.Kind
	if col.Kinds != nil {
		kind = col.Kinds[row]
	}
	switch kind {
	case vec.KindBool:
		return strconv.AppendBool(dst, col.Bools().Get(row))
	case vec.KindInt:
		if isTimestamp {
			return timestamp.AppendRFC3339(dst, col.Ints()[row])
		}
		return strconv.AppendInt(dst, col.Ints()[row], 10)
	case vec.KindFloat:
		return appendPlainFloat(dst, col.Floats()[row])
	case vec.KindString:
		return appendCSVString(dst, col.Bytes(row), nullText)
	case vec.KindVariant:
		return appendCSVVariant(dst, col.Bytes(row), nullText)
	default:
		return append(dst, nullText...)
	}
}

func appendCSVValue(dst []byte, v event.Value, nullText string) []byte {
	switch v.Type() {
	case event.FieldTypeBool:
		return strconv.AppendBool(dst, v.AsBool())
	case event.FieldTypeInt:
		return strconv.AppendInt(dst, v.AsInt(), 10)
	case event.FieldTypeFloat:
		return appendPlainFloat(dst, v.AsFloat())
	case event.FieldTypeString:
		s := v.AsString()
		return appendCSVString(dst, unsafe.Slice(unsafe.StringData(s), len(s)), nullText)
	case event.FieldTypeTimestamp:
		return timestamp.AppendRFC3339(dst, v.AsTimestamp().UnixNano())
	case event.FieldTypeDuration:
		return strconv.AppendInt(dst, int64(v.AsDuration()), 10)
	case event.FieldTypeArray, event.FieldTypeObject:
		var scratch [256]byte
		return appendCSVString(dst, AppendValue(scratch[:0], v), nullText)
	default:
		return append(dst, nullText...)
	}
}

func clickHouseTypeForSpec(s *colSpec, schema ir.Schema, name string) string {
	if !schema.Open {
		if col, ok := schema.Lookup(name); ok && col.Type.Kind != ir.KindAny {
			return clickHouseTypeFromIR(schema, name)
		}
	}
	switch s.mode {
	case modeInt:
		return "Int64"
	case modeIntNullable:
		return "Nullable(Int64)"
	case modeTime:
		return "DateTime64(9, 'UTC')"
	case modeTimeNullable:
		return "Nullable(DateTime64(9, 'UTC'))"
	case modeFloat:
		return "Float64"
	case modeFloatNullable:
		return "Nullable(Float64)"
	case modeBool:
		return "Bool"
	case modeBoolNullable:
		return "Nullable(Bool)"
	case modeStringFlat:
		return "String"
	case modeStringFlatNull:
		return "Nullable(String)"
	case modeStringWrap:
		if s.valid != nil {
			return "Nullable(String)"
		}
		return "String"
	case modeVariant:
		return "String"
	case modeNull:
		return clickHouseTypeFromIR(schema, name)
	default:
		return clickHouseTypeFromIR(schema, name)
	}
}

func clickHouseTypeFromIR(schema ir.Schema, name string) string {
	if name == ir.TimeColumn {
		return "DateTime64(9, 'UTC')"
	}
	col, ok := schema.Lookup(name)
	if !ok {
		return "Nullable(String)"
	}
	var base string
	switch col.Type.Kind {
	case ir.KindInt:
		base = "Int64"
	case ir.KindFloat:
		base = "Float64"
	case ir.KindBool:
		base = "Bool"
	case ir.KindTimestamp:
		base = "DateTime64(9, 'UTC')"
	case ir.KindDuration:
		base = "Int64"
	case ir.KindString:
		base = "String"
	default:
		base = "String"
	}
	if col.Nullable {
		return "Nullable(" + base + ")"
	}
	return base
}

func clickHouseTypeForRowCol(name string, schema ir.Schema, page []map[string]event.Value) string {
	if _, ok := schema.Lookup(name); ok || name == ir.TimeColumn {
		return clickHouseTypeFromIR(schema, name)
	}
	for _, row := range page {
		if v, ok := row[name]; ok {
			switch v.Type() {
			case event.FieldTypeInt, event.FieldTypeDuration:
				return "Int64"
			case event.FieldTypeFloat:
				return "Float64"
			case event.FieldTypeBool:
				return "Bool"
			case event.FieldTypeTimestamp:
				return "DateTime64(9, 'UTC')"
			case event.FieldTypeString:
				return "String"
			}
		}
	}
	return "Nullable(String)"
}
