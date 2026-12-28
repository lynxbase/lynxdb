package shred

import (
	"bytes"
	"math"
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// LineError reports a rejected line of an NDJSON chunk.
type LineError struct {
	Line int // zero-based among the non-empty lines
	Err  error
}

// SplitLines returns the prefix of data holding at most maxLines lines and
// what follows it.
func SplitLines(data []byte, maxLines int) (chunk, rest []byte) {
	pos := 0
	for n := 0; n < maxLines && pos < len(data); n++ {
		end := bytes.IndexByte(data[pos:], '\n')
		if end < 0 {
			return data, nil
		}
		pos += end + 1
	}

	return data[:pos], data[pos:]
}

// AddNDJSON appends one row per non-empty line of data and returns the
// number of rows it dropped for being older than in.Since. A line that is
// not a JSON object is kept as text when in.Text is set, and skipped and
// reported in errs otherwise; SplitLines keeps a chunk within the batch's
// remaining rows.
func (b *Batch) AddNDJSON(data []byte, ts int64, in Intake, errs []LineError) ([]LineError, int) {
	errs, expired, _ := b.addNDJSON(data, ts, in, errs, nil, false)
	return errs, expired
}

// AddNDJSONTrackExpired is AddNDJSON that also appends the zero-based non-empty
// line index of each expired row to expiredLines.
func (b *Batch) AddNDJSONTrackExpired(data []byte, ts int64, in Intake, errs []LineError, expiredLines []int) ([]LineError, int, []int) {
	return b.addNDJSON(data, ts, in, errs, expiredLines, true)
}

func (b *Batch) addNDJSON(data []byte, ts int64, in Intake, errs []LineError, expiredLines []int, trackExpired bool) ([]LineError, int, []int) {
	since, expired := in.Since, 0
	if since == 0 {
		since = math.MinInt64
	}
	for line := 0; len(data) > 0; {
		end := bytes.IndexByte(data, '\n')
		doc := data
		if end >= 0 {
			doc, data = data[:end], data[end+1:]
		} else {
			data = nil
		}
		if len(bytes.TrimSpace(doc)) == 0 {
			continue
		}
		kept, err := b.addJSON(doc, ts, since)
		switch {
		case err == nil:
		case in.Text:
			kept = b.addText(bytes.TrimSuffix(doc, []byte{'\r'}), ts, since)
		default:
			kept = true
			errs = append(errs, LineError{Line: line, Err: err})
		}
		if !kept {
			expired++
			if trackExpired {
				expiredLines = append(expiredLines, line)
			}
		}
		line++
	}

	return errs, expired, expiredLines
}

// AppendBatchNDJSON encodes every row of b as one NDJSON object line appended
// to dst. It preserves exact row timestamps via "_time" and all typed column
// values (including bodyless and structured OTLP logs) so WAL replay reproduces
// the same columnar rows without storing internal shred layouts in WAL frames.
func AppendBatchNDJSON(dst []byte, b *Batch) []byte {
	if b == nil || b.Rows == 0 {
		return dst
	}
	rows := min(b.Rows, len(b.Times))
	if rows == 0 {
		return dst
	}
	cols := b.cols
	active := make([]*Column, 0, len(cols))
	for _, c := range cols {
		if c.Count > 0 {
			active = append(active, c)
		}
	}
	cursors := make([]int, len(active))

	for r := 0; r < rows; r++ {
		dst = append(dst, '{')
		wrote := false
		ts := b.Times[r]
		if ts != 0 {
			dst = append(dst, `"_time":`...)
			dst = strconv.AppendInt(dst, ts, 10)
			wrote = true
		}
		for i, c := range active {
			pos := cursors[i]
			if pos >= c.Count {
				continue
			}
			var valIdx int
			if c.Sparse {
				if int(c.RowIDs[pos]) != r {
					continue
				}
				valIdx = pos
				cursors[i] = pos + 1
			} else {
				if pos != r {
					continue
				}
				valIdx = r
				cursors[i] = pos + 1
			}
			if c.Path == "_time" && ts != 0 {
				continue
			}
			if wrote {
				dst = append(dst, ',')
			}
			dst = variant.AppendJSONString(dst, []byte(c.Path))
			dst = append(dst, ':')
			switch c.Kind {
			case vec.KindInt:
				dst = strconv.AppendInt(dst, c.Ints[valIdx], 10)
			case vec.KindFloat:
				dst = variant.AppendJSONFloat(dst, c.Floats[valIdx])
			case vec.KindBool:
				if c.Bools[valIdx] != 0 {
					dst = append(dst, "true"...)
				} else {
					dst = append(dst, "false"...)
				}
			case vec.KindString:
				dst = variant.AppendJSONString(dst, c.Bytes(valIdx))
			case vec.KindVariant:
				var err error
				dst, err = variant.AppendJSON(dst, c.Bytes(valIdx))
				if err != nil {
					dst = append(dst, "null"...)
				}
			default:
				dst = append(dst, "null"...)
			}
			wrote = true
		}
		dst = append(dst, '}', '\n')
	}
	return dst
}
