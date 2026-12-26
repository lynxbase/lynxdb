package encode

import (
	"context"
	"io"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

const (
	// DefaultStreamFlushBytes is the 1 MiB pooled buffer flush threshold for
	// incremental NDJSON streaming.
	DefaultStreamFlushBytes = 1 << 20
	// DefaultStreamFlushInterval bounds the time buffered rows wait before
	// flushing on trickling streams.
	DefaultStreamFlushInterval = 250 * time.Millisecond
	// maxNDJSONPoolCap avoids retaining outlier buffers after huge rows.
	maxNDJSONPoolCap = 4 << 20
)

var ndjsonBufPool = sync.Pool{
	New: func() any {
		return &Buffer{B: make([]byte, 0, DefaultStreamFlushBytes)}
	},
}

func getNDJSONBuffer() *Buffer {
	b := ndjsonBufPool.Get().(*Buffer)
	b.B = b.B[:0]

	return b
}

func putNDJSONBuffer(b *Buffer) {
	if b == nil || cap(b.B) > maxNDJSONPoolCap {
		return
	}
	b.B = b.B[:0]
	ndjsonBufPool.Put(b)
}

// StreamEncoderConfig supplies the transport and format options for one export.
type StreamEncoderConfig struct {
	Writer        io.Writer
	Flush         func() error
	OnFirstWrite  func()
	FlushBytes    int
	FlushInterval time.Duration
	FixedColumns  []string
	Resolver      *SchemaResolver
	ArrowZstd     bool
}

// StreamEncoder incrementally encodes columnar *exec.Result batches as NDJSON
// into a pooled 1 MiB buffer with size and interval flush thresholds.
// StreamEncoder is not safe for concurrent use; callers invoke it from a single
// serializer goroutine and must call Release when done.
type StreamEncoder struct {
	w             io.Writer
	flushFn       func() error
	onFirstWrite  func()
	flushBytes    int
	flushInterval time.Duration
	fixed         []string

	buf       *Buffer
	lastFlush time.Time
	wroteAny  bool
	array     bool
	writeErr  error
	rows      int64

	// Reusable per-batch encoding state to keep steady-state batches alloc-free.
	names       []string
	specs       []colSpec
	cachedNames []string
	cachedDense bool
	prefixData  []byte
	prefixEnds  []int
	keyData     []byte
	keyEnds     []int
}

// NewStreamEncoder returns a StreamEncoder backed by a pooled 1 MiB buffer.
func NewStreamEncoder(cfg StreamEncoderConfig) *StreamEncoder {
	flushBytes := cfg.FlushBytes
	if flushBytes <= 0 {
		flushBytes = DefaultStreamFlushBytes
	}
	flushInterval := cfg.FlushInterval
	if flushInterval == 0 {
		flushInterval = DefaultStreamFlushInterval
	}
	return &StreamEncoder{
		w:             cfg.Writer,
		flushFn:       cfg.Flush,
		onFirstWrite:  cfg.OnFirstWrite,
		flushBytes:    flushBytes,
		flushInterval: flushInterval,
		fixed:         cfg.FixedColumns,
		buf:           getNDJSONBuffer(),
		lastFlush:     time.Now(),
	}
}

// Release returns the pooled write buffer. Safe to call more than once.
func (e *StreamEncoder) Release() {
	if e.buf != nil {
		putNDJSONBuffer(e.buf)
		e.buf = nil
	}
}

// Rows returns the total number of data rows appended to the encoder.
func (e *StreamEncoder) Rows() int64 { return e.rows }

// WriteErr returns the first transport write or flush error encountered, if any.
func (e *StreamEncoder) WriteErr() error { return e.writeErr }

// WroteAny lets transport adapters check whether a stream has started
// before choosing between an HTTP error and a terminal error frame.
func (e *StreamEncoder) WroteAny() bool { return e.wroteAny }

// WriteBatch encodes all rows in table as NDJSON lines, flushing whenever the
// buffer reaches FlushBytes or FlushInterval elapses between flushes.
func (e *StreamEncoder) WriteBatch(ctx context.Context, table *exec.Result, schema ir.Schema) error {
	if table == nil || table.Rows == 0 {
		return nil
	}
	if e.writeErr != nil {
		return e.writeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	n := table.Rows
	fixed := e.fixed
	if len(fixed) == 0 && !schema.Open {
		fixed = schema.Names()
	}
	names, specs := resolveTableColumns(table, fixed, 0, n, e.names[:0], e.specs[:0])
	e.names, e.specs = names, specs

	hasSparseField := false
	for j := range specs {
		initColSpec(&specs[j], names[j], table, schema, n)
		if specs[j].col != nil && specs[j].col.Field && (specs[j].valid != nil || specs[j].col.Kinds != nil || specs[j].col.Kind == exec.KindAny) {
			hasSparseField = true
		}
	}

	buf := e.buf.B
	flushBytes := e.flushBytes
	flushInterval := e.flushInterval

	if !hasSparseField {
		if !e.cachedDense || !slices.Equal(e.cachedNames, names) {
			e.prefixData, e.prefixEnds = buildDenseJSONPrefixes(names, e.prefixData[:0], e.prefixEnds[:0])
			e.cachedNames = append(e.cachedNames[:0], names...)
			e.cachedDense = true
		}
		prefixData, prefixEnds := e.prefixData, e.prefixEnds
		if len(specs) > 0 {
			_ = prefixEnds[len(specs)]
		}
		for i := 0; i < n; i++ {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					e.buf.B = buf
					return err
				}
				if flushInterval > 0 && len(buf) > 0 && time.Since(e.lastFlush) >= flushInterval {
					e.buf.B = buf
					if err := e.Flush(); err != nil {
						return err
					}
					buf = e.buf.B
				}
			}
			if e.array && e.rows > 0 {
				buf = append(buf, ',')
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
			e.rows++
			if len(buf) >= flushBytes {
				e.buf.B = buf
				if err := e.Flush(); err != nil {
					return err
				}
				buf = e.buf.B
			}
		}
		e.buf.B = buf
		return nil
	}

	if e.cachedDense || !slices.Equal(e.cachedNames, names) {
		e.keyData, e.keyEnds = buildSparseJSONKeys(names, e.keyData[:0], e.keyEnds[:0])
		e.cachedNames = append(e.cachedNames[:0], names...)
		e.cachedDense = false
	}
	keyData, keyEnds := e.keyData, e.keyEnds
	if len(specs) > 0 {
		_ = keyEnds[len(specs)]
	}
	for i := 0; i < n; i++ {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				e.buf.B = buf
				return err
			}
			if flushInterval > 0 && len(buf) > 0 && time.Since(e.lastFlush) >= flushInterval {
				e.buf.B = buf
				if err := e.Flush(); err != nil {
					return err
				}
				buf = e.buf.B
			}
		}
		if e.array && e.rows > 0 {
			buf = append(buf, ',')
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
		e.rows++
		if len(buf) >= flushBytes {
			e.buf.B = buf
			if err := e.Flush(); err != nil {
				return err
			}
			buf = e.buf.B
		}
	}
	e.buf.B = buf
	return nil
}

// Flush writes any buffered bytes to the underlying writer and invokes the
// transport flush hook when configured.
func (e *StreamEncoder) Flush() error {
	if e.writeErr != nil {
		return e.writeErr
	}
	if len(e.buf.B) == 0 {
		return nil
	}
	if !e.wroteAny {
		e.wroteAny = true
		if e.onFirstWrite != nil {
			e.onFirstWrite()
		}
	}
	_, err := e.w.Write(e.buf.B)
	e.buf.B = e.buf.B[:0]
	if err != nil {
		e.writeErr = err
		return err
	}
	e.lastFlush = time.Now()
	if e.flushFn != nil {
		if err := e.flushFn(); err != nil {
			e.writeErr = err
			return err
		}
	}
	return nil
}

// WriteFinalLine appends a terminal frame (such as __meta or __error), writes
// all buffered bytes to the underlying writer, invokes onWritten once the
// bytes are written, and then flushes the transport. Calling onWritten before
// Flush ensures a panic inside Flush does not trigger a duplicate terminal frame.
func (e *StreamEncoder) WriteFinalLine(line []byte, onWritten func()) error {
	if e.writeErr != nil {
		return e.writeErr
	}
	if e.array {
		e.buf.B = append(e.buf.B, ']', '\n')
	} else {
		e.buf.B = append(e.buf.B, line...)
		if len(line) == 0 || line[len(line)-1] != '\n' {
			e.buf.B = append(e.buf.B, '\n')
		}
	}
	if !e.wroteAny {
		e.wroteAny = true
		if e.onFirstWrite != nil {
			e.onFirstWrite()
		}
	}
	_, err := e.w.Write(e.buf.B)
	e.buf.B = e.buf.B[:0]
	if err != nil {
		e.writeErr = err
		return err
	}
	e.lastFlush = time.Now()
	if onWritten != nil {
		onWritten()
	}
	if e.flushFn != nil {
		if err := e.flushFn(); err != nil {
			e.writeErr = err
			return err
		}
	}
	return nil
}
