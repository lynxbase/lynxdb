package encode

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"
	"unsafe"

	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/encode/arrow"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type arrowWriter struct {
	ipc     arrow.Writer
	fields  []arrow.Field
	index   map[string]int
	columns []*exec.Column
	nulls   []int
	buffers [][]byte
	scratch []arrowScratch
}

type arrowScratch struct {
	validity, offsets, data []byte
}

var arrowPool = sync.Pool{New: func() any { return &arrowWriter{index: make(map[string]int)} }}

var ipcZstd = sync.Pool{New: func() any {
	z, _ := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	return z
}}

func (a *arrowWriter) open(cfg StreamEncoderConfig, s ResolvedSchema, b *exec.Result) error {
	a.ipc.Out = cfg.Writer
	if cfg.ArrowZstd {
		a.ipc.Zstd = ipcZstd.Get().(*zstd.Encoder)
	}
	n := len(s.Columns)
	a.fields = slices.Grow(a.fields[:0], n)[:n]
	a.columns = slices.Grow(a.columns[:0], n)[:n]
	a.nulls = slices.Grow(a.nulls[:0], n)[:n]
	a.scratch = slices.Grow(a.scratch[:0], n)[:n]
	a.buffers = slices.Grow(a.buffers[:0], 3*n)
	for i, c := range s.Columns {
		a.index[c.Name] = i
		f := arrow.Field{Name: c.Name}
		switch c.Type.Kind {
		case ir.KindInt, ir.KindDuration:
			f.Type = arrow.Int64
		case ir.KindFloat:
			f.Type = arrow.Float64
		case ir.KindTimestamp:
			f.Type = arrow.Timestamp
		case ir.KindBool:
			f.Type = arrow.Bool
		default:
			f.Type = arrow.UTF8
			f.Variant = c.Type.Kind != ir.KindString
		}
		a.fields[i] = f
	}
	if b != nil && b.Rows > 0 {
		for i := range b.Columns {
			c := &b.Columns[i]
			j, ok := a.index[c.Name]
			if !ok || a.fields[j].Type != arrow.UTF8 {
				continue
			}
			if ends, _, flat := c.StringParts(); !flat || len(ends) > b.Rows && ends[b.Rows]-ends[0] > math.MaxInt32 {
				a.fields[j].Type = arrow.LargeUTF8
			}
		}
	}
	return a.ipc.WriteSchema(a.fields)
}

func (a *arrowWriter) close() error { return a.ipc.Close() }

func (a *arrowWriter) release() {
	if a.ipc.Zstd != nil {
		ipcZstd.Put(a.ipc.Zstd)
		a.ipc.Zstd = nil
		// Compressed buffers may be as large as the input.
		return
	}
	if cap(a.fields) > 128 {
		return
	}
	a.ipc.Out = nil
	clear(a.fields)
	clear(a.columns)
	clear(a.index)
	clear(a.buffers)
	clear(a.scratch)
	arrowPool.Put(a)
}

// LynxDB's release platforms are little endian. IPC writes are synchronous,
// so no slice can outlive the execution batch that owns its storage.
func rawBytes[T int64 | float64 | uint64 | uint32](v []T) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(v))), len(v)*int(unsafe.Sizeof(*new(T))))
}

func (a *arrowWriter) batch(ctx context.Context, b *exec.Result) error {
	if b.Rows == 0 {
		return nil
	}
	clear(a.columns)
	for i := range b.Columns {
		c := &b.Columns[i]
		if j, ok := a.index[c.Name]; ok {
			a.columns[j] = c
		}
	}
	a.buffers = a.buffers[:0]
	for i, c := range a.columns {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := a.column(i, c, b.Rows); err != nil {
			return err
		}
	}
	err := a.ipc.WriteBatch(b.Rows, a.nulls, a.buffers)
	clear(a.buffers)
	clear(a.columns)
	return err
}

func (a *arrowWriter) column(i int, c *exec.Column, n int) error {
	f, s := a.fields[i], &a.scratch[i]
	// Dense and sparse flat vectors share their backing buffers with IPC.
	if c != nil && c.Kind != exec.KindAny && c.Kind != vec.KindNull && !f.Variant {
		valid := c.Valid()
		a.nulls[i] = 0
		var bitmap []byte
		if valid != nil {
			a.nulls[i] = n - valid.Rank(n)
			if a.nulls[i] != 0 {
				bitmap = bitmapBytes(valid, n, &s.validity)
			}
		}
		a.buffers = append(a.buffers, bitmap)
		switch {
		case (f.Type == arrow.Int64 || f.Type == arrow.Timestamp) && c.Kind == vec.KindInt:
			a.buffers = append(a.buffers, rawBytes(c.Ints()[:n]))
			return nil
		case f.Type == arrow.Float64 && c.Kind == vec.KindFloat:
			a.buffers = append(a.buffers, rawBytes(c.Floats()[:n]))
			return nil
		case f.Type == arrow.Bool && c.Kind == vec.KindBool:
			a.buffers = append(a.buffers, bitmapBytes(c.Bools(), n, &s.data))
			return nil
		case f.Type == arrow.UTF8 && c.Kind == vec.KindString:
			if ends, data, ok := c.StringParts(); ok && ends[n]-ends[0] <= math.MaxInt32 {
				offsets := rawBytes(ends[:n+1])
				if base := ends[0]; base != 0 {
					s.offsets = s.offsets[:0]
					for _, off := range ends[:n+1] {
						s.offsets = binary.LittleEndian.AppendUint32(s.offsets, off-base)
					}
					offsets = s.offsets
				}
				a.buffers = append(a.buffers, offsets, data[ends[0]:ends[n]])
				return nil
			}
		}
		a.buffers = a.buffers[:len(a.buffers)-1]
	}
	return a.buildColumn(i, c, n)
}

// Slice may share the last bitmap byte with rows outside a requested page.
func bitmapBytes(bits vec.Bitmap, n int, scratch *[]byte) []byte {
	data := rawBytes([]uint64(bits))[:(n+7)/8]
	if n&7 == 0 {
		return data
	}
	*scratch = append((*scratch)[:0], data...)
	(*scratch)[len(data)-1] &= (1 << uint(n&7)) - 1
	return *scratch
}

func (a *arrowWriter) buildColumn(i int, c *exec.Column, n int) error {
	f, s := a.fields[i], &a.scratch[i]
	s.validity = append(s.validity[:0], make([]byte, (n+7)/8)...)
	s.offsets = s.offsets[:0]
	s.data = s.data[:0]
	if f.Type == arrow.Bool {
		s.data = append(s.data, make([]byte, (n+7)/8)...)
	}
	nulls := 0
	for row := 0; row < n; row++ {
		k := exec.KindAny
		if c != nil && (c.Valid() == nil || c.Valid().Get(row)) {
			k = c.Kind
			if c.Kinds != nil {
				k = c.Kinds[row]
			}
		}
		present := k != exec.KindAny && k != vec.KindNull
		if present {
			s.validity[row>>3] |= 1 << uint(row&7)
		} else {
			nulls++
		}
		switch f.Type {
		case arrow.UTF8, arrow.LargeUTF8:
			s.appendOffset(f.Type)
			if present {
				if f.Variant {
					s.data = appendAnyCell(s.data, c, row, false)
				} else if k == vec.KindString {
					s.data = append(s.data, c.Bytes(row)...)
				} else {
					return fmt.Errorf("arrow: incompatible type for %q", f.Name)
				}
			}
		case arrow.Bool:
			if present {
				if k != vec.KindBool {
					return fmt.Errorf("arrow: incompatible type for %q", f.Name)
				}
				if c.Bools().Get(row) {
					s.data[row>>3] |= 1 << uint(row&7)
				}
			}
		default:
			var bits uint64
			switch {
			case !present:
			case f.Type == arrow.Float64 && k == vec.KindFloat:
				bits = math.Float64bits(c.Floats()[row])
			case f.Type == arrow.Float64 && k == vec.KindInt:
				bits = math.Float64bits(float64(c.Ints()[row]))
			case k == vec.KindInt:
				bits = uint64(c.Ints()[row])
			default:
				return fmt.Errorf("arrow: incompatible type for %q", f.Name)
			}
			s.data = binary.LittleEndian.AppendUint64(s.data, bits)
		}
	}
	a.nulls[i] = nulls
	validity := s.validity
	if nulls == 0 {
		validity = nil
	}
	a.buffers = append(a.buffers, validity)
	if f.Type == arrow.UTF8 || f.Type == arrow.LargeUTF8 {
		if f.Type == arrow.UTF8 && len(s.data) > math.MaxInt32 {
			return fmt.Errorf("arrow: %q exceeds locked UTF8 offset range", f.Name)
		}
		s.appendOffset(f.Type)
		a.buffers = append(a.buffers, s.offsets)
	}
	a.buffers = append(a.buffers, s.data)
	return nil
}

func (s *arrowScratch) appendOffset(t arrow.Type) {
	if t == arrow.LargeUTF8 {
		s.offsets = binary.LittleEndian.AppendUint64(s.offsets, uint64(len(s.data)))
	} else {
		s.offsets = binary.LittleEndian.AppendUint32(s.offsets, uint32(len(s.data)))
	}
}
