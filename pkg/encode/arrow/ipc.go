// Package arrow writes the flat, nullable subset of Arrow IPC used by query
// results. Numeric and string buffers are borrowed until WriteBatch returns.
package arrow

import (
	"encoding/binary"
	"io"

	"github.com/klauspost/compress/zstd"
)

// Type values follow the Type union in Arrow's Schema.fbs.
type Type byte

const (
	Int64     Type = 2
	Float64   Type = 3
	UTF8      Type = 5
	Bool      Type = 6
	Timestamp Type = 10
	LargeUTF8 Type = 20
)

type Field struct {
	Name    string
	Type    Type
	Variant bool
}

// Writer frames a single IPC stream. The caller supplies the validity,
// values and optional variable-width data buffers in schema order.
type Writer struct {
	Out        io.Writer
	Zstd       *zstd.Encoder
	meta       flat
	compressed [][]byte
}

// flat builds Message.fbs and Schema.fbs in wire order. Each table carries
// its own vtable. Offsets point forward from the reference, except for the
// signed backwards distance from a table to its vtable.
type flat []byte

func (b *flat) reserve(n int) int {
	i := len(*b)
	*b = append(*b, make([]byte, n)...)
	return i
}

func (b *flat) align(n, extra int) { b.reserve((-(len(*b) + extra)) & (n - 1)) }

func (b flat) u16(i, v int) { binary.LittleEndian.PutUint16(b[i:], uint16(v)) }

func (b flat) u32(i, v int) { binary.LittleEndian.PutUint32(b[i:], uint32(v)) }

func (b flat) i64(i, v int) { binary.LittleEndian.PutUint64(b[i:], uint64(v)) }

func (b flat) link(i, target int) { b.u32(i, target-i) }

func (b *flat) table(ref, size int, fields ...int) int {
	b.align(2, 0)
	n := 4 + 2*len(fields)
	vt := b.reserve(n)
	b.u16(vt, n)
	b.u16(vt+2, size)
	for i, off := range fields {
		b.u16(vt+4+2*i, off)
	}
	b.align(8, 0)
	t := b.reserve(size)
	b.link(ref, t)
	b.u32(t, t-vt)
	return t
}

func (b *flat) vector(ref, n, width int) int {
	b.align(min(width, 8), 4)
	v := b.reserve(4 + n*width)
	b.link(ref, v)
	b.u32(v, n)
	return v + 4
}

func (b *flat) str(ref int, s string) {
	b.align(4, 0)
	v := b.vector(ref, len(s), 1)
	copy((*b)[v:], s)
	*b = append(*b, 0)
}

// message reserves the continuation marker, padded metadata length and
// FlatBuffer root offset. Message version V5 is required for compression.
func (w *Writer) message(kind byte) int {
	b := &w.meta
	*b = (*b)[:0]
	b.reserve(12)
	b.u32(0, -1)
	m := b.table(8, 24, 4, 6, 8, 16)
	b.u16(m+4, 4)
	(*b)[m+6] = kind
	return m
}

func (w *Writer) writeMeta() error {
	w.meta.align(64, 0)
	w.meta.u32(4, len(w.meta)-8)
	_, err := w.Out.Write(w.meta)
	return err
}

func (w *Writer) WriteSchema(fields []Field) error {
	m := w.message(1)
	b := &w.meta
	features := 0
	if w.Zstd != nil {
		features = 8
	}
	s := b.table(m+8, 12, 0, 4, 0, features)
	if features != 0 {
		v := b.vector(s+features, 1, 8)
		b.i64(v, 2) // Feature.COMPRESSED_BODY
	}
	refs := b.vector(s+4, len(fields), 4)
	for i, f := range fields {
		metadata := 0
		if f.Variant {
			metadata = 16
		}
		t := b.table(refs+4*i, 20, 4, 8, 9, 12, 0, 0, metadata)
		b.str(t+4, f.Name)
		(*b)[t+8] = 1
		(*b)[t+9] = byte(f.Type)
		switch f.Type {
		case Int64:
			p := b.table(t+12, 12, 4, 8)
			b.u32(p+4, 64)
			(*b)[p+8] = 1
		case Float64:
			p := b.table(t+12, 8, 4)
			b.u16(p+4, 2) // DOUBLE
		case Timestamp:
			p := b.table(t+12, 12, 4, 8)
			b.u16(p+4, 3) // NANOSECOND
			b.str(p+8, "UTC")
		default:
			b.table(t+12, 4)
		}
		if f.Variant {
			v := b.vector(t+metadata, 1, 4)
			kv := b.table(v, 12, 4, 8)
			b.str(kv+4, "lynxdb:type")
			b.str(kv+8, "variant_json")
		}
	}
	return w.writeMeta()
}

var padding [64]byte

func (w *Writer) WriteBatch(rows int, nulls []int, buffers [][]byte) error {
	m := w.message(3)
	b := &w.meta
	compression := 0
	if w.Zstd != nil {
		compression = 24
	}
	r := b.table(m+8, 32, 8, 16, 20, compression)
	b.i64(r+8, rows)
	if compression != 0 {
		c := b.table(r+compression, 8, 4)
		(*b)[c+4] = 1 // ZSTD, method BUFFER
		if len(w.compressed) != len(buffers) {
			w.compressed = make([][]byte, len(buffers))
		}
		for i, raw := range buffers {
			dst := w.compressed[i][:0]
			if len(raw) > 0 {
				dst = binary.LittleEndian.AppendUint64(dst, uint64(len(raw)))
				dst = w.Zstd.EncodeAll(raw, dst)
				if len(dst) >= len(raw)+8 {
					binary.LittleEndian.PutUint64(dst, ^uint64(0))
					dst = append(dst[:8], raw...)
				}
			}
			w.compressed[i] = dst
		}
		buffers = w.compressed
	}
	nodes := b.vector(r+16, len(nulls), 16)
	for i, n := range nulls {
		b.i64(nodes+i*16, rows)
		b.i64(nodes+i*16+8, n)
	}
	spans := b.vector(r+20, len(buffers), 16)
	length := 0
	for i, p := range buffers {
		b.i64(spans+16*i, length)
		b.i64(spans+16*i+8, len(p))
		length += (len(p) + 63) &^ 63
	}
	b.i64(m+16, length)
	if err := w.writeMeta(); err != nil {
		return err
	}
	for _, p := range buffers {
		if len(p) == 0 {
			continue
		}
		if _, err := w.Out.Write(p); err != nil {
			return err
		}
		if n := (-len(p)) & 63; n != 0 {
			if _, err := w.Out.Write(padding[:n]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Writer) Close() error {
	_, err := w.Out.Write([]byte{255, 255, 255, 255, 0, 0, 0, 0})
	return err
}
