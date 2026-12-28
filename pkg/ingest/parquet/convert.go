package parquet

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"

	"github.com/lynxbase/parquet-go/deprecated"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
)

// op is how the values of a leaf become the values of a field.
type op = parquetpage.Op

const (
	opNull      = parquetpage.OpNull
	opInt32     = parquetpage.OpInt32
	opUint32    = parquetpage.OpUint32
	opInt64     = parquetpage.OpInt64
	opUint64    = parquetpage.OpUint64
	opFloat32   = parquetpage.OpFloat32
	opFloat64   = parquetpage.OpFloat64
	opFloat16   = parquetpage.OpFloat16
	opBool      = parquetpage.OpBool
	opString    = parquetpage.OpString
	opHex       = parquetpage.OpHex
	opUTF8      = parquetpage.OpUTF8
	opUUID      = parquetpage.OpUUID
	opTimestamp = parquetpage.OpTimestamp
	opInt96     = parquetpage.OpInt96
	opDate      = parquetpage.OpDate
	opTime      = parquetpage.OpTime
	opDecimal   = parquetpage.OpDecimal
)

// out is the kind of value a conversion gives.
type out = parquetpage.OutKind

const (
	outInt    = parquetpage.OutInt
	outFloat  = parquetpage.OutFloat
	outBool   = parquetpage.OutBool
	outText   = parquetpage.OutText
	outNumber = parquetpage.OutNumber
)

// conversion describes the values of a leaf.
type conversion struct {
	op       op
	out      out
	physical format.Type
	// unit is the nanoseconds of a step of a timestamp or a time of day,
	// scale and precision those of a decimal.
	unit             int64
	scale, precision int32
}

// isTime reports whether a leaf holds timestamps, which can stand for the
// time fields in a file that has none of them.
func (c conversion) isTime() bool { return c.op == opTimestamp || c.op == opInt96 }

func conversionOf(e *format.SchemaElement, binaryAsString bool) (conversion, error) {
	pc, err := parquetpage.ConversionOf(e, binaryAsString)
	if err != nil {
		if errors.Is(err, parquetpage.ErrSchema) {
			return conversion{}, fmt.Errorf("%w: %w", ErrSchema, err)
		}

		return conversion{}, err
	}

	return conversion{
		op:        pc.Op,
		out:       pc.Out,
		physical:  pc.Physical,
		unit:      pc.Unit,
		scale:     pc.Scale,
		precision: pc.Precision,
	}, nil
}

// values are the values of a page, or of a dictionary, after conversion:
// value i is ints[i], floats[i] or bools[i], or the text data[offs[i]:
// offs[i+1]]. Of a number, value i is ints[i] unless big[i] holds; then it
// is the digits in data.
type values struct {
	out    out
	ints   []int64
	floats []float64
	bools  []uint8
	data   []byte
	offs   []uint32
	big    []bool
	n      int
}

func (v *values) text(i int) []byte { return v.data[v.offs[i]:v.offs[i+1]] }

// raw is the values of a page as the file stores them.
type raw struct {
	i32   []int32
	i64   []int64
	i96   []deprecated.Int96
	f32   []float32
	f64   []float64
	bits  []byte
	data  []byte
	offs  []uint32
	fixed int // the length of a fixed-length value
}

func (r *raw) len(t format.Type) int {
	switch t {
	case format.Boolean:
		return len(r.bits) * 8
	case format.Int32:
		return len(r.i32)
	case format.Int64:
		return len(r.i64)
	case format.Int96:
		return len(r.i96)
	case format.Float:
		return len(r.f32)
	case format.Double:
		return len(r.f64)
	case format.ByteArray:
		return max(len(r.offs)-1, 0)
	case format.FixedLenByteArray:
		if r.fixed == 0 {
			return 0
		}

		return len(r.data) / r.fixed
	}

	return 0
}

// convert sets v to the n values of r; v may then share r's memory.
func (c *conversion) convert(v *values, r *raw, n int) error {
	v.n, v.out = n, c.out
	switch c.op {
	case opInt64:
		v.ints = r.i64[:n]
	case opInt32:
		v.ints = grow(v.ints, n)
		for i, x := range r.i32[:n] {
			v.ints[i] = int64(x)
		}
	case opUint32:
		v.ints = grow(v.ints, n)
		for i, x := range r.i32[:n] {
			v.ints[i] = int64(uint32(x))
		}
	case opUint64:
		v.ints, v.big = grow(v.ints, n), grow(v.big, n)
		v.data, v.offs = v.data[:0], append(v.offs[:0], 0)
		for i, x := range r.i64[:n] {
			u := uint64(x)
			v.ints[i], v.big[i] = x, u > math.MaxInt64
			if v.big[i] {
				v.data = strconv.AppendUint(v.data, u, 10)
			}
			v.offs = append(v.offs, uint32(len(v.data)))
		}
	case opFloat64:
		v.floats = r.f64[:n]
	case opFloat32:
		v.floats = grow(v.floats, n)
		for i, x := range r.f32[:n] {
			v.floats[i] = float64(x)
		}
	case opFloat16:
		v.floats = grow(v.floats, n)
		for i := range n {
			v.floats[i] = parquetpage.HalfFloat(binary.LittleEndian.Uint16(r.data[2*i:]))
		}
	case opBool:
		v.bools = grow(v.bools, n)
		for i := range n {
			v.bools[i] = r.bits[i>>3] >> (i & 7) & 1
		}
	case opString:
		if c.physical == format.ByteArray {
			v.data, v.offs = r.data, r.offs[:n+1]

			return nil
		}
		v.data, v.offs = r.data[:n*r.fixed], fixedOffsets(v.offs, n, r.fixed)
	case opDecimal:
		return c.decimals(v, r, n)
	default:
		v.data, v.offs = v.data[:0], append(v.offs[:0], 0)
		for i := range n {
			v.data = c.appendText(v.data, r, i)
			v.offs = append(v.offs, uint32(len(v.data)))
		}
		// The text of a time goes with its nanoseconds, which tell
		// whether the column repeats the row times.
		c.nanos(v, r, n)
	}

	return nil
}

// fixedOffsets returns the offsets of n values of width bytes each.
func fixedOffsets(offs []uint32, n, width int) []uint32 {
	offs = grow(offs, n+1)
	for i := range offs {
		offs[i] = uint32(i * width)
	}

	return offs
}

// bytesAt returns binary value i of r.
func (r *raw) bytesAt(i int) []byte {
	if r.fixed > 0 {
		return r.data[i*r.fixed : (i+1)*r.fixed]
	}

	return r.data[r.offs[i]:r.offs[i+1]]
}

// appendText appends the text of value i of r for the conversions to text.
func (c *conversion) appendText(dst []byte, r *raw, i int) []byte {
	switch c.op {
	case opHex:
		return hex.AppendEncode(dst, r.bytesAt(i))
	case opUTF8:
		return parquetpage.AppendValidUTF8(dst, r.bytesAt(i))
	case opUUID:
		return parquetpage.AppendUUID(dst, r.bytesAt(i))
	case opTimestamp:
		perSec := 1e9 / c.unit
		secs, steps := parquetpage.FloorDiv(r.i64[i], perSec)

		return timestamp.AppendUnixRFC3339(dst, secs, steps*c.unit)
	case opInt96:
		secs, frac := parquetpage.Int96Seconds(r.i96[i])

		return timestamp.AppendUnixRFC3339(dst, secs, frac)
	case opDate:
		return timestamp.AppendUnixRFC3339(dst, int64(r.i32[i])*86400, 0)
	case opTime:
		v := int64(0)
		if c.physical == format.Int32 {
			v = int64(r.i32[i])
		} else {
			v = r.i64[i]
		}

		t, _ := parquetpage.ScaledNanos(v, c.unit)

		return parquetpage.AppendTimeOfDay(dst, t)
	}

	return dst
}

// nanos sets v.ints to the n timestamps or dates of r in unix nanoseconds
// and v.bools[i] to 1 where value i has them, and reports false for the
// other conversions.
func (c *conversion) nanos(v *values, r *raw, n int) bool {
	switch c.op {
	case opTimestamp, opInt96, opDate:
	default:
		return false
	}
	v.ints, v.bools = grow(v.ints, n), grow(v.bools, n)
	switch c.op {
	case opTimestamp:
		for i, x := range r.i64[:n] {
			t, ok := parquetpage.ScaledNanos(x, c.unit)
			v.ints[i], v.bools[i] = t, bit(ok)
		}
	case opInt96:
		for i, x := range r.i96[:n] {
			t, ok := parquetpage.Int96Nanos(x)
			v.ints[i], v.bools[i] = t, bit(ok)
		}
	case opDate:
		for i, x := range r.i32[:n] {
			t, ok := parquetpage.ScaledNanos(int64(x), 86400e9)
			v.ints[i], v.bools[i] = t, bit(ok)
		}
	}

	return true
}

// timeUnit returns the nanoseconds of the unit of a timestamp or date
// column, and false for other columns.
func (c *conversion) timeUnit() (int64, bool) {
	switch c.op {
	case opTimestamp:
		return c.unit, true
	case opInt96:
		return 1, true
	case opDate:
		return 86400e9, true
	}

	return 0, false
}

// convertTimes sets v.ints to the times of the n values of r in unix
// nanoseconds, as the time of a row, and v.bools[i] to 1 where value i is
// one: a timestamp or a date, a number as an epoch in the unit its size
// tells, or text in a form that raw ingest reads.
func (c *conversion) convertTimes(v *values, r *raw, n int) error {
	v.n, v.out = n, outInt
	if c.nanos(v, r, n) {
		return nil
	}
	v.ints, v.bools = grow(v.ints, n), grow(v.bools, n)
	var conv values
	if err := c.convert(&conv, r, n); err != nil {
		return err
	}
	for i := range n {
		var t int64
		ok := false
		switch c.out {
		case outInt:
			t, ok = shred.EpochNanosChecked(conv.ints[i])
		case outNumber:
			if !conv.big[i] {
				t, ok = shred.EpochNanosChecked(conv.ints[i])
			}
		case outFloat:
			t, ok = shred.EpochFloat(conv.floats[i])
		case outText:
			t, ok = shred.ParseTime(conv.text(i))
		}
		v.ints[i], v.bools[i] = t, bit(ok)
	}

	return nil
}

func bit(ok bool) uint8 {
	if ok {
		return 1
	}

	return 0
}

// decimals converts the decimals of r: those without a fraction are
// integers, as JSON stores them, those of at most maxFloatDigits digits
// floats, and longer ones text with every digit.
func (c *conversion) decimals(v *values, r *raw, n int) error {
	switch c.out {
	case outNumber:
		v.ints, v.big = grow(v.ints, n), grow(v.big, n)
		v.data, v.offs = v.data[:0], append(v.offs[:0], 0)
	case outFloat:
		v.floats = grow(v.floats, n)
	default:
		v.data, v.offs = v.data[:0], append(v.offs[:0], 0)
	}
	var scratch big.Int
	for i := range n {
		var small int64
		fits := true
		switch c.physical {
		case format.Int32:
			small = int64(r.i32[i])
		case format.Int64:
			small = r.i64[i]
		default:
			b := r.bytesAt(i)
			if len(b) > parquetpage.MaxDecimalBytes {
				return fmt.Errorf("parquet: decimal of %d bytes", len(b))
			}
			small, fits = parquetpage.TwosComplement(b, &scratch)
		}
		switch c.out {
		case outNumber:
			v.ints[i], v.big[i] = small, !fits
			if !fits {
				v.data = scratch.Append(v.data, 10)
			}
			v.offs = append(v.offs, uint32(len(v.data)))
		case outFloat:
			// A precision of at most maxFloatDigits keeps the unscaled
			// value below 2^53, so the quotient is the decimal rounded once.
			if fits {
				v.floats[i] = float64(small) / math.Pow10(int(c.scale))
			} else {
				f, _ := scratch.Float64()
				v.floats[i] = f / math.Pow10(int(c.scale))
			}
		default:
			if fits {
				scratch.SetInt64(small)
			}
			v.data = parquetpage.AppendScaledDecimal(v.data, &scratch, int(c.scale))
			v.offs = append(v.offs, uint32(len(v.data)))
		}
	}

	return nil
}

func grow[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n, n+n/4)
	}

	return s[:n]
}
