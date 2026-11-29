package parquet

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
)

// op is how the values of a leaf become the values of a field.
type op uint8

const (
	opNull op = iota // a column of the NULL logical type holds no value
	opInt32
	opUint32
	opInt64
	opUint64
	opFloat32
	opFloat64
	opFloat16
	opBool
	opString // text as it is: STRING, ENUM and JSON
	opHex    // binary as lowercase hex
	opUTF8   // binary as UTF-8 text, invalid bytes replaced
	opUUID
	opTimestamp // an INT64 count of unit
	opInt96     // a legacy INT96 timestamp
	opDate      // an INT32 count of days
	opTime      // a time of day, a count of unit
	opDecimal
)

// out is the kind of value a conversion gives.
type out uint8

const (
	outInt out = iota
	outFloat
	outBool
	outText
	// outNumber is an integer that may not fit int64: an int, or the
	// digits of a larger one.
	outNumber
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
	if !e.Type.Valid {
		return conversion{}, fmt.Errorf("%w: leaf %s has no type", ErrSchema, e.Name)
	}
	c := conversion{physical: e.Type.V}
	conv := deprecated.ConvertedType(-1)
	if e.ConvertedType.Valid {
		conv = e.ConvertedType.V
	}
	switch lt := e.LogicalType.Value.(type) {
	case *format.NullType:
		return conversion{op: opNull}, nil
	case *format.StringType, *format.EnumType, *format.JsonType:
		c.op = opString
	case *format.BsonType, *format.GeometryType, *format.GeographyType:
		// Binary of a known kind stays hex, read as text or not.
		c.op = opHex
	case *format.UUIDType:
		c.op = opUUID
	case *format.Float16Type:
		c.op = opFloat16
	case *format.TimestampType:
		c.op, c.unit = opTimestamp, unitNanos(&lt.Unit)
	case *format.TimeType:
		c.op, c.unit = opTime, unitNanos(&lt.Unit)
	case *format.DateType:
		c.op = opDate
	case *format.DecimalType:
		c.op, c.scale, c.precision = opDecimal, lt.Scale, lt.Precision
	case *format.IntType:
		switch {
		case lt.IsSigned && e.Type.V == format.Int64:
			c.op = opInt64
		case lt.IsSigned:
			c.op = opInt32
		case e.Type.V == format.Int64:
			c.op = opUint64
		default:
			c.op = opUint32
		}
	}
	if c.op == opNull {
		switch conv {
		case deprecated.UTF8, deprecated.Enum, deprecated.Json:
			c.op = opString
		case deprecated.Date:
			c.op = opDate
		case deprecated.TimeMillis:
			c.op, c.unit = opTime, 1e6
		case deprecated.TimeMicros:
			c.op, c.unit = opTime, 1e3
		case deprecated.TimestampMillis:
			c.op, c.unit = opTimestamp, 1e6
		case deprecated.TimestampMicros:
			c.op, c.unit = opTimestamp, 1e3
		case deprecated.Decimal:
			c.op, c.scale, c.precision = opDecimal, e.Scale.V, e.Precision.V
		case deprecated.Uint8, deprecated.Uint16, deprecated.Uint32:
			c.op = opUint32
		case deprecated.Uint64:
			c.op = opUint64
		case deprecated.Bson, deprecated.Interval:
			c.op = opHex
		}
	}
	if c.op == opNull {
		switch e.Type.V {
		case format.Boolean:
			c.op = opBool
		case format.Int32:
			c.op = opInt32
		case format.Int64:
			c.op = opInt64
		case format.Int96:
			c.op = opInt96
		case format.Float:
			c.op = opFloat32
		case format.Double:
			c.op = opFloat64
		case format.ByteArray, format.FixedLenByteArray:
			c.op = opHex
			if binaryAsString {
				c.op = opUTF8
			}
		}
	}
	if err := c.check(e); err != nil {
		return conversion{}, err
	}
	c.out = c.outKind()

	return c, nil
}

func unitNanos(u *format.TimeUnit) int64 {
	if u.Value == nil {
		return 1e3
	}

	return int64(u.Value.Duration())
}

// check refuses an annotation on a physical type that cannot hold it.
func (c conversion) check(e *format.SchemaElement) error {
	ok := true
	switch c.op {
	case opInt32, opUint32, opDate:
		ok = c.physical == format.Int32
	case opInt64, opUint64, opTimestamp:
		ok = c.physical == format.Int64
	case opTime:
		ok = c.physical == format.Int32 || c.physical == format.Int64
	case opString, opHex, opUTF8:
		ok = c.physical == format.ByteArray || c.physical == format.FixedLenByteArray
	case opUUID:
		ok = c.physical == format.FixedLenByteArray && e.TypeLength.V == 16
	case opFloat16:
		ok = c.physical == format.FixedLenByteArray && e.TypeLength.V == 2
	case opDecimal:
		ok = c.physical == format.Int32 || c.physical == format.Int64 || c.physical == format.ByteArray || c.physical == format.FixedLenByteArray
	}
	if !ok {
		return fmt.Errorf("%w: column %s has a %v annotation on %v values", ErrSchema, e.Name, e.LogicalType.String(), c.physical)
	}

	return nil
}

func (c conversion) outKind() out {
	switch c.op {
	case opInt32, opUint32, opInt64:
		return outInt
	case opUint64:
		return outNumber
	case opFloat32, opFloat64, opFloat16:
		return outFloat
	case opBool:
		return outBool
	case opDecimal:
		switch {
		case c.scale == 0:
			return outNumber
		case c.precision <= maxFloatDigits:
			return outFloat
		}
	}

	return outText
}

// maxFloatDigits is the most decimal digits that a float64 keeps: a decimal
// of more becomes text, every digit kept.
const maxFloatDigits = 15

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
			v.floats[i] = halfFloat(binary.LittleEndian.Uint16(r.data[2*i:]))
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
		return appendValidUTF8(dst, r.bytesAt(i))
	case opUUID:
		return appendUUID(dst, r.bytesAt(i))
	case opTimestamp:
		perSec := 1e9 / c.unit
		secs, steps := floorDiv(r.i64[i], perSec)

		return timestamp.AppendUnixRFC3339(dst, secs, steps*c.unit)
	case opInt96:
		secs, frac := int96Seconds(r.i96[i])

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

		t, _ := scaled(v, c.unit)

		return appendTimeOfDay(dst, t)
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
			t, ok := scaled(x, c.unit)
			v.ints[i], v.bools[i] = t, bit(ok)
		}
	case opInt96:
		for i, x := range r.i96[:n] {
			t, ok := int96Nanos(x)
			v.ints[i], v.bools[i] = t, bit(ok)
		}
	case opDate:
		for i, x := range r.i32[:n] {
			t, ok := scaled(int64(x), 86400e9)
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

// scaled returns v steps of unit nanoseconds, and false when that is
// beyond the nanoseconds an int64 holds.
func scaled(v, unit int64) (int64, bool) {
	if v > math.MaxInt64/unit || v < math.MinInt64/unit {
		return 0, false
	}

	return v * unit, true
}

// floorDiv returns the quotient of a and b rounded down and the remainder,
// which is not negative.
func floorDiv(a, b int64) (int64, int64) {
	q, r := a/b, a%b
	if r < 0 {
		q, r = q-1, r+b
	}

	return q, r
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
			t, ok = shred.EpochNanos(conv.ints[i]), true
		case outNumber:
			if !conv.big[i] {
				t, ok = shred.EpochNanos(conv.ints[i]), true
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

// int96Seconds returns the time of a legacy INT96 timestamp, nanoseconds
// of the day and then the Julian day, as seconds and nanoseconds since the
// Unix epoch.
func int96Seconds(v deprecated.Int96) (secs, frac int64) {
	const unixJulianDay = 2440588
	nanos := int64(v[1])<<32 | int64(v[0])
	secs, frac = floorDiv(nanos, 1e9)

	return (int64(v[2])-unixJulianDay)*86400 + secs, frac
}

// int96Nanos returns the time of a legacy INT96 timestamp in nanoseconds,
// and false when it is beyond them.
func int96Nanos(v deprecated.Int96) (int64, bool) {
	secs, frac := int96Seconds(v)
	t, ok := scaled(secs, 1e9)
	if !ok || t > math.MaxInt64-frac {
		return 0, false
	}

	return t + frac, true
}

func appendTimeOfDay(dst []byte, nanos int64) []byte {
	if nanos < 0 || nanos >= 86400e9 {
		return strconv.AppendInt(dst, nanos, 10)
	}
	secs := nanos / 1e9
	two := func(dst []byte, v int64) []byte { return append(dst, byte('0'+v/10), byte('0'+v%10)) }
	dst = two(dst, secs/3600)
	dst = two(append(dst, ':'), secs/60%60)
	dst = two(append(dst, ':'), secs%60)
	if frac := nanos % 1e9; frac != 0 {
		var digits [9]byte
		for i := 8; i >= 0; i-- {
			digits[i] = byte('0' + frac%10)
			frac /= 10
		}
		n := 9
		for digits[n-1] == '0' {
			n--
		}
		dst = append(append(dst, '.'), digits[:n]...)
	}

	return dst
}

func appendUUID(dst, b []byte) []byte {
	var buf [36]byte
	hex.Encode(buf[0:8], b[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], b[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], b[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], b[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:], b[10:16])

	return append(dst, buf[:]...)
}

// appendValidUTF8 appends b with every byte that is not part of a valid
// UTF-8 sequence replaced by U+FFFD.
func appendValidUTF8(dst, b []byte) []byte {
	if utf8.Valid(b) {
		return append(dst, b...)
	}
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, "�"...)
		} else {
			dst = append(dst, b[:size]...)
		}
		b = b[size:]
	}

	return dst
}

func halfFloat(h uint16) float64 {
	sign := 1.0
	if h&0x8000 != 0 {
		sign = -1
	}
	exp, frac := int(h>>10&0x1F), float64(h&0x3FF)
	switch exp {
	case 0:
		return sign * math.Ldexp(frac, -24)
	case 0x1F:
		if frac != 0 {
			return math.NaN()
		}

		return math.Inf(int(sign))
	}

	return sign * math.Ldexp(1024+frac, exp-25)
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
			if len(b) > 16 {
				return fmt.Errorf("parquet: decimal of %d bytes", len(b))
			}
			small, fits = twosComplement(b, &scratch)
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
			v.floats[i] = float64(small) / math.Pow10(int(c.scale))
		default:
			if fits {
				scratch.SetInt64(small)
			}
			v.data = appendScaled(v.data, &scratch, int(c.scale))
			v.offs = append(v.offs, uint32(len(v.data)))
		}
	}

	return nil
}

// twosComplement reads a big-endian two's complement integer: as an int64
// when it fits, else into x.
func twosComplement(b []byte, x *big.Int) (int64, bool) {
	neg := len(b) > 0 && b[0]&0x80 != 0
	skip := 0
	for skip < len(b)-1 {
		lead := b[skip]
		if !(lead == 0 && b[skip+1]&0x80 == 0) && !(lead == 0xFF && b[skip+1]&0x80 != 0) {
			break
		}
		skip++
	}
	b = b[skip:]
	if len(b) <= 8 {
		var v int64
		if neg {
			v = -1
		}
		for _, d := range b {
			v = v<<8 | int64(d)
		}

		return v, true
	}
	x.SetBytes(b)
	if neg {
		var full big.Int
		full.Lsh(big.NewInt(1), uint(8*len(b)))
		x.Sub(x, &full)
	}

	return 0, false
}

// appendScaled appends the decimal text of x scaled down by scale digits.
func appendScaled(dst []byte, x *big.Int, scale int) []byte {
	start := len(dst)
	dst = x.Append(dst, 10)
	if scale <= 0 {
		return dst
	}
	digits := dst[start:]
	neg := len(digits) > 0 && digits[0] == '-'
	if neg {
		digits = digits[1:]
	}
	var buf []byte
	if pad := scale + 1 - len(digits); pad > 0 {
		buf = make([]byte, 0, pad+len(digits))
		for range pad {
			buf = append(buf, '0')
		}
		buf = append(buf, digits...)
	} else {
		buf = append([]byte(nil), digits...)
	}
	dst = dst[:start]
	if neg {
		dst = append(dst, '-')
	}
	dst = append(dst, buf[:len(buf)-scale]...)
	dst = append(dst, '.')

	return append(dst, buf[len(buf)-scale:]...)
}

func grow[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n, n+n/4)
	}

	return s[:n]
}
