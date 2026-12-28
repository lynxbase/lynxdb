// Package parquetpage implements single-pass Parquet PageDir synthesis and
// random-access page-targeted Parquet decoding over coalesced PartSource
// byte ranges into vec.Column under mem.Budget.
package parquetpage

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"unicode/utf8"

	"github.com/lynxbase/parquet-go/deprecated"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	// ErrSchema reports a Parquet schema that cannot be mapped to LynxDB columns.
	ErrSchema = errors.New("parquetpage: unsupported schema")

	// ErrCorruptPage reports malformed Thrift PageHeaders, CRC mismatches,
	// decompression errors, size mismatches, or invalid repetition/definition levels.
	ErrCorruptPage = errors.New("parquetpage: corrupt parquet page")
)

// Op identifies how a Parquet leaf's physical values convert to LynxDB values.
type Op uint8

const (
	OpNull Op = iota // NULL logical type holds no values
	OpInt32
	OpUint32
	OpInt64
	OpUint64
	OpFloat32
	OpFloat64
	OpFloat16
	OpBool
	OpString    // UTF-8 text as stored: STRING, ENUM, JSON
	OpHex       // binary rendered as lowercase hex
	OpUTF8      // binary rendered as valid UTF-8 with replacement
	OpUUID      // 16-byte FIXED_LEN_BYTE_ARRAY formatted as canonical UUID
	OpTimestamp // INT64 count of Unit nanoseconds
	OpInt96     // legacy 12-byte INT96 timestamp
	OpDate      // INT32 count of days since Unix epoch
	OpTime      // INT32 or INT64 time of day in Unit nanoseconds
	OpDecimal   // INT32, INT64, BYTE_ARRAY, or FIXED_LEN_BYTE_ARRAY decimal
)

// OutKind classifies the output representation of a Conversion.
type OutKind uint8

const (
	OutInt OutKind = iota
	OutFloat
	OutBool
	OutText
	// OutNumber is an integer that may exceed int64 (uint64 or scale-0 decimal):
	// represented as int64 when in range, or decimal digits in variant.
	OutNumber
)

// MaxFloatDigits is the maximum decimal precision that fits accurately in float64.
const MaxFloatDigits = 15

// Conversion describes how one Parquet leaf column converts physical values.
type Conversion struct {
	Op        Op
	Out       OutKind
	Physical  format.Type
	Unit      int64 // nanoseconds per tick for OpTimestamp and OpTime
	Scale     int32
	Precision int32
}

// IsTime reports whether the conversion represents a timestamp leaf.
func (c Conversion) IsTime() bool { return c.Op == OpTimestamp || c.Op == OpInt96 }

// TimeUnit returns the nanosecond step of a timestamp or date column.
func (c Conversion) TimeUnit() (int64, bool) {
	switch c.Op {
	case OpTimestamp:
		return c.Unit, true
	case OpInt96:
		return 1, true
	case OpDate:
		return 86400e9, true
	}

	return 0, false
}

// VecKind returns the default LynxDB vec.Kind for a flat leaf using c.
func (c Conversion) VecKind() vec.Kind {
	if c.Op == OpNull {
		return vec.KindNull
	}
	switch c.Out {
	case OutInt, OutNumber:
		return vec.KindInt
	case OutFloat:
		return vec.KindFloat
	case OutBool:
		return vec.KindBool
	default:
		return vec.KindString
	}
}

// ConversionOf resolves the physical and logical/converted type annotations of
// a Parquet leaf SchemaElement into a Conversion.
func ConversionOf(e *format.SchemaElement, binaryAsString bool) (Conversion, error) {
	if !e.Type.Valid {
		return Conversion{}, fmt.Errorf("%w: leaf %s has no type", ErrSchema, e.Name)
	}
	c := Conversion{Physical: e.Type.V}
	conv := deprecated.ConvertedType(-1)
	if e.ConvertedType.Valid {
		conv = e.ConvertedType.V
	}
	switch lt := e.LogicalType.Value.(type) {
	case *format.NullType:
		return Conversion{Op: OpNull}, nil
	case *format.StringType, *format.EnumType, *format.JsonType:
		c.Op = OpString
	case *format.BsonType, *format.GeometryType, *format.GeographyType:
		c.Op = OpHex
	case *format.UUIDType:
		c.Op = OpUUID
	case *format.Float16Type:
		c.Op = OpFloat16
	case *format.TimestampType:
		c.Op, c.Unit = OpTimestamp, UnitNanos(&lt.Unit)
	case *format.TimeType:
		c.Op, c.Unit = OpTime, UnitNanos(&lt.Unit)
	case *format.DateType:
		c.Op = OpDate
	case *format.DecimalType:
		c.Op, c.Scale, c.Precision = OpDecimal, lt.Scale, lt.Precision
	case *format.IntType:
		switch {
		case lt.IsSigned && e.Type.V == format.Int64:
			c.Op = OpInt64
		case lt.IsSigned:
			c.Op = OpInt32
		case e.Type.V == format.Int64:
			c.Op = OpUint64
		default:
			c.Op = OpUint32
		}
	}
	if c.Op == OpNull {
		switch conv {
		case deprecated.UTF8, deprecated.Enum, deprecated.Json:
			c.Op = OpString
		case deprecated.Date:
			c.Op = OpDate
		case deprecated.TimeMillis:
			c.Op, c.Unit = OpTime, 1e6
		case deprecated.TimeMicros:
			c.Op, c.Unit = OpTime, 1e3
		case deprecated.TimestampMillis:
			c.Op, c.Unit = OpTimestamp, 1e6
		case deprecated.TimestampMicros:
			c.Op, c.Unit = OpTimestamp, 1e3
		case deprecated.Decimal:
			c.Op, c.Scale, c.Precision = OpDecimal, e.Scale.V, e.Precision.V
		case deprecated.Uint8, deprecated.Uint16, deprecated.Uint32:
			c.Op = OpUint32
		case deprecated.Uint64:
			c.Op = OpUint64
		case deprecated.Bson, deprecated.Interval:
			c.Op = OpHex
		}
	}
	if c.Op == OpNull {
		switch e.Type.V {
		case format.Boolean:
			c.Op = OpBool
		case format.Int32:
			c.Op = OpInt32
		case format.Int64:
			c.Op = OpInt64
		case format.Int96:
			c.Op = OpInt96
		case format.Float:
			c.Op = OpFloat32
		case format.Double:
			c.Op = OpFloat64
		case format.ByteArray, format.FixedLenByteArray:
			c.Op = OpHex
			if binaryAsString {
				c.Op = OpUTF8
			}
		}
	}
	if err := c.check(e); err != nil {
		return Conversion{}, err
	}
	c.Out = c.outKind()

	return c, nil
}

// UnitNanos returns the nanosecond duration of a Parquet TimeUnit (defaulting to microseconds).
func UnitNanos(u *format.TimeUnit) int64 {
	if u.Value == nil {
		return 1e3
	}

	return int64(u.Value.Duration())
}

func (c Conversion) check(e *format.SchemaElement) error {
	ok := true
	switch c.Op {
	case OpInt32, OpUint32, OpDate:
		ok = c.Physical == format.Int32
	case OpInt64, OpUint64, OpTimestamp:
		ok = c.Physical == format.Int64
	case OpTime:
		ok = c.Physical == format.Int32 || c.Physical == format.Int64
	case OpString, OpHex, OpUTF8:
		ok = c.Physical == format.ByteArray || c.Physical == format.FixedLenByteArray
	case OpUUID:
		ok = c.Physical == format.FixedLenByteArray && e.TypeLength.V == 16
	case OpFloat16:
		ok = c.Physical == format.FixedLenByteArray && e.TypeLength.V == 2
	case OpDecimal:
		ok = c.Physical == format.Int32 || c.Physical == format.Int64 ||
			c.Physical == format.ByteArray || c.Physical == format.FixedLenByteArray
	}
	if !ok {
		return fmt.Errorf("%w: column %s has a %v annotation on %v values", ErrSchema, e.Name, e.LogicalType.String(), c.Physical)
	}

	return nil
}

func (c Conversion) outKind() OutKind {
	switch c.Op {
	case OpInt32, OpUint32, OpInt64:
		return OutInt
	case OpUint64:
		return OutNumber
	case OpFloat32, OpFloat64, OpFloat16:
		return OutFloat
	case OpBool:
		return OutBool
	case OpDecimal:
		switch {
		case c.Scale == 0:
			return OutNumber
		case c.Precision <= MaxFloatDigits:
			return OutFloat
		}
	}

	return OutText
}

// ScaledNanos multiplies v by unit nanoseconds, returning false on int64 overflow.
func ScaledNanos(v, unit int64) (int64, bool) {
	if v > math.MaxInt64/unit || v < math.MinInt64/unit {
		return 0, false
	}

	return v * unit, true
}

// FloorDiv returns the floor quotient and non-negative remainder of a / b (b > 0).
func FloorDiv(a, b int64) (int64, int64) {
	q, r := a/b, a%b
	if r < 0 {
		q, r = q-1, r+b
	}

	return q, r
}

// Int96Seconds converts a legacy Parquet INT96 timestamp to Unix seconds and sub-second nanos.
func Int96Seconds(v deprecated.Int96) (secs, frac int64) {
	const unixJulianDay = 2440588
	nanos := int64(v[1])<<32 | int64(v[0])
	secs, frac = FloorDiv(nanos, 1e9)

	return (int64(v[2])-unixJulianDay)*86400 + secs, frac
}

// Int96Nanos converts a legacy Parquet INT96 timestamp to Unix nanoseconds, returning false on overflow.
func Int96Nanos(v deprecated.Int96) (int64, bool) {
	secs, frac := Int96Seconds(v)
	t, ok := ScaledNanos(secs, 1e9)
	if !ok || t > math.MaxInt64-frac {
		return 0, false
	}

	return t + frac, true
}

// AppendTimeOfDay formats nanos since midnight as HH:MM:SS[.frac] into dst.
func AppendTimeOfDay(dst []byte, nanos int64) []byte {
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

// AppendUUID formats a 16-byte big-endian UUID as canonical hyphenated lowercase hex into dst.
func AppendUUID(dst, b []byte) []byte {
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

// AppendValidUTF8 appends b to dst, replacing invalid UTF-8 bytes with U+FFFD.
func AppendValidUTF8(dst, b []byte) []byte {
	if utf8.Valid(b) {
		return append(dst, b...)
	}
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, "\uFFFD"...)
		} else {
			dst = append(dst, b[:size]...)
		}
		b = b[size:]
	}

	return dst
}

// HalfFloat converts an IEEE 754 binary16 bit pattern into float64.
func HalfFloat(h uint16) float64 {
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

// TwosComplement decodes a big-endian two's complement integer into int64 when
// it fits (returning true), or into x otherwise (returning false).
func TwosComplement(b []byte, x *big.Int) (int64, bool) {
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

// AppendScaledDecimal appends the decimal text of x scaled down by scale digits to dst.
func AppendScaledDecimal(dst []byte, x *big.Int, scale int) []byte {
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
	var stackBuf [64]byte
	var buf []byte
	pad := scale + 1 - len(digits)
	need := len(digits)
	if pad > 0 {
		need += pad
	}
	if need <= len(stackBuf) {
		buf = stackBuf[:0]
	} else {
		buf = make([]byte, 0, need)
	}
	if pad > 0 {
		for range pad {
			buf = append(buf, '0')
		}
	}
	buf = append(buf, digits...)
	dst = dst[:start]
	if neg {
		dst = append(dst, '-')
	}
	dst = append(dst, buf[:len(buf)-scale]...)
	dst = append(dst, '.')

	return append(dst, buf[len(buf)-scale:]...)
}

// rawPage holds decoded physical values of a page or dictionary without forcing
// conversion of unselected rows.
type rawPage struct {
	i32   []int32
	i64   []int64
	i96   []deprecated.Int96
	f32   []float32
	f64   []float64
	bits  []byte
	data  []byte
	offs  []uint32
	fixed int
	n     int
}

func (r *rawPage) bytesAt(i int) []byte {
	if r.fixed > 0 {
		return r.data[i*r.fixed : (i+1)*r.fixed]
	}

	return r.data[r.offs[i]:r.offs[i+1]]
}

// convertIntAt converts physical value i to int64. Valid for OpInt32, OpUint32, OpInt64.
func (c *Conversion) convertIntAt(r *rawPage, i int) int64 {
	switch c.Op {
	case OpInt64:
		return r.i64[i]
	case OpInt32:
		return int64(r.i32[i])
	case OpUint32:
		return int64(uint32(r.i32[i]))
	default:
		return 0
	}
}

// convertNanosAt converts physical timestamp/date value i to Unix nanoseconds.
func (c *Conversion) convertNanosAt(r *rawPage, i int) (int64, bool) {
	switch c.Op {
	case OpTimestamp:
		return ScaledNanos(r.i64[i], c.Unit)
	case OpInt96:
		return Int96Nanos(r.i96[i])
	case OpDate:
		return ScaledNanos(int64(r.i32[i]), 86400e9)
	default:
		return 0, false
	}
}

// convertFloatAt converts physical value i to float64. Valid for OpFloat32, OpFloat64, OpFloat16, and float OpDecimal.
// MaxDecimalBytes bounds the physical byte width of Parquet DECIMAL byte
// arrays (covering Decimal128, Decimal256 up to 32 bytes, and wider
// byte-array decimals while guarding against pathological allocations).
const MaxDecimalBytes = 64

func (c *Conversion) convertFloatAt(r *rawPage, i int, bigScratch *big.Int) (float64, error) {
	switch c.Op {
	case OpFloat64:
		return r.f64[i], nil
	case OpFloat32:
		return float64(r.f32[i]), nil
	case OpFloat16:
		return HalfFloat(binary.LittleEndian.Uint16(r.data[2*i:])), nil
	case OpDecimal:
		return c.decimalFloat(r, i, bigScratch)
	default:
		return 0, nil
	}
}

// convertBoolAt returns physical boolean value i.
func convertBoolAt(r *rawPage, i int) bool {
	return (r.bits[i>>3]>>(uint(i)&7))&1 != 0
}

// convertNumberAt converts OpUint64 or scale-0 OpDecimal value i. When fits is
// true, small holds the int64; otherwise dst receives the base-10 digits.
func (c *Conversion) convertNumberAt(dst []byte, r *rawPage, i int, bigScratch *big.Int) (small int64, fits bool, out []byte, err error) {
	if c.Op == OpUint64 {
		x := r.i64[i]
		u := uint64(x)
		if u <= math.MaxInt64 {
			return x, true, dst, nil
		}

		return 0, false, strconv.AppendUint(dst, u, 10), nil
	}
	// OpDecimal with Scale == 0.
	switch c.Physical {
	case format.Int32:
		return int64(r.i32[i]), true, dst, nil
	case format.Int64:
		return r.i64[i], true, dst, nil
	default:
		b := r.bytesAt(i)
		if len(b) > MaxDecimalBytes {
			return 0, false, dst, fmt.Errorf("%w: decimal of %d bytes", ErrCorruptPage, len(b))
		}
		v, ok := TwosComplement(b, bigScratch)
		if ok {
			return v, true, dst, nil
		}

		return 0, false, bigScratch.Append(dst, 10), nil
	}
}

func (c *Conversion) decimalFloat(r *rawPage, i int, bigScratch *big.Int) (float64, error) {
	var small int64
	fits := true
	switch c.Physical {
	case format.Int32:
		small = int64(r.i32[i])
	case format.Int64:
		small = r.i64[i]
	default:
		b := r.bytesAt(i)
		if len(b) > MaxDecimalBytes {
			return 0, fmt.Errorf("%w: decimal of %d bytes", ErrCorruptPage, len(b))
		}
		small, fits = TwosComplement(b, bigScratch)
	}
	if fits {
		return float64(small) / math.Pow10(int(c.Scale)), nil
	}
	f, _ := bigScratch.Float64()
	return f / math.Pow10(int(c.Scale)), nil
}

// appendTextAt appends the text representation of physical value i to dst.
func (c *Conversion) appendTextAt(dst []byte, r *rawPage, i int, bigScratch *big.Int) ([]byte, error) {
	switch c.Op {
	case OpString:
		return append(dst, r.bytesAt(i)...), nil
	case OpHex:
		return hex.AppendEncode(dst, r.bytesAt(i)), nil
	case OpUTF8:
		return AppendValidUTF8(dst, r.bytesAt(i)), nil
	case OpUUID:
		b := r.bytesAt(i)
		if len(b) != 16 {
			return dst, fmt.Errorf("%w: uuid of %d bytes", ErrCorruptPage, len(b))
		}

		return AppendUUID(dst, b), nil
	case OpTimestamp:
		perSec := int64(1e9) / c.Unit
		secs, steps := FloorDiv(r.i64[i], perSec)

		return timestamp.AppendUnixRFC3339(dst, secs, steps*c.Unit), nil
	case OpInt96:
		secs, frac := Int96Seconds(r.i96[i])

		return timestamp.AppendUnixRFC3339(dst, secs, frac), nil
	case OpDate:
		return timestamp.AppendUnixRFC3339(dst, int64(r.i32[i])*86400, 0), nil
	case OpTime:
		var v int64
		if c.Physical == format.Int32 {
			v = int64(r.i32[i])
		} else {
			v = r.i64[i]
		}
		t, _ := ScaledNanos(v, c.Unit)

		return AppendTimeOfDay(dst, t), nil
	case OpDecimal:
		var small int64
		fits := true
		switch c.Physical {
		case format.Int32:
			small = int64(r.i32[i])
		case format.Int64:
			small = r.i64[i]
		default:
			b := r.bytesAt(i)
			if len(b) > MaxDecimalBytes {
				return dst, fmt.Errorf("%w: decimal of %d bytes", ErrCorruptPage, len(b))
			}
			small, fits = TwosComplement(b, bigScratch)
		}
		if fits {
			bigScratch.SetInt64(small)
		}

		return AppendScaledDecimal(dst, bigScratch, int(c.Scale)), nil
	}

	return dst, nil
}

// appendVariantAt appends physical value i in package variant's binary encoding.
func (c *Conversion) appendVariantAt(dst []byte, r *rawPage, i int, bigScratch *big.Int, textScratch []byte) ([]byte, []byte, error) {
	switch c.Out {
	case OutInt:
		return variant.AppendInt(dst, c.convertIntAt(r, i)), textScratch, nil
	case OutFloat:
		f, err := c.convertFloatAt(r, i, bigScratch)
		if err != nil {
			return dst, textScratch, err
		}

		return variant.AppendFloat(dst, f), textScratch, nil
	case OutBool:
		return variant.AppendBool(dst, convertBoolAt(r, i)), textScratch, nil
	case OutNumber:
		small, fits, digits, err := c.convertNumberAt(textScratch[:0], r, i, bigScratch)
		if err != nil {
			return dst, digits, err
		}
		if fits {
			return variant.AppendInt(dst, small), digits, nil
		}

		return variant.AppendNumber(dst, digits), digits, nil
	default:
		if c.Op == OpString {
			return variant.AppendString(dst, r.bytesAt(i)), textScratch, nil
		}
		var err error
		textScratch, err = c.appendTextAt(textScratch[:0], r, i, bigScratch)
		if err != nil {
			return dst, textScratch, err
		}

		return variant.AppendString(dst, textScratch), textScratch, nil
	}
}

// appendKeyAt appends the string representation of a MAP key value i to dst.
func (c *Conversion) appendKeyAt(dst []byte, r *rawPage, i int, bigScratch *big.Int) ([]byte, error) {
	switch c.Out {
	case OutInt:
		return strconv.AppendInt(dst, c.convertIntAt(r, i), 10), nil
	case OutFloat:
		f, err := c.convertFloatAt(r, i, bigScratch)
		if err != nil {
			return dst, err
		}

		return variant.AppendJSONFloat(dst, f), nil
	case OutBool:
		return strconv.AppendBool(dst, convertBoolAt(r, i)), nil
	case OutNumber:
		small, fits, out, err := c.convertNumberAt(dst, r, i, bigScratch)
		if err != nil {
			return out, err
		}
		if fits {
			return strconv.AppendInt(out, small, 10), nil
		}

		return out, nil
	default:
		return c.appendTextAt(dst, r, i, bigScratch)
	}
}
