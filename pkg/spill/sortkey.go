package spill

import (
	"encoding/binary"
	"math"
	"strconv"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Memcomparable sort key tag bytes (ascending order, before Desc inversion).
// Null tags 0x00 (NullsFirst) and 0xFF (NullsLast) are never inverted by Desc.
// All non-null tags lie in [0x10..0x40]; bitwise inversion (~tag) maps them to
// [0xBF..0xEF], strictly disjoint from 0x00 and 0xFF while reversing their order.
const (
	sortTagNullFirst uint8 = 0x00
	sortTagBool      uint8 = 0x10

	// Six ordered numeric sub-tags partition the real line + NaN without
	// losing int64 precision (nanosecond timestamps) or float64 subnormal order:
	//   0x20: float64 < -2^63 (including -Inf)
	//   0x21: exact int64 in [-2^63, -2^53 - 1]
	//   0x22: [-2^53, +2^53] encoded as IEEE-754 float64 (exact for both int64 & float64)
	//   0x23: exact int64 in [2^53 + 1, 2^63 - 1]
	//   0x24: float64 >= 2^63 (including +Inf)
	//   0x25: NaN (sorts after +Inf in ASC, matching exec.Compare)
	sortTagNumNegLarge uint8 = 0x20
	sortTagNumNegInt64 uint8 = 0x21
	sortTagNumExactF64 uint8 = 0x22
	sortTagNumPosInt64 uint8 = 0x23
	sortTagNumPosLarge uint8 = 0x24
	sortTagNumNaN      uint8 = 0x25

	sortTagString   uint8 = 0x30
	sortTagVariant  uint8 = 0x40
	sortTagNullLast uint8 = 0xFF

	// Sub-tags after a Rank-2 numeric value so native numbers sort before
	// numeric strings of equal numeric value (matching exec.Compare).
	sortNumNative uint8 = 0x00
	sortNumString uint8 = 0x01

	maxExactFloatInt int64   = 1 << 53
	minExactFloatInt int64   = -(1 << 53)
	minInt64Float    float64 = -9223372036854775808.0 // -2^63
	maxInt64BoundF64 float64 = 9223372036854775808.0  // +2^63 (exact float64 > math.MaxInt64)
)

// SortKeyPrefix extracts the first 8 bytes of a memcomparable sort key as a
// big-endian zero-padded uint64 for register-resident radix sorting and fast
// tournament-tree comparisons.
func SortKeyPrefix(key []byte) uint64 {
	n := len(key)
	if n >= 8 {
		return binary.BigEndian.Uint64(key[:8])
	}
	var buf [8]byte
	copy(buf[:], key)
	return binary.BigEndian.Uint64(buf[:])
}

// AppendSortKeyNull appends a memcomparable null/missing key component.
func AppendSortKeyNull(dst []byte, nullsFirst bool) []byte {
	if nullsFirst {
		return append(dst, sortTagNullFirst)
	}
	return append(dst, sortTagNullLast)
}

// AppendSortKeyBool appends a memcomparable boolean key component.
func AppendSortKeyBool(dst []byte, v bool, desc bool) []byte {
	start := len(dst)
	b := uint8(0)
	if v {
		b = 1
	}
	dst = append(dst, sortTagBool, b)
	if desc {
		invertBytes(dst[start:])
	}
	return dst
}

// AppendSortKeyInt appends a memcomparable int64 key component matching
// exec.Compare (exact 64-bit integer order, unified with float64 and numeric
// strings). Compact layout stays under the Go inline budget so hot sort-key
// encoding loops avoid function-call overhead.
func AppendSortKeyInt(dst []byte, v int64, desc bool) []byte {
	var tag uint8
	var bits uint64
	if v >= minExactFloatInt && v <= maxExactFloatInt {
		tag = sortTagNumExactF64
		bits = orderedFloat64Bits(float64(v))
	} else {
		if v < minExactFloatInt {
			tag = sortTagNumNegInt64
		} else {
			tag = sortTagNumPosInt64
		}
		bits = uint64(v) ^ (uint64(1) << 63)
	}
	var tail uint8 = sortNumNative
	if desc {
		tag = ^tag
		bits = ^bits
		tail = ^tail
	}
	var buf [10]byte
	buf[0] = tag
	binary.BigEndian.PutUint64(buf[1:9], bits)
	buf[9] = tail
	return append(dst, buf[:]...)
}

// AppendSortKeyFloat appends a memcomparable float64 key component matching
// exec.Compare (including -0.0 == +0.0 == 0, subnormals, +/-Inf, and NaN > +Inf).
func AppendSortKeyFloat(dst []byte, v float64, desc bool) []byte {
	start := len(dst)
	dst = appendOrderedFloat(dst, v)
	dst = append(dst, sortNumNative)
	if desc {
		invertBytes(dst[start:])
	}
	return dst
}

// AppendSortKeyString appends a memcomparable string key component matching
// exec.Compare: numeric strings are ranked alongside numbers (with raw byte
// tie-break), and non-numeric strings use escaped NUL-preserving byte order.
func AppendSortKeyString(dst []byte, s []byte, desc bool) []byte {
	start := len(dst)
	if iv, fv, isInt, ok := parseNumericText(s); ok {
		if isInt {
			dst = appendOrderedInt(dst, iv)
		} else {
			dst = appendOrderedFloat(dst, fv)
		}
		dst = append(dst, sortNumString)
		dst = appendEscapedBytes(dst, s)
	} else {
		dst = append(dst, sortTagString)
		dst = appendEscapedBytes(dst, s)
	}
	if desc {
		invertBytes(dst[start:])
	}
	return dst
}

// AppendSortKeyStringLexical appends a memcomparable string key component in
// pure lexicographic byte order without parsing numeric strings as numbers.
func AppendSortKeyStringLexical(dst []byte, s []byte, desc bool) []byte {
	start := len(dst)
	dst = append(dst, sortTagString)
	dst = appendEscapedBytes(dst, s)
	if desc {
		invertBytes(dst[start:])
	}
	return dst
}

// AppendSortKeyVariant appends a memcomparable variant key component.
func AppendSortKeyVariant(dst []byte, raw []byte, desc bool) []byte {
	start := len(dst)
	dst = append(dst, sortTagVariant)
	dst = appendEscapedBytes(dst, raw)
	if desc {
		invertBytes(dst[start:])
	}
	return dst
}

// AppendSortKey encodes a typed value (matching vec.Kind) as one memcomparable
// sort key component.
func AppendSortKey(dst []byte, kind vec.Kind, intVal int64, floatVal float64, boolVal bool, raw []byte, desc, nullsFirst bool) []byte {
	return AppendSortKeyWithLexical(dst, kind, intVal, floatVal, boolVal, raw, desc, nullsFirst, false)
}

// AppendSortKeyWithLexical encodes a typed value as one memcomparable sort key
// component; when lexical is true, string values compare purely by byte order.
func AppendSortKeyWithLexical(dst []byte, kind vec.Kind, intVal int64, floatVal float64, boolVal bool, raw []byte, desc, nullsFirst, lexical bool) []byte {
	switch kind {
	case vec.KindNull:
		return AppendSortKeyNull(dst, nullsFirst)
	case vec.KindBool:
		return AppendSortKeyBool(dst, boolVal, desc)
	case vec.KindInt:
		return AppendSortKeyInt(dst, intVal, desc)
	case vec.KindFloat:
		return AppendSortKeyFloat(dst, floatVal, desc)
	case vec.KindString:
		if lexical {
			return AppendSortKeyStringLexical(dst, raw, desc)
		}
		return AppendSortKeyString(dst, raw, desc)
	case vec.KindVariant:
		return AppendSortKeyVariant(dst, raw, desc)
	default:
		return AppendSortKeyNull(dst, nullsFirst)
	}
}

func appendOrderedInt(dst []byte, v int64) []byte {
	if v >= minExactFloatInt && v <= maxExactFloatInt {
		var buf [9]byte
		buf[0] = sortTagNumExactF64
		binary.BigEndian.PutUint64(buf[1:], orderedFloat64Bits(float64(v)))
		return append(dst, buf[:]...)
	}
	var buf [9]byte
	if v < minExactFloatInt {
		buf[0] = sortTagNumNegInt64
	} else {
		buf[0] = sortTagNumPosInt64
	}
	binary.BigEndian.PutUint64(buf[1:], uint64(v)^(uint64(1)<<63))
	return append(dst, buf[:]...)
}

func appendOrderedFloat(dst []byte, v float64) []byte {
	if v != v {
		return append(dst, sortTagNumNaN)
	}
	if v == 0 {
		// Normalize -0.0 to +0.0.
		v = 0
	}
	var buf [9]byte
	switch {
	case v >= float64(minExactFloatInt) && v <= float64(maxExactFloatInt):
		buf[0] = sortTagNumExactF64
		binary.BigEndian.PutUint64(buf[1:], orderedFloat64Bits(v))
	case v < minInt64Float:
		buf[0] = sortTagNumNegLarge
		binary.BigEndian.PutUint64(buf[1:], orderedFloat64Bits(v))
	case v < float64(minExactFloatInt):
		// Every float64 in [-2^63, -2^53) is an exact int64.
		buf[0] = sortTagNumNegInt64
		binary.BigEndian.PutUint64(buf[1:], uint64(int64(v))^(uint64(1)<<63))
	case v < maxInt64BoundF64:
		// Every float64 in (2^53, 2^63) is an exact int64.
		buf[0] = sortTagNumPosInt64
		binary.BigEndian.PutUint64(buf[1:], uint64(int64(v))^(uint64(1)<<63))
	default:
		buf[0] = sortTagNumPosLarge
		binary.BigEndian.PutUint64(buf[1:], orderedFloat64Bits(v))
	}
	return append(dst, buf[:]...)
}

// orderedFloat64Bits maps any non-NaN IEEE-754 float64 (with -0.0 normalized
// to +0.0) to an unsigned 64-bit integer whose natural order matches float64
// numerical order.
func orderedFloat64Bits(v float64) uint64 {
	if v == 0 {
		v = 0
	}
	bits := math.Float64bits(v)
	if bits&(uint64(1)<<63) != 0 {
		return ^bits
	}
	return bits ^ (uint64(1) << 63)
}

// appendEscapedBytes appends s with 0x00 escaped as 0x00 0x01 and terminated
// by 0x00 0x00, preserving lexicographical byte order across arbitrary embedded
// NUL bytes and remaining prefix-free for multi-column keys.
func appendEscapedBytes(dst, s []byte) []byte {
	// Fast scan: if no NUL bytes exist (99.9% of strings), copy in one bulk op.
	hasZero := false
	for _, b := range s {
		if b == 0 {
			hasZero = true
			break
		}
	}
	if !hasZero {
		dst = append(dst, s...)
		return append(dst, 0x00, 0x00)
	}
	for _, b := range s {
		if b == 0 {
			dst = append(dst, 0x00, 0x01)
		} else {
			dst = append(dst, b)
		}
	}
	return append(dst, 0x00, 0x00)
}

func invertBytes(b []byte) {
	for i := range b {
		b[i] = ^b[i]
	}
}

// parseNumericText mirrors exec.numberText exactly (trim ASCII whitespace,
// try int64, else finite decimal float64 without NaN/Inf/hex).
func parseNumericText(s []byte) (iv int64, fv float64, isInt, ok bool) {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t' || s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	if n, ok := parseIntText(s); ok {
		return n, 0, true, true
	}
	if f, ok := parseFloatText(s); ok {
		return 0, f, false, true
	}
	return 0, 0, false, false
}

func parseIntText(s []byte) (int64, bool) {
	neg := false
	if len(s) > 0 && (s[0] == '-' || s[0] == '+') {
		neg, s = s[0] == '-', s[1:]
	}
	if len(s) == 0 || len(s) > 19 {
		return 0, false
	}
	var n uint64
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + uint64(c-'0')
	}
	switch {
	case neg && n <= 1<<63:
		return -int64(n), true
	case !neg && n < 1<<63:
		return int64(n), true
	}
	return 0, false
}

func parseFloatText(s []byte) (float64, bool) {
	if len(s) == 0 || len(s) > 64 {
		return 0, false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && c != '+' && c != '-' && c != '.' && c != 'e' && c != 'E' {
			return 0, false
		}
	}
	f, err := strconv.ParseFloat(unsafe.String(unsafe.SliceData(s), len(s)), 64)
	return f, err == nil
}
