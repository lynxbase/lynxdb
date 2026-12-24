package vec

import (
	"encoding/binary"
	"math/bits"
)

// A mask selects rows with one byte per row: 0xFF selected, 0x00 not.

// MaskEq8 writes into dst which elements of src equal c.
func MaskEq8(dst, src []uint8, c uint8) {
	dst = dst[:len(src)]
	i := maskEq8Wide(dst, src, c)
	for ; i < len(src); i++ {
		var m uint8
		if src[i] == c {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskEq16 writes into dst which elements of src equal c.
func MaskEq16(dst []uint8, src []uint16, c uint16) {
	dst = dst[:len(src)]
	i := maskEq16Wide(dst, src, c)
	for ; i < len(src); i++ {
		var m uint8
		if src[i] == c {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskEq32 writes into dst which elements of src equal c.
func MaskEq32(dst []uint8, src []uint32, c uint32) {
	dst = dst[:len(src)]
	i := maskEq32Wide(dst, src, c)
	for ; i < len(src); i++ {
		var m uint8
		if src[i] == c {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskNe8 writes into dst which elements of src do not equal c.
func MaskNe8(dst, src []uint8, c uint8) {
	dst = dst[:len(src)]
	i := maskNe8Wide(dst, src, c)
	for ; i < len(src); i++ {
		var m uint8
		if src[i] != c {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskNe16 writes into dst which elements of src do not equal c.
func MaskNe16(dst []uint8, src []uint16, c uint16) {
	dst = dst[:len(src)]
	i := maskNe16Wide(dst, src, c)
	for ; i < len(src); i++ {
		var m uint8
		if src[i] != c {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskNe32 writes into dst which elements of src do not equal c.
func MaskNe32(dst []uint8, src []uint32, c uint32) {
	dst = dst[:len(src)]
	i := maskNe32Wide(dst, src, c)
	for ; i < len(src); i++ {
		var m uint8
		if src[i] != c {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskRangeUint8 writes into dst which elements of src lie in [lo, hi].
func MaskRangeUint8(dst, src []uint8, lo, hi uint8) {
	dst = dst[:len(src)]
	i := maskRangeUint8Wide(dst, src, lo, hi)
	span := hi - lo
	for ; i < len(src); i++ {
		var m uint8
		if src[i]-lo <= span {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskRangeUint16 writes into dst which elements of src lie in [lo, hi].
func MaskRangeUint16(dst []uint8, src []uint16, lo, hi uint16) {
	dst = dst[:len(src)]
	i := maskRangeUint16Wide(dst, src, lo, hi)
	span := hi - lo
	for ; i < len(src); i++ {
		var m uint8
		if src[i]-lo <= span {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskRangeUint32 writes into dst which elements of src lie in [lo, hi].
func MaskRangeUint32(dst []uint8, src []uint32, lo, hi uint32) {
	dst = dst[:len(src)]
	i := maskRangeUint32Wide(dst, src, lo, hi)
	span := hi - lo
	for ; i < len(src); i++ {
		var m uint8
		if src[i]-lo <= span {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskRangeInt64 writes into dst which elements of src lie in [lo, hi].
func MaskRangeInt64(dst []uint8, src []int64, lo, hi int64) {
	dst = dst[:len(src)]
	i := maskRangeInt64Wide(dst, src, lo, hi)
	// One unsigned compare covers both bounds.
	span := uint64(hi) - uint64(lo)
	for ; i < len(src); i++ {
		var m uint8
		if uint64(src[i])-uint64(lo) <= span {
			m = 0xFF
		}
		dst[i] = m
	}
}

// MaskAnd stores a AND b into dst.
func MaskAnd(dst, a, b []uint8) {
	n := len(a)
	dst, b = dst[:n], b[:n]
	i := maskAndWide(dst, a, b)
	for ; i+8 <= n; i += 8 {
		binary.LittleEndian.PutUint64(dst[i:], binary.LittleEndian.Uint64(a[i:])&binary.LittleEndian.Uint64(b[i:]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] & b[i]
	}
}

// MaskOr stores a OR b into dst.
func MaskOr(dst, a, b []uint8) {
	n := len(a)
	dst, b = dst[:n], b[:n]
	i := maskOrWide(dst, a, b)
	for ; i+8 <= n; i += 8 {
		binary.LittleEndian.PutUint64(dst[i:], binary.LittleEndian.Uint64(a[i:])|binary.LittleEndian.Uint64(b[i:]))
	}
	for ; i < n; i++ {
		dst[i] = a[i] | b[i]
	}
}

// spread holds, for every byte, the eight mask bytes of its bits.
var spread = func() (t [256]uint64) {
	for b := range t {
		for bit := 0; bit < 8; bit++ {
			if b>>bit&1 != 0 {
				t[b] |= 0xFF << (8 * bit)
			}
		}
	}

	return t
}()

// MaskAndBitmap clears the mask bytes of rows whose bit in valid is clear.
func MaskAndBitmap(mask []uint8, valid Bitmap) {
	i := 0
	for ; i+8 <= len(mask); i += 8 {
		keep := spread[uint8(valid[i>>6]>>(uint(i)&63))]
		binary.LittleEndian.PutUint64(mask[i:], binary.LittleEndian.Uint64(mask[i:])&keep)
	}
	for ; i < len(mask); i++ {
		if !valid.Get(i) {
			mask[i] = 0
		}
	}
}

// MaskCount returns the number of selected rows.
func MaskCount(mask []uint8) int {
	n, i := maskCountWide(mask)
	for ; i+8 <= len(mask); i += 8 {
		n += bits.OnesCount64(binary.LittleEndian.Uint64(mask[i:])) >> 3
	}
	for ; i < len(mask); i++ {
		n += int(mask[i] & 1)
	}

	return n
}

// MaskIndexes appends the positions of the selected rows to dst.
func MaskIndexes(dst []uint32, mask []uint8) []uint32 {
	dst, i := maskIndexesWide(dst, mask)
	for ; i+8 <= len(mask); i += 8 {
		w := binary.LittleEndian.Uint64(mask[i:])
		if w == 0 {
			continue
		}
		// Gather the low bit of each byte into one byte.
		b := (w & 0x0101010101010101) * 0x0102040810204080 >> 56
		for b != 0 {
			dst = append(dst, uint32(i+bits.TrailingZeros64(b)))
			b &= b - 1
		}
	}
	for ; i < len(mask); i++ {
		if mask[i] != 0 {
			dst = append(dst, uint32(i))
		}
	}

	return dst
}

// SumInt64 returns the sum of src.
func SumInt64(src []int64) int64 {
	s0, i := sumInt64Wide(src)
	var s1, s2, s3 int64
	for ; i+4 <= len(src); i += 4 {
		s0 += src[i]
		s1 += src[i+1]
		s2 += src[i+2]
		s3 += src[i+3]
	}
	for ; i < len(src); i++ {
		s0 += src[i]
	}

	return s0 + s1 + s2 + s3
}

// MinInt64 returns the smallest element of a non-empty src.
func MinInt64(src []int64) int64 {
	if lo, consumed := minInt64Wide(src); consumed > 0 {
		for _, v := range src[consumed:] {
			if v < lo {
				lo = v
			}
		}

		return lo
	}
	lo0 := src[0]
	if len(src) < 4 {
		for _, v := range src[1:] {
			if v < lo0 {
				lo0 = v
			}
		}

		return lo0
	}
	lo1, lo2, lo3 := src[1], src[2], src[3]
	s := src[4:]
	for len(s) >= 4 {
		v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
		if v0 < lo0 {
			lo0 = v0
		}
		if v1 < lo1 {
			lo1 = v1
		}
		if v2 < lo2 {
			lo2 = v2
		}
		if v3 < lo3 {
			lo3 = v3
		}
		s = s[4:]
	}
	for _, v := range s {
		if v < lo0 {
			lo0 = v
		}
	}

	return min(min(lo0, lo1), min(lo2, lo3))
}

// MaxInt64 returns the largest element of a non-empty src.
func MaxInt64(src []int64) int64 {
	if hi, consumed := maxInt64Wide(src); consumed > 0 {
		for _, v := range src[consumed:] {
			if v > hi {
				hi = v
			}
		}

		return hi
	}
	hi0 := src[0]
	if len(src) < 4 {
		for _, v := range src[1:] {
			if v > hi0 {
				hi0 = v
			}
		}

		return hi0
	}
	hi1, hi2, hi3 := src[1], src[2], src[3]
	s := src[4:]
	for len(s) >= 4 {
		v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
		if v0 > hi0 {
			hi0 = v0
		}
		if v1 > hi1 {
			hi1 = v1
		}
		if v2 > hi2 {
			hi2 = v2
		}
		if v3 > hi3 {
			hi3 = v3
		}
		s = s[4:]
	}
	for _, v := range s {
		if v > hi0 {
			hi0 = v
		}
	}

	return max(max(hi0, hi1), max(hi2, hi3))
}

// MinMaxInt64 returns the smallest and largest element of a non-empty src.
func MinMaxInt64(src []int64) (lo, hi int64) {
	if lo, hi, consumed := minMaxInt64Wide(src); consumed > 0 {
		for _, v := range src[consumed:] {
			if v < lo {
				lo = v
			}
			if v > hi {
				hi = v
			}
		}

		return lo, hi
	}
	lo0, hi0 := src[0], src[0]
	if len(src) < 4 {
		for _, v := range src[1:] {
			if v < lo0 {
				lo0 = v
			}
			if v > hi0 {
				hi0 = v
			}
		}

		return lo0, hi0
	}
	lo1, hi1 := src[1], src[1]
	lo2, hi2 := src[2], src[2]
	lo3, hi3 := src[3], src[3]
	s := src[4:]
	for len(s) >= 4 {
		v0, v1, v2, v3 := s[0], s[1], s[2], s[3]
		if v0 < lo0 {
			lo0 = v0
		}
		if v0 > hi0 {
			hi0 = v0
		}
		if v1 < lo1 {
			lo1 = v1
		}
		if v1 > hi1 {
			hi1 = v1
		}
		if v2 < lo2 {
			lo2 = v2
		}
		if v2 > hi2 {
			hi2 = v2
		}
		if v3 < lo3 {
			lo3 = v3
		}
		if v3 > hi3 {
			hi3 = v3
		}
		s = s[4:]
	}
	for _, v := range s {
		if v < lo0 {
			lo0 = v
		}
		if v > hi0 {
			hi0 = v
		}
	}

	return min(min(lo0, lo1), min(lo2, lo3)), max(max(hi0, hi1), max(hi2, hi3))
}

// SumFloat64 returns the sum of src.
func SumFloat64(src []float64) float64 {
	s0, i := sumFloat64Wide(src)
	var s1, s2, s3 float64
	for ; i+4 <= len(src); i += 4 {
		s0 += src[i]
		s1 += src[i+1]
		s2 += src[i+2]
		s3 += src[i+3]
	}
	for ; i < len(src); i++ {
		s0 += src[i]
	}

	return (s0 + s1) + (s2 + s3)
}

// MinMaxFloat64 returns the smallest and largest element of a non-empty src,
// matching Go's built-in min and max semantics for NaN and signed zero.
func MinMaxFloat64(src []float64) (lo, hi float64) {
	if lo, hi, consumed := minMaxFloat64Wide(src); consumed > 0 {
		for _, v := range src[consumed:] {
			lo = min(lo, v)
			hi = max(hi, v)
		}

		return lo, hi
	}
	lo, hi = src[0], src[0]
	for _, v := range src[1:] {
		lo = min(lo, v)
		hi = max(hi, v)
	}

	return lo, hi
}

// Histogram8 adds the number of occurrences of each code to counts.
func Histogram8(counts *[256]uint32, codes []uint8) {
	// Four tables break the store-to-load dependency between equal codes.
	var t1, t2, t3 [256]uint32
	i := 0
	for ; i+4 <= len(codes); i += 4 {
		counts[codes[i]]++
		t1[codes[i+1]]++
		t2[codes[i+2]]++
		t3[codes[i+3]]++
	}
	for ; i < len(codes); i++ {
		counts[codes[i]]++
	}
	for j := range counts {
		counts[j] += t1[j] + t2[j] + t3[j]
	}
}
