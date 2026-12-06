package vec

import (
	"math"
	"math/bits"
)

// Int128 is a signed two's-complement 128-bit integer whose value is
// Hi*2^64 + Lo.
type Int128 struct {
	Lo uint64
	Hi int64
}

// AddInt64 adds v to x.
func (x *Int128) AddInt64(v int64) {
	lo, carry := bits.Add64(x.Lo, uint64(v), 0)
	x.Lo = lo
	x.Hi += (v >> 63) + int64(carry)
}

// Add adds y to x.
func (x *Int128) Add(y Int128) {
	lo, carry := bits.Add64(x.Lo, y.Lo, 0)
	x.Lo = lo
	x.Hi += y.Hi + int64(carry)
}

// Int64 returns x as an int64 and reports whether it fits in the int64 range.
func (x Int128) Int64() (int64, bool) {
	v := int64(x.Lo)
	if x.Hi == v>>63 {
		return v, true
	}

	return 0, false
}

// Float64 converts x to the nearest IEEE 754 float64 using round-to-nearest-even.
func (x Int128) Float64() float64 {
	if v, ok := x.Int64(); ok {
		return float64(v)
	}
	neg := x.Hi < 0
	lo, hi := x.Lo, uint64(x.Hi)
	if neg {
		var borrow uint64
		lo, borrow = bits.Sub64(0, lo, 0)
		hi, _ = bits.Sub64(0, hi, borrow)
	}
	var f float64
	if hi == 0 {
		f = float64(lo)
	} else {
		// Shift the magnitude right by k = bits.Len64(hi) (1..64) so its leading 1
		// sits at bit 63 of top. float64 rounds off the bottom 11 bits of top, so
		// folding any non-zero shifted-out bits into bit 0 preserves exact
		// round-to-nearest-even without double rounding.
		k := bits.Len64(hi)
		var top uint64
		var sticky bool
		if k == 64 {
			top = hi
			sticky = lo != 0
		} else {
			top = (hi << (64 - k)) | (lo >> k)
			sticky = lo<<(64-k) != 0
		}
		if sticky {
			top |= 1
		}
		f = math.Ldexp(float64(top), k)
	}
	if neg {
		return -f
	}

	return f
}

// SumInt128 returns the exact signed 128-bit sum of src.
func SumInt128(src []int64) Int128 {
	var lo0, lo1, lo2, lo3 uint64
	var hi0, hi1, hi2, hi3 int64
	i := 0
	for ; i+4 <= len(src); i += 4 {
		v0, v1, v2, v3 := src[i], src[i+1], src[i+2], src[i+3]
		var c0, c1, c2, c3 uint64
		lo0, c0 = bits.Add64(lo0, uint64(v0), 0)
		hi0 += (v0 >> 63) + int64(c0)
		lo1, c1 = bits.Add64(lo1, uint64(v1), 0)
		hi1 += (v1 >> 63) + int64(c1)
		lo2, c2 = bits.Add64(lo2, uint64(v2), 0)
		hi2 += (v2 >> 63) + int64(c2)
		lo3, c3 = bits.Add64(lo3, uint64(v3), 0)
		hi3 += (v3 >> 63) + int64(c3)
	}
	for ; i < len(src); i++ {
		v := src[i]
		var c uint64
		lo0, c = bits.Add64(lo0, uint64(v), 0)
		hi0 += (v >> 63) + int64(c)
	}
	lo01, c01 := bits.Add64(lo0, lo1, 0)
	hi01 := hi0 + hi1 + int64(c01)
	lo23, c23 := bits.Add64(lo2, lo3, 0)
	hi23 := hi2 + hi3 + int64(c23)
	lo, c := bits.Add64(lo01, lo23, 0)

	return Int128{Lo: lo, Hi: hi01 + hi23 + int64(c)}
}
