//go:build goexperiment.simd && arm64 && go1.27

package vec

import (
	"math/bits"
	"simd"
	"simd/archsimd"
	"slices"
	"unsafe"
)

// SIMD reports whether the wide kernels use hardware vectors.
// GODEBUG=simd=0 and CPUs where stdlib simd falls back to software emulation
// use the scalar SWAR path instead.
var SIMD = !simd.Emulated()

func clearAVXUpperBits() {}

func maskEq16SIMD(dst []uint8, src []uint16, c uint16) int {
	bc := archsimd.BroadcastUint16x8(c)
	s := src
	o := dst[:len(src)]
	for len(s) >= 32 {
		m0 := archsimd.LoadUint16x8(s).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m1 := archsimd.LoadUint16x8(s[8:]).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m2 := archsimd.LoadUint16x8(s[16:]).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m3 := archsimd.LoadUint16x8(s[24:]).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m0.ConcatEven(m1).Store(o)
		m2.ConcatEven(m3).Store(o[16:])
		s = s[32:]
		o = o[32:]
	}
	for len(s) >= 16 {
		m0 := archsimd.LoadUint16x8(s).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m1 := archsimd.LoadUint16x8(s[8:]).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m0.ConcatEven(m1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskEq32SIMD(dst []uint8, src []uint32, c uint32) int {
	bc := archsimd.BroadcastUint32x4(c)
	s := src
	o := dst[:len(src)]
	for len(s) >= 16 {
		m0 := archsimd.LoadUint32x4(s).Equal(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		m1 := archsimd.LoadUint32x4(s[4:]).Equal(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		m2 := archsimd.LoadUint32x4(s[8:]).Equal(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		m3 := archsimd.LoadUint32x4(s[12:]).Equal(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		p0 := m0.ConcatEven(m1).ReshapeToUint8s()
		p1 := m2.ConcatEven(m3).ReshapeToUint8s()
		p0.ConcatEven(p1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskNe16SIMD(dst []uint8, src []uint16, c uint16) int {
	bc := archsimd.BroadcastUint16x8(c)
	s := src
	o := dst[:len(src)]
	for len(s) >= 32 {
		m0 := archsimd.LoadUint16x8(s).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m1 := archsimd.LoadUint16x8(s[8:]).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m2 := archsimd.LoadUint16x8(s[16:]).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m3 := archsimd.LoadUint16x8(s[24:]).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m0.ConcatEven(m1).Store(o)
		m2.ConcatEven(m3).Store(o[16:])
		s = s[32:]
		o = o[32:]
	}
	for len(s) >= 16 {
		m0 := archsimd.LoadUint16x8(s).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m1 := archsimd.LoadUint16x8(s[8:]).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s()
		m0.ConcatEven(m1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskNe32SIMD(dst []uint8, src []uint32, c uint32) int {
	bc := archsimd.BroadcastUint32x4(c)
	s := src
	o := dst[:len(src)]
	for len(s) >= 16 {
		m0 := archsimd.LoadUint32x4(s).NotEqual(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		m1 := archsimd.LoadUint32x4(s[4:]).NotEqual(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		m2 := archsimd.LoadUint32x4(s[8:]).NotEqual(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		m3 := archsimd.LoadUint32x4(s[12:]).NotEqual(bc).ToInt32x4().ToBits().ReshapeToUint16s()
		p0 := m0.ConcatEven(m1).ReshapeToUint8s()
		p1 := m2.ConcatEven(m3).ReshapeToUint8s()
		p0.ConcatEven(p1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskRangeUint8SIMD(dst, src []uint8, lo, hi uint8) int {
	loVec := archsimd.BroadcastUint8x16(lo)
	spanVec := archsimd.BroadcastUint8x16(hi - lo)
	s := src
	o := asInt8(dst[:len(src)])
	for len(s) >= 64 {
		v0 := archsimd.LoadUint8x16(s).Sub(loVec).LessEqual(spanVec).ToInt8x16()
		v1 := archsimd.LoadUint8x16(s[16:]).Sub(loVec).LessEqual(spanVec).ToInt8x16()
		v2 := archsimd.LoadUint8x16(s[32:]).Sub(loVec).LessEqual(spanVec).ToInt8x16()
		v3 := archsimd.LoadUint8x16(s[48:]).Sub(loVec).LessEqual(spanVec).ToInt8x16()
		v0.Store(o)
		v1.Store(o[16:])
		v2.Store(o[32:])
		v3.Store(o[48:])
		s = s[64:]
		o = o[64:]
	}
	for len(s) >= 16 {
		archsimd.LoadUint8x16(s).Sub(loVec).LessEqual(spanVec).ToInt8x16().Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskRangeUint16SIMD(dst []uint8, src []uint16, lo, hi uint16) int {
	loVec := archsimd.BroadcastUint16x8(lo)
	spanVec := archsimd.BroadcastUint16x8(hi - lo)
	s := src
	o := dst[:len(src)]
	for len(s) >= 32 {
		m0 := archsimd.LoadUint16x8(s).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s()
		m1 := archsimd.LoadUint16x8(s[8:]).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s()
		m2 := archsimd.LoadUint16x8(s[16:]).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s()
		m3 := archsimd.LoadUint16x8(s[24:]).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s()
		m0.ConcatEven(m1).Store(o)
		m2.ConcatEven(m3).Store(o[16:])
		s = s[32:]
		o = o[32:]
	}
	for len(s) >= 16 {
		m0 := archsimd.LoadUint16x8(s).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s()
		m1 := archsimd.LoadUint16x8(s[8:]).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s()
		m0.ConcatEven(m1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskRangeUint32SIMD(dst []uint8, src []uint32, lo, hi uint32) int {
	loVec := archsimd.BroadcastUint32x4(lo)
	spanVec := archsimd.BroadcastUint32x4(hi - lo)
	s := src
	o := dst[:len(src)]
	for len(s) >= 16 {
		m0 := archsimd.LoadUint32x4(s).Sub(loVec).LessEqual(spanVec).ToInt32x4().ToBits().ReshapeToUint16s()
		m1 := archsimd.LoadUint32x4(s[4:]).Sub(loVec).LessEqual(spanVec).ToInt32x4().ToBits().ReshapeToUint16s()
		m2 := archsimd.LoadUint32x4(s[8:]).Sub(loVec).LessEqual(spanVec).ToInt32x4().ToBits().ReshapeToUint16s()
		m3 := archsimd.LoadUint32x4(s[12:]).Sub(loVec).LessEqual(spanVec).ToInt32x4().ToBits().ReshapeToUint16s()
		p0 := m0.ConcatEven(m1).ReshapeToUint8s()
		p1 := m2.ConcatEven(m3).ReshapeToUint8s()
		p0.ConcatEven(p1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskRangeInt64SIMD(dst []uint8, src []int64, lo, hi int64) int {
	loVec := archsimd.BroadcastUint64x2(uint64(lo))
	spanVec := archsimd.BroadcastUint64x2(uint64(hi) - uint64(lo))
	s := asUint64(src)
	o := dst[:len(src)]
	for len(s) >= 16 {
		m0 := archsimd.LoadUint64x2(s).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m1 := archsimd.LoadUint64x2(s[2:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m2 := archsimd.LoadUint64x2(s[4:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m3 := archsimd.LoadUint64x2(s[6:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m4 := archsimd.LoadUint64x2(s[8:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m5 := archsimd.LoadUint64x2(s[10:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m6 := archsimd.LoadUint64x2(s[12:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		m7 := archsimd.LoadUint64x2(s[14:]).Sub(loVec).LessEqual(spanVec).ToInt64x2().ToBits().ReshapeToUint32s()
		p0 := m0.ConcatEven(m1).ReshapeToUint16s()
		p1 := m2.ConcatEven(m3).ReshapeToUint16s()
		p2 := m4.ConcatEven(m5).ReshapeToUint16s()
		p3 := m6.ConcatEven(m7).ReshapeToUint16s()
		q0 := p0.ConcatEven(p1).ReshapeToUint8s()
		q1 := p2.ConcatEven(p3).ReshapeToUint8s()
		q0.ConcatEven(q1).Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

// neonShiftNeg4 is a plain array (not a SIMD var) loaded once to execute
// Uint16x8.Shift(-4) without per-call GPR-to-NEON broadcast stalls.
var neonShiftNeg4 = [8]int16{-4, -4, -4, -4, -4, -4, -4, -4}

// neonNibbleMask packs 16 mask bytes (each 0x00 or 0xFF) into a uint64 with
// bit 4*k set iff byte k is 0xFF (via VUSHL #-4 + VXTN + FMOV + AND).
func neonNibbleMask(v archsimd.Uint8x16, sh4 archsimd.Int16x8) uint64 {
	return v.ReshapeToUint16s().Shift(sh4).TruncToUint8().ReshapeToUint64s().GetElem(0) & 0x1111111111111111
}

func maskIndexesSIMD(dst []uint32, mask []uint8) ([]uint32, int) {
	n := len(mask)
	base := unsafe.Pointer(unsafe.SliceData(mask))
	sh4 := archsimd.LoadInt16x8Array(&neonShiftNeg4)
	i := 0
	for ; i+64 <= n; i += 64 {
		p := unsafe.Add(base, i)
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(p))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 16)))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 32)))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 48)))
		u := v0.Or(v1).Or(v2.Or(v3)).ReshapeToUint64s()
		if u.GetElem(0)|u.GetElem(1) == 0 {
			continue
		}
		if cap(dst)-len(dst) < 64 {
			dst = slices.Grow(dst, 64)
		}
		out := dst[len(dst) : len(dst)+64]
		k := 0
		if m := neonNibbleMask(v0, sh4); m != 0 {
			for m != 0 {
				out[k] = uint32(i + bits.TrailingZeros64(m)>>2)
				k++
				m &= m - 1
			}
		}
		if m := neonNibbleMask(v1, sh4); m != 0 {
			for m != 0 {
				out[k] = uint32(i + 16 + bits.TrailingZeros64(m)>>2)
				k++
				m &= m - 1
			}
		}
		if m := neonNibbleMask(v2, sh4); m != 0 {
			for m != 0 {
				out[k] = uint32(i + 32 + bits.TrailingZeros64(m)>>2)
				k++
				m &= m - 1
			}
		}
		if m := neonNibbleMask(v3, sh4); m != 0 {
			for m != 0 {
				out[k] = uint32(i + 48 + bits.TrailingZeros64(m)>>2)
				k++
				m &= m - 1
			}
		}
		dst = dst[:len(dst)+k]
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		if m := neonNibbleMask(v, sh4); m != 0 {
			if cap(dst)-len(dst) < 16 {
				dst = slices.Grow(dst, 16)
			}
			out := dst[len(dst) : len(dst)+16]
			k := 0
			for m != 0 {
				out[k] = uint32(i + bits.TrailingZeros64(m)>>2)
				k++
				m &= m - 1
			}
			dst = dst[:len(dst)+k]
		}
	}

	return dst, i
}

func maskLookup8SIMD(dst, codes, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	switch {
	case len(table) <= 16:
		var t [16]uint8
		copy(t[:], table)
		tbl := archsimd.LoadUint8x16Array(&t)
		for len(s) >= 64 {
			v0 := tbl.LookupOrZero(archsimd.LoadUint8x16(s))
			v1 := tbl.LookupOrZero(archsimd.LoadUint8x16(s[16:]))
			v2 := tbl.LookupOrZero(archsimd.LoadUint8x16(s[32:]))
			v3 := tbl.LookupOrZero(archsimd.LoadUint8x16(s[48:]))
			v0.Store(d)
			v1.Store(d[16:])
			v2.Store(d[32:])
			v3.Store(d[48:])
			s = s[64:]
			d = d[64:]
		}
		for len(s) >= 16 {
			tbl.LookupOrZero(archsimd.LoadUint8x16(s)).Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	case len(table) <= 32:
		var t0, t1 [16]uint8
		copy(t0[:], table[:16])
		copy(t1[:], table[16:])
		v0 := archsimd.LoadUint8x16Array(&t0)
		v1 := archsimd.LoadUint8x16Array(&t1)
		b16 := archsimd.BroadcastUint8x16(16)
		for len(s) >= 32 {
			c0 := archsimd.LoadUint8x16(s)
			c1 := archsimd.LoadUint8x16(s[16:])
			r0 := v0.LookupOrZero(c0).Or(v1.LookupOrZero(c0.Sub(b16)))
			r1 := v0.LookupOrZero(c1).Or(v1.LookupOrZero(c1.Sub(b16)))
			r0.Store(d)
			r1.Store(d[16:])
			s = s[32:]
			d = d[32:]
		}
		for len(s) >= 16 {
			c := archsimd.LoadUint8x16(s)
			v0.LookupOrZero(c).Or(v1.LookupOrZero(c.Sub(b16))).Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	case len(table) <= 48:
		var t0, t1, t2 [16]uint8
		copy(t0[:], table[:16])
		copy(t1[:], table[16:32])
		copy(t2[:], table[32:])
		v0 := archsimd.LoadUint8x16Array(&t0)
		v1 := archsimd.LoadUint8x16Array(&t1)
		v2 := archsimd.LoadUint8x16Array(&t2)
		b16 := archsimd.BroadcastUint8x16(16)
		b32 := archsimd.BroadcastUint8x16(32)
		for len(s) >= 16 {
			c := archsimd.LoadUint8x16(s)
			r := v0.LookupOrZero(c).
				Or(v1.LookupOrZero(c.Sub(b16))).
				Or(v2.LookupOrZero(c.Sub(b32)))
			r.Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	default: // len(table) <= 64
		var t0, t1, t2, t3 [16]uint8
		copy(t0[:], table[:16])
		copy(t1[:], table[16:32])
		copy(t2[:], table[32:48])
		copy(t3[:], table[48:])
		v0 := archsimd.LoadUint8x16Array(&t0)
		v1 := archsimd.LoadUint8x16Array(&t1)
		v2 := archsimd.LoadUint8x16Array(&t2)
		v3 := archsimd.LoadUint8x16Array(&t3)
		b16 := archsimd.BroadcastUint8x16(16)
		b32 := archsimd.BroadcastUint8x16(32)
		b48 := archsimd.BroadcastUint8x16(48)
		for len(s) >= 32 {
			c0 := archsimd.LoadUint8x16(s)
			c1 := archsimd.LoadUint8x16(s[16:])
			r0 := v0.LookupOrZero(c0).
				Or(v1.LookupOrZero(c0.Sub(b16))).
				Or(v2.LookupOrZero(c0.Sub(b32))).
				Or(v3.LookupOrZero(c0.Sub(b48)))
			r1 := v0.LookupOrZero(c1).
				Or(v1.LookupOrZero(c1.Sub(b16))).
				Or(v2.LookupOrZero(c1.Sub(b32))).
				Or(v3.LookupOrZero(c1.Sub(b48)))
			r0.Store(d)
			r1.Store(d[16:])
			s = s[32:]
			d = d[32:]
		}
		for len(s) >= 16 {
			c := archsimd.LoadUint8x16(s)
			r := v0.LookupOrZero(c).
				Or(v1.LookupOrZero(c.Sub(b16))).
				Or(v2.LookupOrZero(c.Sub(b32))).
				Or(v3.LookupOrZero(c.Sub(b48)))
			r.Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	}
}

func loadNarrow32To8x16(s []uint32) archsimd.Uint8x16 {
	p0 := archsimd.LoadUint32x4(s).ReshapeToUint16s().ConcatEven(archsimd.LoadUint32x4(s[4:]).ReshapeToUint16s())
	p1 := archsimd.LoadUint32x4(s[8:]).ReshapeToUint16s().ConcatEven(archsimd.LoadUint32x4(s[12:]).ReshapeToUint16s())

	return p0.ReshapeToUint8s().ConcatEven(p1.ReshapeToUint8s())
}

func maskLookup32SIMD(dst []uint8, codes []uint32, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	switch {
	case len(table) <= 16:
		var t [16]uint8
		copy(t[:], table)
		tbl := archsimd.LoadUint8x16Array(&t)
		for len(s) >= 32 {
			v0 := tbl.LookupOrZero(loadNarrow32To8x16(s))
			v1 := tbl.LookupOrZero(loadNarrow32To8x16(s[16:]))
			v0.Store(d)
			v1.Store(d[16:])
			s = s[32:]
			d = d[32:]
		}
		for len(s) >= 16 {
			tbl.LookupOrZero(loadNarrow32To8x16(s)).Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	case len(table) <= 32:
		var t0, t1 [16]uint8
		copy(t0[:], table[:16])
		copy(t1[:], table[16:])
		v0 := archsimd.LoadUint8x16Array(&t0)
		v1 := archsimd.LoadUint8x16Array(&t1)
		b16 := archsimd.BroadcastUint8x16(16)
		for len(s) >= 16 {
			c := loadNarrow32To8x16(s)
			v0.LookupOrZero(c).Or(v1.LookupOrZero(c.Sub(b16))).Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	case len(table) <= 48:
		var t0, t1, t2 [16]uint8
		copy(t0[:], table[:16])
		copy(t1[:], table[16:32])
		copy(t2[:], table[32:])
		v0 := archsimd.LoadUint8x16Array(&t0)
		v1 := archsimd.LoadUint8x16Array(&t1)
		v2 := archsimd.LoadUint8x16Array(&t2)
		b16 := archsimd.BroadcastUint8x16(16)
		b32 := archsimd.BroadcastUint8x16(32)
		for len(s) >= 16 {
			c := loadNarrow32To8x16(s)
			v0.LookupOrZero(c).
				Or(v1.LookupOrZero(c.Sub(b16))).
				Or(v2.LookupOrZero(c.Sub(b32))).Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	default: // len(table) <= 64
		var t0, t1, t2, t3 [16]uint8
		copy(t0[:], table[:16])
		copy(t1[:], table[16:32])
		copy(t2[:], table[32:48])
		copy(t3[:], table[48:])
		v0 := archsimd.LoadUint8x16Array(&t0)
		v1 := archsimd.LoadUint8x16Array(&t1)
		v2 := archsimd.LoadUint8x16Array(&t2)
		v3 := archsimd.LoadUint8x16Array(&t3)
		b16 := archsimd.BroadcastUint8x16(16)
		b32 := archsimd.BroadcastUint8x16(32)
		b48 := archsimd.BroadcastUint8x16(48)
		for len(s) >= 16 {
			c := loadNarrow32To8x16(s)
			v0.LookupOrZero(c).
				Or(v1.LookupOrZero(c.Sub(b16))).
				Or(v2.LookupOrZero(c.Sub(b32))).
				Or(v3.LookupOrZero(c.Sub(b48))).Store(d)
			s = s[16:]
			d = d[16:]
		}

		return n - len(s)
	}
}

func minInt64SIMD(src []int64) (int64, int) { return minInt64Portable(src) }

func maxInt64SIMD(src []int64) (int64, int) { return maxInt64Portable(src) }

func minMaxInt64SIMD(src []int64) (int64, int64, int) { return minMaxInt64Portable(src) }

// minMaxFloat64SIMD uses NEON FMIN/FMAX, which propagate NaN from either
// operand and preserve -0.0 < +0.0 per IEEE 754-2008 and Go's min/max.
func minMaxFloat64SIMD(src []float64) (lo, hi float64, consumed int) {
	lo0 := archsimd.LoadFloat64x2(src)
	lo1 := archsimd.LoadFloat64x2(src[2:])
	lo2 := archsimd.LoadFloat64x2(src[4:])
	lo3 := archsimd.LoadFloat64x2(src[6:])
	hi0, hi1, hi2, hi3 := lo0, lo1, lo2, lo3
	s := src[8:]
	for len(s) >= 8 {
		v0 := archsimd.LoadFloat64x2(s)
		v1 := archsimd.LoadFloat64x2(s[2:])
		v2 := archsimd.LoadFloat64x2(s[4:])
		v3 := archsimd.LoadFloat64x2(s[6:])
		lo0 = lo0.Min(v0)
		hi0 = hi0.Max(v0)
		lo1 = lo1.Min(v1)
		hi1 = hi1.Max(v1)
		lo2 = lo2.Min(v2)
		hi2 = hi2.Max(v2)
		lo3 = lo3.Min(v3)
		hi3 = hi3.Max(v3)
		s = s[8:]
	}
	lo0 = lo0.Min(lo1).Min(lo2.Min(lo3))
	hi0 = hi0.Max(hi1).Max(hi2.Max(hi3))
	for len(s) >= 2 {
		v := archsimd.LoadFloat64x2(s)
		lo0 = lo0.Min(v)
		hi0 = hi0.Max(v)
		s = s[2:]
	}
	lo = min(lo0.GetElem(0), lo0.GetElem(1))
	hi = max(hi0.GetElem(0), hi0.GetElem(1))

	return lo, hi, len(src) - len(s)
}

func isASCIISIMD(src []byte) (int, bool) {
	n := len(src)
	base := unsafe.Pointer(unsafe.SliceData(src))
	i := 0
	for ; i+64 <= n; i += 64 {
		p := unsafe.Add(base, i)
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(p))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 16)))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 32)))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 48)))
		if v0.Or(v1).Or(v2.Or(v3)).ReduceMax() >= 0x80 {
			return i, false
		}
	}
	for ; i+16 <= n; i += 16 {
		if archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i))).ReduceMax() >= 0x80 {
			return i, false
		}
	}

	return i, true
}

func caseFoldASCIISIMD(dst, src []byte, lo byte) (int, bool) {
	n := len(src)
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	dBase := unsafe.Pointer(unsafe.SliceData(dst))
	vLo := archsimd.BroadcastUint8x16(lo)
	v25 := archsimd.BroadcastUint8x16(25)
	v20 := archsimd.BroadcastUint8x16(0x20)
	i := 0
	for ; i+64 <= n; i += 64 {
		sp := unsafe.Add(sBase, i)
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(sp))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sp, 16)))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sp, 32)))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sp, 48)))
		if v0.Or(v1).Or(v2.Or(v3)).ReduceMax() >= 0x80 {
			return i, false
		}
		m0 := v0.Sub(vLo).LessEqual(v25).ToInt8x16().ToBits()
		m1 := v1.Sub(vLo).LessEqual(v25).ToInt8x16().ToBits()
		m2 := v2.Sub(vLo).LessEqual(v25).ToInt8x16().ToBits()
		m3 := v3.Sub(vLo).LessEqual(v25).ToInt8x16().ToBits()
		dp := unsafe.Add(dBase, i)
		v0.Xor(m0.And(v20)).StoreArray((*[16]uint8)(dp))
		v1.Xor(m1.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dp, 16)))
		v2.Xor(m2.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dp, 32)))
		v3.Xor(m3.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dp, 48)))
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, i)))
		if v.ReduceMax() >= 0x80 {
			return i, false
		}
		m := v.Sub(vLo).LessEqual(v25).ToInt8x16().ToBits()
		v.Xor(m.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dBase, i)))
	}

	return i, true
}

func combineCodes8SIMD(dst, codes0, codes1 []uint8, stride uint8) int {
	n := len(codes0)
	b0 := unsafe.Pointer(unsafe.SliceData(codes0))
	b1 := unsafe.Pointer(unsafe.SliceData(codes1))
	bd := unsafe.Pointer(unsafe.SliceData(dst))
	vStride := archsimd.BroadcastUint8x16(stride)
	i := 0
	for ; i+64 <= n; i += 64 {
		p0 := unsafe.Add(b0, i)
		p1 := unsafe.Add(b1, i)
		pd := unsafe.Add(bd, i)
		r0 := archsimd.LoadUint8x16Array((*[16]uint8)(p0)).MulAdd(vStride, archsimd.LoadUint8x16Array((*[16]uint8)(p1)))
		r1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p0, 16))).MulAdd(vStride, archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p1, 16))))
		r2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p0, 32))).MulAdd(vStride, archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p1, 32))))
		r3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p0, 48))).MulAdd(vStride, archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p1, 48))))
		r0.StoreArray((*[16]uint8)(pd))
		r1.StoreArray((*[16]uint8)(unsafe.Add(pd, 16)))
		r2.StoreArray((*[16]uint8)(unsafe.Add(pd, 32)))
		r3.StoreArray((*[16]uint8)(unsafe.Add(pd, 48)))
	}
	for ; i+16 <= n; i += 16 {
		r := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(b0, i))).MulAdd(vStride, archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(b1, i))))
		r.StoreArray((*[16]uint8)(unsafe.Add(bd, i)))
	}

	return i
}
