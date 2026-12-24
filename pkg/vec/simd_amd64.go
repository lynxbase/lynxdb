//go:build goexperiment.simd && amd64 && go1.27

package vec

import (
	"encoding/binary"
	"math"
	"math/bits"
	"simd"
	"simd/archsimd"
	"slices"
	"unsafe"
)

// SIMD reports whether the wide kernels use hardware vectors.
// Pre-AVX x86-64 CPUs and GODEBUG=simd=0 fall back to scalar SWAR instead of
// Go's pure-Go software emulation.
var SIMD = archsimd.X86.AVX() && !simd.Emulated()

var (
	simdHasAVX2       = SIMD && archsimd.X86.AVX2() && simd.VectorBitSize() >= 256
	simdHasAVX512     = SIMD && archsimd.X86.AVX512() && simd.VectorBitSize() >= 512
	simdHasAVX512VBMI = simdHasAVX512 && archsimd.X86.AVX512VBMI()

	// Plain byte shuffle tables (not SIMD vars) keep constant loads free of
	// SSE stack-zeroing instructions interleaved with AVX/AVX2 ops.
	packEven16x16 = [32]int8{
		0, 2, 4, 6, 8, 10, 12, 14, -1, -1, -1, -1, -1, -1, -1, -1,
		0, 2, 4, 6, 8, 10, 12, 14, -1, -1, -1, -1, -1, -1, -1, -1,
	}
	packEven16x8 = [16]int8{0, 2, 4, 6, 8, 10, 12, 14, -1, -1, -1, -1, -1, -1, -1, -1}
	packByte32x8 = [32]int8{
		0, 4, 8, 12, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
		0, 4, 8, 12, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
	}
)

func clearAVXUpperBits() {
	archsimd.ClearAVXUpperBits()
}

func maskEq16SIMD(dst []uint8, src []uint16, c uint16) int {
	s := src
	o := dst[:len(src)]
	if simdHasAVX512 {
		bc := archsimd.BroadcastUint16x32(c)
		oi := asInt8(o)
		for len(s) >= 32 {
			m := archsimd.LoadUint16x32(s).Equal(bc).ToBits()
			archsimd.Mask8x32FromBits(m).ToInt8x32().Store(oi)
			s = s[32:]
			oi = oi[32:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		bc := archsimd.BroadcastUint16x16(c)
		pack := archsimd.LoadInt8x32Array(&packEven16x16)
		for len(s) >= 16 {
			m := archsimd.LoadUint16x16(s).Equal(bc).ToInt16x16().ToBits().ReshapeToUint8s().PermuteOrZeroGrouped(pack)
			lo := m.GetLo().ReshapeToUint64s()
			hi := m.GetHi().ReshapeToUint64s()
			lo.InterleaveLo(hi).ReshapeToUint8s().Store(o)
			s = s[16:]
			o = o[16:]
		}

		return len(src) - len(s)
	}
	bc := archsimd.BroadcastUint16x8(c)
	pack := archsimd.LoadInt8x16Array(&packEven16x8)
	for len(s) >= 8 {
		m := archsimd.LoadUint16x8(s).Equal(bc).ToInt16x8().ToBits().ReshapeToUint8s().PermuteOrZero(pack)
		binary.LittleEndian.PutUint64(o, m.ReshapeToUint64s().GetElem(0))
		s = s[8:]
		o = o[8:]
	}

	return len(src) - len(s)
}

func maskEq32SIMD(dst []uint8, src []uint32, c uint32) int {
	s := src
	o := dst[:len(src)]
	if simdHasAVX512 {
		bc := archsimd.BroadcastUint32x16(c)
		oi := asInt8(o)
		for len(s) >= 16 {
			m := archsimd.LoadUint32x16(s).Equal(bc).ToBits()
			archsimd.Mask8x16FromBits(m).ToInt8x16().Store(oi)
			s = s[16:]
			oi = oi[16:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		bc := archsimd.BroadcastUint32x8(c)
		for len(s) >= 8 {
			b := archsimd.LoadUint32x8(s).Equal(bc).ToBits()
			binary.LittleEndian.PutUint64(o, spread[b])
			s = s[8:]
			o = o[8:]
		}

		return len(src) - len(s)
	}
	bc := archsimd.BroadcastUint32x4(c)
	for len(s) >= 8 {
		b0 := archsimd.LoadUint32x4(s).Equal(bc).ToBits()
		b1 := archsimd.LoadUint32x4(s[4:]).Equal(bc).ToBits()
		binary.LittleEndian.PutUint64(o, spread[b0|b1<<4])
		s = s[8:]
		o = o[8:]
	}

	return len(src) - len(s)
}

func maskNe16SIMD(dst []uint8, src []uint16, c uint16) int {
	s := src
	o := dst[:len(src)]
	if simdHasAVX512 {
		bc := archsimd.BroadcastUint16x32(c)
		oi := asInt8(o)
		for len(s) >= 32 {
			m := archsimd.LoadUint16x32(s).NotEqual(bc).ToBits()
			archsimd.Mask8x32FromBits(m).ToInt8x32().Store(oi)
			s = s[32:]
			oi = oi[32:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		bc := archsimd.BroadcastUint16x16(c)
		pack := archsimd.LoadInt8x32Array(&packEven16x16)
		for len(s) >= 16 {
			m := archsimd.LoadUint16x16(s).NotEqual(bc).ToInt16x16().ToBits().ReshapeToUint8s().PermuteOrZeroGrouped(pack)
			lo := m.GetLo().ReshapeToUint64s()
			hi := m.GetHi().ReshapeToUint64s()
			lo.InterleaveLo(hi).ReshapeToUint8s().Store(o)
			s = s[16:]
			o = o[16:]
		}

		return len(src) - len(s)
	}
	bc := archsimd.BroadcastUint16x8(c)
	pack := archsimd.LoadInt8x16Array(&packEven16x8)
	for len(s) >= 8 {
		m := archsimd.LoadUint16x8(s).NotEqual(bc).ToInt16x8().ToBits().ReshapeToUint8s().PermuteOrZero(pack)
		binary.LittleEndian.PutUint64(o, m.ReshapeToUint64s().GetElem(0))
		s = s[8:]
		o = o[8:]
	}

	return len(src) - len(s)
}

func maskNe32SIMD(dst []uint8, src []uint32, c uint32) int {
	s := src
	o := dst[:len(src)]
	if simdHasAVX512 {
		bc := archsimd.BroadcastUint32x16(c)
		oi := asInt8(o)
		for len(s) >= 16 {
			m := archsimd.LoadUint32x16(s).NotEqual(bc).ToBits()
			archsimd.Mask8x16FromBits(m).ToInt8x16().Store(oi)
			s = s[16:]
			oi = oi[16:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		bc := archsimd.BroadcastUint32x8(c)
		for len(s) >= 8 {
			b := archsimd.LoadUint32x8(s).NotEqual(bc).ToBits()
			binary.LittleEndian.PutUint64(o, spread[b])
			s = s[8:]
			o = o[8:]
		}

		return len(src) - len(s)
	}
	bc := archsimd.BroadcastUint32x4(c)
	for len(s) >= 8 {
		b0 := archsimd.LoadUint32x4(s).NotEqual(bc).ToBits()
		b1 := archsimd.LoadUint32x4(s[4:]).NotEqual(bc).ToBits()
		binary.LittleEndian.PutUint64(o, spread[b0|b1<<4])
		s = s[8:]
		o = o[8:]
	}

	return len(src) - len(s)
}

func maskRangeUint8SIMD(dst, src []uint8, lo, hi uint8) int {
	s := src
	o := asInt8(dst[:len(src)])
	span := hi - lo
	if simdHasAVX512 {
		loVec := archsimd.BroadcastUint8x64(lo)
		spanVec := archsimd.BroadcastUint8x64(span)
		for len(s) >= 64 {
			archsimd.LoadUint8x64(s).Sub(loVec).LessEqual(spanVec).ToInt8x64().Store(o)
			s = s[64:]
			o = o[64:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		loVec := archsimd.BroadcastUint8x32(lo)
		spanVec := archsimd.BroadcastUint8x32(span)
		for len(s) >= 32 {
			archsimd.LoadUint8x32(s).Sub(loVec).LessEqual(spanVec).ToInt8x32().Store(o)
			s = s[32:]
			o = o[32:]
		}

		return len(src) - len(s)
	}
	loVec := archsimd.BroadcastUint8x16(lo)
	spanVec := archsimd.BroadcastUint8x16(span)
	var zero archsimd.Uint8x16
	for len(s) >= 16 {
		archsimd.LoadUint8x16(s).Sub(loVec).SubSaturated(spanVec).Equal(zero).ToInt8x16().Store(o)
		s = s[16:]
		o = o[16:]
	}

	return len(src) - len(s)
}

func maskRangeUint16SIMD(dst []uint8, src []uint16, lo, hi uint16) int {
	s := src
	o := dst[:len(src)]
	span := hi - lo
	if simdHasAVX512 {
		loVec := archsimd.BroadcastUint16x32(lo)
		spanVec := archsimd.BroadcastUint16x32(span)
		oi := asInt8(o)
		for len(s) >= 32 {
			m := archsimd.LoadUint16x32(s).Sub(loVec).LessEqual(spanVec).ToBits()
			archsimd.Mask8x32FromBits(m).ToInt8x32().Store(oi)
			s = s[32:]
			oi = oi[32:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		loVec := archsimd.BroadcastUint16x16(lo)
		spanVec := archsimd.BroadcastUint16x16(span)
		pack := archsimd.LoadInt8x32Array(&packEven16x16)
		for len(s) >= 16 {
			m := archsimd.LoadUint16x16(s).Sub(loVec).LessEqual(spanVec).ToInt16x16().ToBits().ReshapeToUint8s().PermuteOrZeroGrouped(pack)
			lo64 := m.GetLo().ReshapeToUint64s()
			hi64 := m.GetHi().ReshapeToUint64s()
			lo64.InterleaveLo(hi64).ReshapeToUint8s().Store(o)
			s = s[16:]
			o = o[16:]
		}

		return len(src) - len(s)
	}
	loVec := archsimd.BroadcastUint16x8(lo)
	spanVec := archsimd.BroadcastUint16x8(span)
	pack := archsimd.LoadInt8x16Array(&packEven16x8)
	for len(s) >= 8 {
		m := archsimd.LoadUint16x8(s).Sub(loVec).LessEqual(spanVec).ToInt16x8().ToBits().ReshapeToUint8s().PermuteOrZero(pack)
		binary.LittleEndian.PutUint64(o, m.ReshapeToUint64s().GetElem(0))
		s = s[8:]
		o = o[8:]
	}

	return len(src) - len(s)
}

func maskRangeUint32SIMD(dst []uint8, src []uint32, lo, hi uint32) int {
	s := src
	o := dst[:len(src)]
	span := hi - lo
	if simdHasAVX512 {
		loVec := archsimd.BroadcastUint32x16(lo)
		spanVec := archsimd.BroadcastUint32x16(span)
		oi := asInt8(o)
		for len(s) >= 16 {
			m := archsimd.LoadUint32x16(s).Sub(loVec).LessEqual(spanVec).ToBits()
			archsimd.Mask8x16FromBits(m).ToInt8x16().Store(oi)
			s = s[16:]
			oi = oi[16:]
		}

		return len(src) - len(s)
	}
	if simdHasAVX2 {
		loVec := archsimd.BroadcastUint32x8(lo)
		spanVec := archsimd.BroadcastUint32x8(span)
		for len(s) >= 8 {
			b := archsimd.LoadUint32x8(s).Sub(loVec).LessEqual(spanVec).ToBits()
			binary.LittleEndian.PutUint64(o, spread[b])
			s = s[8:]
			o = o[8:]
		}

		return len(src) - len(s)
	}
	loVec := archsimd.BroadcastUint32x4(lo)
	spanVec := archsimd.BroadcastUint32x4(span)
	for len(s) >= 8 {
		b0 := archsimd.LoadUint32x4(s).Sub(loVec).LessEqual(spanVec).ToBits()
		b1 := archsimd.LoadUint32x4(s[4:]).Sub(loVec).LessEqual(spanVec).ToBits()
		binary.LittleEndian.PutUint64(o, spread[b0|b1<<4])
		s = s[8:]
		o = o[8:]
	}

	return len(src) - len(s)
}

func maskRangeInt64SIMD(dst []uint8, src []int64, lo, hi int64) int {
	u := asUint64(src)
	o := dst[:len(src)]
	span := uint64(hi) - uint64(lo)
	if simdHasAVX512 {
		loVec := archsimd.BroadcastUint64x8(uint64(lo))
		spanVec := archsimd.BroadcastUint64x8(span)
		oi := asInt8(o)
		for len(u) >= 16 {
			b0 := archsimd.LoadUint64x8(u).Sub(loVec).LessEqual(spanVec).ToBits()
			b1 := archsimd.LoadUint64x8(u[8:]).Sub(loVec).LessEqual(spanVec).ToBits()
			archsimd.Mask8x16FromBits(uint16(b0) | uint16(b1)<<8).ToInt8x16().Store(oi)
			u = u[16:]
			oi = oi[16:]
		}
		for len(u) >= 8 {
			b := archsimd.LoadUint64x8(u).Sub(loVec).LessEqual(spanVec).ToBits()
			binary.LittleEndian.PutUint64(o[len(src)-len(u):], spread[b])
			u = u[8:]
		}

		return len(src) - len(u)
	}
	if simdHasAVX2 {
		loVec := archsimd.BroadcastUint64x4(uint64(lo))
		spanVec := archsimd.BroadcastUint64x4(span)
		for len(u) >= 8 {
			b0 := archsimd.LoadUint64x4(u).Sub(loVec).LessEqual(spanVec).ToBits()
			b1 := archsimd.LoadUint64x4(u[4:]).Sub(loVec).LessEqual(spanVec).ToBits()
			binary.LittleEndian.PutUint64(o, spread[b0|b1<<4])
			u = u[8:]
			o = o[8:]
		}

		return len(src) - len(u)
	}
	loVec := archsimd.BroadcastUint64x2(uint64(lo))
	spanVec := archsimd.BroadcastUint64x2(span)
	for len(u) >= 8 {
		b0 := archsimd.LoadUint64x2(u).Sub(loVec).LessEqual(spanVec).ToBits()
		b1 := archsimd.LoadUint64x2(u[2:]).Sub(loVec).LessEqual(spanVec).ToBits()
		b2 := archsimd.LoadUint64x2(u[4:]).Sub(loVec).LessEqual(spanVec).ToBits()
		b3 := archsimd.LoadUint64x2(u[6:]).Sub(loVec).LessEqual(spanVec).ToBits()
		binary.LittleEndian.PutUint64(o, spread[b0|b1<<2|b2<<4|b3<<6])
		u = u[8:]
		o = o[8:]
	}

	return len(src) - len(u)
}

func maskIndexesSIMD(dst []uint32, mask []uint8) ([]uint32, int) {
	n := len(mask)
	base := unsafe.Pointer(unsafe.SliceData(mask))
	i := 0
	if simdHasAVX512 {
		var zero archsimd.Uint8x64
		for ; i+64 <= n; i += 64 {
			m := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(base, i))).NotEqual(zero).ToBits()
			if m == 0 {
				continue
			}
			if cap(dst)-len(dst) < 64 {
				dst = slices.Grow(dst, 64)
			}
			out := dst[len(dst) : len(dst)+64]
			k := 0
			for m != 0 {
				out[k] = uint32(i + bits.TrailingZeros64(m))
				k++
				m &= m - 1
			}
			dst = dst[:len(dst)+k]
		}
	}
	if simdHasAVX2 {
		var zero archsimd.Uint8x32
		for ; i+64 <= n; i += 64 {
			p := unsafe.Add(base, i)
			m0 := ^archsimd.LoadUint8x32Array((*[32]uint8)(p)).Equal(zero).ToBits()
			m1 := ^archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p, 32))).Equal(zero).ToBits()
			m := uint64(m0) | uint64(m1)<<32
			if m == 0 {
				continue
			}
			if cap(dst)-len(dst) < 64 {
				dst = slices.Grow(dst, 64)
			}
			out := dst[len(dst) : len(dst)+64]
			k := 0
			for m != 0 {
				out[k] = uint32(i + bits.TrailingZeros64(m))
				k++
				m &= m - 1
			}
			dst = dst[:len(dst)+k]
		}
		for ; i+32 <= n; i += 32 {
			m := uint64(^archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(base, i))).Equal(zero).ToBits())
			if m == 0 {
				continue
			}
			if cap(dst)-len(dst) < 32 {
				dst = slices.Grow(dst, 32)
			}
			out := dst[len(dst) : len(dst)+32]
			k := 0
			for m != 0 {
				out[k] = uint32(i + bits.TrailingZeros64(m))
				k++
				m &= m - 1
			}
			dst = dst[:len(dst)+k]
		}
	}
	var zero16 archsimd.Uint8x16
	for ; i+16 <= n; i += 16 {
		m := uint64(^archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i))).Equal(zero16).ToBits())
		if m == 0 {
			continue
		}
		if cap(dst)-len(dst) < 16 {
			dst = slices.Grow(dst, 16)
		}
		out := dst[len(dst) : len(dst)+16]
		k := 0
		for m != 0 {
			out[k] = uint32(i + bits.TrailingZeros64(m))
			k++
			m &= m - 1
		}
		dst = dst[:len(dst)+k]
	}

	return dst, i
}

func dup16x2(src []uint8) [32]uint8 {
	var a [32]uint8
	copy(a[0:16], src)
	copy(a[16:32], a[0:16])

	return a
}

func dup16x4(src []uint8) [64]uint8 {
	var a [64]uint8
	copy(a[0:16], src)
	copy(a[16:32], a[0:16])
	copy(a[32:48], a[0:16])
	copy(a[48:64], a[0:16])

	return a
}

func maskLookup8SIMD(dst, codes, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	if len(table) <= 16 {
		if simdHasAVX512 {
			t64 := dup16x4(table)
			tbl := archsimd.LoadUint8x64Array(&t64)
			si := asInt8(s)
			for len(si) >= 64 {
				tbl.PermuteOrZeroGrouped(archsimd.LoadInt8x64(si)).Store(d)
				si = si[64:]
				d = d[64:]
			}

			return n - len(si)
		}
		if simdHasAVX2 {
			t32 := dup16x2(table)
			tbl := archsimd.LoadUint8x32Array(&t32)
			si := asInt8(s)
			for len(si) >= 64 {
				v0 := tbl.PermuteOrZeroGrouped(archsimd.LoadInt8x32(si))
				v1 := tbl.PermuteOrZeroGrouped(archsimd.LoadInt8x32(si[32:]))
				v0.Store(d)
				v1.Store(d[32:])
				si = si[64:]
				d = d[64:]
			}
			for len(si) >= 32 {
				tbl.PermuteOrZeroGrouped(archsimd.LoadInt8x32(si)).Store(d)
				si = si[32:]
				d = d[32:]
			}

			return n - len(si)
		}
		var t16 [16]uint8
		copy(t16[:], table)
		tbl := archsimd.LoadUint8x16Array(&t16)
		si := asInt8(s)
		for len(si) >= 16 {
			tbl.PermuteOrZero(archsimd.LoadInt8x16(si)).Store(d)
			si = si[16:]
			d = d[16:]
		}

		return n - len(si)
	}
	if simdHasAVX512VBMI {
		var t64 [64]uint8
		copy(t64[:], table)
		tbl := archsimd.LoadUint8x64Array(&t64)
		for len(s) >= 64 {
			tbl.Permute(archsimd.LoadUint8x64(s)).Store(d)
			s = s[64:]
			d = d[64:]
		}

		return n - len(s)
	}
	if simdHasAVX2 {
		// For c in [0, 63] and bank k in {0x00, 0x10, 0x20, 0x30}, (c^k)+0x70
		// has bit 7 clear iff c belongs to bank k, with low 4 bits equal to c&15;
		// all other banks set bit 7 so VPSHUFB outputs zero.
		b70 := archsimd.BroadcastUint8x32(0x70)
		b10 := archsimd.BroadcastUint8x32(0x10)
		t0a := dup16x2(table[:16])
		t1a := dup16x2(table[16:min(32, len(table))])
		v0 := archsimd.LoadUint8x32Array(&t0a)
		v1 := archsimd.LoadUint8x32Array(&t1a)
		if len(table) <= 32 {
			for len(s) >= 32 {
				c := archsimd.LoadUint8x32(s)
				r := v0.PermuteOrZeroGrouped(c.Add(b70).BitsToInt8()).
					Or(v1.PermuteOrZeroGrouped(c.Xor(b10).Add(b70).BitsToInt8()))
				r.Store(d)
				s = s[32:]
				d = d[32:]
			}

			return n - len(s)
		}
		b20 := archsimd.BroadcastUint8x32(0x20)
		b30 := archsimd.BroadcastUint8x32(0x30)
		t2a := dup16x2(table[32:min(48, len(table))])
		v2 := archsimd.LoadUint8x32Array(&t2a)
		var t3a [32]uint8
		if len(table) > 48 {
			t3a = dup16x2(table[48:])
		}
		v3 := archsimd.LoadUint8x32Array(&t3a)
		for len(s) >= 32 {
			c := archsimd.LoadUint8x32(s)
			r := v0.PermuteOrZeroGrouped(c.Add(b70).BitsToInt8()).
				Or(v1.PermuteOrZeroGrouped(c.Xor(b10).Add(b70).BitsToInt8())).
				Or(v2.PermuteOrZeroGrouped(c.Xor(b20).Add(b70).BitsToInt8())).
				Or(v3.PermuteOrZeroGrouped(c.Xor(b30).Add(b70).BitsToInt8()))
			r.Store(d)
			s = s[32:]
			d = d[32:]
		}

		return n - len(s)
	}

	return 0
}

func loadNarrow32To8x16AVX2(s []uint32, pack archsimd.Int8x32) archsimd.Uint8x16 {
	m0 := archsimd.LoadUint32x8(s).ReshapeToUint8s().PermuteOrZeroGrouped(pack)
	m1 := archsimd.LoadUint32x8(s[8:]).ReshapeToUint8s().PermuteOrZeroGrouped(pack)
	p0 := m0.GetLo().ReshapeToUint32s().InterleaveLo(m0.GetHi().ReshapeToUint32s()).ReshapeToUint64s()
	p1 := m1.GetLo().ReshapeToUint32s().InterleaveLo(m1.GetHi().ReshapeToUint32s()).ReshapeToUint64s()

	return p0.InterleaveLo(p1).ReshapeToUint8s()
}

func loadNarrow32To8x32AVX2(s []uint32, pack archsimd.Int8x32) archsimd.Uint8x32 {
	var v archsimd.Uint8x32
	v = v.SetLo(loadNarrow32To8x16AVX2(s, pack))
	v = v.SetHi(loadNarrow32To8x16AVX2(s[16:], pack))

	return v
}

func loadNarrow32To8x64AVX512(s []uint32) archsimd.Uint8x64 {
	var lo, hi archsimd.Uint8x32
	lo = lo.SetLo(archsimd.LoadUint32x16(s).TruncToUint8())
	lo = lo.SetHi(archsimd.LoadUint32x16(s[16:]).TruncToUint8())
	hi = hi.SetLo(archsimd.LoadUint32x16(s[32:]).TruncToUint8())
	hi = hi.SetHi(archsimd.LoadUint32x16(s[48:]).TruncToUint8())
	var v archsimd.Uint8x64
	v = v.SetLo(lo)
	v = v.SetHi(hi)

	return v
}

func maskLookup32SIMD(dst []uint8, codes []uint32, table []uint8) int {
	if len(table) <= 16 {
		if simdHasAVX512 {
			return maskLookup32AVX512Small(dst, codes, table)
		}
		if simdHasAVX2 {
			return maskLookup32AVX2Small(dst, codes, table)
		}

		return 0
	}
	if simdHasAVX512VBMI {
		return maskLookup32AVX512VBMI(dst, codes, table)
	}
	if simdHasAVX2 {
		return maskLookup32AVX2Wide(dst, codes, table)
	}

	return 0
}

// Keep ISA-specific kernels out of maskLookup32SIMD so Go's SSA cannot hoist
// zero-initialized ZMM/YMM temporaries above the runtime CPU feature guards.
//
//go:noinline
func maskLookup32AVX512Small(dst []uint8, codes []uint32, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	t64 := dup16x4(table)
	tbl := archsimd.LoadUint8x64Array(&t64)
	for len(s) >= 64 {
		tbl.PermuteOrZeroGrouped(loadNarrow32To8x64AVX512(s).BitsToInt8()).Store(d)
		s = s[64:]
		d = d[64:]
	}
	var t16 [16]uint8
	copy(t16[:], table)
	tbl16 := archsimd.LoadUint8x16Array(&t16)
	for len(s) >= 16 {
		tbl16.PermuteOrZero(archsimd.LoadUint32x16(s).TruncToUint8().BitsToInt8()).Store(d)
		s = s[16:]
		d = d[16:]
	}

	return n - len(s)
}

//go:noinline
func maskLookup32AVX512VBMI(dst []uint8, codes []uint32, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	var t64 [64]uint8
	copy(t64[:], table)
	tbl := archsimd.LoadUint8x64Array(&t64)
	for len(s) >= 64 {
		tbl.Permute(loadNarrow32To8x64AVX512(s)).Store(d)
		s = s[64:]
		d = d[64:]
	}

	return n - len(s)
}

//go:noinline
func maskLookup32AVX2Small(dst []uint8, codes []uint32, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	t32 := dup16x2(table)
	tbl := archsimd.LoadUint8x32Array(&t32)
	pack := archsimd.LoadInt8x32Array(&packByte32x8)
	for len(s) >= 32 {
		tbl.PermuteOrZeroGrouped(loadNarrow32To8x32AVX2(s, pack).BitsToInt8()).Store(d)
		s = s[32:]
		d = d[32:]
	}

	return n - len(s)
}

//go:noinline
func maskLookup32AVX2Wide(dst []uint8, codes []uint32, table []uint8) int {
	n := len(codes)
	s := codes
	d := dst[:n]
	b70 := archsimd.BroadcastUint8x32(0x70)
	b10 := archsimd.BroadcastUint8x32(0x10)
	t0a := dup16x2(table[:16])
	t1a := dup16x2(table[16:min(32, len(table))])
	v0 := archsimd.LoadUint8x32Array(&t0a)
	v1 := archsimd.LoadUint8x32Array(&t1a)
	pack := archsimd.LoadInt8x32Array(&packByte32x8)
	if len(table) <= 32 {
		for len(s) >= 32 {
			c := loadNarrow32To8x32AVX2(s, pack)
			r := v0.PermuteOrZeroGrouped(c.Add(b70).BitsToInt8()).
				Or(v1.PermuteOrZeroGrouped(c.Xor(b10).Add(b70).BitsToInt8()))
			r.Store(d)
			s = s[32:]
			d = d[32:]
		}

		return n - len(s)
	}
	b20 := archsimd.BroadcastUint8x32(0x20)
	b30 := archsimd.BroadcastUint8x32(0x30)
	t2a := dup16x2(table[32:min(48, len(table))])
	v2 := archsimd.LoadUint8x32Array(&t2a)
	var t3a [32]uint8
	if len(table) > 48 {
		t3a = dup16x2(table[48:])
	}
	v3 := archsimd.LoadUint8x32Array(&t3a)
	for len(s) >= 32 {
		c := loadNarrow32To8x32AVX2(s, pack)
		r := v0.PermuteOrZeroGrouped(c.Add(b70).BitsToInt8()).
			Or(v1.PermuteOrZeroGrouped(c.Xor(b10).Add(b70).BitsToInt8())).
			Or(v2.PermuteOrZeroGrouped(c.Xor(b20).Add(b70).BitsToInt8())).
			Or(v3.PermuteOrZeroGrouped(c.Xor(b30).Add(b70).BitsToInt8()))
		r.Store(d)
		s = s[32:]
		d = d[32:]
	}

	return n - len(s)
}

func minInt64SIMD(src []int64) (int64, int) {
	if simdHasAVX512 && len(src) >= 32 {
		lo0 := archsimd.LoadInt64x8(src)
		lo1 := archsimd.LoadInt64x8(src[8:])
		lo2 := archsimd.LoadInt64x8(src[16:])
		lo3 := archsimd.LoadInt64x8(src[24:])
		s := src[32:]
		for len(s) >= 32 {
			lo0 = lo0.Min(archsimd.LoadInt64x8(s))
			lo1 = lo1.Min(archsimd.LoadInt64x8(s[8:]))
			lo2 = lo2.Min(archsimd.LoadInt64x8(s[16:]))
			lo3 = lo3.Min(archsimd.LoadInt64x8(s[24:]))
			s = s[32:]
		}
		lo0 = lo0.Min(lo1).Min(lo2.Min(lo3))
		for len(s) >= 8 {
			lo0 = lo0.Min(archsimd.LoadInt64x8(s))
			s = s[8:]
		}
		var lanes [8]int64
		lo0.StoreArray(&lanes)
		lo := lanes[0]
		for _, v := range lanes[1:] {
			if v < lo {
				lo = v
			}
		}

		return lo, len(src) - len(s)
	}

	return minInt64Portable(src)
}

func maxInt64SIMD(src []int64) (int64, int) {
	if simdHasAVX512 && len(src) >= 32 {
		hi0 := archsimd.LoadInt64x8(src)
		hi1 := archsimd.LoadInt64x8(src[8:])
		hi2 := archsimd.LoadInt64x8(src[16:])
		hi3 := archsimd.LoadInt64x8(src[24:])
		s := src[32:]
		for len(s) >= 32 {
			hi0 = hi0.Max(archsimd.LoadInt64x8(s))
			hi1 = hi1.Max(archsimd.LoadInt64x8(s[8:]))
			hi2 = hi2.Max(archsimd.LoadInt64x8(s[16:]))
			hi3 = hi3.Max(archsimd.LoadInt64x8(s[24:]))
			s = s[32:]
		}
		hi0 = hi0.Max(hi1).Max(hi2.Max(hi3))
		for len(s) >= 8 {
			hi0 = hi0.Max(archsimd.LoadInt64x8(s))
			s = s[8:]
		}
		var lanes [8]int64
		hi0.StoreArray(&lanes)
		hi := lanes[0]
		for _, v := range lanes[1:] {
			if v > hi {
				hi = v
			}
		}

		return hi, len(src) - len(s)
	}

	return maxInt64Portable(src)
}

func minMaxInt64SIMD(src []int64) (int64, int64, int) {
	if simdHasAVX512 && len(src) >= 32 {
		lo0 := archsimd.LoadInt64x8(src)
		lo1 := archsimd.LoadInt64x8(src[8:])
		lo2 := archsimd.LoadInt64x8(src[16:])
		lo3 := archsimd.LoadInt64x8(src[24:])
		hi0, hi1, hi2, hi3 := lo0, lo1, lo2, lo3
		s := src[32:]
		for len(s) >= 32 {
			v0 := archsimd.LoadInt64x8(s)
			v1 := archsimd.LoadInt64x8(s[8:])
			v2 := archsimd.LoadInt64x8(s[16:])
			v3 := archsimd.LoadInt64x8(s[24:])
			lo0, hi0 = lo0.Min(v0), hi0.Max(v0)
			lo1, hi1 = lo1.Min(v1), hi1.Max(v1)
			lo2, hi2 = lo2.Min(v2), hi2.Max(v2)
			lo3, hi3 = lo3.Min(v3), hi3.Max(v3)
			s = s[32:]
		}
		lo0 = lo0.Min(lo1).Min(lo2.Min(lo3))
		hi0 = hi0.Max(hi1).Max(hi2.Max(hi3))
		for len(s) >= 8 {
			v := archsimd.LoadInt64x8(s)
			lo0, hi0 = lo0.Min(v), hi0.Max(v)
			s = s[8:]
		}
		var loLanes, hiLanes [8]int64
		lo0.StoreArray(&loLanes)
		hi0.StoreArray(&hiLanes)
		lo, hi := loLanes[0], hiLanes[0]
		for i := 1; i < 8; i++ {
			if loLanes[i] < lo {
				lo = loLanes[i]
			}
			if hiLanes[i] > hi {
				hi = hiLanes[i]
			}
		}

		return lo, hi, len(src) - len(s)
	}

	return minMaxInt64Portable(src)
}

// minMaxFloat64SIMD uses x86 VMINPD/VMAXPD while tracking NaN via self-equality
// and resolving signed-zero tiebreaks when a boundary is zero, matching Go's
// built-in min/max semantics exactly.
func minMaxFloat64SIMD(src []float64) (lo, hi float64, consumed int) {
	var probe simd.Float64s
	width := probe.Len()
	w4 := 4 * width
	if len(src) < w4 {
		return 0, 0, 0
	}
	w2 := 2 * width
	w3 := 3 * width
	lo0 := simd.LoadFloat64s(src)
	lo1 := simd.LoadFloat64s(src[width:])
	lo2 := simd.LoadFloat64s(src[w2:])
	lo3 := simd.LoadFloat64s(src[w3:])
	hi0, hi1, hi2, hi3 := lo0, lo1, lo2, lo3
	ok0 := lo0.Equal(lo0)
	ok1 := lo1.Equal(lo1)
	ok2 := lo2.Equal(lo2)
	ok3 := lo3.Equal(lo3)
	s := src[w4:]
	for len(s) >= w4 {
		v0 := simd.LoadFloat64s(s)
		v1 := simd.LoadFloat64s(s[width:])
		v2 := simd.LoadFloat64s(s[w2:])
		v3 := simd.LoadFloat64s(s[w3:])
		lo0, hi0, ok0 = lo0.Min(v0), hi0.Max(v0), ok0.And(v0.Equal(v0))
		lo1, hi1, ok1 = lo1.Min(v1), hi1.Max(v1), ok1.And(v1.Equal(v1))
		lo2, hi2, ok2 = lo2.Min(v2), hi2.Max(v2), ok2.And(v2.Equal(v2))
		lo3, hi3, ok3 = lo3.Min(v3), hi3.Max(v3), ok3.And(v3.Equal(v3))
		s = s[w4:]
	}
	lo0 = lo0.Min(lo1).Min(lo2.Min(lo3))
	hi0 = hi0.Max(hi1).Max(hi2.Max(hi3))
	ok0 = ok0.And(ok1).And(ok2.And(ok3))
	for len(s) >= width {
		v := simd.LoadFloat64s(s)
		lo0, hi0, ok0 = lo0.Min(v), hi0.Max(v), ok0.And(v.Equal(v))
		s = s[width:]
	}
	consumed = len(src) - len(s)
	var okLanes [8]int64
	ok0.ToInt64s().Store(okLanes[:])
	for _, lane := range okLanes[:width] {
		if lane == 0 {
			return math.NaN(), math.NaN(), consumed
		}
	}
	var loLanes, hiLanes [8]float64
	lo0.Store(loLanes[:])
	hi0.Store(hiLanes[:])
	lo, hi = loLanes[0], hiLanes[0]
	for i := 1; i < width; i++ {
		lo = min(lo, loLanes[i])
		hi = max(hi, hiLanes[i])
	}
	// VMINPD/VMAXPD return their second operand on -0.0 vs +0.0 ties; when a
	// bound is zero, verify exact signed zero across the consumed prefix.
	if lo == 0 || hi == 0 {
		hasNegZero, hasPosZero := false, false
		for _, v := range src[:consumed] {
			if v == 0 {
				if math.Signbit(v) {
					hasNegZero = true
				} else {
					hasPosZero = true
				}
			}
		}
		if lo == 0 && hasNegZero {
			lo = math.Copysign(0, -1)
		}
		if hi == 0 && hasPosZero {
			hi = 0
		}
	}

	return lo, hi, consumed
}

func isASCIISIMD(src []byte) (int, bool) {
	if simdHasAVX512 && len(src) >= 64 {
		return isASCIIAVX512(src)
	}
	if simdHasAVX2 && len(src) >= 32 {
		return isASCIIAVX2(src)
	}

	return isASCIIAVX128(src)
}

//go:noinline
func isASCIIAVX512(src []byte) (int, bool) {
	n := len(src)
	base := unsafe.Pointer(unsafe.SliceData(src))
	var zero archsimd.Int8x64
	i := 0
	for ; i+256 <= n; i += 256 {
		p := unsafe.Add(base, i)
		v0 := archsimd.LoadUint8x64Array((*[64]uint8)(p))
		v1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(p, 64)))
		v2 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(p, 128)))
		v3 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(p, 192)))
		if v0.Or(v1).Or(v2.Or(v3)).BitsToInt8().Less(zero).ToBits() != 0 {
			return i, false
		}
	}
	for ; i+64 <= n; i += 64 {
		if archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(base, i))).BitsToInt8().Less(zero).ToBits() != 0 {
			return i, false
		}
	}

	return i, true
}

//go:noinline
func isASCIIAVX2(src []byte) (int, bool) {
	n := len(src)
	base := unsafe.Pointer(unsafe.SliceData(src))
	v80 := archsimd.BroadcastUint8x32(0x80)
	i := 0
	for ; i+128 <= n; i += 128 {
		p := unsafe.Add(base, i)
		v0 := archsimd.LoadUint8x32Array((*[32]uint8)(p))
		v1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p, 32)))
		v2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p, 64)))
		v3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p, 96)))
		if !v0.Or(v1).Or(v2.Or(v3)).And(v80).IsZero() {
			return i, false
		}
	}
	for ; i+32 <= n; i += 32 {
		if !archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(base, i))).And(v80).IsZero() {
			return i, false
		}
	}

	return i, true
}

//go:noinline
func isASCIIAVX128(src []byte) (int, bool) {
	n := len(src)
	base := unsafe.Pointer(unsafe.SliceData(src))
	v80 := archsimd.BroadcastUint8x16(0x80)
	i := 0
	for ; i+64 <= n; i += 64 {
		p := unsafe.Add(base, i)
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(p))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 16)))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 32)))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 48)))
		if !v0.Or(v1).Or(v2.Or(v3)).And(v80).IsZero() {
			return i, false
		}
	}
	for ; i+16 <= n; i += 16 {
		if !archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i))).And(v80).IsZero() {
			return i, false
		}
	}

	return i, true
}

func caseFoldASCIISIMD(dst, src []byte, lo byte) (int, bool) {
	if simdHasAVX512 && len(src) >= 64 {
		return caseFoldASCIIAVX512(dst, src, lo)
	}
	if simdHasAVX2 && len(src) >= 32 {
		return caseFoldASCIIAVX2(dst, src, lo)
	}

	return caseFoldASCIIAVX128(dst, src, lo)
}

//go:noinline
func caseFoldASCIIAVX512(dst, src []byte, lo byte) (int, bool) {
	n := len(src)
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	dBase := unsafe.Pointer(unsafe.SliceData(dst))
	vLo := archsimd.BroadcastUint8x64(lo)
	v25 := archsimd.BroadcastUint8x64(25)
	v20 := archsimd.BroadcastUint8x64(0x20)
	var zero archsimd.Int8x64
	i := 0
	for ; i+128 <= n; i += 128 {
		sp := unsafe.Add(sBase, i)
		v0 := archsimd.LoadUint8x64Array((*[64]uint8)(sp))
		v1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(sp, 64)))
		if v0.Or(v1).BitsToInt8().Less(zero).ToBits() != 0 {
			return i, false
		}
		m0 := v0.Sub(vLo).LessEqual(v25)
		m1 := v1.Sub(vLo).LessEqual(v25)
		dp := unsafe.Add(dBase, i)
		v0.Xor(v20.Masked(m0)).StoreArray((*[64]uint8)(dp))
		v1.Xor(v20.Masked(m1)).StoreArray((*[64]uint8)(unsafe.Add(dp, 64)))
	}
	for ; i+64 <= n; i += 64 {
		v := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(sBase, i)))
		if v.BitsToInt8().Less(zero).ToBits() != 0 {
			return i, false
		}
		m := v.Sub(vLo).LessEqual(v25)
		v.Xor(v20.Masked(m)).StoreArray((*[64]uint8)(unsafe.Add(dBase, i)))
	}

	return i, true
}

//go:noinline
func caseFoldASCIIAVX2(dst, src []byte, lo byte) (int, bool) {
	n := len(src)
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	dBase := unsafe.Pointer(unsafe.SliceData(dst))
	vBias := archsimd.BroadcastUint8x32(lo + 128)
	vLimit := archsimd.BroadcastInt8x32(-128 + 26)
	v20 := archsimd.BroadcastUint8x32(0x20)
	v80 := archsimd.BroadcastUint8x32(0x80)
	i := 0
	for ; i+128 <= n; i += 128 {
		sp := unsafe.Add(sBase, i)
		v0 := archsimd.LoadUint8x32Array((*[32]uint8)(sp))
		v1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(sp, 32)))
		v2 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(sp, 64)))
		v3 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(sp, 96)))
		if !v0.Or(v1).Or(v2.Or(v3)).And(v80).IsZero() {
			return i, false
		}
		m0 := v0.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x32().ToBits()
		m1 := v1.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x32().ToBits()
		m2 := v2.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x32().ToBits()
		m3 := v3.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x32().ToBits()
		dp := unsafe.Add(dBase, i)
		v0.Xor(m0.And(v20)).StoreArray((*[32]uint8)(dp))
		v1.Xor(m1.And(v20)).StoreArray((*[32]uint8)(unsafe.Add(dp, 32)))
		v2.Xor(m2.And(v20)).StoreArray((*[32]uint8)(unsafe.Add(dp, 64)))
		v3.Xor(m3.And(v20)).StoreArray((*[32]uint8)(unsafe.Add(dp, 96)))
	}
	for ; i+32 <= n; i += 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(sBase, i)))
		if !v.And(v80).IsZero() {
			return i, false
		}
		m := v.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x32().ToBits()
		v.Xor(m.And(v20)).StoreArray((*[32]uint8)(unsafe.Add(dBase, i)))
	}

	return i, true
}

//go:noinline
func caseFoldASCIIAVX128(dst, src []byte, lo byte) (int, bool) {
	n := len(src)
	sBase := unsafe.Pointer(unsafe.SliceData(src))
	dBase := unsafe.Pointer(unsafe.SliceData(dst))
	vBias := archsimd.BroadcastUint8x16(lo + 128)
	vLimit := archsimd.BroadcastInt8x16(-128 + 26)
	v20 := archsimd.BroadcastUint8x16(0x20)
	v80 := archsimd.BroadcastUint8x16(0x80)
	i := 0
	for ; i+64 <= n; i += 64 {
		sp := unsafe.Add(sBase, i)
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(sp))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sp, 16)))
		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sp, 32)))
		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sp, 48)))
		if !v0.Or(v1).Or(v2.Or(v3)).And(v80).IsZero() {
			return i, false
		}
		m0 := v0.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x16().ToBits()
		m1 := v1.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x16().ToBits()
		m2 := v2.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x16().ToBits()
		m3 := v3.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x16().ToBits()
		dp := unsafe.Add(dBase, i)
		v0.Xor(m0.And(v20)).StoreArray((*[16]uint8)(dp))
		v1.Xor(m1.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dp, 16)))
		v2.Xor(m2.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dp, 32)))
		v3.Xor(m3.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dp, 48)))
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(sBase, i)))
		if !v.And(v80).IsZero() {
			return i, false
		}
		m := v.Sub(vBias).BitsToInt8().Less(vLimit).ToInt8x16().ToBits()
		v.Xor(m.And(v20)).StoreArray((*[16]uint8)(unsafe.Add(dBase, i)))
	}

	return i, true
}

func combineCodes8SIMD(dst, codes0, codes1 []uint8, stride uint8) int {
	n := len(codes0)
	if stride <= 3 {
		if simdHasAVX512 && n >= 64 {
			return combineCodes8SmallStrideAVX512(dst, codes0, codes1, stride)
		}
		if simdHasAVX2 && n >= 32 {
			return combineCodes8SmallStrideAVX2(dst, codes0, codes1, stride)
		}

		return 0
	}
	// stride >= 4 implies codes0[i] <= 255/stride <= 63, so a 64-byte table
	// (or two 16-byte nibble tables on AVX2) covers every valid code0.
	if simdHasAVX512VBMI && n >= 64 {
		return combineCodes8AVX512VBMI(dst, codes0, codes1, stride)
	}
	if simdHasAVX2 && n >= 32 {
		return combineCodes8AVX2(dst, codes0, codes1, stride)
	}

	return 0
}

//go:noinline
func combineCodes8SmallStrideAVX512(dst, codes0, codes1 []uint8, stride uint8) int {
	n := len(codes0)
	b0 := unsafe.Pointer(unsafe.SliceData(codes0))
	b1 := unsafe.Pointer(unsafe.SliceData(codes1))
	bd := unsafe.Pointer(unsafe.SliceData(dst))
	i := 0
	switch stride {
	case 0:
		for ; i+64 <= n; i += 64 {
			archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b1, i))).StoreArray((*[64]uint8)(unsafe.Add(bd, i)))
		}
	case 1:
		for ; i+64 <= n; i += 64 {
			c0 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b1, i)))
			c0.Add(c1).StoreArray((*[64]uint8)(unsafe.Add(bd, i)))
		}
	case 2:
		for ; i+64 <= n; i += 64 {
			c0 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b1, i)))
			c0.Add(c0).Add(c1).StoreArray((*[64]uint8)(unsafe.Add(bd, i)))
		}
	case 3:
		for ; i+64 <= n; i += 64 {
			c0 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b1, i)))
			c0.Add(c0).Add(c0).Add(c1).StoreArray((*[64]uint8)(unsafe.Add(bd, i)))
		}
	}

	return i
}

//go:noinline
func combineCodes8SmallStrideAVX2(dst, codes0, codes1 []uint8, stride uint8) int {
	n := len(codes0)
	b0 := unsafe.Pointer(unsafe.SliceData(codes0))
	b1 := unsafe.Pointer(unsafe.SliceData(codes1))
	bd := unsafe.Pointer(unsafe.SliceData(dst))
	i := 0
	switch stride {
	case 0:
		for ; i+32 <= n; i += 32 {
			archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b1, i))).StoreArray((*[32]uint8)(unsafe.Add(bd, i)))
		}
	case 1:
		for ; i+32 <= n; i += 32 {
			c0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b1, i)))
			c0.Add(c1).StoreArray((*[32]uint8)(unsafe.Add(bd, i)))
		}
	case 2:
		for ; i+32 <= n; i += 32 {
			c0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b1, i)))
			c0.Add(c0).Add(c1).StoreArray((*[32]uint8)(unsafe.Add(bd, i)))
		}
	case 3:
		for ; i+32 <= n; i += 32 {
			c0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b1, i)))
			c0.Add(c0).Add(c0).Add(c1).StoreArray((*[32]uint8)(unsafe.Add(bd, i)))
		}
	}

	return i
}

//go:noinline
func combineCodes8AVX512VBMI(dst, codes0, codes1 []uint8, stride uint8) int {
	n := len(codes0)
	var t [64]uint8
	for k := range t {
		t[k] = uint8(k) * stride
	}
	tbl := archsimd.LoadUint8x64Array(&t)
	b0 := unsafe.Pointer(unsafe.SliceData(codes0))
	b1 := unsafe.Pointer(unsafe.SliceData(codes1))
	bd := unsafe.Pointer(unsafe.SliceData(dst))
	i := 0
	for ; i+128 <= n; i += 128 {
		p0 := unsafe.Add(b0, i)
		p1 := unsafe.Add(b1, i)
		pd := unsafe.Add(bd, i)
		r0 := tbl.Permute(archsimd.LoadUint8x64Array((*[64]uint8)(p0))).Add(archsimd.LoadUint8x64Array((*[64]uint8)(p1)))
		r1 := tbl.Permute(archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(p0, 64)))).Add(archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(p1, 64))))
		r0.StoreArray((*[64]uint8)(pd))
		r1.StoreArray((*[64]uint8)(unsafe.Add(pd, 64)))
	}
	for ; i+64 <= n; i += 64 {
		c0 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b0, i)))
		c1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(b1, i)))
		tbl.Permute(c0).Add(c1).StoreArray((*[64]uint8)(unsafe.Add(bd, i)))
	}

	return i
}

//go:noinline
func combineCodes8AVX2(dst, codes0, codes1 []uint8, stride uint8) int {
	n := len(codes0)
	b0 := unsafe.Pointer(unsafe.SliceData(codes0))
	b1 := unsafe.Pointer(unsafe.SliceData(codes1))
	bd := unsafe.Pointer(unsafe.SliceData(dst))
	var loRaw [16]uint8
	for k := range loRaw {
		loRaw[k] = uint8(k) * stride
	}
	loDup := dup16x2(loRaw[:])
	loTbl := archsimd.LoadUint8x32Array(&loDup)
	i := 0
	if stride >= 16 {
		for ; i+64 <= n; i += 64 {
			p0 := unsafe.Add(b0, i)
			p1 := unsafe.Add(b1, i)
			pd := unsafe.Add(bd, i)
			r0 := loTbl.PermuteOrZeroGrouped(archsimd.LoadUint8x32Array((*[32]uint8)(p0)).BitsToInt8()).Add(archsimd.LoadUint8x32Array((*[32]uint8)(p1)))
			r1 := loTbl.PermuteOrZeroGrouped(archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p0, 32))).BitsToInt8()).Add(archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p1, 32))))
			r0.StoreArray((*[32]uint8)(pd))
			r1.StoreArray((*[32]uint8)(unsafe.Add(pd, 32)))
		}
		for ; i+32 <= n; i += 32 {
			c0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b0, i)))
			c1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b1, i)))
			loTbl.PermuteOrZeroGrouped(c0.BitsToInt8()).Add(c1).StoreArray((*[32]uint8)(unsafe.Add(bd, i)))
		}

		return i
	}
	var hiRaw [16]uint8
	for k := 0; k < 4; k++ {
		hiRaw[k] = uint8(k*16) * stride
	}
	hiDup := dup16x2(hiRaw[:])
	hiTbl := archsimd.LoadUint8x32Array(&hiDup)
	mask0F := archsimd.BroadcastUint8x32(0x0F)
	mask03 := archsimd.BroadcastUint8x32(0x03)
	for ; i+32 <= n; i += 32 {
		c0 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b0, i)))
		c1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(b1, i)))
		lo := loTbl.PermuteOrZeroGrouped(c0.And(mask0F).BitsToInt8())
		hiIdx := c0.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask03)
		hi := hiTbl.PermuteOrZeroGrouped(hiIdx.BitsToInt8())
		lo.Add(hi).Add(c1).StoreArray((*[32]uint8)(unsafe.Add(bd, i)))
	}

	return i
}
