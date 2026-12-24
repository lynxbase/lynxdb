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
