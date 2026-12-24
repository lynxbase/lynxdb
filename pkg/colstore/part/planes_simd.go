//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package part

import (
	"simd"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func orConstWide(dst []int64, mask uint64) int {
	if !vec.SIMD || len(dst) < 8 {
		return 0
	}
	n := orConstSIMD(dst, mask)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func orConstSIMD(dst []int64, mask uint64) int {
	mv := simd.BroadcastUint64s(mask)
	width := mv.Len()
	w4 := 4 * width
	w2 := 2 * width
	w3 := 3 * width
	o := asUint64s(dst)
	s := o
	for len(s) >= w4 {
		v0 := simd.LoadUint64s(s).Or(mv)
		v1 := simd.LoadUint64s(s[width:]).Or(mv)
		v2 := simd.LoadUint64s(s[w2:]).Or(mv)
		v3 := simd.LoadUint64s(s[w3:]).Or(mv)
		v0.Store(s)
		v1.Store(s[width:])
		v2.Store(s[w2:])
		v3.Store(s[w3:])
		s = s[w4:]
	}
	for len(s) >= width {
		simd.LoadUint64s(s).Or(mv).Store(s)
		s = s[width:]
	}

	return len(o) - len(s)
}

func orPlaneBytesWide(dst []int64, plane []byte, shift uint) int {
	if !vec.SIMD || len(dst) < 16 {
		return 0
	}
	n := orPlaneBytesSIMD(dst, plane, shift)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func finishPlanesWide(dst []int64, base, factor uint64, center int64) int {
	if !vec.SIMD || len(dst) < 8 {
		return 0
	}
	n := finishPlanesSIMD(dst, base, factor, center)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func finishPlanesSIMD(dst []int64, base, factor uint64, center int64) int {
	one := simd.BroadcastUint64s(1)
	var zero simd.Uint64s
	width := one.Len()
	w4 := 4 * width
	w2 := 2 * width
	w3 := 3 * width
	o := asUint64s(dst)
	if factor == 1 {
		offset := simd.BroadcastUint64s(base + uint64(center))
		s := o
		for len(s) >= w4 {
			x0 := simd.LoadUint64s(s)
			x1 := simd.LoadUint64s(s[width:])
			x2 := simd.LoadUint64s(s[w2:])
			x3 := simd.LoadUint64s(s[w3:])
			r0 := x0.ShiftAllRight(1).Xor(zero.Sub(x0.And(one))).Add(offset)
			r1 := x1.ShiftAllRight(1).Xor(zero.Sub(x1.And(one))).Add(offset)
			r2 := x2.ShiftAllRight(1).Xor(zero.Sub(x2.And(one))).Add(offset)
			r3 := x3.ShiftAllRight(1).Xor(zero.Sub(x3.And(one))).Add(offset)
			r0.Store(s)
			r1.Store(s[width:])
			r2.Store(s[w2:])
			r3.Store(s[w3:])
			s = s[w4:]
		}
		for len(s) >= width {
			x := simd.LoadUint64s(s)
			x.ShiftAllRight(1).Xor(zero.Sub(x.And(one))).Add(offset).Store(s)
			s = s[width:]
		}

		return len(o) - len(s)
	}
	// When factor > 1, vectorize center + unzigzag(x) in place, then apply
	// base + factor*v in scalar registers (exact for arbitrary 64-bit factor).
	centerVec := simd.BroadcastUint64s(uint64(center))
	s := o
	for len(s) >= w4 {
		x0 := simd.LoadUint64s(s)
		x1 := simd.LoadUint64s(s[width:])
		x2 := simd.LoadUint64s(s[w2:])
		x3 := simd.LoadUint64s(s[w3:])
		x0.ShiftAllRight(1).Xor(zero.Sub(x0.And(one))).Add(centerVec).Store(s)
		x1.ShiftAllRight(1).Xor(zero.Sub(x1.And(one))).Add(centerVec).Store(s[width:])
		x2.ShiftAllRight(1).Xor(zero.Sub(x2.And(one))).Add(centerVec).Store(s[w2:])
		x3.ShiftAllRight(1).Xor(zero.Sub(x3.And(one))).Add(centerVec).Store(s[w3:])
		s = s[w4:]
	}
	for len(s) >= width {
		x := simd.LoadUint64s(s)
		x.ShiftAllRight(1).Xor(zero.Sub(x.And(one))).Add(centerVec).Store(s)
		s = s[width:]
	}
	done := len(o) - len(s)
	for i := 0; i < done; i++ {
		o[i] = base + factor*o[i]
	}

	return done
}
