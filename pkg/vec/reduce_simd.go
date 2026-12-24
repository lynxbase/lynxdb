//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package vec

import "simd"

func sumInt64Wide(src []int64) (sum int64, consumed int) {
	if !SIMD || len(src) < 8 {
		return 0, 0
	}
	sum, consumed = sumInt64SIMD(src)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return sum, consumed
}

func sumInt64SIMD(src []int64) (sum int64, consumed int) {
	var a0, a1, a2, a3 simd.Int64s
	width := a0.Len()
	w4 := 4 * width
	if len(src) < w4 {
		return 0, 0
	}
	s := src
	w2 := 2 * width
	w3 := 3 * width
	for len(s) >= w4 {
		a0 = a0.Add(simd.LoadInt64s(s))
		a1 = a1.Add(simd.LoadInt64s(s[width:]))
		a2 = a2.Add(simd.LoadInt64s(s[w2:]))
		a3 = a3.Add(simd.LoadInt64s(s[w3:]))
		s = s[w4:]
	}
	a0 = a0.Add(a1).Add(a2.Add(a3))
	for len(s) >= width {
		a0 = a0.Add(simd.LoadInt64s(s))
		s = s[width:]
	}
	var lanes [8]int64
	a0.Store(lanes[:])
	for _, v := range lanes[:width] {
		sum += v
	}

	return sum, len(src) - len(s)
}

func minInt64Wide(src []int64) (lo int64, consumed int) {
	if !SIMD || len(src) < 16 {
		return 0, 0
	}
	lo, consumed = minInt64SIMD(src)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return lo, consumed
}

func minInt64Portable(src []int64) (lo int64, consumed int) {
	var probe simd.Int64s
	width := probe.Len()
	w4 := 4 * width
	if len(src) < w4 {
		return 0, 0
	}
	w2 := 2 * width
	w3 := 3 * width
	lo0 := simd.LoadInt64s(src)
	lo1 := simd.LoadInt64s(src[width:])
	lo2 := simd.LoadInt64s(src[w2:])
	lo3 := simd.LoadInt64s(src[w3:])
	s := src[w4:]
	for len(s) >= w4 {
		v0 := simd.LoadInt64s(s)
		v1 := simd.LoadInt64s(s[width:])
		v2 := simd.LoadInt64s(s[w2:])
		v3 := simd.LoadInt64s(s[w3:])
		lo0 = v0.IfElse(v0.Less(lo0), lo0)
		lo1 = v1.IfElse(v1.Less(lo1), lo1)
		lo2 = v2.IfElse(v2.Less(lo2), lo2)
		lo3 = v3.IfElse(v3.Less(lo3), lo3)
		s = s[w4:]
	}
	lo0 = lo1.IfElse(lo1.Less(lo0), lo0)
	lo2 = lo3.IfElse(lo3.Less(lo2), lo2)
	lo0 = lo2.IfElse(lo2.Less(lo0), lo0)
	for len(s) >= width {
		v := simd.LoadInt64s(s)
		lo0 = v.IfElse(v.Less(lo0), lo0)
		s = s[width:]
	}
	var lanes [8]int64
	lo0.Store(lanes[:])
	lo = lanes[0]
	for _, v := range lanes[1:width] {
		if v < lo {
			lo = v
		}
	}

	return lo, len(src) - len(s)
}

func maxInt64Wide(src []int64) (hi int64, consumed int) {
	if !SIMD || len(src) < 16 {
		return 0, 0
	}
	hi, consumed = maxInt64SIMD(src)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return hi, consumed
}

func maxInt64Portable(src []int64) (hi int64, consumed int) {
	var probe simd.Int64s
	width := probe.Len()
	w4 := 4 * width
	if len(src) < w4 {
		return 0, 0
	}
	w2 := 2 * width
	w3 := 3 * width
	hi0 := simd.LoadInt64s(src)
	hi1 := simd.LoadInt64s(src[width:])
	hi2 := simd.LoadInt64s(src[w2:])
	hi3 := simd.LoadInt64s(src[w3:])
	s := src[w4:]
	for len(s) >= w4 {
		v0 := simd.LoadInt64s(s)
		v1 := simd.LoadInt64s(s[width:])
		v2 := simd.LoadInt64s(s[w2:])
		v3 := simd.LoadInt64s(s[w3:])
		hi0 = v0.IfElse(v0.Greater(hi0), hi0)
		hi1 = v1.IfElse(v1.Greater(hi1), hi1)
		hi2 = v2.IfElse(v2.Greater(hi2), hi2)
		hi3 = v3.IfElse(v3.Greater(hi3), hi3)
		s = s[w4:]
	}
	hi0 = hi1.IfElse(hi1.Greater(hi0), hi0)
	hi2 = hi3.IfElse(hi3.Greater(hi2), hi2)
	hi0 = hi2.IfElse(hi2.Greater(hi0), hi0)
	for len(s) >= width {
		v := simd.LoadInt64s(s)
		hi0 = v.IfElse(v.Greater(hi0), hi0)
		s = s[width:]
	}
	var lanes [8]int64
	hi0.Store(lanes[:])
	hi = lanes[0]
	for _, v := range lanes[1:width] {
		if v > hi {
			hi = v
		}
	}

	return hi, len(src) - len(s)
}

func minMaxInt64Wide(src []int64) (lo, hi int64, consumed int) {
	if !SIMD || len(src) < 16 {
		return 0, 0, 0
	}
	lo, hi, consumed = minMaxInt64SIMD(src)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return lo, hi, consumed
}

func minMaxInt64Portable(src []int64) (lo, hi int64, consumed int) {
	var probe simd.Int64s
	width := probe.Len()
	w4 := 4 * width
	if len(src) < w4 {
		return 0, 0, 0
	}
	w2 := 2 * width
	w3 := 3 * width
	lo0 := simd.LoadInt64s(src)
	lo1 := simd.LoadInt64s(src[width:])
	lo2 := simd.LoadInt64s(src[w2:])
	lo3 := simd.LoadInt64s(src[w3:])
	hi0, hi1, hi2, hi3 := lo0, lo1, lo2, lo3
	s := src[w4:]
	for len(s) >= w4 {
		v0 := simd.LoadInt64s(s)
		v1 := simd.LoadInt64s(s[width:])
		v2 := simd.LoadInt64s(s[w2:])
		v3 := simd.LoadInt64s(s[w3:])
		lo0 = v0.IfElse(v0.Less(lo0), lo0)
		hi0 = v0.IfElse(v0.Greater(hi0), hi0)
		lo1 = v1.IfElse(v1.Less(lo1), lo1)
		hi1 = v1.IfElse(v1.Greater(hi1), hi1)
		lo2 = v2.IfElse(v2.Less(lo2), lo2)
		hi2 = v2.IfElse(v2.Greater(hi2), hi2)
		lo3 = v3.IfElse(v3.Less(lo3), lo3)
		hi3 = v3.IfElse(v3.Greater(hi3), hi3)
		s = s[w4:]
	}
	lo0 = lo1.IfElse(lo1.Less(lo0), lo0)
	lo2 = lo3.IfElse(lo3.Less(lo2), lo2)
	lo0 = lo2.IfElse(lo2.Less(lo0), lo0)
	hi0 = hi1.IfElse(hi1.Greater(hi0), hi0)
	hi2 = hi3.IfElse(hi3.Greater(hi2), hi2)
	hi0 = hi2.IfElse(hi2.Greater(hi0), hi0)
	for len(s) >= width {
		v := simd.LoadInt64s(s)
		lo0 = v.IfElse(v.Less(lo0), lo0)
		hi0 = v.IfElse(v.Greater(hi0), hi0)
		s = s[width:]
	}
	var loLanes, hiLanes [8]int64
	lo0.Store(loLanes[:])
	hi0.Store(hiLanes[:])
	lo, hi = loLanes[0], hiLanes[0]
	for i := 1; i < width; i++ {
		if loLanes[i] < lo {
			lo = loLanes[i]
		}
		if hiLanes[i] > hi {
			hi = hiLanes[i]
		}
	}

	return lo, hi, len(src) - len(s)
}

func sumFloat64Wide(src []float64) (sum float64, consumed int) {
	if !SIMD || len(src) < 8 {
		return 0, 0
	}
	sum, consumed = sumFloat64SIMD(src)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return sum, consumed
}

func sumFloat64SIMD(src []float64) (sum float64, consumed int) {
	var a0, a1, a2, a3 simd.Float64s
	width := a0.Len()
	w4 := 4 * width
	if len(src) < w4 {
		return 0, 0
	}
	s := src
	w2 := 2 * width
	w3 := 3 * width
	for len(s) >= w4 {
		a0 = a0.Add(simd.LoadFloat64s(s))
		a1 = a1.Add(simd.LoadFloat64s(s[width:]))
		a2 = a2.Add(simd.LoadFloat64s(s[w2:]))
		a3 = a3.Add(simd.LoadFloat64s(s[w3:]))
		s = s[w4:]
	}
	a0 = a0.Add(a1).Add(a2.Add(a3))
	for len(s) >= width {
		a0 = a0.Add(simd.LoadFloat64s(s))
		s = s[width:]
	}
	var lanes [8]float64
	a0.Store(lanes[:])
	for _, v := range lanes[:width] {
		sum += v
	}

	return sum, len(src) - len(s)
}

func minMaxFloat64Wide(src []float64) (lo, hi float64, consumed int) {
	if !SIMD || len(src) < 8 {
		return 0, 0, 0
	}
	lo, hi, consumed = minMaxFloat64SIMD(src)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return lo, hi, consumed
}
