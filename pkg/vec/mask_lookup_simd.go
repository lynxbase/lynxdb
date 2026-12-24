//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package vec

import "simd"

func maskNotWide(dst, src []uint8) int {
	if !SIMD || len(src) < minMaskSIMDBytes {
		return 0
	}
	n := maskNotSIMD(dst, src)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskNotSIMD(dst, src []uint8) int {
	var probe simd.Uint8s
	width := probe.Len()
	n := len(src)
	s := src
	d := dst[:n]
	w4 := 4 * width
	for len(s) >= w4 {
		w2 := 2 * width
		w3 := 3 * width
		v0 := simd.LoadUint8s(s).Not()
		v1 := simd.LoadUint8s(s[width:]).Not()
		v2 := simd.LoadUint8s(s[w2:]).Not()
		v3 := simd.LoadUint8s(s[w3:]).Not()
		v0.Store(d)
		v1.Store(d[width:])
		v2.Store(d[w2:])
		v3.Store(d[w3:])
		s = s[w4:]
		d = d[w4:]
	}
	for len(s) >= width {
		simd.LoadUint8s(s).Not().Store(d)
		s = s[width:]
		d = d[width:]
	}

	return n - len(s)
}

func maskLookup8Wide(dst, codes, table []uint8) int {
	if !SIMD || len(codes) < minMaskSIMDBytes || len(table) == 0 || len(table) > 64 {
		return 0
	}
	n := maskLookup8SIMD(dst, codes, table)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskLookup32Wide(dst []uint8, codes []uint32, table []uint8) int {
	if !SIMD || len(codes) < minMaskSIMDBytes || len(table) == 0 || len(table) > 64 {
		return 0
	}
	n := maskLookup32SIMD(dst, codes, table)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}
