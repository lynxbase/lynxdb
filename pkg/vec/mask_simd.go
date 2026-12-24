//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package vec

import (
	"simd"
	"unsafe"
)

// minMaskSIMDBytes is the minimum vector width (128-bit = 16 bytes) below
// which dispatching into wide SIMD kernels and clearing AVX upper state cannot
// process a single vector.
const minMaskSIMDBytes = 16

func asInt8(s []uint8) []int8 {
	return unsafe.Slice((*int8)(unsafe.Pointer(unsafe.SliceData(s))), len(s))
}

func asUint64(s []int64) []uint64 {
	return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(s))), len(s))
}

func maskEq8Wide(dst, src []uint8, c uint8) int {
	if !SIMD || len(src) < minMaskSIMDBytes {
		return 0
	}
	n := maskEq8SIMD(dst, src, c)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskEq8SIMD(dst, src []uint8, c uint8) int {
	bc := simd.BroadcastUint8s(c)
	width := bc.Len()
	s := src
	o := asInt8(dst[:len(src)])
	w4 := 4 * width
	for len(s) >= w4 {
		w2 := 2 * width
		w3 := 3 * width
		v0 := simd.LoadUint8s(s).Equal(bc).ToInt8s()
		v1 := simd.LoadUint8s(s[width:]).Equal(bc).ToInt8s()
		v2 := simd.LoadUint8s(s[w2:]).Equal(bc).ToInt8s()
		v3 := simd.LoadUint8s(s[w3:]).Equal(bc).ToInt8s()
		v0.Store(o)
		v1.Store(o[width:])
		v2.Store(o[w2:])
		v3.Store(o[w3:])
		s = s[w4:]
		o = o[w4:]
	}
	for len(s) >= width {
		simd.LoadUint8s(s).Equal(bc).ToInt8s().Store(o)
		s = s[width:]
		o = o[width:]
	}

	return len(src) - len(s)
}

func maskEq16Wide(dst []uint8, src []uint16, c uint16) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskEq16SIMD(dst, src, c)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskEq32Wide(dst []uint8, src []uint32, c uint32) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskEq32SIMD(dst, src, c)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskNe8Wide(dst, src []uint8, c uint8) int {
	if !SIMD || len(src) < minMaskSIMDBytes {
		return 0
	}
	n := maskNe8SIMD(dst, src, c)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskNe8SIMD(dst, src []uint8, c uint8) int {
	bc := simd.BroadcastUint8s(c)
	width := bc.Len()
	s := src
	o := asInt8(dst[:len(src)])
	w4 := 4 * width
	for len(s) >= w4 {
		w2 := 2 * width
		w3 := 3 * width
		v0 := simd.LoadUint8s(s).NotEqual(bc).ToInt8s()
		v1 := simd.LoadUint8s(s[width:]).NotEqual(bc).ToInt8s()
		v2 := simd.LoadUint8s(s[w2:]).NotEqual(bc).ToInt8s()
		v3 := simd.LoadUint8s(s[w3:]).NotEqual(bc).ToInt8s()
		v0.Store(o)
		v1.Store(o[width:])
		v2.Store(o[w2:])
		v3.Store(o[w3:])
		s = s[w4:]
		o = o[w4:]
	}
	for len(s) >= width {
		simd.LoadUint8s(s).NotEqual(bc).ToInt8s().Store(o)
		s = s[width:]
		o = o[width:]
	}

	return len(src) - len(s)
}

func maskNe16Wide(dst []uint8, src []uint16, c uint16) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskNe16SIMD(dst, src, c)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskNe32Wide(dst []uint8, src []uint32, c uint32) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskNe32SIMD(dst, src, c)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskRangeUint8Wide(dst, src []uint8, lo, hi uint8) int {
	if !SIMD || len(src) < minMaskSIMDBytes {
		return 0
	}
	n := maskRangeUint8SIMD(dst, src, lo, hi)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskRangeUint16Wide(dst []uint8, src []uint16, lo, hi uint16) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskRangeUint16SIMD(dst, src, lo, hi)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskRangeUint32Wide(dst []uint8, src []uint32, lo, hi uint32) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskRangeUint32SIMD(dst, src, lo, hi)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskRangeInt64Wide(dst []uint8, src []int64, lo, hi int64) int {
	if !SIMD || len(src) < 8 {
		return 0
	}
	n := maskRangeInt64SIMD(dst, src, lo, hi)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskAndWide(dst, a, b []uint8) int {
	if !SIMD || len(a) < minMaskSIMDBytes {
		return 0
	}
	n := maskAndSIMD(dst, a, b)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskAndSIMD(dst, a, b []uint8) int {
	var probe simd.Uint8s
	width := probe.Len()
	n := len(a)
	sa := a
	sb := b[:n]
	sd := dst[:n]
	w4 := 4 * width
	for len(sa) >= w4 {
		w2 := 2 * width
		w3 := 3 * width
		v0 := simd.LoadUint8s(sa).And(simd.LoadUint8s(sb))
		v1 := simd.LoadUint8s(sa[width:]).And(simd.LoadUint8s(sb[width:]))
		v2 := simd.LoadUint8s(sa[w2:]).And(simd.LoadUint8s(sb[w2:]))
		v3 := simd.LoadUint8s(sa[w3:]).And(simd.LoadUint8s(sb[w3:]))
		v0.Store(sd)
		v1.Store(sd[width:])
		v2.Store(sd[w2:])
		v3.Store(sd[w3:])
		sa = sa[w4:]
		sb = sb[w4:]
		sd = sd[w4:]
	}
	for len(sa) >= width {
		simd.LoadUint8s(sa).And(simd.LoadUint8s(sb)).Store(sd)
		sa = sa[width:]
		sb = sb[width:]
		sd = sd[width:]
	}

	return n - len(sa)
}

func maskOrWide(dst, a, b []uint8) int {
	if !SIMD || len(a) < minMaskSIMDBytes {
		return 0
	}
	n := maskOrSIMD(dst, a, b)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func maskOrSIMD(dst, a, b []uint8) int {
	var probe simd.Uint8s
	width := probe.Len()
	n := len(a)
	sa := a
	sb := b[:n]
	sd := dst[:n]
	w4 := 4 * width
	for len(sa) >= w4 {
		w2 := 2 * width
		w3 := 3 * width
		v0 := simd.LoadUint8s(sa).Or(simd.LoadUint8s(sb))
		v1 := simd.LoadUint8s(sa[width:]).Or(simd.LoadUint8s(sb[width:]))
		v2 := simd.LoadUint8s(sa[w2:]).Or(simd.LoadUint8s(sb[w2:]))
		v3 := simd.LoadUint8s(sa[w3:]).Or(simd.LoadUint8s(sb[w3:]))
		v0.Store(sd)
		v1.Store(sd[width:])
		v2.Store(sd[w2:])
		v3.Store(sd[w3:])
		sa = sa[w4:]
		sb = sb[w4:]
		sd = sd[w4:]
	}
	for len(sa) >= width {
		simd.LoadUint8s(sa).Or(simd.LoadUint8s(sb)).Store(sd)
		sa = sa[width:]
		sb = sb[width:]
		sd = sd[width:]
	}

	return n - len(sa)
}

func maskCountWide(mask []uint8) (count, consumed int) {
	if !SIMD || len(mask) < minMaskSIMDBytes {
		return 0, 0
	}
	count, consumed = maskCountSIMD(mask)
	if consumed != 0 {
		clearAVXUpperBits()
	}

	return count, consumed
}

func maskCountSIMD(mask []uint8) (count, consumed int) {
	var probe simd.Int8s
	width := probe.Len()
	in := asInt8(mask)
	var lanes [64]int8
	s := in
	w4 := 4 * width
	for len(s) >= w4 {
		// Four accumulators keep 4 independent vector pipelines busy and each
		// lane sums at most 127 values (-1 per selected row), never overflowing int8.
		chunks := len(s) / w4
		if chunks > 127 {
			chunks = 127
		}
		var a0, a1, a2, a3 simd.Int8s
		w2 := 2 * width
		w3 := 3 * width
		for k := 0; k < chunks; k++ {
			a0 = a0.Sub(simd.LoadInt8s(s))
			a1 = a1.Sub(simd.LoadInt8s(s[width:]))
			a2 = a2.Sub(simd.LoadInt8s(s[w2:]))
			a3 = a3.Sub(simd.LoadInt8s(s[w3:]))
			s = s[w4:]
		}
		a0.Store(lanes[:])
		for _, v := range lanes[:width] {
			count += int(v)
		}
		a1.Store(lanes[:])
		for _, v := range lanes[:width] {
			count += int(v)
		}
		a2.Store(lanes[:])
		for _, v := range lanes[:width] {
			count += int(v)
		}
		a3.Store(lanes[:])
		for _, v := range lanes[:width] {
			count += int(v)
		}
	}
	// At most 3 vectors remain (< 4*width), so acc cannot overflow int8.
	if len(s) >= width {
		var acc simd.Int8s
		for len(s) >= width {
			acc = acc.Sub(simd.LoadInt8s(s))
			s = s[width:]
		}
		acc.Store(lanes[:])
		for _, v := range lanes[:width] {
			count += int(v)
		}
	}

	return count, len(in) - len(s)
}

func maskIndexesWide(dst []uint32, mask []uint8) ([]uint32, int) {
	if !SIMD || len(mask) < minMaskSIMDBytes {
		return dst, 0
	}
	dst, n := maskIndexesSIMD(dst, mask)
	if n != 0 {
		clearAVXUpperBits()
	}

	return dst, n
}
