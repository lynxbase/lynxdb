//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package part

import (
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func asUint64s(s []int64) []uint64 {
	return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(s))), len(s))
}

func unpackWidth4Wide(dst []int64, src []byte, base, factor uint64) int {
	if !vec.SIMD || len(dst) < 16 {
		return 0
	}
	n := unpackWidth4SIMD(dst, src, base, factor)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func unpackWidth8Wide(dst []int64, src []byte, base, factor uint64) int {
	if !vec.SIMD || len(dst) < 8 {
		return 0
	}
	n := unpackWidth8SIMD(dst, src, base, factor)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func unpackWidth16Wide(dst []int64, src []byte, base, factor uint64) int {
	if !vec.SIMD || len(dst) < 8 {
		return 0
	}
	n := unpackWidth16SIMD(dst, src, base, factor)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func unpackWidth32Wide(dst []int64, src []byte, base, factor uint64) int {
	if !vec.SIMD || len(dst) < 4 {
		return 0
	}
	n := unpackWidth32SIMD(dst, src, base, factor)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func unpackWidth1To25Wide(dst []int64, src []byte, width uint, base, factor uint64) int {
	if !vec.SIMD || len(dst) < 8 || len(src) < 16 {
		return 0
	}
	n := unpackWidth1To25SIMD(dst, src, width, base, factor)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}

func deltaPrefixWide(frame []int64, prev int64, base, factor uint64) (int64, int) {
	if !vec.SIMD || len(frame) < 4 {
		return prev, 0
	}
	p, n := deltaPrefixSIMD(frame, prev, base, factor)
	if n != 0 {
		clearAVXUpperBits()
	}

	return p, n
}
