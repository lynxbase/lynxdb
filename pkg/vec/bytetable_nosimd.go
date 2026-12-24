//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package vec

import (
	"encoding/binary"
	"unsafe"
)

// ctrlBitShift is log2(bits per slot) in the uint64 mask returned by the
// 16-slot control-byte matchers (1 bit per slot via SWAR bit-packing).
const ctrlBitShift = 0

func matchCtrlByte8SWAR(w uint64, want uint8) uint64 {
	x := w ^ (uint64(want) * 0x0101010101010101)
	m := (x - 0x0101010101010101) &^ x & 0x8080808080808080

	return ((m >> 7) * 0x0102040810204080) >> 56
}

func matchCtrlByte16Scalar(ptr unsafe.Pointer, want uint8) uint64 {
	b := (*[16]uint8)(ptr)
	lo := matchCtrlByte8SWAR(binary.LittleEndian.Uint64(b[0:8]), want)
	hi := matchCtrlByte8SWAR(binary.LittleEndian.Uint64(b[8:16]), want)

	return lo | hi<<8
}

func matchCtrlByte16SIMD(ptr unsafe.Pointer, want uint8) uint64 {
	return matchCtrlByte16Scalar(ptr, want)
}

func matchCtrlEmpty16SIMD(ptr unsafe.Pointer) uint64 {
	return matchCtrlByte16Scalar(ptr, 0)
}
