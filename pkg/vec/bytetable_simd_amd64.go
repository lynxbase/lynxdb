//go:build goexperiment.simd && amd64 && go1.27

package vec

import (
	"encoding/binary"
	"simd/archsimd"
	"unsafe"
)

// ctrlBitShift is log2(bits per slot) in the uint64 mask returned by the
// 16-slot control-byte matchers on amd64 (1 bit per slot via VPMOVMSKB).
const ctrlBitShift = 0

func matchCtrlByte16SIMD(ptr unsafe.Pointer, want uint8) uint64 {
	g := archsimd.LoadUint8x16Array((*[16]uint8)(ptr))

	return uint64(g.Equal(archsimd.BroadcastUint8x16(want)).ToBits())
}

func matchCtrlEmpty16SIMD(ptr unsafe.Pointer) uint64 {
	var zero archsimd.Uint8x16

	return uint64(archsimd.LoadUint8x16Array((*[16]uint8)(ptr)).Equal(zero).ToBits())
}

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
