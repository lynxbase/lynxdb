//go:build goexperiment.simd && arm64 && go1.27

package vec

import (
	"simd/archsimd"
	"unsafe"
)

// ctrlBitShift is log2(bits per slot) in the uint64 mask returned by the
// 16-slot control-byte matchers on arm64 (4 bits per slot via VUSHL #-4 + VXTN).
const ctrlBitShift = 2

// matchCtrlByte16SIMD returns a 4-bits-per-slot mask of lanes in the 16-byte
// control group at ptr that equal want.
func matchCtrlByte16SIMD(ptr unsafe.Pointer, want uint8) uint64 {
	g := archsimd.LoadUint8x16Array((*[16]uint8)(ptr))
	sh4 := archsimd.LoadInt16x8Array(&neonShiftNeg4)
	eq := g.Equal(archsimd.BroadcastUint8x16(want)).ToInt8x16().ToBits()

	return neonNibbleMask(eq, sh4)
}

func matchCtrlEmpty16SIMD(ptr unsafe.Pointer) uint64 {
	var zero archsimd.Uint8x16
	g := archsimd.LoadUint8x16Array((*[16]uint8)(ptr))
	sh4 := archsimd.LoadInt16x8Array(&neonShiftNeg4)

	return neonNibbleMask(g.Equal(zero).ToInt8x16().ToBits(), sh4)
}

func matchCtrlByte16Scalar(ptr unsafe.Pointer, want uint8) (mask uint64) {
	b := (*[16]uint8)(ptr)
	for k := uint(0); k < 16; k++ {
		if b[k] == want {
			mask |= 1 << (k << 2)
		}
	}

	return mask
}
