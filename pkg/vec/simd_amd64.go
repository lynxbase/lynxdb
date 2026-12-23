//go:build goexperiment.simd && amd64 && go1.27

package vec

import (
	"simd"
	"simd/archsimd"
)

// SIMD reports whether the wide kernels use hardware vectors.
// Pre-AVX x86-64 CPUs and GODEBUG=simd=0 fall back to scalar SWAR instead of
// Go's pure-Go software emulation.
var SIMD = archsimd.X86.AVX() && !simd.Emulated()

func clearAVXUpperBits() {
	archsimd.ClearAVXUpperBits()
}
