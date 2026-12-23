//go:build goexperiment.simd && arm64 && go1.27

package vec

import "simd"

// SIMD reports whether the wide kernels use hardware vectors.
// GODEBUG=simd=0 and CPUs where stdlib simd falls back to software emulation
// use the scalar SWAR path instead.
var SIMD = !simd.Emulated()

func clearAVXUpperBits() {}
