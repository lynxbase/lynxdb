//go:build goexperiment.simd && amd64 && go1.27

package buildinfo

import (
	"simd"
	"simd/archsimd"
)

// SIMD reports whether hardware SIMD support was compiled into the binary ("on" or "off").
func SIMD() string { return "on" }

// ISA reports the active runtime vector ISA ("avx512", "avx2", "avx", "neon", or "scalar").
func ISA() string {
	if simd.Emulated() || !archsimd.X86.AVX() {
		return "scalar"
	}
	maxBits, explicit := godebugSIMDMaxBits()
	if explicit && maxBits == 0 {
		return "scalar"
	}
	if archsimd.X86.AVX512() && (!explicit || maxBits >= 512) {
		return "avx512"
	}
	if archsimd.X86.AVX2() && (!explicit || maxBits >= 256) {
		return "avx2"
	}

	return "avx"
}
