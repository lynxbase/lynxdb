//go:build goexperiment.simd && arm64 && go1.27

package buildinfo

import "simd"

// SIMD reports whether hardware SIMD support was compiled into the binary ("on" or "off").
func SIMD() string { return "on" }

// ISA reports the active runtime vector ISA ("avx512", "avx2", "avx", "neon", or "scalar").
func ISA() string {
	// Touch simd.VectorBitSize so stdlib simd validates GODEBUG=simd=... in init().
	_ = simd.VectorBitSize()
	if maxBits, explicit := godebugSIMDMaxBits(); explicit && maxBits == 0 {
		return "scalar"
	}

	return "neon"
}
