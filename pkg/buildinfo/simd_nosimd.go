//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package buildinfo

// SIMD reports whether hardware SIMD support was compiled into the binary ("on" or "off").
func SIMD() string { return "off" }

// ISA reports the active runtime vector ISA ("avx512", "avx2", "avx", "neon", or "scalar").
func ISA() string { return "scalar" }
