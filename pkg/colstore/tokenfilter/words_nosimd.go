//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package tokenfilter

// WordsSIMD reports whether hardware SIMD Teddy kernels are active on this build and CPU.
func WordsSIMD() bool { return false }

func (ws *Words) scanRangeSIMD(dst []uint32, _ []uint64, _ []uint32, _ []byte, _, _ int, _ uint64, _ []uint64) ([]uint32, bool) {
	return dst, false
}
