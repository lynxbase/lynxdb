//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package tokenfilter

func indexFold1Wide(_ []byte, _ byte) (int, bool) {
	return -1, false
}

func indexFoldWide(_, _, _ []byte, _, _ uint8) (int, bool) {
	return -1, false
}

func (p *Pattern) appendMatchesFoldWide(dst, _ []uint32, _ []byte, _ int, _ bool) ([]uint32, bool) {
	return dst, false
}
