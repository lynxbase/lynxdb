//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package vec

const minASCIISIMDBytes = 16

func isASCIIWide(src []byte) (int, bool) {
	if !SIMD || len(src) < minASCIISIMDBytes {
		return 0, true
	}
	n, ok := isASCIISIMD(src)
	clearAVXUpperBits()

	return n, ok
}

func lowerASCIIWide(dst, src []byte) (int, bool) {
	if !SIMD || len(src) < minASCIISIMDBytes {
		return 0, true
	}
	n, ok := caseFoldASCIISIMD(dst, src, 'A')
	clearAVXUpperBits()

	return n, ok
}

func upperASCIIWide(dst, src []byte) (int, bool) {
	if !SIMD || len(src) < minASCIISIMDBytes {
		return 0, true
	}
	n, ok := caseFoldASCIISIMD(dst, src, 'a')
	clearAVXUpperBits()

	return n, ok
}

func combineCodes8Wide(dst, codes0, codes1 []uint8, stride uint8) int {
	if !SIMD || len(codes0) < minASCIISIMDBytes {
		return 0
	}
	n := combineCodes8SIMD(dst, codes0, codes1, stride)
	if n != 0 {
		clearAVXUpperBits()
	}

	return n
}
