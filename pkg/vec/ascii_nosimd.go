//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package vec

func isASCIIWide(_ []byte) (int, bool) { return 0, true }

func lowerASCIIWide(_, _ []byte) (int, bool) { return 0, true }

func upperASCIIWide(_, _ []byte) (int, bool) { return 0, true }

func combineCodes8Wide(_, _, _ []uint8, _ uint8) int { return 0 }
