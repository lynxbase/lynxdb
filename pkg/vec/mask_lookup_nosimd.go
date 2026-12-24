//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package vec

func maskNotWide(_, _ []uint8) int { return 0 }

func maskLookup8Wide(_, _, _ []uint8) int { return 0 }
