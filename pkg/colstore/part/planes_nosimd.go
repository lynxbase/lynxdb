//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package part

func orConstWide(_ []int64, _ uint64) int { return 0 }

func orPlaneBytesWide(_ []int64, _ []byte, _ uint) int { return 0 }

func finishPlanesWide(_ []int64, _, _ uint64, _ int64) int { return 0 }
