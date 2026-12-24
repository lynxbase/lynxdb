//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package part

func unpackWidth4Wide(_ []int64, _ []byte, _, _ uint64) int { return 0 }

func unpackWidth8Wide(_ []int64, _ []byte, _, _ uint64) int { return 0 }

func unpackWidth16Wide(_ []int64, _ []byte, _, _ uint64) int { return 0 }

func unpackWidth32Wide(_ []int64, _ []byte, _, _ uint64) int { return 0 }

func unpackWidth1To25Wide(_ []int64, _ []byte, _ uint, _, _ uint64) int { return 0 }

func deltaPrefixWide(_ []int64, prev int64, _, _ uint64) (int64, int) { return prev, 0 }
