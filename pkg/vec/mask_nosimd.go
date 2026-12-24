//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package vec

// SIMD reports whether the wide kernels use hardware vectors.
var SIMD = false

func maskEq8Wide(_, _ []uint8, _ uint8) int { return 0 }

func maskEq16Wide(_ []uint8, _ []uint16, _ uint16) int { return 0 }

func maskEq32Wide(_ []uint8, _ []uint32, _ uint32) int { return 0 }

func maskNe8Wide(_, _ []uint8, _ uint8) int { return 0 }

func maskNe16Wide(_ []uint8, _ []uint16, _ uint16) int { return 0 }

func maskNe32Wide(_ []uint8, _ []uint32, _ uint32) int { return 0 }

func maskRangeUint8Wide(_, _ []uint8, _, _ uint8) int { return 0 }

func maskRangeUint16Wide(_ []uint8, _ []uint16, _, _ uint16) int { return 0 }

func maskRangeUint32Wide(_ []uint8, _ []uint32, _, _ uint32) int { return 0 }

func maskRangeInt64Wide(_ []uint8, _ []int64, _, _ int64) int { return 0 }

func maskAndWide(_, _, _ []uint8) int { return 0 }

func maskOrWide(_, _, _ []uint8) int { return 0 }

func maskCountWide(_ []uint8) (count, consumed int) { return 0, 0 }

func maskIndexesWide(dst []uint32, _ []uint8) ([]uint32, int) { return dst, 0 }
