//go:build !(goexperiment.simd && (amd64 || arm64) && go1.27)

package vec

func sumInt64Wide(_ []int64) (sum int64, consumed int) { return 0, 0 }

func minInt64Wide(_ []int64) (lo int64, consumed int) { return 0, 0 }

func maxInt64Wide(_ []int64) (hi int64, consumed int) { return 0, 0 }

func minMaxInt64Wide(_ []int64) (lo, hi int64, consumed int) { return 0, 0, 0 }

func sumFloat64Wide(_ []float64) (sum float64, consumed int) { return 0, 0 }

func minMaxFloat64Wide(_ []float64) (lo, hi float64, consumed int) { return 0, 0, 0 }
