package exec

import (
	"math"
	"math/rand"
	"testing"
)

func TestBinDivMatchesFloorTo(t *testing.T) {
	t.Parallel()
	divisors := []int64{
		1, 2, 3, 4, 5, 7, 8, 9, 10, 15, 16, 31, 32, 60, 100, 1000,
		60_000_000_000, 90_000_000_000, 3_600_000_000_000, 86_400_000_000_000,
		1 << 30, (1 << 30) + 1, (1 << 31) - 1,
		1 << 62, (1 << 62) + 1, math.MaxInt64 - 1, math.MaxInt64,
	}
	r := rand.New(rand.NewSource(42))
	baseInputs := []int64{
		math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 2,
		-1 << 62, -(1 << 62) - 1, -(1 << 62) + 1,
		-1_700_000_000_000_000_000, -3_600_000_000_001, -3_600_000_000_000, -3_600_000_000_000 + 1,
		-60_000_000_001, -60_000_000_000, -60_000_000_000 + 1,
		-100, -10, -3, -2, -1, 0, 1, 2, 3, 10, 100,
		60_000_000_000 - 1, 60_000_000_000, 60_000_000_001,
		3_600_000_000_000 - 1, 3_600_000_000_000, 3_600_000_000_001,
		1_700_000_000_000_000_000,
		(1 << 62) - 1, 1 << 62, (1 << 62) + 1,
		math.MaxInt64 - 2, math.MaxInt64 - 1, math.MaxInt64,
	}
	for range 256 {
		v := int64(r.Uint64())
		baseInputs = append(baseInputs, v)
	}

	out := make([]int64, len(baseInputs)+12)
	for _, d := range divisors {
		bd := makeBinDiv(d)
		inputs := append([]int64(nil), baseInputs...)
		inputs = append(inputs, d-1, d, d+1, -d-1, -d, -d+1)
		if d < math.MaxInt64/2 {
			inputs = append(inputs, 2*d-1, 2*d, 2*d+1, -2*d-1, -2*d, -2*d+1)
		}
		out = out[:len(inputs)]
		bd.floorSlice(out, inputs)
		for i, x := range inputs {
			wantQ := x / d
			if x%d != 0 && x < 0 {
				wantQ--
			}
			if gotQ := bd.floorDiv(x); gotQ != wantQ {
				t.Fatalf("d=%d x=%d: floorDiv=%d, want %d", d, x, gotQ, wantQ)
			}
			want := floorTo(x, d)
			if out[i] != want {
				t.Fatalf("d=%d x=%d: floorSlice=%d, want %d", d, x, out[i], want)
			}
		}
	}
}
