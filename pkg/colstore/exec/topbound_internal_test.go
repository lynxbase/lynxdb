package exec

import (
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestIntRangeForFloatBoundExact(t *testing.T) {
	t.Parallel()
	floats := []float64{
		math.NaN(),
		math.Inf(-1),
		math.Inf(1),
		math.Copysign(0, -1),
		0.0,
		-2.5, -2.0, -1.5, -1.0, -0.5, 0.5, 1.0, 1.5, 2.0, 2.5,
		float64(-(1 << 53)),
		float64(-(1 << 53) - 2),
		float64(1 << 53),
		float64((1 << 53) + 2),
		-9223372036854775808.0, // -2^63 == float64(MinInt64)
		math.Nextafter(-9223372036854775808.0, -math.Inf(1)),
		math.Nextafter(-9223372036854775808.0, 0),
		9223372036854775808.0, // 2^63 == float64(MaxInt64)
		math.Nextafter(9223372036854775808.0, 0),
		math.Nextafter(9223372036854775808.0, math.Inf(1)),
	}
	probeInts := []int64{
		math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 1024, math.MinInt64 + 2048,
		-(1 << 53) - 4, -(1 << 53) - 1, -(1 << 53), -(1 << 53) + 1,
		-3, -2, -1, 0, 1, 2, 3,
		(1 << 53) - 1, 1 << 53, (1 << 53) + 1, (1 << 53) + 2, (1 << 53) + 4,
		math.MaxInt64 - 2048, math.MaxInt64 - 1024, math.MaxInt64 - 1, math.MaxInt64,
	}

	for _, worst := range floats {
		for _, desc := range []bool{false, true} {
			for _, strict := range []bool{false, true} {
				lo, hi, ok := intRangeForFloatBound(worst, desc, strict)
				if ok && lo > hi {
					t.Fatalf("worst=%v desc=%v strict=%v: invalid range [%d, %d]", worst, desc, strict, lo, hi)
				}
				// Also test points directly around lo and hi.
				pts := append([]int64(nil), probeInts...)
				if ok {
					pts = append(pts, lo, hi)
					if lo > math.MinInt64 {
						pts = append(pts, lo-1)
					}
					if lo < math.MaxInt64 {
						pts = append(pts, lo+1)
					}
					if hi > math.MinInt64 {
						pts = append(pts, hi-1)
					}
					if hi < math.MaxInt64 {
						pts = append(pts, hi+1)
					}
				}
				o := orderSpec{desc: desc}
				snap := &topBoundSnap{worst: Value{Kind: vec.KindFloat, Float: worst}}
				for _, x := range pts {
					got := ok && x >= lo && x <= hi
					// beatsTopSnap with exactTie=strict and place=0 vs worstPlace=0:
					// when strict, tie returns false; when !strict, tie returns true.
					want := beatsTopSnap(Value{Kind: vec.KindInt, Int: x}, 0, snap, o, strict)
					if got != want {
						t.Fatalf("worst=%g desc=%v strict=%v x=%d: range [%d,%d] ok=%v gave %v, want %v",
							worst, desc, strict, x, lo, hi, ok, got, want)
					}
				}
			}
		}
	}
}
