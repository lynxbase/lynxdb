package physical

import (
	"math"
	"testing"
)

func TestNthFrameIndex(t *testing.T) {
	for _, tc := range []struct {
		lo, hi int
		n      int64
		idx    int
		ok     bool
	}{
		{2, 4, 1, 2, true}, {2, 4, 3, 4, true}, {2, 4, 4, 0, false},
		{3, 2, 1, 0, false}, {2, 4, 0, 0, false}, {2, 4, math.MinInt64, 0, false},
		{2, 4, math.MaxInt64, 0, false}, {2, 4, 1<<32 + 1, 0, false},
		{-1, 2, 1, 0, false}, {-2, math.MaxInt, 1, 0, false}, {-3, -1, 1, 0, false},
		{math.MaxInt - 2, math.MaxInt - 1, 2, math.MaxInt - 1, true},
	} {
		if got, ok := nthFrameIndex(tc.lo, tc.hi, tc.n); got != tc.idx || ok != tc.ok {
			t.Errorf("nthFrameIndex(%d, %d, %d) = (%d, %v), want (%d, %v)", tc.lo, tc.hi, tc.n, got, ok, tc.idx, tc.ok)
		}
	}
}
