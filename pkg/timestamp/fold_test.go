package timestamp

import (
	"math"
	"math/rand"
	"testing"
)

// Compare incremental and independently merged summaries with the
// definition, including negative times, ambiguous zeros and overflow.
func TestFoldMatchesTruncation(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(213))
	for trial := range 5000 {
		var f, left, right Fold
		var valid uint16
		for j := 1; j < len(units); j++ {
			valid |= 1 << j
		}
		for i := range 1 + rng.Intn(8) {
			t0 := rng.Int63n(2e18) - 1e18
			u := units[1+rng.Intn(len(units)-1)]
			x := t0 - (t0%u+u)%u
			switch trial % 7 {
			case 0:
				x = t0
			case 1:
				x, t0 = 0, int64(i)
			case 2:
				x, t0 = math.MinInt64, math.MaxInt64
			case 3:
				x = t0 + 1
			case 4:
				x, t0 = -1e9, -1
			}
			f = f.Add(x, t0)
			if i%2 == 0 {
				left = left.Add(x, t0)
			} else {
				right = right.Add(x, t0)
			}
			for j := 1; j < len(units); j++ {
				d := units[j]
				if x != t0-(t0%d+d)%d {
					valid &^= 1 << j
				}
			}
		}
		if got := left.Intersect(right); got != f || f.Valid() != (valid != 0) {
			t.Fatalf("%d: fold %x merged %x want mask %b", trial, f, got, valid)
		}
		for j := 1; j < len(units); j++ {
			if f.Supports(units[j]) != (valid>>j != 0) {
				t.Fatalf("%d: fold %x at %d want mask %b", trial, f, j, valid)
			}
		}
		if power, ok := f.DecimalPower(); ok && valid&(1<<(power+1)) == 0 {
			t.Fatalf("power %d outside mask %b", power, valid)
		}
	}
}
