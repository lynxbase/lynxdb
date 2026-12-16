package querysort

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"testing"
)

func TestStable(t *testing.T) {
	for _, n := range []int{0, 2, 256, 257, 513, 100003} {
		a := make([]int, n)
		for i := range a {
			a[i] = i
		}
		less := func(i, j int) int { return cmp.Compare((i*97)%113, (j*97)%113) }
		want := slices.Clone(a)
		slices.SortStableFunc(want, less)
		if err := Stable(t.Context(), a, less); err != nil || !slices.Equal(a, want) {
			t.Fatalf("stable order of %d: %v", n, err)
		}
	}
}

func TestCancelDuringSort(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	comparisons := 0
	err := Stable(ctx, make([]int, 1000000), func(a, b int) int {
		comparisons++
		if comparisons == 5000 {
			cancel()
		}
		return cmp.Compare(a, b)
	})
	if !errors.Is(err, context.Canceled) || comparisons > 10000 {
		t.Fatalf("%v after %d comparisons", err, comparisons)
	}
}
