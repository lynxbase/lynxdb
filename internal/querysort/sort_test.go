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
		indices := slices.Clone(a)
		want := slices.Clone(a)
		slices.SortStableFunc(want, less)
		if err := Stable(t.Context(), a, less); err != nil || !slices.Equal(a, want) {
			t.Fatalf("stable order of %d: %v", n, err)
		}
		if err := Indices(t.Context(), indices, less); err != nil || !slices.Equal(indices, want) {
			t.Fatalf("stable row order of %d: %v", n, err)
		}
	}
}

func TestCancelDuringSort(t *testing.T) {
	for name, order := range map[string]func(context.Context, []int, func(int, int) int) error{
		"stable": Stable[int], "indices": Indices,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			rows := make([]int, 100000)
			for i := range rows {
				rows[i] = i
			}
			comparisons := 0
			err := order(ctx, rows, func(i, j int) int {
				comparisons++
				if comparisons == 5000 {
					cancel()
				}
				return cmp.Compare(i, j)
			})
			if !errors.Is(err, context.Canceled) || comparisons > 10000 {
				t.Fatalf("%v after %d comparisons", err, comparisons)
			}
		})
	}
}
