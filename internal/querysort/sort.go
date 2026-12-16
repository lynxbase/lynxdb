// Package querysort orders query data with bounded work between cancellation checks.
package querysort

import (
	"context"
	"slices"
	"sort"
)

// Sort orders a in place. Equal values need not retain their input order.
func Sort[T any](ctx context.Context, a []T, cmp func(T, T) int) error {
	return order(ctx, a, cmp, false, 65536)
}

// Stable orders a in place, preserving input order for equal values.
func Stable[T any](ctx context.Context, a []T, cmp func(T, T) int) error {
	return order(ctx, a, cmp, true, 256)
}

// Indices stably orders row numbers by their sort keys. Breaking ties by
// original position gives a total order, so each run can use the faster
// unstable sort. Keep runs small because comparing rows may read many fields.
func Indices(ctx context.Context, rows []int, compare func(int, int) int) error {
	return order(ctx, rows, func(a, b int) int {
		if c := compare(a, b); c != 0 {
			return c
		}
		return a - b
	}, false, 4096)
}

func order[T any](ctx context.Context, a []T, cmp func(T, T) int, stable bool, run int) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	// Keep the standard library's fast small sorts. Merge larger runs
	// without allocating a second copy of the input.
	if len(a) <= run {
		if stable {
			slices.SortStableFunc(a, cmp)
		} else {
			slices.SortFunc(a, cmp)
		}
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	m := len(a) / 2
	if err := order(ctx, a[:m], cmp, stable, run); err != nil {
		return err
	}
	if err := order(ctx, a[m:], cmp, stable, run); err != nil {
		return err
	}
	return merge(ctx, a, m, cmp)
}

func merge[T any](ctx context.Context, a []T, m int, cmp func(T, T) int) error {
	if m == 0 || m == len(a) || cmp(a[m-1], a[m]) <= 0 {
		return nil
	}
	if len(a) == 2 {
		a[0], a[1] = a[1], a[0]
		return nil
	}
	if len(a) >= 256 && ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	// Split the longer run. Ties from the left must stay before the
	// pivot when it comes from the right, and vice versa.
	var i, j int
	if m >= len(a)-m {
		i = m / 2
		j = m + sort.Search(len(a)-m, func(k int) bool { return cmp(a[m+k], a[i]) >= 0 })
	} else {
		j = m + (len(a)-m)/2
		i = sort.Search(m, func(k int) bool { return cmp(a[k], a[j]) > 0 })
	}
	if err := rotate(ctx, a[i:j], m-i); err != nil {
		return err
	}
	cut := i + j - m
	if err := merge(ctx, a[:cut], i, cmp); err != nil {
		return err
	}
	return merge(ctx, a[cut:], j-cut, cmp)
}

// rotate exchanges adjacent runs by swapping equal-sized blocks.
func rotate[T any](ctx context.Context, a []T, m int) error {
	for m > 0 && m < len(a) {
		if len(a) > 4096 && ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		n := min(m, len(a)-m)
		for i := 0; i < n; i++ {
			if i&4095 == 0 && n >= 4096 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			j := len(a) - n + i
			a[i], a[j] = a[j], a[i]
		}
		if m == n {
			a = a[:len(a)-n]
		} else {
			a = a[n:]
			m -= n
		}
	}
	return nil
}
