package colstore

import (
	"context"
	"math"
	"slices"
)

// Recent returns a view sufficient for the first limit unfiltered rows by
// descending time, with ties in snapshot order. Its caller releases it.
// skipped counts primary blocks replaced or excluded by the time bound.
func (s *Snapshot) Recent(ctx context.Context, limit int) (view *Snapshot, skipped int64, err error) {
	parts := s.v.parts
	if limit <= 0 || !s.key.empty() {
		return nil, 0, nil
	}
	// If any handle is an unopened lazy remote part, defer to the descending
	// time-bounded Scan path so older cold parts are never opened unnecessarily.
	for _, h := range parts {
		if !h.IsOpen() {
			return nil, 0, nil
		}
	}
	if !slices.ContainsFunc(parts, func(h *Handle) bool { return h.RecentCount() >= limit }) {
		return nil, 0, nil
	}
	// Each block contributes a distinct row at its maximum. The limit-th
	// greatest of those maxima is already a lower bound on the last result.
	floor := int64(math.MinInt64)
	best := make([]int64, 0, 2*limit)
	for _, h := range parts {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if h.MaxTime <= floor {
			continue
		}
		for i := 0; i < h.NumBlocks(); i++ {
			if i&255 == 0 && ctx.Err() != nil {
				return nil, 0, ctx.Err()
			}
			rows, _, hi := h.BlockStats(i)
			if rows == 0 || hi <= floor {
				continue
			}
			best = append(best, hi)
			if len(best) == cap(best) {
				slices.Sort(best)
				copy(best, best[limit:])
				best = best[:limit]
				floor = best[0]
			}
		}
	}
	if len(best) >= limit {
		slices.Sort(best)
		floor = best[len(best)-limit]
	}
	for _, h := range parts {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if h.MaxTime >= floor && h.RecentCount() >= limit {
			h.AheadRecent()
		}
	}
	v := &version{parts: make([]*Handle, 0, len(parts))}
	v.refs.Store(1)
	result := &Snapshot{v: v}
	for _, h := range parts {
		if err := ctx.Err(); err != nil {
			result.Release()
			return nil, 0, err
		}
		n := int64(h.NumBlocks())
		if h.MaxTime < floor {
			skipped += n
			continue
		}
		viewHandle := h
		if h.RecentCount() >= limit {
			small, err := h.RecentBlock()
			if err != nil {
				result.Release()
				return nil, 0, err
			}
			// The secondary block shares its parent's mapping.
			h.refs.Add(1)
			viewHandle = NewHandle(small, h.unref)
			skipped += n - 1
		}
		viewHandle.refs.Add(1)
		v.parts = append(v.parts, viewHandle)
	}
	return result, skipped, nil
}
