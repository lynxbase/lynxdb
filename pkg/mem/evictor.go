package mem

// Evictor reclaims unpinned cached memory on demand under process-wide or
// query-pool memory pressure, allowing Query to borrow cache headroom down to
// Cache.Floor before spilling to disk or failing. Implementations return the
// exact number of bytes freed (always >= 0) and release reclaimed bytes from
// any linked cache BytePool before returning.
type Evictor interface {
	EvictBytes(target int64) (reclaimed int64)
}

// EvictorFunc adapts a plain function to the Evictor interface.
type EvictorFunc func(target int64) int64

// EvictBytes invokes f when non-nil and target > 0, clamping negative returns to 0.
func (f EvictorFunc) EvictBytes(target int64) int64 {
	if f == nil || target <= 0 {
		return 0
	}
	return max(0, f(target))
}

// ChainEvictor combines multiple Evictors in order so caches sharing a single
// BytePool can all reclaim memory under query pressure.
func ChainEvictor(evictors ...Evictor) Evictor {
	active := make([]Evictor, 0, len(evictors))
	for _, e := range evictors {
		if e != nil {
			active = append(active, e)
		}
	}
	if len(active) == 0 {
		return nil
	}
	if len(active) == 1 {
		return active[0]
	}
	return EvictorFunc(func(target int64) int64 {
		var reclaimed int64
		for _, e := range active {
			if reclaimed >= target {
				break
			}
			reclaimed += e.EvictBytes(target - reclaimed)
		}
		return reclaimed
	})
}
