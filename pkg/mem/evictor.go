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

type evictorHolder struct {
	e Evictor
}
