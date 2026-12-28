package shred

import (
	"slices"
	"sync"
	"time"
)

const slabSize = 256 << 10

type slab [slabSize]byte

// Unlike sync.Pool this free list has a hard byte limit and can be
// drained on idle, along with the store's sorting buffers.
var slabPool struct {
	sync.Mutex
	free []*slab
	used time.Time
}

// A batch owns whole pages. Small columns share one page in disjoint
// capped slices. Once a column is large it takes whole pages directly.
type slabArena struct {
	pages []*slab
	space []byte
	large int
}

func (a *slabArena) take(n int) []byte {
	if n > slabSize {
		a.large += n
		return make([]byte, 0, n)
	}
	if n <= cap(a.space) {
		dst := a.space[:0:n]
		a.space = a.space[n:]
		return dst
	}
	slabPool.Lock()
	var p *slab
	if i := len(slabPool.free) - 1; i >= 0 {
		p = slabPool.free[i]
		slabPool.free[i] = nil
		slabPool.free = slabPool.free[:i]
	}
	slabPool.Unlock()
	if p == nil {
		p = new(slab)
	}
	a.pages = append(a.pages, p)
	if slabSize-n > cap(a.space) {
		a.space = p[n:]
	}
	return p[:0:n]
}

func (a *slabArena) reset() {
	if len(a.pages) > 0 {
		slabPool.Lock()
		const limit = (64 << 20) / slabSize
		slabPool.free = append(slabPool.free, a.pages[:min(len(a.pages), limit-len(slabPool.free))]...)
		slabPool.used = time.Now()
		slabPool.Unlock()
		if cap(a.pages) > slackRoom {
			a.pages = nil
		}
		clear(a.pages)
	}
	a.pages, a.space, a.large = a.pages[:0], nil, 0
}

// ReleaseSlabs drops free ingest pages after idle, or immediately under
// memory pressure. Pages owned by active batches are never affected.
func ReleaseSlabs(idle time.Duration) {
	slabPool.Lock()
	if time.Since(slabPool.used) >= idle {
		slabPool.free = nil
	}
	slabPool.Unlock()
}

// Each chunk holds whole values. Ends are logical offsets across all
// chunks, including Data, the current tail. No per-value page index.
type chunk struct {
	base int
	data []byte
}

func (c *Column) room(n int) {
	if n > cap(c.Data)-len(c.Data) && c.arena != nil {
		c.roll(n)
	}
}

func (c *Column) roll(n int) {
	if len(c.Data) > 0 {
		if cap(c.chunks) == 0 {
			c.chunks = make([]chunk, 0, 4)
		}
		c.chunks = append(c.chunks, chunk{c.base, c.Data})
		c.base += len(c.Data)
	}
	// Do not let a single oversized value size the next chunk.
	size := max(256, c.hint.bytes)
	if cap(c.Data) <= slabSize {
		size = max(size, 2*cap(c.Data))
	}
	size = min(size, slabSize)
	c.Data = c.arena.take(max(n, size))
	// Cold columns have no flush history. Use the observed width to
	// reserve offsets for the next chunk, at most doubling the count.
	count := len(c.Ends)
	if count+1 == c.Count && c.Ends64 == nil && count >= c.hint.values {
		more := 16
		if count > 0 {
			more = min(count, cap(c.Data)/max(1, c.base/count))
		}
		c.Ends = slices.Grow(c.Ends, more)
		if c.Sparse {
			c.RowIDs = slices.Grow(c.RowIDs, more)
		}
	}
}

func (c *Column) push(v []byte) {
	c.room(len(v))
	c.Data = append(c.Data, v...)
	c.appendEnd(c.base + len(c.Data))
}

func (c *Column) firstChunk() chunk {
	if len(c.chunks) > 0 {
		return c.chunks[0]
	}
	return chunk{c.base, c.Data}
}

func (c *Column) chunkAt(lo int) chunk {
	if lo >= c.base {
		return chunk{c.base, c.Data}
	}
	l, r := 0, len(c.chunks)
	for l+1 < r {
		mid := (l + r) / 2
		if c.chunks[mid].base <= lo {
			l = mid
		} else {
			r = mid
		}
	}
	return c.chunks[l]
}

func (c *Column) appendRange(dst []byte, lo, hi int) []byte {
	dst = slices.Grow(dst, hi-lo)
	for _, p := range c.chunks {
		if lo >= hi {
			return dst
		}
		end := min(hi, p.base+len(p.data))
		if end > lo {
			dst = append(dst, p.data[lo-p.base:end-p.base]...)
			lo = end
		}
	}
	if lo < hi {
		dst = append(dst, c.Data[lo-c.base:hi-c.base]...)
	}
	return dst
}

// FlatColumns returns a read-only view with contiguous Data for codecs.
// Block builders already hold flat columns. Only a direct write of a
// multi-page ingest batch needs copies, shared by planning and encoding.
func (b *Batch) FlatColumns() []*Column {
	src := b.activeCols()
	if b.opts.TargetBytes <= 0 {
		return src
	}
	var cols []*Column
	for i, c := range src {
		if c.base == 0 {
			continue
		}
		if cols == nil {
			cols = slices.Clone(src)
		}
		flat := *c
		flat.Data = c.appendRange(nil, 0, c.base+len(c.Data))
		flat.base, flat.chunks, flat.arena = 0, nil, nil
		cols[i] = &flat
	}
	if cols == nil {
		return src
	}
	return cols
}

func (c *Column) flatten() {
	if c.base == 0 {
		return
	}
	c.Data = c.appendRange(nil, 0, c.base+len(c.Data))
	clear(c.chunks)
	c.chunks, c.base = c.chunks[:0], 0
	c.arena.large += cap(c.Data)
}
