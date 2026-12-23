package exec

import (
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// resultCacheShards spreads part lookups and invalidations across 64
	// cache-line-padded shards keyed by partID.
	resultCacheShards = 64

	// resultCacheEntryOverhead accounts for the resultCacheEntry header,
	// map slot overhead, and per-part index linkage.
	resultCacheEntryOverhead = 128

	// resultCacheMaxEntryCap bounds a single cached part or chunk payload so
	// one high-cardinality aggregation cannot displace the rest of the cache.
	resultCacheMaxEntryCap = 4 << 20

	// resultCacheMaxEntryGroups caps group count per cached unit; higher
	// cardinality units stay uncached and fall back to partitioned spill.
	resultCacheMaxEntryGroups = 16384
)

// resultCacheKey identifies one immutable partial aggregate unit: a canonical
// query signature plus a process-unique part ID and half-open block span.
// Pointer-free so Go's GC never scans map keys.
type resultCacheKey struct {
	sigLo  uint64
	sigHi  uint64
	partID uint64
	start  uint32
	end    uint32
}

type resultCacheEntry struct {
	key      resultCacheKey
	data     []byte
	bytes    int64
	prev     *resultCacheEntry
	next     *resultCacheEntry
	partPrev *resultCacheEntry
	partNext *resultCacheEntry
}

type resultCacheShard struct {
	mu      sync.Mutex
	entries map[resultCacheKey]*resultCacheEntry
	byPart  map[uint64]*resultCacheEntry
	head    *resultCacheEntry
	tail    *resultCacheEntry
	used    int64
	// Pad each shard to two cache lines to prevent false sharing.
	_ [64]byte
}

// ResultCacheStats reports current occupancy and cumulative reuse counters.
type ResultCacheStats struct {
	Bytes         int64
	MaxBytes      int64
	Entries       int64
	Hits          int64
	Misses        int64
	Admits        int64
	Evictions     int64
	Invalidations int64
	Rejected      int64
	ReusedBlocks  int64
}

// ResultCache caches immutable per-part and aligned-chunk partial aggregate
// states across repeated queries. It is safe for concurrent use, bounded by
// maxBytes (0 disables reuse), charges residency to an optional mem.BytePool,
// and implements mem.Evictor for elastic query memory borrowing.
type ResultCache struct {
	shards      [resultCacheShards]resultCacheShard
	pool        *mem.BytePool
	maxBytes    atomic.Int64
	used        atomic.Int64
	entries     atomic.Int64
	evictCursor atomic.Uint32

	hits          atomic.Int64
	misses        atomic.Int64
	admits        atomic.Int64
	evictions     atomic.Int64
	invalidations atomic.Int64
	rejected      atomic.Int64
	reusedBlocks  atomic.Int64
}

// NewResultCache creates a ResultCache bounded by maxBytes (0 disables reuse).
// When pool is non-nil, resident entry bytes are charged to pool.
func NewResultCache(maxBytes int64, pool *mem.BytePool) *ResultCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	c := &ResultCache{pool: pool}
	c.maxBytes.Store(maxBytes)
	return c
}

// Enabled reports whether result reuse is active.
func (c *ResultCache) Enabled() bool {
	return c != nil && c.maxBytes.Load() > 0
}

// MaxBytes returns the current byte limit; 0 means disabled.
func (c *ResultCache) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.maxBytes.Load()
}

// SetMaxBytes updates the cache byte limit at runtime. Setting 0 disables
// reuse and evicts all resident entries; shrinking trims oldest entries.
func (c *ResultCache) SetMaxBytes(maxBytes int64) {
	if c == nil {
		return
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	c.maxBytes.Store(maxBytes)
	if maxBytes == 0 {
		c.Clear()
		return
	}
	if excess := c.used.Load() - maxBytes; excess > 0 {
		c.evict(excess)
	}
}

// Bytes returns the currently resident cached bytes.
func (c *ResultCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	return c.used.Load()
}

// Stats returns a point-in-time snapshot of occupancy and reuse counters.
func (c *ResultCache) Stats() ResultCacheStats {
	if c == nil {
		return ResultCacheStats{}
	}
	return ResultCacheStats{
		Bytes:         c.used.Load(),
		MaxBytes:      c.maxBytes.Load(),
		Entries:       c.entries.Load(),
		Hits:          c.hits.Load(),
		Misses:        c.misses.Load(),
		Admits:        c.admits.Load(),
		Evictions:     c.evictions.Load(),
		Invalidations: c.invalidations.Load(),
		Rejected:      c.rejected.Load(),
		ReusedBlocks:  c.reusedBlocks.Load(),
	}
}

func (c *ResultCache) maxEntryBytes() int64 {
	maxB := c.maxBytes.Load()
	if maxB <= 0 {
		return 0
	}
	limit := min(maxB/4, resultCacheMaxEntryCap)
	if limit < resultCacheEntryOverhead+64 {
		return maxB
	}
	return limit
}

func (c *ResultCache) shardFor(partID uint64) *resultCacheShard {
	return &c.shards[partID&(resultCacheShards-1)]
}

// get returns the immutable cached payload for key, or nil on miss.
func (c *ResultCache) get(key resultCacheKey) ([]byte, bool) {
	if !c.Enabled() {
		return nil, false
	}
	sh := c.shardFor(key.partID)
	sh.mu.Lock()
	e := sh.entries[key]
	if e == nil {
		sh.mu.Unlock()
		c.misses.Add(1)
		return nil, false
	}
	sh.moveToFront(e)
	data := e.data
	sh.mu.Unlock()
	c.hits.Add(1)
	return data, true
}

// getBatch resolves all keys for one part under a single shard lock.
// out must have len(out) == len(keys); misses leave out[i] == nil.
func (c *ResultCache) getBatch(partID uint64, keys []resultCacheKey, out [][]byte) (hits, misses int64) {
	if !c.Enabled() || len(keys) == 0 {
		return 0, 0
	}
	sh := c.shardFor(partID)
	sh.mu.Lock()
	if len(sh.entries) == 0 {
		sh.mu.Unlock()
		misses = int64(len(keys))
		c.misses.Add(misses)
		return 0, misses
	}
	for i, k := range keys {
		if e := sh.entries[k]; e != nil {
			sh.moveToFront(e)
			out[i] = e.data
			hits++
		} else {
			misses++
		}
	}
	sh.mu.Unlock()
	if hits > 0 {
		c.hits.Add(hits)
	}
	if misses > 0 {
		c.misses.Add(misses)
	}
	return hits, misses
}

// put admits data under key if it fits within the per-entry and cache limits.
// data must be an immutable byte slice owned by the cache once admitted.
func (c *ResultCache) put(key resultCacheKey, data []byte) bool {
	maxB := c.maxBytes.Load()
	if maxB <= 0 {
		return false
	}
	entryBytes := int64(len(data)) + resultCacheEntryOverhead
	if entryBytes > c.maxEntryBytes() {
		c.rejected.Add(1)
		return false
	}

	sh := c.shardFor(key.partID)
	sh.mu.Lock()
	if e := sh.entries[key]; e != nil {
		sh.moveToFront(e)
		sh.mu.Unlock()
		return true
	}
	sh.mu.Unlock()

	if need := c.used.Load() + entryBytes - maxB; need > 0 {
		c.evict(need)
	}
	if c.pool != nil && !c.pool.TryReserve(entryBytes) {
		c.evict(entryBytes)
		if !c.pool.TryReserve(entryBytes) {
			c.rejected.Add(1)
			return false
		}
	}

	sh.mu.Lock()
	if c.maxBytes.Load() <= 0 {
		sh.mu.Unlock()
		if c.pool != nil {
			c.pool.Release(entryBytes)
		}
		return false
	}
	if e := sh.entries[key]; e != nil {
		sh.moveToFront(e)
		sh.mu.Unlock()
		if c.pool != nil {
			c.pool.Release(entryBytes)
		}
		return true
	}
	if sh.entries == nil {
		sh.entries = make(map[resultCacheKey]*resultCacheEntry, 16)
		sh.byPart = make(map[uint64]*resultCacheEntry, 8)
	}
	e := &resultCacheEntry{
		key:   key,
		data:  data,
		bytes: entryBytes,
	}
	sh.entries[key] = e
	sh.pushFront(e)
	sh.linkPart(e)
	sh.used += entryBytes
	sh.mu.Unlock()

	total := c.used.Add(entryBytes)
	c.entries.Add(1)
	c.admits.Add(1)

	if curMax := c.maxBytes.Load(); curMax == 0 {
		c.Clear()
	} else if excess := total - curMax; excess > 0 {
		c.evict(excess)
	}
	return true
}

// InvalidatePart removes all cached entries belonging to partID and releases
// their memory immediately.
func (c *ResultCache) InvalidatePart(partID uint64) {
	if c == nil || partID == 0 {
		return
	}
	sh := c.shardFor(partID)
	sh.mu.Lock()
	head := sh.byPart[partID]
	if head == nil {
		sh.mu.Unlock()
		return
	}
	delete(sh.byPart, partID)
	var freed int64
	var removed int64
	for e := head; e != nil; {
		next := e.partNext
		delete(sh.entries, e.key)
		sh.unlinkLRU(e)
		e.partPrev, e.partNext = nil, nil
		freed += e.bytes
		removed++
		e = next
	}
	sh.used -= freed
	sh.mu.Unlock()

	if freed > 0 {
		c.used.Add(-freed)
		c.entries.Add(-removed)
		c.invalidations.Add(removed)
		if c.pool != nil {
			c.pool.Release(freed)
		}
	}
}

// EvictBytes implements mem.Evictor, reclaiming at least target bytes from the
// coldest entries across shards and releasing them from the linked BytePool.
func (c *ResultCache) EvictBytes(target int64) int64 {
	if c == nil || target <= 0 {
		return 0
	}
	return c.evict(target)
}

// Clear drops every cached entry and releases all charged bytes.
func (c *ResultCache) Clear() {
	if c == nil {
		return
	}
	var totalFreed, totalRemoved int64
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		if len(sh.entries) > 0 {
			totalRemoved += int64(len(sh.entries))
			totalFreed += sh.used
			sh.entries = nil
			sh.byPart = nil
			sh.head = nil
			sh.tail = nil
			sh.used = 0
		}
		sh.mu.Unlock()
	}
	if totalFreed > 0 {
		c.used.Add(-totalFreed)
		c.entries.Add(-totalRemoved)
		c.evictions.Add(totalRemoved)
		if c.pool != nil {
			c.pool.Release(totalFreed)
		}
	}
}

func (c *ResultCache) evict(target int64) int64 {
	var reclaimed int64
	start := int(c.evictCursor.Add(1)) & (resultCacheShards - 1)
	// Sweep shards round-robin, popping LRU tails until target is satisfied
	// or a full pass over all shards finds nothing left to evict.
	for reclaimed < target {
		progressed := false
		for step := 0; step < resultCacheShards && reclaimed < target; step++ {
			sh := &c.shards[(start+step)&(resultCacheShards-1)]
			sh.mu.Lock()
			if sh.tail == nil {
				sh.mu.Unlock()
				continue
			}
			// Pop up to 4 oldest entries from this shard per visit to amortize
			// lock cost without starving other shards.
			var shardFreed, shardRemoved int64
			for popped := 0; popped < 4 && sh.tail != nil && reclaimed+shardFreed < target; popped++ {
				e := sh.tail
				delete(sh.entries, e.key)
				sh.unlinkLRU(e)
				sh.unlinkPart(e)
				sh.used -= e.bytes
				shardFreed += e.bytes
				shardRemoved++
			}
			sh.mu.Unlock()

			if shardFreed > 0 {
				progressed = true
				reclaimed += shardFreed
				c.used.Add(-shardFreed)
				c.entries.Add(-shardRemoved)
				c.evictions.Add(shardRemoved)
				if c.pool != nil {
					c.pool.Release(shardFreed)
				}
			}
		}
		if !progressed {
			break
		}
	}
	return reclaimed
}

func (sh *resultCacheShard) pushFront(e *resultCacheEntry) {
	e.prev = nil
	e.next = sh.head
	if sh.head != nil {
		sh.head.prev = e
	} else {
		sh.tail = e
	}
	sh.head = e
}

func (sh *resultCacheShard) moveToFront(e *resultCacheEntry) {
	if sh.head == e {
		return
	}
	sh.unlinkLRU(e)
	sh.pushFront(e)
}

func (sh *resultCacheShard) unlinkLRU(e *resultCacheEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		sh.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		sh.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func (sh *resultCacheShard) linkPart(e *resultCacheEntry) {
	partID := e.key.partID
	old := sh.byPart[partID]
	e.partPrev = nil
	e.partNext = old
	if old != nil {
		old.partPrev = e
	}
	sh.byPart[partID] = e
}

func (sh *resultCacheShard) unlinkPart(e *resultCacheEntry) {
	if e.partPrev != nil {
		e.partPrev.partNext = e.partNext
	} else {
		if e.partNext != nil {
			sh.byPart[e.key.partID] = e.partNext
		} else {
			delete(sh.byPart, e.key.partID)
		}
	}
	if e.partNext != nil {
		e.partNext.partPrev = e.partPrev
	}
	e.partPrev, e.partNext = nil, nil
}
