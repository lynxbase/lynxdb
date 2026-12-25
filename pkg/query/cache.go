package query

import (
	"container/list"
	"sync"
)

// Compiling depends on the query text and its options alone: relative times
// stay symbolic until execution and source schemas are discovered at read
// time. A compiled plan therefore never goes stale, and plans are cached by
// text and options.
const (
	// planCacheEntries bounds the number of cached plans.
	planCacheEntries = 1024
	// planCacheMaxQuery is the longest query text whose plan is cached; it
	// bounds the memory an entry holds.
	planCacheMaxQuery = 2 << 10
)

// planKey identifies a plan by the text and options it was compiled from.
type planKey struct {
	src  string
	opts Options
}

type cachedPlan struct {
	key planKey
	c   *Compiled
}

type planCache struct {
	mu sync.Mutex
	// fast holds DefaultSource == "" entries partitioned by Dialect and
	// Unordered so common lookups hit runtime.mapaccess2_faststr without
	// hashing a composite key.
	fast    [6]map[string]*list.Element
	entries map[planKey]*list.Element
	// order holds *cachedPlan values, most recently used first.
	order list.List
	max   int
}

func fastBucket(opts Options) (int, bool) {
	if opts.DefaultSource != "" || opts.Dialect > DialectAuto {
		return 0, false
	}
	b := int(opts.Dialect)
	if opts.Unordered {
		b += 3
	}
	return b, true
}

var plans = &planCache{entries: map[planKey]*list.Element{}, max: planCacheEntries}

func (c *planCache) get(key planKey) (*Compiled, bool) {
	c.mu.Lock()
	var (
		e  *list.Element
		ok bool
	)
	if b, useFast := fastBucket(key.opts); useFast {
		e, ok = c.fast[b][key.src]
	} else {
		e, ok = c.entries[key]
	}
	if !ok {
		c.mu.Unlock()
		return nil, false
	}
	c.order.MoveToFront(e)
	res := e.Value.(*cachedPlan).c
	c.mu.Unlock()
	return res, true
}

func (c *planCache) put(key planKey, compiled *Compiled) {
	if len(key.src) > planCacheMaxQuery {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if b, useFast := fastBucket(key.opts); useFast {
		if _, ok := c.fast[b][key.src]; ok {
			return
		}
		if c.fast[b] == nil {
			c.fast[b] = map[string]*list.Element{}
		}
		c.fast[b][key.src] = c.order.PushFront(&cachedPlan{key: key, c: compiled})
	} else {
		if _, ok := c.entries[key]; ok {
			return
		}
		if c.entries == nil {
			c.entries = map[planKey]*list.Element{}
		}
		c.entries[key] = c.order.PushFront(&cachedPlan{key: key, c: compiled})
	}
	for c.order.Len() > c.max {
		last := c.order.Back()
		c.order.Remove(last)
		lk := last.Value.(*cachedPlan).key
		if b, useFast := fastBucket(lk.opts); useFast {
			delete(c.fast[b], lk.src)
		} else {
			delete(c.entries, lk)
		}
	}
}
