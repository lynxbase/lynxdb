package part

import (
	"slices"
	"sync/atomic"
)

// Misses holds the blocks of a part that are known to hold no row passing
// one condition, plus time bounds and sparse selections established by
// newest-first scans of the immutable rows.
type Misses struct {
	positions atomic.Pointer[matchSlots]
	latest    atomic.Pointer[[]atomic.Int64]
	words     []atomic.Uint64
	used      atomic.Uint64
}

type matchSlots [16]atomic.Pointer[blockMatches]

// blockMatches holds a complete selection of a few rows for one block.
type blockMatches struct {
	block int
	rows  []uint32
}

// MatchingRows returns the complete selection remembered for this block.
// The returned row numbers belong to the immutable part.
func (m *Misses) MatchingRows(block int) []uint32 {
	if table := m.positions.Load(); table != nil {
		if hit := table[block%len(table)].Load(); hit != nil && hit.block == block {
			return hit.rows
		}
	}
	return nil
}

// RememberRows keeps a sparse selection. A condition holds at most 16
// blocks of 32 positions each, independent of how many rows passed.
func (m *Misses) RememberRows(block int, rows []uint32) {
	if len(rows) == 0 || len(rows) > 32 {
		return
	}
	table := m.positions.Load()
	if table == nil {
		fresh := new(matchSlots)
		if m.positions.CompareAndSwap(nil, fresh) {
			table = fresh
		} else {
			table = m.positions.Load()
		}
	}
	slot := &table[block%len(table)]
	if hit := slot.Load(); hit == nil || hit.block != block {
		slot.Store(&blockMatches{block: block, rows: slices.Clone(rows)})
	}
}

// Has reports whether block is known to hold no such row.
func (m *Misses) Has(block int) bool {
	return m.words[block>>6].Load()&(1<<(block&63)) != 0
}

// Latest returns the last matching time learned for block, or its original
// upper bound. Zero represents an unknown bound and simply costs a scan.
func (m *Misses) Latest(block int, upper int64) int64 {
	if times := m.latest.Load(); times != nil {
		if t := (*times)[block].Load(); t != 0 {
			return min(upper, t)
		}
	}
	return upper
}

// SetLatest records an upper bound on the timestamps of matches in block.
func (m *Misses) SetLatest(block int, t int64) {
	times := m.latest.Load()
	if times == nil {
		newTimes := make([]atomic.Int64, len(m.words)*64)
		if m.latest.CompareAndSwap(nil, &newTimes) {
			times = &newTimes
		} else {
			times = m.latest.Load()
		}
	}
	(*times)[block].Store(t)
}

// Add notes that block holds no such row.
func (m *Misses) Add(block int) {
	m.words[block>>6].Or(1 << (block & 63))
}

// keptConditions bounds the conditions that a part remembers blocks for.
const keptConditions = 128

// Misses returns what the part has learned about the condition that key
// names. Whoever asks with one key must mean one condition on rows.
func (p *Part) Misses(key string) *Misses {
	now := p.missClock.Add(1)
	p.missMu.RLock()
	m := p.misses[key]
	p.missMu.RUnlock()
	if m != nil {
		m.used.Store(now)

		return m
	}
	p.missMu.Lock()
	defer p.missMu.Unlock()
	if m := p.misses[key]; m != nil {
		return m
	}
	if p.misses == nil {
		p.misses = map[string]*Misses{}
	}
	if len(p.misses) >= keptConditions {
		// The least recently asked for of a few gives way.
		oldest, seen := "", 0
		for k, other := range p.misses {
			if seen == 0 || other.used.Load() < p.misses[oldest].used.Load() {
				oldest = k
			}
			if seen++; seen == 8 {
				break
			}
		}
		delete(p.misses, oldest)
	}
	m = &Misses{words: make([]atomic.Uint64, (p.NumBlocks()+63)/64)}
	m.used.Store(now)
	p.misses[key] = m

	return m
}
