package wordexp

import (
	"sync"
	"sync/atomic"
)

// Counter counts the rows of one block that a query selects; one serves one
// goroutine.
type Counter func(b *Block) int

// Counters returns the counter of the goroutine numbered slot. A variant
// keeps the memory of each slot between queries, as the executor's
// workers keep theirs.
type Counters func(slot int) Counter

// slots keeps one worker of type T per goroutine number.
type slots[T any] struct {
	mu sync.Mutex
	ws []*T
}

func (s *slots[T]) get(k int, make func() *T) *T {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.ws) <= k {
		s.ws = append(s.ws, nil)
	}
	if s.ws[k] == nil {
		s.ws[k] = make()
	}

	return s.ws[k]
}

// Run counts the rows the query selects in the blocks listed, on workers
// goroutines that take blocks in turn, each with a counter of its own.
func Run(s *Store, blocks []int, workers int, newCounter Counters) int {
	if workers <= 1 {
		count := newCounter(0)
		total := 0
		for _, i := range blocks {
			total += count(s.Blocks[i])
		}

		return total
	}
	var (
		next  atomic.Int64
		total atomic.Int64
		wg    sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			count := newCounter(w)
			sum := 0
			for {
				k := int(next.Add(1) - 1)
				if k >= len(blocks) {
					break
				}
				sum += count(s.Blocks[blocks[k]])
			}
			total.Add(int64(sum))
		}()
	}
	wg.Wait()

	return int(total.Load())
}

// AllBlocks lists every block of the store.
func AllBlocks(s *Store) []int {
	out := make([]int, len(s.Blocks))
	for i := range out {
		out[i] = i
	}

	return out
}

// Today is the scan of today in one of two states of the server: with the
// token filters probed for every block (a query's first run), or with the
// blocks it found no row in remembered, as the part's misses keep them for
// a repeated query, so that only blocks with a match are read.
type Today struct {
	Plan *Plan0
	// Steady lists the blocks with a match; nil probes every block.
	Steady []int
	ws     slots[worker0]
}

// Counter returns the counter of one goroutine: probe the filters when the
// scan is not steady, then decode and match.
func (t *Today) Counter(slot int) Counter {
	w := t.ws.get(slot, func() *worker0 { return &worker0{} })
	probe := t.Steady == nil

	return func(b *Block) int {
		if probe && !t.Plan.mayHold(b) {
			return 0
		}

		return w.count(t.Plan, b)
	}
}

// Blocks returns the blocks the scan visits.
func (t *Today) Blocks(s *Store) []int {
	if t.Steady != nil {
		return t.Steady
	}

	return AllBlocks(s)
}

// MatchingBlocks returns the blocks in which the plan selects a row.
func MatchingBlocks(s *Store, p *Plan0) []int {
	t := &Today{Plan: p}
	count := t.Counter(0)
	out := []int{}
	for i, b := range s.Blocks {
		if count(b) > 0 {
			out = append(out, i)
		}
	}

	return out
}

// FilteredBlocks returns the blocks whose token filters admit the plan.
func FilteredBlocks(s *Store, p *Plan0) []int {
	out := []int{}
	for i, b := range s.Blocks {
		if p.mayHold(b) {
			out = append(out, i)
		}
	}

	return out
}
