package objstore

import (
	"context"
	"sync"
	"sync/atomic"
)

// IOStats accumulates per-query object-store and tiered-cache I/O counters.
// All fields are safe for concurrent updates across worker goroutines, and
// helper methods treat a nil receiver as a zero-cost no-op.
//
// Cache counters (L1*, NVMe*, SingleflightDedupedBlocks) serve the tiered L1/L2
// cache and query profile plumbing (#393, #400, #409).
type IOStats struct {
	S3GetsTotal               atomic.Int64
	S3BytesFetched            atomic.Int64
	CoalescedHoleBytes        atomic.Int64
	S3WaitNS                  atomic.Int64
	S3RetriesTotal            atomic.Int64
	S3HedgesWon               atomic.Int64
	L1HitBytes                atomic.Int64
	L1HitBlocks               atomic.Int64
	L1MissBlocks              atomic.Int64
	NVMeCacheHitBytes         atomic.Int64
	NVMeCacheHitBlocks        atomic.Int64
	NVMeCacheMissBlocks       atomic.Int64
	NVMeWaitNS                atomic.Int64
	SingleflightDedupedBlocks atomic.Int64
}

// IOStatsSnapshot holds a plain-value point-in-time copy of IOStats suitable
// for JSON serialization in query metadata (#409).
type IOStatsSnapshot struct {
	S3GetsTotal               int64   `json:"s3_gets_total"`
	S3BytesFetched            int64   `json:"s3_bytes_fetched"`
	CoalescedHoleBytes        int64   `json:"coalesced_hole_bytes"`
	S3WaitMS                  float64 `json:"s3_wait_ms"`
	S3RetriesTotal            int64   `json:"s3_retries_total"`
	S3HedgesWon               int64   `json:"s3_hedges_won"`
	L1HitBytes                int64   `json:"l1_hit_bytes"`
	L1HitBlocks               int64   `json:"l1_hit_blocks"`
	L1MissBlocks              int64   `json:"l1_miss_blocks"`
	NVMeCacheHitBytes         int64   `json:"nvme_cache_hit_bytes"`
	NVMeCacheHitBlocks        int64   `json:"nvme_cache_hit_blocks"`
	NVMeCacheMissBlocks       int64   `json:"nvme_cache_miss_blocks"`
	NVMeWaitMS                float64 `json:"nvme_wait_ms"`
	SingleflightDedupedBlocks int64   `json:"singleflight_deduped_blocks"`
}

type ioStatsContextKey struct{}

// WithIOStats attaches st to ctx so object-store and cache readers can record
// per-query I/O counters without changing intermediate call signatures.
func WithIOStats(ctx context.Context, st *IOStats) context.Context {
	if st == nil {
		return ctx
	}

	return context.WithValue(ctx, ioStatsContextKey{}, st)
}

// IOStatsFrom returns the IOStats attached to ctx, or nil if none is present.
func IOStatsFrom(ctx context.Context) *IOStats {
	if ctx == nil {
		return nil
	}
	st, _ := ctx.Value(ioStatsContextKey{}).(*IOStats)

	return st
}

// RecordGet increments S3GetsTotal by 1 and adds bytes and waitNS.
func (s *IOStats) RecordGet(bytes, waitNS int64) {
	if s == nil {
		return
	}
	s.S3GetsTotal.Add(1)
	if bytes > 0 {
		s.S3BytesFetched.Add(bytes)
	}
	if waitNS > 0 {
		s.S3WaitNS.Add(waitNS)
	}
}

// AddWaitNS adds waitNS to S3WaitNS.
func (s *IOStats) AddWaitNS(waitNS int64) {
	if s == nil || waitNS <= 0 {
		return
	}
	s.S3WaitNS.Add(waitNS)
}

// AddCoalescedHoleBytes records extra gap bytes fetched during range coalescing.
func (s *IOStats) AddCoalescedHoleBytes(bytes int64) {
	if s == nil || bytes <= 0 {
		return
	}
	s.CoalescedHoleBytes.Add(bytes)
}

// AddRetry increments S3RetriesTotal by 1.
func (s *IOStats) AddRetry() {
	if s == nil {
		return
	}
	s.S3RetriesTotal.Add(1)
}

// AddHedgeWon increments S3HedgesWon by 1.
func (s *IOStats) AddHedgeWon() {
	if s == nil {
		return
	}
	s.S3HedgesWon.Add(1)
}

// Snapshot captures an atomic field-by-field snapshot of s.
func (s *IOStats) Snapshot() IOStatsSnapshot {
	if s == nil {
		return IOStatsSnapshot{}
	}

	return IOStatsSnapshot{
		S3GetsTotal:               s.S3GetsTotal.Load(),
		S3BytesFetched:            s.S3BytesFetched.Load(),
		CoalescedHoleBytes:        s.CoalescedHoleBytes.Load(),
		S3WaitMS:                  float64(s.S3WaitNS.Load()) / 1e6,
		S3RetriesTotal:            s.S3RetriesTotal.Load(),
		S3HedgesWon:               s.S3HedgesWon.Load(),
		L1HitBytes:                s.L1HitBytes.Load(),
		L1HitBlocks:               s.L1HitBlocks.Load(),
		L1MissBlocks:              s.L1MissBlocks.Load(),
		NVMeCacheHitBytes:         s.NVMeCacheHitBytes.Load(),
		NVMeCacheHitBlocks:        s.NVMeCacheHitBlocks.Load(),
		NVMeCacheMissBlocks:       s.NVMeCacheMissBlocks.Load(),
		NVMeWaitMS:                float64(s.NVMeWaitNS.Load()) / 1e6,
		SingleflightDedupedBlocks: s.SingleflightDedupedBlocks.Load(),
	}
}

// Empty reports whether s is nil or all counters are zero.
func (s *IOStats) Empty() bool {
	if s == nil {
		return true
	}

	return s.S3GetsTotal.Load() == 0 &&
		s.S3BytesFetched.Load() == 0 &&
		s.CoalescedHoleBytes.Load() == 0 &&
		s.S3WaitNS.Load() == 0 &&
		s.S3RetriesTotal.Load() == 0 &&
		s.S3HedgesWon.Load() == 0 &&
		s.L1HitBytes.Load() == 0 &&
		s.L1HitBlocks.Load() == 0 &&
		s.L1MissBlocks.Load() == 0 &&
		s.NVMeCacheHitBytes.Load() == 0 &&
		s.NVMeCacheHitBlocks.Load() == 0 &&
		s.NVMeCacheMissBlocks.Load() == 0 &&
		s.NVMeWaitNS.Load() == 0 &&
		s.SingleflightDedupedBlocks.Load() == 0
}

// QueryLimiter bounds concurrent in-flight object-store requests for a single
// query so wide analytical scans cannot starve concurrent interactive queries.
type QueryLimiter struct {
	sem chan struct{}
}

// NewQueryLimiter creates a per-query concurrency limiter capped at maxInFlight
// concurrent requests. Values <= 0 return nil (unlimited per-query cap).
func NewQueryLimiter(maxInFlight int) *QueryLimiter {
	if maxInFlight <= 0 {
		return nil
	}

	return &QueryLimiter{sem: make(chan struct{}, maxInFlight)}
}

// Cap returns the concurrency ceiling of q, or 0 if q is nil.
func (q *QueryLimiter) Cap() int {
	if q == nil {
		return 0
	}

	return cap(q.sem)
}

// InFlight returns the number of active slots currently held on q.
func (q *QueryLimiter) InFlight() int {
	if q == nil {
		return 0
	}

	return len(q.sem)
}

// Acquire claims one slot on q or returns ctx.Err() if ctx is canceled first.
func (q *QueryLimiter) Acquire(ctx context.Context) error {
	if q == nil {
		return nil
	}
	select {
	case q.sem <- struct{}{}:
		return nil
	default:
	}
	select {
	case q.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Release frees one slot previously claimed on q.
func (q *QueryLimiter) Release() {
	if q == nil {
		return
	}
	<-q.sem
}

type queryLimiterContextKey struct{}

// WithQueryLimiter attaches ql to ctx so object-store calls made during query
// execution obey per-query concurrency isolation.
func WithQueryLimiter(ctx context.Context, ql *QueryLimiter) context.Context {
	if ql == nil {
		return ctx
	}

	return context.WithValue(ctx, queryLimiterContextKey{}, ql)
}

// QueryLimiterFrom returns the QueryLimiter attached to ctx, or nil if none is set.
func QueryLimiterFrom(ctx context.Context) *QueryLimiter {
	if ctx == nil {
		return nil
	}
	ql, _ := ctx.Value(queryLimiterContextKey{}).(*QueryLimiter)

	return ql
}

const (
	defaultCoalesceMaxRangeBytes = 8 << 20 // 8 MiB
)

type rangeOrderItem struct {
	origIdx int
	r       ByteRange
}

type coalescedGroupItem struct {
	origIdx int
	relOff  int64
	length  int64
}

type coalescedGroup struct {
	span      ByteRange
	holeBytes int64
	items     []coalescedGroupItem
}

// PlanCoalescedRanges merges adjacent or overlapping ByteRanges for a single
// object using maxGapBytes, maxRangeBytes (defaults to 8 MiB if <= 0), and a
// 50% maximum hole ratio. It is shared by MemStore, FaultStore, and s3.Client.
func PlanCoalescedRanges(ranges []ByteRange, maxGapBytes, maxRangeBytes int64) ([]coalescedGroup, error) {
	if len(ranges) == 0 {
		return nil, nil
	}
	if maxRangeBytes <= 0 {
		maxRangeBytes = defaultCoalesceMaxRangeBytes
	}
	if maxGapBytes < 0 {
		maxGapBytes = 0
	}

	var stackOrder [64]rangeOrderItem
	var order []rangeOrderItem
	if len(ranges) <= len(stackOrder) {
		order = stackOrder[:len(ranges)]
	} else {
		order = make([]rangeOrderItem, len(ranges))
	}
	for i, r := range ranges {
		if r.Offset < 0 || r.Length <= 0 {
			return nil, ErrInvalidRange
		}
		order[i] = rangeOrderItem{origIdx: i, r: r}
	}

	// Insertion sort handles small batches (<= 64) with zero allocations and
	// minimal branching; shell-style gap sort handles larger slices cleanly.
	sortRangeOrderItems(order)

	groups := make([]coalescedGroup, 0, len(order))
	cur := coalescedGroup{
		span: order[0].r,
		items: []coalescedGroupItem{{
			origIdx: order[0].origIdx,
			relOff:  0,
			length:  order[0].r.Length,
		}},
	}

	for i := 1; i < len(order); i++ {
		next := order[i]
		curEnd := cur.span.Offset + cur.span.Length
		nextEnd := next.r.Offset + next.r.Length

		gap := next.r.Offset - curEnd
		if gap < 0 {
			gap = 0
		}
		mergedEnd := max(curEnd, nextEnd)
		mergedLen := mergedEnd - cur.span.Offset
		mergedHoles := cur.holeBytes + gap

		if gap <= maxGapBytes && mergedLen <= maxRangeBytes && mergedHoles*2 <= mergedLen {
			cur.span.Length = mergedLen
			cur.holeBytes = mergedHoles
			cur.items = append(cur.items, coalescedGroupItem{
				origIdx: next.origIdx,
				relOff:  next.r.Offset - cur.span.Offset,
				length:  next.r.Length,
			})

			continue
		}

		groups = append(groups, cur)
		cur = coalescedGroup{
			span: next.r,
			items: []coalescedGroupItem{{
				origIdx: next.origIdx,
				relOff:  0,
				length:  next.r.Length,
			}},
		}
	}
	groups = append(groups, cur)

	return groups, nil
}

func sortRangeOrderItems(items []rangeOrderItem) {
	n := len(items)
	for gap := n / 2; gap > 0; gap /= 2 {
		for i := gap; i < n; i++ {
			tmp := items[i]
			j := i
			for j >= gap && rangeOrderLess(tmp, items[j-gap]) {
				items[j] = items[j-gap]
				j -= gap
			}
			items[j] = tmp
		}
	}
}

func rangeOrderLess(a, b rangeOrderItem) bool {
	if a.r.Offset != b.r.Offset {
		return a.r.Offset < b.r.Offset
	}
	if a.r.Length != b.r.Length {
		return a.r.Length < b.r.Length
	}

	return a.origIdx < b.origIdx
}

// ExecuteCoalescedGroups runs getSpan for each group and invokes onRange under a
// callback mutex so callers can safely collect results without synchronization.
func ExecuteCoalescedGroups(
	ctx context.Context,
	store Store,
	key string,
	ranges []ByteRange,
	opts GetOptions,
	onRange func(idx int, data []byte) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ranges) == 0 {
		return nil
	}
	groups, err := PlanCoalescedRanges(ranges, opts.Class.CoalesceGapBytes(), defaultCoalesceMaxRangeBytes)
	if err != nil {
		return err
	}

	st := IOStatsFrom(ctx)
	if len(groups) == 1 {
		g := groups[0]
		buf := make([]byte, g.span.Length)
		if _, err := store.GetRange(ctx, key, g.span, buf, opts); err != nil {
			return err
		}
		st.AddCoalescedHoleBytes(g.holeBytes)
		for _, it := range g.items {
			if err := onRange(it.origIdx, buf[it.relOff:it.relOff+it.length]); err != nil {
				return err
			}
		}

		return nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		cbMu     sync.Mutex
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	workers := min(len(groups), 8)
	workCh := make(chan coalescedGroup, len(groups))
	for _, g := range groups {
		workCh <- g
	}
	close(workCh)

	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			var scratch []byte
			for g := range workCh {
				if ctx.Err() != nil {
					return
				}
				if int64(cap(scratch)) < g.span.Length {
					scratch = make([]byte, g.span.Length)
				} else {
					scratch = scratch[:g.span.Length]
				}
				if _, err := store.GetRange(ctx, key, g.span, scratch, opts); err != nil {
					setErr(err)

					return
				}
				st.AddCoalescedHoleBytes(g.holeBytes)
				cbMu.Lock()
				for _, it := range g.items {
					if ctx.Err() != nil {
						cbMu.Unlock()

						return
					}
					if err := onRange(it.origIdx, scratch[it.relOff:it.relOff+it.length]); err != nil {
						cbMu.Unlock()
						setErr(err)

						return
					}
				}
				cbMu.Unlock()
			}
		}()
	}
	wg.Wait()

	return firstErr
}
