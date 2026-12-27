package objstore

import (
	"context"
	"sync/atomic"
)

// IOStats accumulates per-query object-store and tiered-cache I/O counters.
// All fields are safe for concurrent updates across worker goroutines, and
// helper methods treat a nil receiver as a zero-cost no-op.
//
// Cache counters (L1*, NVMe*, SingleflightDedupedBlocks) serve the tiered L1/L2
// cache and query profile plumbing (#393, #400, #409).
type IOStats struct {
	S3PartsRead               atomic.Int64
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
	S3PartsRead               int64   `json:"s3_parts_read"`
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

// Empty reports whether all counters in s are zero.
func (s IOStatsSnapshot) Empty() bool {
	return s.S3PartsRead == 0 &&
		s.S3GetsTotal == 0 &&
		s.S3BytesFetched == 0 &&
		s.CoalescedHoleBytes == 0 &&
		s.S3WaitMS == 0 &&
		s.S3RetriesTotal == 0 &&
		s.S3HedgesWon == 0 &&
		s.L1HitBytes == 0 &&
		s.L1HitBlocks == 0 &&
		s.L1MissBlocks == 0 &&
		s.NVMeCacheHitBytes == 0 &&
		s.NVMeCacheHitBlocks == 0 &&
		s.NVMeCacheMissBlocks == 0 &&
		s.NVMeWaitMS == 0 &&
		s.SingleflightDedupedBlocks == 0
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

// RecordPartRead increments S3PartsRead by 1 when a query accesses a cold S3 part.
func (s *IOStats) RecordPartRead() {
	if s == nil {
		return
	}
	s.S3PartsRead.Add(1)
}

// RecordGet increments S3GetsTotal by 1 and adds bytes and waitNS.
func (s *IOStats) RecordGet(bytes, waitNS int64) {
	if s == nil {
		return
	}
	s.S3GetsTotal.Add(1)
	s.AddFetchedBytes(bytes)
	if waitNS > 0 {
		s.S3WaitNS.Add(waitNS)
	}
}

// AddFetchedBytes records additional response-body bytes read by a successful
// GET without incrementing its request count (for example, a discarded prefix).
func (s *IOStats) AddFetchedBytes(bytes int64) {
	if s != nil && bytes > 0 {
		s.S3BytesFetched.Add(bytes)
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
		S3PartsRead:               s.S3PartsRead.Load(),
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

	return s.S3PartsRead.Load() == 0 &&
		s.S3GetsTotal.Load() == 0 &&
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
