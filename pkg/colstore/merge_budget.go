package colstore

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// ErrMergeMemory reports a range that cannot fit even without competing
// merges. Waiting for another range to finish would never make it fit.
var ErrMergeMemory = errors.New("colstore: insufficient merge memory")

// MergeMemoryError reports the bytes needed for a merge and the server limit.
type MergeMemoryError struct {
	Need, Limit int64
	run         uint64
}

func (e *MergeMemoryError) Error() string {
	return fmt.Sprintf("%v: need %d bytes, storage.merge_memory allows %d", ErrMergeMemory, e.Need, e.Limit)
}

func (e *MergeMemoryError) Unwrap() error { return ErrMergeMemory }

// defaultLoneRewriteLimit caps how many lone flushed runs are rewritten at
// once across stores sharing a MergeBudget. Two rewrites overlap CPU encoding
// with disk write/sync while bounding concurrent writer, word-index, and zstd
// working sets.
const defaultLoneRewriteLimit = 2

func defaultLoneRewriteSlots() int {
	return min(defaultLoneRewriteLimit, max(1, runtime.GOMAXPROCS(0)))
}

type rewriteWaiter struct {
	wake     func()
	enqueued bool
}

// MergePolicy holds live-reloadable background merge scheduling controls shared
// across stores that use the same MergeBudget. Zero fields inherit store or
// server defaults.
type MergePolicy struct {
	FanIn              int
	MaxConcurrent      int
	Backlog            int
	BoostWorkers       int
	LoneRewriteWorkers int
	DeferWordIndexTier int
}

// MergeBudget limits the bytes reserved by range merges and their dictionaries
// across stores. Closing a store cancels only its own waiters. Live byte
// reservations delegate to pool (typically mem.RootPool.Merge) while gate
// preserves FIFO waiter fairness across live memory limit changes.
type MergeBudget struct {
	policy   atomic.Pointer[MergePolicy]
	limitGen atomic.Uint64
	limit    int64
	pool     *mem.BytePool
	gate     *semaphore.Weighted
	released chan struct{}
	// A partition change may need memory held by a range of another
	// store that is yielding to flushes. Let all holders drain together.
	draining atomic.Int64

	// Lone flushed-run rewrites (tier-0 single-run merges) are bounded apart
	// from multi-run merges so many single-flush partitions do not allocate
	// dozens of concurrent writer, word-index, and zstd working sets at once.
	rewriteMu      sync.Mutex
	rewriteLimit   int
	rewriteActive  int
	rewriteWaiters []*rewriteWaiter
}

// NewMergeBudget creates a standalone budget in bytes. Zero selects a quarter
// of available memory, capped at 1 GiB per logical processor. Servers should
// use NewMergeBudgetWithPool(rootPool.Merge) so compaction shares the unified
// process memory ceiling.
func NewMergeBudget(bytes int64) *MergeBudget {
	if bytes <= 0 {
		bytes = defaultMergeMemory(runtime.GOMAXPROCS(0), physicalMemory())
	}
	return NewMergeBudgetWithPool(mem.NewBytePool("merge", bytes))
}

// NewMergeBudgetWithPool creates a MergeBudget backed by pool (typically
// mem.RootPool.Merge) so live merge reservations are accounted in pool.Used()
// and bounded by pool.ElasticLimit() while retaining FIFO waiter fairness and
// partition-drain coordination. A nil pool falls back to NewMergeBudget(0).
func NewMergeBudgetWithPool(pool *mem.BytePool) *MergeBudget {
	if pool == nil {
		return NewMergeBudget(0)
	}
	limit := pool.ElasticLimit()
	if limit <= 0 {
		limit = defaultMergeMemory(runtime.GOMAXPROCS(0), physicalMemory())
	}
	return &MergeBudget{
		limit:        limit,
		pool:         pool,
		gate:         semaphore.NewWeighted(1),
		released:     make(chan struct{}, 1),
		rewriteLimit: defaultLoneRewriteSlots(),
	}
}

func defaultMergeMemory(cores int, memory uint64) int64 {
	if memory == 0 {
		memory = uint64(cores) * unknownMemoryPerCore
	}
	return max(1, min(int64(memory/4), int64(cores)<<30))
}

// MergeMemoryBudget returns the shared budget or makes a private one from
// the store's settings.
func (opts StoreOptions) MergeMemoryBudget() *MergeBudget {
	if opts.MergeBudget != nil {
		return opts.MergeBudget
	}
	n := opts.MergeMemory
	if n == 0 && opts.MergeBlocks > 0 {
		n = int64(opts.MergeBlocks) * mergeBlockBytes
	}
	return NewMergeBudget(n)
}

// Pool returns the underlying mem.BytePool, or nil.
func (b *MergeBudget) Pool() *mem.BytePool {
	if b == nil {
		return nil
	}
	return b.pool
}

// Limit returns the maximum capacity in bytes, including any elastic headroom
// borrowable from idle pools.
func (b *MergeBudget) Limit() int64 {
	if b == nil {
		return 0
	}
	if b.pool != nil {
		if pl := b.pool.ElasticLimit(); pl > 0 {
			return pl
		}
	}
	return b.limit
}

// BaseLimit returns the guaranteed non-borrowed capacity in bytes. Single-range
// planning fits each individual range within BaseLimit so concurrent queries
// never starve or deadlock an in-flight merge range.
func (b *MergeBudget) BaseLimit() int64 {
	if b == nil {
		return 0
	}
	if b.pool != nil {
		if pl := b.pool.Limit(); pl > 0 {
			return pl
		}
	}
	return b.limit
}

// Used returns the bytes currently reserved across all stores sharing b.
func (b *MergeBudget) Used() int64 {
	if b == nil || b.pool == nil {
		return 0
	}
	return b.pool.Used()
}

// Peak returns the highest Used() byte count observed on b.
func (b *MergeBudget) Peak() int64 {
	if b == nil || b.pool == nil {
		return 0
	}
	return b.pool.Peak()
}

// Policy returns the current live-reloadable MergePolicy.
func (b *MergeBudget) Policy() MergePolicy {
	if b == nil {
		return MergePolicy{}
	}
	if p := b.policy.Load(); p != nil {
		return *p
	}
	return MergePolicy{}
}

// SetPolicy publishes a new MergePolicy for all stores sharing b.
func (b *MergeBudget) SetPolicy(c MergePolicy) {
	if b == nil {
		return
	}
	b.policy.Store(&c)
	b.limitGen.Add(1)
	b.setLoneRewriteLimit(c.LoneRewriteWorkers)
}

// NotifyLimitChanged wakes any waiter blocked on memory and advances the
// generation counter so stale MergeMemoryErrors retry after a live resize.
func (b *MergeBudget) NotifyLimitChanged() {
	if b == nil {
		return
	}
	b.limitGen.Add(1)
	select {
	case b.released <- struct{}{}:
	default:
	}
}

// Generation returns the monotonic policy/limit revision counter of b.
func (b *MergeBudget) Generation() uint64 {
	if b == nil {
		return 0
	}
	return b.limitGen.Load()
}

func (b *MergeBudget) acquire(ctx context.Context, n int64) error {
	if b == nil {
		return nil
	}
	limit := b.Limit()
	if n < 0 || n > limit {
		return &MergeMemoryError{Need: n, Limit: limit}
	}
	if n == 0 {
		return nil
	}
	// Serialize the head waiter rather than holding semaphore weight for the
	// reservation lifetime so live limit resizes take effect immediately.
	if err := b.gate.Acquire(ctx, 1); err != nil {
		return err
	}
	defer b.gate.Release(1)
	if b.reserve(n) {
		return nil
	}
	return b.acquirePoolSlow(ctx, n)
}

// reserve enforces b.limit even when backed by an unbounded accounting pool.
// Callers hold b.gate.
func (b *MergeBudget) reserve(n int64) bool {
	if b.pool.Limit() <= 0 && b.pool.Used() > b.limit-n {
		return false
	}
	return b.pool.TryReserve(n)
}

//go:noinline
func (b *MergeBudget) acquirePoolSlow(ctx context.Context, n int64) error {
	// External reservations on b.pool (e.g. StorageIOBudget) and donor headroom
	// changes do not signal b.released, so keep a periodic fallback wakeup.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if limit := b.Limit(); n > limit {
			return &MergeMemoryError{Need: n, Limit: limit}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.released:
		case <-tick.C:
		}
		if b.reserve(n) {
			return nil
		}
	}
}

// TryAcquire reserves bytes without waiting. A merge that already holds
// memory must never wait for more while other merges may do the same.
func (b *MergeBudget) TryAcquire(bytes int64) bool {
	if b == nil {
		return true
	}
	if bytes < 0 || bytes > b.Limit() {
		return false
	}
	if bytes == 0 {
		return true
	}
	if !b.gate.TryAcquire(1) {
		return false
	}
	ok := b.reserve(bytes)
	b.gate.Release(1)
	return ok
}

// Release returns the bytes of a successful reservation and wakes the head waiter.
func (b *MergeBudget) Release(bytes int64) {
	if b == nil || bytes <= 0 {
		return
	}
	b.pool.Release(bytes)
	select {
	case b.released <- struct{}{}:
	default:
	}
}

func (b *MergeBudget) setLoneRewriteLimit(limit int) {
	b.rewriteMu.Lock()
	b.rewriteLimit = limit
	b.wakeRewritesLocked()
}

// tryAcquireRewrite claims a concurrency slot for a lone flushed-run rewrite.
// When all slots are busy, w is registered to be kicked once a slot frees.
func (b *MergeBudget) tryAcquireRewrite(w *rewriteWaiter) bool {
	b.rewriteMu.Lock()
	limit := b.rewriteLimit
	if limit <= 0 {
		limit = defaultLoneRewriteSlots()
	}
	if b.rewriteActive < limit {
		b.rewriteActive++
		b.rewriteMu.Unlock()
		return true
	}
	if w != nil && !w.enqueued {
		w.enqueued = true
		b.rewriteWaiters = append(b.rewriteWaiters, w)
	}
	b.rewriteMu.Unlock()
	return false
}

// releaseRewrite frees a lone flushed-run rewrite slot and wakes waiting stores.
func (b *MergeBudget) releaseRewrite() {
	b.rewriteMu.Lock()
	b.rewriteActive--
	b.wakeRewritesLocked()
}

func (b *MergeBudget) wakeRewritesLocked() {
	var wakeBuf [8]func()
	wake := wakeBuf[:0]
	for _, w := range b.rewriteWaiters {
		w.enqueued = false
		wake = append(wake, w.wake)
	}
	clear(b.rewriteWaiters)
	b.rewriteWaiters = b.rewriteWaiters[:0]
	b.rewriteMu.Unlock()
	for _, fn := range wake {
		fn()
	}
}

// cancelRewrite removes a closing store's waiter from the rewrite queue.
func (b *MergeBudget) cancelRewrite(w *rewriteWaiter) {
	if w == nil {
		return
	}
	b.rewriteMu.Lock()
	if w.enqueued {
		for i, cur := range b.rewriteWaiters {
			if cur == w {
				last := len(b.rewriteWaiters) - 1
				b.rewriteWaiters[i] = b.rewriteWaiters[last]
				b.rewriteWaiters[last] = nil
				b.rewriteWaiters = b.rewriteWaiters[:last]
				break
			}
		}
		w.enqueued = false
	}
	b.rewriteMu.Unlock()
}
