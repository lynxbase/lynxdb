package colstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// DefaultIngestBufferWaitTimeout is how long AppendRows waits for targeted
	// flushes to free ingest buffer headroom before returning ErrIngestBufferFull.
	DefaultIngestBufferWaitTimeout = 5 * time.Second

	// ingestMemoryFactor accounts for raw input plus shredded batch columns,
	// offsets, timestamps, and flush working memory (~2x input bytes).
	ingestMemoryFactor = 2

	// pressureMinInterval rate-limits proactive (75%) pressure callbacks so
	// sustained streams hovering above 75% do not scan all stores on every chunk.
	pressureMinInterval = 10 * time.Millisecond

	minRetryAfter = time.Second
	maxRetryAfter = 30 * time.Second
)

// ErrIngestBufferFull reports that the shared ingest buffer pool stayed at its
// limit until the wait timeout elapsed.
var ErrIngestBufferFull = errors.New("colstore: ingest buffer memory limit exceeded")

// IngestBufferFullError carries current pool occupancy and a suggested retry
// interval derived from recent committed flush throughput.
type IngestBufferFullError struct {
	Used       int64
	Limit      int64
	RetryAfter time.Duration
}

func (e *IngestBufferFullError) Error() string {
	return fmt.Sprintf("%v (used %d of %d bytes, retry after %s)",
		ErrIngestBufferFull, e.Used, e.Limit, e.RetryAfter.Round(time.Millisecond))
}

func (e *IngestBufferFullError) Unwrap() error { return ErrIngestBufferFull }

// IngestBudgetObserver receives wait and rejection observations from
// IngestBudget for Prometheus metrics.
type IngestBudgetObserver interface {
	ObserveIngestBufferWait(wait time.Duration)
	ObserveIngestRejected(reason string)
}

// IngestBudgetConfig configures a shared IngestBudget.
type IngestBudgetConfig struct {
	// Pool backs byte accounting (typically RootPool.Ingest). Nil disables caps.
	Pool *mem.BytePool
	// WaitTimeout bounds how long Reserve blocks when Pool is full.
	// Zero defaults to DefaultIngestBufferWaitTimeout (5s); a negative value
	// rejects immediately without waiting.
	WaitTimeout time.Duration
	// OnPressure triggers asynchronous flushes on the largest buffered stores
	// to reclaim at least targetBytes when usage crosses 75% of Limit.
	OnPressure func(targetBytes int64)
	// Observer optionally records backpressure wait durations and rejections.
	Observer IngestBudgetObserver
}

// IngestBudget coordinates buffered, unwritten, in-flight, and retained spare
// ingest memory across all Store instances under a shared mem.BytePool.
type IngestBudget struct {
	// Hot path cache line: read-mostly / atomic fields touched on every chunk.
	pool         *mem.BytePool
	waitTimeout  atomic.Int64 // nanoseconds; <= 0 rejects immediately
	waitersCount atomic.Int32
	flushRateBPS atomic.Int64 // EWMA bytes/sec of committed flushes
	lastPressure atomic.Int64 // unix nanos of last proactive pressure pass
	pressureBusy atomic.Bool
	onPressure   atomic.Pointer[func(targetBytes int64)]
	observer     atomic.Pointer[IngestBudgetObserver]

	// Cold path: only locked when callers block or wake on a full pool.
	mu         sync.Mutex
	releasedCh chan struct{}
}

// NewIngestBudget constructs a shared IngestBudget backed by cfg.Pool.
func NewIngestBudget(cfg IngestBudgetConfig) *IngestBudget {
	b := &IngestBudget{
		pool:       cfg.Pool,
		releasedCh: make(chan struct{}),
	}
	switch {
	case cfg.WaitTimeout < 0:
		b.waitTimeout.Store(0)
	case cfg.WaitTimeout == 0:
		b.waitTimeout.Store(int64(DefaultIngestBufferWaitTimeout))
	default:
		b.waitTimeout.Store(int64(cfg.WaitTimeout))
	}
	if cfg.OnPressure != nil {
		b.SetOnPressure(cfg.OnPressure)
	}
	if cfg.Observer != nil {
		b.SetObserver(cfg.Observer)
	}
	return b
}

// Pool returns the underlying mem.BytePool, or nil.
func (b *IngestBudget) Pool() *mem.BytePool {
	if b == nil {
		return nil
	}
	return b.pool
}

// Limit returns the current byte limit of the underlying pool, or 0 if unlimited.
func (b *IngestBudget) Limit() int64 {
	if b == nil || b.pool == nil {
		return 0
	}
	return b.pool.Limit()
}

// Used returns the bytes currently reserved across all stores sharing b.
func (b *IngestBudget) Used() int64 {
	if b == nil || b.pool == nil {
		return 0
	}
	return b.pool.Used()
}

// Peak returns the peak bytes reserved across all stores sharing b.
func (b *IngestBudget) Peak() int64 {
	if b == nil || b.pool == nil {
		return 0
	}
	return b.pool.Peak()
}

// WaitTimeout returns the configured maximum wait duration when the pool is full.
func (b *IngestBudget) WaitTimeout() time.Duration {
	if b == nil {
		return 0
	}
	return time.Duration(b.waitTimeout.Load())
}

// SetWaitTimeout updates the maximum wait duration when the pool is full.
// Values <= 0 reject immediately when full.
func (b *IngestBudget) SetWaitTimeout(d time.Duration) {
	if b == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	b.waitTimeout.Store(int64(d))
}

// SetOnPressure registers or replaces the pressure callback invoked when usage
// reaches 75% of Limit() or when a reservation blocks on a full pool.
func (b *IngestBudget) SetOnPressure(fn func(targetBytes int64)) {
	if b == nil {
		return
	}
	if fn == nil {
		b.onPressure.Store(nil)
		return
	}
	b.onPressure.Store(&fn)
}

// SetObserver registers or replaces the metrics observer.
func (b *IngestBudget) SetObserver(obs IngestBudgetObserver) {
	if b == nil {
		return
	}
	if obs == nil {
		b.observer.Store(nil)
		return
	}
	b.observer.Store(&obs)
}

// NotifyLimitChanged wakes blocked waiters after the pool limit is raised.
func (b *IngestBudget) NotifyLimitChanged() {
	if b == nil {
		return
	}
	if b.waitersCount.Load() > 0 {
		b.wakeWaiters()
	}
}

// estimateIngestBytes converts raw NDJSON input bytes into the estimated
// memory reservation covering shredded columns and flush working sets.
func estimateIngestBytes(inputBytes int) int64 {
	if inputBytes <= 0 {
		return 0
	}
	return int64(inputBytes) * ingestMemoryFactor
}

// Reserve accounts for bytes before appending to a store's appendShard,
// blocking up to WaitTimeout when the pool is full. Callers must invoke the
// returned release function once the reserved bytes are freed (unless
// transferred to in-flight lifecycle ownership).
func (b *IngestBudget) Reserve(ctx context.Context, storeID string, bytes int64) (func(), error) {
	if err := b.ReserveBytes(ctx, storeID, bytes); err != nil {
		return nil, err
	}
	if b == nil || b.pool == nil || bytes <= 0 {
		return func() {}, nil
	}
	var released atomic.Bool
	return func() {
		if released.CompareAndSwap(false, true) {
			b.Release(bytes)
		}
	}, nil
}

// ReserveBytes is the zero-allocation hot-path reservation used by Store.
// Below 75% of Limit(), it completes in a single atomic reserve + compare
// without allocating a release closure.
func (b *IngestBudget) ReserveBytes(ctx context.Context, storeID string, bytes int64) error {
	return b.reserve(ctx, nil, storeID, bytes)
}

func (b *IngestBudget) reserve(ctx context.Context, stopCh <-chan struct{}, storeID string, bytes int64) error {
	if b == nil || bytes <= 0 {
		return nil
	}
	p := b.pool
	if p == nil {
		return nil
	}
	if used, ok := p.TryReserveUsed(bytes); ok {
		if limit := p.Limit(); limit > 0 && used >= limit-limit>>2 {
			b.triggerPressure(used-limit>>1, false)
		}
		return nil
	}
	return b.reserveSlow(ctx, stopCh, storeID, bytes)
}

// TransferInFlight retains an existing byte reservation across takeBuffers ->
// writeFlush -> endFlush without releasing or double-charging the pool until
// the part commits on disk or the store closes.
func (b *IngestBudget) TransferInFlight(bytes int64) int64 {
	return bytes
}

// TryReserveSpare attempts to reserve bytes for a retained idle spare or cut
// batch only when usage stays at or below 50% of Limit(). It never blocks and
// never pushes the pool into flush pressure.
func (b *IngestBudget) TryReserveSpare(bytes int64) bool {
	if b == nil || b.pool == nil || bytes <= 0 {
		return true
	}
	limit := b.pool.Limit()
	if limit > 0 {
		half := limit >> 1
		if bytes > half || b.pool.Used()+bytes > half {
			return false
		}
	}
	if !b.pool.TryReserve(bytes) {
		return false
	}
	if limit > 0 && b.pool.Used() > limit>>1 {
		b.Release(bytes)
		return false
	}
	return true
}

// Release returns bytes previously reserved on b and wakes any blocked waiters.
func (b *IngestBudget) Release(bytes int64) {
	if b == nil || b.pool == nil || bytes <= 0 {
		return
	}
	b.pool.Release(bytes)
	if b.waitersCount.Load() > 0 {
		b.wakeWaiters()
	}
}

// ObserveFlush updates the EWMA flush throughput estimate used to compute
// RetryAfter on ErrIngestBufferFull.
func (b *IngestBudget) ObserveFlush(reservedBytes int64, elapsed time.Duration) {
	if b == nil || reservedBytes <= 0 || elapsed <= 0 {
		return
	}
	if elapsed < time.Millisecond {
		elapsed = time.Millisecond
	}
	sample := int64(float64(reservedBytes) / elapsed.Seconds())
	if sample <= 0 {
		return
	}
	for {
		old := b.flushRateBPS.Load()
		next := sample
		if old > 0 {
			next = (old*3 + sample) / 4
		}
		if b.flushRateBPS.CompareAndSwap(old, next) {
			return
		}
	}
}

//go:noinline
func (b *IngestBudget) reserveSlow(ctx context.Context, stopCh <-chan struct{}, _ string, bytes int64) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	select {
	case <-stopCh:
		return ErrClosed
	default:
	}
	if limit := b.pool.Limit(); limit > 0 && bytes > limit {
		b.recordReject("buffer_full")
		return b.fullError(bytes)
	}

	waitTimeout := b.WaitTimeout()
	if waitTimeout <= 0 {
		b.triggerPressure(b.pressureTarget(bytes), true)
		if b.pool.TryReserve(bytes) {
			return nil
		}
		b.recordReject("buffer_full")
		return b.fullError(bytes)
	}

	start := time.Now()
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}

	for {
		b.triggerPressure(b.pressureTarget(bytes), true)

		// Snapshot releasedCh and register as a waiter BEFORE re-checking
		// TryReserve so a concurrent Release cannot slip between them.
		b.mu.Lock()
		b.waitersCount.Add(1)
		ch := b.releasedCh
		b.mu.Unlock()

		if b.pool.TryReserve(bytes) {
			b.waitersCount.Add(-1)
			b.recordWait(time.Since(start))
			return nil
		}

		if timer == nil {
			timer = time.NewTimer(waitTimeout)
		}

		select {
		case <-ch:
			b.waitersCount.Add(-1)
		case <-stopCh:
			b.waitersCount.Add(-1)
			b.recordWait(time.Since(start))
			return ErrClosed
		case <-ctxDone:
			b.waitersCount.Add(-1)
			b.recordWait(time.Since(start))
			return ctx.Err()
		case <-timer.C:
			b.waitersCount.Add(-1)
			if b.pool.TryReserve(bytes) {
				b.recordWait(time.Since(start))
				return nil
			}
			b.recordWait(time.Since(start))
			b.recordReject("buffer_full")
			return b.fullError(bytes)
		}
	}
}

func (b *IngestBudget) pressureTarget(need int64) int64 {
	target := need
	if limit := b.pool.Limit(); limit > 0 {
		if quarter := limit >> 2; quarter > target {
			target = quarter
		}
		if excess := b.pool.Used() + need - (limit >> 1); excess > target {
			target = excess
		}
	}
	return target
}

//go:noinline
func (b *IngestBudget) triggerPressure(targetBytes int64, urgent bool) {
	fnPtr := b.onPressure.Load()
	if fnPtr == nil || *fnPtr == nil || targetBytes <= 0 {
		return
	}
	if !urgent {
		now := time.Now().UnixNano()
		if last := b.lastPressure.Load(); now-last < int64(pressureMinInterval) {
			return
		}
		if !b.pressureBusy.CompareAndSwap(false, true) {
			return
		}
		b.lastPressure.Store(now)
	} else {
		if !b.pressureBusy.CompareAndSwap(false, true) {
			return
		}
	}
	defer b.pressureBusy.Store(false)
	(*fnPtr)(targetBytes)
}

//go:noinline
func (b *IngestBudget) wakeWaiters() {
	b.mu.Lock()
	close(b.releasedCh)
	b.releasedCh = make(chan struct{})
	b.mu.Unlock()
}

func (b *IngestBudget) recordWait(d time.Duration) {
	if ptr := b.observer.Load(); ptr != nil && *ptr != nil {
		(*ptr).ObserveIngestBufferWait(d)
	}
}

func (b *IngestBudget) recordReject(reason string) {
	if ptr := b.observer.Load(); ptr != nil && *ptr != nil {
		(*ptr).ObserveIngestRejected(reason)
	}
}

func (b *IngestBudget) fullError(need int64) error {
	return &IngestBufferFullError{
		Used:       b.Used(),
		Limit:      b.Limit(),
		RetryAfter: b.suggestedRetryAfter(need),
	}
}

func (b *IngestBudget) suggestedRetryAfter(need int64) time.Duration {
	if rate := b.flushRateBPS.Load(); rate > 0 {
		target := max(need, b.Limit()>>2)
		if target > 0 {
			d := time.Duration(float64(target) / float64(rate) * float64(time.Second))
			// Round up to the next second for HTTP Retry-After headers.
			if rem := d % time.Second; rem != 0 {
				d += time.Second - rem
			}
			return max(minRetryAfter, min(maxRetryAfter, d))
		}
	}
	return minRetryAfter
}
