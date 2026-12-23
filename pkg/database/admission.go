package database

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// QueryClass separates latency-sensitive interactive requests from background jobs.
type QueryClass uint8

const (
	ClassInteractive QueryClass = iota // synchronous /api/v1/query, /stream, /fields, /histogram
	ClassBackground                    // wait=0 async jobs, scheduled alerts, saved searches
)

// AdmissionRequest describes a query waiting for an execution slot.
type AdmissionRequest struct {
	KeyID     string     // API key ID ("" for unauthenticated callers)
	Class     QueryClass // interactive goes ahead of background
	Weight    int        // cost class: 1 = metadata/interactive, 2 = analytical
	EstBytes  int64      // optional planner memory hint (0 = unknown)
	Submitted time.Time
}

// AdmissionStats reports live admission queue state for /status and /metrics.
type AdmissionStats struct {
	Active      int
	MaxActive   int
	Queued      int
	MaxQueued   int
	ActiveByKey map[string]int
	QueuedByKey map[string]int
}

// AdmissionScheduler controls query concurrency, bounded queuing, and fairness.
// Defined in pkg/database so downstream enterprise editions can supply custom
// multi-tenant SLA/RBAC schedulers via Config.Scheduler.
type AdmissionScheduler interface {
	Acquire(ctx context.Context, req AdmissionRequest) (release func(), wait time.Duration, err error)
	Stats() AdmissionStats
	Close()
}

// AdmissionObserver receives query admission wait durations and rejections for
// Prometheus metrics or tracing.
type AdmissionObserver interface {
	ObserveAdmissionWait(wait time.Duration)
	ObserveAdmissionReject(reason string)
}

// Admission rejection reasons reported in AdmissionError.Reason and metrics.
const (
	RejectQueueFull      = "queue_full"
	RejectQueueTimeout   = "queue_timeout"
	RejectPerKeyLimit    = "per_key_limit" // Reserved for per-key concurrency limits (#334).
	RejectMemoryPressure = "memory_pressure"
)

var (
	// ErrQueryQueueFull reports a query refused because the wait queue is full
	// or queuing is disabled (max_queued=0 or queue_timeout=0).
	ErrQueryQueueFull = fmt.Errorf("%w: query queue full", ErrTooManyQueries)
	// ErrQueryQueueTimeout reports a query that waited queue_timeout without
	// receiving an execution slot.
	ErrQueryQueueTimeout = fmt.Errorf("%w: query queue timeout", ErrTooManyQueries)
	// ErrSchedulerClosed reports an admission request made against a closed scheduler.
	ErrSchedulerClosed = errors.New("database: admission scheduler closed")
)

// AdmissionError carries structured overload context for HTTP 429 responses
// and Prometheus rejection counters. It always matches ErrTooManyQueries via
// errors.Is as well as its specific Cause sentinel.
type AdmissionError struct {
	Reason        string
	MaxConcurrent int
	MaxQueued     int
	Queued        int
	Wait          time.Duration
	RetryAfter    int
	Cause         error
}

func (e *AdmissionError) Error() string {
	switch e.Reason {
	case RejectQueueTimeout:
		return fmt.Sprintf("no query slot became free within %s (query.max_concurrent is %d, queued %d)",
			e.Wait, e.MaxConcurrent, e.Queued)
	case RejectMemoryPressure:
		if errors.Is(e.Cause, ErrQueryQueueTimeout) {
			return fmt.Sprintf("query memory pool pressure did not clear within %s (query.max_concurrent is %d, queued %d)",
				e.Wait, e.MaxConcurrent, e.Queued)
		}
		return fmt.Sprintf("query memory pool under pressure (query.max_concurrent is %d, query.max_queued is %d, queued %d)",
			e.MaxConcurrent, e.MaxQueued, e.Queued)
	case RejectPerKeyLimit:
		return fmt.Sprintf("API key concurrency limit reached (query.max_concurrent is %d, queued %d)",
			e.MaxConcurrent, e.Queued)
	default:
		if e.MaxQueued <= 0 || e.Wait <= 0 {
			return fmt.Sprintf("too many concurrent queries (query.max_concurrent is %d, queuing disabled)",
				e.MaxConcurrent)
		}
		return fmt.Sprintf("query queue is full (query.max_concurrent is %d, query.max_queued is %d, queued %d)",
			e.MaxConcurrent, e.MaxQueued, e.Queued)
	}
}

func (e *AdmissionError) Unwrap() error { return e.Cause }

func (e *AdmissionError) Is(target error) bool {
	return target == ErrTooManyQueries || (e.Cause != nil && target == e.Cause)
}

func admissionRejectReason(err error) string {
	if ae, ok := errors.AsType[*AdmissionError](err); ok && ae.Reason != "" {
		return ae.Reason
	}
	if errors.Is(err, ErrQueryQueueTimeout) {
		return RejectQueueTimeout
	}
	if errors.Is(err, ErrQueryQueueFull) || errors.Is(err, ErrTooManyQueries) {
		return RejectQueueFull
	}
	return ""
}

const (
	memHoldPct            int64 = 90
	memResumePct          int64 = 85
	maxConsecutiveInter         = 8
	ewmaAlpha                   = 0.2
	minRetryAfterSec            = 1
	maxRetryAfterSec            = 30
	preallocSlotCap             = 256
	memFallbackPollPeriod       = 5 * time.Millisecond
	// fastState packs the live active count in the low 63 bits and slowBit in
	// bit 63. Whenever queued > 0, memHolding, or closed, slowBit is set under
	// mu so lock-free fast-path callers fall back to mu and fast-path releases
	// wake queued waiters without lost wakeups.
	slowBit    uint64 = 1 << 63
	activeMask uint64 = slowBit - 1
)

// FairQueueConfig configures FairQueueScheduler.
type FairQueueConfig struct {
	MaxConcurrent int
	MaxQueued     int
	QueueTimeout  time.Duration
	// QueryPool enables memory-pressure admission gating (>90% hold, <=85% resume)
	// with event-driven release wakeups from the shared query BytePool.
	QueryPool *mem.BytePool
	// MemPressure is an optional custom memory-pressure probe returning (used, limit)
	// bytes when QueryPool is nil. Callers may also invoke NotifyMemoryReleased to
	// wake queued waiters immediately when memory frees.
	MemPressure func() (used, limit int64)
}

type activeSlot struct {
	keyID   string
	startNS int64
	release func()
	next    int32
	inUse   bool
}

type admissionWaiter struct {
	req      AdmissionRequest
	enqueued time.Time
	ready    chan struct{}
	prev     *admissionWaiter
	next     *admissionWaiter
	release  func()
	slotIdx  int
	queued   bool
	granted  bool
	closed   bool
}

type waiterList struct {
	head *admissionWaiter
	tail *admissionWaiter
	len  int
}

func (l *waiterList) pushBack(w *admissionWaiter) {
	w.prev = l.tail
	w.next = nil
	if l.tail != nil {
		l.tail.next = w
	} else {
		l.head = w
	}
	l.tail = w
	l.len++
}

func (l *waiterList) remove(w *admissionWaiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		l.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		l.tail = w.prev
	}
	w.prev = nil
	w.next = nil
	l.len--
}

var admissionWaiterPool = sync.Pool{
	New: func() any {
		return &admissionWaiter{ready: make(chan struct{}, 1)}
	},
}

// FairQueueScheduler is the default Apache-2.0 AdmissionScheduler implementation.
// It provides a lock-free zero-allocation fast path when a slot is free,
// bounded FIFO waiting per QueryClass, interactive-over-background priority
// with starvation protection, hysteresis memory-pressure gating, EWMA
// Retry-After hints, and leak-free mid-wait cancellation.
type FairQueueScheduler struct {
	// Read-mostly configuration isolated from hot mutable atomics by a full
	// 128-byte cache-line/spatial-prefetcher guard.
	maxActive         int
	fastLimit         uint64 // maxActive when bounded, activeMask when unbounded, 0 when custom memPressure
	maxQueued         int
	queueTimeout      time.Duration
	epoch             time.Time
	queryPool         *mem.BytePool
	memPressure       func() (used, limit int64)
	fastRelease       func()
	hasExternalNotify bool

	_ [128]byte

	// Hot lock-free fast-path counter + slowBit on its own 128-byte cache line.
	fastState atomic.Uint64

	_ [120]byte

	// EWMA duration on its own 128-byte cache line to avoid false sharing
	// with fastState and slow-path mu across cores completing queries.
	ewmaNSAtomic atomic.Int64 // negative when uninitialized

	_ [120]byte

	// Slow-path state and observability atomics.
	queuedAtomic     atomic.Int64
	memHoldingAtomic atomic.Bool

	mu                     sync.Mutex
	closed                 bool
	queued                 int
	memHolding             bool
	consecutiveInteractive int
	ewmaNS                 float64
	ewmaInit               bool
	slots                  []activeSlot
	freeHead               int32
	interactive            waiterList
	background             waiterList
	activeByKey            map[string]int
	queuedByKey            map[string]int
}

// NewFairQueueScheduler constructs a FairQueueScheduler with the given config.
func NewFairQueueScheduler(cfg FairQueueConfig) *FairQueueScheduler {
	if cfg.MaxConcurrent < 0 {
		cfg.MaxConcurrent = 0
	}
	if cfg.MaxQueued < 0 {
		cfg.MaxQueued = 0
	}
	if cfg.QueueTimeout < 0 {
		cfg.QueueTimeout = 0
	}
	fastLimit := activeMask
	if cfg.MaxConcurrent > 0 {
		fastLimit = uint64(cfg.MaxConcurrent)
	}
	if cfg.QueryPool == nil && cfg.MemPressure != nil {
		fastLimit = 0 // custom MemPressure callback always routes through mu
	}
	s := &FairQueueScheduler{
		maxActive:    cfg.MaxConcurrent,
		fastLimit:    fastLimit,
		maxQueued:    cfg.MaxQueued,
		queueTimeout: cfg.QueueTimeout,
		epoch:        time.Now(),
		queryPool:    cfg.QueryPool,
		memPressure:  cfg.MemPressure,
		freeHead:     -1,
	}
	s.ewmaNSAtomic.Store(-1)
	s.fastRelease = s.releaseFast

	// Pre-allocate active slot descriptors with reusable release closures so
	// keyed and contended acquisitions also incur zero heap allocations.
	prealloc := min(cfg.MaxConcurrent, preallocSlotCap)
	if prealloc > 0 {
		s.slots = make([]activeSlot, prealloc)
		for i := range s.slots {
			idx := i
			next := int32(i + 1)
			if i == prealloc-1 {
				next = -1
			}
			s.slots[i].next = next
			s.slots[i].release = func() { s.releaseSlotInternal(idx, true) }
		}
		s.freeHead = 0
	}

	if cfg.QueryPool != nil {
		qp := cfg.QueryPool
		s.memPressure = func() (int64, int64) { return qp.Used(), qp.Limit() }
		s.hasExternalNotify = true
		qp.SetOnReleaseBelow(memResumePct, s.NotifyMemoryReleased)
	}
	return s
}

// tryAcquireFast attempts lock-free fast-path admission for unauthenticated
// requests when no waiters are queued and memory pressure is below 90%.
// Single fetch-and-add avoids CAS retry storms across cores under sustainable load.
func (s *FairQueueScheduler) tryAcquireFast() (func(), bool) {
	if s.queryPool != nil && s.queryPoolOverHighWater() {
		return nil, false
	}
	if next := s.fastState.Add(1); next <= s.fastLimit {
		return s.fastRelease, true
	}
	s.undoFastAcquire()
	return nil, false
}

//go:noinline
func (s *FairQueueScheduler) queryPoolOverHighWater() bool {
	limit := s.queryPool.Limit()
	return limit > 0 && s.queryPool.Used() > pctOfInt64(limit, memHoldPct)
}

//go:noinline
func (s *FairQueueScheduler) undoFastAcquire() {
	if prev := s.fastState.Add(^uint64(0)); prev&slowBit != 0 {
		s.onFastReleaseSlow()
	}
}

func (s *FairQueueScheduler) releaseFast() {
	if next := s.fastState.Add(^uint64(0)); next&slowBit != 0 {
		s.onFastReleaseSlow()
	}
}

//go:noinline
func (s *FairQueueScheduler) onFastReleaseSlow() {
	s.mu.Lock()
	if !s.closed {
		if s.queued > 0 {
			s.drainLocked(int64(time.Since(s.epoch)))
		}
		s.refreshSlowBitLocked()
	}
	s.mu.Unlock()
}

// ObserveDuration folds a completed query's execution duration into the EWMA
// used for dynamic Retry-After hints without acquiring the scheduler mutex.
// Under steady-state sustainable load with no queued waiters, writes whose
// delta stays within 12.5% of the current EWMA are skipped to avoid cross-core
// cache-line invalidation.
func (s *FairQueueScheduler) ObserveDuration(d time.Duration) {
	durNS := max(int64(0), int64(d))
	cur := s.ewmaNSAtomic.Load()
	if cur < 0 {
		s.ewmaNSAtomic.Store(durNS)
		return
	}
	diff := durNS - cur
	if diff < 0 {
		if -diff <= cur>>3 && s.queuedAtomic.Load() == 0 {
			return
		}
	} else if diff <= cur>>3 && s.queuedAtomic.Load() == 0 {
		return
	}
	s.ewmaNSAtomic.Store(cur + diff/5) // alpha = 0.2
}

// Acquire obtains an execution slot for req or waits up to queue_timeout.
func (s *FairQueueScheduler) Acquire(ctx context.Context, req AdmissionRequest) (func(), time.Duration, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, 0, context.Cause(ctx)
	}
	if req.KeyID == "" {
		if rel, ok := s.tryAcquireFast(); ok {
			return rel, 0, nil
		}
	}
	rel, w, err := s.enqueue(req)
	if err != nil {
		return nil, 0, err
	}
	if w == nil {
		return rel, 0, nil
	}
	return s.awaitWaiter(ctx, w)
}

// enqueue either grants a slot immediately (returning release, nil, nil),
// rejects immediately (returning nil, nil, *AdmissionError), or enqueues a
// waiter (returning nil, waiter, nil) before returning so Submit can expose
// JobQueued immediately and fail fast when the queue is full.
func (s *FairQueueScheduler) enqueue(req AdmissionRequest) (func(), *admissionWaiter, error) {
	if req.KeyID == "" {
		if rel, ok := s.tryAcquireFast(); ok {
			return rel, nil, nil
		}
	}

	startNS := int64(time.Since(s.epoch))

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, nil, ErrSchedulerClosed
	}

	// Pin slowBit before reading active so no concurrent tryAcquireFast can
	// race past our capacity check and any concurrent releaseFast wakes us.
	s.fastState.Or(slowBit)

	active := int(s.fastState.Load() & activeMask)
	if s.queued > 0 && (s.maxActive == 0 || active < s.maxActive) {
		s.drainLocked(startNS)
		active = int(s.fastState.Load() & activeMask)
	}

	if s.queued == 0 && (s.maxActive == 0 || active < s.maxActive) && (s.memPressure == nil || !s.memoryHoldingLocked()) {
		rel := s.grantSlotLocked(req.KeyID, startNS)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		return rel, nil, nil
	}

	// Slow path: slots full, memory pressure active, or waiters already queued.
	if s.maxQueued <= 0 || s.queueTimeout <= 0 || s.queued >= s.maxQueued {
		reason := RejectQueueFull
		if s.memHolding {
			reason = RejectMemoryPressure
		}
		err := &AdmissionError{
			Reason:        reason,
			MaxConcurrent: s.maxActive,
			MaxQueued:     s.maxQueued,
			Queued:        s.queued,
			Wait:          s.queueTimeout,
			RetryAfter:    s.retryAfterSecondsLocked(),
			Cause:         ErrQueryQueueFull,
		}
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		return nil, nil, err
	}

	w := s.getWaiter(req)
	if req.Class == ClassBackground {
		s.background.pushBack(w)
	} else {
		s.interactive.pushBack(w)
	}
	s.queued++
	s.queuedAtomic.Store(int64(s.queued))
	if req.KeyID != "" {
		incKeyMap(&s.queuedByKey, req.KeyID)
	}
	s.mu.Unlock()
	return nil, w, nil
}

func (s *FairQueueScheduler) awaitWaiter(ctx context.Context, w *admissionWaiter) (func(), time.Duration, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(s.queueTimeout)
	defer timer.Stop()

	var pollC <-chan time.Time
	if s.memPressure != nil && !s.hasExternalNotify {
		ticker := time.NewTicker(memFallbackPollPeriod)
		defer ticker.Stop()
		pollC = ticker.C
	}

	for {
		select {
		case <-w.ready:
			granted := w.granted
			closed := w.closed
			rel := w.release
			wait := time.Since(w.enqueued)
			s.putWaiter(w)
			if closed || !granted {
				return nil, wait, ErrSchedulerClosed
			}
			return rel, wait, nil

		case <-ctx.Done():
			wait := time.Since(w.enqueued)
			s.cancelWaiter(w)
			return nil, wait, context.Cause(ctx)

		case <-timer.C:
			wait := time.Since(w.enqueued)
			err := s.timeoutWaiter(w)
			return nil, wait, err

		case <-pollC:
			s.NotifyMemoryReleased()
		}
	}
}

func (s *FairQueueScheduler) cancelWaiter(w *admissionWaiter) {
	s.mu.Lock()
	if w.queued {
		s.unlinkWaiterLocked(w)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		s.putWaiter(w)
		return
	}
	granted := w.granted
	slotIdx := w.slotIdx
	s.mu.Unlock()
	<-w.ready
	s.putWaiter(w)
	if granted {
		s.releaseSlotInternal(slotIdx, false)
	}
}

func (s *FairQueueScheduler) timeoutWaiter(w *admissionWaiter) error {
	s.mu.Lock()
	if w.queued {
		s.unlinkWaiterLocked(w)
		reason := RejectQueueTimeout
		if s.memHolding {
			reason = RejectMemoryPressure
		}
		err := &AdmissionError{
			Reason:        reason,
			MaxConcurrent: s.maxActive,
			MaxQueued:     s.maxQueued,
			Queued:        s.queued,
			Wait:          s.queueTimeout,
			RetryAfter:    s.retryAfterSecondsLocked(),
			Cause:         ErrQueryQueueTimeout,
		}
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		s.putWaiter(w)
		return err
	}
	granted := w.granted
	slotIdx := w.slotIdx
	closed := w.closed
	reason := RejectQueueTimeout
	if s.memHolding {
		reason = RejectMemoryPressure
	}
	err := &AdmissionError{
		Reason:        reason,
		MaxConcurrent: s.maxActive,
		MaxQueued:     s.maxQueued,
		Queued:        s.queued,
		Wait:          s.queueTimeout,
		RetryAfter:    s.retryAfterSecondsLocked(),
		Cause:         ErrQueryQueueTimeout,
	}
	s.mu.Unlock()
	<-w.ready
	s.putWaiter(w)
	if granted {
		s.releaseSlotInternal(slotIdx, false)
	}
	if closed {
		return ErrSchedulerClosed
	}
	return err
}

// NotifyMemoryReleased wakes queued waiters if QueryPool usage has dropped at
// or below the 85% resume threshold.
func (s *FairQueueScheduler) NotifyMemoryReleased() {
	if s.queuedAtomic.Load() == 0 && !s.memHoldingAtomic.Load() {
		return
	}
	nowNS := int64(time.Since(s.epoch))
	s.mu.Lock()
	if !s.closed {
		s.fastState.Or(slowBit)
		if s.queued > 0 {
			s.drainLocked(nowNS)
		} else {
			s.memoryHoldingLocked()
		}
		s.refreshSlowBitLocked()
	}
	s.mu.Unlock()
}

// Active returns the current number of active queries without acquiring mu.
func (s *FairQueueScheduler) Active() int {
	act := int(s.fastState.Load() & activeMask)
	if s.maxActive > 0 && act > s.maxActive {
		return s.maxActive
	}
	return act
}

// Queued returns the current number of queued queries without acquiring mu.
func (s *FairQueueScheduler) Queued() int { return int(s.queuedAtomic.Load()) }

// RetryAfterSeconds returns the current dynamic Retry-After hint in seconds
// clamped to [1, 30] using the EWMA of recent query completion times.
func (s *FairQueueScheduler) RetryAfterSeconds() int {
	s.mu.Lock()
	sec := s.retryAfterSecondsLocked()
	s.mu.Unlock()
	return sec
}

// Stats returns a point-in-time snapshot of active and queued counts.
func (s *FairQueueScheduler) Stats() AdmissionStats {
	s.mu.Lock()
	st := AdmissionStats{
		Active:    int(s.fastState.Load() & activeMask),
		MaxActive: s.maxActive,
		Queued:    s.queued,
		MaxQueued: s.maxQueued,
	}
	if len(s.activeByKey) > 0 {
		st.ActiveByKey = make(map[string]int, len(s.activeByKey))
		for k, v := range s.activeByKey {
			st.ActiveByKey[k] = v
		}
	}
	if len(s.queuedByKey) > 0 {
		st.QueuedByKey = make(map[string]int, len(s.queuedByKey))
		for k, v := range s.queuedByKey {
			st.QueuedByKey[k] = v
		}
	}
	s.mu.Unlock()
	return st
}

// Close detaches any memory-pool hook and unblocks all queued waiters.
func (s *FairQueueScheduler) Close() {
	if s.queryPool != nil {
		s.queryPool.SetOnReleaseBelow(0, nil)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.fastState.Or(slowBit)
	for s.interactive.head != nil {
		w := s.interactive.head
		s.interactive.remove(w)
		w.queued = false
		w.closed = true
		w.ready <- struct{}{}
	}
	for s.background.head != nil {
		w := s.background.head
		s.background.remove(w)
		w.queued = false
		w.closed = true
		w.ready <- struct{}{}
	}
	s.queued = 0
	s.queuedAtomic.Store(0)
	clear(s.queuedByKey)
	s.mu.Unlock()
}

func (s *FairQueueScheduler) refreshSlowBitLocked() {
	if s.closed || s.queued > 0 || s.memHolding {
		s.fastState.Or(slowBit)
	} else {
		s.fastState.And(^slowBit)
	}
}

func (s *FairQueueScheduler) grantSlotLocked(keyID string, startNS int64) func() {
	idx := s.allocSlotLocked(keyID, startNS)
	s.fastState.Add(1)
	if keyID != "" {
		incKeyMap(&s.activeByKey, keyID)
	}
	return s.slots[idx].release
}

func (s *FairQueueScheduler) allocSlotLocked(keyID string, startNS int64) int {
	var idx int
	if s.freeHead >= 0 {
		idx = int(s.freeHead)
		s.freeHead = s.slots[idx].next
	} else {
		idx = s.growSlotLocked()
	}
	slot := &s.slots[idx]
	slot.keyID = keyID
	slot.startNS = startNS
	slot.inUse = true
	slot.next = -1
	return idx
}

//go:noinline
func (s *FairQueueScheduler) growSlotLocked() int {
	idx := len(s.slots)
	s.slots = append(s.slots, activeSlot{})
	s.slots[idx].release = func() { s.releaseSlotInternal(idx, true) }
	return idx
}

func (s *FairQueueScheduler) releaseSlotInternal(idx int, recordEWMA bool) {
	var endNS int64
	if recordEWMA {
		endNS = int64(time.Since(s.epoch))
	}
	s.mu.Lock()
	if uint(idx) >= uint(len(s.slots)) {
		s.mu.Unlock()
		return
	}
	slot := &s.slots[idx]
	if !slot.inUse {
		s.mu.Unlock()
		return
	}
	slot.inUse = false
	keyID := slot.keyID
	slot.keyID = ""
	startNS := slot.startNS
	slot.next = s.freeHead
	s.freeHead = int32(idx)

	s.fastState.Add(^uint64(0))
	if keyID != "" {
		decKeyMap(s.activeByKey, keyID)
	}
	if recordEWMA {
		durNS := max(int64(0), endNS-startNS)
		if !s.ewmaInit {
			s.ewmaNS = float64(durNS)
			s.ewmaInit = true
		} else {
			s.ewmaNS += ewmaAlpha * (float64(durNS) - s.ewmaNS)
		}
		s.ewmaNSAtomic.Store(int64(s.ewmaNS))
	}
	if s.queued > 0 && !s.closed {
		if !recordEWMA {
			endNS = int64(time.Since(s.epoch))
		}
		s.drainLocked(endNS)
	}
	s.refreshSlowBitLocked()
	s.mu.Unlock()
}

func (s *FairQueueScheduler) drainLocked(nowNS int64) {
	var now time.Time
	for s.queued > 0 && (s.maxActive == 0 || int(s.fastState.Load()&activeMask) < s.maxActive) {
		if s.memPressure != nil && s.memoryHoldingLocked() {
			return
		}
		if s.interactive.len > 0 && s.background.len > 0 && s.queueTimeout > 0 && now.IsZero() {
			now = time.Now()
		}
		w := s.popNextWaiterLocked(now)
		idx := s.allocSlotLocked(w.req.KeyID, nowNS)
		s.fastState.Add(1)
		if w.req.KeyID != "" {
			incKeyMap(&s.activeByKey, w.req.KeyID)
		}
		w.granted = true
		w.slotIdx = idx
		w.release = s.slots[idx].release
		w.ready <- struct{}{}
	}
}

func (s *FairQueueScheduler) popNextWaiterLocked(now time.Time) *admissionWaiter {
	var w *admissionWaiter
	switch {
	case s.interactive.len == 0:
		w = s.background.head
		s.consecutiveInteractive = 0
	case s.background.len == 0:
		w = s.interactive.head
		s.consecutiveInteractive = 0
	default:
		bg := s.background.head
		promote := s.consecutiveInteractive >= maxConsecutiveInter ||
			(s.queueTimeout > 0 && now.Sub(bg.enqueued) > s.queueTimeout/2)
		if promote {
			w = bg
			s.consecutiveInteractive = 0
		} else {
			w = s.interactive.head
			s.consecutiveInteractive++
		}
	}
	s.unlinkWaiterLocked(w)
	return w
}

func (s *FairQueueScheduler) unlinkWaiterLocked(w *admissionWaiter) {
	if w.req.Class == ClassBackground {
		s.background.remove(w)
	} else {
		s.interactive.remove(w)
	}
	w.queued = false
	s.queued--
	s.queuedAtomic.Store(int64(s.queued))
	if w.req.KeyID != "" {
		decKeyMap(s.queuedByKey, w.req.KeyID)
	}
}

func (s *FairQueueScheduler) memoryHoldingLocked() bool {
	if s.memPressure == nil {
		return false
	}
	used, limit := s.memPressure()
	if limit <= 0 {
		if s.memHolding {
			s.memHolding = false
			s.memHoldingAtomic.Store(false)
		}
		return false
	}
	if s.memHolding {
		if used <= pctOfInt64(limit, memResumePct) {
			s.memHolding = false
			s.memHoldingAtomic.Store(false)
			return false
		}
		return true
	}
	if used > pctOfInt64(limit, memHoldPct) {
		s.memHolding = true
		s.memHoldingAtomic.Store(true)
		return true
	}
	return false
}

func (s *FairQueueScheduler) retryAfterSecondsLocked() int {
	ewmaNS := s.ewmaNS
	if !s.ewmaInit {
		if v := s.ewmaNSAtomic.Load(); v >= 0 {
			ewmaNS = float64(v)
		} else {
			return minRetryAfterSec
		}
	}
	if s.maxActive <= 0 {
		return minRetryAfterSec
	}
	estSec := (ewmaNS / 1e9) * float64(s.queued+1) / float64(s.maxActive)
	sec := int(math.Ceil(estSec))
	return max(minRetryAfterSec, min(maxRetryAfterSec, sec))
}

func (s *FairQueueScheduler) getWaiter(req AdmissionRequest) *admissionWaiter {
	w := admissionWaiterPool.Get().(*admissionWaiter)
	w.req = req
	w.enqueued = time.Now()
	w.prev = nil
	w.next = nil
	w.release = nil
	w.slotIdx = -1
	w.queued = true
	w.granted = false
	w.closed = false
	return w
}

func (s *FairQueueScheduler) putWaiter(w *admissionWaiter) {
	w.req = AdmissionRequest{}
	w.release = nil
	w.prev = nil
	w.next = nil
	admissionWaiterPool.Put(w)
}

func incKeyMap(m *map[string]int, key string) {
	if *m == nil {
		*m = make(map[string]int)
	}
	(*m)[key]++
}

func decKeyMap(m map[string]int, key string) {
	if m == nil {
		return
	}
	if n := m[key]; n <= 1 {
		delete(m, key)
	} else {
		m[key] = n - 1
	}
}

func pctOfInt64(v, pct int64) int64 {
	return (v/100)*pct + ((v%100)*pct)/100
}
