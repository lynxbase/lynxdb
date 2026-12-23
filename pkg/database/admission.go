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

// KeyQuotaProvider resolves an API key's configured strict concurrency cap
// (0 = use server default) and human-readable key name.
type KeyQuotaProvider interface {
	KeyMaxConcurrent(keyID string) (limit int, keyName string)
}

// Admission rejection reasons reported in AdmissionError.Reason and metrics.
const (
	RejectQueueFull      = "queue_full"
	RejectQueueTimeout   = "queue_timeout"
	RejectPerKeyLimit    = "per_key_limit"
	RejectMemoryPressure = "memory_pressure"
)

var (
	// ErrQueryQueueFull reports a query refused because the wait queue is full
	// or queuing is disabled (max_queued=0 or queue_timeout=0).
	ErrQueryQueueFull = fmt.Errorf("%w: query queue full", ErrTooManyQueries)
	// ErrQueryQueueTimeout reports a query that waited queue_timeout without
	// receiving an execution slot.
	ErrQueryQueueTimeout = fmt.Errorf("%w: query queue timeout", ErrTooManyQueries)
	// ErrKeyConcurrencyLimit reports a query refused or timed out because its
	// API key reached its per-key concurrency or queue limit.
	ErrKeyConcurrencyLimit = fmt.Errorf("%w: API key concurrency limit", ErrTooManyQueries)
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
	KeyID         string
	KeyName       string
	KeyLimit      int
	KeyActive     int
	KeyQueued     int
	MemUsed       int64
	MemLimit      int64
	TimedOut      bool
	Cause         error
}

func (e *AdmissionError) Error() string {
	switch e.Reason {
	case RejectQueueTimeout:
		return fmt.Sprintf("no query slot became free within %s (query.max_concurrent is %d, queued %d)",
			e.Wait, e.MaxConcurrent, e.Queued)
	case RejectMemoryPressure:
		if errors.Is(e.Cause, ErrQueryQueueTimeout) {
			if e.MemUsed > 0 || e.MemLimit > 0 {
				return fmt.Sprintf("running queries hold %s, the limit of query.max_total_memory; no memory became free within %s",
					mem.FormatBytesCompact(e.MemUsed), e.Wait)
			}
			return fmt.Sprintf("query memory pool pressure did not clear within %s (query.max_total_memory)",
				e.Wait)
		}
		if e.MemUsed > 0 || e.MemLimit > 0 {
			return fmt.Sprintf("running queries hold %s of the %s query.max_total_memory limit (queued %d)",
				mem.FormatBytesCompact(e.MemUsed), mem.FormatBytesCompact(e.MemLimit), e.Queued)
		}
		return fmt.Sprintf("query memory pool under pressure (query.max_total_memory, queued %d)",
			e.Queued)
	case RejectPerKeyLimit:
		keyLabel := e.KeyName
		if keyLabel == "" {
			keyLabel = e.KeyID
		}
		if keyLabel != "" && e.KeyLimit > 0 {
			noun := "queries"
			if e.KeyLimit == 1 {
				noun = "query"
			}
			if e.TimedOut {
				return fmt.Sprintf("key %s already runs %d %s, its limit; none finished within %s",
					keyLabel, e.KeyLimit, noun, e.Wait)
			}
			if e.MaxQueued <= 0 || e.Wait <= 0 {
				return fmt.Sprintf("key %s already runs %d %s, its limit (queuing disabled)",
					keyLabel, e.KeyLimit, noun)
			}
			return fmt.Sprintf("key %s already runs %d %s, its limit (key queue full, queued %d)",
				keyLabel, e.KeyLimit, noun, e.KeyQueued)
		}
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
	if errors.Is(err, ErrKeyConcurrencyLimit) {
		return RejectPerKeyLimit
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
	maxCachedIdleKeys           = 64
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
	// MaxConcurrentPerKey sets the server-wide work-conserving per-key cap
	// (0 = uncapped). Keys without an explicit KeyQuota cap may burst up to
	// MaxConcurrent when no other key is waiting and yield back when contested.
	MaxConcurrentPerKey int
	MaxQueued           int
	QueueTimeout        time.Duration
	// KeyQuota resolves explicit per-key strict caps and human-readable names.
	KeyQuota KeyQuotaProvider
	// QueryPool enables memory-pressure admission gating (>90% hold, <=85% resume)
	// with event-driven release wakeups from the shared query BytePool.
	QueryPool *mem.BytePool
	// MemPressure is an optional custom memory-pressure probe returning (used, limit)
	// bytes when QueryPool is nil. Callers may also invoke NotifyMemoryReleased to
	// wake queued waiters immediately when memory frees.
	MemPressure func() (used, limit int64)
}

type activeSlot struct {
	kq      *keyQueue
	startNS int64
	release func()
	next    int32
	inUse   bool
}

type keyQueue struct {
	keyID       string
	active      int
	deficit     int
	sliceIdx    int
	interactive waiterList
	background  waiterList
	nextFree    *keyQueue
}

func (kq *keyQueue) totalQueued() int {
	return kq.interactive.len + kq.background.len
}

type admissionWaiter struct {
	req         AdmissionRequest
	kq          *keyQueue
	enqueuedNS  int64
	submittedNS int64
	ready       chan struct{}
	prev        *admissionWaiter
	next        *admissionWaiter
	release     func()
	slotIdx     int
	queued      bool
	granted     bool
	closed      bool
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
// per-API-key Deficit Round-Robin scheduling with strict and work-conserving
// caps, bounded FIFO waiting per QueryClass, interactive-over-background
// priority with starvation protection, hysteresis memory-pressure gating,
// EWMA Retry-After hints, and leak-free mid-wait cancellation.
type FairQueueScheduler struct {
	// Read-mostly configuration isolated from hot mutable atomics by a full
	// 128-byte cache-line/spatial-prefetcher guard.
	maxActive         int
	maxPerKey         int
	fastLimit         uint64 // maxActive when bounded, activeMask when unbounded, 0 when custom memPressure
	maxQueued         int
	queueTimeout      time.Duration
	epoch             time.Time
	keyQuota          KeyQuotaProvider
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
	unauthQueue            keyQueue
	keys                   map[string]*keyQueue
	activeKeys             []*keyQueue
	lastKey                *keyQueue
	freeKeyQueue           *keyQueue
	freeKeyCount           int
}

// NewFairQueueScheduler constructs a FairQueueScheduler with the given config.
func NewFairQueueScheduler(cfg FairQueueConfig) *FairQueueScheduler {
	if cfg.MaxConcurrent < 0 {
		cfg.MaxConcurrent = 0
	}
	if cfg.MaxConcurrentPerKey < 0 {
		cfg.MaxConcurrentPerKey = 0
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
		maxPerKey:    cfg.MaxConcurrentPerKey,
		fastLimit:    fastLimit,
		maxQueued:    cfg.MaxQueued,
		queueTimeout: cfg.QueueTimeout,
		epoch:        time.Now(),
		keyQuota:     cfg.KeyQuota,
		queryPool:    cfg.QueryPool,
		memPressure:  cfg.MemPressure,
		freeHead:     -1,
		unauthQueue:  keyQueue{sliceIdx: -1},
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

	var strictCap, effCap int
	if req.KeyID != "" {
		if s.keyQuota != nil {
			strictCap, effCap = s.resolveKeyCapsProvider(req.KeyID)
		} else {
			effCap = s.maxPerKey
		}
	}
	kq := s.getKeyQueueLocked(req.KeyID)

	memBlocked := s.memPressure != nil && s.memoryHoldingLocked()
	globalFull := s.maxActive > 0 && active >= s.maxActive
	keyStrictBlocked := strictCap > 0 && kq.active >= strictCap

	if !globalFull && !memBlocked && !keyStrictBlocked && kq.totalQueued() == 0 {
		rel := s.grantSlotLocked(kq, req.Weight, startNS)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		return rel, nil, nil
	}

	// Slow path: slots full, memory pressure active, or key at its strict cap.
	if s.maxQueued <= 0 || s.queueTimeout <= 0 {
		err := s.rejectEnqueueLocked(kq, strictCap, effCap, memBlocked, keyStrictBlocked, false)
		s.maybeDeactivateKeyQueueLocked(kq)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		return nil, nil, err
	}

	if req.KeyID != "" && effCap > 0 && kq.totalQueued() >= s.keyQueueCapLocked(effCap) {
		err := s.rejectEnqueueLocked(kq, strictCap, effCap, memBlocked, keyStrictBlocked, true)
		s.maybeDeactivateKeyQueueLocked(kq)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		return nil, nil, err
	}

	if s.queued >= s.maxQueued {
		err := s.rejectEnqueueLocked(kq, strictCap, effCap, memBlocked, keyStrictBlocked, false)
		s.maybeDeactivateKeyQueueLocked(kq)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		return nil, nil, err
	}

	w := s.getWaiter(req, kq, startNS)
	if req.Class == ClassBackground {
		kq.background.pushBack(w)
	} else {
		kq.interactive.pushBack(w)
	}
	s.activateKeyQueueLocked(kq)
	s.queued++
	s.queuedAtomic.Store(int64(s.queued))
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
			wait := max(time.Duration(0), time.Since(s.epoch)-time.Duration(w.enqueuedNS))
			s.putWaiter(w)
			if closed || !granted {
				return nil, wait, ErrSchedulerClosed
			}
			return rel, wait, nil

		case <-ctx.Done():
			wait := max(time.Duration(0), time.Since(s.epoch)-time.Duration(w.enqueuedNS))
			s.cancelWaiter(w)
			return nil, wait, context.Cause(ctx)

		case <-timer.C:
			wait := max(time.Duration(0), time.Since(s.epoch)-time.Duration(w.enqueuedNS))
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
		kq := w.kq
		s.unlinkWaiterLocked(w)
		s.maybeDeactivateKeyQueueLocked(kq)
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
		kq := w.kq
		s.unlinkWaiterLocked(w)
		err := s.timeoutErrorLocked(w.req.KeyID, kq, false)
		s.maybeDeactivateKeyQueueLocked(kq)
		s.refreshSlowBitLocked()
		s.mu.Unlock()
		s.putWaiter(w)
		return err
	}
	granted := w.granted
	slotIdx := w.slotIdx
	closed := w.closed
	err := s.timeoutErrorLocked(w.req.KeyID, w.kq, granted)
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

// NotifyKeyQuotaChanged wakes queued waiters when an API key's configured
// concurrency limit is raised or removed.
func (s *FairQueueScheduler) NotifyKeyQuotaChanged() {
	if s.queuedAtomic.Load() == 0 {
		return
	}
	nowNS := int64(time.Since(s.epoch))
	s.mu.Lock()
	if !s.closed && s.queued > 0 {
		s.fastState.Or(slowBit)
		s.drainLocked(nowNS)
		s.refreshSlowBitLocked()
	}
	s.mu.Unlock()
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
	for _, kq := range s.activeKeys {
		if kq.keyID == "" {
			continue
		}
		if kq.active > 0 {
			if st.ActiveByKey == nil {
				st.ActiveByKey = make(map[string]int, len(s.activeKeys))
			}
			st.ActiveByKey[kq.keyID] = kq.active
		}
		if q := kq.totalQueued(); q > 0 {
			if st.QueuedByKey == nil {
				st.QueuedByKey = make(map[string]int, len(s.activeKeys))
			}
			st.QueuedByKey[kq.keyID] = q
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
	for i := len(s.activeKeys) - 1; i >= 0; i-- {
		kq := s.activeKeys[i]
		for kq.interactive.head != nil {
			w := kq.interactive.head
			kq.interactive.remove(w)
			w.queued = false
			w.closed = true
			w.ready <- struct{}{}
		}
		for kq.background.head != nil {
			w := kq.background.head
			kq.background.remove(w)
			w.queued = false
			w.closed = true
			w.ready <- struct{}{}
		}
		s.maybeDeactivateKeyQueueLocked(kq)
	}
	s.queued = 0
	s.queuedAtomic.Store(0)
	s.mu.Unlock()
}

func (s *FairQueueScheduler) refreshSlowBitLocked() {
	if s.closed || s.queued > 0 || s.memHolding {
		s.fastState.Or(slowBit)
	} else {
		s.fastState.And(^slowBit)
	}
}

func (s *FairQueueScheduler) grantSlotLocked(kq *keyQueue, weight int, startNS int64) func() {
	idx := s.allocSlotLocked(kq, startNS)
	s.fastState.Add(1)
	kq.active++
	s.activateKeyQueueLocked(kq)
	if len(s.activeKeys) > 1 {
		if weight <= 0 {
			weight = 1
		}
		kq.deficit -= weight
	}
	return s.slots[idx].release
}

func (s *FairQueueScheduler) allocSlotLocked(kq *keyQueue, startNS int64) int {
	var idx int
	if s.freeHead >= 0 {
		idx = int(s.freeHead)
		s.freeHead = s.slots[idx].next
	} else {
		idx = s.growSlotLocked()
	}
	slot := &s.slots[idx]
	slot.kq = kq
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
	kq := slot.kq
	slot.kq = nil
	startNS := slot.startNS
	slot.next = s.freeHead
	s.freeHead = int32(idx)

	s.fastState.Add(^uint64(0))
	if kq != nil {
		kq.active--
		s.maybeDeactivateKeyQueueLocked(kq)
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
	for s.queued > 0 && (s.maxActive == 0 || int(s.fastState.Load()&activeMask) < s.maxActive) {
		if s.memPressure != nil && s.memoryHoldingLocked() {
			return
		}
		w := s.popNextWaiterLocked(nowNS)
		if w == nil {
			return
		}
		kq := w.kq
		idx := s.allocSlotLocked(kq, nowNS)
		s.fastState.Add(1)
		kq.active++
		s.activateKeyQueueLocked(kq)
		weight := w.req.Weight
		if weight <= 0 {
			weight = 1
		}
		kq.deficit -= weight
		w.granted = true
		w.slotIdx = idx
		w.release = s.slots[idx].release
		w.ready <- struct{}{}
	}
}

func (s *FairQueueScheduler) popNextWaiterLocked(nowNS int64) *admissionWaiter {
	s.normalizeDeficitsLocked()

	var (
		bestInterUnder, bestBgUnder *keyQueue
		bestInterBurst, bestBgBurst *keyQueue
	)
	oldestBgUnder := int64(math.MaxInt64)
	oldestBgBurst := int64(math.MaxInt64)

	for _, kq := range s.activeKeys {
		if kq.interactive.len == 0 && kq.background.len == 0 {
			continue
		}
		var strictCap, effCap int
		if kq.keyID != "" {
			if s.keyQuota != nil {
				strictCap, effCap = s.resolveKeyCapsProvider(kq.keyID)
			} else {
				effCap = s.maxPerKey
			}
		}
		if strictCap > 0 && kq.active >= strictCap {
			continue
		}

		if strictCap == 0 && effCap > 0 && kq.active >= effCap {
			if kq.interactive.len > 0 && betterKeyCandidate(kq, bestInterBurst, kq.interactive.head, classHead(bestInterBurst, ClassInteractive)) {
				bestInterBurst = kq
			}
			if kq.background.len > 0 {
				bgHead := kq.background.head
				if bgHead.enqueuedNS < oldestBgBurst {
					oldestBgBurst = bgHead.enqueuedNS
				}
				if betterKeyCandidate(kq, bestBgBurst, bgHead, classHead(bestBgBurst, ClassBackground)) {
					bestBgBurst = kq
				}
			}
			continue
		}

		if kq.interactive.len > 0 && betterKeyCandidate(kq, bestInterUnder, kq.interactive.head, classHead(bestInterUnder, ClassInteractive)) {
			bestInterUnder = kq
		}
		if kq.background.len > 0 {
			bgHead := kq.background.head
			if bgHead.enqueuedNS < oldestBgUnder {
				oldestBgUnder = bgHead.enqueuedNS
			}
			if betterKeyCandidate(kq, bestBgUnder, bgHead, classHead(bestBgUnder, ClassBackground)) {
				bestBgUnder = kq
			}
		}
	}

	bestInter, bestBg, oldestBgNS := bestInterUnder, bestBgUnder, oldestBgUnder
	if bestInter == nil && bestBg == nil {
		bestInter, bestBg, oldestBgNS = bestInterBurst, bestBgBurst, oldestBgBurst
	}
	if bestInter == nil && bestBg == nil {
		return nil
	}

	var w *admissionWaiter
	switch {
	case bestInter == nil:
		w = bestBg.background.head
		s.consecutiveInteractive = 0
	case bestBg == nil:
		w = bestInter.interactive.head
		s.consecutiveInteractive = 0
	default:
		promote := s.consecutiveInteractive >= maxConsecutiveInter ||
			(s.queueTimeout > 0 && nowNS-oldestBgNS > int64(s.queueTimeout/2))
		if promote {
			w = bestBg.background.head
			s.consecutiveInteractive = 0
		} else {
			w = bestInter.interactive.head
			s.consecutiveInteractive++
		}
	}
	s.unlinkWaiterLocked(w)
	return w
}

func (s *FairQueueScheduler) normalizeDeficitsLocked() {
	maxDef := math.MinInt
	for _, kq := range s.activeKeys {
		if kq.totalQueued() == 0 {
			continue
		}
		if kq.deficit > maxDef {
			maxDef = kq.deficit
		}
	}
	if maxDef < 0 && maxDef != math.MinInt {
		shift := -maxDef
		for _, kq := range s.activeKeys {
			if kq.totalQueued() == 0 {
				continue
			}
			kq.deficit += shift
		}
	}
}

func classHead(kq *keyQueue, class QueryClass) *admissionWaiter {
	if kq == nil {
		return nil
	}
	if class == ClassBackground {
		return kq.background.head
	}
	return kq.interactive.head
}

func betterKeyCandidate(cand, cur *keyQueue, wCand, wCur *admissionWaiter) bool {
	if cur == nil {
		return true
	}
	if cand.active != cur.active {
		return cand.active < cur.active
	}
	if cand.deficit != cur.deficit {
		return cand.deficit > cur.deficit
	}
	return wCand.submittedNS < wCur.submittedNS
}

func (s *FairQueueScheduler) unlinkWaiterLocked(w *admissionWaiter) {
	kq := w.kq
	if w.req.Class == ClassBackground {
		kq.background.remove(w)
	} else {
		kq.interactive.remove(w)
	}
	w.queued = false
	s.queued--
	s.queuedAtomic.Store(int64(s.queued))
}

//go:noinline
func (s *FairQueueScheduler) resolveKeyCapsProvider(keyID string) (strictCap, effCap int) {
	strictCap, _ = s.keyQuota.KeyMaxConcurrent(keyID)
	if strictCap > 0 {
		return strictCap, strictCap
	}
	return 0, s.maxPerKey
}

func (s *FairQueueScheduler) resolveKeyQuota(keyID string) (strictCap, effCap int, keyName string) {
	if keyID == "" {
		return 0, 0, ""
	}
	if s.keyQuota != nil {
		strictCap, keyName = s.keyQuota.KeyMaxConcurrent(keyID)
		if strictCap < 0 {
			strictCap = 0
		}
	}
	if strictCap > 0 {
		return strictCap, strictCap, keyName
	}
	return 0, s.maxPerKey, keyName
}

func (s *FairQueueScheduler) keyQueueCapLocked(effCap int) int {
	if effCap <= 0 || s.maxQueued <= 0 {
		return s.maxQueued
	}
	if s.maxActive > 0 {
		if effCap >= s.maxActive {
			return s.maxQueued
		}
		return max(1, min(s.maxQueued, (s.maxQueued*effCap)/s.maxActive))
	}
	return min(s.maxQueued, max(1, effCap*4))
}

func (s *FairQueueScheduler) rejectEnqueueLocked(
	kq *keyQueue,
	strictCap, effCap int,
	memBlocked, keyStrictBlocked, keyQueueFull bool,
) *AdmissionError {
	if memBlocked {
		var memUsed, memLimit int64
		if s.memPressure != nil {
			memUsed, memLimit = s.memPressure()
		}
		return &AdmissionError{
			Reason:        RejectMemoryPressure,
			MaxConcurrent: s.maxActive,
			MaxQueued:     s.maxQueued,
			Queued:        s.queued,
			Wait:          s.queueTimeout,
			RetryAfter:    s.retryAfterSecondsLocked(),
			MemUsed:       memUsed,
			MemLimit:      memLimit,
			Cause:         ErrQueryQueueFull,
		}
	}
	if kq.keyID != "" && effCap > 0 && (keyQueueFull || keyStrictBlocked) {
		_, _, keyName := s.resolveKeyQuota(kq.keyID)
		limit := strictCap
		if limit <= 0 {
			limit = effCap
		}
		return &AdmissionError{
			Reason:        RejectPerKeyLimit,
			MaxConcurrent: s.maxActive,
			MaxQueued:     s.maxQueued,
			Queued:        s.queued,
			Wait:          s.queueTimeout,
			RetryAfter:    s.retryAfterForKeyLocked(kq.totalQueued(), limit),
			KeyID:         kq.keyID,
			KeyName:       keyName,
			KeyLimit:      limit,
			KeyActive:     kq.active,
			KeyQueued:     kq.totalQueued(),
			Cause:         ErrKeyConcurrencyLimit,
		}
	}
	return &AdmissionError{
		Reason:        RejectQueueFull,
		MaxConcurrent: s.maxActive,
		MaxQueued:     s.maxQueued,
		Queued:        s.queued,
		Wait:          s.queueTimeout,
		RetryAfter:    s.retryAfterSecondsLocked(),
		Cause:         ErrQueryQueueFull,
	}
}

func (s *FairQueueScheduler) timeoutErrorLocked(keyID string, kq *keyQueue, granted bool) *AdmissionError {
	if s.memHolding {
		var memUsed, memLimit int64
		if s.memPressure != nil {
			memUsed, memLimit = s.memPressure()
		}
		return &AdmissionError{
			Reason:        RejectMemoryPressure,
			MaxConcurrent: s.maxActive,
			MaxQueued:     s.maxQueued,
			Queued:        s.queued,
			Wait:          s.queueTimeout,
			RetryAfter:    s.retryAfterSecondsLocked(),
			MemUsed:       memUsed,
			MemLimit:      memLimit,
			TimedOut:      true,
			Cause:         ErrQueryQueueTimeout,
		}
	}
	strictCap, effCap, keyName := s.resolveKeyQuota(keyID)
	keyActive := 0
	keyQueued := 0
	if kq != nil {
		keyActive = kq.active
		if granted && keyActive > 0 {
			keyActive--
		}
		keyQueued = kq.totalQueued()
	}
	if keyID != "" && effCap > 0 && ((strictCap > 0 && keyActive >= strictCap) || keyActive >= effCap) {
		limit := strictCap
		if limit <= 0 {
			limit = effCap
		}
		return &AdmissionError{
			Reason:        RejectPerKeyLimit,
			MaxConcurrent: s.maxActive,
			MaxQueued:     s.maxQueued,
			Queued:        s.queued,
			Wait:          s.queueTimeout,
			RetryAfter:    s.retryAfterForKeyLocked(keyQueued, limit),
			KeyID:         keyID,
			KeyName:       keyName,
			KeyLimit:      limit,
			KeyActive:     keyActive,
			KeyQueued:     keyQueued,
			TimedOut:      true,
			Cause:         ErrKeyConcurrencyLimit,
		}
	}
	return &AdmissionError{
		Reason:        RejectQueueTimeout,
		MaxConcurrent: s.maxActive,
		MaxQueued:     s.maxQueued,
		Queued:        s.queued,
		Wait:          s.queueTimeout,
		RetryAfter:    s.retryAfterSecondsLocked(),
		TimedOut:      true,
		Cause:         ErrQueryQueueTimeout,
	}
}

func (s *FairQueueScheduler) getKeyQueueLocked(keyID string) *keyQueue {
	if keyID == "" {
		return &s.unauthQueue
	}
	if s.lastKey != nil && s.lastKey.keyID == keyID {
		return s.lastKey
	}
	if s.keys == nil {
		s.keys = make(map[string]*keyQueue, 8)
	}
	if kq, ok := s.keys[keyID]; ok {
		s.lastKey = kq
		return kq
	}
	var kq *keyQueue
	if s.freeKeyQueue != nil {
		kq = s.freeKeyQueue
		s.freeKeyQueue = kq.nextFree
		kq.nextFree = nil
		s.freeKeyCount--
	} else {
		kq = &keyQueue{sliceIdx: -1}
	}
	kq.keyID = keyID
	kq.sliceIdx = -1
	s.keys[keyID] = kq
	s.lastKey = kq
	return kq
}

func (s *FairQueueScheduler) activateKeyQueueLocked(kq *keyQueue) {
	if kq.sliceIdx >= 0 {
		return
	}
	kq.sliceIdx = len(s.activeKeys)
	s.activeKeys = append(s.activeKeys, kq)
}

func (s *FairQueueScheduler) maybeDeactivateKeyQueueLocked(kq *keyQueue) {
	if kq == nil || kq.active > 0 || kq.interactive.len > 0 || kq.background.len > 0 {
		return
	}
	kq.deficit = 0
	if kq.sliceIdx >= 0 {
		lastIdx := len(s.activeKeys) - 1
		if kq.sliceIdx != lastIdx {
			last := s.activeKeys[lastIdx]
			s.activeKeys[kq.sliceIdx] = last
			last.sliceIdx = kq.sliceIdx
		}
		s.activeKeys[lastIdx] = nil
		s.activeKeys = s.activeKeys[:lastIdx]
		kq.sliceIdx = -1
	}
	if kq != &s.unauthQueue && len(s.keys) > maxCachedIdleKeys {
		s.evictIdleKeyQueueLocked(kq)
	}
}

//go:noinline
func (s *FairQueueScheduler) evictIdleKeyQueueLocked(kq *keyQueue) {
	delete(s.keys, kq.keyID)
	if s.lastKey == kq {
		s.lastKey = nil
	}
	kq.keyID = ""
	if s.freeKeyCount < maxCachedIdleKeys {
		kq.nextFree = s.freeKeyQueue
		s.freeKeyQueue = kq
		s.freeKeyCount++
	}
}

func (s *FairQueueScheduler) retryAfterForKeyLocked(keyQueued, keyCap int) int {
	if keyCap <= 0 {
		return s.retryAfterSecondsLocked()
	}
	ewmaNS := s.ewmaNS
	if !s.ewmaInit {
		if v := s.ewmaNSAtomic.Load(); v >= 0 {
			ewmaNS = float64(v)
		} else {
			return minRetryAfterSec
		}
	}
	estSec := (ewmaNS / 1e9) * float64(keyQueued+1) / float64(keyCap)
	sec := int(math.Ceil(estSec))
	return max(minRetryAfterSec, min(maxRetryAfterSec, sec))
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

func (s *FairQueueScheduler) getWaiter(req AdmissionRequest, kq *keyQueue, nowNS int64) *admissionWaiter {
	w := admissionWaiterPool.Get().(*admissionWaiter)
	w.req = req
	w.kq = kq
	w.enqueuedNS = nowNS
	if !req.Submitted.IsZero() {
		w.submittedNS = int64(req.Submitted.Sub(s.epoch))
	} else {
		w.submittedNS = nowNS
	}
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
	w.kq = nil
	w.release = nil
	w.prev = nil
	w.next = nil
	admissionWaiterPool.Put(w)
}

func pctOfInt64(v, pct int64) int64 {
	return (v/100)*pct + ((v%100)*pct)/100
}
