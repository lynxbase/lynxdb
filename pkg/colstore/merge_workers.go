package colstore

import (
	"context"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultIngestPressureWindow is the trailing window after a committed flush
// during which ingest is still treated as active for query and merge worker
// pacing.
const DefaultIngestPressureWindow = 2 * time.Second

// DefaultMergeWorkers returns the automatic background merge worker budget
// under contention for a host with cpus logical processors:
//   - cpus <= 4: max(1, cpus/2)
//   - cpus >= 5: max(2, cpus/4) (equals max(2, cpus/4) for >= 8 vCPUs)
func DefaultMergeWorkers(cpus int) int {
	if cpus <= 0 {
		cpus = runtime.GOMAXPROCS(0)
	}
	if cpus <= 4 {
		return max(1, cpus/2)
	}
	return max(2, cpus/4)
}

// DefaultQueryWorkersUnderPressure returns the automatic per-query scan worker
// cap when ingest pressure is active, reserving at least 25% of CPUs for
// ingest HTTP parsing, shredding, and disk flushes.
func DefaultQueryWorkersUnderPressure(cpus int) int {
	if cpus <= 0 {
		cpus = runtime.GOMAXPROCS(0)
	}
	return max(1, (cpus*3)/4)
}

// DefaultBackgroundQueryWorkersUnderPressure returns the automatic per-query
// scan worker cap for background query jobs under active ingest or interactive
// query contention.
func DefaultBackgroundQueryWorkersUnderPressure(cpus int) int {
	if cpus <= 0 {
		cpus = runtime.GOMAXPROCS(0)
	}
	return max(1, cpus/2)
}

// IngestActivity tracks server-wide active buffer flushes and the timestamp of
// the most recent flush completion using lock-free atomics.
type IngestActivity struct {
	activeFlushes atomic.Int32
	lastFlushUnix atomic.Int64 // unix nanos; 0 before first flush
	now           func() time.Time
}

// BeginFlush marks the start of a buffer flush write.
func (a *IngestActivity) BeginFlush() {
	if a == nil {
		return
	}
	a.activeFlushes.Add(1)
}

// EndFlush records flush completion before decrementing the active counter so
// callers never observe a gap between an active flush and the trailing window.
func (a *IngestActivity) EndFlush() {
	if a == nil {
		return
	}
	a.lastFlushUnix.Store(a.nowUnixNano())
	a.activeFlushes.Add(-1)
}

// ActiveFlushes returns the number of buffer flushes currently writing.
func (a *IngestActivity) ActiveFlushes() int {
	if a == nil {
		return 0
	}
	return int(a.activeFlushes.Load())
}

// Active reports whether a flush is running now or completed within window.
// When no flush has ever occurred, it avoids calling time.Now.
func (a *IngestActivity) Active(window time.Duration) bool {
	if a == nil {
		return false
	}
	if a.activeFlushes.Load() > 0 {
		return true
	}
	last := a.lastFlushUnix.Load()
	if last == 0 || window <= 0 {
		return false
	}
	return a.nowUnixNano()-last < int64(window)
}

func (a *IngestActivity) nowUnixNano() int64 {
	if a.now != nil {
		return a.now().UnixNano()
	}
	return time.Now().UnixNano()
}

// MergeWorkerPool coordinates server-wide background merge worker permits
// across all stores. When configured > 0, active merge workers are strictly
// capped at configured. When configured == 0 (auto), merges use
// DefaultMergeWorkers under contention, ramp up toward the boost cap as an index
// crosses MergeBacklog/2, and use all GOMAXPROCS when the server is idle.
type MergeWorkerPool struct {
	ch       chan struct{}
	cpus     int
	limits   atomic.Pointer[workerLimits]
	isBusy   atomic.Pointer[func() bool]
	pressure atomic.Pointer[func() float64]

	active  atomic.Int32
	waiters atomic.Int32

	mu     sync.Mutex
	wakeCh chan struct{}
}

// NewMergeWorkerPool creates a shared merge worker pool for a server.
// configured <= 0 selects automatic adaptive sizing for runtime.GOMAXPROCS(0).
func NewMergeWorkerPool(configured int) *MergeWorkerPool {
	return newMergeWorkerPool(configured, runtime.GOMAXPROCS(0))
}

type workerLimits struct{ fixed, base, boost, maxCap int }

func newMergeWorkerPool(configured, cpus int) *MergeWorkerPool {
	// Keep the channel stable across reloads. A struct{} slot has no payload.
	p := &MergeWorkerPool{ch: make(chan struct{}, max(65536, configured, cpus)), cpus: max(1, cpus), wakeCh: make(chan struct{})}
	p.Configure(configured, 0)
	return p
}

// Configure changes admission without invalidating permits held by running jobs.
// An explicit worker limit always wins. Automatic boost leaves a CPU for ingest.
func (p *MergeWorkerPool) Configure(fixed, boost int) {
	if p == nil {
		return
	}
	fixed = min(fixed, cap(p.ch))
	base := DefaultMergeWorkers(p.cpus)
	if boost <= 0 {
		boost = p.cpus / 2
	} else {
		base = min(base, boost)
	}
	c := &workerLimits{fixed: fixed, base: base, boost: max(base, min(boost, p.cpus-1)), maxCap: p.cpus}
	if fixed > 0 {
		c.maxCap = fixed
	}
	p.limits.Store(c)
	p.Notify()
}

// Channel returns the shared permit channel. Limit controls admission.
func (p *MergeWorkerPool) Channel() chan struct{} {
	if p == nil {
		return nil
	}
	return p.ch
}

// Fixed returns the explicit storage.merge_workers cap, or 0 in auto mode.
func (p *MergeWorkerPool) Fixed() int {
	if p == nil {
		return 0
	}
	return p.limits.Load().fixed
}

// MaxCap returns the maximum permit capacity of p.
func (p *MergeWorkerPool) MaxCap() int {
	if p == nil {
		return runtime.GOMAXPROCS(0)
	}
	return p.limits.Load().maxCap
}

// Active returns the number of merge worker permits currently held.
func (p *MergeWorkerPool) Active() int {
	if p == nil {
		return 0
	}
	return int(p.active.Load())
}

// SetProbes configures the server-wide contention (isBusy) and merge-debt
// (hasDebt) probes used in auto mode.
func (p *MergeWorkerPool) SetProbes(isBusy, hasDebt func() bool) {
	p.SetPressureProbes(isBusy, func() float64 {
		if hasDebt != nil && hasDebt() {
			return 1
		}
		return 0
	})
}

// SetPressureProbes supplies the fraction of the boost to admit while busy.
// A zero fraction preserves the foreground reserve, one admits the full boost.
func (p *MergeWorkerPool) SetPressureProbes(isBusy func() bool, pressure func() float64) {
	if p == nil {
		return
	}
	p.isBusy.Store(&isBusy)
	p.pressure.Store(&pressure)
}

// Limit returns the current dynamic permit ceiling of p.
func (p *MergeWorkerPool) Limit() int {
	if p == nil {
		return max(1, runtime.GOMAXPROCS(0))
	}
	c := p.limits.Load()
	if c.fixed > 0 {
		return c.fixed
	}
	busyFn := p.isBusy.Load()
	if busyFn == nil || *busyFn == nil || !(*busyFn)() {
		return c.maxCap
	}
	if f := p.pressure.Load(); f != nil && *f != nil && c.boost > c.base {
		fraction := min(1.0, max(0.0, (*f)()))
		return c.base + int(math.Ceil(float64(c.boost-c.base)*fraction))
	}
	return c.base
}

// TryAcquire claims a merge worker permit without blocking if active permits
// are below the current Limit().
func (p *MergeWorkerPool) TryAcquire() bool {
	if p == nil {
		return true
	}
	lim := int32(p.Limit())
	for {
		cur := p.active.Load()
		if cur >= lim {
			return false
		}
		if p.active.CompareAndSwap(cur, cur+1) {
			// Safe non-blocking send: Release drains p.ch before decrementing
			// p.active, so len(p.ch) + inflight sends <= p.active <= cap(p.ch).
			p.ch <- struct{}{}
			return true
		}
	}
}

// Acquire blocks until a merge worker permit is available or ctx is canceled.
func (p *MergeWorkerPool) Acquire(ctx context.Context) error {
	if p == nil || p.TryAcquire() {
		return nil
	}
	return p.acquireSlow(ctx)
}

//go:noinline
func (p *MergeWorkerPool) acquireSlow(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		p.mu.Lock()
		p.waiters.Add(1)
		ch := p.wakeCh
		p.mu.Unlock()

		if p.TryAcquire() {
			p.waiters.Add(-1)
			return nil
		}

		var tick <-chan time.Time
		if p.Fixed() == 0 {
			if timer == nil {
				timer = time.NewTimer(20 * time.Millisecond)
			} else {
				timer.Reset(20 * time.Millisecond)
			}
			tick = timer.C
		}

		select {
		case <-ch:
			p.waiters.Add(-1)
		case <-tick:
			p.waiters.Add(-1)
		case <-ctx.Done():
			p.waiters.Add(-1)
			return ctx.Err()
		}
	}
}

// Release returns a merge worker permit previously claimed by Acquire or
// TryAcquire and wakes waiting callers.
func (p *MergeWorkerPool) Release() {
	if p == nil {
		return
	}
	<-p.ch
	p.active.Add(-1)
	if p.waiters.Load() > 0 {
		p.wakeWaiters()
	}
}

// Notify wakes blocked Acquire callers after a backlog-boost or idle
// transition raises Limit().
func (p *MergeWorkerPool) Notify() {
	if p != nil && p.waiters.Load() > 0 {
		p.wakeWaiters()
	}
}

//go:noinline
func (p *MergeWorkerPool) wakeWaiters() {
	p.mu.Lock()
	close(p.wakeCh)
	p.wakeCh = make(chan struct{})
	p.mu.Unlock()
}

func (p *MergeWorkerPool) acquirer(budget *MergeBudget) func() (func(), bool) {
	if p == nil {
		return nil
	}
	release := func() {
		if budget != nil {
			budget.Release(parallelCoreReserve)
		}
		p.Release()
	}
	return func() (func(), bool) {
		if !p.TryAcquire() {
			return nil, false
		}
		if budget != nil && !budget.TryAcquire(parallelCoreReserve) {
			p.Release()
			return nil, false
		}
		return release, true
	}
}
