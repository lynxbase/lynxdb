package colstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const admissionCacheLinePad = 64

// BackpressureConfig applies the same watermarks to every index and their
// sum. Zero disables a watermark. A zero timeout skips pacing and fails fast.
type BackpressureConfig struct {
	ThrottleRunsToMerge, MaxRunsToMerge int
	ThrottleParts, MaxParts             int
	WaitTimeout                         time.Duration
}

// BackpressureObserver receives one observation per wait or rejected batch.
type BackpressureObserver interface {
	ObserveIngestBackpressureWait(time.Duration)
	ObserveIngestRejected(reason string)
}

// BackpressureError reports a write refused before ingest or WAL commit.
type BackpressureError struct {
	Reason       string
	Count, Limit int
	RetryAfter   time.Duration
}

func (e *BackpressureError) Error() string {
	return fmt.Sprintf("colstore: ingest paused by %s (count %d, limit %d, retry after %s)", e.Reason, e.Count, e.Limit, e.RetryAfter.Round(time.Millisecond))
}

// IngestRetryAfter returns zero for errors unrelated to ingest pressure.
func IngestRetryAfter(err error) time.Duration {
	if e, ok := errors.AsType[*BackpressureError](err); ok {
		return max(minRetryAfter, e.RetryAfter)
	}
	if e, ok := errors.AsType[*IngestBufferFullError](err); ok {
		return max(minRetryAfter, e.RetryAfter)
	}
	if errors.Is(err, ErrIngestBufferFull) {
		return minRetryAfter
	}
	return 0
}

// IngestAdmission publishes pressure at commit time. Since all counts are
// nonnegative and limits are identical, the server sum dominates every
// index. A writer needs only one load, even for an index being created.
// Padding isolates the read-mostly active flag from mutex and counter writes.
type IngestAdmission struct {
	active atomic.Bool
	_      [admissionCacheLinePad - 1]byte

	runsDue atomic.Int64
	_       [admissionCacheLinePad - 8]byte

	mu       sync.Mutex
	config   BackpressureConfig
	parts    debt
	runs     debt
	wake     chan struct{}
	closed   bool
	workers  *MergeWorkerPool
	observer BackpressureObserver
}

type debt struct {
	count int
	hard  bool
	// EWMA of seconds per retired unit from completed merge commits only.
	seconds float64
}

func (d *debt) add(delta int) {
	d.count += delta
	if d.count < 0 {
		d.count = 0
	}
}

func (d *debt) observeDrain(elapsed time.Duration, retired int) {
	if elapsed <= 0 || retired <= 0 {
		return
	}
	sample := min(maxRetryAfter.Seconds(), elapsed.Seconds()/float64(retired))
	if d.seconds == 0 {
		d.seconds = sample
	} else {
		d.seconds += (sample - d.seconds) / 8
	}
}

// Resume at or below 90%, rounded down. Even a ceiling of one has a
// distinct resume point and the calculation cannot overflow.
func resume(limit int) int { return limit - 1 - (limit-1)/10 }

func (d *debt) pressured(soft, limit int) bool {
	d.hard = limit > 0 && (d.count >= limit || (d.hard && d.count > resume(limit)))
	return d.hard || soft > 0 && d.count > soft
}

func (d *debt) delay(soft, limit int, maxWait time.Duration) time.Duration {
	if soft <= 0 || d.count <= soft || maxWait <= 0 {
		return 0
	}
	excess := float64(d.count - soft)
	span := float64(soft)
	if limit > soft {
		span = float64(limit - soft)
	}
	ratio := min(1.0, excess/span)
	var secs float64
	if d.seconds > 0 {
		// Scale from a small fraction at soft+1 up to the estimated catch-up
		// duration as count approaches the ceiling.
		secs = excess * d.seconds * ratio
	} else {
		// Before any merge completes, ramp proportionally up to min(maxWait, 250ms).
		secs = min(maxWait.Seconds(), 0.25) * ratio
	}
	delay := time.Duration(min(maxWait.Seconds(), secs) * float64(time.Second))
	if delay < time.Millisecond {
		return min(time.Millisecond, maxWait)
	}
	return delay
}

func (d *debt) rejection(reason string, limit int) *BackpressureError {
	seconds := float64(max(1, d.count-resume(limit))) * d.seconds
	retry := time.Duration(min(maxRetryAfter.Seconds(), max(minRetryAfter.Seconds(), seconds)) * float64(time.Second))
	return &BackpressureError{Reason: reason, Count: d.count, Limit: limit, RetryAfter: retry}
}

// NewIngestAdmission creates a controller shared by all stores in a database.
func NewIngestAdmission(cfg BackpressureConfig, workers *MergeWorkerPool, observer BackpressureObserver) *IngestAdmission {
	return &IngestAdmission{config: cfg, workers: workers, observer: observer}
}

// Configure replaces all watermarks atomically and rechecks parked writers.
func (a *IngestAdmission) Configure(cfg BackpressureConfig) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.config.MaxParts != cfg.MaxParts {
		a.parts.hard = false
	}
	if a.config.MaxRunsToMerge != cfg.MaxRunsToMerge {
		a.runs.hard = false
	}
	a.config = cfg
	a.publish(true)
}

// ObserveMergeDrain updates the EWMA drain-rate estimators from a completed
// merge commit so idle intervals, index drops, and retention deletes cannot
// skew pacing delays or Retry-After hints.
func (a *IngestAdmission) ObserveMergeDrain(elapsed time.Duration, partsRetired, runsRetired int) {
	if a == nil || elapsed <= 0 || (partsRetired <= 0 && runsRetired <= 0) {
		return
	}
	a.mu.Lock()
	a.parts.observeDrain(elapsed, partsRetired)
	a.runs.observeDrain(elapsed, runsRetired)
	a.mu.Unlock()
}

func (a *IngestAdmission) change(parts, runs int) {
	if a == nil || parts == 0 && runs == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.parts.add(parts)
	a.runs.add(runs)
	if runs != 0 {
		a.runsDue.Store(int64(a.runs.count))
	}
	a.publish(parts < 0 || runs < 0)
}

func (a *IngestAdmission) publish(wake bool) {
	c := a.config
	parts := a.parts.pressured(c.ThrottleParts, c.MaxParts)
	runs := a.runs.pressured(c.ThrottleRunsToMerge, c.MaxRunsToMerge)
	next := parts || runs
	// Avoid writing the read-mostly active cache line when the state is unchanged.
	if a.active.Load() != next {
		a.active.Store(next)
		if next {
			a.workers.Notify()
		}
	}
	if wake && a.wake != nil {
		close(a.wake)
		a.wake = nil
	}
}

// Close releases outstanding waits on database shutdown.
func (a *IngestAdmission) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	if a.wake != nil {
		close(a.wake)
		a.wake = nil
	}
}

// RunsDue includes committed inputs until their replacement commits.
func (a *IngestAdmission) RunsDue() int { return int(a.runsDue.Load()) }

// Active indicates that auto-sized merges can use the CPU yielded by ingest.
func (a *IngestAdmission) Active() bool { return a != nil && a.active.Load() }

// Admit waits only when committed debt exceeds a configured watermark.
func (a *IngestAdmission) Admit(ctx context.Context) error {
	if !a.Active() {
		return nil
	}
	return a.wait(ctx)
}

func (a *IngestAdmission) wait(ctx context.Context) (err error) {
	start := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	var timer *time.Timer
	var expiredBeforeTimer bool
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		if a.observer != nil {
			if timer != nil || expiredBeforeTimer {
				a.observer.ObserveIngestBackpressureWait(time.Since(start))
			}
			if e, ok := err.(*BackpressureError); ok {
				a.observer.ObserveIngestRejected(e.Reason)
			}
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		a.mu.Lock()
		if a.closed {
			a.mu.Unlock()
			return ErrClosed
		}
		c := a.config
		elapsed := time.Since(start)
		budgetLeft := c.WaitTimeout - elapsed
		var remaining time.Duration
		if !a.parts.hard && !a.runs.hard {
			softDelay := max(
				a.parts.delay(c.ThrottleParts, c.MaxParts, c.WaitTimeout),
				a.runs.delay(c.ThrottleRunsToMerge, c.MaxRunsToMerge, c.WaitTimeout),
			)
			if softDelay <= 0 || budgetLeft <= 0 {
				a.mu.Unlock()
				return nil
			}
			remaining = min(budgetLeft, softDelay-elapsed)
			if remaining <= 0 {
				a.mu.Unlock()
				return nil
			}
		} else {
			if budgetLeft <= 0 {
				// Lock contention or scheduling can exhaust a positive budget
				// before the first timer. A zero budget is a fail-fast rejection.
				expiredBeforeTimer = timer == nil && c.WaitTimeout > 0
				if a.parts.hard {
					err = a.parts.rejection("max_parts", c.MaxParts)
				} else {
					err = a.runs.rejection("merge_backlog", c.MaxRunsToMerge)
				}
				a.mu.Unlock()
				return err
			}
			remaining = budgetLeft
		}
		if a.wake == nil {
			a.wake = make(chan struct{})
		}
		ch := a.wake
		a.mu.Unlock()
		if timer == nil {
			timer = time.NewTimer(remaining)
		} else {
			timer.Reset(remaining)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		case <-timer.C:
		}
	}
}
