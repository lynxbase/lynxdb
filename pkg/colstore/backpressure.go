package colstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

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
type IngestAdmission struct {
	active      atomic.Bool
	runsDue     atomic.Int64
	mu          sync.Mutex
	config      BackpressureConfig
	parts, runs debt
	wake        chan struct{}
	closed      bool
	workers     *MergeWorkerPool
	observer    BackpressureObserver
}

type debt struct {
	count int
	hard  bool
	last  time.Time
	// EWMA of seconds per retired unit. Weighting time per unit avoids
	// outsized rate spikes from two merges finishing almost simultaneously.
	seconds float64
}

func (d *debt) update(delta int, now time.Time) {
	if d.count == 0 {
		d.last = now
	}
	d.count += delta
	if delta < 0 {
		sample := now.Sub(d.last).Seconds() / float64(-delta)
		if d.seconds == 0 {
			d.seconds = sample
		} else {
			d.seconds += (sample - d.seconds) / 8
		}
		d.last = now
	}
}

// Resume at or below 90%, rounded down. Even a ceiling of one has a
// distinct resume point and the calculation cannot overflow.
func resume(limit int) int { return limit - 1 - (limit-1)/10 }

func (d *debt) pressured(soft, limit int) bool {
	d.hard = limit > 0 && (d.count >= limit || (d.hard && d.count > resume(limit)))
	return d.hard || soft > 0 && d.count > soft
}

func (d *debt) delay(soft int) time.Duration {
	if soft == 0 || d.count <= soft {
		return 0
	}
	// Spread the estimated catch-up time over a window of append batches.
	// Until the first drain, ramp from zero to the cap at twice the watermark.
	const capDelay = 25 * time.Millisecond
	perUnit := d.seconds / 128
	if perUnit <= 0 {
		perUnit = capDelay.Seconds() / float64(soft)
	}
	return time.Duration(min(capDelay.Seconds(), float64(d.count-soft)*perUnit) * float64(time.Second))
}

func (d *debt) rejection(reason string, limit int) *BackpressureError {
	seconds := float64(d.count-resume(limit)) * d.seconds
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

func (a *IngestAdmission) change(parts, runs int) {
	if a == nil || parts == 0 && runs == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	now := time.Now()
	a.parts.update(parts, now)
	a.runs.update(runs, now)
	a.runsDue.Store(int64(a.runs.count))
	a.publish(parts < 0 || runs < 0)
}

func (a *IngestAdmission) publish(wake bool) {
	c := a.config
	parts := a.parts.pressured(c.ThrottleParts, c.MaxParts)
	runs := a.runs.pressured(c.ThrottleRunsToMerge, c.MaxRunsToMerge)
	if !a.active.Swap(parts || runs) && (parts || runs) {
		a.workers.Notify()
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
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		if a.observer != nil {
			if timer != nil {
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
		remaining := c.WaitTimeout - time.Since(start)
		if !a.parts.hard && !a.runs.hard {
			// A drain notification ends the soft delay immediately. Always recheck
			// both hard latches before admitting a previously paced batch.
			if timer != nil {
				a.mu.Unlock()
				return nil
			}
			remaining = min(remaining, max(a.parts.delay(c.ThrottleParts), a.runs.delay(c.ThrottleRunsToMerge)))
			if remaining <= 0 {
				a.mu.Unlock()
				return nil
			}
		} else if remaining <= 0 {
			if a.parts.hard {
				err = a.parts.rejection("max_parts", c.MaxParts)
			} else {
				err = a.runs.rejection("merge_backlog", c.MaxRunsToMerge)
			}
			a.mu.Unlock()
			return err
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
