package colstore

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestBackpressureWakeAndHysteresis(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewIngestAdmission(BackpressureConfig{ThrottleParts: 10, MaxParts: 20, WaitTimeout: time.Second}, nil, nil)
		a.change(15, 0)
		done := make(chan error, 1)
		go func() { done <- a.Admit(t.Context()) }()
		synctest.Wait()

		// A partial drain that stays above ThrottleParts must not immediately
		// release paced writers (prevents thundering herd on unrelated commits).
		a.change(-1, 0) // 14 > 10
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("admitted immediately while still above throttle: %v", err)
		default:
		}

		// Draining to or below ThrottleParts wakes paced writers immediately.
		start := time.Now()
		a.change(-4, 0) // 10 <= 10
		if err := <-done; err != nil || time.Since(start) != 0 {
			t.Fatalf("soft wake at threshold took %s: %v", time.Since(start), err)
		}

		// Tightening limits via Configure while a writer is in soft wait must
		// re-evaluate against the tighter limit instead of releasing it.
		a.change(5, 0) // 15 > 10
		go func() { done <- a.Admit(t.Context()) }()
		synctest.Wait()
		a.Configure(BackpressureConfig{ThrottleParts: 5, MaxParts: 15, WaitTimeout: time.Second})
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("tightened Configure released writer instead of enforcing hard cap: %v", err)
		default:
		}
		a.Configure(BackpressureConfig{MaxParts: 20, WaitTimeout: time.Second})
		if err := <-done; err != nil {
			t.Fatalf("loosened Configure: %v", err)
		}

		// Hard hysteresis: latch at 20, stay latched at 19, resume at 18.
		a.change(5, 0) // 20 >= 20
		go func() { done <- a.Admit(t.Context()) }()
		synctest.Wait()
		a.change(-1, 0) // 19 > 18
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("admitted above resume watermark")
		default:
		}
		start = time.Now()
		a.change(-1, 0) // 18 <= 18
		if err := <-done; err != nil || time.Since(start) != 0 {
			t.Fatalf("hard wake took %s: %v", time.Since(start), err)
		}
	})
}

func TestBackpressureEWMAImmuneToIdleAndDrops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewIngestAdmission(BackpressureConfig{MaxRunsToMerge: 20, WaitTimeout: time.Second}, nil, nil)
		a.change(0, 21)
		// Hours of idle time before a non-merge delta must not poison EWMA.
		time.Sleep(6 * time.Hour)
		a.change(0, -1) // count=20, still latched, no merge drain observed yet
		start := time.Now()
		e, ok := errors.AsType[*BackpressureError](a.Admit(t.Context()))
		if !ok || e.RetryAfter != time.Second || time.Since(start) != time.Second {
			t.Fatalf("idle poisoned RetryAfter: %v after %v", e, time.Since(start))
		}

		// Only completed merge commits update EWMA drain-rate.
		a.ObserveMergeDrain(2*time.Second, 0, 1)
		e, ok = errors.AsType[*BackpressureError](a.Admit(t.Context()))
		if !ok || e.Count != 20 || e.Limit != 20 || e.Reason != "merge_backlog" || e.RetryAfter != 4*time.Second {
			t.Fatalf("merge EWMA RetryAfter: %v", e)
		}

		// Index drop / retention delete deltas must not overwrite EWMA.
		a.change(-500, -20)
		a.change(0, 20)
		e, ok = errors.AsType[*BackpressureError](a.Admit(t.Context()))
		if !ok || e.RetryAfter != 4*time.Second {
			t.Fatalf("drop delta corrupted EWMA: %v", e)
		}
	})
}

func TestBackpressureTimeoutAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewIngestAdmission(BackpressureConfig{MaxRunsToMerge: 20, WaitTimeout: time.Second}, nil, nil)
		a.change(0, 20)
		a.ObserveMergeDrain(2*time.Second, 0, 1)
		start := time.Now()
		e, ok := errors.AsType[*BackpressureError](a.Admit(t.Context()))
		if !ok || e.Count != 20 || e.Limit != 20 || e.Reason != "merge_backlog" || e.RetryAfter != 4*time.Second || time.Since(start) != time.Second {
			t.Fatalf("timeout %v after %v", e, time.Since(start))
		}
		a.change(0, 100)
		if retry := IngestRetryAfter(a.Admit(t.Context())); retry != 30*time.Second {
			t.Fatalf("retry=%v", retry)
		}

		// Stage 1 delay scales beyond 25ms when real merge drain is slow.
		a.Configure(BackpressureConfig{ThrottleRunsToMerge: 100, MaxRunsToMerge: 200, WaitTimeout: 5 * time.Second})
		start = time.Now()
		if err := a.Admit(t.Context()); err != nil || time.Since(start) <= 25*time.Millisecond {
			t.Fatalf("soft pacing %v after %s, want >25ms", err, time.Since(start))
		}

		a.Configure(BackpressureConfig{ThrottleRunsToMerge: 2, WaitTimeout: time.Millisecond})
		start = time.Now()
		if err := a.Admit(t.Context()); err != nil || time.Since(start) != time.Millisecond {
			t.Fatalf("soft pacing %v after %s", err, time.Since(start))
		}
		a.Configure(BackpressureConfig{MaxParts: 1})
		a.change(1, 0)
		e, ok = errors.AsType[*BackpressureError](a.Admit(t.Context()))
		if !ok || e.Reason != "max_parts" || e.RetryAfter != time.Second {
			t.Fatalf("immediate rejection %v", e)
		}
		a.change(-1, 0)
		if a.Active() {
			t.Fatal("ceiling of one failed to resume at zero")
		}
	})
}

func TestBackpressureCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewIngestAdmission(BackpressureConfig{MaxRunsToMerge: 1, WaitTimeout: time.Hour}, nil, nil)
		a.change(0, 1)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- a.Admit(ctx) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		go func() { done <- a.Admit(t.Context()) }()
		synctest.Wait()
		a.Configure(BackpressureConfig{})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		a.Configure(BackpressureConfig{MaxRunsToMerge: 1, WaitTimeout: time.Hour})
		go func() { done <- a.Admit(t.Context()) }()
		synctest.Wait()
		a.Close()
		if err := <-done; !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	})
}

func BenchmarkIngestAdmission(b *testing.B) {
	for _, tc := range []struct {
		name string
		cfg  BackpressureConfig
	}{
		{"disabled", BackpressureConfig{}},
		{"below", BackpressureConfig{ThrottleParts: 200, ThrottleRunsToMerge: 50, MaxRunsToMerge: 100, MaxParts: 300}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			a := NewIngestAdmission(tc.cfg, nil, nil)
			a.change(150, 40)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := a.Admit(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkIngestAdmissionContended(b *testing.B) {
	for _, tc := range []struct {
		name string
		cfg  BackpressureConfig
	}{
		{"disabled", BackpressureConfig{}},
		{"below", BackpressureConfig{ThrottleParts: 200, ThrottleRunsToMerge: 50, MaxRunsToMerge: 100, MaxParts: 300}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			a := NewIngestAdmission(tc.cfg, nil, nil)
			a.change(150, 40)
			var stop atomic.Bool
			done := make(chan struct{})
			go func() {
				defer close(done)
				for !stop.Load() {
					a.change(1, 1)
					a.change(-1, -1)
				}
			}()
			ctx := b.Context()
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := a.Admit(ctx); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			stop.Store(true)
			<-done
		})
	}
}

func TestSoftPressureWakesMergeWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := newMergeWorkerPool(0, 8)
		a := NewIngestAdmission(BackpressureConfig{ThrottleRunsToMerge: 4, WaitTimeout: time.Second}, pool, nil)
		pool.SetProbes(func() bool { return !a.Active() }, nil)
		for range pool.Limit() {
			if !pool.TryAcquire() {
				t.Fatal("failed to fill base permits")
			}
			defer pool.Release()
		}
		done := make(chan error, 1)
		go func() { done <- pool.Acquire(t.Context()) }()
		synctest.Wait()
		start := time.Now()
		a.change(0, 5)
		if err := <-done; err != nil || time.Since(start) > 0 {
			t.Fatalf("worker waited for polling tick: %v after %v", err, time.Since(start))
		}
		pool.Release()
		a.change(0, -1)
		if pool.TryAcquire() {
			t.Fatal("boost retained below threshold")
		}
	})
}
