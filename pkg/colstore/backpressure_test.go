package colstore

import (
	"context"
	"errors"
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
		start := time.Now()
		a.change(-1, 0)
		if err := <-done; err != nil || time.Since(start) != 0 {
			t.Fatalf("soft wake took %s: %v", time.Since(start), err)
		}
		a.change(6, 0)
		go func() { done <- a.Admit(t.Context()) }()
		synctest.Wait()
		a.change(-1, 0)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("admitted above resume watermark")
		default:
		}
		a.change(-1, 0)
		if err := <-done; err != nil || time.Since(start) != 0 {
			t.Fatalf("hard wake took %s: %v", time.Since(start), err)
		}
	})
}

func TestBackpressureTimeoutAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewIngestAdmission(BackpressureConfig{MaxRunsToMerge: 20, WaitTimeout: time.Second}, nil, nil)
		a.change(0, 21)
		time.Sleep(2 * time.Second)
		a.change(0, -1)
		start := time.Now()
		e, ok := errors.AsType[*BackpressureError](a.Admit(t.Context()))
		if !ok || e.Count != 20 || e.Limit != 20 || e.Reason != "merge_backlog" || e.RetryAfter != 4*time.Second || time.Since(start) != time.Second {
			t.Fatalf("timeout %v after %v", e, time.Since(start))
		}
		a.change(0, 100)
		if retry := IngestRetryAfter(a.Admit(t.Context())); retry != 30*time.Second {
			t.Fatalf("retry=%v", retry)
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
