package database

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestFairQueueBurstZeroRejections(t *testing.T) {
	t.Parallel()
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: 16,
		MaxQueued:     64,
		QueueTimeout:  2 * time.Second,
	})
	defer sched.Close()

	const total = 64
	var (
		wg        sync.WaitGroup
		rejected  atomic.Int32
		completed atomic.Int32
		maxActive atomic.Int32
	)
	for i := range total {
		wg.Add(1)
		class := ClassInteractive
		if i%4 == 0 {
			class = ClassBackground
		}
		go func(cls QueryClass) {
			defer wg.Done()
			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{Class: cls})
			if err != nil {
				rejected.Add(1)
				return
			}
			cur := int32(sched.Active())
			for prev := maxActive.Load(); cur > prev; prev = maxActive.Load() {
				if maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			rel()
			completed.Add(1)
		}(class)
	}
	wg.Wait()

	if rejected.Load() != 0 {
		t.Fatalf("rejected = %d, want 0", rejected.Load())
	}
	if completed.Load() != total {
		t.Fatalf("completed = %d, want %d", completed.Load(), total)
	}
	if maxActive.Load() > 16 {
		t.Fatalf("maxActive = %d, exceeded MaxConcurrent=16", maxActive.Load())
	}
	st := sched.Stats()
	if st.Active != 0 || st.Queued != 0 {
		t.Fatalf("after burst: active=%d queued=%d, want 0/0", st.Active, st.Queued)
	}
}

func TestFairQueueFIFOWithinClassAndInteractivePriority(t *testing.T) {
	t.Parallel()
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: 1,
		MaxQueued:     32,
		QueueTimeout:  2 * time.Second,
	})
	defer sched.Close()

	// Hold the single slot while building a deterministic queue of 3 background
	// followed by 3 interactive requests.
	holdRel, _, err := sched.Acquire(t.Context(), AdmissionRequest{Class: ClassInteractive})
	if err != nil {
		t.Fatal(err)
	}

	type entry struct {
		label string
		class QueryClass
	}
	submissions := []entry{
		{"bg-0", ClassBackground},
		{"bg-1", ClassBackground},
		{"bg-2", ClassBackground},
		{"int-0", ClassInteractive},
		{"int-1", ClassInteractive},
		{"int-2", ClassInteractive},
	}

	var (
		mu    sync.Mutex
		order []string
		wg    sync.WaitGroup
	)
	for i, sub := range submissions {
		wg.Add(1)
		go func(e entry) {
			defer wg.Done()
			rel, wait, err := sched.Acquire(t.Context(), AdmissionRequest{Class: e.class})
			if err != nil {
				t.Errorf("%s acquire: %v", e.label, err)
				return
			}
			if wait <= 0 {
				t.Errorf("%s expected positive wait", e.label)
			}
			mu.Lock()
			order = append(order, e.label)
			mu.Unlock()
			rel()
		}(sub)

		// Wait until this request is enqueued before submitting the next so
		// arrival order is deterministic under the scheduler lock.
		wantQueued := i + 1
		deadline := time.Now().Add(time.Second)
		for sched.Queued() < wantQueued {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s to enqueue (queued=%d)", sub.label, sched.Queued())
			}
			time.Sleep(100 * time.Microsecond)
		}
	}

	holdRel()
	wg.Wait()

	want := []string{"int-0", "int-1", "int-2", "bg-0", "bg-1", "bg-2"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order[%d] = %q, want %q (full order: %v)", i, order[i], want[i], order)
		}
	}
}

func TestFairQueueBackgroundStarvationPrevention(t *testing.T) {
	t.Parallel()

	t.Run("after_8_consecutive_interactive", func(t *testing.T) {
		t.Parallel()
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent: 1,
			MaxQueued:     32,
			QueueTimeout:  10 * time.Second,
		})
		defer sched.Close()

		holdRel, _, err := sched.Acquire(t.Context(), AdmissionRequest{})
		if err != nil {
			t.Fatal(err)
		}

		var (
			mu    sync.Mutex
			order []string
			wg    sync.WaitGroup
		)
		enqueueOne := func(label string, cls QueryClass, wantQueued int) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{Class: cls})
				if err != nil {
					t.Errorf("%s: %v", label, err)
					return
				}
				mu.Lock()
				order = append(order, label)
				mu.Unlock()
				rel()
			}()
			deadline := time.Now().Add(time.Second)
			for sched.Queued() < wantQueued {
				if time.Now().After(deadline) {
					t.Fatalf("enqueue %s timed out", label)
				}
				time.Sleep(100 * time.Microsecond)
			}
		}

		// Enqueue 1 background job followed by 10 interactive jobs.
		enqueueOne("bg-0", ClassBackground, 1)
		for i := range 10 {
			enqueueOne("int", ClassInteractive, i+2)
		}

		holdRel()
		wg.Wait()

		if len(order) != 11 {
			t.Fatalf("got %d completions, want 11: %v", len(order), order)
		}
		// Exactly 8 interactive queries run ahead of bg-0; bg-0 is promoted as the 9th admission.
		if order[8] != "bg-0" {
			t.Fatalf("bg-0 ran at position %v, want index 8 (full order: %v)", order, order)
		}
	})

	t.Run("after_half_queue_timeout", func(t *testing.T) {
		t.Parallel()
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent: 1,
			MaxQueued:     16,
			QueueTimeout:  120 * time.Millisecond,
		})
		defer sched.Close()

		holdRel, _, err := sched.Acquire(t.Context(), AdmissionRequest{})
		if err != nil {
			t.Fatal(err)
		}

		var (
			mu    sync.Mutex
			order []string
			wg    sync.WaitGroup
		)
		enqueueOne := func(label string, cls QueryClass, wantQueued int) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{Class: cls})
				if err != nil {
					t.Errorf("%s: %v", label, err)
					return
				}
				mu.Lock()
				order = append(order, label)
				mu.Unlock()
				rel()
			}()
			deadline := time.Now().Add(time.Second)
			for sched.Queued() < wantQueued {
				if time.Now().After(deadline) {
					t.Fatalf("enqueue %s timed out", label)
				}
				time.Sleep(100 * time.Microsecond)
			}
		}

		enqueueOne("bg-aged", ClassBackground, 1)
		// Age bg-aged beyond queue_timeout/2 (60ms) before interactive arrives.
		time.Sleep(75 * time.Millisecond)
		enqueueOne("int-fresh", ClassInteractive, 2)

		holdRel()
		wg.Wait()

		if len(order) != 2 || order[0] != "bg-aged" || order[1] != "int-fresh" {
			t.Fatalf("order = %v, want [bg-aged int-fresh]", order)
		}
	})
}

func TestFairQueueBoundAndImmediateRejection(t *testing.T) {
	t.Parallel()
	const (
		maxConcurrent = 16
		maxQueued     = 32
		total         = 200
	)
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: maxConcurrent,
		MaxQueued:     maxQueued,
		QueueTimeout:  5 * time.Second,
	})
	defer sched.Close()

	gate := make(chan struct{})
	var (
		wg        sync.WaitGroup
		admitted  atomic.Int32
		queueFull atomic.Int32
		otherErr  atomic.Int32
		maxSeenQ  atomic.Int32
	)

	// Monitor peak queue depth continuously.
	stopObs := make(chan struct{})
	obsDone := make(chan struct{})
	go func() {
		defer close(obsDone)
		for {
			select {
			case <-stopObs:
				return
			default:
				q := int32(sched.Queued())
				for prev := maxSeenQ.Load(); q > prev; prev = maxSeenQ.Load() {
					if maxSeenQ.CompareAndSwap(prev, q) {
						break
					}
				}
			}
		}
	}()

	// Fill active slots first so the queue saturates predictably.
	var activeRels [maxConcurrent]func()
	for i := range maxConcurrent {
		rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{})
		if err != nil {
			t.Fatalf("fill slot %d: %v", i, err)
		}
		activeRels[i] = rel
	}

	// Launch remaining 200 - 16 = 184 requests against maxQueued = 32.
	for range total - maxConcurrent {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{})
			if err != nil {
				if errors.Is(err, ErrQueryQueueFull) && errors.Is(err, ErrTooManyQueries) {
					queueFull.Add(1)
				} else {
					otherErr.Add(1)
				}
				return
			}
			admitted.Add(1)
			<-gate
			rel()
		}()
	}

	// Wait until all 32 queue slots fill and excess requests reject immediately.
	deadline := time.Now().Add(2 * time.Second)
	for queueFull.Load() < total-maxConcurrent-maxQueued {
		if time.Now().After(deadline) {
			t.Fatalf("queueFull = %d, queued = %d", queueFull.Load(), sched.Queued())
		}
		time.Sleep(time.Millisecond)
	}

	close(gate)
	for _, rel := range activeRels {
		rel()
	}
	wg.Wait()
	close(stopObs)
	<-obsDone

	if maxSeenQ.Load() > maxQueued {
		t.Fatalf("max observed queue depth = %d, exceeded maxQueued=%d", maxSeenQ.Load(), maxQueued)
	}
	if otherErr.Load() != 0 {
		t.Fatalf("unexpected errors = %d", otherErr.Load())
	}
	if queueFull.Load() != total-maxConcurrent-maxQueued {
		t.Fatalf("queueFull = %d, want %d", queueFull.Load(), total-maxConcurrent-maxQueued)
	}
	if admitted.Load() != maxQueued {
		t.Fatalf("queued admitted = %d, want %d", admitted.Load(), maxQueued)
	}
	st := sched.Stats()
	if st.Active != 0 || st.Queued != 0 {
		t.Fatalf("after drain: active=%d queued=%d, want 0/0", st.Active, st.Queued)
	}
}

func TestFairQueueRandomMidWaitCancelZeroSlotLeaks(t *testing.T) {
	t.Parallel()
	const (
		maxConcurrent = 8
		waiters       = 100
	)
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: maxConcurrent,
		MaxQueued:     waiters,
		QueueTimeout:  5 * time.Second,
	})
	defer sched.Close()

	// Saturate slots.
	rels := make([]func(), maxConcurrent)
	for i := range maxConcurrent {
		rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "holder"})
		if err != nil {
			t.Fatal(err)
		}
		rels[i] = rel
	}

	var wg sync.WaitGroup
	cancels := make([]context.CancelFunc, waiters)
	for i := range waiters {
		ctx, cancel := context.WithCancel(t.Context())
		cancels[i] = cancel
		wg.Add(1)
		go func(id int, ctx context.Context) {
			defer wg.Done()
			cls := ClassInteractive
			if id%2 == 0 {
				cls = ClassBackground
			}
			rel, _, err := sched.Acquire(ctx, AdmissionRequest{
				KeyID: "key-a",
				Class: cls,
			})
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					t.Errorf("waiter %d unexpected err: %v", id, err)
				}
				return
			}
			time.Sleep(time.Duration(rand.IntN(500)) * time.Microsecond)
			rel()
		}(i, ctx)
	}

	// Wait until all 100 waiters are queued.
	deadline := time.Now().Add(2 * time.Second)
	for sched.Queued() < waiters {
		if time.Now().After(deadline) {
			t.Fatalf("queued = %d, want %d", sched.Queued(), waiters)
		}
		time.Sleep(time.Millisecond)
	}

	// Cancel waiters in random order while concurrently releasing slots to stress
	// the cancellation-vs-grant race window.
	perm := rand.Perm(waiters)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, rel := range rels {
			time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
			rel()
		}
	}()
	for _, idx := range perm {
		cancels[idx]()
		if idx%7 == 0 {
			time.Sleep(50 * time.Microsecond)
		}
	}
	wg.Wait()

	st := sched.Stats()
	if st.Active != 0 || st.Queued != 0 || len(st.ActiveByKey) != 0 || len(st.QueuedByKey) != 0 {
		t.Fatalf("leaked state after cancel storm: %+v", st)
	}

	// Verify every single slot can still be acquired immediately.
	check := make([]func(), maxConcurrent)
	for i := range maxConcurrent {
		rel, wait, err := sched.Acquire(t.Context(), AdmissionRequest{})
		if err != nil || wait != 0 {
			t.Fatalf("post-storm slot %d: wait=%v err=%v", i, wait, err)
		}
		check[i] = rel
	}
	for _, rel := range check {
		rel()
	}
}

func TestFairQueueLegacyImmediate429WhenDisabled(t *testing.T) {
	t.Parallel()
	for name, cfg := range map[string]FairQueueConfig{
		"max_queued_zero":    {MaxConcurrent: 1, MaxQueued: 0, QueueTimeout: 5 * time.Second},
		"queue_timeout_zero": {MaxConcurrent: 1, MaxQueued: 16, QueueTimeout: 0},
		"both_zero":          {MaxConcurrent: 1, MaxQueued: 0, QueueTimeout: 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sched := NewFairQueueScheduler(cfg)
			defer sched.Close()

			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{})
			if err != nil {
				t.Fatal(err)
			}
			defer rel()

			start := time.Now()
			_, _, err = sched.Acquire(t.Context(), AdmissionRequest{})
			if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
				t.Fatalf("immediate rejection took %v", elapsed)
			}
			if !errors.Is(err, ErrQueryQueueFull) || !errors.Is(err, ErrTooManyQueries) {
				t.Fatalf("err = %v, want ErrQueryQueueFull/ErrTooManyQueries", err)
			}
			var ae *AdmissionError
			if !errors.As(err, &ae) || ae.Reason != RejectQueueFull {
				t.Fatalf("err = %T %v, want *AdmissionError(%s)", err, err, RejectQueueFull)
			}
		})
	}
}

func TestFairQueueMemoryPressureGate(t *testing.T) {
	t.Parallel()
	qp := mem.NewBytePool("query", 1000)
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: 4,
		MaxQueued:     8,
		QueueTimeout:  2 * time.Second,
		QueryPool:     qp,
	})
	defer sched.Close()

	// Hold QueryPool at 92% (above 90% hold watermark).
	if err := qp.Reserve(920); err != nil {
		t.Fatal(err)
	}

	admitted := make(chan time.Duration, 1)
	errCh := make(chan error, 1)
	go func() {
		rel, wait, err := sched.Acquire(t.Context(), AdmissionRequest{})
		if err != nil {
			errCh <- err
			return
		}
		admitted <- wait
		rel()
	}()

	// Wait until queued despite 4 free concurrency slots.
	deadline := time.Now().Add(time.Second)
	for sched.Queued() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("queued = %d, want 1 under 92%% memory pressure", sched.Queued())
		}
		time.Sleep(100 * time.Microsecond)
	}

	// Drop to 88% (above 85% resume threshold): hysteresis keeps query queued.
	qp.Release(40) // 920 -> 880
	select {
	case <-admitted:
		t.Fatal("query admitted at 88%%, should wait until <= 85%%")
	case err := <-errCh:
		t.Fatalf("unexpected error: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if sched.Queued() != 1 {
		t.Fatalf("queued at 88%% = %d, want 1", sched.Queued())
	}

	// Drop to 84% (<= 85%): BytePool release hook wakes waiter immediately.
	dropAt := time.Now()
	qp.Release(40) // 880 -> 840
	select {
	case wait := <-admitted:
		if wakeDelay := time.Since(dropAt); wakeDelay > 100*time.Millisecond {
			t.Fatalf("wake delay after dropping below 85%% = %v, expected immediate wakeup", wakeDelay)
		}
		if wait <= 0 {
			t.Fatalf("expected positive queue wait, got %v", wait)
		}
	case err := <-errCh:
		t.Fatalf("unexpected error: %v", err)
	case <-time.After(time.Second):
		t.Fatal("queued query did not admit after QueryPool dropped below 85%")
	}
}

func TestFairQueueTimeoutAndDynamicRetryAfter(t *testing.T) {
	t.Parallel()
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: 2,
		MaxQueued:     4,
		QueueTimeout:  40 * time.Millisecond,
	})
	defer sched.Close()

	// Seed EWMA by holding a slot briefly so Retry-After is exercised.
	r, _, err := sched.Acquire(t.Context(), AdmissionRequest{})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	r()

	// Saturate both slots.
	r1, _, _ := sched.Acquire(t.Context(), AdmissionRequest{})
	r2, _, _ := sched.Acquire(t.Context(), AdmissionRequest{})
	defer r1()
	defer r2()

	_, wait, err := sched.Acquire(t.Context(), AdmissionRequest{})
	if !errors.Is(err, ErrQueryQueueTimeout) || !errors.Is(err, ErrTooManyQueries) {
		t.Fatalf("err = %v, want ErrQueryQueueTimeout", err)
	}
	if wait < 35*time.Millisecond {
		t.Fatalf("wait = %v, expected >= 35ms", wait)
	}
	var ae *AdmissionError
	if !errors.As(err, &ae) {
		t.Fatalf("err = %T, want *AdmissionError", err)
	}
	if ae.Reason != RejectQueueTimeout || ae.MaxConcurrent != 2 || ae.RetryAfter < 1 || ae.RetryAfter > 30 {
		t.Fatalf("unexpected AdmissionError: %+v", ae)
	}
	if !strings.Contains(ae.Error(), "query.max_concurrent is 2") || !strings.Contains(ae.Error(), "40ms") {
		t.Fatalf("unexpected message: %q", ae.Error())
	}

	// Verify EWMA clamping math directly: 10s EWMA with 64 queued / 2 max => clamped to 30s.
	sched.mu.Lock()
	sched.ewmaInit = true
	sched.ewmaNS = float64(10 * time.Second)
	sched.queued = 64
	sched.mu.Unlock()
	got := sched.RetryAfterSeconds()
	sched.mu.Lock()
	sched.ewmaNS = float64(4 * time.Second)
	sched.queued = 3 // ceil(4 * 4 / 2) = 8
	sched.mu.Unlock()
	mid := sched.RetryAfterSeconds()
	sched.mu.Lock()
	sched.queued = 0
	sched.mu.Unlock()
	if got != 30 {
		t.Fatalf("clamped RetryAfter = %d, want 30", got)
	}
	if mid != 8 {
		t.Fatalf("computed RetryAfter = %d, want 8", mid)
	}
}

func TestDBJobQueuedLifecycleAndCancel(t *testing.T) {
	t.Parallel()
	db := openTest(t, Config{
		MaxConcurrent: 1,
		MaxQueued:     4,
		QueueTimeout:  2 * time.Second,
	})
	if _, err := db.AppendLines("main", []byte(`{"a":1}`+"\n")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	c, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}

	// Occupy the single execution slot.
	holdRel, err := db.acquire(t.Context(), QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Submit two background jobs: both register immediately in JobQueued state.
	j1, err := db.Submit(c, "source=main | stats count()", QueryOptions{Class: ClassBackground})
	if err != nil {
		t.Fatalf("submit j1: %v", err)
	}
	j2, err := db.Submit(c, "source=main | stats count()", QueryOptions{Class: ClassBackground})
	if err != nil {
		t.Fatalf("submit j2: %v", err)
	}

	if st := j1.Status(); st.State != JobQueued {
		t.Fatalf("j1 state = %s, want queued", st.State)
	}
	if st := j2.Status(); st.State != JobQueued {
		t.Fatalf("j2 state = %s, want queued", st.State)
	}
	if db.QueuedQueries() != 2 || db.ActiveQueries() != 1 {
		t.Fatalf("active=%d queued=%d, want 1/2", db.ActiveQueries(), db.QueuedQueries())
	}

	// Cancel j1 while queued: leaves queue immediately without leaking a slot.
	j1.Cancel()
	select {
	case <-j1.Done():
	case <-time.After(time.Second):
		t.Fatal("j1 did not cancel promptly while queued")
	}
	if st := j1.Status(); st.State != JobCanceled || !errors.Is(st.Err, context.Canceled) {
		t.Fatalf("j1 after cancel: %+v", st)
	}
	if db.QueuedQueries() != 1 || db.ActiveQueries() != 1 {
		t.Fatalf("after j1 cancel: active=%d queued=%d, want 1/1", db.ActiveQueries(), db.QueuedQueries())
	}

	// Release slot: j2 transitions JobQueued -> JobRunning -> JobDone with positive QueueWait.
	time.Sleep(5 * time.Millisecond)
	holdRel()
	select {
	case <-j2.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("j2 did not finish after slot released")
	}
	st2 := j2.Status()
	if st2.State != JobDone || st2.Rows != 1 || st2.QueueWait <= 0 {
		t.Fatalf("j2 status = %+v, want done with 1 row and positive QueueWait", st2)
	}
	if db.ActiveQueries() != 0 || db.QueuedQueries() != 0 {
		t.Fatalf("final active=%d queued=%d, want 0/0", db.ActiveQueries(), db.QueuedQueries())
	}
}

type stubScheduler struct {
	acquires atomic.Int32
	closed   atomic.Bool
}

func (s *stubScheduler) Acquire(_ context.Context, _ AdmissionRequest) (func(), time.Duration, error) {
	s.acquires.Add(1)
	return func() {}, 3 * time.Millisecond, nil
}

func (s *stubScheduler) Stats() AdmissionStats {
	return AdmissionStats{Active: 0, MaxActive: 7, Queued: 0, MaxQueued: 11}
}

func (s *stubScheduler) Close() { s.closed.Store(true) }

func TestDBCustomSchedulerOpenCoreSeam(t *testing.T) {
	t.Parallel()
	stub := &stubScheduler{}
	db, err := Open(Config{Scheduler: stub})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("main", []byte(`{"x":1}`+"\n")); err != nil {
		t.Fatal(err)
	}
	c, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(t.Context(), c, QueryOptions{}); err != nil {
		t.Fatal(err)
	}
	if stub.acquires.Load() != 1 {
		t.Fatalf("custom scheduler acquires = %d, want 1", stub.acquires.Load())
	}
	if st := db.AdmissionStats(); st.MaxActive != 7 || st.MaxQueued != 11 {
		t.Fatalf("custom AdmissionStats = %+v", st)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if !stub.closed.Load() {
		t.Fatal("custom scheduler was not closed on DB.Close")
	}
}

type mockQuotaProvider struct {
	mu     sync.RWMutex
	limits map[string]int
	names  map[string]string
}

func newMockQuotaProvider() *mockQuotaProvider {
	return &mockQuotaProvider{
		limits: make(map[string]int),
		names:  make(map[string]string),
	}
}

func (m *mockQuotaProvider) Set(keyID, name string, limit int) {
	m.mu.Lock()
	m.limits[keyID] = limit
	m.names[keyID] = name
	m.mu.Unlock()
}

func (m *mockQuotaProvider) KeyMaxConcurrent(keyID string) (int, string) {
	m.mu.RLock()
	lim := m.limits[keyID]
	name := m.names[keyID]
	m.mu.RUnlock()
	return lim, name
}

// TestFairQueueMultiTenantAbusiveKeyNoStarvation exercises the 5-key workload:
// 1 abusive key firing 160 heavy queries alongside 4 normal keys firing 10
// lightweight queries each against max_concurrent=16, max_queued=128,
// max_concurrent_per_key=8.
func TestFairQueueMultiTenantAbusiveKeyNoStarvation(t *testing.T) {
	t.Parallel()

	const (
		maxConcurrent = 16
		maxQueued     = 128
		maxPerKey     = 8
		heavyDur      = 25 * time.Millisecond
		lightDur      = 2 * time.Millisecond
	)
	quotas := newMockQuotaProvider()
	quotas.Set("ak_abusive", "abusive", 0)
	for i := range 4 {
		id := fmt.Sprintf("ak_norm_%d", i)
		quotas.Set(id, fmt.Sprintf("norm-%d", i), 0)
	}

	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent:       maxConcurrent,
		MaxConcurrentPerKey: maxPerKey,
		MaxQueued:           maxQueued,
		QueueTimeout:        5 * time.Second,
		KeyQuota:            quotas,
	})
	defer sched.Close()

	var (
		abusiveOK       atomic.Int32
		abusivePerKey   atomic.Int32
		abusiveOtherErr atomic.Int32
		normalOK        atomic.Int32
		normalErr       atomic.Int32
		waitMu          sync.Mutex
		normalWaits     []time.Duration
	)

	var wg sync.WaitGroup
	// Abusive key fires 160 heavy queries first to saturate slots and its own queue.
	for range 160 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{
				KeyID:  "ak_abusive",
				Class:  ClassInteractive,
				Weight: 2,
			})
			if err != nil {
				if errors.Is(err, ErrKeyConcurrencyLimit) {
					abusivePerKey.Add(1)
				} else {
					abusiveOtherErr.Add(1)
				}
				return
			}
			time.Sleep(heavyDur)
			rel()
			abusiveOK.Add(1)
		}()
	}

	// Wait briefly until the abusive burst is active and queued.
	deadline := time.Now().Add(time.Second)
	for sched.Active() < maxConcurrent && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// 4 normal keys fire 10 lightweight queries each.
	for k := range 4 {
		keyID := fmt.Sprintf("ak_norm_%d", k)
		for range 10 {
			wg.Add(1)
			go func(kid string) {
				defer wg.Done()
				rel, wait, err := sched.Acquire(t.Context(), AdmissionRequest{
					KeyID:  kid,
					Class:  ClassInteractive,
					Weight: 1,
				})
				if err != nil {
					normalErr.Add(1)
					return
				}
				waitMu.Lock()
				normalWaits = append(normalWaits, wait)
				waitMu.Unlock()
				time.Sleep(lightDur)
				rel()
				normalOK.Add(1)
			}(keyID)
		}
	}

	wg.Wait()

	if normalErr.Load() != 0 || normalOK.Load() != 40 {
		t.Fatalf("normal keys: ok=%d err=%d, want 40/0", normalOK.Load(), normalErr.Load())
	}
	if abusivePerKey.Load() == 0 {
		t.Fatalf("expected abusive key excess queries to hit per-key queue cap, ok=%d perKey=%d other=%d",
			abusiveOK.Load(), abusivePerKey.Load(), abusiveOtherErr.Load())
	}
	if abusiveOtherErr.Load() != 0 {
		t.Fatalf("unexpected non-per-key errors for abusive key: %d", abusiveOtherErr.Load())
	}

	slices.Sort(normalWaits)
	p99Idx := max(0, (len(normalWaits)*99)/100-1)
	p99 := normalWaits[p99Idx]
	// Under heavyDur=25ms, normal keys must not be starved behind 64+ heavy queries
	// (which would take >100ms); allow 4x heavyDur slack for CI jitter while still
	// catching any FIFO starvation.
	if p99 > 4*heavyDur {
		t.Fatalf("normal keys p99 wait = %v, exceeds starvation bound %v (all=%v)", p99, 4*heavyDur, normalWaits)
	}

	st := sched.Stats()
	if st.Active != 0 || st.Queued != 0 || len(st.ActiveByKey) != 0 || len(st.QueuedByKey) != 0 {
		t.Fatalf("leaked slots/keys after drain: %+v", st)
	}
}

func TestFairQueueStrictPerKeyCapEvenWhenIdle(t *testing.T) {
	t.Parallel()

	quotas := newMockQuotaProvider()
	quotas.Set("ak_agent", "agent", 4)
	quotas.Set("ak_dash", "dashboards", 0)

	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent:       32,
		MaxConcurrentPerKey: 16,
		MaxQueued:           128,
		QueueTimeout:        50 * time.Millisecond,
		KeyQuota:            quotas,
	})
	defer sched.Close()

	// Fill all 4 strict slots for agent while 28 global slots remain idle.
	rels := make([]func(), 4)
	for i := range 4 {
		rel, wait, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_agent", Class: ClassInteractive})
		if err != nil || wait != 0 {
			t.Fatalf("slot %d: wait=%v err=%v", i, wait, err)
		}
		rels[i] = rel
	}
	defer func() {
		for _, rel := range rels {
			rel()
		}
	}()

	// 5th query for agent must block and time out with key-specific error naming key + limit.
	errCh := make(chan error, 1)
	go func() {
		_, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_agent", Class: ClassInteractive})
		errCh <- err
	}()

	// Wait until 5th query is queued.
	deadline := time.Now().Add(time.Second)
	for sched.Queued() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	st := sched.Stats()
	if st.Active != 4 || st.ActiveByKey["ak_agent"] != 4 || st.QueuedByKey["ak_agent"] != 1 {
		t.Fatalf("unexpected stats while agent capped: %+v", st)
	}

	// Meanwhile another key acquires a free global slot immediately without waiting on agent.
	dashRel, dashWait, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_dash", Class: ClassInteractive})
	if err != nil {
		t.Fatalf("other key failed while global slots idle: %v", err)
	}
	if dashWait != 0 {
		t.Fatalf("other key waited %v, want 0", dashWait)
	}
	dashRel()

	// Check agent's 5th query timed out with exact contract.
	err = <-errCh
	if !errors.Is(err, ErrKeyConcurrencyLimit) || !errors.Is(err, ErrTooManyQueries) {
		t.Fatalf("5th agent query err = %v, want ErrKeyConcurrencyLimit", err)
	}
	ae, ok := errors.AsType[*AdmissionError](err)
	if !ok || ae.Reason != RejectPerKeyLimit || ae.KeyLimit != 4 || ae.KeyName != "agent" {
		t.Fatalf("unexpected AdmissionError: %+v", ae)
	}
	wantMsg := "key agent already runs 4 queries, its limit; none finished within 50ms"
	if ae.Error() != wantMsg {
		t.Fatalf("error message = %q, want %q", ae.Error(), wantMsg)
	}
}

func TestFairQueueWorkConservingBurstAndYield(t *testing.T) {
	t.Parallel()

	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent:       8,
		MaxConcurrentPerKey: 4,
		MaxQueued:           32,
		QueueTimeout:        2 * time.Second,
	})
	defer sched.Close()

	// Key A alone bursts up to all 8 global slots (work-conserving).
	aRels := make([]func(), 8)
	for i := range 8 {
		rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_a", Class: ClassInteractive})
		if err != nil {
			t.Fatalf("burst slot %d: %v", i, err)
		}
		aRels[i] = rel
	}
	if st := sched.Stats(); st.Active != 8 || st.ActiveByKey["ak_a"] != 8 {
		t.Fatalf("expected work-conserving burst to 8, got %+v", st)
	}

	// Enqueue 2 more for Key A, then 2 for Key B.
	// Hold newly granted slots until checked so the first 2 releases wake exactly 2 waiters.
	gotOrder := make(chan string, 4)
	releaseGranted := make(chan struct{})
	var wg sync.WaitGroup
	enqueue := func(keyID string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: keyID, Class: ClassInteractive})
			if err != nil {
				t.Errorf("%s acquire: %v", keyID, err)
				return
			}
			gotOrder <- keyID
			<-releaseGranted
			rel()
		}()
	}
	enqueue("ak_a")
	enqueue("ak_a")
	deadline := time.Now().Add(time.Second)
	for sched.Queued() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	enqueue("ak_b")
	enqueue("ak_b")
	for sched.Queued() < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	// Release 2 slots from Key A: Key B (active=0 < 4) must take BOTH slots ahead of Key A (active>=6 >= 4).
	aRels[0]()
	aRels[1]()
	first := <-gotOrder
	second := <-gotOrder
	if first != "ak_b" || second != "ak_b" {
		t.Fatalf("first two granted = (%s, %s), want (ak_b, ak_b)", first, second)
	}

	close(releaseGranted)
	for _, rel := range aRels[2:] {
		rel()
	}
	wg.Wait()
	if st := sched.Stats(); st.Active != 0 || st.Queued != 0 {
		t.Fatalf("leaked slots: %+v", st)
	}
}

func TestFairQueueDRRAlternatesWithSingleSlot(t *testing.T) {
	t.Parallel()

	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: 1,
		MaxQueued:     32,
		QueueTimeout:  2 * time.Second,
	})
	defer sched.Close()

	holdRel, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_a", Class: ClassInteractive})
	if err != nil {
		t.Fatal(err)
	}

	var (
		orderMu sync.Mutex
		order   []string
		wg      sync.WaitGroup
	)
	now := time.Now()
	// Enqueue 4 for ak_a (earlier timestamps), then 4 for ak_b (later timestamps).
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{
				KeyID:     "ak_a",
				Class:     ClassInteractive,
				Weight:    1,
				Submitted: now.Add(time.Duration(idx) * time.Microsecond),
			})
			if err != nil {
				t.Errorf("ak_a: %v", err)
				return
			}
			orderMu.Lock()
			order = append(order, "ak_a")
			orderMu.Unlock()
			rel()
		}(i)
	}
	deadline := time.Now().Add(time.Second)
	for sched.Queued() < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{
				KeyID:     "ak_b",
				Class:     ClassInteractive,
				Weight:    1,
				Submitted: now.Add(time.Millisecond + time.Duration(idx)*time.Microsecond),
			})
			if err != nil {
				t.Errorf("ak_b: %v", err)
				return
			}
			orderMu.Lock()
			order = append(order, "ak_b")
			orderMu.Unlock()
			rel()
		}(i)
	}
	for sched.Queued() < 8 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	holdRel()
	wg.Wait()

	if len(order) != 8 {
		t.Fatalf("completed = %d, want 8", len(order))
	}
	// Verify ak_b is interleaved (never runs all 4 ak_a consecutively before any ak_b).
	aPrefix := 0
	for _, k := range order {
		if k != "ak_a" {
			break
		}
		aPrefix++
	}
	if aPrefix > 1 {
		t.Fatalf("DRR failed to interleave keys: order = %v", order)
	}
}

func TestFairQueueDynamicQuotaUpdateAndCancellationRace(t *testing.T) {
	t.Parallel()

	quotas := newMockQuotaProvider()
	quotas.Set("ak_dyn", "dynamic", 2)
	for i := range 5 {
		quotas.Set(fmt.Sprintf("ak_k%d", i), fmt.Sprintf("k%d", i), 0)
	}

	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent:       12,
		MaxConcurrentPerKey: 6,
		MaxQueued:           64,
		QueueTimeout:        500 * time.Millisecond,
		KeyQuota:            quotas,
	})
	defer sched.Close()

	// Part 1: raising strict cap via NotifyKeyQuotaChanged immediately wakes queued waiters.
	r1, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_dyn"})
	if err != nil {
		t.Fatal(err)
	}
	r2, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_dyn"})
	if err != nil {
		t.Fatal(err)
	}
	woke := make(chan func(), 1)
	go func() {
		rel, _, err := sched.Acquire(t.Context(), AdmissionRequest{KeyID: "ak_dyn"})
		if err == nil {
			woke <- rel
		}
	}()
	deadline := time.Now().Add(time.Second)
	for sched.Queued() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	quotas.Set("ak_dyn", "dynamic", 4)
	sched.NotifyKeyQuotaChanged()
	select {
	case r3 := <-woke:
		r3()
	case <-time.After(time.Second):
		t.Fatal("queued waiter did not wake after NotifyKeyQuotaChanged")
	}
	r1()
	r2()

	// Part 2: stress concurrent quota updates, submissions, cancellations, and Stats() under -race.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			quotas.Set("ak_dyn", "dynamic", (i%5)+1)
			sched.NotifyKeyQuotaChanged()
			_ = sched.Stats()
			time.Sleep(time.Millisecond)
		}
	}()

	var workers sync.WaitGroup
	for g := range 24 {
		workers.Add(1)
		go func(id int) {
			defer workers.Done()
			keyID := "ak_dyn"
			if id%3 != 0 {
				keyID = fmt.Sprintf("ak_k%d", id%5)
			}
			for j := range 20 {
				ctx := t.Context()
				var cancel context.CancelFunc
				if (id+j)%5 == 0 {
					ctx, cancel = context.WithTimeout(ctx, 2*time.Millisecond)
				}
				rel, _, err := sched.Acquire(ctx, AdmissionRequest{KeyID: keyID, Class: QueryClass(j % 2)})
				if err == nil {
					time.Sleep(time.Millisecond)
					rel()
				}
				if cancel != nil {
					cancel()
				}
			}
		}(g)
	}
	workers.Wait()
	close(stop)
	wg.Wait()

	if st := sched.Stats(); st.Active != 0 || st.Queued != 0 || len(st.ActiveByKey) != 0 || len(st.QueuedByKey) != 0 {
		t.Fatalf("leaked slots after race stress: %+v", st)
	}
}
