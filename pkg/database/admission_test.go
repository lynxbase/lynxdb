package database

import (
	"context"
	"errors"
	"math/rand/v2"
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
	go func() {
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
