package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestFlightGroupPartialAndFullCancellation(t *testing.T) {
	t.Parallel()
	fg := NewFlightGroup[[]byte]()
	key := NewBlockKey(42, 99, 0, 65536, objstore.ClassMetadata)

	// Part 1: 32 concurrent callers on 1 slow key; cancel 16 callers mid-flight.
	const totalCallers = 32
	const cancelCallers = 16

	var (
		downstreamCalls atomic.Int32
		flightCanceled  atomic.Bool
	)
	started := make(chan struct{})
	releaseFetch := make(chan struct{})
	allEntered := make(chan struct{})

	var enteredWg sync.WaitGroup
	enteredWg.Add(totalCallers)

	ctxs := make([]context.Context, totalCallers)
	cancels := make([]context.CancelFunc, totalCallers)
	for i := range totalCallers {
		ctxs[i], cancels[i] = context.WithCancel(context.Background())
		defer cancels[i]()
	}

	type callerResult struct {
		data    []byte
		err     error
		elapsed time.Duration
	}
	results := make([]callerResult, totalCallers)
	canceledDone := make(chan int, cancelCallers)
	var allWg sync.WaitGroup
	allWg.Add(totalCallers)

	for i := range totalCallers {
		go func(idx int) {
			defer allWg.Done()
			st := &objstore.IOStats{}
			ctx := objstore.WithIOStats(ctxs[idx], st)
			enteredWg.Done()
			<-allEntered

			t0 := time.Now()
			val, _, err := fg.Do(ctx, key, func(fctx context.Context) ([]byte, error) {
				if downstreamCalls.Add(1) == 1 {
					close(started)
				}
				select {
				case <-releaseFetch:
					return []byte("immutable-payload"), nil
				case <-fctx.Done():
					flightCanceled.Store(true)
					return nil, fctx.Err()
				}
			})
			results[idx] = callerResult{
				data:    val,
				err:     err,
				elapsed: time.Since(t0),
			}
			// Cancel even indices (including idx == 0, potentially the leader!).
			if idx%2 == 0 {
				canceledDone <- idx
			}
		}(i)
	}

	enteredWg.Wait()
	close(allEntered)
	<-started

	// Give all 32 callers a brief moment to register on the shared flight.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if fg.Stats().Deduped[objstore.ClassMetadata] >= totalCallers-1 {
			break
		}
		time.Sleep(200 * time.Microsecond)
	}

	// Cancel 16 callers (indices 0, 2, 4, ..., 30) while the downstream fetch is still blocked!
	cancelStart := time.Now()
	for i := 0; i < totalCallers; i += 2 {
		cancels[i]()
	}

	// Verify all 16 canceled callers unblock promptly while releaseFetch is still closed=false.
	for range cancelCallers {
		select {
		case idx := <-canceledDone:
			if !errors.Is(results[idx].err, context.Canceled) {
				t.Fatalf("caller %d err = %v, want context.Canceled", idx, results[idx].err)
			}
		case <-time.After(100 * time.Millisecond):
			t.Fatal("canceled callers stayed blocked on slow downstream fetch")
		}
	}
	unblockLatency := time.Since(cancelStart)
	maxUnblock := 5 * time.Millisecond
	if raceDetectorEnabled {
		maxUnblock = 50 * time.Millisecond
	}
	if unblockLatency > maxUnblock {
		t.Fatalf("canceled callers took %v to unblock, want <= %v", unblockLatency, maxUnblock)
	}
	if flightCanceled.Load() {
		t.Fatal("detached flightCtx canceled while 16 waiters were still active")
	}

	// Now allow the single downstream fetch to complete for the remaining 16 waiters.
	close(releaseFetch)
	allWg.Wait()

	if got := downstreamCalls.Load(); got != 1 {
		t.Fatalf("downstreamCalls = %d, want 1", got)
	}
	for i := 1; i < totalCallers; i += 2 {
		if results[i].err != nil {
			t.Fatalf("surviving caller %d failed: %v", i, results[i].err)
		}
		if string(results[i].data) != "immutable-payload" {
			t.Fatalf("surviving caller %d got %q", i, string(results[i].data))
		}
	}

	// Part 2: Launch 32 concurrent callers on a second slow key and cancel ALL 32 ->
	// verify flightCtx cancels immediately and downstream fetch aborts.
	key2 := NewBlockKey(42, 99, 65536, 65536, objstore.ClassMetadata)
	started2 := make(chan struct{})
	aborted2 := make(chan struct{})

	ctxs2 := make([]context.Context, totalCallers)
	cancels2 := make([]context.CancelFunc, totalCallers)
	var wg2 sync.WaitGroup
	wg2.Add(totalCallers)

	for i := range totalCallers {
		ctxs2[i], cancels2[i] = context.WithCancel(context.Background())
		go func(idx int) {
			defer wg2.Done()
			_, _, err := fg.Do(ctxs2[idx], key2, func(fctx context.Context) ([]byte, error) {
				close(started2)
				<-fctx.Done()
				close(aborted2)
				return nil, fctx.Err()
			})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("caller %d err = %v, want context.Canceled", idx, err)
			}
		}(i)
	}

	<-started2
	deadline = time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if fg.Stats().Deduped[objstore.ClassMetadata] >= 2*(totalCallers-1) {
			break
		}
		time.Sleep(200 * time.Microsecond)
	}

	for i := range totalCallers {
		cancels2[i]()
	}

	select {
	case <-aborted2:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("flightCtx did not cancel promptly after all 32 waiters canceled")
	}
	wg2.Wait()

	if got := fg.InFlight(); got != 0 {
		t.Fatalf("InFlight() = %d, want 0", got)
	}
}

func TestFlightGroupRefcountedLifecyclePinConservation(t *testing.T) {
	t.Parallel()
	type refBuf struct {
		pins *atomic.Int32
	}

	var livePins atomic.Int32
	fg := NewFlightGroup[refBuf]()
	fg.Retain = func(v refBuf) refBuf {
		v.pins.Add(1)
		return v
	}
	fg.Release = func(v refBuf) {
		v.pins.Add(-1)
	}

	// Case 1: 16 survivors + 8 canceled -> surviving 16 release their refs -> net pins == 0.
	key := NewBlockKey(7, 8, 0, 65536, objstore.ClassIndex)
	gate := make(chan struct{})
	started := make(chan struct{})
	var once sync.Once

	const n = 24
	ctxs := make([]context.Context, n)
	cancels := make([]context.CancelFunc, n)
	var wg sync.WaitGroup
	wg.Add(n)

	for i := range n {
		ctxs[i], cancels[i] = context.WithCancel(context.Background())
		go func(idx int) {
			defer wg.Done()
			val, _, err := fg.Do(ctxs[idx], key, func(fctx context.Context) (refBuf, error) {
				once.Do(func() { close(started) })
				<-gate
				livePins.Add(1)
				return refBuf{pins: &livePins}, nil
			})
			if err == nil {
				if val.pins.Load() <= 0 {
					t.Errorf("delivered refBuf with non-positive pins %d", val.pins.Load())
				}
				val.pins.Add(-1)
			}
		}(i)
	}

	<-started
	time.Sleep(2 * time.Millisecond)
	for i := range 8 {
		cancels[i]()
	}
	time.Sleep(2 * time.Millisecond)
	close(gate)
	wg.Wait()

	if got := livePins.Load(); got != 0 {
		t.Fatalf("livePins after partial-cancel flight = %d, want 0", got)
	}
}
