package objstore

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestCircuitBreaker_ConsecutiveFailuresAndRecovery(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	var transitions []string
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ConsecutiveFailures: 5,
		ProbeInterval:       5 * time.Second,
		Now:                 clock,
		OnStateChange: func(from, to CircuitState) {
			transitions = append(transitions, from.String()+"->"+to.String())
		},
	})

	mem := NewMemStore()
	fault := NewFaultStore(mem)
	store := NewCircuitBreakerStore(fault, cb)
	ctx := context.Background()

	// Logical 404 errors must never trip the circuit breaker.
	for range 10 {
		if _, err := store.Head(ctx, "missing"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Head missing err = %v, want ErrNotFound", err)
		}
	}
	if cb.State() != CircuitClosed {
		t.Fatalf("state after 404s = %v, want closed", cb.State())
	}

	// Inject 5 consecutive backend errors -> opens circuit.
	backendErr := errors.New("connection refused")
	fault.SetHook(func(_ Op, _ string, _ int64) FaultAction {
		return FaultAction{Err: backendErr}
	})
	for i := range 5 {
		_, err := store.Put(ctx, "k", bytes.NewReader([]byte("v")), PutOptions{ContentLength: 1})
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("attempt %d err = %v, want ErrUnavailable", i, err)
		}
	}
	if cb.State() != CircuitOpen {
		t.Fatalf("state after 5 failures = %v, want open", cb.State())
	}

	// While Open, calls fail fast without hitting inner store.
	_, putsBefore, _, _, _ := fault.Counts()
	_, err := store.Put(ctx, "k", bytes.NewReader([]byte("v")), PutOptions{ContentLength: 1})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("open circuit err = %v, want ErrUnavailable", err)
	}
	_, putsAfter, _, _, _ := fault.Counts()
	if putsAfter != putsBefore {
		t.Fatalf("inner store called while circuit open: puts %d -> %d", putsBefore, putsAfter)
	}

	// Advance past probe interval: failed probe re-opens circuit.
	advance(5 * time.Second)
	_, err = store.Put(ctx, "k", bytes.NewReader([]byte("v")), PutOptions{ContentLength: 1})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("failed probe err = %v, want ErrUnavailable", err)
	}
	if cb.State() != CircuitOpen {
		t.Fatalf("state after failed probe = %v, want open", cb.State())
	}

	// Clear fault, advance past probe interval: successful probe closes circuit.
	fault.SetHook(nil)
	advance(5 * time.Second)
	if _, err := store.Put(ctx, "k", bytes.NewReader([]byte("v")), PutOptions{ContentLength: 1}); err != nil {
		t.Fatalf("recovery probe err = %v, want nil", err)
	}
	if cb.State() != CircuitClosed {
		t.Fatalf("state after recovery = %v, want closed", cb.State())
	}

	snap := cb.Snapshot()
	if snap.TripsTotal != 2 || snap.RejectedTotal != 1 {
		t.Fatalf("snapshot = %+v, want trips=2 rejected=1", snap)
	}
	wantTrans := []string{"closed->open", "open->half_open", "half_open->open", "open->half_open", "half_open->closed"}
	if len(transitions) != len(wantTrans) {
		t.Fatalf("transitions = %v, want %v", transitions, wantTrans)
	}
	for i := range wantTrans {
		if transitions[i] != wantTrans[i] {
			t.Fatalf("transition[%d] = %q, want %q", i, transitions[i], wantTrans[i])
		}
	}
}

func TestCircuitBreaker_ErrorRateWindowTrips(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0)
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		ConsecutiveFailures: 100, // disable consecutive trigger to test window rate
		ErrorRateWindow:     10 * time.Second,
		ErrorRateThreshold:  0.50,
		MinWindowSamples:    6,
		Now:                 func() time.Time { return now },
	})

	// Alternating ok, err, ok, err, ok, err -> 3/6 = 50% >= 0.50 -> Open.
	for i := range 6 {
		if _, err := cb.Allow(); err != nil {
			t.Fatalf("sample %d unexpectedly blocked: %v", i, err)
		}
		if i%2 == 0 {
			cb.Record(false, nil)
		} else {
			cb.Record(false, errors.New("503 internal error"))
		}
		now = now.Add(time.Second)
	}
	if cb.State() != CircuitOpen {
		t.Fatalf("state after 50%% error rate = %v, want open", cb.State())
	}
}
