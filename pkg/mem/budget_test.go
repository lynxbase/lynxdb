package mem

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
)

func TestBudgetNilIsNoop(t *testing.T) {
	var b *Budget
	if err := b.Reserve(1<<30, "join"); err != nil {
		t.Fatalf("nil Reserve error = %v", err)
	}
	b.Release(1 << 20)
	if b.Used() != 0 || b.Peak() != 0 || b.Limit() != 0 || b.Err() != nil {
		t.Fatalf("nil budget non-zero state")
	}
	sentinel := errors.New("boom")
	if got := b.Check(sentinel); !errors.Is(got, sentinel) {
		t.Fatalf("Check = %v, want %v", got, sentinel)
	}
}

func TestBudgetReserveReleaseAndLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := NewBudget(1<<20, cancel) // 1mb
	if err := b.Reserve(600<<10, "stats"); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	if err := b.Reserve(400<<10, "stats"); err != nil {
		t.Fatalf("second Reserve: %v", err)
	}
	if got, want := b.Used(), int64(1000<<10); got != want {
		t.Fatalf("Used = %d, want %d", got, want)
	}
	if got, want := b.Peak(), int64(1000<<10); got != want {
		t.Fatalf("Peak = %d, want %d", got, want)
	}

	err := b.Reserve(100<<10, "join")
	if err == nil {
		t.Fatal("expected LimitError when exceeding limit")
	}
	var le *LimitError
	if !errors.As(err, &le) {
		t.Fatalf("err type = %T, want *LimitError", err)
	}
	if le.Limit != 1<<20 || le.Op != "join" {
		t.Fatalf("LimitError = %+v, want limit=1mb op=join", le)
	}
	if want := "the query used more than the 1mb allowed by query.max_memory in join"; le.Error() != want {
		t.Fatalf("Error() = %q, want %q", le.Error(), want)
	}
	// Exceeding rolls back the rejected charge and cancels the query context.
	if got, want := b.Used(), int64(1000<<10); got != want {
		t.Fatalf("Used after rejected Reserve = %d, want %d", got, want)
	}
	if ctx.Err() == nil {
		t.Fatal("expected context to be canceled when limit tripped")
	}
	if got := b.Check(ctx.Err()); !errors.As(got, &le) {
		t.Fatalf("Check(ctx.Err()) = %v, want *LimitError", got)
	}

	b.Release(1000 << 10)
	if got := b.Used(); got != 0 {
		t.Fatalf("Used after Release = %d, want 0", got)
	}
	if got := b.Peak(); got != 1000<<10 {
		t.Fatalf("Peak after Release = %d, want %d", got, 1000<<10)
	}
}

func TestBudgetConcurrent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := NewBudget(4<<20, cancel)
	var wg sync.WaitGroup
	const workers = 16
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			acct := NewAccount(b, "stats")
			defer acct.ReleaseAll()
			for range 256 {
				if err := acct.Add(32 << 10); err != nil {
					return
				}
			}
		}()
	}
	wg.Wait()

	if b.Err() == nil {
		t.Fatal("expected concurrent workers to exceed 4mb limit")
	}
	if ctx.Err() == nil {
		t.Fatal("expected context canceled")
	}
	if got := b.Used(); got != 0 {
		t.Fatalf("Used after all goroutines exited = %d, want 0", got)
	}
}

func TestAccountBatchingAndRelease(t *testing.T) {
	b := NewBudget(1<<30, nil)
	acct := NewAccount(b, "sort")
	for range 100 {
		if err := acct.Add(1024); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if err := acct.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got, want := b.Used(), int64(100*1024); got != want {
		t.Fatalf("Used = %d, want %d", got, want)
	}
	if err := acct.Set(50 * 1024); err != nil {
		t.Fatalf("Set shrink: %v", err)
	}
	if got, want := b.Used(), int64(50*1024); got != want {
		t.Fatalf("Used after shrink = %d, want %d", got, want)
	}
	acct.ReleaseAll()
	if got := b.Used(); got != 0 {
		t.Fatalf("Used after ReleaseAll = %d, want 0", got)
	}

	// Zero-value and nil-budget Accounts remain no-ops and report Held() == 0.
	var zeroAcct Account
	for range 10 {
		if err := zeroAcct.Add(1024); err != nil {
			t.Fatalf("zeroAcct.Add: %v", err)
		}
	}
	if zeroAcct.Held() != 0 {
		t.Fatalf("zeroAcct.Held() = %d, want 0", zeroAcct.Held())
	}
	nilAcct := NewAccount(nil, "noop")
	if err := nilAcct.Add(1024); err != nil || nilAcct.Held() != 0 {
		t.Fatalf("nilAcct: err=%v held=%d", err, nilAcct.Held())
	}
}

func TestArenaWithBudgetTracksAndReleases(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	b := NewBudget(2<<20, cancel)
	a := NewArenaWithBudget(b, "stats")
	_ = Raw[byte](a, 1<<20, 1<<20)
	if b.Used() < 1<<20 {
		t.Fatalf("Used = %d, want >= 1mb", b.Used())
	}
	if b.Err() != nil {
		t.Fatalf("unexpected error under limit: %v", b.Err())
	}
	_ = Raw[byte](a, 2<<20, 2<<20)
	if b.Err() == nil || !strings.Contains(b.Err().Error(), "stats") {
		t.Fatalf("expected stats LimitError, got %v", b.Err())
	}
	if ctx.Err() == nil {
		t.Fatal("expected context canceled on arena over-limit")
	}
	a.Free()
	if got := b.Used(); got != 0 {
		t.Fatalf("Used after Arena.Free = %d, want 0", got)
	}
}

func TestBudgetContextPropagation(t *testing.T) {
	if BudgetFrom(context.Background()) != nil {
		t.Fatal("expected nil budget from bare context")
	}
	b := NewBudget(1<<20, nil)
	ctx := WithBudget(context.Background(), b)
	if got := BudgetFrom(ctx); got != b {
		t.Fatalf("BudgetFrom = %p, want %p", got, b)
	}
}

func BenchmarkBudgetReserveRelease(b *testing.B) {
	budget := NewBudget(32<<30, nil)
	b.ReportAllocs()
	for range b.N {
		_ = budget.Reserve(64<<10, "stats")
		budget.Release(64 << 10)
	}
}

func BenchmarkAccountAddHotPath(b *testing.B) {
	budget := NewBudget(32<<30, nil)
	acct := NewAccount(budget, "stats")
	defer acct.ReleaseAll()
	b.ReportAllocs()
	for i := range b.N {
		_ = acct.Add(64)
		if i&1023 == 1023 {
			acct.ReleaseAll()
		}
	}
}

func BenchmarkAccountAddNilBudget(b *testing.B) {
	acct := NewAccount(nil, "stats")
	b.ReportAllocs()
	for range b.N {
		_ = acct.Add(64)
	}
}

func BenchmarkArenaSliceWithBudget(b *testing.B) {
	budget := NewBudget(32<<30, nil)
	a := NewArenaWithBudget(budget, "stats")
	defer a.Free()
	b.ReportAllocs()
	for i := range b.N {
		_ = Slice[int64](a, 512, 512)
		if i%1024 == 1023 {
			a.Reset()
		}
	}
}
