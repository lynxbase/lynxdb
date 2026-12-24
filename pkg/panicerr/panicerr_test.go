package panicerr_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

func TestBudgetCheckPreservesExternalPanicError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	budget := mem.NewBudget(64, cancel)
	if err := budget.Reserve(128, "external-op"); err == nil {
		t.Fatal("expected LimitError when exceeding budget")
	}
	if ctx.Err() == nil {
		t.Fatal("expected budget overflow to cancel context")
	}

	// Non-panic errors are replaced by *mem.LimitError.
	checked := budget.Check(context.Canceled)
	if _, isLimit := errors.AsType[*mem.LimitError](checked); !isLimit {
		t.Fatalf("Check(context.Canceled) = %T (%v), want *mem.LimitError", checked, checked)
	}

	// A *panicerr.Error captured from an external package worker is preserved ahead of LimitError.
	var g panicerr.Group
	var stopped bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer g.Recover(func(error) { stopped = true })
		panic("external worker fault")
	}()
	wg.Wait()

	if !stopped {
		t.Fatal("expected Group.Recover to invoke stop callback")
	}
	checked = budget.Check(g.Err())
	pe, isPanic := errors.AsType[*panicerr.Error](checked)
	if !isPanic {
		t.Fatalf("Check(panic) = %T (%v), want *panicerr.Error", checked, checked)
	}
	if pe.Value != "external worker fault" {
		t.Fatalf("panic Value = %v, want %q", pe.Value, "external worker fault")
	}
	if len(pe.Stack) == 0 {
		t.Fatal("expected non-empty panic stack trace")
	}
}
