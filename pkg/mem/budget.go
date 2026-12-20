package mem

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/internal/panicerr"
)

const (
	kib = 1024
	mib = 1024 * kib
	gib = 1024 * mib
	tib = 1024 * gib

	// defaultAccountStep is the local batching increment for an Account when
	// the query limit is large enough that 64 KiB is well under the limit.
	defaultAccountStep = 64 << 10
)

// LimitError reports that a query exceeded its configured memory limit.
type LimitError struct {
	Limit int64
	Used  int64
	Op    string
}

func (e *LimitError) Error() string {
	if e.Op != "" {
		return fmt.Sprintf("the query used more than the %s allowed by query.max_memory in %s",
			formatLimitBytes(e.Limit), e.Op)
	}

	return fmt.Sprintf("the query used more than the %s allowed by query.max_memory",
		formatLimitBytes(e.Limit))
}

func formatLimitBytes(b int64) string {
	switch {
	case b <= 0:
		return "0"
	case b >= tib && b%tib == 0:
		return fmt.Sprintf("%dtb", b/tib)
	case b >= gib && b%gib == 0:
		return fmt.Sprintf("%dgb", b/gib)
	case b >= mib && b%mib == 0:
		return fmt.Sprintf("%dmb", b/mib)
	case b >= kib && b%kib == 0:
		return fmt.Sprintf("%dkb", b/kib)
	default:
		return fmt.Sprintf("%d bytes", b)
	}
}

// Budget tracks and caps the memory held by a single query across its
// operators, subqueries, and retained results. All methods are safe for
// concurrent use and treat a nil receiver as an unlimited budget.
type Budget struct {
	limit  int64
	cancel context.CancelFunc

	used   atomic.Int64
	peak   atomic.Int64
	exceed atomic.Pointer[LimitError]
}

// NewBudget returns a per-query memory budget capped at limit bytes.
// A limit <= 0 tracks usage without enforcing a cap. When the limit is
// exceeded, cancel (if non-nil) is invoked once to stop concurrent work.
func NewBudget(limit int64, cancel context.CancelFunc) *Budget {
	return &Budget{limit: limit, cancel: cancel}
}

// Limit returns the configured limit in bytes, or 0 when unlimited.
func (b *Budget) Limit() int64 {
	if b == nil {
		return 0
	}

	return b.limit
}

// Used returns the bytes currently charged to b.
func (b *Budget) Used() int64 {
	if b == nil {
		return 0
	}

	return b.used.Load()
}

// Peak returns the highest Used value observed by b.
func (b *Budget) Peak() int64 {
	if b == nil {
		return 0
	}

	return b.peak.Load()
}

// Err returns the LimitError that tripped b, or nil if b has not been exceeded.
func (b *Budget) Err() error {
	if b == nil {
		return nil
	}
	if le := b.exceed.Load(); le != nil {
		return le
	}

	return nil
}

// Check returns b.Err() if b has been exceeded, preserving worker panics.
// Callers use it so a cancellation triggered by the memory limit surfaces as
// a LimitError rather than context.Canceled.
func (b *Budget) Check(err error) error {
	if b != nil {
		if le := b.exceed.Load(); le != nil {
			if _, panicked := errors.AsType[*panicerr.Error](err); panicked {
				return err
			}
			return le
		}
	}

	return err
}

// Reserve charges bytes to b under operator name op. If charging would exceed
// b's limit, the charge is rolled back, the first LimitError is recorded,
// cancel is called, and the LimitError is returned.
func (b *Budget) Reserve(bytes int64, op string) error {
	if b == nil {
		return nil
	}
	if le := b.exceed.Load(); le != nil {
		return le
	}
	if bytes <= 0 {
		return nil
	}
	n := b.used.Add(bytes)
	if b.limit > 0 && n > b.limit {
		b.used.Add(-bytes)
		le := &LimitError{Limit: b.limit, Used: n, Op: op}
		if b.exceed.CompareAndSwap(nil, le) && b.cancel != nil {
			b.cancel()
		}

		return b.exceed.Load()
	}
	for p := b.peak.Load(); n > p; p = b.peak.Load() {
		if b.peak.CompareAndSwap(p, n) {
			break
		}
	}

	return nil
}

// Release subtracts bytes previously reserved on b.
func (b *Budget) Release(bytes int64) {
	if b == nil || bytes <= 0 {
		return
	}
	b.used.Add(-bytes)
}

type budgetContextKey struct{}

// WithBudget attaches b to ctx so operators that receive only a context can
// charge their allocations to the query.
func WithBudget(ctx context.Context, b *Budget) context.Context {
	if b == nil {
		return ctx
	}

	return context.WithValue(ctx, budgetContextKey{}, b)
}

// BudgetFrom returns the Budget attached to ctx, or nil if none is present.
func BudgetFrom(ctx context.Context) *Budget {
	if ctx == nil {
		return nil
	}
	b, _ := ctx.Value(budgetContextKey{}).(*Budget)

	return b
}

// Account tracks memory held by one goroutine or operator against a Budget.
// Small additions are batched locally up to step bytes before touching the
// shared atomic counter on Budget, keeping hot paths contention-free while
// ReleaseAll guarantees exact release on finish, error, or cancellation.
// Account is not safe for concurrent use.
type Account struct {
	budget *Budget
	op     string
	step   int64
	held   int64
	local  int64
}

// NewAccount returns an Account charging op against b.
func NewAccount(b *Budget, op string) Account {
	if b == nil {
		return Account{}
	}
	step := int64(defaultAccountStep)
	if b.limit > 0 && b.limit/16 < step {
		step = max(1, b.limit/16)
	}

	return Account{budget: b, op: op, step: step}
}

// Init resets a to charge op against b, releasing any previously held bytes.
func (a *Account) Init(b *Budget, op string) {
	a.ReleaseAll()
	*a = NewAccount(b, op)
}

// Add charges bytes locally and flushes to the Budget once the local buffer
// reaches the batch step.
func (a *Account) Add(bytes int64) error {
	if a.budget == nil || bytes <= 0 {
		return nil
	}
	a.local += bytes
	if a.local < a.step {
		return nil
	}

	return a.Flush()
}

// ReserveNow flushes any pending local bytes plus bytes immediately against
// the Budget. Use before a large allocation so an over-limit growth fails
// before allocating memory.
func (a *Account) ReserveNow(bytes int64) error {
	if a.budget == nil {
		return nil
	}
	if bytes > 0 {
		a.local += bytes
	}

	return a.Flush()
}

// Flush pushes any pending local bytes to the Budget.
func (a *Account) Flush() error {
	if a.budget == nil {
		return nil
	}
	if a.local > 0 {
		delta := a.local
		a.local = 0
		if err := a.budget.Reserve(delta, a.op); err != nil {
			return err
		}
		a.held += delta
	}

	return a.budget.Err()
}

// Set adjusts the account to track total bytes for a resizable structure.
func (a *Account) Set(total int64) error {
	if a.budget == nil {
		return nil
	}
	if total < 0 {
		total = 0
	}
	cur := a.held + a.local
	switch {
	case total > cur:
		return a.Add(total - cur)
	case total < cur:
		a.Release(cur - total)
	}

	return nil
}

// SetNow is like Set, but flushes any positive growth immediately against the
// Budget before the caller allocates the larger capacity.
func (a *Account) SetNow(total int64) error {
	if a.budget == nil {
		return nil
	}
	if total < 0 {
		total = 0
	}
	cur := a.held + a.local
	switch {
	case total > cur:
		return a.ReserveNow(total - cur)
	case total < cur:
		a.Release(cur - total)
	}

	return nil
}

// Release reduces the tracked charge by bytes, releasing from the Budget when
// the reduction exceeds the un-flushed local buffer.
func (a *Account) Release(bytes int64) {
	if a.budget == nil || bytes <= 0 {
		return
	}
	if bytes <= a.local {
		a.local -= bytes

		return
	}
	bytes -= a.local
	a.local = 0
	if bytes > a.held {
		bytes = a.held
	}
	a.budget.Release(bytes)
	a.held -= bytes
}

// ReleaseAll returns every byte charged by this account to the Budget.
func (a *Account) ReleaseAll() {
	if a.budget != nil && a.held > 0 {
		a.budget.Release(a.held)
	}
	a.held, a.local = 0, 0
}

// Held returns the total bytes currently tracked by this account.
func (a *Account) Held() int64 {
	return a.held + a.local
}
