package mem

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

const (
	kib = 1024
	mib = 1024 * kib
	gib = 1024 * mib
	tib = 1024 * gib

	// defaultAccountStep is the local batching increment for an Account when
	// the query limit is large enough that 64 KiB is well under the limit.
	defaultAccountStep = 64 << 10

	budgetSoftLimitPct int64 = 80
	poolFairSharePct   int64 = 75
)

// LimitError reports that a query exceeded its configured memory limit
// (query.max_memory) or the shared running-query pool limit
// (query.max_total_memory).
type LimitError struct {
	Limit     int64
	Used      int64
	Op        string
	Pool      string
	PoolLimit int64
	PoolUsed  int64
	Total     bool
}

func (e *LimitError) Error() string {
	if e.Total {
		if e.Op != "" {
			return fmt.Sprintf("running queries hold %s, exceeding the %s allowed by query.max_total_memory in %s",
				FormatBytesCompact(e.PoolUsed), FormatBytesCompact(e.PoolLimit), e.Op)
		}
		return fmt.Sprintf("running queries hold %s, exceeding the %s allowed by query.max_total_memory",
			FormatBytesCompact(e.PoolUsed), FormatBytesCompact(e.PoolLimit))
	}
	if e.Op != "" {
		return fmt.Sprintf("the query used more than the %s allowed by query.max_memory in %s",
			formatLimitBytes(e.Limit), e.Op)
	}

	return fmt.Sprintf("the query used more than the %s allowed by query.max_memory",
		formatLimitBytes(e.Limit))
}

// FormatBytesCompact formats a byte count in compact lowercase units (for
// example "128kb", "4gb", "11.8gb") for memory limit and pressure diagnostics.
func FormatBytesCompact(b int64) string {
	switch {
	case b <= 0:
		return "0"
	case b >= tib && b%tib == 0:
		return fmt.Sprintf("%dtb", b/tib)
	case b >= tib:
		return formatFractionalBytes(float64(b)/tib, "tb")
	case b >= gib && b%gib == 0:
		return fmt.Sprintf("%dgb", b/gib)
	case b >= gib:
		return formatFractionalBytes(float64(b)/gib, "gb")
	case b >= mib && b%mib == 0:
		return fmt.Sprintf("%dmb", b/mib)
	case b >= mib:
		return formatFractionalBytes(float64(b)/mib, "mb")
	case b >= kib && b%kib == 0:
		return fmt.Sprintf("%dkb", b/kib)
	case b >= kib:
		return formatFractionalBytes(float64(b)/kib, "kb")
	default:
		return fmt.Sprintf("%d bytes", b)
	}
}

func formatFractionalBytes(v float64, unit string) string {
	s := fmt.Sprintf("%.1f", v)
	if len(s) >= 2 && s[len(s)-2] == '.' && s[len(s)-1] == '0' {
		s = s[:len(s)-2]
	}
	return s + unit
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
// operators, subqueries, and retained results, optionally linked to a shared
// parent BytePool (such as RootPool.Query). All methods are safe for concurrent
// use and treat a nil receiver as an unlimited budget.
type Budget struct {
	limit        int64
	softCap      int64 // 80% of limit (0 when limit <= 0)
	parent       *BytePool
	cancel       context.CancelFunc
	cappedByPool bool // true when limit was clamped down to parent.ElasticLimit()

	used      atomic.Int64
	peak      atomic.Int64
	spilled   atomic.Int64 // bytes written to spill storage by spillable operators (#107)
	spillRefs atomic.Int32
	exceed    atomic.Pointer[LimitError]
}

// NewBudget returns a standalone per-query memory budget capped at limit bytes
// with no parent pool. A limit <= 0 tracks usage without enforcing a cap. When
// the limit is exceeded, cancel (if non-nil) is invoked once to stop concurrent
// work.
func NewBudget(limit int64, cancel context.CancelFunc) *Budget {
	return NewBudgetWithPool(limit, nil, cancel)
}

// NewBudgetWithPool returns a per-query memory budget linked to parent (nil for
// standalone callers). When both limit and parent.ElasticLimit() are positive
// and limit exceeds parent.ElasticLimit(), the query's effective hard limit is
// clamped to parent.ElasticLimit().
func NewBudgetWithPool(limit int64, parent *BytePool, cancel context.CancelFunc) *Budget {
	if limit < 0 {
		limit = 0
	}
	cappedByPool := false
	if limit > 0 && parent != nil {
		if elastic := parent.ElasticLimit(); elastic > 0 && limit > elastic {
			limit = elastic
			cappedByPool = true
		}
	}
	var softCap int64
	if limit > 0 {
		softCap = max(int64(1), pctOf(limit, budgetSoftLimitPct))
	}
	return &Budget{
		limit:        limit,
		softCap:      softCap,
		parent:       parent,
		cancel:       cancel,
		cappedByPool: cappedByPool,
	}
}

// Parent returns the shared BytePool linked to b, or nil for standalone budgets.
func (b *Budget) Parent() *BytePool {
	if b == nil {
		return nil
	}
	return b.parent
}

// Limit returns the configured hard limit in bytes, or 0 when unlimited.
func (b *Budget) Limit() int64 {
	if b == nil {
		return 0
	}

	return b.limit
}

// SoftLimit returns the dynamic cooperative spill threshold for this query:
// min(0.80 * queryHardLimit, 0.75 * parent.ElasticLimit() / max(activeSpillable, 1)).
// Returns 0 when neither b nor its parent pool has a positive limit.
func (b *Budget) SoftLimit() int64 {
	if b == nil {
		return 0
	}
	soft := b.softCap
	if b.parent != nil {
		if poolLimit := b.parent.ElasticLimit(); poolLimit > 0 {
			active := max(int64(b.parent.ActiveSpillable()), 1)
			share := max(int64(1), pctOf(poolLimit, poolFairSharePct)/active)
			if soft <= 0 || share < soft {
				soft = share
			}
		}
	}
	return soft
}

// ShouldSpill reports true when b.Used() has reached b.SoftLimit() or the
// parent pool has reached 80% of its elastic limit. Intended for block/batch
// boundary checks; the fast path inlines into callers with a single atomic
// load for standalone budgets and zero division on the single-query path.
func (b *Budget) ShouldSpill() bool {
	if b == nil {
		return false
	}
	used := b.used.Load()
	if b.softCap > 0 && used >= b.softCap {
		return true
	}
	if b.parent != nil {
		return b.shouldSpillParent(used)
	}
	return false
}

func (b *Budget) shouldSpillParent(used int64) bool {
	p := b.parent
	limit := p.ElasticLimit()
	if limit <= 0 {
		return false
	}
	// Exact floor(0.80 * limit) and floor(0.75 * limit) without pctOf's
	// dual 100-divisor multiply-high chains.
	if p.used.Load() >= limit-(limit+4)/5 {
		return true
	}
	share := limit - (limit+3)>>2
	if active := int64(p.activeSpill.Load()); active > 1 {
		share /= active
	}
	return used >= max(int64(1), share)
}

// Pressure returns PressureNone, PressureSoft, or PressureHard for b.
func (b *Budget) Pressure() PressureLevel {
	if b == nil {
		return PressureNone
	}
	if b.exceed.Load() != nil {
		return PressureHard
	}
	used := b.used.Load()
	if b.limit > 0 && used >= b.limit {
		return PressureHard
	}
	if b.parent != nil {
		if elastic := b.parent.ElasticLimit(); elastic > 0 && b.parent.Used() >= elastic {
			return PressureHard
		}
	}
	if b.ShouldSpill() {
		return PressureSoft
	}
	return PressureNone
}

// SpilledBytes returns the total bytes written to spill storage by this query.
// Reserved for spillable operators (#107) and status/metrics reporting.
func (b *Budget) SpilledBytes() int64 {
	if b == nil {
		return 0
	}
	return b.spilled.Load()
}

// AddSpilled records bytes written to spill storage by a spillable operator (#107).
func (b *Budget) AddSpilled(bytes int64) {
	if b == nil || bytes <= 0 {
		return
	}
	b.spilled.Add(bytes)
}

// Spillable reports whether b is currently registered as an active spillable
// consumer on its parent pool.
func (b *Budget) Spillable() bool {
	if b == nil {
		return false
	}
	return b.spillRefs.Load() > 0
}

// RegisterSpillable marks b as an active spillable consumer on its parent pool.
// Calls are reference-counted so nested operators or subqueries sharing b
// increment parent.ActiveSpillable() at most once. Pair with
// UnregisterSpillable or Close.
func (b *Budget) RegisterSpillable() {
	if b == nil || b.parent == nil {
		return
	}
	if b.spillRefs.Add(1) == 1 {
		b.parent.AddActiveSpillable(1)
	}
}

// UnregisterSpillable decrements b's spillable reference count, decrementing
// parent.ActiveSpillable() when it reaches zero.
func (b *Budget) UnregisterSpillable() {
	if b == nil || b.parent == nil {
		return
	}
	for {
		cur := b.spillRefs.Load()
		if cur <= 0 {
			return
		}
		if b.spillRefs.CompareAndSwap(cur, cur-1) {
			if cur == 1 {
				b.parent.AddActiveSpillable(-1)
			}
			return
		}
	}
}

// Close clears any remaining active spillable registration held by b on its
// parent pool. Retained result bytes remain charged until released via Release.
func (b *Budget) Close() {
	if b == nil || b.parent == nil {
		return
	}
	for {
		cur := b.spillRefs.Load()
		if cur <= 0 {
			return
		}
		if b.spillRefs.CompareAndSwap(cur, 0) {
			b.parent.AddActiveSpillable(-1)
			return
		}
	}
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

// Reserve charges bytes to b under operator name op, escalating to b's parent
// BytePool when linked (which reclaims cold cache blocks before failing). If
// charging would exceed b's hard limit or parent's elastic limit, the charge is
// rolled back, the first LimitError is recorded, cancel is called, and the
// LimitError is returned.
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
		if b.cappedByPool && b.parent != nil {
			return b.tripPoolLimit(op)
		}
		return b.tripQueryLimit(n, op)
	}
	if b.parent != nil && !b.parent.TryReserve(bytes) {
		b.used.Add(-bytes)
		return b.tripPoolLimit(op)
	}
	if n > b.peak.Load() {
		b.observePeak(n)
	}

	return nil
}

//go:noinline
func (b *Budget) observePeak(n int64) {
	for p := b.peak.Load(); n > p; p = b.peak.Load() {
		if b.peak.CompareAndSwap(p, n) {
			return
		}
	}
}

//go:noinline
func (b *Budget) tripQueryLimit(used int64, op string) error {
	le := &LimitError{Limit: b.limit, Used: used, Op: op}
	if b.exceed.CompareAndSwap(nil, le) && b.cancel != nil {
		b.cancel()
	}
	return b.exceed.Load()
}

//go:noinline
func (b *Budget) tripPoolLimit(op string) error {
	poolLimit := b.parent.ElasticLimit()
	poolUsed := b.parent.Used()
	le := &LimitError{
		Limit:     poolLimit,
		Used:      poolUsed,
		Op:        op,
		Pool:      b.parent.Name(),
		PoolLimit: poolLimit,
		PoolUsed:  poolUsed,
		Total:     true,
	}
	if b.exceed.CompareAndSwap(nil, le) && b.cancel != nil {
		b.cancel()
	}
	return b.exceed.Load()
}

// Release subtracts bytes previously reserved on b and its parent pool.
func (b *Budget) Release(bytes int64) {
	if b == nil || bytes <= 0 {
		return
	}
	b.used.Add(-bytes)
	if p := b.parent; p != nil {
		p.Release(bytes)
	}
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
		return Account{step: math.MaxInt64 / 2}
	}
	step := int64(defaultAccountStep)
	effLimit := b.limit
	if b.parent != nil {
		if pl := b.parent.Limit(); pl > 0 && (effLimit <= 0 || pl < effLimit) {
			effLimit = pl
		}
	}
	if effLimit > 0 && effLimit/16 < step {
		step = max(1, effLimit/16)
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
	if bytes <= 0 {
		return nil
	}
	if a.local += bytes; a.local < a.step {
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
		a.local = 0
		a.step = math.MaxInt64 / 2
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
	if a.budget == nil {
		return 0
	}
	return a.held + a.local
}
