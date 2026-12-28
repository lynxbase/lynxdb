package mem

import (
	"fmt"
	"math"
	"runtime"
	"sync/atomic"
)

const (
	// DefaultIngestPoolPct, DefaultMergePoolPct, DefaultCachePoolPct, and
	// DefaultQueryPoolPct partition EffectiveMemoryLimit across the four
	// server-wide child pools (15% + 20% + 20% + 45% = 100%).
	DefaultIngestPoolPct int64 = 15
	DefaultMergePoolPct  int64 = 20
	DefaultCachePoolPct  int64 = 20
	DefaultCacheFloorPct int64 = 5
	DefaultQueryPoolPct  int64 = 45

	// DefaultMergeElasticBorrowPct bounds the share of EffectiveLimit that
	// Merge may elastically borrow from idle Query headroom (raising Merge's
	// elastic ceiling from 20% to 45% while preserving a guaranteed Query floor).
	DefaultMergeElasticBorrowPct int64 = 25

	// DefaultAutoMaxQueryMemory is the upper bound for auto-sized per-query
	// memory when query.max_memory is 0.
	DefaultAutoMaxQueryMemory int64 = 32 * gib

	defaultSoftRatioPct int32 = 75
	maxEvictAttempts    int   = 3
)

// AutoQueryMaxMemory returns the effective per-query hard limit when
// query.max_memory is 0 (auto): min(32 GiB, floor(0.80 * queryPoolLimit)),
// or 0 when queryPoolLimit <= 0.
func AutoQueryMaxMemory(queryPoolLimit int64) int64 {
	if queryPoolLimit <= 0 {
		return 0
	}
	return min(DefaultAutoMaxQueryMemory, max(int64(1), pctOf(queryPoolLimit, 80)))
}

// PressureLevel indicates memory pressure on a Budget or BytePool for
// cooperative operator spilling and admission control.
type PressureLevel uint8

const (
	PressureNone PressureLevel = iota
	PressureSoft               // Usage reached SoftLimit; spillable operators should spill.
	PressureHard               // Usage reached hard/elastic limit; growth is rejected.
)

func (p PressureLevel) String() string {
	switch p {
	case PressureNone:
		return "none"
	case PressureSoft:
		return "soft"
	case PressureHard:
		return "hard"
	default:
		return fmt.Sprintf("pressure(%d)", uint8(p))
	}
}

type poolHooks struct {
	evictor           Evictor
	onReleaseBelowPct int64
	onRelease         func()
}

// PoolLimitError reports that a reservation exceeded a BytePool's capacity.
type PoolLimitError struct {
	Pool  string
	Limit int64
	Used  int64
	Need  int64
}

func (e *PoolLimitError) Error() string {
	return fmt.Sprintf("mem: pool %s exceeded %s limit (used %d bytes, requested %d bytes)",
		e.Pool, formatLimitBytes(e.Limit), e.Used, e.Need)
}

// BytePool governs a shared byte quota across concurrent subsystem workers or
// per-query Budgets (ingest buffers, background merges, L1 block cache, and
// running queries). All methods are safe for concurrent use and treat a nil
// receiver as an unlimited pool.
//
// Note: pkg/mem already exports generic Pool[T any] for typed object pooling,
// so byte-quota pools use BytePool.
type BytePool struct {
	// Read-mostly configuration cache line (64 bytes on 64-bit).
	fastLimit    atomic.Int64
	releaseLimit atomic.Int64
	limit        atomic.Int64
	floor        atomic.Int64
	softRatioPct atomic.Int32
	elasticOff   atomic.Bool
	donor        atomic.Pointer[BytePool]
	borrower     atomic.Pointer[BytePool]
	hooks        atomic.Pointer[poolHooks]

	// Hot atomic accounting cache line (64 bytes on 64-bit), isolating sibling
	// pools in RootPool across 128-byte spatial-prefetcher cache-line pairs.
	used            atomic.Int64
	peak            atomic.Int64
	claimed         atomic.Int64
	loaned          atomic.Int64
	evictedForQuery atomic.Int64
	activeSpill     atomic.Int32
	rejections      atomic.Uint32
	name            string
}

// NewBytePool returns a standalone BytePool with the given name and byte limit.
// A limit <= 0 tracks usage and peak bytes without enforcing a cap.
func NewBytePool(name string, limit int64) *BytePool {
	p := &BytePool{name: name}
	p.init(name, limit, 0)
	return p
}

func (p *BytePool) init(name string, limit, floor int64) {
	if limit < 0 {
		limit = 0
	}
	if floor < 0 {
		floor = 0
	}
	if limit > 0 && floor > limit {
		floor = limit
	}
	p.name = name
	p.limit.Store(limit)
	p.floor.Store(floor)
	p.softRatioPct.Store(defaultSoftRatioPct)
	p.refreshFastLimits()
}

// refreshFastLimits precomputes the single-comparison ceilings used by the
// inline TryReserve and Release fast paths so steady-state calls execute zero
// integer divisions and zero cross-pool loads.
func (p *BytePool) refreshFastLimits() {
	if p.borrower.Load() != nil {
		// Donor pools maintain claimed alongside used in tryReserveSlow/releaseSlow.
		p.fastLimit.Store(0)
		p.releaseLimit.Store(0)
		return
	}
	limit := p.limit.Load()
	if limit <= 0 {
		p.fastLimit.Store(math.MaxInt64)
		p.releaseLimit.Store(math.MaxInt64)
		return
	}
	relLimit := int64(math.MaxInt64)
	if donor := p.donor.Load(); donor != nil {
		relLimit = limit
		if dh := donor.hooks.Load(); dh != nil && dh.evictor != nil {
			p.fastLimit.Store(pctOf(limit, int64(p.softRatioPct.Load())))
		} else {
			p.fastLimit.Store(limit)
		}
	} else {
		p.fastLimit.Store(limit)
	}
	if h := p.hooks.Load(); h != nil && h.onRelease != nil && h.onReleaseBelowPct > 0 {
		relLimit = min(relLimit, pctOf(limit, h.onReleaseBelowPct))
	}
	p.releaseLimit.Store(relLimit)
}

// Name returns the pool identifier (for example "ingest", "merge", "cache", "query").
func (p *BytePool) Name() string {
	if p == nil {
		return ""
	}
	return p.name
}

// Limit returns the base byte limit of p, or 0 when unlimited.
func (p *BytePool) Limit() int64 {
	if p == nil {
		return 0
	}
	return p.limit.Load()
}

// SetLimit updates the base byte limit of p. Values <= 0 disable enforcement.
// Elastic borrowing from any linked donor pool remains enabled.
func (p *BytePool) SetLimit(limit int64) {
	if p == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	p.elasticOff.Store(false)
	p.limit.Store(limit)
	p.refreshFastLimits()
	if h := p.hooks.Load(); h != nil && h.onRelease != nil && h.onReleaseBelowPct > 0 {
		if limit <= 0 || p.used.Load() <= pctOf(limit, h.onReleaseBelowPct) {
			h.onRelease()
		}
	}
}

// SetFixedLimit sets an explicit hard byte ceiling on p and disables elastic
// borrowing past limit (while keeping proactive soft-limit cache eviction).
// Passing limit <= 0 disables enforcement.
func (p *BytePool) SetFixedLimit(limit int64) {
	if p == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	p.elasticOff.Store(limit > 0)
	p.limit.Store(limit)
	p.refreshFastLimits()
	if h := p.hooks.Load(); h != nil && h.onRelease != nil && h.onReleaseBelowPct > 0 {
		if limit <= 0 || p.used.Load() <= pctOf(limit, h.onReleaseBelowPct) {
			h.onRelease()
		}
	}
}

// Floor returns the non-evictable minimum byte reservation of p.
func (p *BytePool) Floor() int64 {
	if p == nil {
		return 0
	}
	return p.floor.Load()
}

// SetFloor updates the non-evictable minimum byte reservation of p.
func (p *BytePool) SetFloor(floor int64) {
	if p == nil {
		return
	}
	if floor < 0 {
		floor = 0
	}
	p.floor.Store(floor)
	p.refreshFastLimits()
}

// ElasticLimit returns the maximum bytes p can hold, including evictable
// capacity above the donor cache pool's floor when linked.
func (p *BytePool) ElasticLimit() int64 {
	if p == nil {
		return 0
	}
	limit := p.limit.Load()
	if limit <= 0 {
		return 0
	}
	if p.elasticOff.Load() {
		return limit
	}
	donor := p.donor.Load()
	if donor == nil {
		return limit
	}
	dLimit := donor.limit.Load()
	dFloor := donor.floor.Load()
	if dLimit > dFloor {
		return limit + (dLimit - dFloor)
	}
	return limit
}

// SoftLimit returns the byte threshold at which p enters PressureSoft.
func (p *BytePool) SoftLimit() int64 {
	if p == nil {
		return 0
	}
	limit := p.limit.Load()
	if limit <= 0 {
		return 0
	}
	return pctOf(limit, int64(p.softRatioPct.Load()))
}

// SetSoftRatioPercent sets the percentage of Limit() (in [1, 100]) at which
// Pressure() reports PressureSoft.
func (p *BytePool) SetSoftRatioPercent(pct int64) {
	if p == nil {
		return
	}
	p.softRatioPct.Store(int32(max(1, min(100, pct))))
	p.refreshFastLimits()
}

// Used returns the bytes currently reserved in p.
func (p *BytePool) Used() int64 {
	if p == nil {
		return 0
	}
	return p.used.Load()
}

// Rejections returns the total number of failed reservation attempts on p.
func (p *BytePool) Rejections() int64 {
	if p == nil {
		return 0
	}
	return int64(p.rejections.Load())
}

// Peak returns the highest Used() byte count observed in p.
func (p *BytePool) Peak() int64 {
	if p == nil {
		return 0
	}
	return p.peak.Load()
}

// Pressure reports the current memory pressure state of p.
func (p *BytePool) Pressure() PressureLevel {
	if p == nil {
		return PressureNone
	}
	limit := p.limit.Load()
	if limit <= 0 {
		return PressureNone
	}
	used := p.used.Load()
	if used >= p.ElasticLimit() {
		return PressureHard
	}
	if used >= pctOf(limit, int64(p.softRatioPct.Load())) {
		return PressureSoft
	}
	return PressureNone
}

// ActiveSpillable returns the count of active spillable consumers registered on p.
// Used by downstream fair-share query spill calculation.
func (p *BytePool) ActiveSpillable() int32 {
	if p == nil {
		return 0
	}
	return p.activeSpill.Load()
}

// AddActiveSpillable adjusts the active spillable consumer count on p by delta
// and returns the new count.
func (p *BytePool) AddActiveSpillable(delta int32) int32 {
	if p == nil {
		return 0
	}
	return p.activeSpill.Add(delta)
}

// SetEvictor registers or replaces the L1 cache Evictor on p. Passing nil
// clears any registered Evictor.
func (p *BytePool) SetEvictor(e Evictor) {
	if p == nil {
		return
	}
	for {
		old := p.hooks.Load()
		var next poolHooks
		if old != nil {
			next = *old
		}
		next.evictor = e
		var nextPtr *poolHooks
		if next.evictor != nil || next.onRelease != nil {
			nextPtr = &next
		}
		if p.hooks.CompareAndSwap(old, nextPtr) {
			break
		}
	}
	if b := p.borrower.Load(); b != nil {
		b.refreshFastLimits()
	}
}

// Evictor returns the Evictor currently registered on p, or nil.
func (p *BytePool) Evictor() Evictor {
	if p == nil {
		return nil
	}
	h := p.hooks.Load()
	if h == nil {
		return nil
	}
	return h.evictor
}

// SetOnReleaseBelow registers a callback invoked whenever Release drops usage
// from above pct% of Limit() to at or below pct% of Limit(). Passing a nil
// callback or pct <= 0 clears any registered callback. Steady-state releases
// strictly below the threshold stay on the inline fast path.
func (p *BytePool) SetOnReleaseBelow(pct int64, fn func()) {
	if p == nil {
		return
	}
	if fn == nil || pct <= 0 {
		pct = 0
		fn = nil
	} else {
		pct = min(100, pct)
	}
	for {
		old := p.hooks.Load()
		var next poolHooks
		if old != nil {
			next = *old
		}
		next.onReleaseBelowPct = pct
		next.onRelease = fn
		var nextPtr *poolHooks
		if next.evictor != nil || next.onRelease != nil {
			nextPtr = &next
		}
		if p.hooks.CompareAndSwap(old, nextPtr) {
			break
		}
	}
	p.refreshFastLimits()
}

// Reserve charges bytes to p, reclaiming cold cache bytes from a linked donor
// pool if needed. On exhaustion it leaves p.Used() unchanged and returns a
// *PoolLimitError.
func (p *BytePool) Reserve(bytes int64) error {
	if p == nil || bytes <= 0 {
		return nil
	}
	if cur := p.used.Load(); uint64(cur)+uint64(bytes) <= uint64(min(p.fastLimit.Load(), p.peak.Load())) && p.used.CompareAndSwap(cur, cur+bytes) {
		return nil
	}
	if p.tryReserveSlow(bytes) {
		return nil
	}
	return p.limitError(bytes)
}

// TryReserve attempts to charge bytes to p and reports whether it succeeded.
func (p *BytePool) TryReserve(bytes int64) bool {
	if p == nil || bytes <= 0 {
		return true
	}
	if cur := p.used.Load(); uint64(cur)+uint64(bytes) <= uint64(min(p.fastLimit.Load(), p.peak.Load())) && p.used.CompareAndSwap(cur, cur+bytes) {
		return true
	}
	return p.tryReserveSlow(bytes)
}

// TryReserveUsed is TryReserve that also returns the post-reservation usage
// directly from the fast-path register without a second atomic load on p.used.
func (p *BytePool) TryReserveUsed(bytes int64) (int64, bool) {
	if p == nil || bytes <= 0 {
		return p.Used(), true
	}
	if cur := p.used.Load(); uint64(cur)+uint64(bytes) <= uint64(min(p.fastLimit.Load(), p.peak.Load())) && p.used.CompareAndSwap(cur, cur+bytes) {
		return cur + bytes, true
	}
	if p.tryReserveSlow(bytes) {
		return p.used.Load(), true
	}
	return 0, false
}

//go:noinline
func (p *BytePool) tryReserveSlow(bytes int64) bool {
	var ok bool
	if donor := p.donor.Load(); donor != nil {
		ok = p.tryReserveElastic(bytes, donor)
	} else if p.borrower.Load() != nil {
		ok = p.tryReserveDonor(bytes)
	} else {
		ok = p.tryReservePlain(bytes)
	}
	if !ok {
		p.rejections.Add(1)
	}
	return ok
}

func (p *BytePool) tryReservePlain(bytes int64) bool {
	for {
		limit := p.limit.Load()
		cur := p.used.Load()
		if bytes > math.MaxInt64-cur {
			return false
		}
		next := cur + bytes
		if limit > 0 && next > limit {
			return false
		}
		if p.used.CompareAndSwap(cur, next) {
			if next > p.peak.Load() {
				p.observePeak(next)
			}
			return true
		}
	}
}

func (p *BytePool) tryReserveDonor(bytes int64) bool {
	for {
		limit := p.limit.Load()
		claimed := p.claimed.Load()
		if bytes > math.MaxInt64-claimed {
			return false
		}
		nextClaimed := claimed + bytes
		if limit > 0 && nextClaimed > limit {
			return false
		}
		if p.claimed.CompareAndSwap(claimed, nextClaimed) {
			nextUsed := p.used.Add(bytes)
			if nextUsed > p.peak.Load() {
				p.observePeak(nextUsed)
			}
			return true
		}
	}
}

func (p *BytePool) tryReserveElastic(bytes int64, donor *BytePool) bool {
	isDonor := p.borrower.Load() != nil
	proactiveTried := false
	evictTries := 0
	var haveLoan int64
	defer func() {
		if haveLoan > 0 {
			donor.repay(haveLoan)
		}
	}()

	for {
		limit := p.limit.Load()
		var cur int64
		if isDonor {
			cur = p.claimed.Load()
		} else {
			cur = p.used.Load()
		}
		if bytes > math.MaxInt64-cur {
			return false
		}
		next := cur + bytes
		if limit <= 0 {
			if isDonor {
				if p.claimed.CompareAndSwap(cur, next) {
					nextUsed := p.used.Add(bytes)
					if nextUsed > p.peak.Load() {
						p.observePeak(nextUsed)
					}
					return true
				}
			} else if p.used.CompareAndSwap(cur, next) {
				if next > p.peak.Load() {
					p.observePeak(next)
				}
				return true
			}
			continue
		}

		// Within base limit: proactively reclaim proportional cold cache bytes
		// once usage crosses SoftLimit before operators see spill pressure.
		if next <= limit {
			if haveLoan > 0 {
				donor.repay(haveLoan)
				haveLoan = 0
			}
			if !proactiveTried && next > pctOf(limit, int64(p.softRatioPct.Load())) && donor.Evictor() != nil {
				proactiveTried = true
				if evictable := donor.Used() - donor.Floor(); evictable > 0 {
					donor.evictForBorrower(min(bytes, evictable))
					continue
				}
			}
			if isDonor {
				if p.claimed.CompareAndSwap(cur, next) {
					nextUsed := p.used.Add(bytes)
					if nextUsed > p.peak.Load() {
						p.observePeak(nextUsed)
					}
					return true
				}
			} else if p.used.CompareAndSwap(cur, next) {
				if next > p.peak.Load() {
					p.observePeak(next)
				}
				return true
			}
			continue
		}

		// Elastic region above base limit up to ElasticLimit().
		elastic := p.ElasticLimit()
		if next > elastic {
			return false
		}
		needLoan := max(0, next-limit) - max(0, cur-limit)
		if haveLoan > needLoan {
			donor.repay(haveLoan - needLoan)
			haveLoan = needLoan
		}
		if haveLoan < needLoan {
			want := needLoan - haveLoan
			if donor.tryBorrow(want) {
				haveLoan += want
			} else {
				if haveLoan > 0 {
					donor.repay(haveLoan)
					haveLoan = 0
				}
				// An in-flight Release on p may have lowered p.used/claimed just
				// before calling donor.repay; yield once if donor.loaned reflects it.
				evictable := donor.Used() - donor.Floor()
				if evictable <= 0 || donor.Evictor() == nil {
					curTracked := p.used.Load()
					if isDonor {
						curTracked = p.claimed.Load()
					}
					if donor.loaned.Load() > max(0, curTracked-limit) && evictTries < maxEvictAttempts {
						evictTries++
						runtime.Gosched()
						continue
					}
					return false
				}
				if evictTries >= maxEvictAttempts {
					return false
				}
				evictTries++
				dLimit := donor.limit.Load()
				needEvict := want
				if dLimit > 0 {
					if deficit := donor.claimed.Load() + want - dLimit; deficit > 0 {
						needEvict = deficit
					}
				}
				if donor.evictForBorrower(min(evictable, needEvict)) <= 0 {
					return false
				}
				continue
			}
		}

		if isDonor {
			if p.claimed.CompareAndSwap(cur, next) {
				haveLoan = 0
				nextUsed := p.used.Add(bytes)
				if nextUsed > p.peak.Load() {
					p.observePeak(nextUsed)
				}
				return true
			}
		} else if p.used.CompareAndSwap(cur, next) {
			loanedNow := haveLoan
			haveLoan = 0
			if next > p.peak.Load() {
				p.observePeak(next)
			}
			// Reconcile if a concurrent limit increase made the loan redundant
			// before ConfigureMergeLimit saw this reservation.
			if curLimit := p.limit.Load(); curLimit != limit && loanedNow > 0 {
				var maxLoan int64
				if curLimit > 0 && next > curLimit {
					maxLoan = next - curLimit
				}
				if excess := donor.loaned.Load() - maxLoan; excess > 0 {
					donor.repay(min(loanedNow, excess))
				}
			}
			return true
		}
	}
}

func (p *BytePool) tryBorrow(want int64) bool {
	if want <= 0 {
		return true
	}
	for {
		maxLoan := max(0, p.limit.Load()-p.floor.Load())
		l := p.loaned.Load()
		if want > maxLoan-l {
			return false
		}
		if p.loaned.CompareAndSwap(l, l+want) {
			break
		}
	}
	for {
		limit := p.limit.Load()
		c := p.claimed.Load()
		if limit > 0 && want > limit-c {
			p.loaned.Add(-want)
			return false
		}
		if p.claimed.CompareAndSwap(c, c+want) {
			return true
		}
	}
}

func (p *BytePool) repay(amount int64) {
	if amount <= 0 {
		return
	}
	for {
		cur := p.loaned.Load()
		if cur <= 0 {
			return
		}
		drop := min(amount, cur)
		if p.loaned.CompareAndSwap(cur, cur-drop) {
			prevClaimed := p.claimed.Add(-drop) + drop
			if donor := p.donor.Load(); donor != nil {
				limit := p.limit.Load()
				afterClaimed := max(int64(0), prevClaimed-drop)
				if limit > 0 && prevClaimed > limit {
					donor.repay(prevClaimed - max(limit, afterClaimed))
				}
			}
			return
		}
	}
}

// evictForBorrower invokes p's registered Evictor synchronously with zero locks
// held and records reclaimed bytes for observability.
func (p *BytePool) evictForBorrower(target int64) int64 {
	if target <= 0 {
		return 0
	}
	h := p.hooks.Load()
	if h == nil || h.evictor == nil {
		return 0
	}
	avail := p.Used() - p.Floor()
	if avail <= 0 {
		return 0
	}
	reclaimed := h.evictor.EvictBytes(min(target, avail))
	if reclaimed > 0 {
		p.evictedForQuery.Add(reclaimed)
	}
	return reclaimed
}

// Release returns bytes previously reserved on p.
func (p *BytePool) Release(bytes int64) {
	if p == nil || bytes <= 0 {
		return
	}
	if next := p.used.Add(-bytes); next < 0 || next+bytes > p.releaseLimit.Load() {
		p.releaseSlow(bytes, next)
	}
}

//go:noinline
func (p *BytePool) releaseSlow(bytes, next int64) {
	// Clamp defensive over-release back to zero.
	actual := bytes
	if next < 0 {
		fix := -next
		for {
			cur := p.used.Load()
			if cur >= 0 {
				break
			}
			step := min(fix, -cur)
			if p.used.CompareAndSwap(cur, cur+step) {
				fix -= step
				if fix <= 0 {
					break
				}
			}
		}
		actual = max(0, bytes+next)
	}
	if actual <= 0 {
		return
	}
	if p.borrower.Load() != nil {
		prevClaimed := p.claimed.Add(-actual) + actual
		if donor := p.donor.Load(); donor != nil {
			limit := p.limit.Load()
			afterClaimed := max(int64(0), prevClaimed-actual)
			if limit > 0 && prevClaimed > limit {
				donor.repay(prevClaimed - max(limit, afterClaimed))
			}
		}
	} else if donor := p.donor.Load(); donor != nil {
		limit := p.limit.Load()
		after := max(0, next)
		prev := after + actual
		var repay int64
		if limit > 0 && prev > limit {
			repay = prev - max(limit, after)
		}
		if loaned := donor.loaned.Load(); loaned > 0 {
			var maxLoan int64
			if limit > 0 && after > limit {
				maxLoan = after - limit
			}
			if excess := loaned - maxLoan; excess > repay {
				repay = excess
			}
		}
		if repay > 0 {
			donor.repay(repay)
		}
	}
	if h := p.hooks.Load(); h != nil && h.onRelease != nil && h.onReleaseBelowPct > 0 {
		limit := p.limit.Load()
		if limit <= 0 || max(0, next) <= pctOf(limit, h.onReleaseBelowPct) {
			h.onRelease()
		}
	}
}

//go:noinline
func (p *BytePool) observePeak(n int64) {
	for peak := p.peak.Load(); n > peak; peak = p.peak.Load() {
		if p.peak.CompareAndSwap(peak, n) {
			return
		}
	}
}

//go:noinline
func (p *BytePool) limitError(need int64) error {
	return &PoolLimitError{
		Pool:  p.Name(),
		Limit: p.ElasticLimit(),
		Used:  p.Used(),
		Need:  need,
	}
}

// RootPool anchors all server-wide memory pools to EffectiveLimit so ingest,
// background merges, L1 block caching, and query execution share a single
// host or cgroup memory ceiling.
type RootPool struct {
	EffectiveLimit int64
	Ingest         *BytePool // default 15% of EffectiveLimit
	Merge          *BytePool // default 20% of EffectiveLimit
	Cache          *BytePool // default 20% of EffectiveLimit, evictable down to 5% floor
	Query          *BytePool // default 45% of EffectiveLimit, elastic up to 60% via Cache

	cacheDisabled atomic.Bool
	pools         [4]BytePool
}

// NewRootPool constructs a RootPool partitioning effectiveLimit across Ingest
// (15%), Merge (20%, elastic up to 45% by borrowing idle Query headroom),
// Cache (20% with 5% floor), and Query (the remaining 45%, elastic up to 60%
// by reclaiming Cache bytes above Cache.Floor()).
// When effectiveLimit <= 0, all child pools track usage without enforcing caps.
func NewRootPool(effectiveLimit int64) *RootPool {
	if effectiveLimit < 0 {
		effectiveLimit = 0
	}
	var ingestLimit, mergeLimit, cacheLimit, cacheFloor, queryLimit, queryFloor int64
	if effectiveLimit > 0 {
		ingestLimit = pctOf(effectiveLimit, DefaultIngestPoolPct)
		mergeLimit = pctOf(effectiveLimit, DefaultMergePoolPct)
		cacheLimit = pctOf(effectiveLimit, DefaultCachePoolPct)
		cacheFloor = min(cacheLimit, pctOf(effectiveLimit, DefaultCacheFloorPct))
		queryLimit = effectiveLimit - ingestLimit - mergeLimit - cacheLimit
		mergeBorrow := pctOf(effectiveLimit, DefaultMergeElasticBorrowPct)
		queryFloor = max(int64(0), queryLimit-mergeBorrow)
	}

	r := &RootPool{EffectiveLimit: effectiveLimit}
	r.Ingest = &r.pools[0]
	r.Merge = &r.pools[1]
	r.Cache = &r.pools[2]
	r.Query = &r.pools[3]

	r.Cache.borrower.Store(r.Query)
	r.Query.donor.Store(r.Cache)
	r.Query.borrower.Store(r.Merge)
	r.Merge.donor.Store(r.Query)

	r.Ingest.init("ingest", ingestLimit, 0)
	r.Merge.init("merge", mergeLimit, 0)
	r.Cache.init("cache", cacheLimit, cacheFloor)
	r.Query.init("query", queryLimit, queryFloor)

	return r
}

// Pools returns the four child pools in canonical order: ingest, merge, cache, query.
func (r *RootPool) Pools() []*BytePool {
	if r == nil {
		return nil
	}
	return []*BytePool{r.Ingest, r.Merge, r.Cache, r.Query}
}

// Used returns the sum of bytes currently reserved across all child pools.
func (r *RootPool) Used() int64 {
	if r == nil {
		return 0
	}
	return r.Ingest.Used() + r.Merge.Used() + r.Cache.Used() + r.Query.Used()
}

// SoftLimit returns the sum of soft limits across all child pools.
func (r *RootPool) SoftLimit() int64 {
	if r == nil {
		return 0
	}
	return r.Ingest.SoftLimit() + r.Merge.SoftLimit() + r.Cache.SoftLimit() + r.Query.SoftLimit()
}

// Peak returns the sum of peak reserved bytes observed across all child pools.
func (r *RootPool) Peak() int64 {
	if r == nil {
		return 0
	}
	return r.Ingest.Peak() + r.Merge.Peak() + r.Cache.Peak() + r.Query.Peak()
}

// Rejections returns the total reservation rejections across all child pools.
func (r *RootPool) Rejections() int64 {
	if r == nil {
		return 0
	}
	return r.Ingest.Rejections() + r.Merge.Rejections() + r.Cache.Rejections() + r.Query.Rejections()
}

// ConfigureIngestLimit applies ingest.max_buffer_bytes to r.Ingest. When
// maxBufferBytes > 0, r.Ingest uses that explicit ceiling. When
// maxBufferBytes <= 0, r.Ingest reverts to its auto-sized 15% share of
// r.EffectiveLimit.
func (r *RootPool) ConfigureIngestLimit(maxBufferBytes int64) {
	if r == nil || r.Ingest == nil {
		return
	}
	if maxBufferBytes > 0 {
		r.Ingest.SetFixedLimit(maxBufferBytes)
		return
	}
	var autoLimit int64
	if r.EffectiveLimit > 0 {
		autoLimit = pctOf(r.EffectiveLimit, DefaultIngestPoolPct)
	}
	r.Ingest.SetLimit(autoLimit)
}

// ConfigureMergeLimit applies storage.merge_memory to r.Merge. When
// mergeMemory > 0, r.Merge uses that explicit ceiling, clamped to
// r.EffectiveLimit when r.EffectiveLimit > 0; clamped reports whether
// clamping occurred. When mergeMemory <= 0, r.Merge reverts to its
// auto-sized 20% share of r.EffectiveLimit.
func (r *RootPool) ConfigureMergeLimit(mergeMemory int64) (clamped bool) {
	if r == nil || r.Merge == nil {
		return false
	}
	var newLimit int64
	if mergeMemory > 0 {
		newLimit = mergeMemory
		if r.EffectiveLimit > 0 && newLimit > r.EffectiveLimit {
			newLimit = r.EffectiveLimit
			clamped = true
		}
		r.Merge.SetFixedLimit(newLimit)
	} else {
		if r.EffectiveLimit > 0 {
			newLimit = pctOf(r.EffectiveLimit, DefaultMergePoolPct)
		}
		r.Merge.SetLimit(newLimit)
	}
	// Release only repays bytes above the current base limit. Repay any loan
	// made redundant by raising the base while preserving loans backing excess
	// in-flight reservations after a shrink.
	if r.Query != nil {
		if loaned := r.Query.loaned.Load(); loaned > 0 {
			used := r.Merge.Used()
			var maxLoan int64
			if newLimit > 0 && used > newLimit {
				maxLoan = used - newLimit
			}
			if excess := loaned - maxLoan; excess > 0 {
				r.Query.repay(excess)
			}
		}
	}
	return clamped
}

// DisableCachePool releases the unused L1 block cache reservation in local
// storage mode when no L1 cache is attached and shifts that capacity to
// r.Query (from 45% to 65% of EffectiveLimit when Query uses its auto limit,
// preserving Ingest, Merge, and host headroom). It is a no-op if the cache
// pool already holds reservations or has an active Evictor.
func (r *RootPool) DisableCachePool() {
	if r == nil || r.Cache == nil || r.Query == nil {
		return
	}
	if r.Cache.Used() > 0 || r.Cache.Evictor() != nil {
		return
	}
	r.cacheDisabled.Store(true)
	r.Cache.SetFloor(0)
	r.Cache.SetLimit(0)
	if !r.Query.elasticOff.Load() && r.EffectiveLimit > 0 {
		ingestLimit := pctOf(r.EffectiveLimit, DefaultIngestPoolPct)
		mergeLimit := pctOf(r.EffectiveLimit, DefaultMergePoolPct)
		queryLimit := max(int64(0), r.EffectiveLimit-ingestLimit-mergeLimit)
		mergeBorrow := pctOf(r.EffectiveLimit, DefaultMergeElasticBorrowPct)
		r.Query.SetFloor(max(int64(0), queryLimit-mergeBorrow))
		r.Query.SetLimit(queryLimit)
	}
}

// CachePoolDisabled reports whether DisableCachePool has shifted the cache
// pool share to Query.
func (r *RootPool) CachePoolDisabled() bool {
	if r == nil {
		return false
	}
	return r.cacheDisabled.Load()
}

// ConfigureQueryLimit applies query.max_total_memory to r.Query. When
// maxTotalMemory > 0, r.Query uses an explicit fixed ceiling of maxTotalMemory
// bytes (no elastic borrowing past it). When maxTotalMemory <= 0, r.Query
// reverts to its auto-sized share of r.EffectiveLimit (65% when the cache pool
// is disabled, or 45% with elastic borrowing up to 60% from r.Cache).
func (r *RootPool) ConfigureQueryLimit(maxTotalMemory int64) {
	if r == nil || r.Query == nil {
		return
	}
	if maxTotalMemory > 0 {
		r.Query.SetFloor(maxTotalMemory)
		r.Query.SetFixedLimit(maxTotalMemory)
		return
	}
	var autoLimit, queryFloor int64
	if r.EffectiveLimit > 0 {
		ingestLimit := pctOf(r.EffectiveLimit, DefaultIngestPoolPct)
		mergeLimit := pctOf(r.EffectiveLimit, DefaultMergePoolPct)
		var cacheLimit int64
		if !r.cacheDisabled.Load() {
			cacheLimit = pctOf(r.EffectiveLimit, DefaultCachePoolPct)
		}
		autoLimit = max(int64(0), r.EffectiveLimit-ingestLimit-mergeLimit-cacheLimit)
		mergeBorrow := pctOf(r.EffectiveLimit, DefaultMergeElasticBorrowPct)
		queryFloor = max(int64(0), autoLimit-mergeBorrow)
	}
	r.Query.SetFloor(queryFloor)
	r.Query.SetLimit(autoLimit)
}

// EvictedForQueryBytes returns the cumulative bytes reclaimed from Cache via
// its Evictor to satisfy Query memory pressure.
func (r *RootPool) EvictedForQueryBytes() int64 {
	if r == nil || r.Cache == nil {
		return 0
	}
	return r.Cache.evictedForQuery.Load()
}
