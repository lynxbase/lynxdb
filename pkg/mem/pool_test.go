package mem

import (
	"context"
	"errors"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

type testCacheEvictor struct {
	pool   *BytePool
	pinned atomic.Int64
	calls  atomic.Int64
}

func (e *testCacheEvictor) EvictBytes(target int64) int64 {
	e.calls.Add(1)
	if target <= 0 {
		return 0
	}
	used := e.pool.Used()
	minKeep := max(e.pool.Floor(), e.pinned.Load())
	avail := used - minKeep
	if avail <= 0 {
		return 0
	}
	drop := min(target, avail)
	e.pool.Release(drop)
	return drop
}

func TestBytePoolCacheLineIsolation(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) == 8 {
		if got := unsafe.Sizeof(BytePool{}); got != 128 {
			t.Fatalf("sizeof(BytePool) = %d, want 128 (two 64B cache lines)", got)
		}
		if off := unsafe.Offsetof(BytePool{}.used); off != 64 {
			t.Fatalf("offsetof(BytePool.used) = %d, want 64", off)
		}
	}
}

func TestRootPoolRejectionsAndAggregates(t *testing.T) {
	root := NewRootPool(1000)
	if err := root.Ingest.Reserve(100); err != nil {
		t.Fatalf("Ingest.Reserve(100): %v", err)
	}
	if err := root.Ingest.Reserve(200); err == nil {
		t.Fatal("expected Ingest.Reserve(200) over 150B limit to fail")
	}
	if ok := root.Query.TryReserve(10_000); ok {
		t.Fatal("expected Query.TryReserve(10000) to fail")
	}
	if got := root.Ingest.Rejections(); got != 1 {
		t.Fatalf("Ingest.Rejections() = %d, want 1", got)
	}
	if got := root.Query.Rejections(); got != 1 {
		t.Fatalf("Query.Rejections() = %d, want 1", got)
	}
	if got := root.Rejections(); got != 2 {
		t.Fatalf("RootPool.Rejections() = %d, want 2", got)
	}
	if root.Peak() < 100 || root.SoftLimit() <= 0 {
		t.Fatalf("RootPool Peak=%d SoftLimit=%d", root.Peak(), root.SoftLimit())
	}
}

func TestRootPoolSumInvariant(t *testing.T) {
	for _, limit := range []int64{
		0,
		1,
		7,
		99,
		100,
		1001,
		(8 << 30) * 85 / 100,
		(128 << 30) * 85 / 100,
		1000000007,
		math.MaxInt64,
	} {
		root := NewRootPool(limit)
		sum := root.Ingest.Limit() + root.Merge.Limit() + root.Cache.Limit() + root.Query.Limit()
		if sum != limit {
			t.Fatalf("limit=%d: Ingest(%d)+Merge(%d)+Cache(%d)+Query(%d) = %d, want %d",
				limit, root.Ingest.Limit(), root.Merge.Limit(), root.Cache.Limit(), root.Query.Limit(), sum, limit)
		}
		if limit > 0 {
			wantElastic := root.Query.Limit() + (root.Cache.Limit() - root.Cache.Floor())
			if got := root.Query.ElasticLimit(); got != wantElastic {
				t.Fatalf("limit=%d: Query.ElasticLimit() = %d, want %d", limit, got, wantElastic)
			}
		}
	}
}

func TestBytePoolNilAndStandalone(t *testing.T) {
	var nilPool *BytePool
	if err := nilPool.Reserve(1 << 30); err != nil {
		t.Fatalf("nil Reserve: %v", err)
	}
	nilPool.Release(1 << 20)
	if nilPool.Used() != 0 || nilPool.Peak() != 0 || nilPool.Limit() != 0 || nilPool.Pressure() != PressureNone {
		t.Fatalf("unexpected non-zero nil pool state")
	}

	p := NewBytePool("ingest", 100<<20)
	if p.Name() != "ingest" || p.SoftLimit() != 75<<20 {
		t.Fatalf("Name=%q SoftLimit=%d", p.Name(), p.SoftLimit())
	}
	if err := p.Reserve(70 << 20); err != nil {
		t.Fatalf("Reserve 70 MiB: %v", err)
	}
	if got := p.Pressure(); got != PressureNone {
		t.Fatalf("Pressure at 70 MiB = %s, want none", got)
	}
	if err := p.Reserve(10 << 20); err != nil {
		t.Fatalf("Reserve +10 MiB: %v", err)
	}
	if got := p.Pressure(); got != PressureSoft {
		t.Fatalf("Pressure at 80 MiB = %s, want soft", got)
	}
	if err := p.Reserve(25 << 20); err == nil {
		t.Fatal("expected PoolLimitError above 100 MiB")
	} else {
		var ple *PoolLimitError
		if !errors.As(err, &ple) || ple.Pool != "ingest" || ple.Limit != 100<<20 {
			t.Fatalf("unexpected error: %T %v", err, err)
		}
	}
	if got := p.Used(); got != 80<<20 {
		t.Fatalf("Used after failed Reserve = %d, want %d", got, int64(80<<20))
	}
	p.Release(80 << 20)
	if p.Used() != 0 || p.Peak() != 80<<20 {
		t.Fatalf("after Release Used=%d Peak=%d", p.Used(), p.Peak())
	}
}

func TestElasticEvictionHandshakeAndFloor(t *testing.T) {
	const total = 100 << 20 // 100 MiB
	root := NewRootPool(total)
	// Ingest=15 MiB, Merge=20 MiB, Cache=20 MiB (floor=5 MiB), Query=45 MiB (elastic=60 MiB).

	ev := &testCacheEvictor{pool: root.Cache}
	root.Cache.SetEvictor(ev)
	if root.Cache.Evictor() != ev {
		t.Fatal("Evictor() did not return registered evictor")
	}

	// Fill Cache to 18 MiB.
	if err := root.Cache.Reserve(18 << 20); err != nil {
		t.Fatalf("Cache.Reserve 18 MiB: %v", err)
	}

	// Reserve 30 MiB in Query (< 33.75 MiB SoftLimit): zero evictions.
	if err := root.Query.Reserve(30 << 20); err != nil {
		t.Fatalf("Query.Reserve 30 MiB: %v", err)
	}
	if ev.calls.Load() != 0 || root.EvictedForQueryBytes() != 0 {
		t.Fatalf("unexpected eviction below SoftLimit: calls=%d bytes=%d", ev.calls.Load(), root.EvictedForQueryBytes())
	}

	// Cross SoftLimit (30 + 6 = 36 MiB > 33.75 MiB): proactively evicts 6 MiB from Cache (18 -> 12 MiB).
	if err := root.Query.Reserve(6 << 20); err != nil {
		t.Fatalf("Query.Reserve +6 MiB: %v", err)
	}
	if got, want := root.Cache.Used(), int64(12<<20); got != want {
		t.Fatalf("Cache.Used after soft-bound eviction = %d, want %d", got, want)
	}
	if got, want := root.EvictedForQueryBytes(), int64(6<<20); got != want {
		t.Fatalf("EvictedForQueryBytes = %d, want %d", got, want)
	}

	// Grow Query into elastic zone: 36 + 20 = 56 MiB (borrows 11 MiB above 45 MiB).
	// Cache holds 12 MiB (8 MiB free, 3 MiB deficit), so only 3 MiB more must be evicted (12 -> 9 MiB).
	if err := root.Query.Reserve(20 << 20); err != nil {
		t.Fatalf("Query.Reserve +20 MiB elastic: %v", err)
	}
	if got, want := root.Query.Used(), int64(56<<20); got != want {
		t.Fatalf("Query.Used = %d, want %d", got, want)
	}
	if got, want := root.Cache.Used(), int64(9<<20); got != want {
		t.Fatalf("Cache.Used = %d, want %d (warm blocks above deficit preserved)", got, want)
	}
	if got, want := root.EvictedForQueryBytes(), int64(9<<20); got != want {
		t.Fatalf("EvictedForQueryBytes = %d, want %d", got, want)
	}

	// While Query holds 56 MiB (11 MiB loan), Cache cannot expand past 20 - 11 = 9 MiB.
	if root.Cache.TryReserve(1 << 20) {
		t.Fatal("Cache grew into bytes currently loaned to Query")
	}

	// Grow Query to full 60 MiB ElasticLimit: evicts remaining 4 MiB down to 5 MiB floor.
	if err := root.Query.Reserve(4 << 20); err != nil {
		t.Fatalf("Query.Reserve to 60 MiB ElasticLimit: %v", err)
	}
	if got, want := root.Cache.Used(), root.Cache.Floor(); got != want {
		t.Fatalf("Cache.Used at max elastic = %d, want floor %d", got, want)
	}
	if got := root.Query.Pressure(); got != PressureHard {
		t.Fatalf("Query.Pressure at 60 MiB = %s, want hard", got)
	}

	// Exceeding 60 MiB fails without evicting Cache below its 5 MiB floor.
	if err := root.Query.Reserve(1 << 20); err == nil {
		t.Fatal("expected failure above 60 MiB ElasticLimit")
	}
	if got, want := root.Cache.Used(), root.Cache.Floor(); got != want {
		t.Fatalf("Cache evicted below floor: %d < %d", got, want)
	}

	// Release all Query memory: Cache can fill back up to 20 MiB.
	root.Query.Release(60 << 20)
	if root.Query.Used() != 0 {
		t.Fatalf("Query.Used = %d, want 0", root.Query.Used())
	}
	if err := root.Cache.Reserve(15 << 20); err != nil {
		t.Fatalf("Cache could not refill to 20 MiB after Query release: %v", err)
	}
}

func TestRootPoolConcurrent64GoroutinesWithEvictor(t *testing.T) {
	const total = 128 << 20
	root := NewRootPool(total)

	// Thread-safe concurrent evictor respecting Cache.Floor().
	var evictMu sync.Mutex
	root.Cache.SetEvictor(EvictorFunc(func(target int64) int64 {
		evictMu.Lock()
		defer evictMu.Unlock()
		avail := root.Cache.Used() - root.Cache.Floor()
		if avail <= 0 {
			return 0
		}
		drop := min(target, avail)
		root.Cache.Release(drop)
		return drop
	}))

	const workers = 64
	const iters = 300
	var wg sync.WaitGroup
	stopObserver := make(chan struct{})
	var violation atomic.Pointer[string]

	// Continuous invariant observer sampling live atomics concurrently.
	obsDone := make(chan struct{})
	go func() {
		defer close(obsDone)
		maxCachePlusQuery := root.Cache.Limit() + root.Query.Limit()
		maxElastic := root.Query.ElasticLimit()
		for {
			select {
			case <-stopObserver:
				return
			default:
				qUsed := root.Query.Used()
				cUsed := root.Cache.Used()
				iUsed := root.Ingest.Used()
				mUsed := root.Merge.Used()
				if qUsed < 0 || cUsed < 0 || iUsed < 0 || mUsed < 0 {
					msg := "negative pool usage observed"
					violation.CompareAndSwap(nil, &msg)
					return
				}
				if qUsed > maxElastic {
					msg := "Query.Used exceeded Query.ElasticLimit"
					violation.CompareAndSwap(nil, &msg)
					return
				}
				if cUsed > root.Cache.Limit() || iUsed > root.Ingest.Limit() || mUsed > root.Merge.Limit() {
					msg := "child pool exceeded its limit"
					violation.CompareAndSwap(nil, &msg)
					return
				}
				if cUsed+qUsed > maxCachePlusQuery {
					msg := "Cache.Used + Query.Used exceeded combined budget"
					violation.CompareAndSwap(nil, &msg)
					return
				}
				if iUsed+mUsed+cUsed+qUsed > root.EffectiveLimit {
					msg := "RootPool.Used exceeded EffectiveLimit"
					violation.CompareAndSwap(nil, &msg)
					return
				}
			}
		}
	}()

	for g := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				chunk := int64(((id+i)%8)+1) << 19 // 512 KiB .. 4 MiB
				switch (id + i) % 4 {
				case 0, 1: // Heavy query pressure driving elastic eviction
					if root.Query.TryReserve(chunk) {
						root.Query.Release(chunk)
					}
				case 2: // Concurrent L1 cache fills (only released if not evicted)
					evictMu.Lock()
					ok := root.Cache.TryReserve(chunk)
					evictMu.Unlock()
					if ok && i%3 == 0 {
						evictMu.Lock()
						if avail := root.Cache.Used() - root.Cache.Floor(); avail > 0 {
							root.Cache.Release(min(chunk, avail))
						}
						evictMu.Unlock()
					}
				case 3: // Concurrent ingest & merge reservations
					p := root.Ingest
					if i&1 == 1 {
						p = root.Merge
					}
					if p.TryReserve(chunk) {
						p.Release(chunk)
					}
				}
			}
		}(g)
	}

	wg.Wait()
	close(stopObserver)
	<-obsDone

	if msg := violation.Load(); msg != nil {
		t.Fatalf("concurrent invariant violated: %s", *msg)
	}
	// Drain remaining cache bytes and verify all four pools settle strictly to 0.
	root.Cache.Release(root.Cache.Used())
	for _, p := range root.Pools() {
		if p.Used() != 0 {
			t.Fatalf("pool %s leaked %d bytes after drain", p.Name(), p.Used())
		}
	}
}

func TestBytePoolReleaseBelowHook(t *testing.T) {
	p := NewBytePool("query", 1000)
	var calls atomic.Int32
	p.SetOnReleaseBelow(85, func() { calls.Add(1) })

	// Releases strictly below 85% stay on fast path and do not fire the hook.
	if err := p.Reserve(700); err != nil {
		t.Fatal(err)
	}
	p.Release(200) // 700 -> 500
	if got := calls.Load(); got != 0 {
		t.Fatalf("calls below threshold = %d, want 0", got)
	}

	// Cross above 85% (920), partial release staying above 85% (880) does not fire.
	if err := p.Reserve(420); err != nil {
		t.Fatal(err)
	}
	p.Release(40) // 920 -> 880
	if got := calls.Load(); got != 0 {
		t.Fatalf("calls while still above 85%% = %d, want 0", got)
	}

	// Release dropping to 850 (<= 85%) fires immediately.
	p.Release(30) // 880 -> 850
	if got := calls.Load(); got != 1 {
		t.Fatalf("calls after crossing <= 85%% = %d, want 1", got)
	}

	// Clearing the hook suppresses subsequent notifications.
	p.SetOnReleaseBelow(0, nil)
	if err := p.Reserve(100); err != nil {
		t.Fatal(err)
	}
	p.Release(200)
	if got := calls.Load(); got != 1 {
		t.Fatalf("calls after clear = %d, want 1", got)
	}
}

func TestQueryPool32ConcurrentBudgets(t *testing.T) {
	const total = 100 << 20 // 100 MiB: Query base 45 MiB, Cache 20 MiB (floor 5 MiB), Query elastic 60 MiB.
	root := NewRootPool(total)

	var evictMu sync.Mutex
	var evictCalls atomic.Int64
	root.Cache.SetEvictor(EvictorFunc(func(target int64) int64 {
		evictCalls.Add(1)
		evictMu.Lock()
		defer evictMu.Unlock()
		avail := root.Cache.Used() - root.Cache.Floor()
		if avail <= 0 {
			return 0
		}
		drop := min(target, avail)
		root.Cache.Release(drop)
		return drop
	}))

	// 1. Dynamic SoftLimit shrinks as activeSpillable rises.
	qElastic := root.Query.ElasticLimit() // 60 MiB (45 MiB base + 15 MiB evictable cache)
	b0 := NewBudgetWithPool(36<<20, root.Query, nil)
	b0.RegisterSpillable()
	b0.RegisterSpillable() // nested registration on same Budget counts once
	if got := root.Query.ActiveSpillable(); got != 1 {
		t.Fatalf("ActiveSpillable after nested register = %d, want 1", got)
	}
	want1 := min(pctOf(36<<20, 80), pctOf(qElastic, 75))
	if got := b0.SoftLimit(); got != want1 {
		t.Fatalf("SoftLimit(active=1) = %d, want %d", got, want1)
	}

	extra := make([]*Budget, 3)
	for i := range extra {
		extra[i] = NewBudgetWithPool(36<<20, root.Query, nil)
		extra[i].RegisterSpillable()
	}
	want4 := min(pctOf(36<<20, 80), pctOf(qElastic, 75)/4)
	if got := b0.SoftLimit(); got != want4 {
		t.Fatalf("SoftLimit(active=4) = %d, want %d", got, want4)
	}
	for _, eb := range extra {
		eb.Close()
	}
	b0.UnregisterSpillable()
	if !b0.Spillable() || root.Query.ActiveSpillable() != 1 {
		t.Fatalf("still nested: spillable=%v active=%d", b0.Spillable(), root.Query.ActiveSpillable())
	}
	b0.Close()
	b0.Close() // idempotent
	if b0.Spillable() || root.Query.ActiveSpillable() != 0 {
		t.Fatalf("after Close: spillable=%v active=%d", b0.Spillable(), root.Query.ActiveSpillable())
	}

	// 2. CachePool.EvictBytes triggers proactively before ShouldSpill/LimitError.
	if err := root.Cache.Reserve(18 << 20); err != nil {
		t.Fatal(err)
	}
	evictBudget := NewBudgetWithPool(60<<20, root.Query, nil)
	evictBudget.RegisterSpillable()
	// 34 MiB > QueryPool.SoftLimit() (33.75 MiB) triggers proactive cache eviction;
	// adding 12 MiB reaches 46 MiB > 75% of ElasticLimit (45 MiB) to enter PressureSoft.
	if err := evictBudget.Reserve(34<<20, "stats"); err != nil {
		t.Fatalf("Reserve 34 MiB: %v", err)
	}
	if evictCalls.Load() == 0 || root.EvictedForQueryBytes() == 0 {
		t.Fatalf("expected CachePool.EvictBytes before LimitError: calls=%d bytes=%d", evictCalls.Load(), root.EvictedForQueryBytes())
	}
	if err := evictBudget.Reserve(12<<20, "stats"); err != nil {
		t.Fatalf("Reserve +12 MiB: %v", err)
	}
	if !evictBudget.ShouldSpill() || evictBudget.Pressure() != PressureSoft {
		t.Fatalf("expected ShouldSpill=true Pressure=soft at 46 MiB, got spill=%v pressure=%s", evictBudget.ShouldSpill(), evictBudget.Pressure())
	}
	evictBudget.AddSpilled(2 << 20)
	if got := evictBudget.SpilledBytes(); got != 2<<20 {
		t.Fatalf("SpilledBytes = %d, want %d", got, int64(2<<20))
	}
	evictBudget.Release(46 << 20)
	evictBudget.Close()

	// 3. LimitError distinguishes per-query vs total pool limits.
	perQuery := NewBudgetWithPool(1<<20, root.Query, nil)
	if err := perQuery.Reserve(2<<20, "sort"); err == nil {
		t.Fatal("expected per-query LimitError")
	} else {
		var le *LimitError
		if !errors.As(err, &le) || le.Total || !strings.Contains(le.Error(), "query.max_memory") {
			t.Fatalf("per-query err = %+v, want query.max_memory", err)
		}
	}
	holder := NewBudgetWithPool(60<<20, root.Query, nil)
	if err := holder.Reserve(55<<20, "stats"); err != nil {
		t.Fatalf("holder Reserve 55 MiB: %v", err)
	}
	victimCtx, victimCancel := context.WithCancel(context.Background())
	victim := NewBudgetWithPool(30<<20, root.Query, victimCancel)
	if err := victim.Reserve(10<<20, "join"); err == nil {
		t.Fatal("expected total query pool LimitError")
	} else {
		var le *LimitError
		if !errors.As(err, &le) || !le.Total || !strings.Contains(le.Error(), "query.max_total_memory") || !strings.Contains(le.Error(), "join") {
			t.Fatalf("total pool err = %+v (%v), want query.max_total_memory in join", le, err)
		}
		if victimCtx.Err() == nil {
			t.Fatal("expected victim context canceled on total pool exhaustion")
		}
		if victim.Pressure() != PressureHard {
			t.Fatalf("victim Pressure = %s, want hard", victim.Pressure())
		}
	}
	holder.Release(55 << 20)
	if root.Query.Used() != 0 {
		t.Fatalf("QueryPool.Used after holder release = %d, want 0", root.Query.Used())
	}

	// 4. 32 concurrent Budgets sharing QueryPool under live invariant observer.
	const numBudgets = 32
	stopObs := make(chan struct{})
	obsDone := make(chan struct{})
	var violation atomic.Pointer[string]
	go func() {
		defer close(obsDone)
		elastic := root.Query.ElasticLimit()
		floor := root.Cache.Floor()
		for {
			select {
			case <-stopObs:
				return
			default:
				if used := root.Query.Used(); used < 0 || used > elastic {
					msg := "QueryPool.Used out of [0, ElasticLimit]"
					violation.CompareAndSwap(nil, &msg)
					return
				}
				if cUsed := root.Cache.Used(); cUsed < 0 || (cUsed > 0 && cUsed < floor) {
					msg := "CachePool evicted below floor"
					violation.CompareAndSwap(nil, &msg)
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	var sawShrunkSoft atomic.Bool
	for i := range numBudgets {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			b := NewBudgetWithPool(36<<20, root.Query, cancel)
			b.RegisterSpillable()
			defer b.Close()

			acct := NewAccount(b, "stats")
			defer acct.ReleaseAll()

			if b.SoftLimit() < pctOf(qElastic, 75) {
				sawShrunkSoft.Store(true)
			}
			for step := range 40 {
				if ctx.Err() != nil {
					return
				}
				if err := acct.ReserveNow(256 << 10); err != nil {
					return
				}
				if b.ShouldSpill() && step%2 == 0 {
					acct.Release(128 << 10)
				}
				if id%5 == 0 && step == 15 {
					cancel()
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(stopObs)
	<-obsDone

	if msg := violation.Load(); msg != nil {
		t.Fatalf("invariant violation: %s", *msg)
	}
	if !sawShrunkSoft.Load() {
		t.Fatal("expected SoftLimit to shrink under 32 concurrent spillable budgets")
	}
	if got := root.Query.Used(); got != 0 {
		t.Fatalf("QueryPool.Used after 32 budgets drained = %d, want 0", got)
	}
	if got := root.Query.ActiveSpillable(); got != 0 {
		t.Fatalf("QueryPool.ActiveSpillable after drain = %d, want 0", got)
	}
}

func TestRootPoolConfigureIngestLimit(t *testing.T) {
	root := NewRootPool(100 << 20) // Ingest auto = 15 MiB
	if got := root.Ingest.Limit(); got != 15<<20 {
		t.Fatalf("auto Ingest.Limit = %d, want 15 MiB", got)
	}
	root.ConfigureIngestLimit(32 << 20)
	if got := root.Ingest.Limit(); got != 32<<20 {
		t.Fatalf("configured Ingest.Limit = %d, want 32 MiB", got)
	}
	root.ConfigureIngestLimit(0)
	if got := root.Ingest.Limit(); got != 15<<20 {
		t.Fatalf("restored auto Ingest.Limit = %d, want 15 MiB", got)
	}
}

func TestRootPoolConfigureMergeLimit(t *testing.T) {
	root := NewRootPool(100 << 20)
	if got := root.Merge.Limit(); got != 20<<20 {
		t.Fatalf("auto Merge.Limit = %d, want 20 MiB", got)
	}
	if clamped := root.ConfigureMergeLimit(32 << 20); clamped {
		t.Fatal("expected 32 MiB within 100 MiB effective limit not to clamp")
	}
	if got := root.Merge.Limit(); got != 32<<20 {
		t.Fatalf("configured Merge.Limit = %d, want 32 MiB", got)
	}
	if clamped := root.ConfigureMergeLimit(200 << 20); !clamped {
		t.Fatal("expected 200 MiB above 100 MiB effective limit to clamp")
	}
	if got := root.Merge.Limit(); got != 100<<20 {
		t.Fatalf("clamped Merge.Limit = %d, want 100 MiB", got)
	}
	if clamped := root.ConfigureMergeLimit(0); clamped {
		t.Fatal("expected auto restore not to clamp")
	}
	if got := root.Merge.Limit(); got != 20<<20 {
		t.Fatalf("restored auto Merge.Limit = %d, want 20 MiB", got)
	}
}

func TestRootPoolConfigureQueryLimitAndAutoMaxMemory(t *testing.T) {
	root := NewRootPool(100 << 20) // Query auto = 45 MiB, elastic = 60 MiB
	if got := root.Query.ElasticLimit(); got != 60<<20 {
		t.Fatalf("auto ElasticLimit = %d, want 60 MiB", got)
	}

	// Explicit query.max_total_memory fixes ElasticLimit == Limit (no elastic borrow past cap).
	root.ConfigureQueryLimit(10 << 20)
	if got := root.Query.Limit(); got != 10<<20 {
		t.Fatalf("fixed Limit = %d, want 10 MiB", got)
	}
	if got := root.Query.ElasticLimit(); got != 10<<20 {
		t.Fatalf("fixed ElasticLimit = %d, want 10 MiB", got)
	}
	if err := root.Query.Reserve(11 << 20); err == nil {
		t.Fatal("expected Reserve above fixed query.max_total_memory to fail")
	}

	// Lowering limit while reservations are active must not underflow Cache.loaned/claimed on release.
	if err := root.Query.Reserve(8 << 20); err != nil {
		t.Fatal(err)
	}
	root.ConfigureQueryLimit(2 << 20)
	root.Query.Release(8 << 20)
	if root.Query.Used() != 0 || root.Cache.loaned.Load() != 0 || root.Cache.claimed.Load() != 0 {
		t.Fatalf("unexpected pool state after shrink+release: qUsed=%d loaned=%d claimed=%d",
			root.Query.Used(), root.Cache.loaned.Load(), root.Cache.claimed.Load())
	}

	// Resetting to 0 restores auto 45% + elastic 60%.
	root.ConfigureQueryLimit(0)
	if root.Query.Limit() != 45<<20 || root.Query.ElasticLimit() != 60<<20 {
		t.Fatalf("restored auto limit=%d elastic=%d, want 45MiB/60MiB", root.Query.Limit(), root.Query.ElasticLimit())
	}

	// AutoQueryMaxMemory scales on small hosts and caps at 32 GiB on large hosts.
	if got := AutoQueryMaxMemory(0); got != 0 {
		t.Fatalf("AutoQueryMaxMemory(0) = %d, want 0", got)
	}
	smallPool := pctOf(pctOf(8<<30, 85), DefaultQueryPoolPct) // ~3.06 GiB
	if got, want := AutoQueryMaxMemory(smallPool), pctOf(smallPool, 80); got != want || got >= 32<<30 {
		t.Fatalf("8 GiB host AutoQueryMaxMemory = %d, want %d (< 32 GiB)", got, want)
	}
	largePool := pctOf(pctOf(128<<30, 85), DefaultQueryPoolPct) // ~48.96 GiB
	if got := AutoQueryMaxMemory(largePool); got != DefaultAutoMaxQueryMemory {
		t.Fatalf("128 GiB host AutoQueryMaxMemory = %d, want 32 GiB", got)
	}
}

func TestRootPoolDisableCachePool(t *testing.T) {
	const eff = 100 << 20
	root := NewRootPool(eff)
	if root.CachePoolDisabled() {
		t.Fatal("expected CachePoolDisabled=false initially")
	}
	if got, want := root.Query.Limit(), int64(45<<20); got != want {
		t.Fatalf("initial Query.Limit = %d, want %d", got, want)
	}
	if got, want := root.Query.ElasticLimit(), int64(60<<20); got != want {
		t.Fatalf("initial Query.ElasticLimit = %d, want %d", got, want)
	}

	// Disabling cache in local mode shifts its 20% share into Query (45% -> 65%).
	root.DisableCachePool()
	if !root.CachePoolDisabled() {
		t.Fatal("expected CachePoolDisabled=true")
	}
	if root.Cache.Limit() != 0 || root.Cache.Floor() != 0 {
		t.Fatalf("Cache after disable: limit=%d floor=%d, want 0, 0", root.Cache.Limit(), root.Cache.Floor())
	}
	if got, want := root.Query.Limit(), int64(65<<20); got != want {
		t.Fatalf("local-mode Query.Limit = %d, want %d", got, want)
	}
	if got, want := root.Query.ElasticLimit(), int64(65<<20); got != want {
		t.Fatalf("local-mode Query.ElasticLimit = %d, want %d", got, want)
	}
	if got, want := root.Ingest.Limit()+root.Merge.Limit()+root.Query.Limit(), int64(eff); got != want {
		t.Fatalf("pool sum = %d, want %d", got, want)
	}

	// Explicit query.max_total_memory overrides and reverts cleanly to 65%.
	root.ConfigureQueryLimit(30 << 20)
	if got := root.Query.ElasticLimit(); got != 30<<20 {
		t.Fatalf("explicit Query.ElasticLimit = %d, want 30 MiB", got)
	}
	root.ConfigureQueryLimit(0)
	if got := root.Query.Limit(); got != 65<<20 {
		t.Fatalf("reverted local-mode Query.Limit = %d, want 65 MiB", got)
	}

	// Verify 32 concurrent spillable queries divide 75% of 65% fairly within cap.
	b := NewBudgetWithPool(AutoQueryMaxMemory(root.Query.ElasticLimit()), root.Query, nil)
	b.RegisterSpillable()
	defer b.Close()
	for range 31 {
		root.Query.AddActiveSpillable(1)
	}
	defer root.Query.AddActiveSpillable(-31)
	if got, want := b.SoftLimit(), pctOf(65<<20, 75)/32; got != want {
		t.Fatalf("32-query SoftLimit = %d, want %d", got, want)
	}
	if 32*b.SoftLimit() > root.Query.Limit() {
		t.Fatalf("32 * SoftLimit (%d) exceeds Query.Limit (%d)", 32*b.SoftLimit(), root.Query.Limit())
	}

	// Guard: DisableCachePool is a no-op if Cache already has reservations or an Evictor.
	active := NewRootPool(eff)
	if err := active.Cache.Reserve(1 << 20); err != nil {
		t.Fatal(err)
	}
	active.DisableCachePool()
	if active.CachePoolDisabled() || active.Query.Limit() != 45<<20 {
		t.Fatalf("DisableCachePool must not fire while Cache.Used > 0")
	}
	active.Cache.Release(1 << 20)
	active.Cache.SetEvictor(EvictorFunc(func(int64) int64 { return 0 }))
	active.DisableCachePool()
	if active.CachePoolDisabled() || active.Query.Limit() != 45<<20 {
		t.Fatalf("DisableCachePool must not fire while Cache has an Evictor")
	}
}

func BenchmarkBytePoolReserveRelease(b *testing.B) {
	root := NewRootPool(64 << 30)
	q := root.Query
	b.ReportAllocs()
	for b.Loop() {
		_ = q.Reserve(64 << 10)
		q.Release(64 << 10)
	}
}

func TestMergePoolElasticBorrowingAndQueryContention(t *testing.T) {
	const total = 100 << 20 // 100 MiB
	root := NewRootPool(total)
	// Base: Ingest=15, Merge=20, Cache=20 (floor=5), Query=45 (floor=20).
	// Elastic: Merge=45 (20 base + 25 idle Query), Query=60 (45 base + 15 evictable Cache).
	if got, want := root.Merge.Limit(), int64(20<<20); got != want {
		t.Fatalf("Merge.Limit = %d, want %d", got, want)
	}
	if got, want := root.Merge.ElasticLimit(), int64(45<<20); got != want {
		t.Fatalf("Merge.ElasticLimit = %d, want %d", got, want)
	}

	ev := &testCacheEvictor{pool: root.Cache}
	root.Cache.SetEvictor(ev)
	if err := root.Cache.Reserve(20 << 20); err != nil {
		t.Fatalf("Cache.Reserve: %v", err)
	}

	// Idle Query lets Merge borrow up to 45 MiB without touching Cache.
	if err := root.Merge.Reserve(45 << 20); err != nil {
		t.Fatalf("Merge.Reserve 45 MiB elastic: %v", err)
	}
	if root.EvictedForQueryBytes() != 0 {
		t.Fatalf("Merge borrow must not evict Cache, evicted=%d", root.EvictedForQueryBytes())
	}
	if root.Merge.TryReserve(1 << 20) {
		t.Fatal("Merge exceeded ElasticLimit (45 MiB)")
	}

	// While Merge holds 45 MiB (25 MiB borrowed from Query), Query still has its
	// 20 MiB guaranteed floor + 15 MiB evictable Cache = 35 MiB available.
	if err := root.Query.Reserve(35 << 20); err != nil {
		t.Fatalf("Query.Reserve 35 MiB under full Merge elastic borrow: %v", err)
	}
	if got := root.Used(); got > total {
		t.Fatalf("RootPool.Used = %d > EffectiveLimit = %d", got, total)
	}
	if root.Query.TryReserve(1 << 20) {
		t.Fatal("Query exceeded remaining RootPool headroom")
	}

	// Release Merge BEFORE Query: Query's Cache loan (15 MiB) must be repaid
	// automatically as Merge repays Query and claimed drops back <= Query.Limit.
	root.Merge.Release(45 << 20)
	if got := root.Query.loaned.Load(); got != 0 {
		t.Fatalf("Query.loaned after Merge release = %d, want 0", got)
	}
	if got := root.Cache.loaned.Load(); got != 0 {
		t.Fatalf("Cache.loaned after Merge release (Query.Used=35 <= 45) = %d, want 0", got)
	}
	root.Query.Release(35 << 20)
	if root.Query.claimed.Load() != 0 || root.Cache.loaned.Load() != 0 {
		t.Fatalf("leaked claims: query.claimed=%d cache.loaned=%d", root.Query.claimed.Load(), root.Cache.loaned.Load())
	}

	// Reverse order: Query releases BEFORE Merge while both hold elastic loans.
	if err := root.Merge.Reserve(30 << 20); err != nil { // 10 MiB loan from Query
		t.Fatalf("Merge.Reserve 30 MiB: %v", err)
	}
	if err := root.Query.Reserve(40 << 20); err != nil { // claimed=50 -> 5 MiB loan from Cache
		t.Fatalf("Query.Reserve 40 MiB: %v", err)
	}
	root.Query.Release(40 << 20)
	if got := root.Cache.loaned.Load(); got != 0 {
		t.Fatalf("Cache.loaned after Query release = %d, want 0", got)
	}
	root.Merge.Release(30 << 20)
	if root.Query.claimed.Load() != 0 || root.Query.loaned.Load() != 0 || root.Cache.loaned.Load() != 0 {
		t.Fatalf("leaked claims: query.claimed=%d query.loaned=%d cache.loaned=%d",
			root.Query.claimed.Load(), root.Query.loaned.Load(), root.Cache.loaned.Load())
	}

	// Explicit ConfigureMergeLimit disables elastic borrowing; 0 restores it.
	root.ConfigureMergeLimit(20 << 20)
	if got := root.Merge.ElasticLimit(); got != 20<<20 {
		t.Fatalf("fixed Merge.ElasticLimit = %d, want 20 MiB", got)
	}
	if root.Merge.TryReserve(21 << 20) {
		t.Fatal("fixed MergePool borrowed past explicit limit")
	}
	root.ConfigureMergeLimit(0)
	if got := root.Merge.ElasticLimit(); got != 45<<20 {
		t.Fatalf("restored Merge.ElasticLimit = %d, want 45 MiB", got)
	}

	// Explicit ConfigureQueryLimit protects capped Query from Merge borrowing.
	root.ConfigureQueryLimit(15 << 20)
	if got := root.Merge.ElasticLimit(); got != 20<<20 {
		t.Fatalf("Merge.ElasticLimit with fixed Query = %d, want 20 MiB", got)
	}
	root.ConfigureQueryLimit(0)
	if got := root.Merge.ElasticLimit(); got != 45<<20 {
		t.Fatalf("Merge.ElasticLimit after Query auto restore = %d, want 45 MiB", got)
	}

	// Local mode (DisableCachePool): Query grows to 65 MiB (floor 40 MiB),
	// Merge keeps 45 MiB elastic limit consistently.
	root.Cache.Release(root.Cache.Used())
	root.Cache.SetEvictor(nil)
	root.DisableCachePool()
	if got, want := root.Query.Limit(), int64(65<<20); got != want {
		t.Fatalf("local Query.Limit = %d, want %d", got, want)
	}
	if got, want := root.Merge.ElasticLimit(), int64(45<<20); got != want {
		t.Fatalf("local Merge.ElasticLimit = %d, want %d", got, want)
	}
}

func TestRootPoolConcurrentMergeQueryCacheIngest64Goroutines(t *testing.T) {
	const total = 128 << 20
	root := NewRootPool(total)

	var evictMu sync.Mutex
	root.Cache.SetEvictor(EvictorFunc(func(target int64) int64 {
		evictMu.Lock()
		defer evictMu.Unlock()
		avail := root.Cache.Used() - root.Cache.Floor()
		if avail <= 0 {
			return 0
		}
		drop := min(target, avail)
		root.Cache.Release(drop)
		return drop
	}))

	var wg sync.WaitGroup
	var violation atomic.Pointer[string]
	setViolation := func(msg string) {
		violation.CompareAndSwap(nil, &msg)
	}

	const goroutines = 64
	const iters = 400
	for g := range goroutines {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			chunk := int64(((id % 7) + 1) << 19) // 512 KiB .. 3.5 MiB
			switch id % 4 {
			case 0: // Merge (elastic borrower from Query)
				for range iters {
					if root.Merge.TryReserve(chunk) {
						if root.Merge.Used() > root.Merge.ElasticLimit() {
							setViolation("Merge.Used exceeded Merge.ElasticLimit")
						}
						if root.Used() > total {
							setViolation("RootPool.Used exceeded EffectiveLimit during Merge")
						}
						runtime.Gosched()
						root.Merge.Release(chunk)
					}
				}
			case 1: // Query (elastic borrower from Cache AND donor to Merge)
				for range iters {
					if root.Query.TryReserve(chunk) {
						if root.Query.Used() > root.Query.ElasticLimit() {
							setViolation("Query.Used exceeded Query.ElasticLimit")
						}
						if root.Used() > total {
							setViolation("RootPool.Used exceeded EffectiveLimit during Query")
						}
						runtime.Gosched()
						root.Query.Release(chunk)
					}
				}
			case 2: // Cache (donor to Query with Evictor)
				for range iters {
					evictMu.Lock()
					ok := root.Cache.TryReserve(chunk)
					evictMu.Unlock()
					if ok {
						if root.Cache.Used() > root.Cache.Limit() {
							setViolation("Cache.Used exceeded Cache.Limit")
						}
						runtime.Gosched()
						evictMu.Lock()
						if u := root.Cache.Used(); u > 0 {
							root.Cache.Release(min(chunk, u))
						}
						evictMu.Unlock()
					}
				}
			case 3: // Ingest
				for range iters {
					if root.Ingest.TryReserve(chunk) {
						if root.Used() > total {
							setViolation("RootPool.Used exceeded EffectiveLimit during Ingest")
						}
						runtime.Gosched()
						root.Ingest.Release(chunk)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	if v := violation.Load(); v != nil {
		t.Fatalf("invariant violation: %s", *v)
	}
	// Drain any remaining cache bytes held after concurrent evictions.
	if u := root.Cache.Used(); u > 0 {
		root.Cache.Release(u)
	}
	if root.Used() != 0 {
		t.Fatalf("RootPool.Used after drain = %d, want 0 (ingest=%d merge=%d cache=%d query=%d)",
			root.Used(), root.Ingest.Used(), root.Merge.Used(), root.Cache.Used(), root.Query.Used())
	}
	if root.Query.claimed.Load() != 0 || root.Query.loaned.Load() != 0 || root.Cache.claimed.Load() != 0 || root.Cache.loaned.Load() != 0 {
		t.Fatalf("leaked internal accounting: query=(claimed=%d,loaned=%d) cache=(claimed=%d,loaned=%d)",
			root.Query.claimed.Load(), root.Query.loaned.Load(), root.Cache.claimed.Load(), root.Cache.loaned.Load())
	}
}

func TestRootPoolMergeLiveResizeLoanAccounting(t *testing.T) {
	root := NewRootPool(100 << 20)

	// 1. Auto elastic loan repaid when raising to a larger fixed ceiling.
	if !root.Merge.TryReserve(35 << 20) {
		t.Fatal("initial elastic reserve 35 MiB")
	}
	if got := root.Query.loaned.Load(); got != 15<<20 {
		t.Fatalf("Query.loaned = %d, want 15 MiB", got)
	}
	root.ConfigureMergeLimit(50 << 20)
	if got := root.Query.loaned.Load(); got != 0 {
		t.Fatalf("Query.loaned after raising base = %d, want 0", got)
	}
	root.Merge.Release(35 << 20)

	// 2. Fixed -> Auto with in-flight usage above auto base still permits elastic
	// borrowing up to ElasticLimit without stalling or stranding loans.
	root.ConfigureMergeLimit(60 << 20)
	if !root.Merge.TryReserve(30 << 20) {
		t.Fatal("fixed reserve 30 MiB")
	}
	root.ConfigureMergeLimit(0) // auto base 20 MiB, elastic 45 MiB
	if !root.Merge.TryReserve(10 << 20) {
		t.Fatal("elastic reserve after fixed->auto transition failed")
	}
	root.Merge.Release(10 << 20)
	root.Merge.Release(30 << 20)
	if root.Merge.Used() != 0 || root.Query.loaned.Load() != 0 || root.Query.claimed.Load() != 0 {
		t.Fatalf("leaked accounting: merge.used=%d query.loaned=%d query.claimed=%d",
			root.Merge.Used(), root.Query.loaned.Load(), root.Query.claimed.Load())
	}

	// 3. Concurrent reserve/release while live-resizing across fixed and auto.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if root.Merge.TryReserve(6 << 20) {
					root.Merge.Release(6 << 20)
				}
			}
		})
	}
	for i := range 200 {
		switch i % 4 {
		case 0:
			root.ConfigureMergeLimit(0)
		case 1:
			root.ConfigureMergeLimit(60 << 20)
		case 2:
			root.ConfigureMergeLimit(10 << 20)
		case 3:
			root.ConfigureMergeLimit(30 << 20)
		}
	}
	close(stop)
	wg.Wait()
	root.ConfigureMergeLimit(0)
	if root.Merge.Used() != 0 || root.Query.loaned.Load() != 0 || root.Query.claimed.Load() != 0 {
		t.Fatalf("post-stress leak: merge.used=%d query.loaned=%d query.claimed=%d",
			root.Merge.Used(), root.Query.loaned.Load(), root.Query.claimed.Load())
	}
}

func BenchmarkBytePoolReserveReleaseParallel(b *testing.B) {
	root := NewRootPool(128 << 30)
	pools := root.Pools()
	b.ReportAllocs()
	var seq atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		p := pools[seq.Add(1)%uint64(len(pools))]
		for pb.Next() {
			_ = p.Reserve(64 << 10)
			p.Release(64 << 10)
		}
	})
}

func BenchmarkBudgetReserveReleaseWithPool(b *testing.B) {
	root := NewRootPool(64 << 30)
	budget := NewBudgetWithPool(32<<30, root.Query, nil)
	b.ReportAllocs()
	for b.Loop() {
		_ = budget.Reserve(64<<10, "stats")
		budget.Release(64 << 10)
	}
}

func BenchmarkBudgetShouldSpillStandalone(b *testing.B) {
	budget := NewBudget(32<<30, nil)
	_ = budget.Reserve(1<<20, "stats")
	b.ReportAllocs()
	var sink bool
	for b.Loop() {
		sink = budget.ShouldSpill()
	}
	_ = sink
}

func BenchmarkBudgetShouldSpillWithPool(b *testing.B) {
	root := NewRootPool(64 << 30)
	budget := NewBudgetWithPool(32<<30, root.Query, nil)
	budget.RegisterSpillable()
	defer budget.Close()
	_ = budget.Reserve(1<<20, "stats")
	b.ReportAllocs()
	var sink bool
	for b.Loop() {
		sink = budget.ShouldSpill()
	}
	_ = sink
}
