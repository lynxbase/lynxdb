package mem

import (
	"errors"
	"math"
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
	root.Cache.SetEvictor(evictorFunc(func(target int64) int64 {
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

type evictorFunc func(target int64) int64

func (f evictorFunc) EvictBytes(target int64) int64 { return f(target) }

func BenchmarkBytePoolReserveRelease(b *testing.B) {
	root := NewRootPool(64 << 30)
	q := root.Query
	b.ReportAllocs()
	for b.Loop() {
		_ = q.Reserve(64 << 10)
		q.Release(64 << 10)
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
