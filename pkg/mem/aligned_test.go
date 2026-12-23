package mem

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"runtime/metrics"
	"sync"
	"testing"
	"unsafe"
)

func assert4KAligned(tb testing.TB, b *AlignedBuf, wantLen int) {
	tb.Helper()
	if b == nil {
		tb.Fatal("nil AlignedBuf")
	}
	if len(b.Bytes) != wantLen {
		tb.Fatalf("len(Bytes) = %d, want %d", len(b.Bytes), wantLen)
	}
	if cap(b.Bytes) < wantLen {
		tb.Fatalf("cap(Bytes) = %d < wantLen %d", cap(b.Bytes), wantLen)
	}
	ptr := uintptr(unsafe.Pointer(unsafe.SliceData(b.Bytes)))
	if ptr == 0 {
		tb.Fatal("nil SliceData pointer")
	}
	if ptr%AlignedPageSize != 0 {
		tb.Fatalf("address %#x is not %d-byte aligned (rem=%d)", ptr, AlignedPageSize, ptr%AlignedPageSize)
	}
}

func TestAlignedPoolAllClassesAndRandomLengths(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var pool AlignedPool

	// Zero-length and negative-length boundary checks.
	if _, err := pool.Get(ctx, -1, "test"); err == nil {
		t.Fatal("expected error for negative size")
	}
	zeroBuf, err := pool.Get(ctx, 0, "test")
	if err != nil {
		t.Fatalf("Get(0): %v", err)
	}
	assert4KAligned(t, zeroBuf, 0)
	pool.Put(zeroBuf)
	pool.Put(nil)

	// Exhaustively check every quarter-octave class boundary (1 B through 16 MiB)
	// plus +/- 1 byte neighbors and unpooled > 16 MiB fallback.
	lengths := []int{1, 64, 4095, 4096, 4097}
	for cls := range numAlignedClasses {
		sz := alignedClassSize(cls)
		if sz > 1 {
			lengths = append(lengths, sz-1)
		}
		lengths = append(lengths, sz)
		if sz < maxAlignedSize {
			lengths = append(lengths, sz+1)
		}
	}
	lengths = append(lengths, maxAlignedSize+1, 20<<20)

	for _, n := range lengths {
		b, gerr := pool.Get(ctx, n, "test")
		if gerr != nil {
			t.Fatalf("Get(%d): %v", n, gerr)
		}
		assert4KAligned(t, b, n)
		if n >= AlignedPageSize && n <= maxAlignedSize {
			// Quarter-octave classes bound internal fragmentation to <= 25%.
			if cap(b.Bytes) > n+n/4 {
				t.Fatalf("Get(%d) cap=%d exceeds 25%% fragmentation", n, cap(b.Bytes))
			}
		}
		b.Bytes[0] = 0xAA
		b.Bytes[n-1] = 0x55
		pool.Put(b)
	}

	// 10,000 randomized lengths across [1 B, 16 MiB].
	rng := rand.New(rand.NewPCG(0x4c594e58, 0x3934))
	for i := range 10_000 {
		// Bias half to small/medium [1, 512 KiB] and half across full [1, 16 MiB].
		var n int
		if i&1 == 0 {
			n = 1 + rng.IntN(512<<10)
		} else {
			n = 1 + rng.IntN(maxAlignedSize)
		}
		b, gerr := pool.Get(ctx, n, "rand")
		if gerr != nil {
			t.Fatalf("iter %d Get(%d): %v", i, n, gerr)
		}
		assert4KAligned(t, b, n)
		b.Bytes[0] = byte(i)
		b.Bytes[n-1] = byte(i >> 8)
		pool.Put(b)
	}
}

func TestAlignedPoolBudgetRejectionBeforeAllocation(t *testing.T) {
	var pool AlignedPool
	budget := NewBudget(4<<20, nil) // 4 MiB cap
	ctx := WithBudget(context.Background(), budget)

	// First 4 MiB checkout succeeds and charges exact rounded class size.
	b1, err := pool.Get(ctx, 4<<20, "s3.range")
	if err != nil {
		t.Fatalf("Get 4 MiB under budget: %v", err)
	}
	assert4KAligned(t, b1, 4<<20)
	if got := budget.Used(); got != 4<<20 {
		t.Fatalf("Used = %d, want %d", got, 4<<20)
	}

	// Requesting an 8 MiB buffer on a cold 8 MiB pool class must fail fast with
	// *LimitError BEFORE allocating the 8 MiB + 4 KiB backing slice.
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	b2, err := pool.Get(ctx, 8<<20, "s3.coalesce")
	runtime.ReadMemStats(&msAfter)

	if b2 != nil || err == nil {
		t.Fatalf("expected LimitError, got buf=%v err=%v", b2, err)
	}
	var le *LimitError
	if !errors.As(err, &le) {
		t.Fatalf("error = %T (%v), want *LimitError", err, err)
	}
	if le.Op != "s3.coalesce" || le.Limit != 4<<20 {
		t.Fatalf("unexpected LimitError: %+v", le)
	}
	if delta := msAfter.TotalAlloc - msBefore.TotalAlloc; delta >= 1<<20 {
		t.Fatalf("rejected 8 MiB Get allocated %d bytes on heap", delta)
	}
	if got := budget.Used(); got != 4<<20 {
		t.Fatalf("Used after rejected Get = %d, want %d", got, 4<<20)
	}
	if got := budget.Peak(); got > budget.Limit() {
		t.Fatalf("Peak = %d exceeded Limit = %d", got, budget.Limit())
	}

	// Double-Put is idempotent and releases the 4 MiB reservation once.
	pool.Put(b1)
	pool.Put(b1)
	if got := budget.Used(); got != 0 {
		t.Fatalf("Used after Put = %d, want 0", got)
	}
}

func TestAlignedPoolConcurrent256x8MiBBudgetCap(t *testing.T) {
	t.Parallel()
	const (
		goroutines = 256
		bufSize    = 8 << 20   // 8 MiB
		maxMem     = 128 << 20 // 128 MiB query.max_memory (16 x 8 MiB concurrent ceiling)
	)

	var pool AlignedPool
	budget := NewBudget(maxMem, nil)
	ctx := WithBudget(context.Background(), budget)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			b, err := pool.Get(ctx, bufSize, "s3.coalesce")
			if err != nil {
				var le *LimitError
				if !errors.As(err, &le) {
					t.Errorf("unexpected error type %T: %v", err, err)
				}

				return
			}
			assert4KAligned(t, b, bufSize)
			b.Bytes[0] = 1
			b.Bytes[bufSize-1] = 2
			pool.Put(b)
		}()
	}
	close(start)
	wg.Wait()

	if got := budget.Used(); got != 0 {
		t.Fatalf("Used after 256 concurrent goroutines = %d, want 0", got)
	}
	if peak := budget.Peak(); peak > maxMem {
		t.Fatalf("Budget.Peak() = %d exceeded query.max_memory = %d", peak, maxMem)
	}
}

func TestAlignedPoolSteadyStateZeroAllocs(t *testing.T) {
	var pool AlignedPool
	budget := NewBudget(64<<20, nil)
	ctx := WithBudget(context.Background(), budget)

	// Warm the 256 KiB class.
	warm, err := pool.Get(ctx, 256<<10, "warm")
	if err != nil {
		t.Fatal(err)
	}
	pool.Put(warm)

	allocs := testing.AllocsPerRun(1000, func() {
		b, gerr := pool.Get(ctx, 256<<10, "hot")
		if gerr != nil {
			t.Fatal(gerr)
		}
		b.Bytes[0] = 42
		pool.Put(b)
	})
	if allocs != 0 {
		t.Fatalf("steady-state Get+Put allocs = %v, want 0", allocs)
	}
	if budget.Used() != 0 {
		t.Fatalf("Budget.Used() = %d, want 0", budget.Used())
	}
}

func TestAlignedPoolNoscanHeapOverhead(t *testing.T) {
	var pool AlignedPool
	ctx := context.Background()

	runtime.GC()
	runtime.GC()
	samples := []metrics.Sample{{Name: "/gc/scan/heap:bytes"}}
	metrics.Read(samples)
	var baseScan uint64
	if samples[0].Value.Kind() == metrics.KindUint64 {
		baseScan = samples[0].Value.Uint64()
	}

	// Hold 64 MiB of 8 MiB aligned buffers live across a GC cycle and verify the
	// backing byte slices sit in noscan spans rather than inflating scanned heap.
	held := make([]*AlignedBuf, 8)
	for i := range held {
		b, err := pool.Get(ctx, 8<<20, "noscan")
		if err != nil {
			t.Fatal(err)
		}
		b.Bytes[0] = byte(i)
		held[i] = b
	}

	runtime.GC()
	runtime.GC()
	metrics.Read(samples)
	if samples[0].Value.Kind() == metrics.KindUint64 {
		afterScan := samples[0].Value.Uint64()
		if afterScan > baseScan && afterScan-baseScan > 2<<20 {
			t.Fatalf("scanned heap grew by %d bytes for 64 MiB of AlignedBuf data", afterScan-baseScan)
		}
	}

	for _, b := range held {
		pool.Put(b)
	}
}

func BenchmarkAlignedPoolGetPut(b *testing.B) {
	sizes := []int{64 << 10, 256 << 10, 8 << 20}
	for _, sz := range sizes {
		label := fmt.Sprintf("size=%dK", sz>>10)
		b.Run(label+"/serial", func(b *testing.B) {
			var pool AlignedPool
			budget := NewBudget(1<<40, nil)
			ctx := WithBudget(context.Background(), budget)

			warm, err := pool.Get(ctx, sz, "bench")
			if err != nil {
				b.Fatal(err)
			}
			pool.Put(warm)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				buf, gerr := pool.Get(ctx, sz, "bench")
				if gerr != nil {
					b.Fatal(gerr)
				}
				pool.Put(buf)
			}
		})

		b.Run(label+"/conc=32", func(b *testing.B) {
			var pool AlignedPool
			budget := NewBudget(1<<40, nil)
			ctx := WithBudget(context.Background(), budget)

			const workers = 32
			pre := make([]*AlignedBuf, workers)
			for i := range workers {
				var err error
				pre[i], err = pool.Get(ctx, sz, "bench")
				if err != nil {
					b.Fatal(err)
				}
			}
			for _, buf := range pre {
				pool.Put(buf)
			}

			b.ReportAllocs()
			b.ResetTimer()

			var wg sync.WaitGroup
			perWorker := b.N / workers
			rem := b.N % workers
			for w := range workers {
				iters := perWorker
				if w < rem {
					iters++
				}
				if iters == 0 {
					continue
				}
				wg.Add(1)
				go func(n int) {
					defer wg.Done()
					for range n {
						buf, gerr := pool.Get(ctx, sz, "bench")
						if gerr != nil {
							b.Error(gerr)

							return
						}
						pool.Put(buf)
					}
				}(iters)
			}
			wg.Wait()
		})
	}
}
