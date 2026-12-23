package mem

import (
	"sync/atomic"
	"testing"
)

func TestEvictorFuncClampingAndNilSafety(t *testing.T) {
	var nilFn EvictorFunc
	if got := nilFn.EvictBytes(4 << 20); got != 0 {
		t.Fatalf("nil EvictorFunc returned %d, want 0", got)
	}

	var calls atomic.Int32
	fn := EvictorFunc(func(target int64) int64 {
		calls.Add(1)
		if target == 1 {
			return -128
		}
		return target
	})

	if got := fn.EvictBytes(0); got != 0 || calls.Load() != 0 {
		t.Fatalf("zero target: got=%d calls=%d, want 0 and 0", got, calls.Load())
	}
	if got := fn.EvictBytes(-64); got != 0 || calls.Load() != 0 {
		t.Fatalf("negative target: got=%d calls=%d, want 0 and 0", got, calls.Load())
	}
	if got := fn.EvictBytes(1); got != 0 || calls.Load() != 1 {
		t.Fatalf("negative return clamp: got=%d calls=%d, want 0 and 1", got, calls.Load())
	}
	if got := fn.EvictBytes(4 << 20); got != 4<<20 || calls.Load() != 2 {
		t.Fatalf("positive reclaim: got=%d calls=%d, want %d and 2", got, calls.Load(), int64(4<<20))
	}
}

func TestBytePoolSetAndClearEvictor(t *testing.T) {
	root := NewRootPool(100 << 20)
	if root.Cache.Evictor() != nil {
		t.Fatal("expected nil Evictor on fresh Cache pool")
	}

	var evicted atomic.Int64
	ev := EvictorFunc(func(target int64) int64 {
		avail := root.Cache.Used() - root.Cache.Floor()
		if avail <= 0 {
			return 0
		}
		freed := min(target, avail)
		root.Cache.Release(freed)
		evicted.Add(freed)
		return freed
	})

	root.Cache.SetEvictor(ev)
	if root.Cache.Evictor() == nil {
		t.Fatal("expected registered Evictor on Cache pool")
	}

	if err := root.Cache.Reserve(16 << 20); err != nil {
		t.Fatalf("Cache.Reserve: %v", err)
	}
	// Query limit is 45 MiB; reserving 50 MiB borrows 5 MiB (1 MiB deficit beyond 4 MiB free in Cache).
	if err := root.Query.Reserve(50 << 20); err != nil {
		t.Fatalf("Query.Reserve with Evictor: %v", err)
	}
	if evicted.Load() <= 0 {
		t.Fatalf("expected positive evicted bytes, got %d", evicted.Load())
	}
	root.Query.Release(50 << 20)

	// Clearing the Evictor disables further eviction callbacks while keeping
	// already-free Cache capacity borrowable.
	prevEvicted := evicted.Load()
	root.Cache.SetEvictor(nil)
	if root.Cache.Evictor() != nil {
		t.Fatal("expected nil Evictor after SetEvictor(nil)")
	}
	// Refill Cache to full 20 MiB; Query exceeding 45 MiB now fails without invoking old Evictor.
	if rem := root.Cache.Limit() - root.Cache.Used(); rem > 0 {
		if err := root.Cache.Reserve(rem); err != nil {
			t.Fatalf("Cache refill: %v", err)
		}
	}
	if err := root.Query.Reserve(46 << 20); err == nil {
		t.Fatal("expected Query.Reserve above base limit to fail when Cache is full and Evictor is nil")
	}
	if evicted.Load() != prevEvicted {
		t.Fatalf("cleared Evictor was invoked: %d != %d", evicted.Load(), prevEvicted)
	}
}
