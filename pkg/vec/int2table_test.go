package vec_test

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestInt2TableInsertGrowClear(t *testing.T) {
	tbl := vec.NewInt2Table()
	defer tbl.Release()

	rng := rand.New(rand.NewPCG(33, 7))
	type pair struct{ a, b int64 }
	seen := make(map[pair]int)

	// Include edge values plus 40,000 random pairs to force multiple grows.
	edges := []pair{
		{0, 0}, {0, 1}, {1, 0}, {-1, -1},
		{math.MinInt64, math.MaxInt64}, {math.MaxInt64, math.MinInt64},
	}
	for _, p := range edges {
		id, isNew := tbl.ID(p.a, p.b)
		if !isNew {
			t.Fatalf("expected new edge %v", p)
		}
		seen[p] = id
	}
	for i := 0; i < 40_000; i++ {
		p := pair{rng.Int64N(15_000) - 7_500, rng.Int64N(5)}
		id, isNew := tbl.ID(p.a, p.b)
		want, ok := seen[p]
		if ok {
			if isNew || id != want {
				t.Fatalf("duplicate %v: got (%d, %v), want (%d, false)", p, id, isNew, want)
			}
		} else {
			if !isNew || id != len(seen) {
				t.Fatalf("new %v: got (%d, %v), want (%d, true)", p, id, isNew, len(seen))
			}
			seen[p] = id
		}
	}
	if tbl.Len() != len(seen) {
		t.Fatalf("Len: got %d, want %d", tbl.Len(), len(seen))
	}
	for p, id := range seen {
		k0, k1 := tbl.Key(id)
		if k0 != p.a || k1 != p.b {
			t.Fatalf("key[%d]: got (%d, %d), want %v", id, k0, k1, p)
		}
	}
	counted := 0
	for pg := 0; pg < tbl.NumPages(); pg++ {
		pk := tbl.PageKeys(pg)
		counted += len(pk) / 2
	}
	if counted != len(seen) {
		t.Fatalf("PageKeys total: got %d, want %d", counted, len(seen))
	}
	if tbl.Retained() <= 0 {
		t.Fatal("expected positive Retained bytes")
	}

	tbl.Clear()
	if tbl.Len() != 0 {
		t.Fatalf("Len after Clear: got %d, want 0", tbl.Len())
	}
	id, isNew := tbl.ID(42, 99)
	if !isNew || id != 0 {
		t.Fatalf("after Clear: got (%d, %v), want (0, true)", id, isNew)
	}
}

func TestInt2PartitionsAddAndDrain(t *testing.T) {
	arena := mem.NewArena()
	defer arena.Free()

	const stride = 3
	parts := vec.NewInt2Partitions(arena, 4, stride)
	const total = 10_000
	for i := 0; i < total; i++ {
		k0, k1 := int64(i), int64(i*7-3)
		h := vec.HashTwoInts(k0, k1)
		parts.Add(h, k0, k1, []int64{1, k0 + 1, k1 - 1})
	}
	if parts.Size() != total*(2+stride)*8 {
		t.Fatalf("Size: got %d, want %d", parts.Size(), total*(2+stride)*8)
	}

	got := 0
	recLen := parts.RecLen()
	for p := 0; p < parts.Partitions(); p++ {
		parts.Drain(p, func(chunk []int64) {
			for at := 0; at < len(chunk); at += recLen {
				k0, k1 := chunk[at], chunk[at+1]
				if chunk[at+2] != 1 || chunk[at+3] != k0+1 || chunk[at+4] != k1-1 {
					t.Fatalf("corrupt record for (%d, %d): %v", k0, k1, chunk[at:at+recLen])
				}
				got++
			}
		})
	}
	if got != total {
		t.Fatalf("drained %d records, want %d", got, total)
	}
	if parts.Size() != 0 {
		t.Fatalf("Size after Drain: got %d, want 0", parts.Size())
	}

	// Verify chunk reuse after drain.
	for i := 0; i < 500; i++ {
		parts.Add(vec.HashTwoInts(int64(i), 1), int64(i), 1, []int64{2, 3, 4})
	}
	if parts.Size() != 500*(2+stride)*8 {
		t.Fatalf("Size after reuse: got %d", parts.Size())
	}
}

func TestInt2TableIDsHashedAndAddBatch(t *testing.T) {
	t.Parallel()
	tbl := vec.NewInt2Table()
	defer tbl.Release()
	ref := vec.NewInt2Table()
	defer ref.Release()

	rng := rand.New(rand.NewPCG(77, 88))
	const total = 50_000
	k0s := make([]int64, total)
	k1s := make([]int64, total)
	hs := make([]uint64, total)
	for i := range total {
		// Mix unique keys and frequent duplicates within the same 64-key batch.
		if i%5 == 0 {
			k0s[i] = rng.Int64N(500)
			k1s[i] = rng.Int64N(5)
		} else {
			k0s[i] = rng.Int64N(25_000)
			k1s[i] = rng.Int64N(3)
		}
		hs[i] = vec.HashTwoInts(k0s[i], k1s[i])
	}
	ids := make([]uint32, total)
	isNew := make([]bool, total)
	tbl.IDsHashed(ids, isNew, k0s, k1s, hs)
	for i := range total {
		wantID, wantNew := ref.IDHashed(k0s[i], k1s[i], hs[i])
		if int(ids[i]) != wantID || isNew[i] != wantNew {
			t.Fatalf("i=%d (%d,%d): got (%d,%v), want (%d,%v)", i, k0s[i], k1s[i], ids[i], isNew[i], wantID, wantNew)
		}
	}
	if tbl.Len() != ref.Len() {
		t.Fatalf("Len: got %d, want %d", tbl.Len(), ref.Len())
	}

	// Verify AddBatch across all specialized strides 0..5.
	for stride := 0; stride <= 5; stride++ {
		arena := mem.NewArena()
		parts := vec.NewInt2Partitions(arena, 4, stride)
		const n = 2000
		words := make([]int64, n*stride)
		for i := range n {
			for s := range stride {
				words[i*stride+s] = int64(i*10 + s)
			}
		}
		parts.AddBatch(hs[:n], k0s[:n], k1s[:n], words, stride)
		if parts.Size() != n*(2+stride)*8 {
			arena.Free()
			t.Fatalf("stride %d: Size=%d, want %d", stride, parts.Size(), n*(2+stride)*8)
		}
		got := 0
		recLen := parts.RecLen()
		for p := 0; p < parts.Partitions(); p++ {
			parts.Drain(p, func(chunk []int64) {
				got += len(chunk) / recLen
			})
		}
		arena.Free()
		if got != n {
			t.Fatalf("stride %d: drained %d, want %d", stride, got, n)
		}
	}
}
