package vec

import (
	"math"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestInt1TableRoundTripAndGrow(t *testing.T) {
	t.Parallel()
	tbl := NewInt1Table()
	defer tbl.Release()

	rng := rand.New(rand.NewSource(7))
	want := make(map[int64]int, 10000)
	specials := []int64{0, 1, -1, math.MinInt64, math.MaxInt64, 42, -42}
	for _, k := range specials {
		id, isNew := tbl.ID(k)
		if !isNew || id != len(want) {
			t.Fatalf("insert %d: got (%d, %v), want (%d, true)", k, id, isNew, len(want))
		}
		want[k] = id
	}
	for range 20000 {
		k := rng.Int63n(8000) - 4000
		id, isNew := tbl.ID(k)
		if prev, ok := want[k]; ok {
			if isNew || id != prev {
				t.Fatalf("duplicate %d: got (%d, %v), want (%d, false)", k, id, isNew, prev)
			}
		} else {
			if !isNew || id != len(want) {
				t.Fatalf("new %d: got (%d, %v), want (%d, true)", k, id, isNew, len(want))
			}
			want[k] = id
		}
	}
	if tbl.Len() != len(want) {
		t.Fatalf("Len=%d, want %d", tbl.Len(), len(want))
	}
	keys := tbl.Keys()
	for k, id := range want {
		if keys[id] != k {
			t.Fatalf("keys[%d]=%d, want %d", id, keys[id], k)
		}
	}
	tbl.Clear()
	if tbl.Len() != 0 {
		t.Fatalf("after Clear Len=%d, want 0", tbl.Len())
	}
}

func TestInt1PartitionsChunksAndDrain(t *testing.T) {
	t.Parallel()
	arena := mem.NewArena()
	defer arena.Free()

	parts := NewInt1Partitions(arena, 6, 1)
	const n = 5000
	var wantSum int64
	for i := range n {
		k := int64(i)*31 - 1000
		cnt := int64(i%7 + 1)
		parts.AddRowCount(HashInt(k), k, cnt)
		wantSum += cnt
	}
	if parts.Partitions() != 64 {
		t.Fatalf("Partitions=%d, want 64", parts.Partitions())
	}
	var gotCount int
	var gotSum int64
	for p := range parts.Partitions() {
		parts.Drain(p, func(chunk []int64) {
			for at := 0; at < len(chunk); at += 3 {
				gotCount++
				gotSum += chunk[at+2]
			}
		})
	}
	if gotCount != n || gotSum != wantSum {
		t.Fatalf("drained count=%d sum=%d, want %d and %d", gotCount, gotSum, n, wantSum)
	}
	if parts.Size() != 0 {
		t.Fatalf("Size after Drain = %d, want 0", parts.Size())
	}
}
