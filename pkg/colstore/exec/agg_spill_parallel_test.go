package exec

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func populateInRAMParts(tb testing.TB, numParts, groupsPerPart int) (*execution, int64) {
	tb.Helper()
	ap := &aggPlan{
		words: []wordSpec{{op: wordRows}},
		init:  []int64{0},
		rows:  0,
	}
	q := &query{agg: ap}
	partBits := 0
	for (1 << partBits) < numParts {
		partBits++
	}
	x := &execution{
		ctx:      context.Background(),
		q:        q,
		partBits: partBits,
		parts:    make([]groupPartition, numParts),
		queryID:  "parallel-spill-test",
	}
	var expectedRows int64
	var keyBuf [32]byte
	for p := range numParts {
		gp := &x.parts[p]
		gp.arena = mem.NewArena()
		gp.table = vec.NewByteTable(gp.arena)
		gp.heap.init(gp.arena)
		for g := range groupsPerPart {
			keyBuf[0] = tagString
			binary.LittleEndian.PutUint64(keyBuf[1:9], uint64(p))
			binary.LittleEndian.PutUint64(keyBuf[9:17], uint64(g))
			binary.LittleEndian.PutUint64(keyBuf[17:25], uint64(p*1000003+g))
			k := keyBuf[:25]
			h := keyHash(k)
			id := gp.table.IDHashed(k, h)
			if id == gp.n {
				gp.n++
				cnt := int64((p+g)%7 + 1)
				gp.words = append(gp.words, cnt)
				expectedRows += cnt
			}
		}
	}
	return x, expectedRows
}

func TestParallelPartitionSpillFlushParity(t *testing.T) {
	const (
		numParts      = 64
		groupsPerPart = 128
	)
	for _, workers := range []int{1, 4, 8} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
			defer store.Close()

			x, wantSum := populateInRAMParts(t, numParts, groupsPerPart)
			x.spill = store
			x.workers = make([]*worker, workers)
			defer x.release()

			if err := x.enterGroupSpill(); err != nil {
				t.Fatalf("enterGroupSpill: %v", err)
			}
			if !x.spilling.Load() {
				t.Fatal("expected spilling=true")
			}

			st := x.aggSpill
			if st == nil {
				t.Fatal("expected aggSpill state")
			}
			var gotGroups int
			var gotSum int64
			var dst, stored, scratch []byte
			for p := range numParts {
				refs := st.groupDir[p]
				if len(refs) == 0 {
					t.Fatalf("partition %d has no spilled chunks", p)
				}
				for _, ref := range refs {
					var err error
					_, dst, stored, scratch, err = spill.ReadFrameAtScratch(st.files[ref.FileID], ref.Offset, dst[:0], stored[:0], scratch[:0])
					if err != nil {
						t.Fatalf("ReadFrameAtScratch p=%d: %v", p, err)
					}
					for at := 0; at < len(dst); {
						_, _, end := vec.RecordAt(dst, at)
						gotSum += int64(binary.LittleEndian.Uint64(dst[end-8:]))
						gotGroups++
						at = end
					}
				}
			}
			if gotGroups != numParts*groupsPerPart {
				t.Fatalf("groups mismatch: got %d, want %d", gotGroups, numParts*groupsPerPart)
			}
			if gotSum != wantSum {
				t.Fatalf("row sum mismatch: got %d, want %d", gotSum, wantSum)
			}
		})
	}
}

func TestParallelDistinctSpillFlushParity(t *testing.T) {
	const (
		numParts     = 64
		itemsPerPart = 128
	)
	for _, workers := range []int{1, 4, 8} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			store := spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
			defer store.Close()

			x := &execution{
				ctx:      context.Background(),
				q:        &query{agg: &aggPlan{distinct: 1}},
				spill:    store,
				queryID:  "parallel-distinct-spill-test",
				partBits: 6,
				workers:  make([]*worker, workers),
				dparts:   make([]distinctPartition, numParts),
			}
			defer x.release()

			for i := range numParts {
				dp := &x.dparts[i]
				dp.set = vec.NewHashSet128()
				for k := range itemsPerPart {
					dp.set.Add(uint64(i*10000+k+1), uint64(k*31+7))
				}
			}

			if err := x.enterDistinctSpill(); err != nil {
				t.Fatalf("enterDistinctSpill: %v", err)
			}
			if !x.dSpilling.Load() {
				t.Fatal("expected dSpilling=true")
			}

			st := x.aggSpill
			var gotItems int
			var dst, stored, scratch []byte
			for i := range numParts {
				for _, ref := range st.distDedup[i] {
					var err error
					_, dst, stored, scratch, err = spill.ReadFrameAtScratch(st.files[ref.FileID], ref.Offset, dst[:0], stored[:0], scratch[:0])
					if err != nil {
						t.Fatalf("ReadFrameAtScratch dpart=%d: %v", i, err)
					}
					gotItems += len(dst) / 16
				}
			}
			if gotItems != numParts*itemsPerPart {
				t.Fatalf("distinct items mismatch: got %d, want %d", gotItems, numParts*itemsPerPart)
			}
		})
	}
}

func BenchmarkParallelAggSpillTransition(b *testing.B) {
	const (
		numParts      = 256
		groupsPerPart = 2048 // 524,288 groups across 256 partitions (~25 MiB raw records)
	)
	for _, workers := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			dir := b.TempDir()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				store := spill.NewLocalStore(spill.DefaultConfig(dir))
				x, _ := populateInRAMParts(b, numParts, groupsPerPart)
				x.spill = store
				x.workers = make([]*worker, workers)
				b.StartTimer()

				if err := x.enterGroupSpill(); err != nil {
					b.Fatal(err)
				}

				b.StopTimer()
				x.release()
				store.Close()
			}
		})
	}
}
