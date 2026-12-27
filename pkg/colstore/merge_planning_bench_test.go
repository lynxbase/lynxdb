package colstore

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"
)

func BenchmarkMergePlanning(b *testing.B) {
	for _, n := range []int{500, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := Store{opts: StoreOptions{Partition: time.Hour, MergeFanIn: 16, MergeBlocks: 2048}}
			parts := make([]*Handle, n)
			for i := range parts {
				parts[i] = &Handle{PartMeta: PartMeta{Run: uint64(i + 1), Partition: 1}}
				parts[i].Entry.Rows = 1
			}
			for b.Loop() {
				s.tieredSets(parts)
			}
		})
	}
}

func BenchmarkMergePermit(b *testing.B) {
	p := NewMergeWorkerPool(4)
	for b.Loop() {
		if p.TryAcquire() {
			p.Release()
		}
	}
}

func BenchmarkHistoricalMerge(b *testing.B) {
	for b.Loop() {
		historicalMerge(b, 64, 128, MergePolicy{})
	}
}

func BenchmarkHistoricalBackfill(b *testing.B) {
	for _, tc := range []struct {
		name   string
		policy MergePolicy
	}{
		{"default", MergePolicy{}},
		{"deferred", MergePolicy{FanIn: 32, MaxConcurrent: 3, DeferWordIndexTier: 2}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				historicalMerge(b, 256, 4096, tc.policy)
			}
		})
	}
}

func historicalMerge(b testing.TB, flushes, batch int, policy MergePolicy) {
	p := NewMergeWorkerPool(0)

	opts := StoreOptions{Partition: 24 * time.Hour, FlushInterval: -1, MergeWorkerPool: p}
	opts.MergeBudget = opts.MergeMemoryBudget()
	opts.MergeBudget.SetPolicy(policy)
	s, err := OpenStore(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	p.SetPressureProbes(func() bool { return true }, s.MergePressure)
	var buf bytes.Buffer
	for i := range batch {
		fmt.Fprintf(&buf, `{"n":%d,"svc":"s%d","message":"request %d failed with unexpected response from upstream service %d"}`+"\n", i, i%23, i, i%19)
	}
	start := time.Now()
	var peak, running, due int
	for round := range flushes {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if rejected, e := s.AppendAt(buf.Bytes(), 1758585600000000000+int64(round)*1000000000); e != nil || rejected != 0 {
					b.Errorf("append %d %v", rejected, e)
				}
			})
		}
		wg.Wait()
		if err := s.Sync(); err != nil {
			b.Fatal(err)
		}
		r, _ := s.MergeState()
		running = max(running, r)
		peak = max(peak, s.CommittedParts())
		due = max(due, s.RunsDue())
	}
	ingest := time.Since(start)
	if err := s.Compact(); err != nil {
		b.Fatal(err)
	}
	total := time.Since(start)
	query := time.Now()
	f, m := s.Written()
	n := int64(batch * 4 * flushes)
	if rows, sum := rowsAndSumOf(b, s.Table()); rows != n || sum != n*int64(batch-1)/2 || s.RunsDue() != 0 {
		b.Fatalf("rows %d sum %d due %d", rows, sum, s.RunsDue())
	}
	b.Logf("%.0f rows/s ingest %s compacted %s peak %d jobs %d due %d flushed %d merged %d WA %.3f query %s", float64(n)/ingest.Seconds(), ingest, total, peak, running, due, f, m, 1+float64(m)/float64(f), time.Since(query))
}
