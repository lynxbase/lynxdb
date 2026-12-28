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
				sets, freeRuns := pickMergesAndRuns(parts, s.opts.MergeFanIn, false, nil)
				sets = s.leaveToWhole(sets, parts, freeRuns, nil, nil)
				_ = s.orderTieredSets(sets)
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

func BenchmarkHistoricalBackfill(b *testing.B) {
	for _, tc := range []struct {
		name   string
		policy MergePolicy
	}{
		{"default", MergePolicy{}},
		{"deferred", MergePolicy{DeferWordIndexTier: 2}},
		{"max4_deferred", MergePolicy{MaxConcurrent: 4, DeferWordIndexTier: 2}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for b.Loop() {
				runHistoricalBackfill(b, 200, 2048, tc.policy)
			}
		})
	}
}

func runHistoricalBackfill(b testing.TB, rounds, batch int, policy MergePolicy) {
	p := NewMergeWorkerPool(0)
	if policy.BoostWorkers > 0 {
		p.Configure(0, policy.BoostWorkers)
	}
	opts := StoreOptions{
		Partition:       24 * time.Hour,
		FlushInterval:   -1,
		FlushBytes:      2 << 20,
		BufferBytes:     2 << 20,
		MergeWorkerPool: p,
		SortKey:         []string{"svc"},
	}
	opts.MergeBudget = opts.MergeMemoryBudget()
	if policy != (MergePolicy{}) {
		opts.MergeBudget.SetPolicy(policy)
	}
	s, err := OpenStore(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	p.SetPressureProbes(func() bool { return true }, s.MergePressure)

	var buf bytes.Buffer
	for i := range batch {
		fmt.Fprintf(&buf, `{"n":%d,"svc":"checkout-svc-%d","host":"prod-us-east-1a-node-%03d","env":"production","level":"ERROR","trace":"trace-%08x-%04x","path":"/api/v2/orders/%d/items/%d/checkout","err":"upstream timeout waiting for payment-gateway shard %d attempt %d","msg":"request %d failed processing customer cart checkout workflow with deadline exceeded on downstream rpc call %d"}`+"\n",
			i, i%23, i%64, i*2654435761, i%4096, i, i%97, i%19, i%5, i, i%31)
	}
	payload := buf.Bytes()
	start := time.Now()
	var peakParts, peakJobs, peakDue int
	for round := range rounds {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if rejected, e := s.AppendAt(payload, 1758585600000000000+int64(round)*1000000000); e != nil || rejected != 0 {
					b.Errorf("append %d %v", rejected, e)
				}
			})
		}
		wg.Wait()
		r, _ := s.MergeState()
		peakJobs = max(peakJobs, r)
		peakParts = max(peakParts, s.CommittedParts())
		peakDue = max(peakDue, s.RunsDue())
	}
	if err := s.Sync(); err != nil {
		b.Fatal(err)
	}
	ingestDur := time.Since(start)
	if err := s.Settle(); err != nil {
		b.Fatal(err)
	}
	drainDur := time.Since(start)
	if err := s.Compact(); err != nil {
		b.Fatal(err)
	}
	totalDur := time.Since(start)
	flushed, merged := s.Written()
	totalRows := int64(batch * 4 * rounds)
	if rows, sum := rowsAndSumOf(b, s.Table()); rows != totalRows || sum != totalRows*int64(batch-1)/2 || s.RunsDue() != 0 {
		b.Fatalf("rows=%d sum=%d due=%d", rows, sum, s.RunsDue())
	}
	if tb, ok := b.(*testing.B); ok {
		tb.ReportMetric(float64(totalRows)/ingestDur.Seconds(), "events/s")
		tb.ReportMetric(drainDur.Seconds(), "drain_s")
		tb.ReportMetric(totalDur.Seconds(), "total_s")
		tb.ReportMetric(float64(peakParts), "peak_parts")
		tb.ReportMetric(float64(peakJobs), "peak_jobs")
		tb.ReportMetric(float64(peakDue), "peak_due")
		tb.ReportMetric(1+float64(merged)/float64(max(1, flushed)), "WA")
	}
}
