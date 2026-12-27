package columnar

import (
	"fmt"
	"runtime"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
)

// BenchmarkIngestDrain uses small buffers to keep tiered merges competing
// with eight writers. Run with -benchtime=2048x for 2,097,152 events.
// Drain includes Sync, pending background jobs, and a final Compact.
func BenchmarkIngestDrain(b *testing.B) {
	const batch = 1024
	data := make([][]byte, 32)
	for j := range data {
		for i := range batch {
			n := i + j*batch
			data[j] = fmt.Appendf(data[j], "{\"_time\":173540%04d,\"service\":\"api-%d\",\"trace_id\":\"%016x\",\"status\":%d,\"body\":\"GET /products/%d completed in %d ms\"}\n", n%10000, n%37, uint64(n)*11400714819323198485, 200+n%3, n%7000, n%517)
		}
	}
	for _, tc := range []struct {
		name   string
		limits colstore.BackpressureConfig
	}{
		{"off", colstore.BackpressureConfig{}},
		{"below", colstore.BackpressureConfig{ThrottleRunsToMerge: 10000, ThrottleParts: 10000}},
		{"soft", colstore.BackpressureConfig{ThrottleRunsToMerge: 48, WaitTimeout: 5 * time.Second}},
		{"hard", colstore.BackpressureConfig{MaxRunsToMerge: 64, WaitTimeout: 5 * time.Second}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cfg := Config{Store: colstore.StoreOptions{
				TimeField: "_time", Partition: 24 * time.Hour, SortKey: []string{"service"},
				BufferBytes: 1 << 20, BlockRows: 1024, MergeFanIn: 16, FlushInterval: -1,
			}, Backpressure: tc.limits}
			benchmarkDrain(b, cfg, data, batch)
		})
	}
}

func benchmarkDrain(b *testing.B, cfg Config, data [][]byte, batch int) {
	db, err := Open(cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	var next atomic.Int64
	var wg sync.WaitGroup
	ctx := b.Context()
	var parts, runs int
	var heap uint64

	stop := make(chan struct{})
	end := make(chan struct{})
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/cpu/classes/idle:cpu-seconds"}, {Name: "/cpu/classes/total:cpu-seconds"}}
	cpu := func() float64 { metrics.Read(sample); return sample[2].Value.Float64() - sample[1].Value.Float64() }
	runtime.GC()
	initial := cpu()
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	go func() {
		defer close(end)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				if s, _ := db.store("logs"); s != nil {
					snap := s.Table().Snapshot()
					parts = max(parts, len(snap.Parts()))
					snap.Release()
					_, due := s.MergeState()
					runs = max(runs, due)
				}
				metrics.Read(sample[:1])
				heap = max(heap, sample[0].Value.Uint64())
			}
		}
	}()
	finishSampling := sync.OnceFunc(func() { close(stop); <-end })
	defer finishSampling()
	var begin, finish atomic.Int64
	for range 8 {
		wg.Go(func() {
			for {
				n := int(next.Add(1)) - 1
				if n >= b.N {
					return
				}
				if n == b.N/4 {
					begin.Store(time.Since(start).Nanoseconds())
				}
				if n == 3*b.N/4 {
					finish.Store(time.Since(start).Nanoseconds())
				}
				if _, err := db.AppendRowsContext(ctx, "logs", data[n%len(data)], colstore.Intake{}); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if b.Failed() {
		return
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	ingest := time.Since(start)
	st, err := db.store("logs")
	if err != nil || st == nil {
		b.Fatalf("store: %v", err)
	}
	if err := st.Settle(); err != nil {
		b.Fatal(err)
	}
	if _, _, err := db.Compact("logs"); err != nil {
		b.Fatal(err)
	}
	elapsed := time.Since(start)
	b.StopTimer()
	finishSampling()
	runtime.GC()
	cores := (cpu() - initial) / elapsed.Seconds()
	ix, ok := db.Index("logs")
	if !ok || ix.Rows != uint64(b.N*batch) || ix.RunsToMerge != 0 || ix.Merges != 0 {
		b.Fatalf("drain rows=%d due=%d running=%d", ix.Rows, ix.RunsToMerge, ix.Merges)
	}
	f, m := st.Written()

	b.ReportMetric(float64(b.N*batch)/ingest.Seconds(), "events/s")
	if mid := time.Duration(finish.Load() - begin.Load()); mid > 0 {
		b.ReportMetric(float64((3*b.N/4-b.N/4)*batch)/mid.Seconds(), "steady/s")
	}
	b.ReportMetric(elapsed.Seconds(), "drain-s")
	b.ReportMetric(float64(parts), "parts")
	b.ReportMetric(float64(runs), "runs")
	b.ReportMetric(cores, "cores")
	b.ReportMetric(float64(f+m)/1e6, "write-MB")
	b.ReportMetric(float64(f+m)/float64(f), "amplification")
	b.ReportMetric(float64(heap)/1e6, "heap-MB")
}
