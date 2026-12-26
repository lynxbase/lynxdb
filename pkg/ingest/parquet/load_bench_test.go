//go:build unix

package parquet

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/config"
)

// TestLoadFile loads the file named by LYNXDB_PARQUET_FILE into a store and
// reports the time, the CPU and the memory it took; LYNXDB_BUFFER_MB sets
// the store's buffer budget.
func TestLoadFile(t *testing.T) {
	path := os.Getenv("LYNXDB_PARQUET_FILE")
	if path == "" {
		t.Skip("set LYNXDB_PARQUET_FILE to a Parquet file")
	}
	buffer, _ := strconv.Atoi(os.Getenv("LYNXDB_BUFFER_MB"))
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	st, _ := f.Stat()
	var sortKey []string
	if key := os.Getenv("LYNXDB_SORT_KEY"); key != "" {
		sortKey = []string{key}
	}
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeFields: []string{"_time", "timestamp", "@timestamp", "time", "ts", "Timestamp"}, Partition: 24 * time.Hour,
		FlushLevel: part.LevelFastest, BufferBytes: buffer << 20, MergeFanIn: -1, SortKey: sortKey})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var peak atomic.Uint64
	done := make(chan struct{})
	go func() {
		sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		for {
			metrics.Read(sample)
			if v := sample[0].Value.Uint64(); v > peak.Load() {
				peak.Store(v)
				if out := os.Getenv("LYNXDB_HEAP_PROFILE"); out != "" && v > 1<<30 {
					if f, err := os.Create(out); err == nil {
						pprof.Lookup("heap").WriteTo(f, 0)
						f.Close()
					}
				}
			}
			select {
			case <-done:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	var before, after syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &before)
	start := time.Now()
	var sum Summary
	cores, _ := strconv.Atoi(os.Getenv("LYNXDB_CORES"))
	err = s.Load(context.Background(), 0, cores, func(l *colstore.Loader) error {
		var err error
		sum, err = Read(context.Background(), f, st.Size(), Options{TimeFields: l.TimeFields(), Since: l.Since, At: l.At, Workers: cores}, l)

		return err
	})
	wall := time.Since(start)
	close(done)
	if err != nil {
		t.Fatal(err)
	}
	syscall.Getrusage(syscall.RUSAGE_SELF, &after)
	cpu := time.Duration(after.Utime.Nano()+after.Stime.Nano()-before.Utime.Nano()-before.Stime.Nano()) * time.Nanosecond
	rss := after.Maxrss
	if runtime.GOOS != "darwin" {
		rss *= 1024
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	runs := map[uint64]bool{}
	for _, h := range snap.Parts() {
		runs[h.Run] = true
	}
	parts := len(snap.Parts())
	snap.Release()
	t.Logf("%d rows in %v, %v CPU (%.1f cores), peak heap objects %d MiB, max RSS %d MiB, %d runs of %d parts, GOMAXPROCS %d",
		sum.Rows, wall, cpu, cpu.Seconds()/wall.Seconds(), peak.Load()>>20, rss>>20, len(runs), parts, runtime.GOMAXPROCS(0))
}

// TestCompactAfterLoad loads the file named by LYNXDB_PARQUET_FILE into a
// store sorted by LYNXDB_SORT_KEY with one partition, compacts it, and
// reports the parts before and after, heap objects including unswept
// garbage, and cores busy every 250 ms. LYNXDB_STORAGE_MERGE_MEMORY sets
// the merge budget for both the load and compaction.
func TestCompactAfterLoad(t *testing.T) {
	path := os.Getenv("LYNXDB_PARQUET_FILE")
	if path == "" {
		t.Skip("set LYNXDB_PARQUET_FILE to a Parquet file")
	}
	blocks, _ := strconv.Atoi(os.Getenv("LYNXDB_MERGE_BLOCKS"))
	var memory config.ByteSize
	if v := os.Getenv(config.LYNXDB_STORAGE_MERGE_MEMORY); v != "" {
		var err error
		memory, err = config.ParseByteSize(v)
		if err != nil {
			t.Fatal(err)
		}
	}
	var sortKey []string
	if key := os.Getenv("LYNXDB_SORT_KEY"); key != "" {
		sortKey = []string{key}
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	st, _ := f.Stat()
	opts := colstore.StoreOptions{
		TimeFields: []string{"_time", "timestamp", "@timestamp", "time", "ts", "Timestamp"}, SortKey: sortKey,
		Partition: 366 * 24 * time.Hour, FlushLevel: part.LevelFastest, MergeBlocks: blocks, MergeMemory: memory.Int64()}
	opts.MergeBudget = opts.MergeMemoryBudget()
	t.Logf("merge budget %d bytes", opts.MergeBudget.Limit())
	s, err := colstore.OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	measureMerge(t, "load", func() error {
		return s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
			_, err := Read(context.Background(), f, st.Size(), Options{TimeFields: l.TimeFields(), Since: l.Since, At: l.At}, l)

			return err
		})
	})
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	runs := map[uint64]bool{}
	var loaded, before uint64
	for _, h := range snap.Parts() {
		runs[h.Run] = true
		loaded += h.Rows
		before += uint64(h.Size())
	}
	t.Logf("after the load: %d rows, %d runs of %d parts, %d bytes", loaded, len(runs), len(snap.Parts()), before)
	snap.Release()

	measureMerge(t, "compact", s.Compact)
	snap, err = s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var rows []uint64
	var compacted, after uint64
	for _, h := range snap.Parts() {
		rows = append(rows, h.Rows)
		compacted += h.Rows
		after += uint64(h.Size())
	}
	snap.Release()
	if compacted != loaded {
		t.Fatalf("compaction changed the row count from %d to %d", loaded, compacted)
	}
	slices.Sort(rows)
	slices.Reverse(rows)
	t.Logf("after compaction: %d parts of %v rows, %d bytes", len(rows), rows, after)
}

func measureMerge(t *testing.T, name string, run func() error) {
	t.Helper()
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	base := sample[0].Value.Uint64()
	peak := base
	var timeline []string
	done, sampled := make(chan struct{}), make(chan struct{})
	start, cpuStart := time.Now(), processCPU()
	go func() {
		defer close(sampled)
		last, lastCPU := start, cpuStart
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			metrics.Read(sample)
			peak = max(peak, sample[0].Value.Uint64())
			now, cpu := time.Now(), processCPU()
			timeline = append(timeline, strconv.FormatFloat(float64(cpu-lastCPU)/float64(now.Sub(last)), 'f', 1, 64))
			last, lastCPU = now, cpu
		}
	}()
	err := run()
	wall, cpu := time.Since(start), processCPU()-cpuStart
	close(done)
	<-sampled
	if err != nil {
		t.Fatal(err)
	}
	metrics.Read(sample)
	peak = max(peak, sample[0].Value.Uint64())
	t.Logf("%s in %v, %v CPU, heap objects %d MiB at start, peak %d MiB, increase %d MiB", name, wall, cpu, base>>20, peak>>20, (peak-base)>>20)
	t.Logf("%s cores busy in each 250 ms: %v", name, timeline)
}

func processCPU() time.Duration {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)

	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

type discardSink struct {
	pool sync.Pool
}

func newDiscardSink() *discardSink {
	s := &discardSink{}
	s.pool.New = func() any { return shred.NewBatch(shred.Options{TargetBytes: 128 << 20}) }

	return s
}

func (s *discardSink) Batch() *shred.Batch {
	b := s.pool.Get().(*shred.Batch)
	b.Reset()

	return b
}

func (s *discardSink) Put(b *shred.Batch) error {
	s.pool.Put(b)

	return nil
}

// BenchmarkLoadParquet measures end-to-end sequential Parquet ingestion
// throughput and allocations through Read.
func BenchmarkLoadParquet(b *testing.B) {
	type row struct {
		Timestamp int64   `parquet:"ts,timestamp(microsecond)"`
		Service   string  `parquet:"service,dict"`
		Severity  string  `parquet:"severity,dict"`
		Status    int32   `parquet:"status"`
		Latency   float64 `parquet:"latency_ms"`
		Body      string  `parquet:"body"`
	}
	const numRows = 50_000
	var buf bytes.Buffer
	w := pq.NewGenericWriter[row](&buf,
		pq.Compression(&pq.Zstd),
		pq.PageBufferSize(64<<10),
	)
	services := []string{"checkout", "payments", "auth", "inventory", "shipping", "gateway"}
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	batch := make([]row, 4096)
	baseTS := int64(1_700_000_000_000_000)
	for written := 0; written < numRows; {
		n := min(len(batch), numRows-written)
		for i := range n {
			r := written + i
			batch[i] = row{
				Timestamp: baseTS + int64(r)*1000,
				Service:   services[r%len(services)],
				Severity:  severities[r%len(severities)],
				Status:    int32(200 + r%5),
				Latency:   float64(r%500) * 0.25,
				Body:      fmt.Sprintf("handled http request trace=%016x path=/api/v1/orders/%04d ok", r*2654435761, r%1000),
			}
		}
		if _, err := w.Write(batch[:n]); err != nil {
			b.Fatal(err)
		}
		written += n
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	raw := buf.Bytes()
	sink := newDiscardSink()
	opts := Options{
		TimeFields: []string{"ts"},
		Since:      math.MinInt64,
		Workers:    1,
	}

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Read(context.Background(), bytes.NewReader(raw), int64(len(raw)), opts, sink); err != nil {
			b.Fatal(err)
		}
	}
}
