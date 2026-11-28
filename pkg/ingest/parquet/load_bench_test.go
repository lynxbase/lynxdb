//go:build unix

package parquet

import (
	"context"
	"os"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"slices"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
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
	t.Logf("%d rows in %v, %v CPU (%.1f cores), peak live heap %d MB, max RSS %d MB, %d runs of %d parts, GOMAXPROCS %d",
		sum.Rows, wall, cpu, cpu.Seconds()/wall.Seconds(), peak.Load()>>20, rss>>20, len(runs), parts, runtime.GOMAXPROCS(0))
}

// TestCompactAfterLoad loads the file named by LYNXDB_PARQUET_FILE into a
// store sorted by LYNXDB_SORT_KEY with one partition, compacts it, and
// reports the parts before and after, the live heap at its peak, and the
// cores busy in every 250 ms of the compact; LYNXDB_MERGE_BLOCKS sets the
// merge budget.
func TestCompactAfterLoad(t *testing.T) {
	path := os.Getenv("LYNXDB_PARQUET_FILE")
	if path == "" {
		t.Skip("set LYNXDB_PARQUET_FILE to a Parquet file")
	}
	blocks, _ := strconv.Atoi(os.Getenv("LYNXDB_MERGE_BLOCKS"))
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
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeFields: []string{"_time", "timestamp", "@timestamp", "time", "ts", "Timestamp"}, SortKey: sortKey,
		Partition: 366 * 24 * time.Hour, FlushLevel: part.LevelFastest, MergeBlocks: blocks})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
		_, err := Read(context.Background(), f, st.Size(), Options{TimeFields: l.TimeFields(), Since: l.Since, At: l.At}, l)

		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	runs := map[uint64]bool{}
	for _, h := range snap.Parts() {
		runs[h.Run] = true
	}
	t.Logf("after the load: %d runs of %d parts", len(runs), len(snap.Parts()))
	snap.Release()
	var peak atomic.Uint64
	var timeline []string
	done, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		last, lastCPU := time.Now(), processCPU()
		for {
			select {
			case <-done:
				return
			case <-time.After(250 * time.Millisecond):
			}
			metrics.Read(sample)
			if v := sample[0].Value.Uint64(); v > peak.Load() {
				peak.Store(v)
			}
			now, cpu := time.Now(), processCPU()
			timeline = append(timeline, strconv.FormatFloat(float64(cpu-lastCPU)/float64(now.Sub(last)), 'f', 1, 64))
			last, lastCPU = now, cpu
		}
	}()
	start := time.Now()
	err = s.Compact()
	wall := time.Since(start)
	close(done)
	<-sampled
	if err != nil {
		t.Fatal(err)
	}
	snap, err = s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var rows []uint64
	for _, h := range snap.Parts() {
		rows = append(rows, h.Rows)
	}
	snap.Release()
	slices.Sort(rows)
	slices.Reverse(rows)
	t.Logf("compact in %v, peak live heap %d MB, merge blocks %d, %d parts of %v rows", wall, peak.Load()>>20, blocks, len(rows), rows)
	t.Logf("cores busy in each 250 ms: %v", timeline)
}

func processCPU() time.Duration {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)

	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
