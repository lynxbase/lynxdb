package parquet

import (
	"context"
	"os"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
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
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeFields: []string{"_time", "timestamp", "@timestamp", "time", "ts"}, Partition: 24 * time.Hour,
		FlushLevel: part.LevelFastest, BufferBytes: buffer << 20, MergeFanIn: -1})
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
	err = s.Load(context.Background(), 0, func(l *colstore.Loader) error {
		var err error
		sum, err = Read(context.Background(), f, st.Size(), Options{TimeFields: l.TimeFields(), Since: l.Since, At: l.At}, l)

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
	t.Logf("%d rows in %v, %v CPU, peak live heap %d MB, max RSS %d MB, GOMAXPROCS %d",
		sum.Rows, wall, cpu, peak.Load()>>20, rss>>20, runtime.GOMAXPROCS(0))
}
