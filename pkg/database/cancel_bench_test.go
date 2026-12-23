//go:build darwin || linux

package database

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// BenchmarkQueryCancel measures the interval from Cancel through Done, including
// release of the slot. Use -benchtime=100x or more for percentiles. CPU is for
// the whole process, including GC and background work during that interval.
func BenchmarkQueryCancel(b *testing.B) {
	db, count := cancelBenchmarkDB(b)
	for _, tc := range cancelWorkloads {
		b.Run(tc.name, func(b *testing.B) {
			c, err := query.Compile(tc.src)
			if err != nil {
				b.Fatal(err)
			}
			var latencies []int64
			var totalCPU int64
			beforeWorkers := runtime.NumGoroutine()
			for range b.N {
				j, err := db.Submit(c, tc.src, QueryOptions{})
				if err != nil {
					b.Fatal(err)
				}
				time.Sleep(tc.delay)
				before := processCPU(b)
				start := time.Now()
				j.Cancel()
				<-j.Done()
				elapsed := time.Since(start)
				used := processCPU(b) - before
				st := j.Status()
				if st.State == JobCanceled {
					latencies = append(latencies, elapsed.Nanoseconds())
					totalCPU += used
					if j.MemoryUsed() != 0 || db.ActiveQueries() != 0 {
						b.Fatalf("held %d bytes and %d slots", j.MemoryUsed(), db.ActiveQueries())
					}
				} else if st.State != JobDone {
					b.Fatal(st.Err)
				}
				db.Answered(j)
				if _, err := db.Query(b.Context(), count, QueryOptions{}); err != nil {
					b.Fatalf("next query: %v", err)
				}
			}
			b.ReportMetric(float64(runtime.NumGoroutine()-beforeWorkers), "goroutine-delta")
			slices.Sort(latencies)
			n := len(latencies)
			b.ReportMetric(float64(n), "canceled")
			if n > 0 {
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(latencies[(n*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
				}
				b.ReportMetric(float64(totalCPU)/float64(n)/1e6, "cpu-ms/cancel")
			}
		})
	}
}

var cancelWorkloads = []struct {
	name, src string
	delay     time.Duration
}{
	{"scan", "source=logs | where tostring(n) = 'absent' | stats count()", 100 * time.Microsecond},
	{"sort", "source=logs | sort - n, k | stats count()", 8 * time.Millisecond},
	{"skew", "source=logs | stats dc(tostring(n)) by hot", 300 * time.Microsecond},
	{"join", "source=logs | join left=l right=r on l.k=r.k logs | stats count()", 120 * time.Millisecond},
}

func cancelBenchmarkDB(b *testing.B) (*DB, *query.Compiled) {
	db, err := Open(Config{MaxConcurrent: 1, MaxMemory: 2 << 30})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		defer db.Close()
		if ok, err := db.Drop("logs"); err != nil || !ok {
			b.Fatalf("drop after cancellation: %v", err)
		}
	})
	var data bytes.Buffer
	for i := range 100000 {
		fmt.Fprintf(&data, "{\"k\":\"key%d\",\"n\":%d,\"hot\":\"same\"}\n", i%20, i*7919%100000)
	}
	if res, err := db.AppendLines("logs", data.Bytes()); err != nil || res.Rows != 100000 || res.Rejected != 0 {
		b.Fatalf("load: %+v %v", res, err)
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	count, err := query.Compile("source=logs | stats count()")
	if err != nil {
		b.Fatal(err)
	}
	return db, count
}

func processCPU(b *testing.B) int64 {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		b.Fatal(err)
	}
	return u.Utime.Nano() + u.Stime.Nano()
}

// BenchmarkQueryTimeout measures worker exit and admission of a competing
// count at one slot. Use -benchtime=100x or more. CPU covers the whole
// process from the first wake after the deadline through admission.
func BenchmarkQueryTimeout(b *testing.B) {
	db, count := cancelBenchmarkDB(b)
	for _, tc := range cancelWorkloads {
		b.Run(tc.name, func(b *testing.B) {
			c, err := query.Compile(tc.src)
			if err != nil {
				b.Fatal(err)
			}
			db.SetQueryTimeout(tc.delay)
			var exits, admissions []time.Duration
			var totalCPU int64
			var busy int
			beforeWorkers := runtime.NumGoroutine()
			for range b.N {
				j, err := db.Submit(c, tc.src, QueryOptions{})
				if err != nil {
					b.Fatal(err)
				}
				deadline := j.Started.Add(j.Timeout())
				time.Sleep(time.Until(deadline))
				before := processCPU(b)
				busy += db.ActiveQueries()
				const short = "source=logs | stats count()"
				next, err := db.Submit(count, short, QueryOptions{Timeout: -1})
				if errors.Is(err, ErrTooManyQueries) {
					<-j.Done()
					next, err = db.Submit(count, short, QueryOptions{Timeout: -1})
				}
				if err != nil {
					b.Fatal(err)
				}
				admissions = append(admissions, time.Since(deadline))
				totalCPU += processCPU(b) - before
				<-j.Done()
				st := j.Status()
				var timeout *TimeoutError
				if st.State != JobFailed || !errors.As(st.Err, &timeout) {
					b.Fatalf("expected timeout: %+v", st)
				}
				exits = append(exits, st.Elapsed-j.Timeout())
				if j.MemoryUsed() != 0 {
					b.Fatalf("held %d bytes", j.MemoryUsed())
				}
				db.Answered(j)
				<-next.Done()
				if st := next.Status(); st.State != JobDone || db.ActiveQueries() != 0 {
					b.Fatalf("next query: %+v, slots %d", st, db.ActiveQueries())
				}
				db.Answered(next)
			}
			b.ReportMetric(float64(runtime.NumGoroutine()-beforeWorkers), "goroutine-delta")
			b.ReportMetric(float64(busy)/float64(b.N), "slots/wake")
			b.ReportMetric(float64(totalCPU)/float64(b.N)/1e6, "cpu-ms/timeout")
			for name, samples := range map[string][]time.Duration{"exit": exits, "admit": admissions} {
				slices.Sort(samples)
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(samples[(len(samples)*p-1)/100])/1e6, fmt.Sprintf("%s-p%d-ms", name, p))
				}
			}
		})
	}
}
