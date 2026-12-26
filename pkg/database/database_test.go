package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func openTest(t *testing.T, cfg Config) *DB {
	t.Helper()
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	return db
}

func run(t *testing.T, db *DB, src string, opts QueryOptions) []string {
	t.Helper()
	c, err := query.Compile(src)
	if err != nil {
		t.Fatal(err)
	}
	res, err := db.Query(context.Background(), c, opts)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, res.Len())
	for i := range out {
		out[i] = string(res.AppendJSON(nil, i))
	}

	return out
}

func TestAppendQuery(t *testing.T) {
	db := openTest(t, Config{})
	lines := `{"_time":"2026-01-01T00:00:00Z","level":"error","n":1}
{"timestamp":"2026-01-01T01:00:00Z","level":"info","n":2}
plain text line
`
	done, err := db.AppendLines("", []byte(lines))
	if err != nil || done.Rejected != 0 {
		t.Fatalf("append: %+v %v", done, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := run(t, db, "source=main | stats count()", QueryOptions{}); len(got) != 1 || got[0] != `{"count()":3}` {
		t.Fatalf("count: %v", got)
	}
	got := run(t, db, "source=main | where level = 'error' | fields _time, n", QueryOptions{})
	if len(got) != 1 || got[0] != `{"_time":"2026-01-01T00:00:00Z","n":1}` {
		t.Fatalf("time field: %v", got)
	}
	got = run(t, db, "source=main | where isnotnull(_raw) | fields _raw", QueryOptions{})
	if len(got) != 1 || !strings.Contains(got[0], "plain text line") {
		t.Fatalf("text line: %v", got)
	}
	fields, ok := db.Fields("main")
	if !ok || !strings.Contains(strings.Join(fields, ","), "level") {
		t.Fatalf("fields: %v %v", fields, ok)
	}
	if st := db.Stats(); len(st) != 1 || st[0].Name != "main" || st[0].Rows != 3 {
		t.Fatalf("stats: %+v", st)
	}
}

func TestQueryTimeRange(t *testing.T) {
	db := openTest(t, Config{})
	lines := `{"_time":"2026-01-01T00:00:00Z","n":1}
{"_time":"2026-01-02T00:00:00Z","n":2}
{"_time":"2026-01-03T00:00:00Z","n":3}
`
	if _, err := db.AppendLines("web", []byte(lines)); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	got := run(t, db, "source=web | stats count()", QueryOptions{From: from, To: to})
	if len(got) != 1 || got[0] != `{"count()":1}` {
		t.Fatalf("range: %v", got)
	}
}

func TestQueryTimeRangeSubquery(t *testing.T) {
	db := openTest(t, Config{})
	web := `{"_time":"2026-01-01T00:00:00Z","n":1}
{"_time":"2026-01-02T00:00:00Z","n":2}
{"_time":"2026-01-03T00:00:00Z","n":3}
`
	ids := `{"_time":"2026-01-02T01:00:00Z","n":1}
{"_time":"2026-01-02T02:00:00Z","n":2}
{"_time":"2026-01-02T03:00:00Z","n":3}
`
	if _, err := db.AppendLines("web", []byte(web)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("ids", []byte(ids)); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)
	q := "source=ids | where n in [ source=web | fields n ] | stats count()"
	if got := run(t, db, q, QueryOptions{}); got[0] != `{"count()":3}` {
		t.Fatalf("whole range: %v", got)
	}
	if got := run(t, db, q, QueryOptions{From: from, To: to}); got[0] != `{"count()":1}` {
		t.Fatalf("subquery not narrowed: %v", got)
	}
}

func TestRetention(t *testing.T) {
	var logs bytes.Buffer
	db := openTest(t, Config{Retention: 48 * time.Hour, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	now := time.Now().UTC()
	// The older event is inside the retention when it arrives, and its
	// day has ended by the time of the pass two days later.
	lines := `{"_time":"` + now.Add(-40*time.Hour).Format(time.RFC3339) + `"}
{"_time":"` + now.Format(time.RFC3339) + `"}
`
	if done, err := db.AppendLines("main", []byte(lines)); err != nil || done.Rows != 2 {
		t.Fatalf("appended %+v, error %v", done, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	later := now.Add(48 * time.Hour)
	db.expire(later)
	if got := run(t, db, "source=main | stats count()", QueryOptions{}); got[0] != `{"count()":1}` {
		t.Fatalf("after retention: %v", got)
	}
	cutoff := "cutoff=" + later.Add(-48*time.Hour).UTC().Format(time.RFC3339)
	for _, want := range []string{"level=WARN", "index=main", "events=1", cutoff} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("retention log lacks %s: %s", want, logs.String())
		}
	}
}

func TestJobs(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1})
	if _, err := db.AppendLines("main", []byte(`{"a":1}`+"\n")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	c, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	j, err := db.Submit(c, "source=main | stats count()", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-j.Done()
	st := j.Status()
	if st.State != JobDone || st.Rows != 1 {
		t.Fatalf("status: %+v", st)
	}
	if got, ok := db.Job(j.ID); !ok || got != j {
		t.Fatal("job not found")
	}
	if len(db.Jobs()) != 1 {
		t.Fatal("jobs list")
	}
	db.jobs.expire(time.Now().Add(time.Second))
	if _, ok := db.Job(j.ID); ok {
		t.Fatal("finished job kept past its time")
	}
}

// TestAnsweredJobsAreFewAndHoldNoRows requires a job whose request took its
// answer to stay listed with its row count and without its rows, and only
// the last of such jobs to stay, however many queries were answered.
func TestAnsweredJobsAreFewAndHoldNoRows(t *testing.T) {
	db := openTest(t, Config{})
	if _, err := db.AppendLines("main", []byte(`{"a":1}`+"\n"+`{"a":2}`+"\n")); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	c, err := query.Compile("source=main | fields a")
	if err != nil {
		t.Fatal(err)
	}
	var first, last *Job
	for i := 0; i < maxAnswered+50; i++ {
		j, err := db.Submit(c, "source=main | fields a", QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		<-j.Done()
		if res, err := j.Result(); err != nil || res.Len() != 2 {
			t.Fatalf("query %d: %v", i, err)
		}
		db.Answered(j)
		if first == nil {
			first = j
		}
		last = j
	}
	if n := len(db.Jobs()); n != maxAnswered {
		t.Fatalf("%d jobs are listed, want the last %d", n, maxAnswered)
	}
	if _, ok := db.Job(first.ID); ok {
		t.Fatal("the first answered job is still listed")
	}
	got, ok := db.Job(last.ID)
	if !ok {
		t.Fatal("the last answered job is not listed")
	}
	if res, _ := got.Result(); res != nil {
		t.Fatal("an answered job holds its rows")
	}
	if st := got.Status(); st.State != JobDone || st.Rows != 2 {
		t.Fatalf("status of an answered job: %+v", st)
	}
	// A job that nobody answered stays until its time is over.
	kept, err := db.Submit(c, "source=main | fields a", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-kept.Done()
	for i := 0; i < maxAnswered+1; i++ {
		j, err := db.Submit(c, "source=main | fields a", QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		<-j.Done()
		db.Answered(j)
	}
	if got, ok := db.Job(kept.ID); !ok {
		t.Fatal("a job that was not answered is gone")
	} else if res, err := got.Result(); err != nil || res == nil || res.Len() != 2 {
		t.Fatalf("its rows: %v", err)
	}
}

func TestTooManyQueries(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1})
	release, err := db.acquire(t.Context(), QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	c, _ := query.Compile("source=main | head 1")
	if _, err := db.Query(context.Background(), c, QueryOptions{}); !errors.Is(err, ErrTooManyQueries) {
		t.Fatalf("got %v", err)
	}
}

// TestAppendRefusesEventsOlderThanTheRetention requires an event whose
// partition the retention would drop at once to be counted and not stored,
// and an event of a partition still kept to be stored.
func TestAppendRefusesEventsOlderThanTheRetention(t *testing.T) {
	db, err := Open(Config{Dir: t.TempDir(), Retention: 7 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	lines := fmt.Sprintf("{\"_time\":%q,\"n\":1}\n{\"_time\":%q,\"n\":2}\n{\"_time\":%q,\"n\":3}\n{\"n\":4}\nold text 2020\n",
		now.Add(-30*24*time.Hour).Format(time.RFC3339),
		now.Add(-9*24*time.Hour).Format(time.RFC3339),
		now.Add(-time.Hour).Format(time.RFC3339))
	done, err := db.AppendLines("web", []byte(lines))
	if err != nil {
		t.Fatal(err)
	}
	if done.Rows != 3 || done.Expired != 2 || done.Rejected != 0 {
		t.Fatalf("appended %+v, want 3 rows and 2 expired", done)
	}
	if got := db.Expired(); got != 2 {
		t.Fatalf("Expired() = %d, want 2", got)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	db.expire(time.Now())
	st, ok := db.Index("web")
	if !ok || st.Rows != 3 {
		t.Fatalf("index holds %+v after a retention pass, want the 3 events", st)
	}
}

func TestQueryMemoryLimitAndJobRetention(t *testing.T) {
	db := openTest(t, Config{MaxMemory: 1 << 20})
	var lines strings.Builder
	for i := 0; i < 64; i++ {
		fmt.Fprintf(&lines, `{"msg":"payload-%04d-%s"}`+"\n", i, strings.Repeat("a", 64))
	}
	if _, err := db.AppendLines("main", []byte(lines.String())); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	c, err := query.Compile("source=main | fields msg")
	if err != nil {
		t.Fatal(err)
	}

	// Under the limit, an async job keeps its result charged until Answered.
	j1, err := db.Submit(c, "source=main | fields msg", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-j1.Done()
	if st := j1.Status(); st.State != JobDone || st.Rows != 64 {
		t.Fatalf("j1 status: %+v", st)
	}
	if used := j1.MemoryUsed(); used <= 0 {
		t.Fatalf("j1 MemoryUsed = %d while holding result, want > 0", used)
	}
	db.Answered(j1)
	if used := j1.MemoryUsed(); used != 0 {
		t.Fatalf("j1 MemoryUsed = %d after Answered, want 0", used)
	}

	// Expiry also releases retained result memory.
	j2, err := db.Submit(c, "source=main | fields msg", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-j2.Done()
	if used := j2.MemoryUsed(); used <= 0 {
		t.Fatalf("j2 MemoryUsed = %d while holding result, want > 0", used)
	}
	db.jobs.expire(time.Now().Add(time.Second))
	if used := j2.MemoryUsed(); used != 0 {
		t.Fatalf("j2 MemoryUsed = %d after expire, want 0", used)
	}

	// Lowering the limit causes both inline queries and async jobs to fail with LimitError.
	db.SetMaxMemory(512)
	if _, err := db.Query(context.Background(), c, QueryOptions{}); err == nil {
		t.Fatal("expected inline query to fail over memory limit")
	} else {
		var le *mem.LimitError
		if !errors.As(err, &le) {
			t.Fatalf("inline query err = %T %v, want *mem.LimitError", err, err)
		}
	}

	j3, err := db.Submit(c, "source=main | fields msg", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-j3.Done()
	st := j3.Status()
	if st.State != JobFailed {
		t.Fatalf("j3 state = %q, want %q (err=%v)", st.State, JobFailed, st.Err)
	}
	var le *mem.LimitError
	if !errors.As(st.Err, &le) {
		t.Fatalf("j3 err = %T %v, want *mem.LimitError", st.Err, st.Err)
	}
	if used := j3.MemoryUsed(); used != 0 {
		t.Fatalf("j3 MemoryUsed = %d after error, want 0", used)
	}

	// Canceling a job releases its memory charge once execution stops.
	db.SetMaxMemory(16 << 20)
	j4, err := db.Submit(c, "source=main | fields msg", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	j4.Cancel()
	<-j4.Done()
	if j4.Status().State == JobDone {
		db.Answered(j4)
	}
	if used := j4.MemoryUsed(); used != 0 {
		t.Fatalf("j4 MemoryUsed = %d after cancel/finish, want 0", used)
	}
}

func TestCancelRacesCompletion(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1})
	c, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	opts := QueryOptions{MaxMemory: 1 << 20}
	for range 100 {
		j, err := db.Submit(c, "count", opts)
		if err != nil {
			t.Fatal(err)
		}
		j.Cancel()
		<-j.Done()
		st := j.Status()
		if st.State != JobDone && (st.State != JobCanceled || !errors.Is(st.Err, context.Canceled) || j.MemoryUsed() != 0) {
			t.Fatalf("after cancel: %+v, held %d", st, j.MemoryUsed())
		}
		if db.ActiveQueries() != 0 {
			t.Fatal("slot held after Done")
		}
		db.Answered(j)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(context.DeadlineExceeded)
	if _, err := db.Query(ctx, c, opts); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline cause: %v", err)
	}
}

func TestCancelReclaimsQueryResources(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1, MaxMemory: 128 << 20})
	var data bytes.Buffer
	for n := range 16000 {
		fmt.Fprintf(&data, "{\"k\":\"key%d\",\"n\":%d,\"hot\":\"same\"}\n", n%20, n)
	}
	if _, err := db.AppendLines("logs", data.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	const join = "source=logs | join left=l right=r on l.k=r.k logs"
	for _, tc := range []struct{ name, src string }{
		{"no hits", "source=logs | where tostring(n) = 'absent' | stats count()"},
		{"sort", "source=logs | sort - n, k | stats count()"},
		{"row sort", "source=logs | reverse | sort - n, k | stats count()"},
		{"distinct", "source=logs | stats dc(tostring(n)) by hot"},
		{"chart", "source=logs | chart count() by n, k"},
		{"subquery", "source=logs | where n in [source=logs | fields n] | stats count()"},
		{"join", join + " | stats count()"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := query.Compile(tc.src)
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.Submit(c, tc.src, QueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			// Wait for some work, allowing cheap plans to finish first.
			until := time.Now().Add(10 * time.Millisecond)
			for job.MemoryPeak() == 0 && job.Status().State == JobRunning && time.Now().Before(until) {
				time.Sleep(10 * time.Microsecond)
			}
			job.Cancel()
			select {
			case <-job.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("workers still running")
			}
			st := job.Status()
			if st.State == JobDone && tc.name != "join" {
				db.Answered(job)
			} else if st.State != JobCanceled {
				t.Fatalf("state=%s: %v", st.State, st.Err)
			}
			if job.MemoryUsed() != 0 || db.ActiveQueries() != 0 {
				t.Fatalf("held %d bytes, %d slots", job.MemoryUsed(), db.ActiveQueries())
			}
			run(t, db, "source=logs | stats count()", QueryOptions{})
		})
	}
	c, err := query.Compile(join)
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.Submit(c, join, QueryOptions{MaxMemory: 24 << 20})
	if err != nil {
		t.Fatal(err)
	}
	<-job.Done()
	var limit *mem.LimitError
	st := job.Status()
	if st.State != JobFailed || !errors.As(st.Err, &limit) || job.MemoryUsed() != 0 {
		t.Fatalf("join: %+v, held=%d", st, job.MemoryUsed())
	}
	if ok, err := db.Drop("logs"); err != nil || !ok {
		t.Fatalf("drop: %v", err)
	}
}

func TestQueryPool_AutoMaxMemoryAndRetainedJobAccounting(t *testing.T) {
	root := mem.NewRootPool(64 << 20) // Query limit = 28.8 MiB, elastic = 38.4 MiB
	db := openTest(t, Config{
		MaxConcurrent: 8,
		RootPool:      root,
	})

	var lines strings.Builder
	for i := range 256 {
		fmt.Fprintf(&lines, `{"msg":"payload-%04d-%s","trace_id":"t-%04d"}`+"\n", i, strings.Repeat("a", 64), i)
	}
	if _, err := db.AppendLines("main", []byte(lines.String())); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	// Auto query.max_memory = min(32 GiB, floor(0.80 * QueryPool.ElasticLimit())).
	wantAuto := mem.AutoQueryMaxMemory(root.Query.ElasticLimit())
	if got := db.queryMemoryLimit(QueryOptions{}); got != wantAuto {
		t.Fatalf("auto queryMemoryLimit = %d, want %d", got, wantAuto)
	}
	// Explicit opts.MaxMemory above ElasticLimit gets clamped in Budget.
	_, cancel, b := db.queryContext(t.Context(), QueryOptions{MaxMemory: 1 << 30}, time.Now(), executionLimit{})
	defer cancel()
	defer b.Close()
	if got, want := b.Limit(), root.Query.ElasticLimit(); got != want {
		t.Fatalf("clamped Budget.Limit() = %d, want ElasticLimit %d", got, want)
	}

	// Async job holds retained result bytes in QueryPool until Answered, expire, or Close.
	c, err := query.Compile("source=main | fields msg, trace_id")
	if err != nil {
		t.Fatal(err)
	}
	j1, err := db.Submit(c, "source=main | fields msg, trace_id", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-j1.Done()
	if st := j1.Status(); st.State != JobDone {
		t.Fatalf("j1 status = %+v, want done", st)
	}
	if root.Query.Used() <= 0 || root.Query.Used() != j1.MemoryUsed() {
		t.Fatalf("QueryPool.Used=%d j1.MemoryUsed=%d, want equal > 0", root.Query.Used(), j1.MemoryUsed())
	}
	if root.Query.ActiveSpillable() != 0 {
		t.Fatalf("ActiveSpillable after job finished = %d, want 0", root.Query.ActiveSpillable())
	}
	db.Answered(j1)
	if root.Query.Used() != 0 {
		t.Fatalf("QueryPool.Used after Answered = %d, want 0", root.Query.Used())
	}

	// Unanswered finished job releases QueryPool bytes on db.Close().
	j2, err := db.Submit(c, "source=main | fields msg, trace_id", QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	<-j2.Done()
	if root.Query.Used() <= 0 {
		t.Fatalf("expected retained result bytes in QueryPool before Close")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if root.Query.Used() != 0 {
		t.Fatalf("QueryPool.Used after Close = %d, want 0", root.Query.Used())
	}
}

func TestQueryPool_50ConcurrentRandomCancelDrainsToZero(t *testing.T) {
	root := mem.NewRootPool(128 << 20)
	db := openTest(t, Config{
		MaxConcurrent: 32,
		MaxQueued:     64,
		QueueTimeout:  2 * time.Second,
		RootPool:      root,
	})

	var data bytes.Buffer
	for n := range 8000 {
		fmt.Fprintf(&data, `{"trace_id":"tr-%06d","svc":"svc-%d","n":%d}`+"\n", n, n%16, n)
	}
	if _, err := db.AppendLines("logs", data.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	queries := []string{
		"source=logs | stats count() by trace_id | stats count()",
		"source=logs | sort - n | fields trace_id, n",
		"source=logs | stats dc(trace_id) by svc",
	}
	compiled := make([]*query.Compiled, len(queries))
	for i, src := range queries {
		c, err := query.Compile(src)
		if err != nil {
			t.Fatal(err)
		}
		compiled[i] = c
	}

	const totalQueries = 50
	var wg sync.WaitGroup
	for i := range totalQueries {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			// Deterministic pseudo-random cancellation between 1ms and 50ms.
			delay := time.Duration(1+((id*17+13)%50)) * time.Millisecond
			ctx, cancel := context.WithTimeout(t.Context(), delay)
			defer cancel()
			_, _ = db.Query(ctx, compiled[id%len(compiled)], QueryOptions{})
		}(i)
	}
	wg.Wait()

	if got := root.Query.Used(); got != 0 {
		t.Fatalf("QueryPool.Used after 50 cancelled queries drained = %d, want 0", got)
	}
	if got := root.Query.ActiveSpillable(); got != 0 {
		t.Fatalf("QueryPool.ActiveSpillable after drain = %d, want 0", got)
	}
	if got := db.ActiveQueries(); got != 0 {
		t.Fatalf("ActiveQueries after drain = %d, want 0", got)
	}
}
