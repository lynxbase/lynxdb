package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestExecutionLimits(t *testing.T) {
	db := openTest(t, Config{})
	const src = "source=main | stats count()"
	if db.QueryTimeout() != 0 {
		t.Fatal("unexpected default timeout")
	}
	if _, err := db.AppendLines("main", []byte("{\"n\":1}\n")); err != nil {
		t.Fatal(err)
	}
	want := run(t, db, src, QueryOptions{})
	db.SetQueryTimeout(100 * time.Millisecond)
	if got := run(t, db, src, QueryOptions{}); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	c, err := query.Compile(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		server, request time.Duration
		source          string
	}{
		{1, 0, "query.timeout"},
		{1, 2, "query.timeout"},
		{1, 1, "timeout"},
		{time.Minute, 1, "timeout"},
		{0, 1, "timeout"},
		{0, 0, ""},
		{1, -1, ""},
	} {
		db.SetQueryTimeout(tc.server)
		consumed := false
		err := db.QueryInto(t.Context(), c, QueryOptions{Timeout: tc.request}, func(*columnar.Result) { consumed = true })
		if tc.source == "" {
			if !consumed || err != nil {
				t.Fatalf("%+v: %v, consumed=%t", tc, err, consumed)
			}
			continue
		}
		var timeout *TimeoutError
		if consumed || !errors.As(err, &timeout) || !errors.Is(err, context.DeadlineExceeded) || timeout.Source != tc.source || timeout.Limit != 1 || timeout.Elapsed < timeout.Limit || timeout.JobID != "" {
			t.Fatalf("%+v: %v, consumed=%t", tc, err, consumed)
		}
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if _, err := db.Query(ctx, c, QueryOptions{}); err != cause {
			t.Fatalf("caller cause %v became %v", cause, err)
		}
	}
}

func TestJobTimeout(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1, MaxMemory: 128 << 20})
	var data bytes.Buffer
	for i := range 32000 {
		fmt.Fprintf(&data, "{\"k\":%d,\"n\":%d,\"hot\":1}\n", i%20, i)
	}
	if _, err := db.AppendLines("logs", data.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, src string
		limit     time.Duration
	}{
		{"scan", "source=logs | where tostring(n) = 'absent' | stats count()", 50 * time.Microsecond},
		{"sort", "source=logs | sort - n, k | stats count()", 100 * time.Microsecond},
		{"skew", "source=logs | stats dc(tostring(n)) by hot", 100 * time.Microsecond},
		{"subquery", "source=logs | where n in [source=logs | fields n] | stats count()", 50 * time.Microsecond},
		{"join", "source=logs | join left=l right=r on l.hot=r.hot logs | stats count()", 20 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db.SetQueryTimeout(tc.limit)
			src := tc.src
			c, err := query.Compile(src)
			if err != nil {
				t.Fatal(err)
			}
			j, err := db.Submit(c, src, QueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			db.SetQueryTimeout(0)
			select {
			case <-j.Done():
			case <-time.After(3 * time.Second):
				t.Fatal("workers still running")
			}
			st := j.Status()
			var timeout *TimeoutError
			if st.State != JobFailed || !errors.As(st.Err, &timeout) || timeout.Elapsed != st.Elapsed || timeout.Limit != tc.limit || timeout.JobID != j.ID || !strings.Contains(st.Err.Error(), "job "+j.ID+" was canceled") {
				t.Fatalf("%+v", st)
			}
			if j.MemoryUsed() != 0 || db.ActiveQueries() != 0 || j.Detach() {
				t.Fatalf("held %d bytes, %d slots", j.MemoryUsed(), db.ActiveQueries())
			}
			run(t, db, "source=logs | stats count()", QueryOptions{})
		})
	}
	if ok, err := db.Drop("logs"); err != nil || !ok {
		t.Fatalf("drop: %v", err)
	}
}

// Hold a result past the deadline to exercise the window between the
// last worker returning and publication of the terminal job state.
func TestDeadlineDuringJobCleanup(t *testing.T) {
	db := openTest(t, Config{MaxConcurrent: 1, MaxMemory: 1024, QueryTimeout: time.Millisecond})
	release, err := db.acquire(t.Context(), QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	limit := db.executionLimit(0)
	ctx, cancel, budget := db.queryContext(t.Context(), QueryOptions{}, start, limit)
	defer cancel()
	j := &Job{ID: "qry_test", Started: start, limit: limit, budget: budget, cancel: cancel, done: make(chan struct{}), state: JobRunning}
	if err := budget.Reserve(512, "result"); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
	j.Cancel()
	if j.Status().State != JobCanceling || j.Detach() || db.ActiveQueries() != 1 || j.MemoryUsed() != 512 {
		t.Fatalf("during cleanup: %+v, slots %d, bytes %d", j.Status(), db.ActiveQueries(), j.MemoryUsed())
	}
	j.finish(ctx, release, &columnar.Result{}, 512, nil)
	<-j.Done()
	res, err := j.Result()
	var timeout *TimeoutError
	if res != nil || !errors.As(err, &timeout) || j.Status().State != JobFailed || db.ActiveQueries() != 0 || j.MemoryUsed() != 0 {
		t.Fatalf("after cleanup: %+v, slots %d, bytes %d", j.Status(), db.ActiveQueries(), j.MemoryUsed())
	}
}
