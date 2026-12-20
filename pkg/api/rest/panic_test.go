package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// The executor walks this plan on the admitted query's goroutine.
type faultPlan struct {
	ir.Node
	before func()
}

func (p faultPlan) Inputs() []ir.Node {
	p.before()
	return p.Node.Inputs()
}

func TestQueryPanicRoutes(t *testing.T) {
	var logs bytes.Buffer
	s, err := NewServer(Config{
		Addr: "127.0.0.1:0", DataDir: t.TempDir(),
		Query:  config.QueryConfig{MaxConcurrent: 1, MaxMemory: 32 << 20},
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		t.Fatal(err)
	}
	s.beforeQuery = func(c *query.Compiled) {
		if c.Source == "source=broken" {
			c.Plan.Root = faultPlan{c.Plan.Root, func() { panic("private column value") }}
		}
	}
	stop := serveTestServer(t, s)
	defer stop()
	ingestTestEvents(t, s.Addr(), 2000, 4)
	base := "http://" + s.Addr()
	const body = `{"q":"source=broken"}`
	cases := []struct{ method, path, body string }{
		{"GET", "?q=source%3Dbroken", ""},
		{"POST", "", body},
		{"POST", "", `{"q":"source=broken","restrict":{"hide":["host"]}}`},
		{"POST", "", `{"q":"source=broken","wait":0}`},
		{"POST", "/stream", body},
		{"GET", "/explain?analyze=true&q=source%3Dbroken", ""},
	}
	before := panicerr.Total()
	for _, tc := range cases {
		code, headers, raw := send(t, tc.method, base+"/api/v1/query"+tc.path, "", tc.body)
		id := headers.Get("X-Query-ID")
		if !strings.HasPrefix(id, "qry_") {
			t.Fatalf("%s %s: missing query ID: %d %s", tc.method, tc.path, code, raw)
		}
		var failure errorBody
		if strings.Contains(tc.body, `"wait":0`) {
			if code != 202 {
				t.Fatal(raw)
			}
			failure = failedJob(t, s, id)
		} else {
			var reply struct{ Error errorBody }
			if code != 500 || json.Unmarshal([]byte(raw), &reply) != nil {
				t.Fatalf("%s %s: %d %s", tc.method, tc.path, code, raw)
			}
			failure = reply.Error
		}
		if failure.Code != ErrCodeQueryInternalError || failure.Message != "query "+id+" failed with an internal error" {
			t.Fatalf("unexpected error: %+v", failure)
		}
		var log struct {
			ID           string `json:"query_id"`
			Stack, Panic string
		}
		if json.Unmarshal(logs.Bytes(), &log) != nil || log.ID != id || log.Panic != "private column value" ||
			!strings.Contains(log.Stack, "faultPlan.Inputs") || !strings.Contains(log.Stack, "querySources") {
			t.Fatalf("expected one panic log for %s, got %s", id, logs.String())
		}
		logs.Reset()
		if s.db.ActiveQueries() != 0 {
			t.Fatal("query retained a slot")
		}
		if code, _, raw := send(t, "GET", base+"/api/v1/query?q=source%3Dmain+%7C+stats+count()", "", ""); code != 200 || !strings.Contains(raw, `"rows":[[2000]]`) {
			t.Fatalf("next query: %d %s", code, raw)
		}
	}
	if code, _, raw := send(t, "GET", base+"/health", "", ""); code != 200 {
		t.Fatalf("health: %d %s", code, raw)
	}
	metrics := gatherMetrics(t, s.promMetrics)
	assertCounterValue(t, metrics, "lynxdb_panics_recovered_total", float64(before)+float64(len(cases)))
	assertCounterVecLabelValue(t, metrics, "lynxdb_query_errors_total", "type", "QUERY_INTERNAL_ERROR", float64(len(cases)))
}

func failedJob(t *testing.T, s *Server, id string) errorBody {
	t.Helper()
	j, ok := s.db.Job(id)
	if !ok {
		t.Fatal("missing job", id)
	}
	select {
	case <-j.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("job did not finish")
	}
	if j.MemoryUsed() != 0 {
		t.Fatalf("job retained %d bytes", j.MemoryUsed())
	}
	code, _, raw := send(t, "GET", "http://"+s.Addr()+"/api/v1/query/jobs/"+id, "", "")
	var reply struct {
		Data struct {
			Status string
			Error  errorBody
		}
	}
	if code != 200 || json.Unmarshal([]byte(raw), &reply) != nil || reply.Data.Status != "error" {
		t.Fatalf("job: %d %s", code, raw)
	}
	return reply.Data.Error
}

func TestDetachedPanicDuringIngest(t *testing.T) {
	s, err := NewServer(Config{Addr: "127.0.0.1:0", Logger: testLogger()})
	if err != nil {
		t.Fatal(err)
	}
	wait := make(chan struct{})
	s.beforeQuery = func(c *query.Compiled) {
		if c.Source == "source=broken" {
			c.Plan.Root = faultPlan{c.Plan.Root, func() { <-wait; panic("private column value") }}
		}
	}
	stop := serveTestServer(t, s)
	defer stop()
	resume := sync.OnceFunc(func() { close(wait) })
	defer resume()
	base := "http://" + s.Addr() + "/api/v1/query"
	code, headers, raw := send(t, "POST", base, "", `{"q":"source=broken","wait":0.001}`)
	if code != 202 || s.db.ActiveQueries() != 1 {
		t.Fatalf("expected running job: %d %s", code, raw)
	}
	id := headers.Get("X-Query-ID")
	ingestTestEvents(t, s.Addr(), 2000, 4)
	if code, _, raw := send(t, "POST", base, "", `{"q":"source=main | stats count()"}`); code != 200 || !strings.Contains(raw, `"rows":[[2000]]`) {
		t.Fatalf("concurrent query: %d %s", code, raw)
	}
	resume()
	if failure := failedJob(t, s, id); failure.Code != ErrCodeQueryInternalError || !strings.Contains(failure.Message, id) {
		t.Fatal(failure)
	}
}

func TestQueryStreamPanicAfterFlush(t *testing.T) {
	s, stop := startTestServer(t)
	defer stop()
	line := fmt.Sprintf("{\"message\":%q}\n", strings.Repeat("x", 4096))
	if _, err := s.db.AppendLines("main", []byte(strings.Repeat(line, 600))); err != nil {
		t.Fatal(err)
	}
	w := disconnectOnFlush{httptest.NewRecorder(), func() { panic("private column value") }}
	req := httptest.NewRequest("POST", "/api/v1/query/stream", strings.NewReader(`{"q":"source=main | fields message"}`))
	s.handleQueryStream(w, req)
	raw := w.Body.String()
	if w.Code != 200 || !w.Flushed || strings.Contains(raw, "__meta") || strings.Contains(raw, "private column value") ||
		strings.Count(raw, "\n{\"__error\":{\"code\":\"QUERY_INTERNAL_ERROR\",\"message\":\"query qry_") != 1 {
		t.Fatalf("stream ended with %s", raw[max(0, len(raw)-200):])
	}
	if s.db.ActiveQueries() != 0 {
		t.Fatal("stream retained its slot")
	}
	assertCounterVecLabelValue(t, gatherMetrics(t, s.promMetrics), "lynxdb_query_errors_total", "type", "QUERY_INTERNAL_ERROR", 1)
}

func TestQueryStreamPanicFlushingMeta(t *testing.T) {
	s, stop := startTestServer(t)
	defer stop()
	w := disconnectOnFlush{httptest.NewRecorder(), func() { panic("flush failed") }}
	req := httptest.NewRequest("POST", "/api/v1/query/stream", strings.NewReader(`{"q":"source=main"}`))
	s.handleQueryStream(w, req)
	if !w.Flushed || strings.Count(w.Body.String(), "\n") != 1 || !strings.Contains(w.Body.String(), "__meta") {
		t.Fatalf("expected only the terminal metadata line, got %s", w.Body)
	}
	assertCounterVecLabelValue(t, gatherMetrics(t, s.promMetrics), "lynxdb_query_errors_total", "type", "QUERY_INTERNAL_ERROR", 1)
}

type panicResponse struct {
	*httptest.ResponseRecorder
}

func (w panicResponse) WriteHeader(code int) {
	if code == 200 || code == 202 {
		panic("private column value")
	}
	w.ResponseRecorder.WriteHeader(code)
}

func TestQueryPanicWritingResult(t *testing.T) {
	s, stop := startTestServer(t)
	defer stop()
	ingestTestEvents(t, s.Addr(), 10, 1)
	w := panicResponse{httptest.NewRecorder()}
	r := httptest.NewRequest("GET", "/api/v1/query?q=source%3Dmain", nil)
	s.handleQueryGet(w, r)
	id := w.Header().Get("X-Query-ID")
	if w.Code != 500 || !strings.Contains(w.Body.String(), "QUERY_INTERNAL_ERROR") || !strings.Contains(w.Body.String(), id) {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if failure := failedJob(t, s, id); failure.Code != ErrCodeQueryInternalError {
		t.Fatal(failure)
	}
	assertCounterVecLabelValue(t, gatherMetrics(t, s.promMetrics), "lynxdb_query_errors_total", "type", "QUERY_INTERNAL_ERROR", 1)
}

func TestQueryWorkerPanicDuringMemoryLimit(t *testing.T) {
	var logs bytes.Buffer
	s, stop := startTestServerWithConfig(t, Config{
		Logger: slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError})),
		Query:  config.QueryConfig{MaxConcurrent: 1},
	})
	defer stop()
	ingestTestEvents(t, s.Addr(), 4000, 4)
	// Building the IN set charges the budget from the scan worker.
	budget := mem.NewBudget(128<<10, func() { panic("worker failure") })
	ctx := mem.WithBudget(t.Context(), budget)
	r := httptest.NewRequestWithContext(ctx, "POST", "/api/v1/query/stream", strings.NewReader(`{"q":"source=main | where _raw IN [source=main | fields _raw] | stats count()"}`))
	w := httptest.NewRecorder()
	s.handleQueryStream(w, r)
	if w.Code != 500 || !strings.Contains(w.Body.String(), "QUERY_INTERNAL_ERROR") || !strings.Contains(logs.String(), "scanRun") {
		t.Fatalf("status %d: %s, logs %s", w.Code, w.Body, logs.String())
	}
	if s.db.ActiveQueries() != 0 || budget.Used() != 0 {
		t.Fatalf("after panic: %d slots and %d bytes", s.db.ActiveQueries(), budget.Used())
	}
}

func TestQueryPanicWritingHandle(t *testing.T) {
	s, err := NewServer(Config{Addr: "127.0.0.1:0", Logger: testLogger()})
	if err != nil {
		t.Fatal(err)
	}
	wait := make(chan struct{})
	s.beforeQuery = func(c *query.Compiled) {
		c.Plan.Root = faultPlan{c.Plan.Root, func() { <-wait }}
	}
	stop := serveTestServer(t, s)
	defer stop()
	w := panicResponse{httptest.NewRecorder()}
	r := httptest.NewRequest("POST", "/api/v1/query", strings.NewReader(`{"q":"source=main","wait":0}`))
	s.handleQuery(w, r)
	close(wait)
	id := w.Header().Get("X-Query-ID")
	if w.Code != 500 || !strings.Contains(w.Body.String(), "QUERY_INTERNAL_ERROR") {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if failure := failedJob(t, s, id); failure.Code != ErrCodeQueryInternalError {
		t.Fatal(failure)
	}
	assertCounterVecLabelValue(t, gatherMetrics(t, s.promMetrics), "lynxdb_query_errors_total", "type", "QUERY_INTERNAL_ERROR", 1)
}
