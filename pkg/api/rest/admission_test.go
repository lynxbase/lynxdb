package rest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestRespondQueryFailure_AdmissionErrorDynamicRetryAfter(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	err := &database.AdmissionError{
		Reason:        database.RejectQueueTimeout,
		MaxConcurrent: 32,
		MaxQueued:     128,
		Queued:        128,
		Wait:          10 * time.Second,
		RetryAfter:    7,
		Cause:         database.ErrQueryQueueTimeout,
	}
	respondQueryFailure(rec, err, false)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "7" {
		t.Fatalf("Retry-After = %q, want 7", got)
	}
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	wantMsg := "no query slot became free within 10s (query.max_concurrent is 32, queued 128)"
	if body.Error.Code != string(ErrCodeTooManyRequests) || body.Error.Message != wantMsg {
		t.Fatalf("error = %+v, want code=%s message=%q", body.Error, ErrCodeTooManyRequests, wantMsg)
	}
}

func TestAdmissionQueue_StatusMetricsAndQueuedJobCancel(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{
		Query: config.QueryConfig{
			MaxConcurrent: 1,
			MaxQueued:     2,
			QueueTimeout:  config.Duration(2 * time.Second),
		},
	})
	defer stop()
	ingestTestEvents(t, srv.Addr(), 5, 1)

	compiled, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + srv.Addr() + "/api/v1"

	holdEntered := make(chan struct{})
	releaseHold := make(chan struct{})
	holdDone := make(chan error, 1)
	go func() {
		holdDone <- srv.db.QueryInto(t.Context(), compiled, database.QueryOptions{}, func(*columnar.Result) {
			close(holdEntered)
			<-releaseHold
		})
	}()
	<-holdEntered

	// Async wait=0 job enters queued state immediately and returns 202.
	code, body := call(t, "POST", base+"/query", `{"q":"source=main | stats count()","wait":0}`)
	if code != http.StatusAccepted {
		t.Fatalf("async submit: status=%d body=%v", code, body)
	}
	jobData := body["data"].(map[string]any)
	jobID := jobData["job_id"].(string)
	if jobData["status"] != "queued" {
		t.Fatalf("async job status = %v, want queued", jobData["status"])
	}

	// Verify /status reports active/max_active/queued/max_queued.
	statusData := getData(t, base+"/status")
	queries := statusData["queries"].(map[string]any)
	if queries["active"] != float64(1) || queries["max_active"] != float64(1) ||
		queries["queued"] != float64(1) || queries["max_queued"] != float64(2) {
		t.Fatalf("/status queries = %v, want active=1 max_active=1 queued=1 max_queued=2", queries)
	}

	// Verify /query/jobs?status=queued and /query/jobs/{id} show queued + queue_wait_ms.
	code, listBody := call(t, "GET", base+"/query/jobs?status=queued", "")
	if code != http.StatusOK {
		t.Fatalf("list queued jobs: %d %v", code, listBody)
	}
	jobsList := listBody["data"].(map[string]any)["jobs"].([]any)
	if len(jobsList) != 1 {
		t.Fatalf("queued jobs = %v, want 1", jobsList)
	}
	entry := jobsList[0].(map[string]any)
	if entry["job_id"] != jobID || entry["status"] != "queued" || entry["queue_wait_ms"] == nil {
		t.Fatalf("job list entry = %v", entry)
	}

	code, detailBody := call(t, "GET", base+"/query/jobs/"+jobID, "")
	if code != http.StatusOK {
		t.Fatalf("get queued job: %d %v", code, detailBody)
	}
	detail := detailBody["data"].(map[string]any)
	if detail["status"] != "queued" || detail["queue_wait_ms"] == nil {
		t.Fatalf("job detail = %v", detail)
	}

	// Fill second queue slot, then verify third request fails immediately with 429 queue_full.
	code, body2 := call(t, "POST", base+"/query", `{"q":"source=main | stats count()","wait":0}`)
	if code != http.StatusAccepted {
		t.Fatalf("second queued job: %d %v", code, body2)
	}
	jobID2 := body2["data"].(map[string]any)["job_id"].(string)

	code, headers, raw := send(t, "POST", base+"/query", "", `{"q":"source=main | stats count()"}`)
	if code != http.StatusTooManyRequests {
		t.Fatalf("overflow query: %d %s", code, raw)
	}
	if headers.Get("Retry-After") == "" || !strings.Contains(raw, "query.max_concurrent is 1") {
		t.Fatalf("429 response missing Retry-After or limit context: headers=%v body=%s", headers, raw)
	}

	// Verify Prometheus gauge reports queue depth 2 and counter reports queue_full rejection.
	m := gatherMetrics(t, srv.promMetrics)
	if got := m["lynxdb_query_queue_depth"].GetMetric()[0].GetGauge().GetValue(); got != 2 {
		t.Fatalf("lynxdb_query_queue_depth = %g, want 2", got)
	}
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejected_total", "reason", database.RejectQueueFull, 1)

	// Cancel first queued job via DELETE /api/v1/query/jobs/{id}.
	code, cancelBody := call(t, "DELETE", base+"/query/jobs/"+jobID, "")
	if code != http.StatusOK {
		t.Fatalf("cancel queued job: %d %v", code, cancelBody)
	}
	cdata := cancelBody["data"].(map[string]any)
	if cdata["status"] != "canceled" || cdata["canceled"] != true {
		t.Fatalf("cancel response = %v", cdata)
	}

	// Release held slot: second queued job runs and finishes cleanly.
	close(releaseHold)
	if err := <-holdDone; err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		code, d := call(t, "GET", base+"/query/jobs/"+jobID2, "")
		if code == http.StatusOK && d["data"].(map[string]any)["status"] == "done" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job2 did not finish: %d %v", code, d)
		}
		time.Sleep(5 * time.Millisecond)
	}

	m = gatherMetrics(t, srv.promMetrics)
	if got := m["lynxdb_query_queue_depth"].GetMetric()[0].GetGauge().GetValue(); got != 0 {
		t.Fatalf("final lynxdb_query_queue_depth = %g, want 0", got)
	}
	if m["lynxdb_query_queue_wait_seconds"] == nil ||
		m["lynxdb_query_queue_wait_seconds"].GetMetric()[0].GetHistogram().GetSampleCount() < 2 {
		t.Fatalf("expected lynxdb_query_queue_wait_seconds observations")
	}
}

func TestAdmissionQueue_MemoryPressureEndToEnd(t *testing.T) {
	t.Parallel()
	root := mem.NewRootPool(100 << 20) // Query base limit = 45 MiB
	srv, stop := startTestServerWithConfig(t, Config{
		RootPool: root,
		Query: config.QueryConfig{
			MaxConcurrent: 8,
			MaxQueued:     16,
			QueueTimeout:  config.Duration(2 * time.Second),
		},
	})
	defer stop()
	ingestTestEvents(t, srv.Addr(), 3, 1)

	// Hold QueryPool at ~92% of its 45 MiB limit.
	qLimit := root.Query.Limit()
	holdBytes := qLimit * 92 / 100
	if err := root.Query.Reserve(holdBytes); err != nil {
		t.Fatal(err)
	}

	var status atomic.Int32
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		code, _ := call(t, "POST", fmt.Sprintf("http://%s/api/v1/query", srv.Addr()), `{"q":"source=main | stats count()"}`)
		status.Store(int32(code))
	}()

	deadline := time.Now().Add(time.Second)
	for srv.db.QueuedQueries() != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("expected query queued under memory pressure, queued=%d", srv.db.QueuedQueries())
		}
		time.Sleep(time.Millisecond)
	}

	// Release memory down to 0% -> queued query wakes immediately and returns 200.
	root.Query.Release(holdBytes)
	wg.Wait()
	if got := status.Load(); got != http.StatusOK {
		t.Fatalf("status after memory release = %d, want 200", got)
	}
}

func TestAdmissionQueue_TimeoutReturns429AndMetric(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{
		Query: config.QueryConfig{
			MaxConcurrent: 1,
			MaxQueued:     4,
			QueueTimeout:  config.Duration(40 * time.Millisecond),
		},
	})
	defer stop()
	ingestTestEvents(t, srv.Addr(), 2, 1)

	compiled, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	holdEntered := make(chan struct{})
	releaseHold := make(chan struct{})
	holdDone := make(chan error, 1)
	go func() {
		holdDone <- srv.db.QueryInto(t.Context(), compiled, database.QueryOptions{}, func(*columnar.Result) {
			close(holdEntered)
			<-releaseHold
		})
	}()
	<-holdEntered

	code, headers, raw := send(t, "POST", "http://"+srv.Addr()+"/api/v1/query", "", `{"q":"source=main | stats count()"}`)
	close(releaseHold)
	if err := <-holdDone; err != nil {
		t.Fatal(err)
	}
	if code != http.StatusTooManyRequests {
		t.Fatalf("timed out query: status=%d body=%s", code, raw)
	}
	if headers.Get("Retry-After") == "" || !strings.Contains(raw, "no query slot became free within 40ms") {
		t.Fatalf("429 headers=%v body=%s", headers, raw)
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejected_total", "reason", database.RejectQueueTimeout, 1)
	assertCounterValue(t, m, "lynxdb_query_errors_total", 0)
}
