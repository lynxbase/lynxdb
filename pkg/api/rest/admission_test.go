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

	"github.com/lynxbase/lynxdb/pkg/auth"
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

func TestPerKeyConcurrency_RESTEndToEnd(t *testing.T) {
	t.Parallel()
	srv, ks, rootToken, stop := startAuthServerWithConfig(t, Config{
		Query: config.QueryConfig{
			MaxConcurrent: 8,
			MaxQueued:     32,
			QueueTimeout:  config.Duration(2 * time.Second),
		},
	})
	defer stop()

	base := "http://" + srv.Addr()
	// Ingest test events using root token.
	code, _, body := send(t, "POST", base+"/api/v1/ingest?index=main", "Bearer "+rootToken,
		`{"host":"web-01","status":200}`+"\n"+`{"host":"web-02","status":500}`+"\n")
	if code != http.StatusOK {
		t.Fatalf("ingest: %d %s", code, body)
	}

	// Create agent key with strict --max-concurrent 2 via POST /api/v1/auth/keys.
	code, _, raw := send(t, "POST", base+"/api/v1/auth/keys", "Bearer "+rootToken,
		`{"name":"agent","scope":"query","max_concurrent":2}`)
	if code != http.StatusCreated {
		t.Fatalf("create agent key: %d %s", code, raw)
	}
	var createdAgent struct {
		Data struct {
			ID            string `json:"id"`
			Token         string `json:"token"`
			MaxConcurrent int    `json:"max_concurrent"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(raw), &createdAgent); err != nil {
		t.Fatal(err)
	}
	if createdAgent.Data.MaxConcurrent != 2 {
		t.Fatalf("created max_concurrent = %d, want 2", createdAgent.Data.MaxConcurrent)
	}
	agentID := createdAgent.Data.ID
	agentToken := createdAgent.Data.Token

	// Negative max_concurrent rejected with 400.
	code, _, _ = send(t, "POST", base+"/api/v1/auth/keys", "Bearer "+rootToken,
		`{"name":"bad","scope":"query","max_concurrent":-1}`)
	if code != http.StatusBadRequest {
		t.Fatalf("negative create max_concurrent: status=%d, want 400", code)
	}

	// Create a second non-admin query key ("dashboards") inheriting server default.
	dashKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "dashboards", Scope: auth.ScopeQuery})
	if err != nil {
		t.Fatal(err)
	}

	// GET /api/v1/auth/keys includes max_concurrent.
	code, _, listRaw := send(t, "GET", base+"/api/v1/auth/keys", "Bearer "+rootToken, "")
	if code != http.StatusOK || !strings.Contains(listRaw, `"max_concurrent":2`) {
		t.Fatalf("list keys: %d %s", code, listRaw)
	}

	// Hold 2 active slots on the agent key (6 global slots stay idle).
	compiled, err := query.Compile("source=main | stats count()")
	if err != nil {
		t.Fatal(err)
	}
	held := make(chan struct{}, 2)
	releaseHold := make(chan struct{})
	var holdWG sync.WaitGroup
	for range 2 {
		holdWG.Add(1)
		go func() {
			defer holdWG.Done()
			_ = srv.db.QueryInto(t.Context(), compiled, database.QueryOptions{KeyID: agentID}, func(*columnar.Result) {
				held <- struct{}{}
				<-releaseHold
			})
		}()
	}
	<-held
	<-held

	// 1. Verify GET /api/v1/status: root sees agent's active_by_key, non-admin dashboards does not.
	code, _, rootStatusRaw := send(t, "GET", base+"/api/v1/status", "Bearer "+rootToken, "")
	if code != http.StatusOK {
		t.Fatalf("root /status: %d %s", code, rootStatusRaw)
	}
	var statusResp struct {
		Data struct {
			Queries struct {
				ActiveByKey map[string]int `json:"active_by_key"`
				QueuedByKey map[string]int `json:"queued_by_key"`
			} `json:"queries"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(rootStatusRaw), &statusResp); err != nil {
		t.Fatal(err)
	}
	if statusResp.Data.Queries.ActiveByKey[agentID] != 2 {
		t.Fatalf("root /status active_by_key = %v, want %s:2", statusResp.Data.Queries.ActiveByKey, agentID)
	}

	code, _, dashStatusRaw := send(t, "GET", base+"/api/v1/status", "Bearer "+dashKey.Token, "")
	if code != http.StatusOK {
		t.Fatalf("dash /status: %d %s", code, dashStatusRaw)
	}
	var dashStatus struct {
		Data struct {
			Queries struct {
				ActiveByKey map[string]int `json:"active_by_key"`
			} `json:"queries"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(dashStatusRaw), &dashStatus); err != nil {
		t.Fatal(err)
	}
	if _, leaked := dashStatus.Data.Queries.ActiveByKey[agentID]; leaked {
		t.Fatalf("non-admin /status leaked another key: %v", dashStatus.Data.Queries.ActiveByKey)
	}

	// 2. Verify /metrics: authenticated scrape includes lynxdb_query_active_by_key; anonymous hides it.
	code, _, anonMetrics := send(t, "GET", base+"/metrics", "", "")
	if code != http.StatusOK || strings.Contains(anonMetrics, "lynxdb_query_active_by_key") {
		t.Fatalf("anonymous /metrics leaked per-key gauge: code=%d", code)
	}
	code, _, authMetrics := send(t, "GET", base+"/metrics", "Bearer "+rootToken, "")
	wantGauge := fmt.Sprintf(`lynxdb_query_active_by_key{key=%q} 2`, agentID)
	if code != http.StatusOK || !strings.Contains(authMetrics, wantGauge) {
		t.Fatalf("authenticated /metrics missing %s (code=%d)", wantGauge, code)
	}

	// 3. Verify 3rd query on agent times out with key-specific 429 message + per_key_limit counter
	// in an isolated server with a short QueueTimeout so steps 5-6 below never race a 60ms timer.
	t.Run("per_key_queue_timeout", func(t *testing.T) {
		t.Parallel()
		tSrv, _, tRootToken, tStop := startAuthServerWithConfig(t, Config{
			Query: config.QueryConfig{
				MaxConcurrent: 8,
				MaxQueued:     32,
				QueueTimeout:  config.Duration(60 * time.Millisecond),
			},
		})
		defer tStop()
		tBase := "http://" + tSrv.Addr()
		if c, _, b := send(t, "POST", tBase+"/api/v1/ingest?index=main", "Bearer "+tRootToken,
			`{"host":"web-01","status":200}`+"\n"); c != http.StatusOK {
			t.Fatalf("ingest: %d %s", c, b)
		}
		c, _, createRaw := send(t, "POST", tBase+"/api/v1/auth/keys", "Bearer "+tRootToken,
			`{"name":"agent","scope":"query","max_concurrent":2}`)
		if c != http.StatusCreated {
			t.Fatalf("create agent key: %d %s", c, createRaw)
		}
		var ag struct {
			Data struct {
				ID    string `json:"id"`
				Token string `json:"token"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(createRaw), &ag); err != nil {
			t.Fatal(err)
		}
		tHeld := make(chan struct{}, 2)
		tRelease := make(chan struct{})
		var tWG sync.WaitGroup
		for range 2 {
			tWG.Add(1)
			go func() {
				defer tWG.Done()
				_ = tSrv.db.QueryInto(t.Context(), compiled, database.QueryOptions{KeyID: ag.Data.ID}, func(*columnar.Result) {
					tHeld <- struct{}{}
					<-tRelease
				})
			}()
		}
		<-tHeld
		<-tHeld
		defer func() {
			close(tRelease)
			tWG.Wait()
		}()

		code, headers, raw429 := send(t, "POST", tBase+"/api/v1/query", "Bearer "+ag.Data.Token, `{"q":"source=main | stats count()"}`)
		if code != http.StatusTooManyRequests {
			t.Fatalf("3rd agent query: status=%d body=%s", code, raw429)
		}
		wantMsg := "key agent already runs 2 queries, its limit; none finished within 60ms"
		if headers.Get("Retry-After") == "" || !strings.Contains(raw429, wantMsg) {
			t.Fatalf("429 response headers=%v body=%s, want %q", headers, raw429, wantMsg)
		}
		m := gatherMetrics(t, tSrv.promMetrics)
		assertCounterVecLabelValue(t, m, "lynxdb_query_rejected_total", "reason", database.RejectPerKeyLimit, 1)
	})

	// 4. Verify dashboards key is unaffected across query, stream, explain?analyze=true, fields, and histogram.
	for _, tc := range []struct {
		method, path, body string
	}{
		{"POST", "/api/v1/query", `{"q":"source=main | stats count()"}`},
		{"POST", "/api/v1/query/stream", `{"q":"source=main | head 2"}`},
		{"GET", "/api/v1/query/explain?q=source%3Dmain&analyze=true", ""},
		{"GET", "/api/v1/fields/host/values?index=main", ""},
		{"GET", "/api/v1/histogram?index=main", ""},
	} {
		c, _, b := send(t, tc.method, base+tc.path, "Bearer "+dashKey.Token, tc.body)
		if c != http.StatusOK {
			t.Fatalf("dashboards %s %s while agent capped: %d %s", tc.method, tc.path, c, b)
		}
	}

	// 5. PATCH /api/v1/auth/keys/{id} validation checks before submitting the async job.
	code, _, _ = send(t, "PATCH", base+"/api/v1/auth/keys/"+agentID, "Bearer "+agentToken, `{"max_concurrent":4}`)
	if code != http.StatusForbidden {
		t.Fatalf("non-root PATCH: %d, want 403", code)
	}
	code, _, _ = send(t, "PATCH", base+"/api/v1/auth/keys/"+agentID, "Bearer "+rootToken, `{"max_concurrent":-3}`)
	if code != http.StatusBadRequest {
		t.Fatalf("negative PATCH: %d, want 400", code)
	}

	// 6. Submit an async job on agent (enters queued), verify jobs API reports key_id and key_name,
	// then raise max_concurrent 2->4 to wake the queued job immediately.
	code, _, asyncRaw := send(t, "POST", base+"/api/v1/query", "Bearer "+agentToken,
		`{"q":"source=main | stats count()","wait":0}`)
	if code != http.StatusAccepted {
		t.Fatalf("agent async job: %d %s", code, asyncRaw)
	}
	var asyncResp struct {
		Data struct {
			JobID  string `json:"job_id"`
			Status string `json:"status"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(asyncRaw), &asyncResp); err != nil {
		t.Fatal(err)
	}
	code, _, detailRaw := send(t, "GET", base+"/api/v1/query/jobs/"+asyncResp.Data.JobID, "Bearer "+agentToken, "")
	if code != http.StatusOK || !strings.Contains(detailRaw, fmt.Sprintf(`"key_id":%q`, agentID)) || !strings.Contains(detailRaw, `"key_name":"agent"`) {
		t.Fatalf("job detail missing key_id/key_name: %d %s", code, detailRaw)
	}
	code, _, jobsListRaw := send(t, "GET", base+"/api/v1/query/jobs", "Bearer "+agentToken, "")
	if code != http.StatusOK || !strings.Contains(jobsListRaw, fmt.Sprintf(`"key_id":%q`, agentID)) || !strings.Contains(jobsListRaw, `"key_name":"agent"`) {
		t.Fatalf("jobs list missing key_id/key_name: %d %s", code, jobsListRaw)
	}

	code, _, patchRaw := send(t, "PATCH", base+"/api/v1/auth/keys/"+agentID, "Bearer "+rootToken, `{"max_concurrent":4}`)
	if code != http.StatusOK || !strings.Contains(patchRaw, `"max_concurrent":4`) {
		t.Fatalf("root PATCH: %d %s", code, patchRaw)
	}

	// Queued agent job finishes even while the original 2 slots are still held!
	deadline := time.Now().Add(2 * time.Second)
	for {
		c, _, dr := send(t, "GET", base+"/api/v1/query/jobs/"+asyncResp.Data.JobID, "Bearer "+agentToken, "")
		if c == http.StatusOK && strings.Contains(dr, `"status":"done"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued agent job did not wake after PATCH max_concurrent 2->4: %d %s", c, dr)
		}
		time.Sleep(5 * time.Millisecond)
	}

	close(releaseHold)
	holdWG.Wait()
}
