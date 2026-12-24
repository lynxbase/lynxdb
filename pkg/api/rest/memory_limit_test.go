package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestQueryMemoryLimit_InlineJobSubqueryAndIsolation(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{Query: config.QueryConfig{MaxMemory: 16 << 20}})
	defer stop()

	// Seed enough distinct strings to exceed a small query.max_memory cap.
	var lines strings.Builder
	pad := strings.Repeat("x", 128)
	for i := 0; i < 4000; i++ {
		fmt.Fprintf(&lines, `{"timestamp":"2026-05-01T12:00:00Z","svc":"svc-%02d","k":"key-%06d-%s","v":%d}`+"\n", i%4, i, pad, i)
	}
	ingestNDJSON(t, srv.Addr(), "main", lines.String())
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// Capture baseline results under a generous limit.
	statsQ := `source=main | stats count() by k`
	subqueryQ := `source=main | where k IN [source=main | fields k] | stats count()`
	sortQ := `source=main | sort k | fields k`

	baselineCode, baselineResp := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q,"limit":10}`, statsQ))
	if baselineCode != http.StatusOK {
		t.Fatalf("baseline stats query failed: status=%d resp=%v", baselineCode, baselineResp)
	}
	subCode, subResp := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, subqueryQ))
	if subCode != http.StatusOK {
		t.Fatalf("baseline subquery failed: status=%d resp=%v", subCode, subResp)
	}

	// Enforce a tight query.max_memory cap (128 KiB) via config reload.
	cfg := config.DefaultConfig()
	cfg.Query.MaxMemory = 128 << 10
	srv.ReloadConfig(cfg)

	checkLimitError := func(t *testing.T, label string, code int, resp map[string]interface{}, wantOp string) {
		t.Helper()
		if code != http.StatusUnprocessableEntity {
			t.Fatalf("%s: status = %d, want 422 (resp=%v)", label, code, resp)
		}
		errObj, _ := resp["error"].(map[string]interface{})
		if errObj == nil {
			t.Fatalf("%s: missing error object: %v", label, resp)
		}
		if errObj["code"] != string(ErrCodeQueryMemoryLimit) {
			t.Fatalf("%s: code = %v, want %s", label, errObj["code"], ErrCodeQueryMemoryLimit)
		}
		msg, _ := errObj["message"].(string)
		if !strings.Contains(msg, "128kb") || !strings.Contains(msg, "query.max_memory") {
			t.Fatalf("%s: message = %q, want limit and setting name", label, msg)
		}
		if wantOp != "" && !strings.Contains(msg, wantOp) {
			t.Fatalf("%s: message = %q, want op %q", label, msg, wantOp)
		}
	}

	// 1. Inline aggregation query over the limit fails with QUERY_MEMORY_LIMIT.
	code, resp := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, statsQ))
	checkLimitError(t, "inline stats", code, resp, "stats")

	// 2. Inline subquery over the limit fails with QUERY_MEMORY_LIMIT.
	code, resp = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, subqueryQ))
	checkLimitError(t, "inline subquery", code, resp, "")

	// 3. Inline sort over the limit fails with QUERY_MEMORY_LIMIT.
	code, resp = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, sortQ))
	checkLimitError(t, "inline sort", code, resp, "")

	// 3b. Inline dc() over the limit fails with QUERY_MEMORY_LIMIT.
	code, resp = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", `{"q":"source=main | stats dc(k)"}`)
	checkLimitError(t, "inline dc", code, resp, "stats")

	// 3c. Inline join over the limit fails with QUERY_MEMORY_LIMIT.
	code, resp = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", `{"q":"source=main | head 10 | join type=inner left=l right=r on l.k = r.k [source=main | fields k, svc]"}`)
	checkLimitError(t, "inline join", code, resp, "")

	// 3d. Large literal IN list over the limit fails with QUERY_MEMORY_LIMIT.
	var litIn strings.Builder
	litIn.WriteString(`source=main | where k IN (`)
	for i := 0; i < 1500; i++ {
		if i > 0 {
			litIn.WriteByte(',')
		}
		fmt.Fprintf(&litIn, `"key-%06d-%s"`, i, pad)
	}
	litIn.WriteString(`) | stats count()`)
	code, resp = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, litIn.String()))
	checkLimitError(t, "literal IN list", code, resp, "")

	// 4. Background job over the limit ends in status="error" with QUERY_MEMORY_LIMIT.
	code, resp = call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q,"wait":0}`, statsQ))
	if code != http.StatusAccepted {
		t.Fatalf("submit job status = %d, want 202 (resp=%v)", code, resp)
	}
	jobID := resp["data"].(map[string]interface{})["job_id"].(string)
	deadline := time.Now().Add(10 * time.Second)
	for {
		jCode, jResp := call(t, "GET", fmt.Sprintf("http://%s/api/v1/query/jobs/%s", srv.Addr(), jobID), "")
		if jCode != http.StatusOK {
			t.Fatalf("get job status = %d resp=%v", jCode, jResp)
		}
		d := jResp["data"].(map[string]interface{})
		if d["status"] == "running" {
			if time.Now().After(deadline) {
				t.Fatalf("job %s stayed running", jobID)
			}
			time.Sleep(10 * time.Millisecond)

			continue
		}
		if d["status"] != "error" {
			t.Fatalf("job status = %v, want error (data=%v)", d["status"], d)
		}
		jErr, _ := d["error"].(map[string]interface{})
		if jErr == nil || jErr["code"] != string(ErrCodeQueryMemoryLimit) {
			t.Fatalf("job error = %v, want %s", d["error"], ErrCodeQueryMemoryLimit)
		}
		msg, _ := jErr["message"].(string)
		if !strings.Contains(msg, "128kb") || !strings.Contains(msg, "query.max_memory") {
			t.Fatalf("job error message = %q, want limit and setting name", msg)
		}

		break
	}

	// 5. Server stays healthy: while over-limit queries fail, a concurrent small
	// query and concurrent ingest both succeed cleanly.
	var wg sync.WaitGroup
	errs := make(chan error, 3)

	wg.Add(1)
	go func() {
		defer wg.Done()
		c, r := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, statsQ))
		if c != http.StatusUnprocessableEntity {
			errs <- fmt.Errorf("over-limit query returned %d: %v", c, r)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		c, r := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", `{"q":"source=main | stats count()"}`)
		if c != http.StatusOK {
			errs <- fmt.Errorf("concurrent small query failed: %d %v", c, r)
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
			"http://"+srv.Addr()+"/api/v1/ingest?index=main",
			strings.NewReader(`{"timestamp":"2026-05-01T12:00:01Z","svc":"svc-live","k":"live-row","v":1}`+"\n"))
		if err != nil {
			errs <- err

			return
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			errs <- err

			return
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			errs <- fmt.Errorf("concurrent ingest status = %d", resp.StatusCode)
		}
	}()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// 6. Under a generous limit, results match unlimited (query.max_memory=0) exactly.
	cfg.Query.MaxMemory = 64 << 20
	srv.ReloadConfig(cfg)
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}
	okCode, okResp := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, subqueryQ))
	if okCode != http.StatusOK {
		t.Fatalf("post-reload subquery failed: %d %v", okCode, okResp)
	}
	cfg.Query.MaxMemory = 0
	srv.ReloadConfig(cfg)
	unlimCode, unlimResp := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, subqueryQ))
	if unlimCode != http.StatusOK {
		t.Fatalf("unlimited subquery failed: %d %v", unlimCode, unlimResp)
	}
	gotRows, _ := json.Marshal(okResp["data"])
	wantRows, _ := json.Marshal(unlimResp["data"])
	if string(gotRows) != string(wantRows) {
		t.Fatalf("under-limit result mismatch:\ngot:  %s\nwant: %s", gotRows, wantRows)
	}
}

func TestQueryTotalMemory_ConcurrentStatsAdmissionWaitAnd429(t *testing.T) {
	t.Parallel()
	const totalCap int64 = 6 << 20 // 6 MiB query.max_total_memory
	srv, stop := startTestServerWithConfig(t, Config{
		Query: config.QueryConfig{
			MaxConcurrent:  8,
			MaxQueued:      16,
			QueueTimeout:   config.Duration(250 * time.Millisecond),
			MaxMemory:      16 << 20, // individual cap higher than totalCap
			MaxTotalMemory: config.ByteSize(totalCap),
		},
	})
	defer stop()

	// Seed high-cardinality trace_id events for 4x concurrent stats count() by trace_id | stats count().
	var lines strings.Builder
	pad := strings.Repeat("t", 96)
	for i := range 6000 {
		fmt.Fprintf(&lines, `{"timestamp":"2026-05-01T12:00:00Z","trace_id":"tr-%06d-%s","v":%d}`+"\n", i, pad, i)
	}
	ingestNDJSON(t, srv.Addr(), "logs", lines.String())
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	base := "http://" + srv.Addr()
	qp := srv.RootPool().Query
	if got := qp.Limit(); got != totalCap {
		t.Fatalf("QueryPool.Limit() = %d, want %d", got, totalCap)
	}
	if got := qp.ElasticLimit(); got != totalCap {
		t.Fatalf("QueryPool.ElasticLimit() = %d, want fixed %d", got, totalCap)
	}

	// 1. Visibility: /api/v1/status, /api/v1/stats, and /metrics report query_memory_used_bytes & query_memory_limit_bytes.
	statusData := getData(t, base+"/api/v1/status")
	if statusData["query_memory_limit_bytes"] != float64(totalCap) {
		t.Fatalf("/api/v1/status query_memory_limit_bytes = %v, want %d", statusData["query_memory_limit_bytes"], totalCap)
	}
	if _, ok := statusData["query_memory_used_bytes"].(float64); !ok {
		t.Fatalf("/api/v1/status missing query_memory_used_bytes: %v", statusData)
	}
	statsData := getData(t, base+"/api/v1/stats")
	if statsData["query_memory_limit_bytes"] != float64(totalCap) {
		t.Fatalf("/api/v1/stats query_memory_limit_bytes = %v, want %d", statsData["query_memory_limit_bytes"], totalCap)
	}
	resp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metricsRaw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	metricsBody := string(metricsRaw)
	for _, want := range []string{
		"lynxdb_query_memory_used_bytes",
		"lynxdb_query_memory_limit_bytes",
		"lynxdb_query_memory_elastic_limit_bytes",
	} {
		if !strings.Contains(metricsBody, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}

	// 2. 4x concurrent stats count() by trace_id | stats count() stay strictly bounded by query.max_total_memory.
	stopObs := make(chan struct{})
	obsDone := make(chan struct{})
	var maxObserved atomic.Int64
	go func() {
		defer close(obsDone)
		for {
			select {
			case <-stopObs:
				return
			default:
				u := qp.Used()
				for prev := maxObserved.Load(); u > prev; prev = maxObserved.Load() {
					if maxObserved.CompareAndSwap(prev, u) {
						break
					}
				}
			}
		}
	}()

	const statsQ = `source=logs | stats count() by trace_id | stats count()`
	var wg sync.WaitGroup
	var okCount, totalLimitCount atomic.Int32
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, body := call(t, "POST", base+"/api/v1/query", fmt.Sprintf(`{"q":%q}`, statsQ))
			switch code {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusUnprocessableEntity:
				errObj, _ := body["error"].(map[string]any)
				msg, _ := errObj["message"].(string)
				if errObj["code"] == string(ErrCodeQueryMemoryLimit) && strings.Contains(msg, "query.max_total_memory") {
					totalLimitCount.Add(1)
				} else {
					t.Errorf("unexpected 422 response: %v", body)
				}
			case http.StatusTooManyRequests:
				// Admitted or rejected by memory pressure is also bounded.
			default:
				t.Errorf("unexpected status %d: %v", code, body)
			}
		}()
	}
	wg.Wait()
	close(stopObs)
	<-obsDone

	if peak := maxObserved.Load(); peak > totalCap {
		t.Fatalf("observed QueryPool.Used() = %d exceeded query.max_total_memory %d", peak, totalCap)
	}
	if qp.Used() != 0 {
		t.Fatalf("QueryPool.Used() after 4 concurrent queries = %d, want 0", qp.Used())
	}
	if okCount.Load()+totalLimitCount.Load() == 0 {
		t.Fatal("expected at least one query to complete or report query.max_total_memory")
	}

	// 3. Admission wait-then-admit when QueryPool > 90% drops below 85%.
	hold := totalCap * 92 / 100
	if err := qp.Reserve(hold); err != nil {
		t.Fatal(err)
	}
	admitCode := make(chan int, 1)
	go func() {
		code, _ := call(t, "POST", base+"/api/v1/query", `{"q":"source=logs | stats count()"}`)
		admitCode <- code
	}()
	deadline := time.Now().Add(time.Second)
	for srv.db.QueuedQueries() < 1 {
		if time.Now().After(deadline) {
			qp.Release(hold)
			t.Fatal("expected query to wait in queue above 90% query.max_total_memory")
		}
		time.Sleep(time.Millisecond)
	}
	qp.Release(hold)
	if got := <-admitCode; got != http.StatusOK {
		t.Fatalf("wait-then-admit status = %d, want 200", got)
	}

	// 4. Admission timeout under >90% memory pressure returns 429 + Retry-After naming query.max_total_memory
	// across all execution entry points: POST/GET /query, /query/stream, /query/explain?analyze=true, /fields/{name}/values, /histogram.
	if err := qp.Reserve(hold); err != nil {
		t.Fatal(err)
	}
	defer qp.Release(hold)

	endpoints := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{"POST /query", "POST", "/api/v1/query", `{"q":"source=logs | stats count()"}`},
		{"GET /query", "GET", "/api/v1/query?q=" + url.QueryEscape("source=logs | stats count()"), ""},
		{"POST /query/stream", "POST", "/api/v1/query/stream", `{"q":"source=logs | head 1"}`},
		{"GET /query/explain?analyze=true", "GET", "/api/v1/query/explain?analyze=true&q=" + url.QueryEscape("source=logs | stats count()"), ""},
		{"GET /fields/{name}/values", "GET", "/api/v1/fields/trace_id/values?index=logs", ""},
		{"GET /histogram", "GET", "/api/v1/histogram?index=logs&from=2026-05-01T11:00:00Z&to=2026-05-01T13:00:00Z", ""},
	}
	// Run all 6 endpoint timeout assertions concurrently so step 4 waits one
	// QueueTimeout interval instead of six sequential intervals.
	t.Run("timeout_endpoints", func(t *testing.T) {
		for _, ep := range endpoints {
			t.Run(ep.name, func(t *testing.T) {
				t.Parallel()
				code, headers, raw := send(t, ep.method, base+ep.path, "", ep.body)
				if code != http.StatusTooManyRequests {
					t.Fatalf("%s: status = %d, want 429 (body=%s)", ep.name, code, raw)
				}
				if headers.Get("Retry-After") == "" {
					t.Fatalf("%s: missing Retry-After header", ep.name)
				}
				if !strings.Contains(raw, "query.max_total_memory") || !strings.Contains(raw, "running queries hold") {
					t.Fatalf("%s: body = %s, want query.max_total_memory usage message", ep.name, raw)
				}
			})
		}
	})

	// 5. Hot-reload query.max_total_memory adjusts QueryPool.Limit() live without restart.
	srv.cfgMu.RLock()
	updated := *srv.runtimeCfg
	srv.cfgMu.RUnlock()
	updated.Query.MaxTotalMemory = 12 << 20
	restartRequired, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}
	if slices.Contains(restartRequired, "query.max_total_memory") {
		t.Fatalf("query.max_total_memory should hot-reload, got restartRequired=%v", restartRequired)
	}
	if got := qp.Limit(); got != 12<<20 {
		t.Fatalf("QueryPool.Limit() after reload = %d, want 12 MiB", got)
	}
}
