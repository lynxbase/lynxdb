package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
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
