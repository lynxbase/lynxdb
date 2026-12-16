package rest

import (
	"context"
	"fmt"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
)

func TestQueryTimeoutRoutes(t *testing.T) {
	srv, stop := startTestServerWithConfig(t, Config{Query: config.QueryConfig{MaxConcurrent: 1, Timeout: 1}})
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1"
	ingestTestEvents(t, srv.Addr(), 10, 1)
	const body = `{"q":"source=main"}`
	cases := []struct{ method, path, body string }{
		{"POST", "/query", body},
		{"POST", "/query", `{"q":"source=main","wait":2,"timeout":"1h"}`},
		{"GET", "/query?q=source%3Dmain", ""},
		{"POST", "/query/stream", body},
		{"GET", "/query/explain?q=source%3Dmain&analyze=true", ""},
		{"GET", "/fields/host/values", ""},
		{"GET", "/histogram", ""},
		{"POST", "/query", `{"q":"source=main","restrict":{"hide":["host"]}}`},
	}
	for _, tc := range cases {
		code, reply := call(t, tc.method, base+tc.path, tc.body)
		if code != 422 {
			t.Fatalf("%s %s: %d %v", tc.method, tc.path, code, reply)
		}
		failure := reply["error"].(map[string]any)
		msg := failure["message"].(string)
		if failure["code"] != "QUERY_TIMEOUT" {
			t.Fatal(reply)
		}
		if strings.Contains(tc.body, "restrict") {
			if msg != "restricted query timed out" {
				t.Fatalf("unredacted error: %v", reply)
			}
		} else if !strings.Contains(msg, "1ns limit of query.timeout") || !strings.Contains(msg, "ran for") {
			t.Fatal(reply)
		}
		if srv.db.ActiveQueries() != 0 {
			t.Fatal("slot still in use")
		}
	}
	// Job metrics are published by a separate waiter on Done.
	until := time.Now().Add(time.Second)
	for {
		families := gatherMetrics(t, srv.promMetrics)
		counters := families["lynxdb_query_errors_total"].GetMetric()
		if time.Now().After(until) || (len(counters) == 1 && counters[0].GetCounter().GetValue() == float64(len(cases))) {
			assertCounterVecLabelValue(t, families, "lynxdb_query_errors_total", "type", "QUERY_TIMEOUT", float64(len(cases)))
			break
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRequestTimeout(t *testing.T) {
	srv, stop := startTestServer(t)
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1/query"
	ingestTestEvents(t, srv.Addr(), 2, 1)
	for _, value := range []string{"", "0", "0s", "-1s", "false", "1ns"} {
		for _, path := range []string{"", "/stream", "?q=source%3Dmain", "/explain?analyze=true&q=source%3Dmain"} {
			method, body := "POST", fmt.Sprintf(`{"q":"source=main","timeout":%q}`, value)
			if strings.Contains(path, "?") {
				method, body = "GET", ""
				path += "&timeout=" + value
			}
			code, obj := call(t, method, base+path, body)
			if value == "1ns" {
				if code != 422 || !strings.Contains(fmt.Sprint(obj), "1ns limit of timeout") {
					t.Fatalf("%s %d %v", path, code, obj)
				}
			} else if code != 400 || obj["error"].(map[string]any)["code"] != "VALIDATION_ERROR" {
				t.Fatalf("%s %q: %d %v", path, value, code, obj)
			}
		}
	}
	for _, field := range []string{`"timeout":null`, `"timeout":1`, `"timeout":"1s","timeout":"2s"`} {
		if code, obj := call(t, "POST", base, `{"q":"source=main",`+field+`}`); code != 400 {
			t.Fatal(obj)
		}
	}
}

func TestQueryTimeoutReload(t *testing.T) {
	srv, stop := startTestServerWithConfig(t, Config{Query: config.QueryConfig{Timeout: 1}})
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1"
	ingestTestEvents(t, srv.Addr(), 2, 1)
	_, obj := call(t, "GET", base+"/config", "")
	if got := obj["data"].(map[string]any)["query"].(map[string]any)["timeout"]; got != "1ns" {
		t.Fatalf("initial timeout %v", got)
	}
	check := func(want int) {
		t.Helper()
		if code, obj := call(t, "POST", base+"/query", `{"q":"source=main"}`); code != want {
			t.Fatalf("want %d: %d %v", want, code, obj)
		}
	}
	for _, value := range []string{"0", "1ns", "0s"} {
		if code, obj := patchConfig(t, srv, fmt.Sprintf(`{"query":{"timeout":%q}}`, value)); code != 200 {
			t.Fatal(obj)
		}
		if value == "1ns" {
			check(422)
		} else {
			check(200)
		}
	}
	if code, obj := patchConfig(t, srv, `{"query":{"timeout":"-1s"}}`); code != 400 {
		t.Fatal(obj)
	}
	check(200)
	updated := *srv.runtimeCfg
	updated.Query.Timeout = 1
	if _, err := srv.ReloadConfig(&updated); err != nil {
		t.Fatal(err)
	}
	check(422)
}

func TestWaitAndExecutionTimeout(t *testing.T) {
	srv, stop := startTestServerWithConfig(t, Config{Query: config.QueryConfig{MaxConcurrent: 1, Timeout: config.Duration(100 * time.Millisecond), MaxMemory: 128 << 20}})
	defer stop()
	ingestTestEvents(t, srv.Addr(), 6000, 1)
	const q = "source=main | join left=l right=r on l.host=r.host main | stats count()"
	base := "http://" + srv.Addr() + "/api/v1/query"
	for _, wait := range []string{"0.1", "0", "0.001"} {
		code, obj := call(t, "POST", base, fmt.Sprintf(`{"q":%q,"wait":%s}`, q, wait))
		if wait == "0.1" {
			if code != 422 || !strings.Contains(fmt.Sprint(obj), "QUERY_TIMEOUT") {
				t.Fatalf("tie: %d %v", code, obj)
			}
			continue
		}
		if code != 202 {
			t.Fatalf("wait %s: %d %v", wait, code, obj)
		}
		id := obj["data"].(map[string]any)["job_id"].(string)
		j, ok := srv.db.Job(id)
		if !ok {
			t.Fatal(id)
		}
		select {
		case <-j.Done():
		case <-time.After(3 * time.Second):
			t.Fatal("job did not finish")
		}
		_, obj = call(t, "GET", base+"/jobs/"+id, "")
		data := obj["data"].(map[string]any)
		failure := data["error"].(map[string]any)
		if data["status"] != "error" || failure["code"] != "QUERY_TIMEOUT" || !strings.Contains(failure["message"].(string), "job "+id+" was canceled") {
			t.Fatal(data)
		}
	}
	// A waiting caller's deadline stops the same work before the execution limit.
	srv.db.SetQueryTimeout(time.Minute)
	for _, path := range []string{"/query", "/query/stream"} {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		req := httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(fmt.Sprintf(`{"q":%q}`, q)))
		w := httptest.NewRecorder()
		if path == "/query" {
			srv.handleQuery(w, req)
			j := srv.db.Jobs()[0]
			<-j.Done()
			if st := j.Status(); st.State != database.JobCanceled {
				t.Fatalf("disconnected: %+v", st)
			}
		} else {
			srv.handleQueryStream(w, req)
		}
		cancel()
		if srv.db.ActiveQueries() != 0 {
			t.Fatal("slot still held")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/query/stream", strings.NewReader(`{"q":"source=main"}`))
	srv.handleQueryStream(httptest.NewRecorder(), req)
	families := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, families, "lynxdb_query_errors_total", "type", "EXECUTION_ERROR", 0)
	assertCounterVecLabelValue(t, families, "lynxdb_query_errors_total", "type", "QUERY_TIMEOUT", 3)
}

func TestStreamFlushOutlastsExecutionTimeout(t *testing.T) {
	srv, stop := startTestServerWithConfig(t, Config{Query: config.QueryConfig{MaxConcurrent: 1, Timeout: config.Duration(100 * time.Millisecond)}})
	defer stop()
	ingestTestEvents(t, srv.Addr(), 2, 1)
	req := httptest.NewRequest("POST", "/query/stream", strings.NewReader(`{"q":"source=main"}`))
	w := disconnectOnFlush{httptest.NewRecorder(), func() {
		time.Sleep(110 * time.Millisecond)
		if srv.db.ActiveQueries() != 1 {
			t.Error("slot released during flush")
		}
		if code, _ := call(t, "GET", "http://"+srv.Addr()+"/api/v1/query?q="+url.QueryEscape("source=main"), ""); code != 429 {
			t.Errorf("concurrent query: %d", code)
		}
	}}
	srv.handleQueryStream(w, req)
	if w.Code != 200 || !w.Flushed || !strings.Contains(w.Body.String(), "__meta") || srv.db.ActiveQueries() != 0 {
		t.Fatal(w.Body.String())
	}
	assertCounterValue(t, gatherMetrics(t, srv.promMetrics), "lynxdb_query_errors_total", 0)
}
