package rest

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestQueryMetricsAdmission(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServerWithConfig(t, Config{Query: config.QueryConfig{MaxConcurrent: 1}})
	defer stop()
	ingestTestEvents(t, srv.Addr(), 1, 1)
	base := "http://" + srv.Addr() + "/api/v1/query"
	running := func() float64 {
		return gatherMetrics(t, srv.promMetrics)["lynxdb_queries_running"].GetMetric()[0].GetGauge().GetValue()
	}
	compiled, err := query.Compile("source=main")
	if err != nil {
		t.Fatal(err)
	}
	// Hold the only query slot until the three requests have answered.
	err = srv.db.QueryInto(t.Context(), compiled, database.QueryOptions{}, func(*columnar.Result) {
		if got := running(); got != 1 {
			t.Errorf("running queries during read = %g, want 1", got)
		}
		for range 3 {
			if status, body := call(t, "POST", base, `{"q":"source=main"}`); status != http.StatusTooManyRequests {
				t.Fatalf("concurrent query: %d %v", status, body)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := running(); got != 0 {
		t.Errorf("running queries after read = %g, want 0", got)
	}
	if status, body := call(t, "POST", base, `{"q":"stats count()"}`); status != http.StatusBadRequest {
		t.Fatalf("syntax error: %d %v", status, body)
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_http_requests_total", "status", "429", 3)
	assertCounterVecLabelValue(t, m, "lynxdb_http_requests_total", "status", "400", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "TOO_MANY_REQUESTS", 3)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "SYNTAX_ERROR", 1)
	assertCounterValue(t, m, "lynxdb_query_errors_total", 0)
}

func TestQueryMetricsCountOnlyRejectedQueries(t *testing.T) {
	t.Parallel()
	srv, stop := startTestServer(t)
	defer stop()
	base := "http://" + srv.Addr() + "/api/v1/query"
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "", "", 400},
		{"POST", "/stream", "{", 400},
		{"GET", "/explain", "", 400},
		{"GET", "/explain?q=stats+count()", "", 200},
		{"GET", "/jobs/unknown", "", 404},
	} {
		if status, _, body := send(t, tc.method, base+tc.path, "", tc.body); status != tc.status {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, status, body)
		}
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "VALIDATION_ERROR", 2)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "INVALID_JSON", 1)
	assertCounterValue(t, m, "lynxdb_query_rejections_total", 3)
}

func TestQueryMetricsCompressedRejections(t *testing.T) {
	t.Parallel()
	var cfg Config
	cfg.Ingest.Limits.MaxDecompressedBodyBytes = 1024
	srv, stop := startTestServerWithConfig(t, cfg)
	defer stop()
	post := func(body string) int {
		t.Helper()
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		if _, err := gz.Write([]byte(body)); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequest("POST", "http://"+srv.Addr()+"/api/v1/query", &buf)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Encoding", "gzip")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if status := post(`{"q":"stats count()"}`); status != 400 {
		t.Fatalf("syntax error status = %d", status)
	}
	if status := post(strings.Repeat("x", 1025)); status != 413 {
		t.Fatalf("oversized body status = %d", status)
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "SYNTAX_ERROR", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "REQUEST_BODY_TOO_LARGE", 1)
	assertCounterValue(t, m, "lynxdb_query_rejections_total", 2)
}

func TestQueryMetricsMiddlewareRejections(t *testing.T) {
	t.Parallel()
	srv, _, root, stop := startAuthServerWithConfig(t, Config{HTTP: config.HTTPConfig{RateLimit: 1}})
	defer stop()
	endpoint := "http://" + srv.Addr() + "/api/v1/query/explain?q=source%3Dmain"
	if status, _, _ := send(t, "GET", endpoint, "", ""); status != http.StatusUnauthorized {
		t.Fatalf("anonymous query: %d", status)
	}
	for range 8 {
		status, _, body := send(t, "GET", endpoint, "Bearer "+root, "")
		if status == http.StatusTooManyRequests {
			break
		}
		if status != http.StatusOK {
			t.Fatalf("authenticated query: %d %s", status, body)
		}
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "AUTH_REQUIRED", 1)
	assertCounterVecLabelValue(t, m, "lynxdb_query_rejections_total", "reason", "RATE_LIMITED", 1)
	assertCounterValue(t, m, "lynxdb_query_rejections_total", 2)
}
