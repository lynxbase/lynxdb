package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestHTTPMetricsRoutes(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig().Ingest
	cfg.OTLP.HTTPListen = "127.0.0.1:0"
	srv, _, root, stop := startAuthServerWithConfig(t, Config{Ingest: cfg})
	defer stop()
	base := "http://" + srv.Addr()
	token := "Bearer " + root
	for _, req := range []struct {
		method, path, auth string
		status             int
	}{
		{"GET", "/health", "", 200},
		{"GET", "/ready", "", 200},
		{"GET", "/metrics", "", 200},
		{"GET", "/api/v1/query/jobs/private-one", token, 404},
		{"GET", "/api/v1/query/jobs/private-two", token, 404},
		{"GET", "/api/v1/query/jobs/private-three", "", 401},
		{"POST", "/private-index/_bulk", "", 401},
		{"HEAD", "/private-index", token, 200},
		{"PRIVATE-ONE", "/private-one", token, 404},
		{"PRIVATE-TWO", "/private-two", token, 404},
	} {
		if got, _, _ := send(t, req.method, base+req.path, req.auth, ""); got != req.status {
			t.Fatalf("%s %s: got %d, want %d", req.method, req.path, got, req.status)
		}
	}
	if got, _, _ := send(t, "POST", "http://"+srv.OTLPHTTPAddr()+"/v1/logs", "", ""); got != 401 {
		t.Fatalf("OTLP status %d, want 401", got)
	}
	_, _, body := send(t, "GET", base+"/metrics", "", "")
	if strings.Contains(strings.ToLower(body), "private-") {
		t.Fatal("request path or arbitrary method leaked into metrics")
	}
	for _, want := range []string{
		`lynxdb_http_requests_total{method="GET",route="/health",status="200"} 1`,
		`lynxdb_http_requests_total{method="GET",route="/ready",status="200"} 1`,
		`lynxdb_http_requests_total{method="GET",route="/metrics",status="200"} 1`,
		`lynxdb_http_requests_total{method="GET",route="/api/v1/query/jobs/{id}",status="404"} 2`,
		`lynxdb_http_requests_total{method="GET",route="/api/v1/query/jobs/{id}",status="401"} 1`,
		`lynxdb_http_requests_total{method="POST",route="/{index}/_bulk",status="401"} 1`,
		`lynxdb_http_requests_total{method="HEAD",route="/{index}",status="200"} 1`,
		`lynxdb_http_requests_total{method="OTHER",route="unmatched",status="404"} 2`,
		`lynxdb_http_requests_total{method="POST",route="/v1/logs",status="401"} 1`,
		`lynxdb_http_request_duration_seconds_count{route="/api/v1/query/jobs/{id}"} 3`,
		`lynxdb_http_requests_in_flight 1`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
}

func TestHTTPMetricsRecovery(t *testing.T) {
	t.Parallel()
	pm := NewPrometheusMetrics()
	m := newHTTPMetrics(pm)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /panic", func(w http.ResponseWriter, r *http.Request) { panic("before response") })
	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("row\n"))
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		panic("after response")
	})
	handler := m.observe(mux, RecoveryMiddleware(nil, LoggingMiddleware(testLogger(), mux)))
	for _, path := range []string{"/panic", "/stream"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if path == "/stream" && !w.Flushed {
			t.Fatal("stream was not flushed")
		}
	}
	metrics := gatherMetrics(t, pm)
	assertCounterVecLabelValue(t, metrics, "lynxdb_http_requests_total", "status", "500", 1)
	assertCounterVecLabelValue(t, metrics, "lynxdb_http_requests_total", "status", "200", 1)
	if n := metrics["lynxdb_http_requests_in_flight"].GetMetric()[0].GetGauge().GetValue(); n != 0 {
		t.Errorf("%v requests in flight after recovery", n)
	}
}
