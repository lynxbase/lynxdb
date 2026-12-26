package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Accept lets the same workload measure the JSON/NDJSON fallback on servers
// predating native exports. The sink counts bytes without retaining results.
func BenchmarkHTTPExport(b *testing.B) {
	srv := setupHTTPQueryBenchServer(b, 50_000)
	for _, tc := range []struct{ name, path, body, accept, coding string }{
		{"head100", "", `{"q":"source=hits | head 100"}`, "", ""},
		{"page50k", "", `{"q":"source=hits","limit":50000}`, "", "zstd, gzip"},
		{"arrow", "/stream", `{"q":"source=hits | fields _time, host, status, region, latency_ms"}`, "application/vnd.apache.arrow.stream", ""},
		{"parquet", "/stream", `{"q":"source=hits | fields _time, host, status, region, latency_ms"}`, "application/vnd.apache.parquet", ""},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var bytes int64
			for b.Loop() {
				r := httptest.NewRequest(http.MethodPost, "/api/v1/query"+tc.path, strings.NewReader(tc.body))
				r.Header.Set("Content-Type", "application/json")
				if tc.accept != "" {
					r.Header.Set("Accept", tc.accept)
				}
				if tc.coding != "" {
					r.Header.Set("Accept-Encoding", tc.coding)
				}
				w := &streamBenchResponseWriter{started: time.Now()}
				srv.httpServer.Handler.ServeHTTP(w, r)
				if w.code != 200 || w.bytes == 0 || w.Header().Get("X-LynxDB-Error") != "" {
					b.Fatalf("status %d bytes %d %v", w.code, w.bytes, w.header)
				}
				bytes += w.bytes
			}
			b.ReportMetric(float64(bytes)/float64(b.N), "wire-B/op")
		})
	}
}
