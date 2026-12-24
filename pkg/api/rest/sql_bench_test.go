package rest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func setupHTTPQueryBenchServer(b *testing.B, numEvents int) *Server {
	b.Helper()
	srv, err := NewServer(Config{
		Addr:    "127.0.0.1:0",
		DataDir: b.TempDir(),
		Logger:  slog.New(slog.DiscardHandler),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		srv.closeDB()
	})

	baseTS := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var buf bytes.Buffer
	for i := range numEvents {
		fmt.Fprintf(&buf, `{"_time":"%s","host":"prod-web-%02d","status":%d,"region":"eu-north-%d","latency_ms":%.2f}`+"\n",
			baseTS.Add(time.Duration(i)*time.Millisecond).Format(time.RFC3339Nano),
			i%32,
			200+(i%5)*100,
			i%3,
			1.5+float64(i%200)*0.25,
		)
	}
	if _, err := srv.DB().AppendLines("hits", buf.Bytes()); err != nil {
		b.Fatal(err)
	}
	if err := srv.DB().Sync(); err != nil {
		b.Fatal(err)
	}
	return srv
}

type benchResponseWriter struct {
	header http.Header
	code   int
	bytes  int64
}

func (d *benchResponseWriter) Header() http.Header { return d.header }
func (d *benchResponseWriter) WriteHeader(code int) {
	d.code = code
}
func (d *benchResponseWriter) Write(p []byte) (int, error) {
	d.bytes += int64(len(p))
	return len(p), nil
}

func BenchmarkHTTPQuery_PPL_vs_SQL_vs_CHHTTP(b *testing.B) {
	srv := setupHTTPQueryBenchServer(b, 50_000)
	h := srv.httpServer.Handler

	cases := []struct {
		name        string
		method      string
		target      string
		contentType string
		body        string
	}{
		{
			name:        "PPL_POST_query",
			method:      http.MethodPost,
			target:      "/api/v1/query",
			contentType: "application/json",
			body:        `{"q":"source=hits | where status >= 400 | stats count() as cnt, avg(latency_ms) as avg_lat by host | sort - cnt","no_cache":true}`,
		},
		{
			name:        "SQL_POST_sql",
			method:      http.MethodPost,
			target:      "/api/v1/sql",
			contentType: "application/json",
			body:        `{"query":"SELECT host, count(*) AS cnt, avg(latency_ms) AS avg_lat FROM hits WHERE status >= 400 GROUP BY host ORDER BY cnt DESC","no_cache":true}`,
		},
		{
			name:        "CHHTTP_JSONCompact",
			method:      http.MethodPost,
			target:      "/ch?default_format=JSONCompact",
			contentType: "text/plain",
			body:        `SELECT host, count(*) AS cnt, avg(latency_ms) AS avg_lat FROM hits WHERE status >= 400 GROUP BY host ORDER BY cnt DESC`,
		},
		{
			name:        "CHHTTP_TabSeparated",
			method:      http.MethodPost,
			target:      "/ch?default_format=TabSeparated",
			contentType: "text/plain",
			body:        `SELECT host, count(*) AS cnt, avg(latency_ms) AS avg_lat FROM hits WHERE status >= 400 GROUP BY host ORDER BY cnt DESC`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			bodyBytes := []byte(tc.body)
			var w benchResponseWriter
			w.header = make(http.Header, 8)
			ctx := context.Background()

			// Sanity check once before timing.
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.target, bytes.NewReader(bodyBytes))
			req.Header.Set("Content-Type", tc.contentType)
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("%s returned %d: %s", tc.name, rec.Code, rec.Body.String())
			}

			for b.Loop() {
				clear(w.header)
				w.code = 0
				w.bytes = 0
				r, _ := http.NewRequestWithContext(ctx, tc.method, "http://localhost"+tc.target, bytes.NewReader(bodyBytes))
				r.Header.Set("Content-Type", tc.contentType)
				h.ServeHTTP(&w, r)
				if w.code != 0 && w.code != http.StatusOK {
					b.Fatalf("status=%d", w.code)
				}
			}
			_ = io.Discard
		})
	}
}
