package rest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type streamBenchResponseWriter struct {
	header  http.Header
	code    int
	bytes   int64
	started time.Time
	ttfb    time.Duration
}

func (w *streamBenchResponseWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *streamBenchResponseWriter) WriteHeader(code int) { w.code = code }

func (w *streamBenchResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	if w.bytes == 0 && len(p) > 0 {
		w.ttfb = time.Since(w.started)
	}
	w.bytes += int64(len(p))
	return len(p), nil
}

func (w *streamBenchResponseWriter) Flush() {}

func BenchmarkHandleQueryStream(b *testing.B) {
	srv, err := NewServer(Config{
		Addr:    "127.0.0.1:0",
		DataDir: b.TempDir(),
		Logger:  testLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer srv.DB().Close()

	const (
		numParts    = 4
		rowsPerPart = 16384
	)
	baseT := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	payload := strings.Repeat("x", 128)
	for p := 0; p < numParts; p++ {
		var sb strings.Builder
		for i := 0; i < rowsPerPart; i++ {
			ts := baseT.Add(time.Duration(p)*24*time.Hour + time.Duration(i)*time.Millisecond)
			fmt.Fprintf(&sb, "{\"_time\":%q,\"host\":\"web-%02d\",\"status\":%d,\"msg\":%q}\n",
				ts.Format(time.RFC3339Nano), i%16, 200+(i%5), payload)
		}
		if _, err := srv.DB().AppendObjects("main", []byte(sb.String())); err != nil {
			b.Fatal(err)
		}
		if err := srv.DB().Sync(); err != nil {
			b.Fatal(err)
		}
	}

	const body = `{"q":"source=main | fields _time, host, status, msg"}`

	var totalTTFB time.Duration
	var iters int64
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query/stream", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := &streamBenchResponseWriter{started: time.Now()}
		srv.handleQueryStream(w, req)
		if w.code != http.StatusOK || w.bytes == 0 {
			b.Fatalf("status=%d bytes=%d", w.code, w.bytes)
		}
		totalTTFB += w.ttfb
		iters++
	}
	if iters > 0 {
		b.ReportMetric(float64(totalTTFB.Nanoseconds())/float64(iters), "ttfb-ns/op")
	}
}
