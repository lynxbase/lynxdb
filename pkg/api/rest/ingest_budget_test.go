package rest

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestIngestBufferFullProtocolResponsesAndMetrics(t *testing.T) {
	t.Parallel()
	const capBytes int64 = 128 << 10 // 128 KiB shared ingest pool
	root := mem.NewRootPool(16 << 20)
	root.ConfigureIngestLimit(capBytes)

	srv, err := NewServer(Config{
		Addr:     "127.0.0.1:0",
		DataDir:  t.TempDir(),
		RootPool: root,
		Logger:   testLogger(),
		Ingest: config.IngestConfig{
			MaxBufferBytes:    config.ByteSize(capBytes),
			BufferWaitTimeout: config.Duration(40 * time.Millisecond),
			ESCompat:          config.ESCompatConfig{Enabled: true, AdvertisedVersion: "8.15.0", ClusterName: "lynxdb"},
			SplunkHEC:         config.SplunkHECConfig{Enabled: true},
		},
		Storage: config.StorageConfig{FlushInterval: config.Duration(time.Hour)},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.db.Close()

	// Pin the entire ingest pool to deterministically trigger wait-timeout 429s.
	rel, err := srv.db.IngestBudget().Reserve(t.Context(), "pin", capBytes)
	if err != nil {
		t.Fatalf("pin ingest pool: %v", err)
	}
	defer rel()

	handler := srv.httpServer.Handler

	// 1. Native /api/v1/ingest -> 429 TOO_MANY_REQUESTS + Retry-After.
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=native", strings.NewReader(`{"msg":"hello"}`+"\n"))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("/api/v1/ingest status = %d, want 429; body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatal("/api/v1/ingest missing Retry-After header")
		}
		var body struct{ Error errorBody }
		if err := json.NewDecoder(rec.Body).Decode(&body); err != nil || body.Error.Code != ErrCodeTooManyRequests {
			t.Fatalf("/api/v1/ingest body = %+v, err=%v", body, err)
		}
	}

	// 2. Native /api/v1/ingest/raw -> 429 TOO_MANY_REQUESTS + Retry-After.
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest/raw?index=raw", strings.NewReader("raw log line\n"))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("/api/v1/ingest/raw status = %d, want 429; body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatal("/api/v1/ingest/raw missing Retry-After header")
		}
	}

	// 3. Splunk HEC /services/collector/event -> 429 TOO_MANY_REQUESTS + Retry-After.
	{
		req := httptest.NewRequest(http.MethodPost, "/services/collector/event", strings.NewReader(`{"event":"hec test"}`+"\n"))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("HEC status = %d, want 429; body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatal("HEC missing Retry-After header")
		}
	}

	// 4. Elasticsearch /_bulk -> HTTP 429 + Retry-After + es_rejected_execution_exception.
	{
		bulkBody := "{\"index\":{\"_index\":\"es-idx\"}}\n{\"msg\":\"es test\"}\n"
		req := httptest.NewRequest(http.MethodPost, "/_bulk", strings.NewReader(bulkBody))
		req.Header.Set("Content-Type", "application/x-ndjson")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("ES _bulk status = %d, want 429; body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Retry-After") == "" {
			t.Fatal("ES _bulk missing Retry-After header")
		}
		var esResp struct {
			Error struct {
				Type string `json:"type"`
			} `json:"error"`
			Status int `json:"status"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&esResp); err != nil {
			t.Fatalf("decode ES error: %v", err)
		}
		if esResp.Error.Type != "es_rejected_execution_exception" || esResp.Status != http.StatusTooManyRequests {
			t.Fatalf("ES error = %+v, want es_rejected_execution_exception/429", esResp)
		}
	}

	// 5. Prometheus metrics report buffer used, limit, wait histogram, and buffer_full rejections.
	families := gatherMetrics(t, srv.promMetrics)
	if got := families["lynxdb_ingest_buffer_used_bytes"].GetMetric()[0].GetGauge().GetValue(); got != float64(capBytes) {
		t.Fatalf("lynxdb_ingest_buffer_used_bytes = %v, want %v", got, capBytes)
	}
	if got := families["lynxdb_ingest_buffer_limit_bytes"].GetMetric()[0].GetGauge().GetValue(); got != float64(capBytes) {
		t.Fatalf("lynxdb_ingest_buffer_limit_bytes = %v, want %v", got, capBytes)
	}
	assertHistogramCount(t, families, "lynxdb_ingest_buffer_wait_seconds", 4)
	assertCounterVecLabelValue(t, families, "lynxdb_ingest_rejected_total", "reason", "buffer_full", 4)

	// 6. Hot-reload ingest.max_buffer_bytes raises the pool limit live without restart.
	updated := *srv.runtimeCfg
	updated.Ingest.MaxBufferBytes = config.ByteSize(4 << 20)
	updated.Ingest.BufferWaitTimeout = config.Duration(2 * time.Second)
	restartRequired, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}
	if slices.Contains(restartRequired, "ingest.max_buffer_bytes") || slices.Contains(restartRequired, "ingest.buffer_wait_timeout") {
		t.Fatalf("ingest buffer settings should hot-reload, got restartRequired=%v", restartRequired)
	}
	if got := root.Ingest.Limit(); got != 4<<20 {
		t.Fatalf("after reload Ingest.Limit() = %d, want 4 MiB", got)
	}

	// Now ingest succeeds with the raised limit.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=native", bytes.NewReader([]byte(`{"msg":"ok"}`+"\n")))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ingest after reload status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
}

func TestIngestMaxIndexesEnforcement(t *testing.T) {
	t.Parallel()
	srv, err := NewServer(Config{
		DataDir: t.TempDir(),
		Logger:  testLogger(),
		Ingest: config.IngestConfig{
			MaxIndexes: 2,
			ESCompat:   config.ESCompatConfig{Enabled: true, AdvertisedVersion: "8.15.0", ClusterName: "lynxdb"},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.db.Close()
	handler := srv.httpServer.Handler

	for _, idx := range []string{"idx1", "idx2"} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index="+idx, strings.NewReader(`{"n":1}`+"\n"))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("ingest %s status = %d, want 200", idx, rec.Code)
		}
	}

	// Third index fails with 429 on native ingest, ES _bulk, and PUT /api/v1/indexes.
	{
		req := httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index=idx3", strings.NewReader(`{"n":1}`+"\n"))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("native 3rd index status = %d, want 429", rec.Code)
		}
	}
	{
		req := httptest.NewRequest(http.MethodPut, "/api/v1/indexes/idx3", http.NoBody)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("PUT 3rd index status = %d, want 429", rec.Code)
		}
	}
	{
		bulkBody := "{\"index\":{\"_index\":\"idx3\"}}\n{\"n\":1}\n"
		req := httptest.NewRequest(http.MethodPost, "/_bulk", strings.NewReader(bulkBody))
		req.Header.Set("Content-Type", "application/x-ndjson")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("ES _bulk 3rd index status = %d, want 429", rec.Code)
		}
	}
}

func TestPartBackpressureResponsesAndReload(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Ingest.MaxParts = 1
	cfg.Ingest.BackpressureWaitTimeout = config.Duration(time.Millisecond)
	cfg.Ingest.ESCompat.Enabled = true
	cfg.Ingest.SplunkHEC.Enabled = true
	srv, err := NewServer(Config{DataDir: t.TempDir(), Logger: testLogger(), Ingest: cfg.Ingest, RuntimeConfig: cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.db.Close()
	if _, err := srv.db.AppendLines("seed", []byte("seed\n")); err != nil {
		t.Fatal(err)
	}
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}
	post := func(path, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-ndjson")
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, r)
		return w
	}
	for path, body := range map[string]string{
		"/api/v1/ingest":            "{\"msg\":\"test\"}\n",
		"/api/v1/ingest/raw":        "test\n",
		"/services/collector/event": "{\"event\":\"test\"}\n",
		"/_bulk":                    "{\"index\":{\"_index\":\"logs\"}}\n{\"msg\":\"test\"}\n",
	} {
		w := post(path, body)
		if w.Code != 429 || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), "max_parts") {
			t.Fatalf("%s: %d %v %s", path, w.Code, w.Header(), w.Body.String())
		}
		if path == "/_bulk" && !strings.Contains(w.Body.String(), "es_rejected_execution_exception") {
			t.Fatal(w.Body.String())
		}
	}
	families := gatherMetrics(t, srv.promMetrics)
	assertHistogramCount(t, families, "lynxdb_ingest_backpressure_wait_seconds", 4)
	assertCounterVecLabelValue(t, families, "lynxdb_ingest_rejected_total", "reason", "max_parts", 4)
	updated := *srv.runtimeCfg
	updated.Ingest.MaxParts = 0
	if _, err := srv.ReloadConfig(&updated); err != nil {
		t.Fatal(err)
	}
	if w := post("/api/v1/ingest", "{\"msg\":\"ok\"}\n"); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
}

func TestPrepareServerPreservesDefaultBackpressureWaitTimeout(t *testing.T) {
	t.Parallel()
	want := config.DefaultConfig().Ingest.BackpressureWaitTimeout
	if want <= 0 {
		t.Fatalf("expected non-zero default BackpressureWaitTimeout, got %v", want)
	}
	for _, tc := range []struct {
		name   string
		ingest config.IngestConfig
	}{
		{"partial", config.IngestConfig{ThrottleParts: 100}},
		{"with_max_body", config.IngestConfig{MaxBodySize: 10 << 20, ThrottleParts: 100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := NewServer(Config{
				DataDir: t.TempDir(),
				Logger:  testLogger(),
				Ingest:  tc.ingest,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.db.Close()
			if got := srv.runtimeCfg.Ingest.BackpressureWaitTimeout; got != want {
				t.Fatalf("BackpressureWaitTimeout = %v, want default %v", got, want)
			}
		})
	}
}

func TestNativeIngestKeepAliveAfterBackpressure429(t *testing.T) {
	t.Parallel()
	cfg := Config{
		DataDir: t.TempDir(),
		Ingest:  config.DefaultConfig().Ingest,
		Storage: config.StorageConfig{
			FlushInterval: config.Duration(time.Hour),
			BufferBytes:   config.ByteSize(128 << 10),
			FlushBytes:    config.ByteSize(32 << 10),
		},
	}
	cfg.Ingest.MaxParts = 2
	cfg.Ingest.BackpressureWaitTimeout = config.Duration(1 * time.Millisecond)
	srv, cleanup := startTestServerWithConfig(t, cfg)
	defer cleanup()

	base := "http://" + srv.Addr()
	// Create 2 parts to saturate MaxParts and hold admission closed.
	for i := range 2 {
		body := `{"index":{}}` + "\n" + `{"id":` + string(rune('0'+i)) + `}` + "\n"
		resp, err := http.Post(base+"/shippad/_bulk", "application/x-ndjson", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		out, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("seed bulk %d: %d %s", i, resp.StatusCode, out)
		}
	}

	rawPayload := []byte("{\"id\":1}\n")
	largePayload := bytes.Repeat([]byte("{\"id\":1,\"pad\":\""+strings.Repeat("x", 1000)+"\"}\n"), 1200)
	var gzBuf, zstdBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write(rawPayload)
	_ = gw.Close()
	zw, err := zstd.NewWriter(&zstdBuf)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = zw.Write(rawPayload)
	_ = zw.Close()

	for _, tc := range []struct {
		name     string
		encoding string
		payload  []byte
	}{
		{"identity", "", rawPayload},
		{"large_multi_piece_identity", "", largePayload},
		{"gzip", "gzip", gzBuf.Bytes()},
		{"zstd", "zstd", zstdBuf.Bytes()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := &http.Transport{
				MaxIdleConns:        1,
				MaxIdleConnsPerHost: 1,
				DisableKeepAlives:   false,
			}
			defer tr.CloseIdleConnections()
			client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

			for attempt := range 4 {
				req, err := http.NewRequest(http.MethodPost, base+"/api/v1/ingest?index=lost", bytes.NewReader(tc.payload))
				if err != nil {
					t.Fatal(err)
				}
				if tc.encoding != "" {
					req.Header.Set("Content-Encoding", tc.encoding)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("attempt %d: %v", attempt, err)
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != http.StatusTooManyRequests {
					t.Fatalf("attempt %d: status %d (body=%q), want 429", attempt, resp.StatusCode, string(body))
				}
				if resp.Header.Get("Retry-After") == "" {
					t.Fatalf("attempt %d: missing Retry-After header", attempt)
				}
			}
		})
	}
}
