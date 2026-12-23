package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestConfig_Get(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/config", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	var result map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&result)
	data := result["data"].(map[string]interface{})
	if data["log_level"] == nil {
		t.Fatal("missing log_level in config")
	}
}

func TestConfig_GetAndPatchRedactObjectStoreSecret(t *testing.T) {
	t.Parallel()
	rc := config.DefaultConfig()
	rc.Storage.ObjectStore.AccessKeyID = "AKIA_REST_TEST"
	rc.Storage.ObjectStore.SecretAccessKey = "TOP_SECRET_KEY_VALUE"

	srv, cleanup := startTestServerWithConfig(t, Config{RuntimeConfig: rc})
	defer cleanup()

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/config", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if bytes.Contains(raw, []byte("TOP_SECRET_KEY_VALUE")) {
		t.Fatalf("GET /api/v1/config leaked plaintext secret_access_key: %s", string(raw))
	}
	if !bytes.Contains(raw, []byte(config.RedactedSecret)) {
		t.Fatalf("GET /api/v1/config missing redacted placeholder %q: %s", config.RedactedSecret, string(raw))
	}

	status, patched := patchConfig(t, srv, `{"log_level": "debug"}`)
	if status != http.StatusOK {
		t.Fatalf("PATCH status = %d, want 200", status)
	}
	patchedRaw, _ := json.Marshal(patched)
	if bytes.Contains(patchedRaw, []byte("TOP_SECRET_KEY_VALUE")) {
		t.Fatalf("PATCH /api/v1/config leaked plaintext secret_access_key: %s", string(patchedRaw))
	}

	// Runtime in-memory config retains the real secret key for S3 signing.
	srv.cfgMu.RLock()
	inMemSecret := srv.runtimeCfg.Storage.ObjectStore.SecretAccessKey
	srv.cfgMu.RUnlock()
	if inMemSecret != "TOP_SECRET_KEY_VALUE" {
		t.Fatalf("runtime secret mutated during PATCH: got %q", inMemSecret)
	}
}

func TestConfig_GetReportsAuth(t *testing.T) {
	t.Parallel()
	srv, _, rootToken, cleanup := startAuthServer(t)
	defer cleanup()

	resp, err := authReq("GET", fmt.Sprintf("http://%s/api/v1/config", srv.Addr()), rootToken, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var result struct {
		Data struct {
			Auth struct {
				Enabled bool `json:"enabled"`
			} `json:"auth"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if !result.Data.Auth.Enabled {
		t.Error("auth.enabled = false, want true")
	}
}

func TestNewServer_AuthWithoutKeyStoreFails(t *testing.T) {
	t.Parallel()
	cfg := config.DefaultConfig()
	cfg.Auth.Enabled = true
	cfg.DataDir = t.TempDir()

	srv, err := NewServer(Config{Addr: "127.0.0.1:0", DataDir: cfg.DataDir, RuntimeConfig: cfg, Logger: testLogger()})
	if err == nil {
		srv.closeDB()
		t.Fatal("NewServer with auth on and no key store should fail")
	}
}

func TestConfig_Patch(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	body, _ := json.Marshal(map[string]interface{}{
		"log_level": "debug",
	})
	req, _ := http.NewRequest("PATCH", fmt.Sprintf("http://%s/api/v1/config", srv.Addr()), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	var result map[string]interface{}
	json.NewDecoder(resp.Body).Decode(&result)
	data := result["data"].(map[string]interface{})
	cfg := data["config"].(map[string]interface{})
	if cfg["log_level"] != "debug" {
		t.Fatalf("log_level: %v", cfg["log_level"])
	}
}

// patchConfig sends a PATCH /api/v1/config and returns the status and the
// decoded body.
func patchConfig(t *testing.T, srv *Server, body string) (int, map[string]interface{}) {
	t.Helper()
	req, _ := http.NewRequest("PATCH", fmt.Sprintf("http://%s/api/v1/config", srv.Addr()), strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}

	return resp.StatusCode, result
}

func TestConfig_PatchRestartRequiredRejected(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	for _, tt := range []struct{ body, field string }{
		{`{"listen": "0.0.0.0:1"}`, "listen"},
		{`{"retention": "1h"}`, "retention"},
		{`{"query": {"max_concurrent": 1}}`, "query.max_concurrent"},
		{`{"ingest": {"limits": {"max_compressed_body_bytes": "1mb"}}}`, "ingest.limits.max_compressed_body_bytes"},
		{`{"ingest": {"es_compat": {"advertised_version": "8.17.0"}}}`, "ingest.es_compat.advertised_version"},
		{`{"log_level": "debug", "auth": {"enabled": true}}`, "auth.enabled"},
	} {
		status, result := patchConfig(t, srv, tt.body)
		if status != http.StatusBadRequest {
			t.Fatalf("PATCH %s: status %d, want 400", tt.body, status)
		}
		msg, _ := result["error"].(map[string]interface{})["message"].(string)
		if !strings.Contains(msg, "startup") || !strings.Contains(msg, tt.field) {
			t.Errorf("PATCH %s: message %q, want one that names %s and says it needs a restart", tt.body, msg, tt.field)
		}
	}

	resp, err := http.Get(fmt.Sprintf("http://%s/api/v1/config", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got struct {
		Data config.Config `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Data.Listen != "127.0.0.1:0" || got.Data.LogLevel != "info" || got.Data.Auth.Enabled {
		t.Errorf("config after rejected patches: listen %q, log_level %q, auth %v", got.Data.Listen, got.Data.LogLevel, got.Data.Auth.Enabled)
	}
}

func TestConfig_PatchUnknownNestedKey(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	if status, _ := patchConfig(t, srv, `{"query": {"sync_timeot": 1}}`); status != http.StatusBadRequest {
		t.Fatalf("status: %d, want 400", status)
	}
}

func TestConfig_PatchEmpty(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	req, _ := http.NewRequest("PATCH", fmt.Sprintf("http://%s/api/v1/config", srv.Addr()), bytes.NewReader([]byte(`{}`)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Fatalf("status: %d, want 400", resp.StatusCode)
	}
}

func TestConfig_PatchAppliesLogLevel(t *testing.T) {
	t.Parallel()
	var levelVar slog.LevelVar
	levelVar.Set(slog.LevelInfo)

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: &levelVar}))
	srv, cleanup := startTestServerWithConfig(t, Config{
		Logger:   logger,
		LevelVar: &levelVar,
	})
	defer cleanup()

	body, _ := json.Marshal(map[string]interface{}{"log_level": "debug"})
	req, _ := http.NewRequest("PATCH", fmt.Sprintf("http://%s/api/v1/config", srv.Addr()), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("status: %d", resp.StatusCode)
	}

	if levelVar.Level() != slog.LevelDebug {
		t.Fatalf("levelVar = %v, want Debug — PATCH did not propagate log_level", levelVar.Level())
	}
}

func TestConfig_PatchUnknownKey(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	body, _ := json.Marshal(map[string]interface{}{
		"unknown_field": "value",
	})
	req, _ := http.NewRequest("PATCH", fmt.Sprintf("http://%s/api/v1/config", srv.Addr()), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 400 {
		t.Fatalf("status: %d, want 400", resp.StatusCode)
	}
}

func TestReloadConfigReportsStartupTimeFields(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	srv.cfgMu.RLock()
	updated := *srv.runtimeCfg
	srv.cfgMu.RUnlock()

	updated.TLS.Enabled = !updated.TLS.Enabled
	updated.Auth.Enabled = !updated.Auth.Enabled
	updated.DataDir = t.TempDir()
	updated.Storage.Partition = config.Duration(time.Hour)
	updated.Storage.FlushInterval = config.Duration(time.Second)
	updated.Storage.TimeFields = []string{"ts"}

	restartRequired, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}

	for _, field := range []string{"tls.enabled", "auth.enabled", "storage.partition", "storage.flush_interval", "storage.time_fields"} {
		found := false
		for _, got := range restartRequired {
			if got == field {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("restart_required missing %q in %v", field, restartRequired)
		}
	}
}

func TestServerTakesStorageTimeFields(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Storage: config.StorageConfig{
		Partition:  config.Duration(time.Hour),
		TimeFields: []string{"ts"},
	}})
	defer cleanup()

	ingestNDJSON(t, srv.Addr(), "main", `{"timestamp":"2020-01-01T00:00:00Z","ts":"2026-01-02T03:04:05Z"}`+"\n")

	events := queryEvents(t, srv.Addr(), `{"q":"source=main"}`)
	if len(events) != 1 {
		t.Fatalf("events: got %d, want 1", len(events))
	}
	if events[0]["_time"] != "2026-01-02T03:04:05Z" {
		t.Errorf("_time = %v, want the value of ts", events[0]["_time"])
	}
}

func TestServerAppliesMergeMemory(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Storage: config.StorageConfig{MergeMemory: 1}})
	defer cleanup()

	ingestNDJSON(t, srv.Addr(), "web", "{\"msg\":\"one\"}\n")
	status, body := call(t, http.MethodPost, "http://"+srv.Addr()+"/api/v1/indexes/web/compact", "")
	e, _ := body["error"].(map[string]interface{})
	if status != http.StatusUnprocessableEntity || e["code"] != string(ErrCodeMergeMemoryLimit) {
		t.Fatalf("compact with a one-byte budget: %d %v", status, body)
	}
	if events := queryEvents(t, srv.Addr(), `{"q":"source=web"}`); len(events) != 1 || events[0]["msg"] != "one" {
		t.Fatalf("events after rejected compaction: %v", events)
	}
}

func TestServerWritesPartsInSortKeyOrder(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Storage: config.StorageConfig{
		SortKey: []string{"kind", "did"},
	}})
	defer cleanup()

	ingestNDJSON(t, srv.Addr(), "main", `{"kind":"b","did":"x"}`+"\n"+`{"kind":"a","did":"y"}`+"\n")
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}
	snap, ok := srv.db.Snapshot("main")
	if !ok {
		t.Fatal("no index main")
	}
	defer snap.Release()
	if len(snap.Parts()) == 0 {
		t.Fatal("no parts")
	}
	for _, h := range snap.Parts() {
		if got := strings.Join(h.SortKey(), ","); got != "kind,did" {
			t.Errorf("part sort key = %q, want kind,did", got)
		}
	}
}

func TestReloadConfigReportsDatabaseFields(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	srv.cfgMu.RLock()
	updated := *srv.runtimeCfg
	srv.cfgMu.RUnlock()

	updated.Retention += config.Duration(time.Hour)
	updated.Query.MaxConcurrent++
	updated.Query.JobTTL *= 2

	restartRequired, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}
	for _, field := range []string{"retention", "query.max_concurrent", "query.job_ttl"} {
		if !slices.Contains(restartRequired, field) {
			t.Errorf("restart_required missing %q in %v", field, restartRequired)
		}
	}

	// The running config keeps the values in effect.
	srv.cfgMu.RLock()
	running := *srv.runtimeCfg
	srv.cfgMu.RUnlock()
	if running.Retention == updated.Retention || running.Query.MaxConcurrent == updated.Query.MaxConcurrent ||
		running.Query.JobTTL == updated.Query.JobTTL {
		t.Errorf("running config took settings that need a restart: %+v", running)
	}
}

func TestReloadConfigAppliesQueryMaxLength(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	srv.cfgMu.RLock()
	updated := *srv.runtimeCfg
	srv.cfgMu.RUnlock()
	updated.Query.MaxQueryLength = 12

	if _, err := srv.ReloadConfig(&updated); err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}

	body, _ := json.Marshal(map[string]interface{}{
		"q": "source=main | head 1",
	})
	resp, err := http.Post(fmt.Sprintf("http://%s/api/v1/query", srv.Addr()), "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d, want 400", resp.StatusCode)
	}

	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	errObj, ok := result["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected structured error, got %v", result)
	}
	if errObj["code"] != "QUERY_TOO_LARGE" {
		t.Fatalf("code: got %v, want QUERY_TOO_LARGE", errObj["code"])
	}
}

func TestServer_OTLPHTTPOptIn(t *testing.T) {
	t.Parallel()
	// Two servers using DefaultConfig() start concurrently without claiming
	// an OTLP/HTTP port.
	srv1, cleanup1 := startTestServerWithConfig(t, Config{Ingest: config.DefaultConfig().Ingest})
	defer cleanup1()
	srv2, cleanup2 := startTestServerWithConfig(t, Config{Ingest: config.DefaultConfig().Ingest})
	defer cleanup2()

	if addr := srv1.OTLPHTTPAddr(); addr != "" {
		t.Fatalf("srv1 OTLPHTTPAddr = %q, want empty by default", addr)
	}
	if addr := srv2.OTLPHTTPAddr(); addr != "" {
		t.Fatalf("srv2 OTLPHTTPAddr = %q, want empty by default", addr)
	}

	// Explicitly configuring HTTPListen enables the OTLP/HTTP receiver.
	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.OTLP.HTTPListen = "127.0.0.1:0"
	otlpSrv, cleanupOTLP := startTestServerWithConfig(t, Config{Ingest: ingestCfg})
	defer cleanupOTLP()

	if otlpSrv.OTLPHTTPAddr() == "" {
		t.Fatal("OTLPHTTPAddr is empty when ingest.otlp.http_listen is set")
	}

	body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"otlp opt-in"}}]}]}]}`
	resp, err := http.Post("http://"+otlpSrv.OTLPHTTPAddr()+"/v1/logs", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST /v1/logs: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		out, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /v1/logs: status %d, body %s", resp.StatusCode, out)
	}
}

func TestReloadConfigAppliesQueryMaxMemory(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServer(t)
	defer cleanup()

	var lines bytes.Buffer
	for i := 0; i < 64; i++ {
		fmt.Fprintf(&lines, `{"msg":"payload-%04d-%s"}`+"\n", i, strings.Repeat("x", 64))
	}
	if _, err := srv.db.AppendLines("main", lines.Bytes()); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := srv.db.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}

	srv.cfgMu.RLock()
	updated := *srv.runtimeCfg
	srv.cfgMu.RUnlock()
	updated.Query.MaxMemory = 512

	restartRequired, err := srv.ReloadConfig(&updated)
	if err != nil {
		t.Fatalf("ReloadConfig: %v", err)
	}
	if slices.Contains(restartRequired, "query.max_memory") {
		t.Fatalf("query.max_memory unexpectedly requires restart: %v", restartRequired)
	}

	body, _ := json.Marshal(map[string]interface{}{
		"q": "source=main | fields msg",
	})
	resp, err := http.Post(fmt.Sprintf("http://%s/api/v1/query", srv.Addr()), "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status: got %d, want 422", resp.StatusCode)
	}
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	errObj, ok := result["error"].(map[string]interface{})
	if !ok {
		t.Fatalf("expected structured error, got %v", result)
	}
	if errObj["code"] != string(ErrCodeQueryMemoryLimit) {
		t.Fatalf("code: got %v, want %s", errObj["code"], ErrCodeQueryMemoryLimit)
	}
	msg, _ := errObj["message"].(string)
	if !strings.Contains(msg, "query.max_memory") {
		t.Fatalf("message %q does not name query.max_memory", msg)
	}
}
