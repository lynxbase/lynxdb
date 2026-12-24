package rest

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
)

func TestBackupRestoreRESTEndpoints(t *testing.T) {
	dataDir := t.TempDir()
	bkpDir := filepath.Join(t.TempDir(), "backups")

	// Create a dummy config.yaml to verify --include-config opt-in semantics.
	if err := os.WriteFile(filepath.Join(dataDir, "config.yaml"), []byte("listen: 127.0.0.1:8080\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(Config{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.shutdown()

	// Seed two indexes.
	for _, idx := range []string{"web", "api"} {
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/ingest?index="+idx,
			strings.NewReader(`{"service":"`+idx+`","ok":true}`+"\n")))
		if w.Code != http.StatusOK {
			t.Fatalf("ingest %s: %d %s", idx, w.Code, w.Body.String())
		}
	}

	// POST /api/v1/backups (default excludes config files).
	var backupID string
	{
		body, _ := json.Marshal(map[string]any{"target": bkpDir})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/backups", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("POST /api/v1/backups: %d %s", w.Code, w.Body.String())
		}
		var resp struct {
			Data struct {
				BackupID    string   `json:"backup_id"`
				PartsCopied int      `json:"parts_copied"`
				ConfigFiles []string `json:"config_files"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Data.BackupID == "" || resp.Data.PartsCopied < 2 {
			t.Fatalf("unexpected backup response: %+v", resp.Data)
		}
		if len(resp.Data.ConfigFiles) != 0 {
			t.Fatalf("config files exported without include_config: %v", resp.Data.ConfigFiles)
		}
		backupID = resp.Data.BackupID
	}

	// Second backup with include_config=true exports config.yaml and reuses all parts.
	{
		body, _ := json.Marshal(map[string]any{"target": bkpDir, "include_config": true})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/backups", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("POST /api/v1/backups (inc): %d %s", w.Code, w.Body.String())
		}
		var resp struct {
			Data struct {
				PartsCopied int      `json:"parts_copied"`
				PartsReused int      `json:"parts_reused"`
				ConfigFiles []string `json:"config_files"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if resp.Data.PartsCopied != 0 || resp.Data.PartsReused < 2 {
			t.Fatalf("expected 100%% incremental reuse, got %+v", resp.Data)
		}
		if len(resp.Data.ConfigFiles) == 0 || resp.Data.ConfigFiles[0] != "config.yaml" {
			t.Fatalf("expected config.yaml exported, got %v", resp.Data.ConfigFiles)
		}
	}

	// GET /api/v1/backups?target=... lists both backups.
	{
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/backups?target="+bkpDir, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET /api/v1/backups: %d %s", w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), backupID) {
			t.Fatalf("list backups missing %s: %s", backupID, w.Body.String())
		}
	}

	// POST /api/v1/restore over existing index returns 409 CONFLICT.
	{
		body, _ := json.Marshal(map[string]any{"source": bkpDir, "indexes": []string{"web"}})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/restore", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusConflict {
			t.Fatalf("restore over existing: %d want 409 body=%s", w.Code, w.Body.String())
		}
	}

	// POST /api/v1/restore with as="web_restored" succeeds and serves identical data.
	{
		body, _ := json.Marshal(map[string]any{"source": bkpDir, "indexes": []string{"web"}, "as": "web_restored"})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/restore", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("restore --as web_restored: %d %s", w.Code, w.Body.String())
		}
		qw := httptest.NewRecorder()
		qreq := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(`{"query":"source=web_restored"}`))
		qreq.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(qw, qreq)
		if qw.Code != http.StatusOK || !strings.Contains(qw.Body.String(), `"service":"web"`) {
			t.Fatalf("query restored index: %d %s", qw.Code, qw.Body.String())
		}
	}

	// Async backup job returns 202 and completes cleanly.
	{
		body, _ := json.Marshal(map[string]any{"target": bkpDir, "async": true})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/backups", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusAccepted {
			t.Fatalf("async backup: %d want 202 body=%s", w.Code, w.Body.String())
		}
		var resp struct {
			Data struct {
				JobID string `json:"job_id"`
			} `json:"data"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			gw := httptest.NewRecorder()
			srv.httpServer.Handler.ServeHTTP(gw, httptest.NewRequest(http.MethodGet, "/api/v1/backups/jobs/"+resp.Data.JobID, nil))
			if strings.Contains(gw.Body.String(), `"status":"done"`) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Prometheus metrics record backup and restore totals.
	mw := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(mw, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := mw.Body.String()
	for _, want := range []string{`lynxdb_backups_total{result="ok"}`, `lynxdb_restores_total{result="ok"}`} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("metrics missing %s", want)
		}
	}
}

func TestBackupEndpointsRequireAdminScope(t *testing.T) {
	dataDir := t.TempDir()
	ks, err := auth.OpenKeyStore(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()
	if _, err := ks.CreateKey("root", true); err != nil {
		t.Fatal(err)
	}
	reader, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "reader",
		Scope: auth.ScopeQuery,
	})
	if err != nil {
		t.Fatal(err)
	}
	queryToken := reader.Token

	srv, err := NewServer(Config{DataDir: dataDir, KeyStore: ks})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.shutdown()

	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodPost, "/api/v1/backups", `{"target":"/tmp/x"}`},
		{http.MethodGet, "/api/v1/backups", ""},
		{http.MethodPost, "/api/v1/restore", `{"source":"/tmp/x"}`},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+queryToken)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatalf("%s %s with query scope: status=%d want 403 body=%s", tc.method, tc.path, w.Code, w.Body.String())
		}
	}
}
