package rest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/client"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/load"
)

func TestRESTLoadDefaultDeny403(t *testing.T) {
	srv, err := NewServer(Config{
		DataDir: t.TempDir(),
		Ingest:  config.DefaultConfig().Ingest,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer srv.closeDB()

	body := []byte(`{"sources":["/etc/passwd"],"index":"main"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/load", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 Forbidden (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestRESTLoadLifecycleClientAndAuthScopes(t *testing.T) {
	srcDir := t.TempDir()
	nowNS := time.Now().UTC().UnixNano()
	ndjsonPath := filepath.Join(srcDir, "events.ndjson")
	content := fmt.Sprintf("{\"_time\":%d,\"host\":\"web-1\",\"msg\":\"a\"}\n{\"_time\":%d,\"host\":\"web-2\",\"msg\":\"b\"}\n", nowNS, nowNS+1)
	if err := os.WriteFile(ndjsonPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.Load.AllowedLocalPaths = []string{srcDir}

	srv, ks, adminToken, stop := startAuthServerWithConfig(t, Config{
		Ingest: ingestCfg,
	})
	defer stop()

	ingestKey, queryKey := scopedKeys(t, ks)
	baseURL := "http://" + srv.Addr()

	// 1. Query-scoped key is rejected with 403 on POST /api/v1/load.
	qClient := client.NewClient(client.WithBaseURL(baseURL), client.WithAuthToken(queryKey.Token))
	if _, err := qClient.StartLoad(t.Context(), load.SourceSpec{
		Sources: []string{ndjsonPath},
		Index:   "rest_load_idx",
	}); err == nil {
		t.Fatal("expected query-scoped key to be rejected on POST /api/v1/load")
	}

	// 2. Ingest-scoped key submits load job -> 202 Accepted, polls to done.
	iClient := client.NewClient(client.WithBaseURL(baseURL), client.WithAuthToken(ingestKey.Token))
	snap, err := iClient.StartLoad(t.Context(), load.SourceSpec{
		Sources: []string{ndjsonPath},
		Index:   "rest_load_idx",
	})
	if err != nil {
		t.Fatalf("StartLoad: %v", err)
	}
	if snap.ID == "" || snap.FilesTotal != 1 {
		t.Fatalf("unexpected initial snapshot: %+v", snap)
	}

	var final *load.JobSnapshot
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		cur, err := iClient.GetLoad(t.Context(), snap.ID)
		if err != nil {
			t.Fatalf("GetLoad: %v", err)
		}
		if cur.Status == load.StatusDone || cur.Status == load.StatusError {
			final = cur
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if final == nil || final.Status != load.StatusDone || final.RowsLoaded != 2 {
		t.Fatalf("expected done with 2 rows, got %+v", final)
	}

	// 3. ListLoads returns the completed job.
	jobs, err := iClient.ListLoads(t.Context(), "done")
	if err != nil {
		t.Fatalf("ListLoads: %v", err)
	}
	if len(jobs) != 1 || jobs[0].ID != snap.ID {
		t.Fatalf("ListLoads = %+v, want [%s]", jobs, snap.ID)
	}

	// 4. Re-submitting with default resume=true skips the already-committed file.
	snap2, err := iClient.StartLoad(t.Context(), load.SourceSpec{
		Sources: []string{ndjsonPath},
		Index:   "rest_load_idx",
	})
	if err != nil {
		t.Fatalf("StartLoad resume: %v", err)
	}
	if snap2.FilesSkipped != 1 {
		t.Fatalf("expected initial FilesSkipped=1 on resume, got %+v", snap2)
	}

	// 5. Admin ledger prune endpoint removes entries when older_than=0s.
	pruneReq, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/api/v1/indexes/rest_load_idx/load-ledger/prune?older_than=0s", nil)
	pruneReq.Header.Set("Authorization", "Bearer "+adminToken)
	resp, err := http.DefaultClient.Do(pruneReq)
	if err != nil {
		t.Fatalf("prune request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("prune status = %d, want 200", resp.StatusCode)
	}
	var pruneResp struct {
		Data struct {
			Pruned int `json:"pruned"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&pruneResp); err != nil {
		t.Fatalf("decode prune response: %v", err)
	}
	if pruneResp.Data.Pruned != 1 {
		t.Fatalf("pruned = %d, want 1", pruneResp.Data.Pruned)
	}

	// 6. Cancel on unknown job returns 404.
	if _, err := iClient.CancelLoad(t.Context(), "lod_nonexistent"); err == nil {
		t.Fatal("expected error canceling nonexistent load job")
	}

	// Verify another ingest key cannot view/cancel the first key's job.
	otherIngest, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "other-shipper", Scope: auth.ScopeIngest})
	if err != nil {
		t.Fatal(err)
	}
	otherClient := client.NewClient(client.WithBaseURL(baseURL), client.WithAuthToken(otherIngest.Token))
	if _, err := otherClient.GetLoad(t.Context(), snap.ID); err == nil {
		t.Fatal("expected 403 when another ingest key accesses a different key's load job")
	}
}
