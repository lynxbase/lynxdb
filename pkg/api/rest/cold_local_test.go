package rest

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestColdLocalMoveAPIHealthMetricsAndSetAside(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	coldDir := t.TempDir()

	cfg := storageConfig(nil, 24*time.Hour)
	cfg.DataDir = dataDir
	cfg.Storage.ColdLocalDir = coldDir
	cfg.Storage.ColdLocalOnMissing = "set_aside"

	srv, stop := startTestServerWithConfig(t, cfg)
	base := "http://" + srv.Addr()

	// Ingest two days into "web" and flush to disk.
	ingestNDJSON(t, srv.Addr(), "web", "{\"ts\":\"2026-10-01T01:00:00Z\",\"msg\":\"day1\"}\n{\"ts\":\"2026-10-02T01:00:00Z\",\"msg\":\"day2\"}")
	if err := srv.db.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Verify initial index stats report all bytes on hot, 0 on cold.
	code, reply := call(t, http.MethodGet, base+"/api/v1/indexes/web", "")
	if code != http.StatusOK {
		t.Fatalf("GET index: %d %v", code, reply)
	}
	ix := reply["data"].(map[string]any)
	if ix["local_hot_bytes"].(float64) <= 0 || ix["local_cold_bytes"].(float64) != 0 {
		t.Fatalf("initial index tier bytes: %v", ix)
	}

	// Reject invalid tier target.
	code, _ = call(t, http.MethodPost, base+"/api/v1/indexes/web/partitions/2026-10-01/move", `{"tier":"glacier"}`)
	if code != http.StatusBadRequest {
		t.Fatalf("invalid tier status = %d, want 400", code)
	}

	// Move day 1 to cold_local.
	code, reply = call(t, http.MethodPost, base+"/api/v1/indexes/web/partitions/2026-10-01/move", `{"tier":"cold_local"}`)
	if code != http.StatusOK {
		t.Fatalf("move to cold_local: %d %v", code, reply)
	}
	moved := reply["data"].(map[string]any)
	if moved["tier"] != "cold_local" || moved["bytes"].(float64) <= 0 || moved["events"] != float64(1) || moved["parts"] != float64(1) {
		t.Fatalf("unexpected move response: %v", moved)
	}

	// List partitions reports cold_local for day 1 and hot for day 2.
	code, reply = call(t, http.MethodGet, base+"/api/v1/indexes/web/partitions", "")
	if code != http.StatusOK {
		t.Fatalf("list partitions: %d %v", code, reply)
	}
	parts := reply["data"].(map[string]any)["partitions"].([]any)
	if len(parts) != 2 || parts[0].(map[string]any)["tier"] != "cold_local" || parts[1].(map[string]any)["tier"] != "hot" {
		t.Fatalf("unexpected partition list tiers: %v", parts)
	}

	// Index stats report both local_hot_bytes > 0 and local_cold_bytes > 0.
	code, reply = call(t, http.MethodGet, base+"/api/v1/indexes/web", "")
	if code != http.StatusOK {
		t.Fatalf("GET index after move: %d %v", code, reply)
	}
	ix = reply["data"].(map[string]any)
	if ix["local_hot_bytes"].(float64) <= 0 || ix["local_cold_bytes"].(float64) <= 0 {
		t.Fatalf("index tier bytes after move: %v", ix)
	}

	// Check Prometheus metrics include tier move and per-tier storage bytes + cold free bytes.
	mresp, err := http.Get(base + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mbody, _ := io.ReadAll(mresp.Body)
	mresp.Body.Close()
	metricsText := string(mbody)
	for _, want := range []string{
		"lynxdb_storage_local_hot_bytes",
		"lynxdb_storage_local_cold_bytes",
		"lynxdb_storage_cold_free_bytes",
		"lynxdb_tier_moves_total",
		"lynxdb_tier_move_bytes_total",
		"lynxdb_tier_move_duration_seconds",
	} {
		if !strings.Contains(metricsText, want) {
			t.Errorf("metrics missing %q", want)
		}
	}

	// Move day 1 back to hot, then back to cold_local for unmount test.
	code, reply = call(t, http.MethodPost, base+"/api/v1/indexes/web/partitions/2026-10-01/move", `{"tier":"hot"}`)
	if code != http.StatusOK || reply["data"].(map[string]any)["tier"] != "hot" {
		t.Fatalf("move back to hot: %d %v", code, reply)
	}
	code, _ = call(t, http.MethodPost, base+"/api/v1/indexes/web/partitions/2026-10-01/move", `{"tier":"cold_local"}`)
	if code != http.StatusOK {
		t.Fatalf("re-move to cold_local: %d", code)
	}
	stop()

	// Unmount cold_local_dir and restart with set_aside -> degraded health + query warnings & rows_exact=false.
	coldMoved := filepath.Join(t.TempDir(), "unmounted")
	if err := os.Rename(coldDir, coldMoved); err != nil {
		t.Fatal(err)
	}
	srv2, stop2 := startTestServerWithConfig(t, cfg)
	defer stop2()
	base2 := "http://" + srv2.Addr()

	code, hreply := call(t, http.MethodGet, base2+"/health", "")
	if code != http.StatusOK {
		t.Fatalf("GET /health: %d %v", code, hreply)
	}
	hdata := hreply["data"].(map[string]any)
	if hdata["status"] != "degraded" {
		t.Fatalf("health status = %v, want degraded", hdata)
	}
	reasons := hdata["reasons"].([]any)
	foundReason := false
	for _, r := range reasons {
		if r == "cold_volume_unavailable" {
			foundReason = true
		}
	}
	if !foundReason {
		t.Fatalf("health reasons = %v, want cold_volume_unavailable", reasons)
	}

	// Query spanning cold day 1 returns hot day 2 plus meta.warnings and meta.rows_exact: false.
	code, qreply := call(t, http.MethodPost, base2+"/api/v1/query", `{"query":"source=web"}`)
	if code != http.StatusOK {
		t.Fatalf("query degraded: %d %v", code, qreply)
	}
	meta := qreply["meta"].(map[string]any)
	if meta["rows_exact"] != false {
		t.Fatalf("meta.rows_exact = %v, want false (meta=%v)", meta["rows_exact"], meta)
	}
	if warnings, _ := meta["warnings"].([]any); len(warnings) == 0 {
		t.Fatalf("expected meta.warnings on cold span query, got %v", meta)
	}
}
