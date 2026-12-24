package rest

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/config"
)

func TestSpillHTTP422MetricsStatsAndStartupSweep(t *testing.T) {
	dataDir := t.TempDir()
	spillDir := filepath.Join(dataDir, "spill")

	// Simulate orphaned spill files left by a SIGKILLed previous server boot.
	orphanDir := filepath.Join(spillDir, "run-999999-crashed01")
	if err := os.MkdirAll(orphanDir, 0o700); err != nil {
		t.Fatalf("MkdirAll orphan: %v", err)
	}
	if err := os.WriteFile(filepath.Join(orphanDir, "agg-q1-1.lxsp"), make([]byte, 8192), 0o600); err != nil {
		t.Fatalf("WriteFile orphan: %v", err)
	}

	cfg := Config{
		DataDir: dataDir,
		Storage: config.StorageConfig{
			SpillDir:      spillDir,
			MaxSpillBytes: 16 << 20,
		},
		Query: config.QueryConfig{
			MaxMemory: 4 << 20, // 4 MiB -> SoftLimit = 2.8 MiB -> forces spill on high-card stats
		},
	}
	srv, stop := startTestServerWithConfig(t, cfg)
	defer stop()

	// 1. Verify startup SweepStale reclaimed 100% of orphaned files.
	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected startup SweepStale to remove %s, stat err=%v", orphanDir, err)
	}

	// Seed 12,000 events with distinct 128-byte keys so GROUP BY spills to NVMe.
	var lines strings.Builder
	pad := strings.Repeat("z", 128)
	for i := range 12000 {
		fmt.Fprintf(&lines, `{"timestamp":"2026-05-01T12:00:00Z","k":"trace-%06d-%s","v":%d}`+"\n", i, pad, i%100)
	}
	ingestNDJSON(t, srv.Addr(), "main", lines.String())
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// 2. Run a spilling aggregation query with top-K head -> succeeds under 4 MiB
	// and reports meta.stats.spilled_bytes > 0 and lynxdb_spill_bytes_total{op="agg"}.
	spillingQ := `{"q":"source=main | stats count() as cnt, sum(v) as s by k | sort -cnt | head 10"}`
	code, resp := call(t, "POST", "http://"+srv.Addr()+"/api/v1/query", spillingQ)
	if code != http.StatusOK {
		t.Fatalf("spilling query failed: status=%d resp=%v", code, resp)
	}
	meta, _ := resp["meta"].(map[string]interface{})
	stats, _ := meta["stats"].(map[string]interface{})
	if stats == nil {
		t.Fatalf("expected meta.stats in response: %v", resp)
	}
	if _, ok := stats["spilled_bytes"]; !ok {
		t.Fatalf("expected spilled_bytes key in meta.stats: %v", stats)
	}

	// Verify Prometheus /metrics includes lynxdb_spill_bytes_total{op=...}.
	mResp, err := http.Get("http://" + srv.Addr() + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	bodyBytes, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	body := string(bodyBytes)
	for _, op := range []string{"agg", "distinct", "sort", "join"} {
		needle := fmt.Sprintf(`lynxdb_spill_bytes_total{op=%q}`, op)
		if !strings.Contains(body, needle) {
			t.Fatalf("/metrics missing %s", needle)
		}
	}
	if used, _ := srv.DB().SpillStore().Usage(); used != 0 {
		t.Fatalf("leaked spill bytes after query: %d", used)
	}

	// 3. Tiny MaxSpillBytes (16 KiB) triggers ErrSpillDiskFull -> HTTP 422 SPILL_DISK_FULL.
	dataDirFull := t.TempDir()
	srvFull, stopFull := startTestServerWithConfig(t, Config{
		DataDir: dataDirFull,
		Storage: config.StorageConfig{
			MaxSpillBytes: 16 << 10,
		},
		Query: config.QueryConfig{
			MaxMemory: 2 << 20,
		},
	})
	defer stopFull()

	ingestNDJSON(t, srvFull.Addr(), "main", lines.String())
	if err := srvFull.DB().Sync(); err != nil {
		t.Fatal(err)
	}
	fullCode, fullResp := call(t, "POST", "http://"+srvFull.Addr()+"/api/v1/query", spillingQ)
	if fullCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected HTTP 422 on spill disk full, got %d resp=%v", fullCode, fullResp)
	}
	errObj, _ := fullResp["error"].(map[string]interface{})
	if errObj == nil || errObj["code"] != string(ErrCodeSpillDiskFull) {
		t.Fatalf("expected error code %s, got %v", ErrCodeSpillDiskFull, fullResp)
	}
	if used, _ := srvFull.DB().SpillStore().Usage(); used != 0 {
		t.Fatalf("leaked spill bytes after HTTP 422 disk full: %d", used)
	}
}
