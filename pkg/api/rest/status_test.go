package rest

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/buildinfo"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
)

func getData(t *testing.T, url string) map[string]interface{} {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Fatalf("GET %s status: %d", url, resp.StatusCode)
	}
	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}

	return result["data"].(map[string]interface{})
}

func TestStatus_Unified(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Storage: config.StorageConfig{FlushInterval: config.Duration(time.Hour)}})
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 5, 1)

	data := getData(t, fmt.Sprintf("http://%s/api/v1/status", srv.Addr()))

	if data["version"] == nil {
		t.Fatal("missing version")
	}
	if data["edition"] != buildinfo.Edition {
		t.Fatalf("edition = %v, want %q", data["edition"], buildinfo.Edition)
	}
	if data["health"] != "healthy" {
		t.Fatalf("health = %v, want healthy", data["health"])
	}
	if data["uptime_seconds"] == nil {
		t.Fatal("missing uptime_seconds")
	}
	storage := data["storage"].(map[string]interface{})
	if used, _ := storage["used_bytes"].(float64); used != 0 {
		t.Fatalf("storage.used_bytes = %v, want 0 before flush", storage["used_bytes"])
	}
	events := data["events"].(map[string]interface{})
	if events["total"] != float64(5) {
		t.Fatalf("events.total = %v, want 5", events["total"])
	}
	queries := data["queries"].(map[string]interface{})
	if queries["active"] != float64(0) {
		t.Fatalf("queries.active = %v, want 0", queries["active"])
	}
	memory, ok := data["memory"].(map[string]interface{})
	if !ok {
		t.Fatalf("missing memory in status: %v", data)
	}
	effLimit, _ := memory["effective_limit_bytes"].(float64)
	pools, ok := memory["pools"].(map[string]interface{})
	if !ok || len(pools) != 4 {
		t.Fatalf("memory.pools = %v, want 4 pools", memory)
	}
	var sumLimits float64
	for _, name := range []string{"ingest", "merge", "cache", "query"} {
		entry, ok := pools[name].(map[string]interface{})
		if !ok {
			t.Fatalf("missing memory.pools.%s in %v", name, pools)
		}
		sumLimits += entry["limit_bytes"].(float64)
	}
	if sumLimits != effLimit {
		t.Fatalf("pool limits sum = %v, want effective_limit_bytes %v", sumLimits, effLimit)
	}
	retention, _ := data["retention"].(map[string]interface{})
	if retention["oldest_event"] == nil {
		t.Fatalf("retention = %v, want oldest_event", data["retention"])
	}
}

func TestStats_IndexesAndJobs(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Storage: config.StorageConfig{FlushInterval: config.Duration(time.Hour)}})
	defer cleanup()

	ingestTestEvents(t, srv.Addr(), 5, 1)
	ingestNDJSON(t, srv.Addr(), "web", "{\"msg\":\"one\"}\n")
	postQueryData(t, srv.Addr(), map[string]interface{}{"q": "source=main | head 1"})

	data := getData(t, fmt.Sprintf("http://%s/api/v1/stats", srv.Addr()))
	if data["total_events"] != float64(6) {
		t.Errorf("total_events = %v, want 6", data["total_events"])
	}
	if data["index_count"] != float64(2) {
		t.Errorf("index_count = %v, want 2", data["index_count"])
	}
	if parts, _ := data["part_count"].(float64); parts != 0 {
		t.Errorf("part_count = %v, want 0 before flush", data["part_count"])
	}
	for _, key := range []string{"uptime_seconds", "storage_bytes", "oldest_event", "newest_event"} {
		if data[key] == nil {
			t.Errorf("missing %s in %v", key, data)
		}
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}
	data = getData(t, fmt.Sprintf("http://%s/api/v1/stats", srv.Addr()))
	if filters, _ := data["filter_bytes"].(float64); filters <= 0 || filters >= data["storage_bytes"].(float64) {
		t.Errorf("filter_bytes = %v of storage_bytes %v, want a part of it", data["filter_bytes"], data["storage_bytes"])
	}
	if ngrams, _ := data["ngram_bytes"].(float64); ngrams <= 0 || ngrams >= data["filter_bytes"].(float64) {
		t.Errorf("ngram_bytes = %v of filter_bytes %v, want a part of it", data["ngram_bytes"], data["filter_bytes"])
	}
	indexes, _ := data["indexes"].([]interface{})
	if len(indexes) != 2 {
		t.Fatalf("indexes = %v, want main and web", data["indexes"])
	}
	jobs, _ := data["jobs"].(map[string]interface{})
	if jobs["done"] != float64(1) || jobs["running"] != float64(0) {
		t.Errorf("jobs = %v, want one done", data["jobs"])
	}
}

func TestHealthReportsStorageFailures(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	srv, cleanup := startTestServerWithConfig(t, Config{DataDir: dir, Storage: config.StorageConfig{
		FlushInterval: config.Duration(time.Hour),
	}})
	defer cleanup()
	base := "http://" + srv.Addr()
	ingestNDJSON(t, srv.Addr(), "web", "{\"n\":1}\n")
	check := func(status string, failed float64, reasons ...any) {
		t.Helper()
		metrics := gatherMetrics(t, srv.promMetrics)
		got := map[string]float64{}
		for _, m := range metrics["lynxdb_health_reason"].GetMetric() {
			got[m.Label[0].GetValue()] = m.GetGauge().GetValue()
		}
		if v, ok := got["write_failed"]; !ok || v != failed || got["low_disk_space"] != 0 {
			t.Fatalf("health metrics: %v", got)
		}
		for path, key := range map[string]string{"/health": "status", "/api/v1/status": "health"} {
			data := getData(t, base+path)
			if data[key] != status || !reflect.DeepEqual(data["reasons"], append([]any{}, reasons...)) {
				t.Fatalf("%s: %v", path, data)
			}
		}
	}
	check("healthy", 0)
	checkReady(t, base)
	if ix, ok := srv.db.Index("web"); !ok || ix.Parts != 0 {
		t.Fatal("health checks flushed buffered rows")
	}
	index := filepath.Join(indexDir(dir), "web")
	if err := os.Rename(index, index+".offline"); err != nil {
		t.Fatal(err)
	}
	if err := srv.db.Sync(); err == nil {
		t.Fatal("write to missing directory succeeded")
	}
	check("unhealthy", 1, "storage write failed")
	checkReady(t, base, "storage write failed")
	if err := os.Rename(index+".offline", index); err != nil {
		t.Fatal(err)
	}
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}
	check("healthy", 0)
	checkReady(t, base)
}

func TestHealthReasons(t *testing.T) {
	status, reasons := healthStatus(database.Health{})
	if status != "healthy" || reasons == nil || len(reasons) != 0 {
		t.Fatalf("healthy: %s %v", status, reasons)
	}
	status, reasons = healthStatus(database.Health{IndexUnavailable: true, RetentionFailed: true, MergesBehind: true})
	if status != "degraded" || len(reasons) != 3 {
		t.Fatalf("degraded: %s %v", status, reasons)
	}
}

func TestLowSpaceRefusesIngest(t *testing.T) {
	t.Parallel()
	srv, cleanup := startTestServerWithConfig(t, Config{Storage: config.StorageConfig{MinFreeSpace: math.MaxInt64}})
	defer cleanup()
	base := "http://" + srv.Addr()
	for _, path := range []string{"/api/v1/ingest", "/api/v1/ingest/raw"} {
		resp, err := http.Post(base+path, "application/x-ndjson", strings.NewReader("{\"n\":1}\n"))
		if err != nil {
			t.Fatal(err)
		}
		var result struct{ Error errorBody }
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" || result.Error.Code != ErrCodeLowSpace {
			t.Fatalf("%s: %v %+v %v", path, resp.Status, result, err)
		}
	}
	if len(srv.db.Names()) != 0 {
		t.Fatal("refusal created an index")
	}
	checkReady(t, base, lowSpaceReason)
	if data := getData(t, base+"/api/v1/status"); data["health"] != "degraded" || !reflect.DeepEqual(data["reasons"], []any{lowSpaceReason}) {
		t.Fatalf("status: %v", data)
	}
	metrics := gatherMetrics(t, srv.promMetrics)
	assertCounterVecLabelValue(t, metrics, "lynxdb_ingest_protocol_refused_total", "protocol", "native", 2)
	for _, m := range metrics["lynxdb_health_reason"].GetMetric() {
		if m.Label[0].GetValue() == "low_disk_space" && m.GetGauge().GetValue() == 1 {
			return
		}
	}
	t.Fatal("missing low_disk_space metric")
}

func TestRetentionMetricsAfterRestart(t *testing.T) {
	t.Parallel()
	cfg := Config{DataDir: t.TempDir()}
	srv, stop := startTestServerWithConfig(t, cfg)
	ingestNDJSON(t, srv.Addr(), "web", "{\"n\":1}\n{\"n\":2}\n")
	if err := srv.db.Sync(); err != nil {
		t.Fatal(err)
	}
	st, _ := srv.db.Index("web")
	stop()

	cfg.Storage.MaxBytes = 1
	srv, stop = startTestServerWithConfig(t, cfg)
	defer stop()
	deadline := time.Now().Add(5 * time.Second)
	for srv.db.RetentionStats().Passes == 0 {
		if time.Now().After(deadline) {
			t.Fatal("startup retention pass did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertCounterValue(t, m, "lynxdb_retention_size_events_total", 2)
	assertCounterValue(t, m, "lynxdb_retention_size_bytes_total", float64(st.Bytes))
	assertCounterValue(t, m, "lynxdb_retention_passes_total", 1)
	assertCounterValue(t, m, "lynxdb_retention_passes_failed_total", 0)
	if got := m["lynxdb_retention_last_pass_timestamp_seconds"].GetMetric()[0].GetGauge().GetValue(); got <= 0 || got > float64(time.Now().Unix()) {
		t.Fatalf("last pass timestamp %v", got)
	}
	for name, want := range map[string]float64{"events_removed_total": 2, "partitions_removed_total": 1, "bytes_removed_total": float64(st.Bytes)} {
		assertCounterValue(t, m, "lynxdb_retention_"+name, want)
		assertCounterVecLabelValue(t, m, "lynxdb_retention_index_"+name, "index", "web", want)
	}
	if got := getData(t, "http://"+srv.Addr()+"/api/v1/indexes/web"); got["bytes"] != float64(0) || got["events"] != float64(0) {
		t.Fatalf("after retention: %v", got)
	}
}
