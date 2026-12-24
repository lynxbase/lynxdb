package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

func httpJSON(t *testing.T, method, url, body string) (int, map[string]any) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, url, r)
	if err != nil {
		t.Fatalf("NewRequest(%s %s): %v", method, url, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body %s %s: %v", method, url, err)
	}
	var out map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode %s %s (status %d): %v\nraw=%s", method, url, resp.StatusCode, err, string(raw))
		}
	}
	return resp.StatusCode, out
}

func postNDJSONSync(t *testing.T, base, index, payload string) int {
	t.Helper()
	url := fmt.Sprintf("%s/api/v1/ingest?index=%s&sync=1", base, index)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, strings.NewReader(payload))
	if err != nil {
		t.Fatalf("NewRequest ingest: %v", err)
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST ingest: %v", err)
	}
	defer resp.Body.Close()
	_, _ = io.ReadAll(resp.Body)
	return resp.StatusCode
}

func buildMultiDayDataset(day1, day2, day3 time.Time) (batch1, batch2, lateBatch string) {
	var b1, b2, bl strings.Builder
	services := []string{"auth", "billing", "search", "ingest"}
	levels := []string{"info", "warn", "error"}
	for i := range 600 {
		ts := day1.Add(time.Duration(i*60) * time.Second).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(&b1, `{"_time":%q,"service":%q,"level":%q,"latency_ms":%d,"msg":"req-%d-day1"}`+"\n",
			ts, services[i%len(services)], levels[i%len(levels)], 10+(i%97), i)
	}
	for i := range 600 {
		ts := day2.Add(time.Duration(i*60) * time.Second).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(&b2, `{"_time":%q,"service":%q,"level":%q,"latency_ms":%d,"msg":"req-%d-day2"}`+"\n",
			ts, services[(i+1)%len(services)], levels[(i+1)%len(levels)], 20+(i%83), i)
	}
	// Out-of-order late arrivals landing back in day1 plus hot day3 events.
	for i := range 100 {
		ts := day1.Add(time.Duration(40000+i*10) * time.Second).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(&bl, `{"_time":%q,"service":%q,"level":"error","latency_ms":%d,"msg":"late-%d-day1"}`+"\n",
			ts, services[i%len(services)], 500+i, i)
	}
	for i := range 200 {
		ts := day3.Add(time.Duration(i*30) * time.Second).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(&bl, `{"_time":%q,"service":%q,"level":%q,"latency_ms":%d,"msg":"req-%d-day3"}`+"\n",
			ts, services[i%len(services)], levels[i%len(levels)], 5+(i%40), i)
	}
	return b1.String(), b2.String(), bl.String()
}

func TestTieredS3_DifferentialEquivalenceAcrossModes(t *testing.T) {
	t.Parallel()

	day1 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC)
	day3 := time.Date(2026, 6, 3, 0, 0, 0, 0, time.UTC)
	b1, b2, bLate := buildMultiDayDataset(day1, day2, day3)

	// Mode A: pure local mmap.
	srvA, stopA := startTestServerWithConfig(t, Config{
		DataDir: t.TempDir(),
		Storage: config.StorageConfig{
			Mode:      "local",
			Partition: config.Duration(24 * time.Hour),
		},
	})
	defer stopA()
	baseA := "http://" + srvA.Addr()
	for _, b := range []string{b1, b2, bLate} {
		if code := postNDJSONSync(t, baseA, "logs", b); code != http.StatusOK {
			t.Fatalf("Mode A ingest = %d, want 200", code)
		}
	}

	// Mode B: hybrid with NVMe L2 + L1 cache; offload day1 & day2 to S3, then ingest late arrivals!
	memB := objstore.NewMemStore()
	faultB := objstore.NewFaultStore(memB)
	l1B, err := cache.NewL1(cache.L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1B.Close()
	l2B, err := cache.OpenNVMe(cache.NVMeConfig{
		Dir:          t.TempDir(),
		DiskBytes:    16 << 20,
		SegmentBytes: 4 << 20,
		DirectIO:     false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l2B.Close()
	srvB, stopB := startTestServerWithConfig(t, Config{
		DataDir:     t.TempDir(),
		ObjectStore: faultB,
		L1Cache:     l1B,
		NVMeCache:   l2B,
		Storage: config.StorageConfig{
			Mode:      "hybrid",
			Partition: config.Duration(24 * time.Hour),
			Cache:     config.CacheConfig{WriteThrough: true},
		},
	})
	defer stopB()
	baseB := "http://" + srvB.Addr()
	if code := postNDJSONSync(t, baseB, "logs", b1); code != http.StatusOK {
		t.Fatalf("Mode B ingest b1 = %d", code)
	}
	if code := postNDJSONSync(t, baseB, "logs", b2); code != http.StatusOK {
		t.Fatalf("Mode B ingest b2 = %d", code)
	}
	// Offload day1 and day2 via REST API POST /move {"tier":"s3"}.
	for _, d := range []string{"2026-06-01", "2026-06-02"} {
		code, resp := httpJSON(t, http.MethodPost, baseB+"/api/v1/indexes/logs/partitions/"+d+"/move", `{"tier":"s3"}`)
		if code != http.StatusOK {
			t.Fatalf("Mode B move %s -> s3 = %d (%v)", d, code, resp)
		}
	}
	if err := l2B.Flush(); err != nil {
		t.Fatal(err)
	}
	// Immediate post-offload query on pre-warmed NVMe L2 cache must incur 0 cold S3 GETs!
	getsBeforeWarm, _, _, _, _ := faultB.Counts()
	code, _ := httpJSON(t, http.MethodPost, baseB+"/api/v1/query", `{"query":"source=logs | stats count()"}`)
	if code != http.StatusOK {
		t.Fatalf("Mode B pre-warmed query = %d", code)
	}
	getsAfterWarm, _, _, _, _ := faultB.Counts()
	if getsAfterWarm != getsBeforeWarm {
		t.Fatalf("Mode B pre-warmed query issued %d S3 GETs, want 0", getsAfterWarm-getsBeforeWarm)
	}

	// Ingest out-of-order late arrivals (into offloaded day1) + hot day3 events.
	if code := postNDJSONSync(t, baseB, "logs", bLate); code != http.StatusOK {
		t.Fatalf("Mode B ingest late = %d", code)
	}
	if err := srvB.db.Sync(); err != nil {
		t.Fatalf("Mode B Sync late: %v", err)
	}

	// Verify GET /api/v1/indexes and GET /api/v1/stats report local_hot_bytes and s3_bytes.
	code, idxResp := httpJSON(t, http.MethodGet, baseB+"/api/v1/indexes", "")
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/indexes = %d", code)
	}
	idxList := idxResp["data"].(map[string]any)["indexes"].([]any)
	ix0 := idxList[0].(map[string]any)
	if ix0["s3_bytes"].(float64) <= 0 || ix0["local_hot_bytes"].(float64) <= 0 {
		t.Fatalf("Mode B index bytes missing hot/s3 split: %+v", ix0)
	}
	code, statsResp := httpJSON(t, http.MethodGet, baseB+"/api/v1/stats", "")
	if code != http.StatusOK {
		t.Fatalf("GET /api/v1/stats = %d", code)
	}
	statsData := statsResp["data"].(map[string]any)
	if statsData["s3_bytes"].(float64) <= 0 || statsData["local_hot_bytes"].(float64) <= 0 {
		t.Fatalf("Mode B /api/v1/stats missing tier bytes: %+v", statsData)
	}

	// Mode C: s3_primary -> ingest on Node 1 -> shut down -> cold boot Node 2 on empty NVMe!
	memC := objstore.NewMemStore()
	faultC := objstore.NewFaultStore(memC)
	srvC1, stopC1 := startTestServerWithConfig(t, Config{
		DataDir:     t.TempDir(),
		ObjectStore: faultC,
		Storage: config.StorageConfig{
			Mode:      "s3_primary",
			Partition: config.Duration(24 * time.Hour),
		},
	})
	baseC1 := "http://" + srvC1.Addr()
	for _, b := range []string{b1, b2, bLate} {
		if code := postNDJSONSync(t, baseC1, "logs", b); code != http.StatusOK {
			t.Fatalf("Mode C1 ingest = %d", code)
		}
	}
	if err := srvC1.db.Sync(); err != nil {
		t.Fatalf("Mode C1 Sync: %v", err)
	}
	stopC1()

	// Cold boot Node C2 with completely empty DataDir and NO cache; verify 0 .part GETs at startup!
	var bootPartGets atomic.Int64
	faultC.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if (op == objstore.OpGet || op == objstore.OpGetRange) && filepath.Ext(key) == ".part" {
			bootPartGets.Add(1)
		}
		return objstore.FaultAction{}
	})
	srvC2, stopC2 := startTestServerWithConfig(t, Config{
		DataDir:     t.TempDir(),
		ObjectStore: faultC,
		Storage: config.StorageConfig{
			Mode:      "s3_primary",
			Partition: config.Duration(24 * time.Hour),
			S3:        config.S3StorageConfig{ForceTakeover: true},
		},
	})
	defer stopC2()
	if bootPartGets.Load() != 0 {
		t.Fatalf("Mode C cold boot issued %d .part GETs, want 0", bootPartGets.Load())
	}
	faultC.SetHook(nil)
	baseC2 := "http://" + srvC2.Addr()

	// Run differential PPL query suite across Mode A, Mode B, and Mode C2.
	queries := []string{
		`source=logs | stats count() as cnt, sum(latency_ms) as total_lat by service | sort service`,
		`source=logs | where level="error" | stats count() as errs, avg(latency_ms) as avg_lat by service | sort service`,
		`source=logs | where msg="late-42-day1" | fields service, level, latency_ms, msg`,
		`source=logs | where _time >= "2026-06-02T00:00:00Z" AND _time < "2026-06-03T00:00:00Z" | stats count() as day2_cnt`,
		`source=logs | sort - latency_ms, - _time | head 15 | fields service, level, latency_ms`,
	}
	for _, q := range queries {
		body, _ := json.Marshal(map[string]any{"query": q})
		cA, rA := httpJSON(t, http.MethodPost, baseA+"/api/v1/query", string(body))
		cB, rB := httpJSON(t, http.MethodPost, baseB+"/api/v1/query", string(body))
		cC, rC := httpJSON(t, http.MethodPost, baseC2+"/api/v1/query", string(body))
		if cA != 200 || cB != 200 || cC != 200 {
			t.Fatalf("query %q statuses A=%d B=%d C=%d", q, cA, cB, cC)
		}
		dA, _ := json.Marshal(rA["data"])
		dB, _ := json.Marshal(rB["data"])
		dC, _ := json.Marshal(rC["data"])
		if !bytes.Equal(dA, dB) {
			t.Fatalf("Mode A vs Mode B mismatch for %q:\nA=%s\nB=%s", q, dA, dB)
		}
		if !bytes.Equal(dA, dC) {
			t.Fatalf("Mode A vs Mode C mismatch for %q:\nA=%s\nC=%s", q, dA, dC)
		}
		// Verify Mode C meta.stats carries s3_parts_read.
		metaC := rC["meta"].(map[string]any)
		if stMap, ok := metaC["stats"].(map[string]any); ok {
			if stMap["s3_parts_read"].(float64) <= 0 {
				t.Fatalf("Mode C meta.stats missing s3_parts_read for %q: %+v", q, stMap)
			}
		}
	}
}

func TestTieredS3_OutageMatrixFailAndPartialAndStaging(t *testing.T) {
	t.Parallel()

	day1 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC)
	b1, b2, _ := buildMultiDayDataset(day1, day2, day2.Add(24*time.Hour))

	// Helper to run an outage query test in hybrid mode under on_unavailable = fail or partial.
	runHybridOutage := func(t *testing.T, onUnavailable string) {
		t.Helper()
		mem := objstore.NewMemStore()
		fault := objstore.NewFaultStore(mem)
		breaker := objstore.NewCircuitBreaker(objstore.CircuitBreakerConfig{
			ConsecutiveFailures: 2,
			ProbeInterval:       50 * time.Millisecond,
		})
		cbStore := objstore.NewCircuitBreakerStore(fault, breaker)

		srv, stop := startTestServerWithConfig(t, Config{
			DataDir:     t.TempDir(),
			ObjectStore: cbStore,
			Storage: config.StorageConfig{
				Mode:      "hybrid",
				Partition: config.Duration(24 * time.Hour),
				S3:        config.S3StorageConfig{OnUnavailable: onUnavailable},
			},
		})
		defer stop()
		base := "http://" + srv.Addr()

		if code := postNDJSONSync(t, base, "logs", b1); code != 200 {
			t.Fatalf("ingest b1 = %d", code)
		}
		if code, resp := httpJSON(t, http.MethodPost, base+"/api/v1/indexes/logs/partitions/2026-06-01/move", `{"tier":"s3"}`); code != 200 {
			t.Fatalf("move day1->s3 = %d (%v)", code, resp)
		}

		// Cut S3!
		fault.SetHook(func(_ objstore.Op, _ string, _ int64) objstore.FaultAction {
			return objstore.FaultAction{Err: errors.New("s3 unreachable")}
		})

		// Hot ingest in hybrid mode must stay 100% available during S3 outage!
		if code := postNDJSONSync(t, base, "logs", b2); code != 200 {
			t.Fatalf("hybrid hot ingest during S3 outage = %d, want 200", code)
		}

		code, qResp := httpJSON(t, http.MethodPost, base+"/api/v1/query", `{"query":"source=logs | stats count() as cnt"}`)
		if onUnavailable == "fail" {
			if code != http.StatusServiceUnavailable {
				t.Fatalf("on_unavailable=fail query status = %d, want 503 (%v)", code, qResp)
			}
			errObj := qResp["error"].(map[string]any)
			if errObj["code"] != string(ErrCodeS3Unavailable) {
				t.Fatalf("error code = %v, want S3_UNAVAILABLE", errObj["code"])
			}
		} else {
			if code != http.StatusOK {
				t.Fatalf("on_unavailable=partial query status = %d, want 200 (%v)", code, qResp)
			}
			meta := qResp["meta"].(map[string]any)
			if rowsExact, ok := meta["rows_exact"].(bool); !ok || rowsExact {
				t.Fatalf("on_unavailable=partial meta.rows_exact = %v, want false", meta["rows_exact"])
			}
			warnings, _ := meta["warnings"].([]any)
			if len(warnings) == 0 || !strings.Contains(warnings[0].(string), "unavailable S3 part") {
				t.Fatalf("on_unavailable=partial meta.warnings = %v, want S3 skip warning", warnings)
			}
			// Hot day2 rows (600) must still be answered!
			rows := qResp["data"].(map[string]any)["rows"].([]any)
			cnt := rows[0].([]any)[0].(float64)
			if cnt != 600 {
				t.Fatalf("on_unavailable=partial count = %v, want 600", cnt)
			}
		}
	}

	t.Run("hybrid_on_unavailable_fail", func(t *testing.T) { runHybridOutage(t, "fail") })
	t.Run("hybrid_on_unavailable_partial", func(t *testing.T) { runHybridOutage(t, "partial") })

	// s3_primary staging backlog + 503 overflow + /health degraded + FIFO drain on recovery.
	t.Run("s3_primary_staging_and_recovery", func(t *testing.T) {
		mem := objstore.NewMemStore()
		fault := objstore.NewFaultStore(mem)
		breaker := objstore.NewCircuitBreaker(objstore.CircuitBreakerConfig{
			ConsecutiveFailures: 2,
			ProbeInterval:       40 * time.Millisecond,
		})
		cbStore := objstore.NewCircuitBreakerStore(fault, breaker)

		srv, stop := startTestServerWithConfig(t, Config{
			DataDir:     t.TempDir(),
			ObjectStore: cbStore,
			Storage: config.StorageConfig{
				Mode:            "s3_primary",
				Partition:       config.Duration(24 * time.Hour),
				StagingMaxBytes: 12 * config.KB,
			},
		})
		defer stop()
		base := "http://" + srv.Addr()

		// Create index while S3 is up and flush initial part to S3.
		if code := postNDJSONSync(t, base, "logs", `{"_time":"2026-06-01T00:00:00Z","msg":"seed"}`+"\n"); code != 200 {
			t.Fatalf("seed ingest = %d", code)
		}
		if err := srv.db.Sync(); err != nil {
			t.Fatalf("seed Sync: %v", err)
		}

		// Cut S3!
		fault.SetHook(func(_ objstore.Op, _ string, _ int64) objstore.FaultAction {
			return objstore.FaultAction{Err: errors.New("s3 down")}
		})

		// First batch fits in 12 KiB staging backlog.
		if code := postNDJSONSync(t, base, "logs", `{"_time":"2026-06-02T00:00:00Z","msg":"staged-1"}`+"\n"); code != 200 {
			t.Fatalf("staged ingest = %d, want 200", code)
		}
		if err := srv.db.Sync(); err != nil {
			t.Fatalf("staged Sync: %v", err)
		}
		// /health must report degraded with s3_staging_backlog_bytes > 0.
		code, hResp := httpJSON(t, http.MethodGet, base+"/health", "")
		if code != 200 {
			t.Fatalf("/health = %d", code)
		}
		hData := hResp["data"].(map[string]any)
		if hData["status"] != "degraded" || hData["s3_staging_backlog_bytes"].(float64) <= 0 {
			t.Fatalf("/health during staging = %+v, want degraded + backlog > 0", hData)
		}

		// Stage a few more batches until backlog reaches StagingMaxBytes, then HTTP ingest returns 503!
		hit503 := false
		for batch := range 20 {
			var b strings.Builder
			for i := range 200 {
				fmt.Fprintf(&b, `{"_time":"2026-06-02T%02d:%02d:%02dZ","payload":"%064d-%d-%d"}`+"\n", batch%24, i/60, i%60, batch, i, i*17)
			}
			c := postNDJSONSync(t, base, "logs", b.String())
			if c == http.StatusServiceUnavailable {
				hit503 = true
				break
			}
			if c != http.StatusOK {
				t.Fatalf("unexpected ingest status %d", c)
			}
			_ = srv.db.Sync()
		}
		if !hit503 {
			t.Fatalf("expected HTTP 503 once staging_max_bytes exceeded (backlog=%d)", srv.db.StagingBacklogBytes())
		}

		// Restore S3 -> drain FIFO -> backlog returns to 0 and all rows queryable!
		fault.SetHook(nil)
		time.Sleep(80 * time.Millisecond)
		if err := srv.db.DrainStagingOnce(context.Background()); err != nil {
			t.Fatalf("DrainStagingOnce: %v", err)
		}
		if backlog := srv.db.StagingBacklogBytes(); backlog != 0 {
			t.Fatalf("staging backlog after drain = %d, want 0", backlog)
		}
	})
}

func TestTieredS3_ColdBoot4000PartsUnder3SecondsZeroPartGets(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mem := objstore.NewMemStore()
	fault := objstore.NewFaultStore(mem)

	// Populate an S3 catalog + 4,000-part LXMF v1 checkpoint representing a ~1.5 TB store.
	cat := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: mem})
	if _, err := cat.Open(ctx); err != nil {
		t.Fatalf("cat.Open: %v", err)
	}
	entry, _, err := cat.CreateIndex(ctx, "biglogs", []byte(`{"partition":"24h"}`))
	if err != nil {
		t.Fatalf("cat.CreateIndex: %v", err)
	}
	s3m := manifest.NewS3Store(manifest.S3Options{
		Store:              mem,
		Prefix:             cat.IndexPrefix(entry.IndexID),
		Lease:              cat.Lease(),
		CheckpointInterval: 10000,
	})
	if _, err := s3m.Open(ctx); err != nil {
		t.Fatalf("s3m.Open: %v", err)
	}

	const numParts = 4000
	baseTS := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	entries := make([]manifest.PartEntry, numParts)
	for i := range numParts {
		// 1,000 settled daily partitions, each holding 1 compacted run of 4 range-split parts.
		partIdx := i / 4
		entries[i] = manifest.PartEntry{
			PartID:    uint64(i + 1),
			Key:       fmt.Sprintf("%s/parts/%026d.part", cat.IndexPrefix(entry.IndexID), i+1),
			ETag:      fmt.Sprintf("etag-%d", i+1),
			Location:  manifest.LocationS3,
			Size:      384 << 20, // 384 MiB * 4000 = ~1.5 TB logical store
			Run:       uint64(partIdx + 1),
			Tier:      1,
			Partition: int64(partIdx),
			Rows:      2_500_000, // 10B rows total
			RawBytes:  1 << 30,
			MinTime:   baseTS + int64(i)*int64(time.Hour),
			MaxTime:   baseTS + int64(i+1)*int64(time.Hour) - 1,
			Tail: manifest.TailHint{
				FooterOff: (384 << 20) - 4096,
				FooterLen: 4096,
				DirsOff:   (384 << 20) - 65536,
				DirsLen:   61440,
			},
		}
	}
	if _, err := s3m.Commit(ctx, manifest.CommitDelta{Add: entries, NextRunID: numParts + 1}); err != nil {
		t.Fatalf("s3m.Commit 4000 parts: %v", err)
	}
	if _, err := s3m.WriteCheckpoint(ctx); err != nil {
		t.Fatalf("s3m.WriteCheckpoint: %v", err)
	}
	_ = s3m.Close()
	_ = cat.Close()

	// Cold boot fresh node with empty NVMe disk and count every .part GET!
	var partGets atomic.Int64
	fault.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if (op == objstore.OpGet || op == objstore.OpGetRange) && filepath.Ext(key) == ".part" {
			partGets.Add(1)
		}
		return objstore.FaultAction{}
	})

	start := time.Now()
	srv, stop := startTestServerWithConfig(t, Config{
		DataDir:     t.TempDir(),
		ObjectStore: fault,
		Storage: config.StorageConfig{
			Mode: "s3_primary",
			S3:   config.S3StorageConfig{ForceTakeover: true},
		},
	})
	defer stop()
	bootElapsed := time.Since(start)

	if bootElapsed > 3*time.Second {
		t.Fatalf("cold boot on 4,000 parts took %v, want <= 3s", bootElapsed)
	}
	if partGets.Load() != 0 {
		t.Fatalf("cold boot issued %d .part GETs, want 0", partGets.Load())
	}

	// /ready must be 200 and /api/v1/indexes must report all 4,000 parts with 0 .part GETs!
	base := "http://" + srv.Addr()
	if code, _ := httpJSON(t, http.MethodGet, base+"/ready", ""); code != http.StatusOK {
		t.Fatalf("/ready = %d, want 200", code)
	}
	code, idxResp := httpJSON(t, http.MethodGet, base+"/api/v1/indexes", "")
	if code != http.StatusOK {
		t.Fatalf("/api/v1/indexes = %d", code)
	}
	ix := idxResp["data"].(map[string]any)["indexes"].([]any)[0].(map[string]any)
	if int(ix["parts"].(float64)) != numParts {
		t.Fatalf("parts = %v, want %d", ix["parts"], numParts)
	}
	if int64(ix["s3_bytes"].(float64)) != int64(numParts)*(384<<20) {
		t.Fatalf("s3_bytes = %v, want %d", ix["s3_bytes"], int64(numParts)*(384<<20))
	}
	if partGets.Load() != 0 {
		t.Fatalf("/api/v1/indexes issued %d .part GETs, want 0", partGets.Load())
	}
	t.Logf("4,000-part (~1.5 TB) cold boot completed in %v with 0 .part GETs", bootElapsed)
}
