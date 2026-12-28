package rest

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestBoundedPartPoolEndToEndSQLPPLMetricsAndReload(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.DataDir = t.TempDir()
	cfg.Storage.Partition = config.Duration(time.Hour)
	cfg.Storage.FlushInterval = config.Duration(time.Hour)
	cfg.Storage.MaxOpenFDs = 16
	cfg.Storage.MaxMappedParts = 32
	srv, err := NewServer(Config{
		Addr:          cfg.Listen,
		DataDir:       cfg.DataDir,
		Logger:        testLogger(),
		Storage:       cfg.Storage,
		RuntimeConfig: cfg,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if err := srv.db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
		st := srv.db.PartPoolStats()
		if st.MappedParts != 0 || st.OpenFDs != 0 {
			t.Errorf("leaked part pool resources after Close: %+v", st)
		}
	}()

	// Create 520 distinct committed parts across 20 hourly partitions.
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	const numBatches = 520
	const rowsPerBatch = 4
	var wantTotal int64
	var wantEven int64
	for i := range numBatches {
		var buf bytes.Buffer
		ts := base.Add(time.Duration(i%20)*time.Hour + time.Duration(i)*time.Millisecond)
		for j := range rowsPerBatch {
			val := i*rowsPerBatch + j
			lvl := "info"
			if val%2 == 0 {
				lvl = "error"
				wantEven++
			}
			fmt.Fprintf(&buf, `{"_time":%q,"level":%q,"seq":%d,"msg":"event-%d"}`+"\n",
				ts.Add(time.Duration(j)*time.Microsecond).Format(time.RFC3339Nano), lvl, val, val)
			wantTotal++
		}
		if _, err := srv.db.AppendLines("logs", buf.Bytes()); err != nil {
			t.Fatalf("AppendLines %d: %v", i, err)
		}
		if err := srv.db.SyncIndex("logs"); err != nil {
			t.Fatalf("SyncIndex %d: %v", i, err)
		}
	}

	// Verify pool stayed bounded and evicted cold parts.
	st := srv.db.PartPoolStats()
	if st.MaxOpenFDs != 16 || st.MaxMappedParts != 32 {
		t.Fatalf("unexpected pool limits: %+v", st)
	}
	if st.MappedParts > 32 {
		t.Fatalf("mapped parts after 520 commits = %d, want <= 32", st.MappedParts)
	}
	if st.Evictions == 0 {
		t.Fatalf("expected pool evictions across 520 parts, got %+v", st)
	}

	sqlCompiled, err := query.CompileWith("SELECT COUNT(*) AS cnt FROM logs WHERE level = 'error'", query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("compile SQL: %v", err)
	}
	pplCompiled, err := query.Compile("source=logs | stats count() as cnt by level")
	if err != nil {
		t.Fatalf("compile PPL: %v", err)
	}

	checkQueries := func() error {
		ctx := context.Background()
		sqlRes, err := srv.db.Query(ctx, sqlCompiled, database.QueryOptions{})
		if err != nil {
			return fmt.Errorf("SQL query: %w", err)
		}
		sqlRows := sqlRes.Maps()
		if len(sqlRows) != 1 || sqlRows[0]["cnt"].AsInt() != wantEven {
			return fmt.Errorf("SQL count = %v, want %d", sqlRows, wantEven)
		}

		pplRes, err := srv.db.Query(ctx, pplCompiled, database.QueryOptions{})
		if err != nil {
			return fmt.Errorf("PPL query: %w", err)
		}
		var sum int64
		for _, row := range pplRes.Maps() {
			sum += row["cnt"].AsInt()
		}
		if sum != wantTotal {
			return fmt.Errorf("PPL stats sum = %d, want %d", sum, wantTotal)
		}
		return nil
	}
	if err := checkQueries(); err != nil {
		t.Fatal(err)
	}

	// Exercise HTTP /api/v1/indexes and /metrics via httptest.
	handler := srv.httpServer.Handler
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/indexes/logs", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/indexes/logs status = %d body=%s", rec.Code, rec.Body.String())
	}
	if got := srv.db.PartPoolStats().MappedParts; got > 32 {
		t.Fatalf("mapped parts after GET /api/v1/indexes/logs = %d, want <= 32", got)
	}

	mrec := httptest.NewRecorder()
	handler.ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mrec.Code != http.StatusOK || !strings.Contains(mrec.Body.String(), `lynxdb_storage_events{index="logs"}`) {
		t.Fatalf("GET /metrics status=%d missing logs metric", mrec.Code)
	}

	idxStats, ok := srv.db.Index("logs")
	if !ok || int64(idxStats.Rows) != wantTotal {
		t.Fatalf("Index() = (%+v, %v), want rows=%d", idxStats, ok, wantTotal)
	}
	m := gatherMetrics(t, srv.promMetrics)
	assertGaugeVecValue(t, m, "lynxdb_storage_events", "index", "logs", float64(wantTotal))
	assertGaugeVecValue(t, m, "lynxdb_storage_bytes", "index", "logs", float64(idxStats.Bytes))

	// Concurrent SQL/PPL queries, /api/v1/indexes, /metrics scrapes, and live
	// hot-reload limit changes under -race.
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	report := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	narrowQueries := make([]*query.Compiled, 5)
	for i := range narrowQueries {
		t0 := base.Add(time.Duration(i*2) * time.Hour).Format(time.RFC3339)
		t1 := base.Add(time.Duration(i*2+2) * time.Hour).Format(time.RFC3339)
		c, cerr := query.CompileWith(fmt.Sprintf("SELECT COUNT(*) AS cnt FROM logs WHERE _time >= '%s' AND _time < '%s'", t0, t1), query.Options{Dialect: query.DialectSQL})
		if cerr != nil {
			t.Fatalf("compile narrow SQL %d: %v", i, cerr)
		}
		narrowQueries[i] = c
	}

	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				switch id % 3 {
				case 0:
					if err := checkQueries(); err != nil {
						report(err)
						return
					}
				case 1:
					if _, err := srv.db.Query(ctx, narrowQueries[(id+i)%len(narrowQueries)], database.QueryOptions{}); err != nil && ctx.Err() == nil {
						report(err)
						return
					}
				case 2:
					r := httptest.NewRecorder()
					handler.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/api/v1/indexes/logs", nil))
					if r.Code != http.StatusOK {
						report(fmt.Errorf("GET /api/v1/indexes/logs status=%d", r.Code))
						return
					}
				}
			}
		}(w)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			r := httptest.NewRecorder()
			handler.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if r.Code != http.StatusOK {
				report(fmt.Errorf("GET /metrics status=%d", r.Code))
				return
			}
		}
	}()

	baseCfg := *srv.runtimeCfg
	wg.Add(1)
	go func() {
		defer wg.Done()
		caps := [][2]int{{16, 32}, {8, 16}, {0, 0}, {12, 24}, {16, 32}}
		for i := 0; ctx.Err() == nil; i++ {
			c := caps[i%len(caps)]
			updated := baseCfg
			updated.Storage.MaxOpenFDs = c[0]
			updated.Storage.MaxMappedParts = c[1]
			rr, err := srv.ReloadConfig(&updated)
			if err != nil {
				report(err)
				return
			}
			if len(rr) != 0 {
				report(fmt.Errorf("unexpected restartRequired on part pool reload: %v", rr))
				return
			}
			time.Sleep(40 * time.Millisecond)
		}
	}()

	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("concurrent stress failed: %v", err)
	default:
	}

	// Reset tight cap, compact, and verify bit-identical post-compaction results.
	updated := baseCfg
	updated.Storage.MaxOpenFDs = 16
	updated.Storage.MaxMappedParts = 32
	if _, err := srv.ReloadConfig(&updated); err != nil {
		t.Fatal(err)
	}
	if _, _, err := srv.db.Compact("logs"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := checkQueries(); err != nil {
		t.Fatalf("post-compact queries: %v", err)
	}
	if got := srv.db.PartPoolStats().MappedParts; got > 32 {
		t.Fatalf("post-compact mapped parts = %d, want <= 32", got)
	}
}
