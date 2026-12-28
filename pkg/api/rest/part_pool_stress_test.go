package rest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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

type throttledStreamRecorder struct {
	*httptest.ResponseRecorder
	onWrite func(n int)
}

func (r *throttledStreamRecorder) Write(p []byte) (int, error) {
	if r.onWrite != nil {
		r.onWrite(len(p))
	}
	return r.ResponseRecorder.Write(p)
}

func (r *throttledStreamRecorder) Flush() {
	r.ResponseRecorder.Flush()
}

// TestQueryStreamBoundedActivePeakAndCancellation reproduces issue #560:
// 64 hourly partitions x 512 rows with 1 KiB msg under max_mapped_parts=8 and
// max_open_fds=8. Verifies active peak mappings stay <= 8 during slow streaming,
// mid-stream cancellation, control SQL/PPL aggregates, and unbounded<->bounded
// reload, with exact rows and zero use-after-unmap.
func TestQueryStreamBoundedActivePeakAndCancellation(t *testing.T) {
	const (
		capMapped    = 8
		numParts     = 64
		rowsPerPart  = 512
		wantRows     = numParts * rowsPerPart
		wantSeqSum   = int64(wantRows) * int64(wantRows-1) / 2
		payloadBytes = 1024
	)

	cfg := config.DefaultConfig()
	cfg.Listen = "127.0.0.1:0"
	cfg.DataDir = t.TempDir()
	cfg.Storage.Partition = config.Duration(time.Hour)
	cfg.Storage.FlushInterval = config.Duration(time.Hour)
	cfg.Storage.MaxOpenFDs = capMapped
	cfg.Storage.MaxMappedParts = capMapped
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
		if st.MappedParts != 0 || st.PinnedParts != 0 || st.OpenFDs != 0 {
			t.Errorf("leaked part pool resources after Close: %+v", st)
		}
	}()

	// Keep the fixture's distinct hourly partitions open for the entire
	// test. A historical tier-0 run can be rewritten asynchronously after
	// the partition goes quiet (10s), even with only one run per partition.
	// SyncIndex waits for durability, not that background merge. The pool
	// counters below are server-wide, so background merge leases would make
	// pinned=0 and the single-query active cap assertions nondeterministic.
	// Explicit compaction is still exercised below.
	base := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	pad := strings.Repeat("x", payloadBytes-16)
	for i := range numParts {
		var buf bytes.Buffer
		partTS := base.Add(time.Duration(i) * time.Hour)
		for j := range rowsPerPart {
			seq := i*rowsPerPart + j
			ts := partTS.Add(time.Duration(j) * time.Millisecond)
			fmt.Fprintf(&buf, `{"_time":%q,"seq":%d,"msg":"%08d-%s"}`+"\n",
				ts.Format(time.RFC3339Nano), seq, seq, pad)
		}
		if _, err := srv.db.AppendLines("audit", buf.Bytes()); err != nil {
			t.Fatalf("AppendLines %d: %v", i, err)
		}
		if err := srv.db.SyncIndex("audit"); err != nil {
			t.Fatalf("SyncIndex %d: %v", i, err)
		}
	}

	handler := srv.httpServer.Handler
	// Force fields discovery and verify 64 parts / 32,768 events and idle cap.
	frec := httptest.NewRecorder()
	handler.ServeHTTP(frec, httptest.NewRequest(http.MethodGet, "/api/v1/fields?index=audit", nil))
	if frec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/fields status=%d body=%s", frec.Code, frec.Body.String())
	}
	idxStats, ok := srv.db.Index("audit")
	if !ok || idxStats.Parts != numParts || idxStats.Rows != wantRows {
		t.Fatalf("Index(audit) = (%+v, %v), want parts=%d rows=%d", idxStats, ok, numParts, wantRows)
	}
	if st := srv.db.PartPoolStats(); st.MappedParts > capMapped || st.PinnedParts != 0 {
		t.Fatalf("idle pool stats = %+v, want mapped<=%d pinned=0", st, capMapped)
	}

	sampleDuring := func(name string, fn func(onSample func())) {
		t.Helper()
		var peakMapped, peakPinned atomic.Int64
		recordPeak := func(peak *atomic.Int64, n int64) {
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
		}
		record := func() {
			st := srv.db.PartPoolStats()
			recordPeak(&peakMapped, st.MappedParts)
			recordPeak(&peakPinned, st.PinnedParts)
		}
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				record()
				select {
				case <-stop:
					return
				case <-time.After(1 * time.Millisecond):
				}
			}
		}()
		fn(record)
		close(stop)
		wg.Wait()
		if m := peakMapped.Load(); m > capMapped {
			t.Fatalf("%s: active peak MappedParts = %d, want <= %d", name, m, capMapped)
		}
		if p := peakPinned.Load(); p > capMapped {
			t.Fatalf("%s: active peak PinnedParts = %d, want <= %d", name, p, capMapped)
		}
		st := srv.db.PartPoolStats()
		if st.PinnedParts != 0 || st.MappedParts > capMapped {
			t.Fatalf("%s: post-op pool stats = %+v, want pinned=0 mapped<=%d", name, st, capMapped)
		}
	}

	// 1. Slow streaming query: SELECT seq, msg FROM audit (SQL NDJSON).
	sampleDuring("slow_stream_full", func(record func()) {
		var writes atomic.Int64
		rec := &throttledStreamRecorder{
			ResponseRecorder: httptest.NewRecorder(),
			onWrite: func(_ int) {
				record()
				if writes.Add(1)%16 == 0 {
					time.Sleep(500 * time.Microsecond)
				}
			},
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/query/stream",
			strings.NewReader(`{"q":"SELECT seq, msg FROM audit","lang":"sql","format":"ndjson"}`))
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /api/v1/query/stream status=%d body=%s", rec.Code, rec.Body.String())
		}
		seen := make([]bool, wantRows)
		var gotRows int
		var gotSum int64
		sc := bufio.NewScanner(rec.Body)
		sc.Buffer(make([]byte, 64<<10), 1<<20)
		for sc.Scan() {
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			var row map[string]any
			if err := json.Unmarshal(line, &row); err != nil {
				t.Fatalf("unmarshal stream row: %v", err)
			}
			if _, isMeta := row["__meta"]; isMeta {
				continue
			}
			seq := int(row["seq"].(float64))
			if seq < 0 || seq >= wantRows || seen[seq] {
				t.Fatalf("duplicate or out-of-range seq=%d", seq)
			}
			seen[seq] = true
			msg, _ := row["msg"].(string)
			wantPrefix := fmt.Sprintf("%08d-", seq)
			if !strings.HasPrefix(msg, wantPrefix) || len(msg) < payloadBytes-16 {
				t.Fatalf("corrupt msg for seq=%d len=%d", seq, len(msg))
			}
			gotRows++
			gotSum += int64(seq)
		}
		if err := sc.Err(); err != nil {
			t.Fatalf("scanner: %v", err)
		}
		if gotRows != wantRows || gotSum != wantSeqSum {
			t.Fatalf("stream got (rows=%d, sum=%d), want (%d, %d)", gotRows, gotSum, wantRows, wantSeqSum)
		}
	})

	// 2. Slow streaming query with mid-stream client cancellation.
	sampleDuring("slow_stream_cancel", func(record func()) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var bytesWritten atomic.Int64
		rec := &throttledStreamRecorder{
			ResponseRecorder: httptest.NewRecorder(),
			onWrite: func(n int) {
				record()
				time.Sleep(1 * time.Millisecond)
				if bytesWritten.Add(int64(n)) >= 512<<10 {
					cancel()
				}
			},
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/query/stream",
			strings.NewReader(`{"q":"SELECT seq, msg FROM audit","lang":"sql","format":"ndjson"}`))
		handler.ServeHTTP(rec, req)
		if ctx.Err() != context.Canceled || bytesWritten.Load() < 512<<10 {
			t.Fatalf("stream never reached cancellation threshold: bytes=%d err=%v", bytesWritten.Load(), ctx.Err())
		}
		if rec.Body.Len() >= wantRows*payloadBytes {
			t.Fatalf("cancelled stream produced a full response: bytes=%d", rec.Body.Len())
		}
	})

	// 3. Control SQL and PPL aggregates while sampling active peak.
	sqlAgg, err := query.CompileWith("SELECT count(*) AS cnt, sum(seq) AS s, min(seq) AS mn, max(seq) AS mx FROM audit", query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatal(err)
	}
	pplAgg, err := query.Compile("source=audit | stats count() as cnt, sum(seq) as s, min(seq) as mn, max(seq) as mx")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		c    *query.Compiled
	}{
		{"sql_control_agg", sqlAgg},
		{"ppl_control_agg", pplAgg},
	} {
		sampleDuring(tc.name, func(_ func()) {
			res, err := srv.db.Query(context.Background(), tc.c, database.QueryOptions{})
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			rows := res.Maps()
			if len(rows) != 1 ||
				rows[0]["cnt"].AsInt() != wantRows ||
				rows[0]["s"].AsInt() != wantSeqSum ||
				rows[0]["mn"].AsInt() != 0 ||
				rows[0]["mx"].AsInt() != wantRows-1 {
				t.Fatalf("%s = %v, want [%d %d 0 %d]", tc.name, rows, wantRows, wantSeqSum, wantRows-1)
			}
		})
	}

	// 4. Verify Prometheus exposes the observable part pool metrics.
	mrec := httptest.NewRecorder()
	handler.ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mrec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", mrec.Code)
	}
	metricsBody := mrec.Body.String()
	for _, metric := range []string{
		"lynxdb_storage_part_pool_mapped_parts",
		"lynxdb_storage_part_pool_pinned_parts",
		"lynxdb_storage_part_pool_max_mapped_parts",
		"lynxdb_storage_part_pool_evictions_total",
		"lynxdb_storage_part_pool_soft_limit_overshoots_total",
	} {
		if !strings.Contains(metricsBody, metric) {
			t.Fatalf("GET /metrics missing %s", metric)
		}
	}

	// Sampling does not necessarily see brief mapping spikes. Before
	// deliberately removing the cap, also assert the pool's high-water mark.
	if st := srv.db.PartPoolStats(); st.PeakMappedParts > capMapped {
		t.Fatalf("bounded stream/aggregate high-water mark = %d, want <= %d", st.PeakMappedParts, capMapped)
	}

	// 5. Unbounded <-> bounded reload + compaction verification.
	baseCfg := *srv.runtimeCfg
	unboundedCfg := baseCfg
	unboundedCfg.Storage.MaxOpenFDs = 0
	unboundedCfg.Storage.MaxMappedParts = 0
	if _, err := srv.ReloadConfig(&unboundedCfg); err != nil {
		t.Fatalf("reload to unbounded: %v", err)
	}
	res, err := srv.db.Query(context.Background(), sqlAgg, database.QueryOptions{})
	if err != nil {
		t.Fatalf("query after reload to unbounded: %v", err)
	}
	if got := res.Maps()[0]["s"].AsInt(); got != wantSeqSum {
		t.Fatalf("unbounded sum = %d, want %d", got, wantSeqSum)
	}
	if _, err := srv.ReloadConfig(&baseCfg); err != nil {
		t.Fatalf("reload back to bounded: %v", err)
	}
	if st := srv.db.PartPoolStats(); st.MappedParts > capMapped || st.PinnedParts != 0 {
		t.Fatalf("post-reload bounded stats = %+v, want mapped<=%d pinned=0", st, capMapped)
	}
	if _, _, err := srv.db.Compact("audit"); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	sampleDuring("post_compact_sql_agg", func(_ func()) {
		res, err := srv.db.Query(context.Background(), sqlAgg, database.QueryOptions{})
		if err != nil {
			t.Fatalf("post-compact query: %v", err)
		}
		if got := res.Maps()[0]["s"].AsInt(); got != wantSeqSum {
			t.Fatalf("post-compact sum = %d, want %d", got, wantSeqSum)
		}
	})
}
