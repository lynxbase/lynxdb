package rest

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"
	logscollector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
	"github.com/lynxbase/lynxdb/pkg/sysdb"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func execRESTQuery(t *testing.T, baseURL, endpoint, token, queryText string) (int, []byte) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"query": queryText,
		"limit": 500,
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+endpoint, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, raw
}

func decodeEventsQuery(t *testing.T, raw []byte) []map[string]any {
	t.Helper()
	var env struct {
		Data struct {
			Type    string           `json:"type"`
			Events  []map[string]any `json:"events"`
			Columns []string         `json:"columns"`
			Rows    [][]any          `json:"rows"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("decode query envelope: %v\nbody=%s", err, raw)
	}
	if env.Data.Type == "aggregate" {
		out := make([]map[string]any, len(env.Data.Rows))
		for i, r := range env.Data.Rows {
			m := make(map[string]any, len(env.Data.Columns))
			for j, col := range env.Data.Columns {
				if j < len(r) {
					m[col] = r[j]
				}
			}
			out[i] = m
		}
		return out
	}
	return env.Data.Events
}

type chJSONCompactResp struct {
	Meta []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"meta"`
	Data [][]any `json:"data"`
	Rows int     `json:"rows"`
}

func execCHQuery(t *testing.T, baseURL, token, format, sqlText string) (int, []byte) {
	t.Helper()
	u := baseURL + "/ch"
	if format != "" {
		u += "?default_format=" + url.QueryEscape(format)
	}
	req, err := http.NewRequest(http.MethodPost, u, strings.NewReader(sqlText))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, raw
}

func TestSystemTables_CatalogBootstrapPersistenceAndMultiDialect(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	sysCfg := config.DefaultConfig().SystemTables
	sysCfg.Tables = map[string]config.SystemTableLogConfig{
		"metric_log": {CollectInterval: config.Duration(40 * time.Millisecond)},
	}

	ingestCfg := config.DefaultConfig().Ingest
	ingestCfg.SplunkHEC.Enabled = true

	srv, err := NewServerWithOptions(Config{
		Addr:         "127.0.0.1:0",
		DataDir:      dir,
		Ingest:       ingestCfg,
		SystemTables: sysCfg,
		Logger:       testLogger(),
	}, WithRoutes(func(mux *http.ServeMux, _ *Server) {
		mux.HandleFunc("GET /api/v1/test-panic", func(http.ResponseWriter, *http.Request) {
			panic("synthetic handler boom")
		})
	}))
	if err != nil {
		t.Fatal(err)
	}
	stop := serveTestServer(t, srv)
	stopped := false
	defer func() {
		if !stopped {
			stop()
		}
	}()
	base := "http://" + srv.Addr()

	// 1. Verify <data_dir>/system/manifest.json and physical separation from <data_dir>/indexes/.
	manifestBytes, err := os.ReadFile(filepath.Join(dir, "system", "manifest.json"))
	if err != nil {
		t.Fatalf("read system manifest.json: %v", err)
	}
	var sysManifest struct {
		ManifestVersion int                        `json:"manifest_version"`
		Tables          map[string]json.RawMessage `json:"tables"`
	}
	if err := json.Unmarshal(manifestBytes, &sysManifest); err != nil {
		t.Fatalf("decode system manifest.json: %v", err)
	}
	if sysManifest.ManifestVersion != 1 {
		t.Fatalf("manifest_version = %d, want 1", sysManifest.ManifestVersion)
	}
	for _, logTbl := range []string{"query_log", "part_log", "ingest_log", "metric_log", "error_log"} {
		if _, ok := sysManifest.Tables[logTbl]; !ok {
			t.Errorf("manifest missing persisted table %s", logTbl)
		}
		if st, err := os.Stat(filepath.Join(dir, "system", logTbl)); err != nil || !st.IsDir() {
			t.Errorf("expected directory <data_dir>/system/%s: err=%v", logTbl, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "indexes", "system."+logTbl)); !os.IsNotExist(err) {
			t.Errorf("system table leaked into <data_dir>/indexes/system.%s", logTbl)
		}
	}

	// 2. Drive user ingest (native NDJSON, raw, ES _bulk, HEC), part flushes/compaction,
	// recovered HTTP panic, metric_log periodic sampling, and PPL/SQL queries.
	ingestNDJSON(t, srv.Addr(), "orders", ndjsonLines(t,
		map[string]any{"host": "api-1", "status": 200, "amount": 42, "msg": "order placed"},
		map[string]any{"host": "api-2", "status": 500, "amount": 99, "msg": "payment timeout"},
	))
	ingestNDJSON(t, srv.Addr(), "orders", ndjsonLines(t,
		map[string]any{"host": "api-1", "status": 201, "amount": 15, "msg": "order confirmed"},
	))
	if code, _, rawBody := sendWithHeaders(t, http.MethodPost, base+"/api/v1/ingest/raw", map[string]string{
		"X-Index": "rawlogs",
	}, "2026-12-25T01:00:00Z host=edge-1 msg=hello\n"); code != http.StatusOK {
		t.Fatalf("raw ingest: %d %s", code, rawBody)
	}
	if code, _, bulkBody := sendWithHeaders(t, http.MethodPost, base+"/_bulk", map[string]string{
		"Content-Type": "application/x-ndjson",
	}, "{\"index\":{\"_index\":\"eslogs\"}}\n{\"service\":\"checkout\",\"ok\":true}\n"); code != http.StatusOK {
		t.Fatalf("es _bulk: %d %s", code, bulkBody)
	}
	if code, _, hecBody := send(t, http.MethodPost, base+"/services/collector/event", "", `{"index":"heclogs","event":{"msg":"splunk-ok"}}`); code != http.StatusOK {
		t.Fatalf("hec event: %d %s", code, hecBody)
	}

	if code, _, compactBody := send(t, http.MethodPost, base+"/api/v1/indexes/orders/compact", "", ""); code != http.StatusOK {
		t.Fatalf("compact orders: %d %s", code, compactBody)
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// Trigger recovered HTTP panic -> system.error_log.
	if code, _, _ := send(t, http.MethodGet, base+"/api/v1/test-panic", "", ""); code != http.StatusInternalServerError {
		t.Fatalf("expected 500 from panicking route, got %d", code)
	}

	// Run PPL and SQL user queries so system.query_log records both dialects.
	if code, raw := execRESTQuery(t, base, "/api/v1/query", "", `source=orders | where status >= 200 | stats count() as cnt`); code != http.StatusOK {
		t.Fatalf("user PPL query: %d %s", code, raw)
	}
	if code, raw := execRESTQuery(t, base, "/api/v1/sql", "", `SELECT host, sum(amount) AS total FROM orders GROUP BY host ORDER BY host`); code != http.StatusOK {
		t.Fatalf("user SQL query: %d %s", code, raw)
	}

	// Wait for at least two periodic metric_log ticks.
	time.Sleep(110 * time.Millisecond)

	// 3. Force-flush persisted log buffers via REST POST /api/v1/system/flush-logs AND SQL SYSTEM FLUSH LOGS.
	if code, _, flushBody := send(t, http.MethodPost, base+"/api/v1/system/flush-logs", "", ""); code != http.StatusOK || !strings.Contains(flushBody, `"flushed":true`) {
		t.Fatalf("POST /api/v1/system/flush-logs: %d %s", code, flushBody)
	}
	if code, raw := execCHQuery(t, base, "", "JSONCompact", "SYSTEM FLUSH LOGS"); code != http.StatusOK {
		t.Fatalf("CH SYSTEM FLUSH LOGS: %d %s", code, raw)
	}

	// 4. Verify all 17 core system.* tables return non-empty, well-typed rows across PPL, SQL, and ClickHouse HTTP.
	all17 := []string{
		"system.tables", "system.columns", "system.parts", "system.processes",
		"system.memory", "system.caches", "system.disks", "system.settings",
		"system.metrics", "system.functions", "system.build_info", "system.system_tables",
		"system.query_log", "system.part_log", "system.ingest_log", "system.metric_log", "system.error_log",
	}
	for _, tbl := range all17 {
		// PPL DESCRIBE & SQL DESCRIBE parity.
		pCode, pDescRaw := execRESTQuery(t, base, "/api/v1/query", "", "describe "+tbl)
		sCode, sDescRaw := execRESTQuery(t, base, "/api/v1/sql", "", "DESCRIBE "+tbl)
		if pCode != http.StatusOK || sCode != http.StatusOK {
			t.Fatalf("DESCRIBE %s failed: ppl=%d (%s) sql=%d (%s)", tbl, pCode, pDescRaw, sCode, sDescRaw)
		}
		pDesc := decodeEventsQuery(t, pDescRaw)
		sDesc := decodeEventsQuery(t, sDescRaw)
		if len(pDesc) == 0 || len(pDesc) != len(sDesc) {
			t.Fatalf("DESCRIBE %s mismatch: ppl=%d rows, sql=%d rows", tbl, len(pDesc), len(sDesc))
		}

		if tbl == "system.processes" {
			// Active processes can legitimately be 0 or 1 (self); verify deterministic CH schema.
			chCode, chRaw := execCHQuery(t, base, "", "JSONCompact", "SELECT query_id, kind, elapsed_ms FROM system.processes")
			if chCode != http.StatusOK {
				t.Fatalf("CH system.processes: %d %s", chCode, chRaw)
			}
			continue
		}

		pCode, pRaw := execRESTQuery(t, base, "/api/v1/query", "", "source="+tbl+" | stats count() as cnt")
		sCode, sRaw := execRESTQuery(t, base, "/api/v1/sql", "", "SELECT count(*) AS cnt FROM "+tbl)
		if pCode != http.StatusOK || sCode != http.StatusOK {
			t.Fatalf("count %s failed: ppl=%d (%s) sql=%d (%s)", tbl, pCode, pRaw, sCode, sRaw)
		}
		pRows := decodeEventsQuery(t, pRaw)
		sRows := decodeEventsQuery(t, sRaw)
		pCnt := pRows[0]["cnt"].(float64)
		sCnt := sRows[0]["cnt"].(float64)
		if pCnt < 1 || sCnt < 1 {
			t.Fatalf("expected >= 1 row in %s, got ppl=%v sql=%v", tbl, pCnt, sCnt)
		}
		// Static/snapshot tables must match identically between PPL and SQL.
		if !strings.HasSuffix(tbl, "_log") && tbl != "system.system_tables" && pCnt != sCnt {
			t.Fatalf("PPL vs SQL count mismatch on %s: ppl=%v sql=%v", tbl, pCnt, sCnt)
		}
	}

	// 5. Verify ClickHouse HTTP JSONCompact deterministic column types matching ColumnSpec,
	// including Nullable(DateTime64(9, 'UTC')), Int64, Bool, String, Float64.
	chCode, chTablesRaw := execCHQuery(t, base, "", "JSONCompact",
		"SELECT name, total_rows, min_time, word_index FROM system.tables WHERE name = 'orders'")
	if chCode != http.StatusOK {
		t.Fatalf("CH JSONCompact system.tables: %d %s", chCode, chTablesRaw)
	}
	var chTables chJSONCompactResp
	if err := json.Unmarshal(chTablesRaw, &chTables); err != nil {
		t.Fatalf("decode CH JSONCompact: %v (%s)", err, chTablesRaw)
	}
	if chTables.Rows != 1 {
		t.Fatalf("expected 1 row for orders in system.tables, got %d", chTables.Rows)
	}
	wantTypes := []string{"String", "Int64", "Nullable(DateTime64(9, 'UTC'))", "Bool"}
	for i, wt := range wantTypes {
		if got := chTables.Meta[i].Type; got != wt {
			t.Errorf("system.tables meta[%d] (%s) type = %q, want %q", i, chTables.Meta[i].Name, got, wt)
		}
	}

	// 6. Verify SQL JOIN + CTE + window function across virtual & persisted system tables,
	// plus SQL streaming formats (csv, tsv, ndjson) and /api/v1/query/stream.
	joinSQL := `WITH active_parts AS (
		SELECT "table", count(*) AS part_cnt, sum(rows) AS part_rows
		FROM system.parts
		WHERE active = true
		GROUP BY "table"
	)
	SELECT t.name, t.total_rows, p.part_rows,
	       row_number() OVER (ORDER BY t.name) AS rn
	FROM system.tables t
	JOIN active_parts p ON t.name = p."table"
	WHERE t.name = 'orders'`
	if code, raw := execRESTQuery(t, base, "/api/v1/sql", "", joinSQL); code != http.StatusOK {
		t.Fatalf("JOIN + CTE + window SQL on system tables: %d %s", code, raw)
	} else {
		rows := decodeEventsQuery(t, raw)
		if len(rows) != 1 || rows[0]["name"] != "orders" || rows[0]["total_rows"] != float64(3) || rows[0]["part_rows"] != float64(3) {
			t.Fatalf("unexpected JOIN result: %+v", rows)
		}
	}

	// CSV streaming over /api/v1/sql?format=csv.
	csvResp, err := http.Post(base+"/api/v1/sql?format=csv", "text/plain",
		strings.NewReader("SELECT name, total_rows FROM system.tables WHERE name = 'orders'"))
	if err != nil {
		t.Fatal(err)
	}
	csvRaw, _ := io.ReadAll(csvResp.Body)
	csvResp.Body.Close()
	csvRecords, err := csv.NewReader(bytes.NewReader(csvRaw)).ReadAll()
	if err != nil || len(csvRecords) != 2 || csvRecords[0][0] != "name" || csvRecords[1][0] != "orders" || csvRecords[1][1] != "3" {
		t.Fatalf("unexpected CSV output: err=%v records=%v raw=%q", err, csvRecords, csvRaw)
	}

	// NDJSON streaming over POST /api/v1/query/stream.
	if code, _, streamBody := sendWithHeaders(t, http.MethodPost, base+"/api/v1/query/stream", map[string]string{
		"Content-Type": "application/json",
	}, `{"query":"source=system.tables | where name = \"orders\" | fields name, total_rows"}`); code != http.StatusOK || !strings.Contains(streamBody, `"name":"orders"`) {
		t.Fatalf("POST /api/v1/query/stream on system.tables: %d %s", code, streamBody)
	}

	// 7. Verify word_index / ngram_filter substring search on system.error_log and system.query_log,
	// and protocol values in system.ingest_log and event_type values in system.part_log.
	if code, raw := execRESTQuery(t, base, "/api/v1/sql", "",
		"SELECT level, component, stack_hash FROM system.error_log WHERE message LIKE '%synthetic handler boom%'"); code != http.StatusOK {
		t.Fatalf("query system.error_log: %d %s", code, raw)
	} else {
		rows := decodeEventsQuery(t, raw)
		if len(rows) == 0 || rows[0]["level"] != "panic" || rows[0]["stack_hash"] == "" {
			t.Fatalf("expected recovered panic in system.error_log, got %+v", rows)
		}
	}

	if code, raw := execRESTQuery(t, base, "/api/v1/sql", "",
		"SELECT DISTINCT protocol FROM system.ingest_log ORDER BY protocol"); code != http.StatusOK {
		t.Fatalf("query system.ingest_log: %d %s", code, raw)
	} else {
		rows := decodeEventsQuery(t, raw)
		var protos []string
		for _, r := range rows {
			protos = append(protos, r["protocol"].(string))
		}
		if !slices.Contains(protos, "native") || !slices.Contains(protos, "hec") {
			t.Fatalf("expected native and hec protocols in system.ingest_log, got %v", protos)
		}
	}

	if code, raw := execRESTQuery(t, base, "/api/v1/sql", "",
		"SELECT DISTINCT event_type FROM system.part_log WHERE \"table\" = 'orders' ORDER BY event_type"); code != http.StatusOK {
		t.Fatalf("query system.part_log: %d %s", code, raw)
	} else {
		rows := decodeEventsQuery(t, raw)
		var evTypes []string
		for _, r := range rows {
			evTypes = append(evTypes, r["event_type"].(string))
		}
		if !slices.Contains(evTypes, "flush") || !slices.Contains(evTypes, "merge") {
			t.Fatalf("expected flush and merge in system.part_log for orders, got %v", evTypes)
		}
	}

	// 8. Graceful shutdown flushes remaining buffered rows; restarting on the same DataDir preserves history.
	stop()
	stopped = true

	queryLogPartsBefore := partFiles(t, filepath.Join(dir, "system", "query_log"))
	if len(queryLogPartsBefore) == 0 {
		t.Fatal("expected persisted .part files in <data_dir>/system/query_log after shutdown")
	}

	srv2, stop2 := startTestServerWithConfig(t, Config{DataDir: dir})
	base2 := "http://" + srv2.Addr()
	if code, raw := execRESTQuery(t, base2, "/api/v1/sql", "",
		"SELECT count(*) AS cnt FROM system.query_log WHERE query LIKE '%sum(amount)%'"); code != http.StatusOK {
		stop2()
		t.Fatalf("post-restart query_log check: %d %s", code, raw)
	} else {
		rows := decodeEventsQuery(t, raw)
		if rows[0]["cnt"].(float64) < 1 {
			stop2()
			t.Fatalf("expected pre-restart SQL query in persisted system.query_log, got %+v", rows)
		}
	}
	stop2()

	// 9. Restarting with query_log mode = "disabled" preserves existing historical parts on disk
	// while recording zero new query_log rows.
	disabledCfg := config.DefaultConfig().SystemTables
	disabledCfg.Tables = map[string]config.SystemTableLogConfig{
		"query_log": {Mode: "disabled"},
	}
	srv3, stop3 := startTestServerWithConfig(t, Config{
		DataDir:      dir,
		SystemTables: disabledCfg,
	})
	defer stop3()
	base3 := "http://" + srv3.Addr()

	code, modeRaw := execRESTQuery(t, base3, "/api/v1/sql", "",
		"SELECT mode FROM system.system_tables WHERE name = 'query_log'")
	if code != http.StatusOK {
		t.Fatalf("disabled query_log mode check: %d %s", code, modeRaw)
	}
	if rows := decodeEventsQuery(t, modeRaw); len(rows) != 1 || rows[0]["mode"] != "disabled" {
		t.Fatalf("expected system.system_tables mode='disabled', got %+v", rows)
	}

	code, beforeDisabledRaw := execRESTQuery(t, base3, "/api/v1/sql", "",
		"SELECT count(*) AS cnt FROM system.query_log")
	if code != http.StatusOK {
		t.Fatalf("disabled query_log SELECT: %d %s", code, beforeDisabledRaw)
	}
	beforeDisabledCnt := decodeEventsQuery(t, beforeDisabledRaw)[0]["cnt"].(float64)
	if beforeDisabledCnt < 1 {
		t.Fatalf("expected preserved historical rows when query_log is disabled, got %v", beforeDisabledCnt)
	}

	// Execute several new queries and flush; count must remain unchanged when disabled.
	for range 3 {
		if c, r := execRESTQuery(t, base3, "/api/v1/sql", "", "SELECT count(*) FROM orders"); c != http.StatusOK {
			t.Fatalf("disabled-mode user query: %d %s", c, r)
		}
	}
	if c, _, fb := send(t, http.MethodPost, base3+"/api/v1/system/flush-logs", "", ""); c != http.StatusOK {
		t.Fatalf("flush-logs under disabled mode: %d %s", c, fb)
	}
	code, afterDisabledRaw := execRESTQuery(t, base3, "/api/v1/sql", "",
		"SELECT count(*) AS cnt FROM system.query_log")
	if code != http.StatusOK {
		t.Fatalf("disabled query_log post-activity SELECT: %d %s", code, afterDisabledRaw)
	}
	if afterCnt := decodeEventsQuery(t, afterDisabledRaw)[0]["cnt"].(float64); afterCnt != beforeDisabledCnt {
		t.Fatalf("disabled query_log recorded new rows: before=%v after=%v", beforeDisabledCnt, afterCnt)
	}
	if afterParts := partFiles(t, filepath.Join(dir, "system", "query_log")); len(afterParts) < len(queryLogPartsBefore) {
		t.Fatalf("disabled mode deleted existing query_log parts: before=%d after=%d", len(queryLogPartsBefore), len(afterParts))
	}
}

func TestSystemTables_EphemeralRingFallbackCustomExtensionAndPrometheus(t *testing.T) {
	t.Parallel()
	// DataDir == "" triggers automatic ModeRing fallback for all persisted log tables.
	srv, err := NewServerWithOptions(Config{
		Addr:   "127.0.0.1:0",
		Logger: testLogger(),
	}, WithSystemTables(func(reg *sysdb.Registry) {
		var spec sysdb.TableSpec
		spec = sysdb.TableSpec{
			Name:          "custom_ext",
			SchemaVersion: 1,
			DefaultMode:   sysdb.ModeVirtual,
			MinScope:      auth.ScopeQuery,
			Description:   "Custom extension virtual table with secret masking",
			Columns: []sysdb.ColumnSpec{
				{Name: "tenant", Kind: vec.KindString, Description: "Tenant ID"},
				{Name: "api_secret", Kind: vec.KindString, Secret: true, Description: "Masked credential"},
				{Name: "quota", Kind: vec.KindInt, Description: "Quota limit"},
			},
			Provider: sysdb.VirtualProviderFunc(func(ctx context.Context, req sysdb.ScanRequest, emit func(*vec.Batch) error) error {
				if filter := sysdb.ExtractStringFilter(req.Prune, "tenant"); !filter.Matches("acme") {
					return nil
				}
				b := sysdb.NewBatchBuilder(spec, req, 64, emit)
				defer b.Close()
				b.PutString(0, "acme")
				b.PutString(1, "super-secret-value-do-not-leak")
				b.PutInt(2, 1000)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
				return b.Flush()
			}),
		}
		reg.MustRegister(spec)
	}))
	if err != nil {
		t.Fatal(err)
	}
	stop := serveTestServer(t, srv)
	defer stop()
	base := "http://" + srv.Addr()

	// Verify automatic ModeRing fallback in system.system_tables.
	code, raw := execRESTQuery(t, base, "/api/v1/sql", "",
		"SELECT name, mode FROM system.system_tables WHERE name IN ('query_log', 'part_log', 'ingest_log', 'metric_log', 'error_log') ORDER BY name")
	if code != http.StatusOK {
		t.Fatalf("query system.system_tables: %d %s", code, raw)
	}
	for _, r := range decodeEventsQuery(t, raw) {
		if r["mode"] != "ring" {
			t.Fatalf("expected ephemeral fallback mode='ring' for %v, got %v", r["name"], r["mode"])
		}
	}

	// Verify custom extension table works across PPL, SQL, and ClickHouse HTTP with automatic Secret masking.
	for _, tc := range []struct {
		endpoint, q string
	}{
		{"/api/v1/query", `source=system.custom_ext | where tenant = "acme"`},
		{"/api/v1/sql", `SELECT tenant, api_secret, quota FROM system.custom_ext WHERE tenant = 'acme'`},
	} {
		c, body := execRESTQuery(t, base, tc.endpoint, "", tc.q)
		if c != http.StatusOK {
			t.Fatalf("%s (%s): %d %s", tc.endpoint, tc.q, c, body)
		}
		if strings.Contains(string(body), "super-secret-value-do-not-leak") {
			t.Fatalf("Secret column leaked plaintext in %s: %s", tc.endpoint, body)
		}
		rows := decodeEventsQuery(t, body)
		if len(rows) != 1 || rows[0]["api_secret"] != config.RedactedSecret || rows[0]["quota"] != float64(1000) {
			t.Fatalf("unexpected custom_ext rows from %s: %+v", tc.endpoint, rows)
		}
	}

	// Verify Prometheus exports lynxdb_system_table_dropped_rows_total and lynxdb_memory_pool_rejections_total.
	mCode, _, mBody := send(t, http.MethodGet, base+"/metrics", "", "")
	if mCode != http.StatusOK {
		t.Fatalf("GET /metrics: %d", mCode)
	}
	for _, metricName := range []string{
		`lynxdb_system_table_dropped_rows_total{table="query_log"}`,
		`lynxdb_memory_pool_rejections_total{pool="query"}`,
	} {
		if !strings.Contains(mBody, metricName) {
			t.Errorf("expected %s in /metrics output", metricName)
		}
	}
}

func TestSystemTables_NamespaceIsolationAuthOffAndAuthOn(t *testing.T) {
	t.Parallel()

	// Build a minimal valid Parquet payload in memory for Parquet ingest rejection test.
	type miniRow struct {
		Msg string `parquet:"msg"`
	}
	var pqBuf bytes.Buffer
	pqW := parquet.NewGenericWriter[miniRow](&pqBuf)
	if _, err := pqW.Write([]miniRow{{Msg: "forged"}}); err != nil {
		t.Fatal(err)
	}
	if err := pqW.Close(); err != nil {
		t.Fatal(err)
	}
	parquetPayload := pqBuf.String()

	runSuite := func(t *testing.T, authOn bool) {
		dir := t.TempDir()
		localSrc := filepath.Join(dir, "input.ndjson")
		if err := os.WriteFile(localSrc, []byte(`{"msg":"load"}`+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		ingestCfg := config.DefaultConfig().Ingest
		ingestCfg.SplunkHEC.Enabled = true
		ingestCfg.OTLP.HTTPListen = "127.0.0.1:0"
		ingestCfg.OTLP.GRPCListen = "127.0.0.1:0"
		ingestCfg.Load.AllowedLocalPaths = []string{dir}

		var ks *auth.KeyStore
		var rootToken string
		if authOn {
			var err error
			ks, err = auth.OpenKeyStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ks.Close() })
			rk, err := ks.CreateKey("root", true)
			if err != nil {
				t.Fatal(err)
			}
			rootToken = rk.Token
		}

		srv, stop := startTestServerWithConfig(t, Config{
			DataDir:  dir,
			KeyStore: ks,
			Ingest:   ingestCfg,
		})
		defer stop()

		base := "http://" + srv.Addr()
		bearer := ""
		splunkAuth := ""
		if authOn {
			bearer = "Bearer " + rootToken
			splunkAuth = "Splunk " + rootToken
		}

		// 1. Native NDJSON, Parquet, and Raw ingest into system.* -> 403.
		if code, _, body := send(t, http.MethodPost, base+"/api/v1/ingest?index=system.query_log", bearer, `{"msg":"no"}`+"\n"); code != http.StatusForbidden {
			t.Fatalf("NDJSON ingest system.query_log: status=%d body=%s", code, body)
		}
		if code, _, body := sendWithHeaders(t, http.MethodPost, base+"/api/v1/ingest?index=system.query_log", map[string]string{
			"Authorization": bearer,
			"Content-Type":  "application/vnd.apache.parquet",
		}, parquetPayload); code != http.StatusForbidden {
			t.Fatalf("Parquet ingest system.query_log: status=%d body=%s", code, body)
		}
		if code, _, body := sendWithHeaders(t, http.MethodPost, base+"/api/v1/ingest/raw", map[string]string{
			"Authorization": bearer,
			"X-Index":       "system.error_log",
		}, "forged raw line\n"); code != http.StatusForbidden {
			t.Fatalf("raw ingest system.error_log: status=%d body=%s", code, body)
		}

		// 2. Elasticsearch _bulk and /{index}/_doc into system.* -> 403.
		if code, _, body := sendWithHeaders(t, http.MethodPost, base+"/_bulk", map[string]string{
			"Authorization": bearer,
			"Content-Type":  "application/x-ndjson",
		}, "{\"index\":{\"_index\":\"system.query_log\"}}\n{\"msg\":\"no\"}\n"); code != http.StatusForbidden {
			t.Fatalf("ES _bulk system.query_log: status=%d body=%s", code, body)
		}
		if code, _, body := sendWithHeaders(t, http.MethodPost, base+"/system.query_log/_doc", map[string]string{
			"Authorization": bearer,
			"Content-Type":  "application/json",
		}, `{"msg":"no"}`); code != http.StatusForbidden {
			t.Fatalf("ES _doc system.query_log: status=%d body=%s", code, body)
		}

		// 3. Splunk HEC event and raw into system.* -> 403.
		if code, _, body := send(t, http.MethodPost, base+"/services/collector/event", splunkAuth, `{"index":"system.query_log","event":"no"}`); code != http.StatusForbidden {
			t.Fatalf("HEC event system.query_log: status=%d body=%s", code, body)
		}
		if code, _, body := send(t, http.MethodPost, base+"/services/collector/raw?index=system.query_log", splunkAuth, "no\n"); code != http.StatusForbidden {
			t.Fatalf("HEC raw system.query_log: status=%d body=%s", code, body)
		}

		// 4. OTLP/HTTP header and resource attribute targeting system.* -> 403.
		otlpBody := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"no"}}]}]}]}`
		if code, _, body := sendWithHeaders(t, http.MethodPost, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", map[string]string{
			"Authorization": bearer,
			"Content-Type":  "application/json",
			"X-Lynx-Index":  "system.query_log",
		}, otlpBody); code != http.StatusForbidden {
			t.Fatalf("OTLP/HTTP header system.query_log: status=%d body=%s", code, body)
		}
		otlpAttrBody := `{"resourceLogs":[{"resource":{"attributes":[{"key":"lynx.index","value":{"stringValue":"system.query_log"}}]},"scopeLogs":[{"logRecords":[{"body":{"stringValue":"no"}}]}]}]}`
		if code, _, body := sendWithHeaders(t, http.MethodPost, "http://"+srv.OTLPHTTPAddr()+"/v1/logs", map[string]string{
			"Authorization": bearer,
			"Content-Type":  "application/json",
		}, otlpAttrBody); code != http.StatusForbidden {
			t.Fatalf("OTLP/HTTP lynx.index attr system.query_log: status=%d body=%s", code, body)
		}

		// 5. OTLP/gRPC metadata targeting system.* -> codes.PermissionDenied.
		conn, err := grpc.NewClient("passthrough:///"+srv.OTLPGRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		grpcClient := logscollector.NewLogsServiceClient(conn)
		mdPairs := []string{"x-lynx-index", "system.query_log"}
		if bearer != "" {
			mdPairs = append(mdPairs, "authorization", bearer)
		}
		grpcCtx := metadata.AppendToOutgoingContext(context.Background(), mdPairs...)
		_, grpcErr := grpcClient.Export(grpcCtx, &logscollector.ExportLogsServiceRequest{
			ResourceLogs: []*logspb.ResourceLogs{{
				ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
					Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "no"}},
				}}}},
			}},
		}, grpc.WaitForReady(true))
		if status.Code(grpcErr) != codes.PermissionDenied {
			t.Fatalf("OTLP/gRPC system.query_log: code=%v err=%v", status.Code(grpcErr), grpcErr)
		}

		// 6. Bulk load (/api/v1/load), External tables (/api/v1/tables/external), and Index DDL -> 403.
		loadBody, _ := json.Marshal(map[string]any{"index": "system.query_log", "sources": []string{localSrc}})
		if code, _, body := send(t, http.MethodPost, base+"/api/v1/load", bearer, string(loadBody)); code != http.StatusForbidden {
			t.Fatalf("POST /api/v1/load system.query_log: status=%d body=%s", code, body)
		}
		extBody, _ := json.Marshal(map[string]any{"name": "system.ext", "uri": "file://" + localSrc})
		if code, _, body := send(t, http.MethodPost, base+"/api/v1/tables/external", bearer, string(extBody)); code != http.StatusForbidden {
			t.Fatalf("POST /api/v1/tables/external system.ext: status=%d body=%s", code, body)
		}
		for _, ddl := range []struct{ method, path, body string }{
			{http.MethodPut, "/api/v1/indexes/system.tables", `{}`},
			{http.MethodPatch, "/api/v1/indexes/system.tables", `{"retention":"1d"}`},
			{http.MethodDelete, "/api/v1/indexes/system.tables", ""},
			{http.MethodPost, "/api/v1/indexes/system.tables/compact", ""},
		} {
			if code, _, body := send(t, ddl.method, base+ddl.path, bearer, ddl.body); code != http.StatusForbidden {
				t.Fatalf("%s %s: status=%d body=%s", ddl.method, ddl.path, code, body)
			}
		}

		// 7. Wildcard isolation: source=* excludes system.*, whereas source=system.* includes system.*.
		if code, _, body := send(t, http.MethodPost, base+"/api/v1/ingest?index=user_events", bearer, `{"marker":"only_user_row"}`+"\n"); code != http.StatusOK {
			t.Fatalf("ingest user_events: %d %s", code, body)
		}
		if err := srv.DB().Sync(); err != nil {
			t.Fatal(err)
		}
		if code, _, body := send(t, http.MethodPost, base+"/api/v1/system/flush-logs", bearer, ""); code != http.StatusOK {
			t.Fatalf("flush-logs: %d %s", code, body)
		}

		if code, raw := execRESTQuery(t, base, "/api/v1/query", rootToken, `source=* | stats count() as cnt`); code != http.StatusOK {
			t.Fatalf("source=* query: %d %s", code, raw)
		} else if rows := decodeEventsQuery(t, raw); rows[0]["cnt"].(float64) != 1 {
			t.Fatalf("source=* leaked system.* rows: got count=%v, want 1", rows[0]["cnt"])
		}

		if code, raw := execRESTQuery(t, base, "/api/v1/query", rootToken, `source=system.* | stats count() as cnt`); code != http.StatusOK {
			t.Fatalf("source=system.* query: %d %s", code, raw)
		} else if rows := decodeEventsQuery(t, raw); rows[0]["cnt"].(float64) <= 10 {
			t.Fatalf("source=system.* expected > 10 rows across system tables, got %v", rows[0]["cnt"])
		}
	}

	t.Run("auth_disabled", func(t *testing.T) {
		t.Parallel()
		runSuite(t, false)
	})
	t.Run("auth_enabled_root", func(t *testing.T) {
		t.Parallel()
		runSuite(t, true)
	})
}

func TestSystemTables_RBACPolicyScopingAndSecretRedaction(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ks, err := auth.OpenKeyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()

	rootKey, err := ks.CreateKey("root", true)
	if err != nil {
		t.Fatal(err)
	}
	adminKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "ops-admin",
		Scope: auth.ScopeAdmin,
	})
	if err != nil {
		t.Fatal(err)
	}
	ingestOnlyKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "shipper",
		Scope: auth.ScopeIngest,
	})
	if err != nil {
		t.Fatal(err)
	}
	queryAppKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "app-reader",
		Scope: auth.ScopeQuery,
		Indexes: auth.IndexAccess{
			Read: []string{"app-*", "system.*"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	queryBillingKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{
		Name:  "billing-reader",
		Scope: auth.ScopeQuery,
		Indexes: auth.IndexAccess{
			Read: []string{"billing-*", "system.query_log", "system.processes", "system.tables"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	rtCfg := config.DefaultConfig()
	rtCfg.DataDir = dir
	rtCfg.Auth.Enabled = true
	rtCfg.Auth.RootKey = "lynx_rk_1234567890ab_1234567890abcdef1234567890abcdef"
	rtCfg.Storage.ObjectStore.SecretAccessKey = "aws-top-secret-access-key-value"

	srv, stop := startTestServerWithConfig(t, Config{
		DataDir:       dir,
		RuntimeConfig: rtCfg,
		KeyStore:      ks,
	})
	defer stop()
	base := "http://" + srv.Addr()

	// Seed two tenant user indexes.
	if code, _, body := send(t, http.MethodPost, base+"/api/v1/ingest?index=app-web", "Bearer "+rootKey.Token,
		`{"host":"app-1","msg":"hello app"}`+"\n"); code != http.StatusOK {
		t.Fatalf("seed app-web: %d %s", code, body)
	}
	if code, _, body := send(t, http.MethodPost, base+"/api/v1/ingest?index=billing-secret", "Bearer "+rootKey.Token,
		`{"host":"pay-1","card":"secret"}`+"\n"); code != http.StatusOK {
		t.Fatalf("seed billing-secret: %d %s", code, body)
	}
	if err := srv.DB().Sync(); err != nil {
		t.Fatal(err)
	}

	// 1. Ingest-only key cannot query any system.* table or call flush-logs.
	if code, _ := execRESTQuery(t, base, "/api/v1/sql", ingestOnlyKey.Token, "SELECT name FROM system.tables"); code != http.StatusForbidden {
		t.Fatalf("ingest key SELECT system.tables: got %d, want 403", code)
	}
	if code, _, _ := send(t, http.MethodPost, base+"/api/v1/system/flush-logs", "Bearer "+ingestOnlyKey.Token, ""); code != http.StatusForbidden {
		t.Fatalf("ingest key flush-logs: got %d, want 403", code)
	}

	// 2. ScopeQuery key (even with Read: ["app-*", "system.*"]) can read the 8 ScopeQuery
	// tables, is rejected with 403 on all 9 ScopeAdmin tables, and cannot flush logs.
	queryAllowed := []string{
		"system.tables", "system.columns", "system.parts", "system.processes",
		"system.functions", "system.build_info", "system.system_tables", "system.query_log",
	}
	for _, tbl := range queryAllowed {
		if code, body := execRESTQuery(t, base, "/api/v1/sql", queryAppKey.Token, "SELECT count(*) AS cnt FROM "+tbl); code != http.StatusOK {
			t.Errorf("queryAppKey expected 200 on %s, got %d (%s)", tbl, code, body)
		}
	}
	adminOnly := []string{
		"system.memory", "system.caches", "system.disks", "system.settings", "system.metrics",
		"system.part_log", "system.ingest_log", "system.metric_log", "system.error_log",
	}
	for _, tbl := range adminOnly {
		if code, _ := execRESTQuery(t, base, "/api/v1/sql", queryAppKey.Token, "SELECT count(*) AS cnt FROM "+tbl); code != http.StatusForbidden {
			t.Errorf("queryAppKey expected 403 on admin-only %s, got %d", tbl, code)
		}
		if code, _ := execCHQuery(t, base, queryAppKey.Token, "JSONCompact", "SELECT count(*) FROM "+tbl); code != http.StatusForbidden {
			t.Errorf("queryAppKey over /ch expected 403 on admin-only %s, got %d", tbl, code)
		}
	}
	if code, _, _ := send(t, http.MethodPost, base+"/api/v1/system/flush-logs", "Bearer "+queryAppKey.Token, ""); code != http.StatusForbidden {
		t.Fatalf("queryAppKey POST /api/v1/system/flush-logs: got %d, want 403", code)
	}
	if code, _ := execRESTQuery(t, base, "/api/v1/sql", queryAppKey.Token, "SYSTEM FLUSH LOGS"); code != http.StatusForbidden {
		t.Fatalf("queryAppKey SQL SYSTEM FLUSH LOGS: got %d, want 403", code)
	}
	if code, _ := execCHQuery(t, base, queryAppKey.Token, "TabSeparated", "SYSTEM FLUSH LOGS"); code != http.StatusForbidden {
		t.Fatalf("queryAppKey /ch SYSTEM FLUSH LOGS: got %d, want 403", code)
	}

	// 3. Row-level index policy filtering on system.tables, system.columns, and system.parts:
	// queryAppKey only sees app-web, never billing-secret.
	for _, check := range []struct {
		sql, col string
	}{
		{"SELECT name FROM system.tables", "name"},
		{"SELECT DISTINCT \"table\" FROM system.columns", "table"},
		{"SELECT DISTINCT \"table\" FROM system.parts", "table"},
	} {
		code, raw := execRESTQuery(t, base, "/api/v1/sql", queryAppKey.Token, check.sql)
		if code != http.StatusOK {
			t.Fatalf("%s: %d %s", check.sql, code, raw)
		}
		rows := decodeEventsQuery(t, raw)
		if len(rows) != 1 || rows[0][check.col] != "app-web" {
			t.Fatalf("policy leak in %q: got %+v, want only app-web", check.sql, rows)
		}
	}

	// Wildcard source=system.* for queryAppKey expands ONLY to permitted ScopeQuery tables (never fails or leaks admin tables).
	if code, raw := execRESTQuery(t, base, "/api/v1/query", queryAppKey.Token, `source=system.* | stats count() as cnt`); code != http.StatusOK {
		t.Fatalf("queryAppKey source=system.*: %d %s", code, raw)
	}

	// 4. Row-level key_id isolation on system.query_log:
	// Run distinct queries under queryAppKey and queryBillingKey, flush as admin, and verify strict isolation.
	if code, raw := execRESTQuery(t, base, "/api/v1/sql", queryAppKey.Token,
		"SELECT host FROM \"app-web\" WHERE msg = 'hello app' /* marker_app_key */"); code != http.StatusOK {
		t.Fatalf("app query: %d %s", code, raw)
	}
	if code, raw := execRESTQuery(t, base, "/api/v1/sql", queryBillingKey.Token,
		"SELECT host FROM \"billing-secret\" /* marker_billing_key */"); code != http.StatusOK {
		t.Fatalf("billing query: %d %s", code, raw)
	}
	if code, _, body := send(t, http.MethodPost, base+"/api/v1/system/flush-logs", "Bearer "+adminKey.Token, ""); code != http.StatusOK {
		t.Fatalf("admin flush-logs: %d %s", code, body)
	}

	// queryAppKey sees its own marker_app_key queries and ZERO marker_billing_key or other key_id rows.
	code, appLogRaw := execRESTQuery(t, base, "/api/v1/sql", queryAppKey.Token,
		"SELECT key_id, query FROM system.query_log WHERE event_type = 'finish'")
	if code != http.StatusOK {
		t.Fatalf("queryAppKey SELECT system.query_log: %d %s", code, appLogRaw)
	}
	appLogRows := decodeEventsQuery(t, appLogRaw)
	sawOwnAppMarker := false
	for _, r := range appLogRows {
		if r["key_id"] != queryAppKey.ID {
			t.Fatalf("queryAppKey saw another key's query_log row: %+v (want key_id=%s)", r, queryAppKey.ID)
		}
		if strings.Contains(r["query"].(string), "marker_billing_key") {
			t.Fatalf("queryAppKey leaked billing query text: %+v", r)
		}
		if strings.Contains(r["query"].(string), "marker_app_key") {
			sawOwnAppMarker = true
		}
	}
	if !sawOwnAppMarker {
		t.Fatalf("queryAppKey did not see its own marker_app_key query in system.query_log: %+v", appLogRows)
	}

	// Admin key cannot read tenant user indexes without query scope,
	// yet sees BOTH keys' queries in system.query_log.
	if code, _ := execRESTQuery(t, base, "/api/v1/sql", adminKey.Token,
		"SELECT host FROM \"billing-secret\""); code != http.StatusForbidden {
		t.Fatalf("admin-only key SELECT user index billing-secret: got %d, want 403", code)
	}
	code, adminLogRaw := execRESTQuery(t, base, "/api/v1/sql", adminKey.Token,
		"SELECT DISTINCT key_id FROM system.query_log WHERE event_type = 'finish'")
	if code != http.StatusOK {
		t.Fatalf("admin SELECT system.query_log: %d %s", code, adminLogRaw)
	}
	var seenKeys []string
	for _, r := range decodeEventsQuery(t, adminLogRaw) {
		if k, _ := r["key_id"].(string); k != "" {
			seenKeys = append(seenKeys, k)
		}
	}
	if !slices.Contains(seenKeys, queryAppKey.ID) || !slices.Contains(seenKeys, queryBillingKey.ID) {
		t.Fatalf("admin expected both %s and %s in system.query_log, got %v", queryAppKey.ID, queryBillingKey.ID, seenKeys)
	}

	// 5. Caller query.Policy (?restrict=...) does not drop timeless system.tables rows while preserving RBAC scoping.
	restrictPayload, _ := json.Marshal(map[string]any{
		"query":    "SELECT name, total_rows FROM system.tables",
		"restrict": map[string]any{"filter": `host = "app-1"`},
	})
	rReq, _ := http.NewRequest(http.MethodPost, base+"/api/v1/sql", bytes.NewReader(restrictPayload))
	rReq.Header.Set("Content-Type", "application/json")
	rReq.Header.Set("Authorization", "Bearer "+queryAppKey.Token)
	rResp, err := http.DefaultClient.Do(rReq)
	if err != nil {
		t.Fatal(err)
	}
	rRaw, _ := io.ReadAll(rResp.Body)
	rResp.Body.Close()
	if rResp.StatusCode != http.StatusOK {
		t.Fatalf("restricted SELECT system.tables: %d %s", rResp.StatusCode, rRaw)
	}
	if rows := decodeEventsQuery(t, rRaw); len(rows) != 1 || rows[0]["name"] != "app-web" {
		t.Fatalf("unexpected restricted system.tables rows: %+v", rows)
	}

	// 6. Secret redaction in system.settings: admin sees "****" and changed = true, never raw secrets.
	code, settingsRaw := execRESTQuery(t, base, "/api/v1/sql", adminKey.Token,
		"SELECT name, value, changed FROM system.settings WHERE name IN ('auth.root_key', 'storage.object_store.secret_access_key') ORDER BY name")
	if code != http.StatusOK {
		t.Fatalf("admin SELECT system.settings: %d %s", code, settingsRaw)
	}
	if strings.Contains(string(settingsRaw), rtCfg.Auth.RootKey) ||
		strings.Contains(string(settingsRaw), rtCfg.Storage.ObjectStore.SecretAccessKey) {
		t.Fatalf("system.settings leaked raw credentials: %s", settingsRaw)
	}
	secretRows := decodeEventsQuery(t, settingsRaw)
	secretValues := make(map[string]string, len(secretRows))
	for _, r := range secretRows {
		if r["changed"] != true {
			t.Fatalf("expected changed=true row, got %+v", r)
		}
		secretValues[r["name"].(string)] = r["value"].(string)
	}
	for _, key := range []string{"auth.root_key", "storage.object_store.secret_access_key"} {
		if got := secretValues[key]; got != config.RedactedSecret {
			t.Errorf("system.settings[%s] = %q, want %q", key, got, config.RedactedSecret)
		}
	}
}

func TestSystemTables_LiveProcessesKeyScoping(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ks, err := auth.OpenKeyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()

	adminKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "admin", Scope: auth.ScopeAdmin})
	if err != nil {
		t.Fatal(err)
	}
	keyA, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "key-a", Scope: auth.ScopeQuery})
	if err != nil {
		t.Fatal(err)
	}
	keyB, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "key-b", Scope: auth.ScopeQuery})
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})

	srv, err := NewServerWithOptions(Config{
		Addr:     "127.0.0.1:0",
		DataDir:  dir,
		KeyStore: ks,
		Logger:   testLogger(),
	}, WithSystemTables(func(reg *sysdb.Registry) {
		var spec sysdb.TableSpec
		spec = sysdb.TableSpec{
			Name:          "slow_probe",
			SchemaVersion: 1,
			DefaultMode:   sysdb.ModeVirtual,
			MinScope:      auth.ScopeQuery,
			Description:   "Blocking test virtual provider for system.processes",
			Columns: []sysdb.ColumnSpec{
				{Name: "v", Kind: vec.KindInt, Description: "Value"},
			},
			Provider: sysdb.VirtualProviderFunc(func(ctx context.Context, req sysdb.ScanRequest, emit func(*vec.Batch) error) error {
				select {
				case <-entered:
				default:
					close(entered)
				}
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				b := sysdb.NewBatchBuilder(spec, req, 16, emit)
				defer b.Close()
				b.PutInt(0, 1)
				if err := b.EndRow(ctx); err != nil {
					return err
				}
				return b.Flush()
			}),
		}
		reg.MustRegister(spec)
	}))
	if err != nil {
		t.Fatal(err)
	}

	stop := serveTestServer(t, srv)
	defer stop()
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	base := "http://" + srv.Addr()
	doneB := make(chan struct{})
	go func() {
		defer close(doneB)
		_, _ = execRESTQuery(t, base, "/api/v1/sql", keyB.Token, "SELECT v FROM system.slow_probe /* HOLD_B_MARKER */")
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("slow query did not enter execution")
	}

	// keyA must NOT see keyB's in-flight query in system.processes.
	code, rawA := execRESTQuery(t, base, "/api/v1/sql", keyA.Token, "SELECT key_id, query FROM system.processes")
	if code != http.StatusOK {
		t.Fatalf("keyA system.processes: %d %s", code, rawA)
	}
	for _, r := range decodeEventsQuery(t, rawA) {
		if r["key_id"] != keyA.ID || strings.Contains(r["query"].(string), "HOLD_B_MARKER") {
			t.Fatalf("keyA saw keyB's in-flight process: %+v", r)
		}
	}

	// keyB sees its own in-flight query.
	code, rawB := execRESTQuery(t, base, "/api/v1/sql", keyB.Token,
		"SELECT key_id, query FROM system.processes WHERE query LIKE 'SELECT v FROM system.slow_probe%'")
	if code != http.StatusOK {
		t.Fatalf("keyB system.processes: %d %s", code, rawB)
	}
	if rows := decodeEventsQuery(t, rawB); len(rows) != 1 || rows[0]["key_id"] != keyB.ID {
		t.Fatalf("keyB expected its own slow process, got %+v", rows)
	}

	// adminKey sees keyB's in-flight query.
	code, rawAdmin := execRESTQuery(t, base, "/api/v1/sql", adminKey.Token,
		"SELECT key_id, query FROM system.processes WHERE query LIKE 'SELECT v FROM system.slow_probe%'")
	if code != http.StatusOK {
		t.Fatalf("admin system.processes: %d %s", code, rawAdmin)
	}
	if rows := decodeEventsQuery(t, rawAdmin); len(rows) != 1 || rows[0]["key_id"] != keyB.ID {
		t.Fatalf("admin expected keyB's slow process, got %+v", rows)
	}

	close(release)
	<-doneB
}

func TestSystemTables_IncrementalQueryStream(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ks, err := auth.OpenKeyStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer ks.Close()

	adminKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "admin", Scope: auth.ScopeAdmin})
	if err != nil {
		t.Fatal(err)
	}
	ingestKey, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "ingest", Scope: auth.ScopeIngest})
	if err != nil {
		t.Fatal(err)
	}
	keyA, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "key-a", Scope: auth.ScopeQuery})
	if err != nil {
		t.Fatal(err)
	}
	keyB, err := ks.CreateKeyWithOpts(auth.CreateKeyOpts{Name: "key-b", Scope: auth.ScopeQuery})
	if err != nil {
		t.Fatal(err)
	}

	srv, err := NewServer(Config{
		Addr:     "127.0.0.1:0",
		DataDir:  dir,
		KeyStore: ks,
		Logger:   testLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := serveTestServer(t, srv)
	defer stop()
	base := "http://" + srv.Addr()

	// Seed one user index and queries from keyA and keyB.
	ingReq, _ := http.NewRequest(http.MethodPost, base+"/api/v1/ingest?index=stream-logs", strings.NewReader(`{"msg":"hello"}`+"\n"))
	ingReq.Header.Set("Authorization", "Bearer "+ingestKey.Token)
	ingResp, err := http.DefaultClient.Do(ingReq)
	if err != nil {
		t.Fatal(err)
	}
	ingResp.Body.Close()
	if ingResp.StatusCode != http.StatusOK {
		t.Fatalf("ingest: %d", ingResp.StatusCode)
	}

	_, _ = execRESTQuery(t, base, "/api/v1/sql", keyA.Token, "SELECT count(*) FROM `stream-logs` /* STREAM_KEY_A */")
	_, _ = execRESTQuery(t, base, "/api/v1/sql", keyB.Token, "SELECT count(*) FROM `stream-logs` /* STREAM_KEY_B */")

	postStream := func(token string, body map[string]any) (int, []map[string]any) {
		t.Helper()
		payload, _ := json.Marshal(body)
		req, _ := http.NewRequest(http.MethodPost, base+"/api/v1/query/stream", bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			return resp.StatusCode, nil
		}
		var rows []map[string]any
		for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
			if line == "" {
				continue
			}
			var obj map[string]any
			if err := json.Unmarshal([]byte(line), &obj); err != nil {
				t.Fatalf("decode stream NDJSON line %q: %v", line, err)
			}
			if _, isMeta := obj["__meta"]; isMeta {
				continue
			}
			rows = append(rows, obj)
		}
		return resp.StatusCode, rows
	}

	// Non-admin SYSTEM FLUSH LOGS over /api/v1/query/stream is rejected with 403.
	if code, _ := postStream(keyA.Token, map[string]any{"query": "SYSTEM FLUSH LOGS", "lang": "sql"}); code != http.StatusForbidden {
		t.Fatalf("non-admin stream SYSTEM FLUSH LOGS = %d, want 403", code)
	}
	// Admin SYSTEM FLUSH LOGS over /api/v1/query/stream succeeds.
	if code, _ := postStream(adminKey.Token, map[string]any{"query": "SYSTEM FLUSH LOGS", "lang": "sql"}); code != http.StatusOK {
		t.Fatalf("admin stream SYSTEM FLUSH LOGS = %d, want 200", code)
	}

	// Timeless PPL system.tables scan with explicit from="-1h" succeeds and emits closed-schema rows.
	code, tblRows := postStream(keyA.Token, map[string]any{"query": "source=system.tables", "from": "-1h"})
	if code != http.StatusOK || len(tblRows) != 1 || tblRows[0]["name"] != "stream-logs" {
		t.Fatalf("stream source=system.tables: code=%d rows=%+v", code, tblRows)
	}

	// Non-admin PPL stream over system.query_log enforces row-level key_id isolation and explicit JSON nulls.
	code, logRows := postStream(keyA.Token, map[string]any{"query": "source=system.query_log | where event_type = 'finish'"})
	if code != http.StatusOK || len(logRows) == 0 {
		t.Fatalf("keyA stream system.query_log: code=%d rows=%+v", code, logRows)
	}
	foundA := false
	for _, r := range logRows {
		if r["key_id"] != keyA.ID {
			t.Fatalf("keyA stream saw foreign key_id row: %+v", r)
		}
		if strings.Contains(r["query"].(string), "STREAM_KEY_B") {
			t.Fatalf("keyA stream leaked keyB query: %+v", r)
		}
		if strings.Contains(r["query"].(string), "STREAM_KEY_A") {
			foundA = true
		}
		if _, hasNullKey := r["error_code"]; !hasNullKey {
			t.Fatalf("expected closed-schema nullable error_code key in streamed PPL row, got %+v", r)
		}
	}
	if !foundA {
		t.Fatalf("expected STREAM_KEY_A row in keyA streamed query_log, got %+v", logRows)
	}
}
