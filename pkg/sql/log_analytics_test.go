package sql_test

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func runSQLQuery(t *testing.T, sqlStr string, tables columnar.Tables, now time.Time) []map[string]any {
	t.Helper()
	c, err := query.CompileWith(sqlStr, query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("Compile(%q) failed: %v", sqlStr, err)
	}
	res := runCompiled(t, c, tables, now)
	out := make([]map[string]any, 0, res.Len())
	for i := 0; i < res.Len(); i++ {
		raw := res.AppendJSON(nil, i)
		var row map[string]any
		if err := json.Unmarshal(raw, &row); err != nil {
			t.Fatalf("unmarshal row %d (%s): %v", i, string(raw), err)
		}
		out = append(out, row)
	}
	return out
}

func buildAnalyticsDataset(t *testing.T) (*memTables, time.Time) {
	t.Helper()
	base := time.Date(2026, 2, 10, 8, 0, 0, 0, time.UTC)

	rawLines := []struct {
		min int
		doc string
	}{
		{0, `{"service":"api","host":"web-1","status":200,"duration_ms":20,"bytes":1024,"ip":"192.168.1.10","url":"https://app.example.com/api/v2/users?page=1&sort=asc","tags":["prod","auth"],"message":"User 101 logged in from 192.168.1.10 in 20ms","_raw":"192.168.1.10 - alice [10/Feb/2026:08:00:00 +0000] \"GET /api/v2/users?page=1 HTTP/1.1\" 200 1024 \"https://app.example.com/home\" \"Mozilla/5.0\" rt=0.020"}`},
		{1, `{"service":"api","host":"web-1","status":500,"duration_ms":450,"bytes":256,"ip":"10.0.1.50","url":"https://app.example.com/api/v2/orders?id=42","tags":["prod","checkout"],"message":"Order 550e8400-e29b-41d4-a716-446655440000 failed from 10.0.1.50 after 450ms","_raw":"10.0.1.50 - bob [10/Feb/2026:08:01:00 +0000] \"POST /api/v2/orders HTTP/1.1\" 500 256 \"-\" \"Stripe/1.0\" rt=0.450"}`},
		{2, `{"service":"api","host":"web-2","status":200,"duration_ms":35,"bytes":2048,"ip":"8.8.8.8","url":"https://app.example.com/api/v2/users?page=2","tags":["prod"],"message":"User 202 logged in from 8.8.8.8 in 35ms","_raw":"8.8.8.8 - carol [10/Feb/2026:08:02:00 +0000] \"GET /api/v2/users?page=2 HTTP/1.1\" 200 2048 \"-\" \"curl/8.0\" rt=0.035"}`},
		{5, `{"service":"auth","host":"auth-1","status":401,"duration_ms":12,"bytes":128,"ip":"173.234.31.186","url":"https://auth.example.com/login","tags":["security","auth"],"message":"Invalid user admin from 173.234.31.186","_raw":"173.234.31.186 - - [10/Feb/2026:08:05:00 +0000] \"POST /login HTTP/1.1\" 401 128 \"-\" \"Bot/1.0\" rt=0.012"}`},
		{6, `{"service":"auth","host":"auth-1","status":200,"duration_ms":18,"bytes":512,"ip":"192.168.1.10","url":"https://auth.example.com/token?scope=read","tags":["security"],"message":"Token issued for user 303","_raw":"192.168.1.10 - alice [10/Feb/2026:08:06:00 +0000] \"POST /token HTTP/1.1\" 200 512 \"-\" \"Mozilla/5.0\" rt=0.018"}`},
		{10, `{"service":"billing","host":"bill-1","status":503,"duration_ms":1200,"bytes":64,"ip":"10.0.2.20","url":"https://billing.example.com/charge","tags":["prod","billing"],"message":"Timeout connecting to 10.0.2.20 after 1200ms","_raw":"10.0.2.20 - svc [10/Feb/2026:08:10:00 +0000] \"POST /charge HTTP/1.1\" 503 64 \"-\" \"Go-http-client/2.0\" rt=1.200"}`},
		{11, `{"service":"billing","host":"bill-1","status":200,"duration_ms":150,"bytes":4096,"ip":"10.0.2.21","url":"https://billing.example.com/invoice?id=99","tags":["prod","billing"],"message":"Invoice 99 generated in 150ms","_raw":"10.0.2.21 - svc [10/Feb/2026:08:11:00 +0000] \"GET /invoice?id=99 HTTP/1.1\" 200 4096 \"-\" \"Go-http-client/2.0\" rt=0.150"}`},
		{15, `{"service":"api","host":"web-2","status":502,"duration_ms":800,"bytes":0,"ip":"203.0.113.5","url":"https://app.example.com/api/v2/checkout","tags":["prod","checkout"],"message":"Order 123e4567-e89b-12d3-a456-426614174000 failed from 203.0.113.5 after 800ms","_raw":"203.0.113.5 - dave [10/Feb/2026:08:15:00 +0000] \"POST /api/v2/checkout HTTP/1.1\" 502 0 \"-\" \"Mozilla/5.0\" rt=0.800"}`},
	}

	docs := make([]string, len(rawLines))
	times := make([]time.Time, len(rawLines))
	for i, r := range rawLines {
		docs[i] = r.doc
		times[i] = base.Add(time.Duration(r.min) * time.Minute)
	}
	return &memTables{
		tables: map[string]*colstore.Table{
			"logs": buildTableFromJSON(t, docs, times),
		},
	}, base.Add(time.Hour)
}

func TestSQLLogAnalyticsRegexAndGrok(t *testing.T) {
	tables, now := buildAnalyticsDataset(t)
	defer tables.Close()

	// 1. Regex operators (~, ~*, !~, REGEXP, NOT RLIKE)
	rows := runSQLQuery(t, `SELECT count(*) AS n FROM logs WHERE message ~ 'User [0-9]+'`, tables, now)
	if rows[0]["n"] != float64(2) {
		t.Fatalf("~ operator got %v, want 2", rows[0]["n"])
	}
	rows = runSQLQuery(t, `SELECT count(*) AS n FROM logs WHERE message ~* 'user [0-9]+'`, tables, now)
	if rows[0]["n"] != float64(3) { // "User 101", "User 202", "user 303"
		t.Fatalf("~* operator got %v, want 3", rows[0]["n"])
	}
	rows = runSQLQuery(t, `SELECT count(*) AS n FROM logs WHERE message !~* 'timeout' AND message NOT REGEXP 'Invalid'`, tables, now)
	if rows[0]["n"] != float64(6) {
		t.Fatalf("!~* / NOT REGEXP got %v, want 6", rows[0]["n"])
	}
	rows = runSQLQuery(t, `SELECT count(*) AS n FROM logs WHERE _raw RLIKE 'rt=[0-9]+\.[0-9]+'`, tables, now)
	if rows[0]["n"] != float64(8) {
		t.Fatalf("RLIKE got %v, want 8", rows[0]["n"])
	}

	// 2. Grok: 3-arg field extract, 2-arg single field, 2-arg multi-field object + folded ->> access, grok_match
	rows = runSQLQuery(t, `
		SELECT
			grok(_raw, '%{COMBINEDAPACHELOG}', 'clientip') AS ip,
			grok(_raw, '%{COMBINEDAPACHELOG}')->>'verb' AS verb,
			(grok(_raw, '%{COMBINEDAPACHELOG}')->>'response')::INT AS resp,
			grok(_raw, 'rt=%{NUMBER:rt}')::FLOAT AS rt
		FROM logs
		WHERE grok_match(_raw, '%{COMBINEDAPACHELOG}')
		ORDER BY resp DESC, rt DESC
		LIMIT 2
	`, tables, now)
	if len(rows) != 2 || rows[0]["ip"] != "10.0.2.20" || rows[0]["verb"] != "POST" || rows[0]["resp"] != float64(503) {
		t.Fatalf("grok query unexpected: %+v", rows)
	}
	if math.Abs(rows[0]["rt"].(float64)-1.2) > 1e-6 {
		t.Fatalf("grok single-field rt = %v, want 1.2", rows[0]["rt"])
	}

	// 3. Grok multi-field object via lateral alias (g->>'field' folds to columnar regexp_extract)
	rows = runSQLQuery(t, `
		SELECT
			grok_parse(_raw, '%{COMBINEDAPACHELOG}') AS g,
			g->>'auth' AS auth_user,
			(g->>'bytes')::INT AS sent
		FROM logs
		WHERE status = 200
		ORDER BY sent DESC
		LIMIT 1
	`, tables, now)
	if len(rows) != 1 || rows[0]["auth_user"] != "svc" || rows[0]["sent"] != float64(4096) {
		t.Fatalf("grok_parse lateral unexpected: %+v", rows)
	}

	// 4. regexp_extract with named group ((?P<name>...) and (?<name>...)) + regexp_extract_all
	rows = runSQLQuery(t, `
		SELECT
			regexp_extract(_raw, 'rt=(?<latency>[0-9.]+)', 'latency')::FLOAT AS lat,
			regexp_extract_all(message, '[0-9]+') AS nums
		FROM logs
		WHERE host = 'web-1' AND status = 200
	`, tables, now)
	if len(rows) != 1 || math.Abs(rows[0]["lat"].(float64)-0.02) > 1e-6 {
		t.Fatalf("named regexp_extract unexpected: %+v", rows)
	}
	nums := rows[0]["nums"].([]any)
	if len(nums) != 6 { // 101, 192, 168, 1, 10, 20
		t.Fatalf("regexp_extract_all nums = %v, want 6 elements", nums)
	}

	// 5. log_pattern clustering (UUIDs, IPs, numbers collapsed into <*>)
	rows = runSQLQuery(t, `
		SELECT log_pattern(message) AS pattern, count(*) AS hits
		FROM logs
		GROUP BY pattern
		ORDER BY hits DESC, pattern ASC
	`, tables, now)
	if len(rows) < 2 {
		t.Fatalf("expected clustered patterns, got %+v", rows)
	}
	if rows[0]["hits"] != float64(2) || rows[0]["pattern"] != "Order <*> failed from <*> after <*>ms" {
		t.Fatalf("top log_pattern unexpected: %+v", rows[0])
	}
	if rows[1]["hits"] != float64(2) || rows[1]["pattern"] != "User <*> logged in from <*> in <*>ms" {
		t.Fatalf("second log_pattern unexpected: %+v", rows[1])
	}
}

func TestSQLLogAnalyticsLateralEvalAndDistinctFrom(t *testing.T) {
	tables, now := buildAnalyticsDataset(t)
	defer tables.Close()

	// Lateral column aliases (Splunk eval-style chain in a single SELECT)
	rows := runSQLQuery(t, `
		SELECT
			host,
			duration_ms / 1000.0 AS dur_sec,
			multiIf(dur_sec >= 0.5, 'critical', dur_sec >= 0.1, 'slow', 'fast') AS tier,
			concat(host, ':', tier) AS label
		FROM logs
		WHERE service = 'api'
		ORDER BY dur_sec DESC
		LIMIT 2
	`, tables, now)
	if len(rows) != 2 || rows[0]["tier"] != "critical" || rows[0]["label"] != "web-2:critical" {
		t.Fatalf("lateral eval chain unexpected: %+v", rows)
	}
	if rows[1]["tier"] != "slow" || rows[1]["label"] != "web-1:slow" {
		t.Fatalf("second lateral eval row unexpected: %+v", rows[1])
	}

	// IS [NOT] DISTINCT FROM with NULLs
	rows = runSQLQuery(t, `
		SELECT
			(NULL IS DISTINCT FROM NULL) AS d_nn,
			(NULL IS NOT DISTINCT FROM NULL) AS nd_nn,
			(NULL IS DISTINCT FROM 1) AS d_n1,
			(1 IS NOT DISTINCT FROM 1) AS nd_11,
			(1 IS DISTINCT FROM 2) AS d_12
	`, tables, now)
	if rows[0]["d_nn"] != false || rows[0]["nd_nn"] != true || rows[0]["d_n1"] != true ||
		rows[0]["nd_11"] != true || rows[0]["d_12"] != true {
		t.Fatalf("IS DISTINCT FROM unexpected: %+v", rows[0])
	}
}

func TestSQLLogAnalyticsAggsArgMaxIfAndPercentiles(t *testing.T) {
	tables, now := buildAnalyticsDataset(t)
	defer tables.Close()

	// ClickHouse *If aggregates, Splunk pNN, argMin/argMax (non-_time!), string_agg, array_agg(DISTINCT)
	rows := runSQLQuery(t, `
		SELECT
			service,
			count(*) AS total,
			countIf(status >= 500) AS errors,
			count_if(status < 400) AS ok_cnt,
			round(errors * 100.0 / total, 1) AS err_pct,
			avgIf(duration_ms, status >= 500) AS err_avg_ms,
			p50(duration_ms) AS p50_ms,
			p95(duration_ms) AS p95_ms,
			quantileIf(0.99)(duration_ms, status >= 500) AS err_p99,
			argMax(host, duration_ms) AS slowest_host,
			argMin(host, duration_ms) AS fastest_host,
			string_agg(DISTINCT host, ',') AS hosts_csv,
			array_agg(DISTINCT host) AS hosts_arr
		FROM logs
		GROUP BY service
		ORDER BY service
	`, tables, now)
	if len(rows) != 3 {
		t.Fatalf("got %d service rows, want 3", len(rows))
	}
	api := rows[0]
	if api["service"] != "api" || api["total"] != float64(4) || api["errors"] != float64(2) ||
		api["ok_cnt"] != float64(2) || api["err_pct"] != float64(50) ||
		api["err_avg_ms"] != float64(625) || api["slowest_host"] != "web-2" ||
		api["fastest_host"] != "web-1" || api["hosts_csv"] != "web-1,web-2" {
		t.Fatalf("api stats unexpected: %+v", api)
	}
	// Verify arg_max works with a string ordering key (physical row fallback)
	rows = runSQLQuery(t, `
		SELECT arg_max(status, url) AS st_max_url, arg_min(status, url) AS st_min_url
		FROM logs
		WHERE service = 'api'
	`, tables, now)
	if rows[0]["st_max_url"] != float64(200) || rows[0]["st_min_url"] != float64(502) {
		t.Fatalf("string-keyed arg_max/arg_min unexpected: %+v", rows[0])
	}
}

func TestSQLLogAnalyticsBucketsTrendlinesAndWindows(t *testing.T) {
	tables, now := buildAnalyticsDataset(t)
	defer tables.Close()

	// Time bucketing (toStartOfFiveMinutes, time_bucket, bin) + moving average / WMA trendlines
	rows := runSQLQuery(t, `
		SELECT
			toStartOfFiveMinutes(_time) AS bucket,
			count(*) AS hits,
			sma(count(*)) OVER (ORDER BY bucket ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS sma2,
			wma(count(*)) OVER (ORDER BY bucket ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS wma2,
			percent_rank() OVER (ORDER BY bucket) AS prank,
			cume_dist() OVER (ORDER BY bucket) AS cdist,
			nth_value(count(*), 1) OVER (ORDER BY bucket ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS first_hits
		FROM logs
		GROUP BY bucket
		ORDER BY bucket
	`, tables, now)
	// Buckets: 08:00 (3 rows), 08:05 (2 rows), 08:10 (2 rows), 08:15 (1 row)
	if len(rows) != 4 {
		t.Fatalf("got %d buckets, want 4: %+v", len(rows), rows)
	}
	// Bucket 0: hits=3, sma2=3, wma2=3, prank=0, cdist=0.25, first_hits=3
	// Bucket 1: hits=2, sma2=(3+2)/2=2.5, wma2=(1*3+2*2)/3=7/3, prank=1/3, cdist=0.5
	if rows[1]["sma2"] != float64(2.5) {
		t.Fatalf("bucket 1 sma2 = %v, want 2.5", rows[1]["sma2"])
	}
	if math.Abs(rows[1]["wma2"].(float64)-7.0/3.0) > 1e-6 {
		t.Fatalf("bucket 1 wma2 = %v, want 2.333333", rows[1]["wma2"])
	}
	if math.Abs(rows[1]["prank"].(float64)-1.0/3.0) > 1e-6 || rows[1]["cdist"] != float64(0.5) {
		t.Fatalf("bucket 1 prank/cdist = %v/%v", rows[1]["prank"], rows[1]["cdist"])
	}
	if rows[3]["first_hits"] != float64(3) {
		t.Fatalf("bucket 3 first_hits = %v, want 3", rows[3]["first_hits"])
	}

	// Numeric bucketing: bin(duration_ms, 100), width_bucket
	rows = runSQLQuery(t, `
		SELECT
			bin(duration_ms, 500) AS dur_bin,
			width_bucket(duration_ms, 0, 1000, 4) AS wb,
			count(*) AS n
		FROM logs
		GROUP BY ALL
		ORDER BY dur_bin, wb
	`, tables, now)
	if len(rows) == 0 {
		t.Fatalf("numeric bucketing returned 0 rows")
	}

	// QUALIFY referencing SELECT window alias
	rows = runSQLQuery(t, `
		SELECT
			service,
			duration_ms,
			row_number() OVER (PARTITION BY service ORDER BY duration_ms DESC) AS rn
		FROM logs
		QUALIFY rn <= 1
		ORDER BY service
	`, tables, now)
	if len(rows) != 3 || rows[0]["duration_ms"] != float64(800) || rows[1]["duration_ms"] != float64(18) || rows[2]["duration_ms"] != float64(1200) {
		t.Fatalf("QUALIFY alias unexpected: %+v", rows)
	}
}

func TestSQLLogAnalyticsLimitByAndUnnest(t *testing.T) {
	tables, now := buildAnalyticsDataset(t)
	defer tables.Close()

	// ClickHouse LIMIT 2 BY service
	rows := runSQLQuery(t, `
		SELECT service, duration_ms
		FROM logs
		ORDER BY service ASC, duration_ms DESC
		LIMIT 2 BY service
	`, tables, now)
	// api has 4 -> top 2 (800, 450); auth has 2 -> 2 (18, 12); billing has 2 -> 2 (1200, 150) => 6 rows
	if len(rows) != 6 {
		t.Fatalf("LIMIT 2 BY service got %d rows, want 6: %+v", len(rows), rows)
	}
	if rows[0]["service"] != "api" || rows[0]["duration_ms"] != float64(800) || rows[1]["duration_ms"] != float64(450) {
		t.Fatalf("LIMIT 2 BY service api rows unexpected: %+v", rows[:2])
	}

	// ClickHouse LIMIT 1 OFFSET 1 BY service (2nd slowest per service)
	rows = runSQLQuery(t, `
		SELECT service, duration_ms
		FROM (
			SELECT service, duration_ms
			FROM logs
			ORDER BY service ASC, duration_ms DESC
			LIMIT 1 OFFSET 1 BY service
		) AS t
		ORDER BY service
	`, tables, now)
	if len(rows) != 3 || rows[0]["duration_ms"] != float64(450) || rows[1]["duration_ms"] != float64(12) || rows[2]["duration_ms"] != float64(150) {
		t.Fatalf("LIMIT 1 OFFSET 1 BY service unexpected: %+v", rows)
	}

	// UNNEST in FROM (CROSS JOIN UNNEST) + GROUP BY
	rows = runSQLQuery(t, `
		SELECT t.tag, count(*) AS hits
		FROM logs
		CROSS JOIN UNNEST(tags) AS t(tag)
		GROUP BY t.tag
		ORDER BY hits DESC, t.tag ASC
	`, tables, now)
	if len(rows) == 0 || rows[0]["tag"] != "prod" || rows[0]["hits"] != float64(6) {
		t.Fatalf("CROSS JOIN UNNEST unexpected: %+v", rows)
	}

	// Top-level SELECT unnest(expr) + GROUP BY
	rows = runSQLQuery(t, `
		SELECT unnest(tags) AS tag, count(*) AS hits
		FROM logs
		WHERE status >= 500
		GROUP BY tag
		ORDER BY hits DESC, tag ASC
	`, tables, now)
	if len(rows) != 3 || rows[0]["tag"] != "prod" || rows[0]["hits"] != float64(3) {
		t.Fatalf("SELECT unnest unexpected: %+v", rows)
	}
}

func TestSQLLogAnalyticsURLIPArrayStringHelpers(t *testing.T) {
	tables, now := buildAnalyticsDataset(t)
	defer tables.Close()

	rows := runSQLQuery(t, `
		SELECT
			url_protocol(url) AS proto,
			url_host(url) AS domain,
			url_path(url) AS upath,
			url_param(url, 'page') AS page,
			starts_with(url_path(url), '/api/') AS is_api,
			ends_with(url_host(url), 'example.com') AS is_ex,
			split_part(url_path(url), '/', 3) AS ver,
			is_ipv4(ip) AS v4,
			is_private_ip(ip) AS priv,
			int_to_ipv4(ipv4_to_int(ip)) AS ip_rt,
			array_contains(tags, 'auth') AS has_auth,
			array_position(tags, 'auth') AS auth_pos,
			array_sort(tags) AS sorted_tags,
			format_bytes(bytes) AS sz,
			clamp(duration_ms, 50, 500) AS clamped,
			lpad('7', 3, '0') AS padded
		FROM logs
		WHERE host = 'web-1' AND status = 200
	`, tables, now)
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	r := rows[0]
	if r["proto"] != "https" || r["domain"] != "app.example.com" || r["upath"] != "/api/v2/users" ||
		r["page"] != "1" || r["is_api"] != true || r["is_ex"] != true || r["ver"] != "v2" ||
		r["v4"] != true || r["priv"] != true || r["ip_rt"] != "192.168.1.10" ||
		r["has_auth"] != true || r["auth_pos"] != float64(2) || r["sz"] != "1.00 KiB" ||
		r["clamped"] != float64(50) || r["padded"] != "007" {
		t.Fatalf("helper functions unexpected: %+v", r)
	}
	sorted := r["sorted_tags"].([]any)
	if len(sorted) != 2 || sorted[0] != "auth" || sorted[1] != "prod" {
		t.Fatalf("array_sort unexpected: %+v", sorted)
	}
}

func TestSQLLogAnalyticsRealFiles(t *testing.T) {
	// Load real testdata/logs/backend_server.log (NDJSON) into colstore and query it.
	raw, err := os.ReadFile("../../testdata/logs/backend_server.log")
	if err != nil {
		t.Fatalf("read backend_server.log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	times := make([]time.Time, len(lines))
	for i, line := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		if tsStr, ok := m["timestamp"].(string); ok {
			if parsed, err := time.Parse(time.RFC3339Nano, tsStr); err == nil {
				times[i] = parsed
			}
		}
	}
	tables := &memTables{
		tables: map[string]*colstore.Table{
			"backend": buildTableFromJSON(t, lines, times),
		},
	}
	defer tables.Close()

	rows := runSQLQuery(t, `
		SELECT
			service,
			count(*) AS events,
			countIf(level = 'ERROR') AS errors,
			p95(duration_ms) AS p95_ms,
			argMax(path, duration_ms) AS slowest_path
		FROM backend
		GROUP BY service
		ORDER BY events DESC, service ASC
	`, tables, time.Date(2026, 2, 10, 12, 0, 0, 0, time.UTC))
	if len(rows) == 0 {
		t.Fatalf("expected non-empty service breakdown from backend_server.log")
	}
	total := 0
	for _, r := range rows {
		total += int(r["events"].(float64))
	}
	if total != len(lines) {
		t.Fatalf("sum(events) = %d, want %d", total, len(lines))
	}
}
