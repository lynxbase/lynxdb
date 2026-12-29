package sql_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

type memTables struct {
	tables map[string]*colstore.Table
}

func (m *memTables) Snapshot(name string) (*colstore.Snapshot, bool) {
	t, ok := m.tables[name]
	if !ok {
		return nil, false
	}
	return t.Snapshot(), true
}

func (m *memTables) Names() []string {
	names := make([]string, 0, len(m.tables))
	for k := range m.tables {
		names = append(names, k)
	}
	slices.Sort(names)
	return names
}

func (m *memTables) Close() {
	for _, t := range m.tables {
		t.Close()
	}
}

func buildTableFromJSON(t testing.TB, docs []string, times []time.Time) *colstore.Table {
	t.Helper()
	batch := shred.NewBatch(shred.Options{})
	for i, doc := range docs {
		var ts int64
		if i < len(times) {
			ts = times[i].UTC().UnixNano()
		}
		if err := batch.AddJSON([]byte(doc), ts); err != nil {
			t.Fatalf("AddJSON[%d]: %v", i, err)
		}
	}
	var buf bytes.Buffer
	pw := part.NewWriter(&buf, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := pw.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatalf("part.Open: %v", err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return tbl
}

func buildDiffDataset(t testing.TB) (*memTables, time.Time) {
	t.Helper()
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)

	hosts := []string{"web-1", "web-2", "api-1", "api-2", "worker-1"}
	regions := []string{"us-east", "eu-north", "ap-south"}
	services := []string{"frontend", "checkout", "payment", "cart"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	statuses := []int{200, 200, 201, 204, 400, 404, 500, 503}
	tenants := []string{"acme", "globex", "initech"}
	levels := []string{"INFO", "WARN", "ERROR"}
	messages := []string{
		"request completed successfully",
		"failed to place order due to timeout",
		"payment charge declined for card",
		"connection refused by upstream cache",
		"user login succeeded",
		"error processing checkout cart item",
	}

	var logDocs []string
	var logTimes []time.Time
	for i := 0; i < 60; i++ {
		ts := base.Add(time.Duration(i) * time.Minute)
		host := hosts[i%len(hosts)]
		region := regions[i%len(regions)]
		svc := services[i%len(services)]
		method := methods[i%len(methods)]
		status := statuses[i%len(statuses)]
		tenant := tenants[i%len(tenants)]
		level := levels[i%len(levels)]
		msg := messages[i%len(messages)]
		latency := float64((i%15)+1) * 10.5
		uid := (i % 12) + 1
		bytesSent := (i%9 + 1) * 128

		// Include some nullable fields to exercise NULL semantics.
		tagPart := fmt.Sprintf(`"tag":"t%d"`, i%4)
		if i%5 == 0 {
			tagPart = `"tag":null`
		}
		errCodePart := fmt.Sprintf(`"err_code":"E%d"`, i%3)
		if status < 400 {
			errCodePart = `"err_code":null`
		}
		doc := fmt.Sprintf(
			`{"id":%d,"host":%q,"region":%q,"service":%q,"tenant":%q,"level":%q,"status":%d,"latency":%.1f,"bytes":%d,"uid":%d,"msg":%q,%s,%s,"secret":"sec-%d","pii":{"ssn":"000-%02d","email":"u%d@example.com"},"http":{"method":%q,"status":%d,"path":"/v1/%s/%d"},"payload":{"http":{"status":%d,"method":%q}}}`,
			i+1, host, region, svc, tenant, level, status, latency, bytesSent, uid, msg, tagPart, errCodePart, i, i, uid, method, status, svc, i%5, status, method,
		)
		logDocs = append(logDocs, doc)
		logTimes = append(logTimes, ts)
	}

	var userDocs []string
	var userTimes []time.Time
	roles := []string{"admin", "editor", "viewer"}
	for u := 1; u <= 15; u++ {
		ts := base.Add(time.Duration(u) * time.Second)
		tenant := tenants[u%len(tenants)]
		doc := fmt.Sprintf(`{"uid":%d,"uname":"user_%d","role":%q,"tenant":%q,"secret":"user-sec-%d"}`, u, u, roles[u%len(roles)], tenant, u)
		userDocs = append(userDocs, doc)
		userTimes = append(userTimes, ts)
	}

	var archiveDocs []string
	var archiveTimes []time.Time
	for i := 0; i < 10; i++ {
		ts := base.Add(time.Duration(100+i) * time.Minute)
		tenant := tenants[i%len(tenants)]
		doc := fmt.Sprintf(`{"id":%d,"host":%q,"status":%d,"tenant":%q,"secret":"arch-sec-%d"}`, 1000+i, hosts[i%len(hosts)], statuses[i%len(statuses)], tenant, i)
		archiveDocs = append(archiveDocs, doc)
		archiveTimes = append(archiveTimes, ts)
	}

	tables := &memTables{
		tables: map[string]*colstore.Table{
			"logs":    buildTableFromJSON(t, logDocs, logTimes),
			"users":   buildTableFromJSON(t, userDocs, userTimes),
			"archive": buildTableFromJSON(t, archiveDocs, archiveTimes),
		},
	}
	return tables, base.Add(2 * time.Hour)
}

func resultJSONLines(r *columnar.Result) string {
	var buf []byte
	for i := 0; i < r.Len(); i++ {
		if i > 0 {
			buf = append(buf, '\n')
		}
		buf = r.AppendJSON(buf, i)
	}
	return string(buf)
}

func runCompiled(t testing.TB, c *query.Compiled, tables columnar.Tables, now time.Time) *columnar.Result {
	t.Helper()
	res, err := columnar.Run(context.Background(), c.Plan, tables, columnar.Options{
		Now:     now,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("columnar.Run failed for %q: %v\nplan:\n%s", c.Source, err, ir.Render(c.Plan))
	}
	return res
}

type diffPair struct {
	name   string
	ppl    string
	sql    string
	policy *query.Policy
}

func TestPPLSQLDifferential(t *testing.T) {
	tables, now := buildDiffDataset(t)
	defer tables.Close()

	polAcme, err := (query.Policy{}).Narrow("tenant = 'acme'", []string{"secret", "pii.*"})
	if err != nil {
		t.Fatal(err)
	}

	var pairs []diffPair
	add := func(name, pplQ, sqlQ string) {
		pairs = append(pairs, diffPair{name: name, ppl: pplQ, sql: sqlQ})
	}
	addPol := func(name, pplQ, sqlQ string, p *query.Policy) {
		pairs = append(pairs, diffPair{name: name, ppl: pplQ, sql: sqlQ, policy: p})
	}

	// 1. Filters & comparisons (30 pairs)
	for _, st := range []int{200, 201, 204, 400, 404, 500, 503} {
		add(fmt.Sprintf("filter_status_eq_%d", st),
			fmt.Sprintf("source=logs | where status = %d | fields id, host, status | sort id", st),
			fmt.Sprintf("SELECT id, host, status FROM logs WHERE status = %d ORDER BY id", st))
		add(fmt.Sprintf("filter_status_ge_%d", st),
			fmt.Sprintf("source=logs | where status >= %d | fields id, status | sort id", st),
			fmt.Sprintf("SELECT id, status FROM logs WHERE status >= %d ORDER BY id", st))
	}
	for _, host := range []string{"web-1", "web-2", "api-1", "api-2", "worker-1"} {
		add("filter_host_"+host,
			fmt.Sprintf("source=logs | where host = '%s' | fields id, host, latency | sort id", host),
			fmt.Sprintf("SELECT id, host, latency FROM logs WHERE host = '%s' ORDER BY id", host))
	}
	for _, svc := range []string{"frontend", "checkout", "payment", "cart"} {
		add("filter_svc_and_status_"+svc,
			fmt.Sprintf("source=logs | where service = '%s' and status >= 400 | fields id, service, status | sort id", svc),
			fmt.Sprintf("SELECT id, service, status FROM logs WHERE service = '%s' AND status >= 400 ORDER BY id", svc))
		add("filter_svc_or_"+svc,
			fmt.Sprintf("source=logs | where service = '%s' or level = 'ERROR' | fields id, service, level | sort id", svc),
			fmt.Sprintf("SELECT id, service, level FROM logs WHERE service = '%s' OR level = 'ERROR' ORDER BY id", svc))
	}
	add("filter_not_eq", "source=logs | where status != 200 | fields id, status | sort id", "SELECT id, status FROM logs WHERE status <> 200 ORDER BY id")
	add("filter_between", "source=logs | where status between 400 and 500 | fields id, status | sort id", "SELECT id, status FROM logs WHERE status BETWEEN 400 AND 500 ORDER BY id")
	add("filter_not_between", "source=logs | where status not between 200 and 299 | fields id, status | sort id", "SELECT id, status FROM logs WHERE status NOT BETWEEN 200 AND 299 ORDER BY id")
	add("filter_in_list", "source=logs | where status in (200, 404, 503) | fields id, status | sort id", "SELECT id, status FROM logs WHERE status IN (200, 404, 503) ORDER BY id")
	add("filter_not_in_list", "source=logs | where host not in ('web-1', 'api-1') | fields id, host | sort id", "SELECT id, host FROM logs WHERE host NOT IN ('web-1', 'api-1') ORDER BY id")
	add("filter_is_null", "source=logs | where isnull(tag) | fields id | sort id", "SELECT id FROM logs WHERE tag IS NULL ORDER BY id")
	add("filter_is_not_null", "source=logs | where isnotnull(tag) | fields id, tag | sort id", "SELECT id, tag FROM logs WHERE tag IS NOT NULL ORDER BY id")
	add("filter_like_prefix", "source=logs | where like(host, 'web%') | fields id, host | sort id", "SELECT id, host FROM logs WHERE host LIKE 'web%' ORDER BY id")
	add("filter_like_contains", "source=logs | where like(msg, '%order%') | fields id, msg | sort id", "SELECT id, msg FROM logs WHERE msg LIKE '%order%' ORDER BY id")
	add("filter_ilike", "source=logs | where ilike(msg, '%FAILED%') | fields id, msg | sort id", "SELECT id, msg FROM logs WHERE msg ILIKE '%FAILED%' ORDER BY id")
	add("filter_not_like", "source=logs | where not like(host, 'api%') | fields id, host | sort id", "SELECT id, host FROM logs WHERE host NOT LIKE 'api%' ORDER BY id")

	// 2. Nested JSON dotted paths & -> / ->> operators (25 pairs)
	for _, method := range []string{"GET", "POST", "PUT", "DELETE"} {
		add("dotted_method_"+method,
			fmt.Sprintf("source=logs | where http.method = '%s' | fields id, http.method, http.status | sort id", method),
			fmt.Sprintf("SELECT id, http.method, http.status FROM logs WHERE http.method = '%s' ORDER BY id", method))
		add("json_arrow_method_"+method,
			fmt.Sprintf("source=logs | where payload.http.method = '%s' | eval m = payload.http.method | fields id, m | sort id", method),
			fmt.Sprintf("SELECT id, payload->'$.http.method' AS m FROM logs WHERE payload->'http'->'method' = '%s' ORDER BY id", method))
		add("json_arrow_text_"+method,
			fmt.Sprintf("source=logs | where payload.http.method = '%s' | eval s = cast(payload.http.status as string) | fields id, s | sort id", method),
			fmt.Sprintf("SELECT id, payload->>'$.http.status' AS s FROM logs WHERE payload->>'$.http.method' = '%s' ORDER BY id", method))
	}
	add("dotted_alias_strip", "source=logs | where http.status >= 500 | fields id, http.status, http.path | sort id", "SELECT l.id, l.http.status, l.http.path FROM logs AS l WHERE l.http.status >= 500 ORDER BY l.id")
	add("dotted_group_by", "source=logs | stats count() as c by http.method | fields http.method, c | sort http.method", "SELECT http.method, COUNT(*) AS c FROM logs GROUP BY http.method ORDER BY http.method")
	add("dotted_group_by_all", "source=logs | stats count() as c, sum(bytes) as b by http.method, http.status | fields http.method, http.status, c, b | sort http.method, http.status", "SELECT http.method, http.status, COUNT(*) AS c, SUM(bytes) AS b FROM logs GROUP BY ALL ORDER BY http.method, http.status")
	add("dotted_pii_path", "source=logs | where status = 500 | fields id, pii.email | sort id", "SELECT id, pii.email FROM logs WHERE status = 500 ORDER BY id")
	add("dotted_quoted_path", "source=logs | where status = 200 | fields id, `http.status` | sort id", `SELECT id, "http.status" FROM logs WHERE status = 200 ORDER BY id`)
	add("dotted_http_path_like", "source=logs | where like(http.path, '/v1/payment/%') | fields id, http.path | sort id", "SELECT id, http.path FROM logs WHERE http.path LIKE '/v1/payment/%' ORDER BY id")
	add("dotted_agg_avg_latency", "source=logs | stats avg(latency) as a by http.method | fields http.method, a | sort http.method", "SELECT http.method, AVG(latency) AS a FROM logs GROUP BY http.method ORDER BY http.method")
	add("dotted_agg_min_max", "source=logs | stats min(http.status) as lo, max(http.status) as hi by region | fields region, lo, hi | sort region", "SELECT region, MIN(http.status) AS lo, MAX(http.status) AS hi FROM logs GROUP BY region ORDER BY region")
	add("dotted_distinct", "source=logs | stats count() as _c by http.method, region | fields http.method, region | sort http.method, region", "SELECT DISTINCT http.method, region FROM logs ORDER BY http.method, region")
	add("dotted_having", "source=logs | stats count() as c by http.status | where c > 5 | fields http.status, c | sort http.status", "SELECT http.status, COUNT(*) AS c FROM logs GROUP BY http.status HAVING COUNT(*) > 5 ORDER BY http.status")
	add("dotted_json_extract_cast", "source=logs | eval st = cast(payload.http.status as string) | where st = '500' | fields id, st | sort id", "SELECT id, payload->>'$.http.status' AS st FROM logs WHERE payload->>'$.http.status' = '500' ORDER BY id")
	add("dotted_table_implicit_prefix", "source=logs | where http.status = 404 | fields id, http.status | sort id", "SELECT logs.id, logs.http.status FROM logs WHERE logs.http.status = 404 ORDER BY logs.id")
	add("dotted_case_expr", "source=logs | eval ok = case(http.status < 400, 'ok' else 'err') | fields id, ok | sort id", "SELECT id, CASE WHEN http.status < 400 THEN 'ok' ELSE 'err' END AS ok FROM logs ORDER BY id")

	// 3. Scalar expressions & functions (35 pairs)
	add("arith_add", "source=logs | eval x = id + 10 | fields id, x | sort id", "SELECT id, id + 10 AS x FROM logs ORDER BY id")
	add("arith_sub", "source=logs | eval x = bytes - 64 | fields id, x | sort id", "SELECT id, bytes - 64 AS x FROM logs ORDER BY id")
	add("arith_mul", "source=logs | eval x = status * 2 | fields id, x | sort id", "SELECT id, status * 2 AS x FROM logs ORDER BY id")
	add("arith_div", "source=logs | eval x = bytes / 64 | fields id, x | sort id", "SELECT id, bytes / 64 AS x FROM logs ORDER BY id")
	add("arith_mod", "source=logs | eval x = id % 7 | fields id, x | sort id", "SELECT id, id % 7 AS x FROM logs ORDER BY id")
	add("arith_neg", "source=logs | eval x = -id | fields id, x | sort id", "SELECT id, -id AS x FROM logs ORDER BY id")
	add("fn_abs", "source=logs | eval x = abs(status - 400) | fields id, x | sort id", "SELECT id, ABS(status - 400) AS x FROM logs ORDER BY id")
	add("fn_ceil", "source=logs | eval x = ceil(latency) | fields id, x | sort id", "SELECT id, CEIL(latency) AS x FROM logs ORDER BY id")
	add("fn_floor", "source=logs | eval x = floor(latency) | fields id, x | sort id", "SELECT id, FLOOR(latency) AS x FROM logs ORDER BY id")
	add("fn_round", "source=logs | eval x = round(latency) | fields id, x | sort id", "SELECT id, ROUND(latency) AS x FROM logs ORDER BY id")
	add("fn_sqrt", "source=logs | eval x = round(sqrt(bytes), 2) | fields id, x | sort id", "SELECT id, ROUND(SQRT(bytes), 2) AS x FROM logs ORDER BY id")
	add("fn_upper", "source=logs | eval x = upper(host) | fields id, x | sort id", "SELECT id, UPPER(host) AS x FROM logs ORDER BY id")
	add("fn_lower", "source=logs | eval x = lower(level) | fields id, x | sort id", "SELECT id, LOWER(level) AS x FROM logs ORDER BY id")
	add("fn_length", "source=logs | eval x = length(msg) | fields id, x | sort id", "SELECT id, LENGTH(msg) AS x FROM logs ORDER BY id")
	add("fn_char_length", "source=logs | eval x = char_length(host) | fields id, x | sort id", "SELECT id, CHAR_LENGTH(host) AS x FROM logs ORDER BY id")
	add("fn_octet_length", "source=logs | eval x = octet_length(host) | fields id, x | sort id", "SELECT id, OCTET_LENGTH(host) AS x FROM logs ORDER BY id")
	add("fn_substr", "source=logs | eval x = substring(host, 1, 3) | fields id, x | sort id", "SELECT id, SUBSTR(host, 1, 3) AS x FROM logs ORDER BY id")
	add("fn_left_right", "source=logs | eval l = left(host, 3), r = right(host, 2) | fields id, l, r | sort id", "SELECT id, LEFT(host, 3) AS l, RIGHT(host, 2) AS r FROM logs ORDER BY id")
	add("fn_concat", "source=logs | eval x = concat(region, ':', host) | fields id, x | sort id", "SELECT id, CONCAT(region, ':', host) AS x FROM logs ORDER BY id")
	add("fn_concat_op", "source=logs | eval x = concat(host, '-ok') | fields id, x | sort id", "SELECT id, host || '-ok' AS x FROM logs ORDER BY id")
	add("fn_concat_ws", "source=logs | eval x = concat_ws('/', region, service, host) | fields id, x | sort id", "SELECT id, CONCAT_WS('/', region, service, host) AS x FROM logs ORDER BY id")
	add("fn_reverse", "source=logs | eval x = reverse(host) | fields id, x | sort id", "SELECT id, REVERSE(host) AS x FROM logs ORDER BY id")
	add("fn_trim", "source=logs | eval x = trim(concat(' ', host, ' ')) | fields id, x | sort id", "SELECT id, TRIM(CONCAT(' ', host, ' ')) AS x FROM logs ORDER BY id")
	add("fn_locate_strpos", "source=logs | eval x = locate('-', host) | fields id, x | sort id", "SELECT id, STRPOS(host, '-') AS x FROM logs ORDER BY id")
	add("fn_regexp_replace", "source=logs | eval x = regexp_replace(host, '-[0-9]+$', '') | fields id, x | sort id", "SELECT id, REGEXP_REPLACE(host, '-[0-9]+$', '') AS x FROM logs ORDER BY id")
	add("fn_regexp_match", "source=logs | where regexp_match(host, '^api-') | fields id, host | sort id", "SELECT id, host FROM logs WHERE REGEXP_MATCH(host, '^api-') ORDER BY id")
	add("fn_coalesce", "source=logs | eval x = coalesce(tag, 'none') | fields id, x | sort id", "SELECT id, COALESCE(tag, 'none') AS x FROM logs ORDER BY id")
	add("fn_ifnull", "source=logs | eval x = ifnull(err_code, 'OK') | fields id, x | sort id", "SELECT id, IFNULL(err_code, 'OK') AS x FROM logs ORDER BY id")
	add("fn_nullif", "source=logs | eval x = nullif(status, 200) | fields id, x | sort id", "SELECT id, NULLIF(status, 200) AS x FROM logs ORDER BY id")
	add("fn_if", "source=logs | eval x = if(status >= 500, 1, 0) | fields id, x | sort id", "SELECT id, IF(status >= 500, 1, 0) AS x FROM logs ORDER BY id")
	add("fn_case_simple", "source=logs | eval x = case(level = 'ERROR', 3, level = 'WARN', 2 else 1) | fields id, x | sort id", "SELECT id, CASE level WHEN 'ERROR' THEN 3 WHEN 'WARN' THEN 2 ELSE 1 END AS x FROM logs ORDER BY id")
	add("fn_cast_str", "source=logs | eval x = cast(status as string) | fields id, x | sort id", "SELECT id, CAST(status AS VARCHAR) AS x FROM logs ORDER BY id")
	add("fn_try_cast_int", "source=logs | eval x = cast(tag as int) | fields id, x | sort id", "SELECT id, TRY_CAST(tag AS INT) AS x FROM logs ORDER BY id")
	add("fn_extract_minute", "source=logs | eval m = minute(_time) | fields id, m | sort id", "SELECT id, EXTRACT(MINUTE FROM _time) AS m FROM logs ORDER BY id")
	add("fn_date_trunc", "source=logs | bin _time span=5m as tb | stats count() as c by tb | fields tb, c | sort tb", "SELECT time_bucket('5m', _time) AS tb, COUNT(*) AS c FROM logs GROUP BY tb ORDER BY tb")

	// 4. Aggregations, GROUP BY, GROUP BY ALL, HAVING (45 pairs)
	add("agg_count_all", "source=logs | stats count() as c", "SELECT COUNT(*) AS c FROM logs")
	add("agg_count_col", "source=logs | stats count(tag) as c", "SELECT COUNT(tag) AS c FROM logs")
	add("agg_count_distinct_host", "source=logs | stats dc(host) as d", "SELECT COUNT(DISTINCT host) AS d FROM logs")
	add("agg_count_distinct_uid", "source=logs | stats dc(uid) as d", "SELECT COUNT(DISTINCT uid) AS d FROM logs")
	add("agg_uniq_approx", "source=logs | stats distinct_count_approx(uid) as d", "SELECT uniq(uid) AS d FROM logs")
	add("agg_sum_bytes", "source=logs | stats sum(bytes) as s", "SELECT SUM(bytes) AS s FROM logs")
	add("agg_avg_latency", "source=logs | stats avg(latency) as a", "SELECT AVG(latency) AS a FROM logs")
	add("agg_min_max_latency", "source=logs | stats min(latency) as lo, max(latency) as hi", "SELECT MIN(latency) AS lo, MAX(latency) AS hi FROM logs")
	add("agg_stddev_var", "source=logs | stats stddev_samp(latency) as ss, stddev_pop(latency) as sp, var_samp(latency) as vs, var_pop(latency) as vp", "SELECT STDDEV_SAMP(latency) AS ss, STDDEV_POP(latency) AS sp, VAR_SAMP(latency) AS vs, VAR_POP(latency) AS vp FROM logs")
	add("agg_median", "source=logs | stats median(latency) as med", "SELECT MEDIAN(latency) AS med FROM logs")
	add("agg_quantile_99", "source=logs | stats percentile(latency, 99) as p99", "SELECT quantile(0.99)(latency) AS p99 FROM logs")
	add("agg_percentile_cont", "source=logs | stats percentile(latency, 95) as p95", "SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY latency) AS p95 FROM logs")
	add("agg_count_filter", "source=logs | stats count(eval(status >= 500)) as errs", "SELECT COUNT(*) FILTER (WHERE status >= 500) AS errs FROM logs")
	for _, gcol := range []string{"host", "region", "service", "level", "tenant", "status"} {
		add("groupby_"+gcol+"_count",
			fmt.Sprintf("source=logs | stats count() as c by %s | fields %s, c | sort %s", gcol, gcol, gcol),
			fmt.Sprintf("SELECT %s, COUNT(*) AS c FROM logs GROUP BY %s ORDER BY %s", gcol, gcol, gcol))
		add("groupby_"+gcol+"_sum_avg",
			fmt.Sprintf("source=logs | stats sum(bytes) as s, avg(latency) as a by %s | fields %s, s, a | sort %s", gcol, gcol, gcol),
			fmt.Sprintf("SELECT %s, SUM(bytes) AS s, AVG(latency) AS a FROM logs GROUP BY %s ORDER BY %s", gcol, gcol, gcol))
		add("groupby_"+gcol+"_dc",
			fmt.Sprintf("source=logs | stats dc(uid) as u, count() as c by %s | fields %s, u, c | sort %s", gcol, gcol, gcol),
			fmt.Sprintf("SELECT %s, COUNT(DISTINCT uid) AS u, COUNT(*) AS c FROM logs GROUP BY %s ORDER BY %s", gcol, gcol, gcol))
		add("groupby_all_"+gcol,
			fmt.Sprintf("source=logs | stats min(latency) as lo, max(latency) as hi by %s | fields %s, lo, hi | sort %s", gcol, gcol, gcol),
			fmt.Sprintf("SELECT %s, MIN(latency) AS lo, MAX(latency) AS hi FROM logs GROUP BY ALL ORDER BY %s", gcol, gcol))
	}
	add("groupby_multi_2", "source=logs | stats count() as c, sum(bytes) as s by region, service | fields region, service, c, s | sort region, service", "SELECT region, service, COUNT(*) AS c, SUM(bytes) AS s FROM logs GROUP BY region, service ORDER BY region, service")
	add("groupby_multi_3", "source=logs | stats count() as c by region, service, level | fields region, service, level, c | sort region, service, level", "SELECT region, service, level, COUNT(*) AS c FROM logs GROUP BY ALL ORDER BY ALL")
	add("groupby_expr", "source=logs | eval bucket = status / 100 | stats count() as c by bucket | fields bucket, c | sort bucket", "SELECT status / 100 AS bucket, COUNT(*) AS c FROM logs GROUP BY bucket ORDER BY bucket")
	add("groupby_pos", "source=logs | stats count() as c by region, level | fields region, level, c | sort region, level", "SELECT region, level, COUNT(*) AS c FROM logs GROUP BY 1, 2 ORDER BY 1, 2")
	add("having_count", "source=logs | stats count() as c by host | where c >= 12 | fields host, c | sort host", "SELECT host, COUNT(*) AS c FROM logs GROUP BY host HAVING COUNT(*) >= 12 ORDER BY host")
	add("having_only_agg", "source=logs | stats count() as c by service | where c > 10 | fields service | sort service", "SELECT service FROM logs GROUP BY service HAVING COUNT(*) > 10 ORDER BY service")
	add("having_avg", "source=logs | stats avg(latency) as a by service | where a > 50 | fields service, a | sort service", "SELECT service, AVG(latency) AS a FROM logs GROUP BY service HAVING AVG(latency) > 50 ORDER BY service")
	add("having_compound", "source=logs | stats count() as c, sum(bytes) as s by region | where c >= 15 and s > 10000 | fields region, c, s | sort region", "SELECT region, COUNT(*) AS c, SUM(bytes) AS s FROM logs GROUP BY region HAVING COUNT(*) >= 15 AND SUM(bytes) > 10000 ORDER BY region")
	add("date_trunc_minute_group", "source=logs | bin _time span=10m as m | stats count() as c by m | fields m, c | sort m", "SELECT time_bucket('10m', _time) AS m, COUNT(*) AS c FROM logs GROUP BY m ORDER BY m")
	add("date_trunc_hour_group", "source=logs | bin _time span=1h as h | stats count() as c by h | fields h, c | sort h", "SELECT DATE_TRUNC('hour', _time) AS h, COUNT(*) AS c FROM logs GROUP BY DATE_TRUNC('hour', _time) ORDER BY DATE_TRUNC('hour', _time)")

	// 5. ORDER BY, LIMIT, OFFSET, DISTINCT, EXCLUDE/REPLACE (25 pairs)
	for _, lim := range []int{1, 5, 10, 25} {
		add(fmt.Sprintf("order_limit_%d", lim),
			fmt.Sprintf("source=logs | fields id, host, status | sort id | head %d", lim),
			fmt.Sprintf("SELECT id, host, status FROM logs ORDER BY id LIMIT %d", lim))
		add(fmt.Sprintf("order_desc_limit_%d", lim),
			fmt.Sprintf("source=logs | fields id, latency | sort - id | head %d", lim),
			fmt.Sprintf("SELECT id, latency FROM logs ORDER BY id DESC LIMIT %d", lim))
		add(fmt.Sprintf("order_offset_%d", lim),
			fmt.Sprintf("source=logs | fields id, host | sort id | head %d from 5", lim),
			fmt.Sprintf("SELECT id, host FROM logs ORDER BY id LIMIT %d OFFSET 5", lim))
	}
	add("order_multi_keys", "source=logs | fields id, region, status | sort region, - status, id | head 20", "SELECT id, region, status FROM logs ORDER BY region ASC, status DESC, id ASC LIMIT 20")
	add("order_by_all_asc", "source=logs | fields region, host, id | sort region, host, id | head 15", "SELECT region, host, id FROM logs ORDER BY ALL LIMIT 15")
	add("order_by_all_desc", "source=logs | fields region, host, id | sort - region, - host, - id | head 15", "SELECT region, host, id FROM logs ORDER BY ALL DESC LIMIT 15")
	add("order_by_unprojected", "source=logs | sort - id | fields host, status | head 10", "SELECT host, status FROM logs ORDER BY id DESC LIMIT 10")
	add("order_nulls_first", "source=logs | fields id, tag | sort tag, id | head 20", "SELECT id, tag FROM logs ORDER BY tag ASC NULLS FIRST, id ASC LIMIT 20")
	add("order_nulls_last", "source=logs | fields id, tag | sort - tag, id | head 20", "SELECT id, tag FROM logs ORDER BY tag DESC NULLS LAST, id ASC LIMIT 20")
	add("distinct_single", "source=logs | stats count() as _c by host | fields host | sort host", "SELECT DISTINCT host FROM logs ORDER BY host")
	add("distinct_pair", "source=logs | stats count() as _c by region, service | fields region, service | sort region, service", "SELECT DISTINCT region, service FROM logs ORDER BY region, service")
	add("distinct_filtered", "source=logs | where status >= 500 | stats count() as _c by service | fields service | sort service", "SELECT DISTINCT service FROM logs WHERE status >= 500 ORDER BY service")
	add("exclude_cols", "source=logs | where id <= 5 | fields - secret, pii.ssn, pii.email, _raw | sort id", "SELECT * EXCLUDE (secret, `pii.ssn`, `pii.email`, _raw) FROM logs WHERE id <= 5 ORDER BY id")
	add("replace_col", "source=logs | where id <= 5 | eval host = upper(host) | fields id, host | sort id", "SELECT id, host FROM (SELECT * REPLACE (UPPER(host) AS host) FROM logs WHERE id <= 5) sub ORDER BY id")
	add("top_groups_limit", "source=logs | stats count() as c by host | fields host, c | sort - c, host | head 3", "SELECT host, COUNT(*) AS c FROM logs GROUP BY host ORDER BY c DESC, host ASC LIMIT 3")
	add("top_groups_offset", "source=logs | stats count() as c by service | fields service, c | sort - c, service | head 2 from 1", "SELECT service, COUNT(*) AS c FROM logs GROUP BY service ORDER BY c DESC, service ASC LIMIT 2 OFFSET 1")

	// 6. JOINs, UNION ALL, CTEs, Subqueries (25 pairs)
	add("join_inner",
		"source=logs | where id <= 20 | join type=inner left=a right=b on a.uid = b.uid [ source=users ] | eval id = a.id, uname = b.uname, role = b.role | fields id, uname, role | sort id",
		"SELECT a.id, b.uname, b.role FROM logs a INNER JOIN users b ON a.uid = b.uid WHERE a.id <= 20 ORDER BY a.id")
	add("join_left",
		"source=logs | where id <= 20 | join type=left left=a right=b on a.uid = b.uid [ source=users | where role = 'admin' ] | eval id = a.id, role = b.role | fields id, role | sort id",
		"SELECT a.id, b.role FROM logs a LEFT JOIN (SELECT uid, role FROM users WHERE role = 'admin') b ON a.uid = b.uid WHERE a.id <= 20 ORDER BY a.id")
	add("join_semi",
		"source=logs | join type=semi left=a right=b on a.uid = b.uid [ source=users | where role = 'admin' ] | fields id, uid | sort id",
		"SELECT a.id, a.uid FROM logs a LEFT SEMI JOIN (SELECT uid FROM users WHERE role = 'admin') b ON a.uid = b.uid ORDER BY a.id")
	add("join_anti",
		"source=logs | join type=anti left=a right=b on a.uid = b.uid [ source=users | where role = 'admin' ] | fields id, uid | sort id",
		"SELECT a.id, a.uid FROM logs a LEFT ANTI JOIN (SELECT uid FROM users WHERE role = 'admin') b ON a.uid = b.uid ORDER BY a.id")
	add("join_agg_by_role",
		"source=logs | join type=inner left=a right=b on a.uid = b.uid [ source=users ] | eval role = b.role | stats count() as c by role | fields role, c | sort role",
		"SELECT b.role, COUNT(*) AS c FROM logs a JOIN users b ON a.uid = b.uid GROUP BY b.role ORDER BY b.role")
	add("join_dc_on_match",
		"source=logs | where status >= 500 | join type=inner left=a right=b on a.uid = b.uid [ source=users | where role = 'editor' ] | eval uid = a.uid | stats dc(uid) as u",
		"SELECT COUNT(DISTINCT a.uid) AS u FROM logs a JOIN users b ON a.uid = b.uid WHERE a.status >= 500 AND b.role = 'editor'")
	add("union_all_basic",
		"source=logs | where id <= 5 | fields id, host, status | append [ source=archive | where id <= 1003 | fields id, host, status ] | sort id",
		"SELECT id, host, status FROM logs WHERE id <= 5 UNION ALL SELECT id, host, status FROM archive WHERE id <= 1003 ORDER BY id")
	add("union_all_renamed",
		"source=logs | where id <= 3 | fields id, host | append [ source=users | where uid <= 3 | rename uid as id, uname as host | fields id, host ] | sort id, host",
		"SELECT id, host FROM logs WHERE id <= 3 UNION ALL SELECT uid, uname FROM users WHERE uid <= 3 ORDER BY id, host")
	add("union_distinct",
		"source=logs | fields host | append [ source=archive | fields host ] | stats count() as _c by host | fields host | sort host",
		"SELECT host FROM logs UNION SELECT host FROM archive ORDER BY host")
	add("subquery_in",
		"source=logs | where uid in [ source=users | where role = 'admin' | fields uid ] | fields id, uid | sort id",
		"SELECT id, uid FROM logs WHERE uid IN (SELECT uid FROM users WHERE role = 'admin') ORDER BY id")
	add("subquery_not_in",
		"source=logs | where uid not in [ source=users | where role = 'admin' | fields uid ] | fields id, uid | sort id",
		"SELECT id, uid FROM logs WHERE uid NOT IN (SELECT uid FROM users WHERE role = 'admin') ORDER BY id")
	add("subquery_exists_uncorr",
		"source=logs | where id <= 5 and exists [ source=users | where role = 'admin' | fields uid ] | fields id | sort id",
		"SELECT id FROM logs WHERE id <= 5 AND EXISTS (SELECT 1 FROM users WHERE role = 'admin') ORDER BY id")
	add("subquery_exists_corr",
		"source=logs | where exists [ source=users | where uid = logs.uid and role = 'admin' | fields uid ] | fields id, uid | sort id",
		"SELECT a.id, a.uid FROM logs a WHERE EXISTS (SELECT 1 FROM users b WHERE b.uid = a.uid AND b.role = 'admin') ORDER BY a.id")
	add("subquery_not_exists_corr",
		"source=logs | where not exists [ source=users | where uid = logs.uid and role = 'admin' | fields uid ] | fields id, uid | sort id",
		"SELECT a.id, a.uid FROM logs a WHERE NOT EXISTS (SELECT 1 FROM users b WHERE b.uid = a.uid AND b.role = 'admin') ORDER BY a.id")
	add("subquery_scalar",
		"source=logs | where bytes > [ source=logs | stats avg(bytes) as a ] | fields id, bytes | sort id",
		"SELECT id, bytes FROM logs WHERE bytes > (SELECT AVG(bytes) FROM logs) ORDER BY id")
	add("cte_single_ref",
		"source=logs | where status >= 500 | stats count() as c by host | fields host, c | sort host",
		"WITH errs AS (SELECT host, status FROM logs WHERE status >= 500) SELECT host, COUNT(*) AS c FROM errs GROUP BY host ORDER BY host")
	add("cte_multi_ref",
		"source=logs | where status >= 500 | stats count() as c by host | where c > [ source=logs | where status >= 500 | stats count() as c by host | stats avg(c) as a ] | fields host, c | sort host",
		"WITH hc AS (SELECT host, COUNT(*) AS c FROM logs WHERE status >= 500 GROUP BY host) SELECT host, c FROM hc WHERE c > (SELECT AVG(c) FROM hc) ORDER BY host")
	add("derived_table_agg",
		"source=logs | stats count() as c by service | where c > 10 | fields service, c | sort service",
		"SELECT sub.service, sub.c FROM (SELECT service, COUNT(*) AS c FROM logs GROUP BY service) sub WHERE sub.c > 10 ORDER BY sub.service")

	// 7. Window & QUALIFY (15 pairs)
	add("win_partition_count",
		"source=logs | where id <= 15 | eventstats count() as cnt by host | fields id, host, cnt | sort id",
		"SELECT id, host, COUNT(*) OVER (PARTITION BY host) AS cnt FROM logs WHERE id <= 15 ORDER BY id")
	add("win_partition_sum",
		"source=logs | where id <= 15 | eventstats sum(bytes) as tot by region | fields id, region, tot | sort id",
		"SELECT id, region, SUM(bytes) OVER (PARTITION BY region) AS tot FROM logs WHERE id <= 15 ORDER BY id")
	add("win_partition_avg",
		"source=logs | where id <= 15 | eventstats avg(latency) as a by service | fields id, service, a | sort id",
		"SELECT id, service, AVG(latency) OVER (PARTITION BY service) AS a FROM logs WHERE id <= 15 ORDER BY id")
	add("win_partition_min_max",
		"source=logs | where id <= 15 | eventstats min(status) as lo, max(status) as hi by host | fields id, host, lo, hi | sort id",
		"SELECT id, host, MIN(status) OVER (PARTITION BY host) AS lo, MAX(status) OVER (PARTITION BY host) AS hi FROM logs WHERE id <= 15 ORDER BY id")
	add("win_global_sum",
		"source=logs | where id <= 10 | eventstats sum(bytes) as tot | fields id, tot | sort id",
		"SELECT id, SUM(bytes) OVER () AS tot FROM logs WHERE id <= 10 ORDER BY id")
	add("win_qualify_filter",
		"source=logs | where id <= 20 | eventstats count() as cnt by host | where cnt >= 4 | fields id, host, cnt | sort id",
		"SELECT id, host, COUNT(*) OVER (PARTITION BY host) AS cnt FROM logs WHERE id <= 20 QUALIFY COUNT(*) OVER (PARTITION BY host) >= 4 ORDER BY id")
	add("win_running_sum_ordered",
		"source=logs | where id <= 10 | sort id | streamstats sum(bytes) as running | fields id, running | sort id",
		"SELECT id, SUM(bytes) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running FROM logs WHERE id <= 10 ORDER BY id")
	add("win_running_count_partitioned",
		"source=logs | where id <= 20 | sort id | streamstats count() as rc by host | fields id, host, rc | sort id",
		"SELECT id, host, COUNT(*) OVER (PARTITION BY host ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rc FROM logs WHERE id <= 20 ORDER BY id")
	add("win_sliding_3_rows",
		"source=logs | where id <= 15 | sort id | streamstats window=3 sum(bytes) as w3 | fields id, w3 | sort id",
		"SELECT id, SUM(bytes) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS w3 FROM logs WHERE id <= 15 ORDER BY id")
	add("win_named_window",
		"source=logs | where id <= 15 | eventstats count() as c, sum(bytes) as s by region | fields id, region, c, s | sort id",
		"SELECT id, region, COUNT(*) OVER w AS c, SUM(bytes) OVER w AS s FROM logs WHERE id <= 15 WINDOW w AS (PARTITION BY region) ORDER BY id")

	// 8. Full-text search parity (15 pairs)
	for _, word := range []string{"error", "failed", "payment", "connection", "order", "timeout", "cache", "checkout"} {
		add("search_word_"+word,
			fmt.Sprintf("source=logs | where match(msg, '%s') | stats count() as c", word),
			fmt.Sprintf("SELECT COUNT(*) AS c FROM logs WHERE MATCH(msg, '%s')", word))
		add("search_parade_"+word,
			fmt.Sprintf("source=logs | where match(msg, '%s') | fields id | sort id", word),
			fmt.Sprintf("SELECT id FROM logs WHERE msg @@@ '%s' ORDER BY id", word))
		add("search_serene_"+word,
			fmt.Sprintf("source=logs | where match(msg, '%s') | fields id | sort id", word),
			fmt.Sprintf("SELECT id FROM logs WHERE msg @@ '%s' ORDER BY id", word))
	}
	add("search_phrase",
		"source=logs | where match_phrase(msg, 'failed to place order') | fields id | sort id",
		"SELECT id FROM logs WHERE MATCH_PHRASE(msg, 'failed to place order') ORDER BY id")
	add("search_phrase_parade",
		"source=logs | where match_phrase(msg, 'failed to place order') | fields id | sort id",
		`SELECT id FROM logs WHERE msg @@@ '"failed to place order"' ORDER BY id`)
	add("search_phrase_serene",
		"source=logs | where match_phrase(msg, 'failed to place order') | fields id | sort id",
		"SELECT id FROM logs WHERE msg @@ ts_phrase('failed', 'to', 'place', 'order') ORDER BY id")
	add("search_and_serene",
		"source=logs | where match(msg, 'failed') and match(msg, 'order') | fields id | sort id",
		"SELECT id FROM logs WHERE msg @@ ts_all(['failed', 'order']) ORDER BY id")
	add("search_or_serene",
		"source=logs | where match(msg, 'payment') or match(msg, 'timeout') | fields id | sort id",
		"SELECT id FROM logs WHERE msg @@ ts_any(['payment', 'timeout']) ORDER BY id")

	// 9. Policy row-filter and hidden-field parity (20 pairs)
	addPol("policy_select_all_fields",
		"source=logs | fields id, tenant, host, secret | sort id",
		"SELECT id, tenant, host, secret FROM logs ORDER BY id", &polAcme)
	addPol("policy_count",
		"source=logs | stats count() as c",
		"SELECT COUNT(*) AS c FROM logs", &polAcme)
	addPol("policy_group_by_host",
		"source=logs | stats count() as c, sum(bytes) as s by host | fields host, c, s | sort host",
		"SELECT host, COUNT(*) AS c, SUM(bytes) AS s FROM logs GROUP BY host ORDER BY host", &polAcme)
	addPol("policy_group_by_all",
		"source=logs | stats count() as c by region, service | fields region, service, c | sort region, service",
		"SELECT region, service, COUNT(*) AS c FROM logs GROUP BY ALL ORDER BY region, service", &polAcme)
	addPol("policy_hidden_group_by",
		"source=logs | stats count() as c by secret | fields secret, c",
		"SELECT secret, COUNT(*) AS c FROM logs GROUP BY secret", &polAcme)
	addPol("policy_hidden_filter",
		"source=logs | where secret = 'sec-0' | fields id | sort id",
		"SELECT id FROM logs WHERE secret = 'sec-0' ORDER BY id", &polAcme)
	addPol("policy_hidden_pii_prefix",
		"source=logs | fields id, pii.ssn, pii.email | sort id | head 10",
		"SELECT id, pii.ssn, pii.email FROM logs ORDER BY id LIMIT 10", &polAcme)
	addPol("policy_join",
		"source=logs | join type=inner left=a right=b on a.uid = b.uid [ source=users ] | eval id = a.id, uname = b.uname, s = b.secret | fields id, uname, s | sort id",
		"SELECT a.id, b.uname, b.secret AS s FROM logs a JOIN users b ON a.uid = b.uid ORDER BY a.id", &polAcme)
	addPol("policy_union",
		"source=logs | fields id, host, secret | append [ source=archive | fields id, host, secret ] | sort id",
		"SELECT id, host, secret FROM logs UNION ALL SELECT id, host, secret FROM archive ORDER BY id", &polAcme)
	addPol("policy_in_subquery",
		"source=logs | where uid in [ source=users | fields uid ] | fields id, uid | sort id",
		"SELECT id, uid FROM logs WHERE uid IN (SELECT uid FROM users) ORDER BY id", &polAcme)
	addPol("policy_window",
		"source=logs | eventstats count() as c by host | fields id, host, c | sort id",
		"SELECT id, host, COUNT(*) OVER (PARTITION BY host) AS c FROM logs ORDER BY id", &polAcme)
	addPol("policy_having",
		"source=logs | stats count() as c by service | where c >= 3 | fields service, c | sort service",
		"SELECT service, COUNT(*) AS c FROM logs GROUP BY service HAVING COUNT(*) >= 3 ORDER BY service", &polAcme)

	// Add extra parameterized combinations to guarantee >= 200 pairs.
	for _, r := range []string{"us-east", "eu-north", "ap-south"} {
		for _, lv := range []string{"INFO", "WARN", "ERROR"} {
			add(fmt.Sprintf("combo_%s_%s_count", r, lv),
				fmt.Sprintf("source=logs | where region = '%s' and level = '%s' | stats count() as c, sum(bytes) as s", r, lv),
				fmt.Sprintf("SELECT COUNT(*) AS c, SUM(bytes) AS s FROM logs WHERE region = '%s' AND level = '%s'", r, lv))
			add(fmt.Sprintf("combo_%s_%s_rows", r, lv),
				fmt.Sprintf("source=logs | where region = '%s' and level = '%s' | fields id, host, status | sort id | head 5", r, lv),
				fmt.Sprintf("SELECT id, host, status FROM logs WHERE region = '%s' AND level = '%s' ORDER BY id LIMIT 5", r, lv))
		}
	}

	if len(pairs) < 200 {
		t.Fatalf("differential suite has %d pairs, want >= 200", len(pairs))
	}
	t.Logf("running %d paired PPL <-> SQL differential queries", len(pairs))

	for _, tc := range pairs {
		t.Run(tc.name, func(t *testing.T) {
			var (
				cPPL, cSQL *query.Compiled
				err        error
			)
			if tc.policy != nil {
				cPPL, err = tc.policy.Compile(tc.ppl)
				if err != nil {
					t.Fatalf("PPL compile %q: %v", tc.ppl, err)
				}
				cSQL, err = tc.policy.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
				if err != nil {
					t.Fatalf("SQL compile %q: %v", tc.sql, err)
				}
			} else {
				cPPL, err = query.CompileWith(tc.ppl, query.Options{Dialect: query.DialectPPL})
				if err != nil {
					t.Fatalf("PPL compile %q: %v", tc.ppl, err)
				}
				cSQL, err = query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
				if err != nil {
					t.Fatalf("SQL compile %q: %v", tc.sql, err)
				}
			}
			resPPL := runCompiled(t, cPPL, tables, now)
			resSQL := runCompiled(t, cSQL, tables, now)
			gotPPL := resultJSONLines(resPPL)
			gotSQL := resultJSONLines(resSQL)
			if gotPPL != gotSQL {
				t.Fatalf("JSON mismatch:\nPPL: %s\nSQL: %s\n--- PPL (%d rows) ---\n%s\n--- SQL (%d rows) ---\n%s",
					tc.ppl, tc.sql, resPPL.Len(), gotPPL, resSQL.Len(), gotSQL)
			}
		})
	}
}

func TestPolicySecurityIsolationSQL(t *testing.T) {
	tables, now := buildDiffDataset(t)
	defer tables.Close()

	pol, err := (query.Policy{}).Narrow("tenant = 'acme'", []string{"secret", "pii.*"})
	if err != nil {
		t.Fatal(err)
	}

	queries := []struct {
		name string
		sql  string
	}{
		{"select_star", `SELECT * FROM logs ORDER BY id`},
		{"select_star_exclude", `SELECT * EXCLUDE (_raw) FROM logs ORDER BY id`},
		{"group_by_all_hidden", `SELECT host, secret, COUNT(*) AS c FROM logs GROUP BY ALL ORDER BY host`},
		{"order_by_all_hidden", `SELECT id, tenant, secret, pii.ssn FROM logs ORDER BY ALL`},
		{"cte_inlined", `WITH c AS (SELECT * FROM logs) SELECT * FROM c ORDER BY id`},
		{"cte_materialized", `WITH c AS (SELECT id, host, tenant, secret FROM logs) SELECT a.id, a.tenant, a.secret FROM c a JOIN c b ON a.id = b.id ORDER BY a.id`},
		{"derived_table", `SELECT * FROM (SELECT id, tenant, secret, pii.email FROM logs) sub ORDER BY id`},
		{"union_all", `SELECT id, tenant, secret FROM logs UNION ALL SELECT id, tenant, secret FROM archive ORDER BY id`},
		{"join_tables", `SELECT a.id, a.tenant, a.secret, b.secret AS bs FROM logs a JOIN users b ON a.uid = b.uid ORDER BY a.id`},
		{"in_subquery", `SELECT id, tenant, secret FROM logs WHERE uid IN (SELECT uid FROM users WHERE secret IS NULL) ORDER BY id`},
		{"exists_subquery", `SELECT id, tenant, secret FROM logs a WHERE EXISTS (SELECT 1 FROM users b WHERE b.uid = a.uid) ORDER BY id`},
		{"scalar_subquery", `SELECT id, tenant, (SELECT COUNT(*) FROM users) AS ucnt FROM logs ORDER BY id`},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			c, err := pol.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
			if err != nil {
				t.Fatalf("CompileWith(%q): %v", tc.sql, err)
			}
			res := runCompiled(t, c, tables, now)
			out := resultJSONLines(res)
			for _, forbidden := range []string{"globex", "initech", "sec-", "user-sec-", "arch-sec-", "000-", "@example.com"} {
				if strings.Contains(out, forbidden) {
					t.Fatalf("policy leak: found forbidden value %q in output:\n%s", forbidden, out)
				}
			}
		})
	}
}

func TestSQLWindowFunctionsAndFrames(t *testing.T) {
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)
	docs := []string{
		`{"grp":"a","k":10,"v":1}`,
		`{"grp":"a","k":20,"v":2}`,
		`{"grp":"a","k":20,"v":3}`,
		`{"grp":"a","k":30,"v":4}`,
		`{"grp":"a","k":50,"v":5}`,
		`{"grp":"b","k":10,"v":10}`,
		`{"grp":"b","k":15,"v":20}`,
		`{"grp":"b","k":40,"v":30}`,
	}
	times := make([]time.Time, len(docs))
	for i := range times {
		times[i] = base.Add(time.Duration(i) * time.Second)
	}
	tables := &memTables{tables: map[string]*colstore.Table{"w": buildTableFromJSON(t, docs, times)}}
	defer tables.Close()

	// Ranking + navigation functions.
	qRank := `SELECT grp, k, v,
		row_number() OVER (PARTITION BY grp ORDER BY k, v) AS rn,
		rank() OVER (PARTITION BY grp ORDER BY k) AS rk,
		dense_rank() OVER (PARTITION BY grp ORDER BY k) AS drk,
		ntile(2) OVER (PARTITION BY grp ORDER BY k, v) AS nt,
		lag(v, 1, -1) OVER (PARTITION BY grp ORDER BY k, v) AS prev_v,
		lead(v, 1, -1) OVER (PARTITION BY grp ORDER BY k, v) AS next_v,
		first_value(v) OVER (PARTITION BY grp ORDER BY k, v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS fv,
		last_value(v) OVER (PARTITION BY grp ORDER BY k, v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lv
		FROM w ORDER BY grp, k, v`
	c, err := query.CompileWith(qRank, query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("compile ranking: %v", err)
	}
	res := runCompiled(t, c, tables, base)
	rows := res.Maps()
	if len(rows) != 8 {
		t.Fatalf("got %d rows, want 8", len(rows))
	}
	// Check partition 'a' row 2 (k=20, v=3): rn=3, rk=2, drk=2, nt=1, prev_v=2, next_v=4, fv=1, lv=5.
	r2 := rows[2]
	if r2["rn"].AsInt() != 3 || r2["rk"].AsInt() != 2 || r2["drk"].AsInt() != 2 ||
		r2["nt"].AsInt() != 1 || r2["prev_v"].AsInt() != 2 || r2["next_v"].AsInt() != 4 ||
		r2["fv"].AsInt() != 1 || r2["lv"].AsInt() != 5 {
		t.Fatalf("unexpected row 2 window values: %+v", r2)
	}
	// Check partition 'a' row 3 (k=30, v=4): rn=4, rk=4, drk=3, nt=2.
	r3 := rows[3]
	if r3["rn"].AsInt() != 4 || r3["rk"].AsInt() != 4 || r3["drk"].AsInt() != 3 || r3["nt"].AsInt() != 2 {
		t.Fatalf("unexpected row 3 window values: %+v", r3)
	}

	// Sliding ROWS and RANGE frames.
	qFrames := `SELECT grp, k, v,
		SUM(v) OVER (PARTITION BY grp ORDER BY k, v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS rows_slide,
		SUM(v) OVER (PARTITION BY grp ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_running,
		SUM(v) OVER (PARTITION BY grp ORDER BY k RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING) AS range_window
		FROM w ORDER BY grp, k, v`
	c2, err := query.CompileWith(qFrames, query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("compile frames: %v", err)
	}
	res2 := runCompiled(t, c2, tables, base)
	rows2 := res2.Maps()
	// Partition 'a' values: k=[10,20,20,30,50], v=[1,2,3,4,5].
	// Row 1 (k=20, v=2): rows_slide=1+2+3=6, range_running=1+2+3=6 (peer group k=20!), range_window([10..30])=1+2+3+4=10.
	if rows2[1]["rows_slide"].AsInt() != 6 || rows2[1]["range_running"].AsInt() != 6 || rows2[1]["range_window"].AsInt() != 10 {
		t.Fatalf("unexpected frame values at row 1: %+v", rows2[1])
	}
	// Row 4 (k=50, v=5): rows_slide=4+5=9, range_running=15, range_window([40..60])=5.
	if rows2[4]["rows_slide"].AsInt() != 9 || rows2[4]["range_running"].AsInt() != 15 || rows2[4]["range_window"].AsInt() != 5 {
		t.Fatalf("unexpected frame values at row 4: %+v", rows2[4])
	}
}

func TestSQLWindowAndCTEMemoryCapFault(t *testing.T) {
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)
	const nRows = 4000
	docs := make([]string, nRows)
	times := make([]time.Time, nRows)
	pad := strings.Repeat("x", 128)
	for i := 0; i < nRows; i++ {
		docs[i] = fmt.Sprintf(`{"grp":"g%d","k":%d,"v":%d,"pad":"%s-%d"}`, i%8, i, i%100, pad, i)
		times[i] = base.Add(time.Duration(i) * time.Millisecond)
	}
	tables := &memTables{tables: map[string]*colstore.Table{"big": buildTableFromJSON(t, docs, times)}}
	defer tables.Close()

	faultQueries := []struct {
		name  string
		sql   string
		limit int64
	}{
		{
			name:  "window_ranking_tight_cap",
			sql:   `SELECT grp, k, row_number() OVER (PARTITION BY grp ORDER BY k), lag(v) OVER (PARTITION BY grp ORDER BY k), pad FROM big`,
			limit: 128 << 10, // 128 KiB (< materialized 4000 rows)
		},
		{
			name:  "window_sliding_rows_1MiB",
			sql:   `SELECT grp, k, SUM(v) OVER (PARTITION BY grp ORDER BY k ROWS BETWEEN 10 PRECEDING AND 10 FOLLOWING), pad FROM big`,
			limit: 1 << 20, // 1 MiB
		},
		{
			name:  "materialized_cte_tight_cap",
			sql:   `WITH c AS (SELECT grp, k, pad FROM big) SELECT a.k FROM c a JOIN c b ON a.k = b.k`,
			limit: 128 << 10, // 128 KiB
		},
	}

	beforeG := runtime.NumGoroutine()
	for _, tc := range faultQueries {
		t.Run(tc.name, func(t *testing.T) {
			c, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			budget := mem.NewBudget(tc.limit, cancel)
			ctx = mem.WithBudget(ctx, budget)
			_, err = columnar.Run(ctx, c.Plan, tables, columnar.Options{Now: base, Workers: 2})
			var le *mem.LimitError
			if !errors.As(err, &le) {
				t.Fatalf("expected *mem.LimitError under %d byte cap, got %v", tc.limit, err)
			}
		})
	}

	// Also verify the same queries succeed cleanly under an 8 MiB budget.
	for _, tc := range faultQueries[:2] {
		c, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		budget := mem.NewBudget(8<<20, cancel)
		ctx = mem.WithBudget(ctx, budget)
		res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{Now: base, Workers: 2})
		cancel()
		if err != nil {
			t.Fatalf("%s under 8 MiB failed: %v", tc.name, err)
		}
		if res.Len() != nRows {
			t.Fatalf("%s got %d rows, want %d", tc.name, res.Len(), nRows)
		}
	}

	// Allow background stream goroutines to exit and verify no goroutine leak.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= beforeG+2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("goroutine leak: before=%d after=%d", beforeG, runtime.NumGoroutine())
}

func TestClickBenchAndSearchBenchEndToEnd(t *testing.T) {
	base := time.Date(2013, 7, 14, 12, 0, 0, 0, time.UTC)
	var hitDocs []string
	var hitTimes []time.Time
	for i := 0; i < 40; i++ {
		ts := base.Add(time.Duration(i) * time.Minute)
		adv := 0
		if i%3 == 0 {
			adv = 2
		}
		url := fmt.Sprintf("https://example.com/page/%d", i%5)
		title := "Example Page"
		if i%4 == 0 {
			url = fmt.Sprintf("https://google.com/search?q=%d", i)
			title = "Google Search"
		}
		phrase := ""
		if i%2 == 0 {
			phrase = fmt.Sprintf("query_%d", i%6)
		}
		doc := fmt.Sprintf(
			`{"WatchID":%d,"UserID":%d,"AdvEngineID":%d,"ResolutionWidth":%d,"EventDate":"2013-07-14","EventTime":%q,"RegionID":%d,"MobilePhoneModel":%q,"MobilePhone":%d,"SearchPhrase":%q,"SearchEngineID":%d,"URL":%q,"Title":%q,"CounterID":62,"Referer":%q,"ClientIP":%d,"IsRefresh":0,"DontCountHits":0,"IsLink":1,"IsDownload":0,"TraficSourceID":%d,"URLHash":2868770270353813622,"RefererHash":3594120000172545465,"WindowClientWidth":1024,"WindowClientHeight":768}`,
			1000+i, 435090932899640449+int64(i%5), adv, 1000+i*10, ts.Format("2006-01-02 15:04:05"), i%4, "iPhone", i%3, phrase, i%2, url, title, "https://www.news.example.com/a/b", 100+i, -1,
		)
		hitDocs = append(hitDocs, doc)
		hitTimes = append(hitTimes, ts)
	}

	sbBase := time.Date(2025, 9, 23, 0, 10, 0, 0, time.UTC)
	var otelDocs []string
	var otelTimes []time.Time
	bodies := []string{
		"failed to place order for checkout",
		"payment charge card cache failed order",
		"connection refused during conversion request",
		"post to email service expected 200 got 500 deadline exception",
		"error processing payment charge",
	}
	svcs := []string{"frontend", "payment", "checkout", "cart"}
	for i := 0; i < 30; i++ {
		ts := sbBase.Add(time.Duration(i) * time.Minute)
		b := bodies[i%len(bodies)]
		svc := svcs[i%len(svcs)]
		trace := fmt.Sprintf("trace-%d", i%6)
		doc := fmt.Sprintf(
			`{"id":%d,"timestamp":%q,"Timestamp":%q,"service_name":%q,"ServiceName":%q,"severity_text":"ERROR","SeverityText":"ERROR","severity_number":17,"SeverityNumber":17,"scope_name":"app","ScopeName":"app","body":%q,"Body":%q,"trace_id":%q,"TraceId":%q}`,
			i+1, ts.Format(time.RFC3339), ts.Format(time.RFC3339), svc, svc, b, b, trace, trace,
		)
		otelDocs = append(otelDocs, doc)
		otelTimes = append(otelTimes, ts)
	}

	tables := &memTables{
		tables: map[string]*colstore.Table{
			"hits":          buildTableFromJSON(t, hitDocs, hitTimes),
			"otel_logs":     buildTableFromJSON(t, otelDocs, otelTimes),
			"otel_logs_idx": buildTableFromJSON(t, otelDocs, otelTimes),
		},
	}
	defer tables.Close()

	// Execute all 43 ClickBench SQL queries end-to-end.
	cbQueries := loadSQLCorpus(t, "parser/testdata/clickbench.sql")
	for i, q := range cbQueries {
		c, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("ClickBench Q%02d compile: %v", i+1, err)
		}
		res := runCompiled(t, c, tables, base.Add(time.Hour))
		if i == 0 && res.Maps()[0]["count()"].AsInt() != 40 {
			t.Fatalf("ClickBench Q01 count = %v, want 40", res.Maps())
		}
	}

	// Verify ParadeDB and SereneDB SearchBench queries agree on all queries.
	parade := loadSQLCorpus(t, "parser/testdata/searchbench_parade.sql")
	serene := loadSQLCorpus(t, "parser/testdata/searchbench_serenedb.sql")
	for i := range parade {
		qNum := i + 1
		cp, err := query.CompileWith(parade[i], query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("Parade Q%02d compile: %v", qNum, err)
		}
		cs, err := query.CompileWith(serene[i], query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("Serene Q%02d compile: %v", qNum, err)
		}
		rp := runCompiled(t, cp, tables, sbBase.Add(time.Hour))
		rs := runCompiled(t, cs, tables, sbBase.Add(time.Hour))
		if qNum >= 33 && qNum <= 53 && rp.Len() == rs.Len() {
			paradeRows, sereneRows := rp.Maps(), rs.Maps()
			prev := math.Inf(1)
			for i, row := range paradeRows {
				a, b := row["score"].AsFloat(), sereneRows[i]["score"].AsFloat()
				if !(a > 0 && b > 0 && a <= prev && math.Abs(a-b) <= 1e-5*b) {
					t.Errorf("SearchBench Q%02d rank %d: parade=%g serene=%g previous=%g", qNum, i+1, a, b, prev)
					break
				}
				prev = a
			}
		}
		if rp.Len() != rs.Len() {
			t.Errorf("SearchBench Q%02d row count mismatch: parade=%d serene=%d\n  parade: %s\n  serene: %s", qNum, rp.Len(), rs.Len(), parade[i], serene[i])
		}
	}

	// Verify unordered SQL LIMIT triggers Scan.Limit = 100 with zero sort.
	cLim, err := query.CompileWith("SELECT URL FROM hits LIMIT 100", query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatal(err)
	}
	var scanLim int64
	ir.WalkPlan(cLim.Plan.Root, func(n ir.Node) bool {
		if s, ok := n.(*ir.Scan); ok {
			scanLim = s.Limit
		}
		return true
	})
	if scanLim != 100 {
		t.Fatalf("expected Scan.Limit=100, got %d:\n%s", scanLim, ir.Render(cLim.Plan))
	}
}

func TestExternalTableFuncResolver(t *testing.T) {
	c, err := query.CompileWith(`SELECT host, status FROM parquet('s3://bucket/logs.parquet', region => 'eu-north-1') WHERE status >= 500 ORDER BY host`, query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("compile table func: %v", err)
	}
	var gotTF *ir.TableFunc
	resolver := func(_ context.Context, scan *ir.Scan) (pipeline.Iterator, error) {
		gotTF = scan.TableFunc
		rows := []map[string]event.Value{
			{"host": event.StringValue("b"), "status": event.IntValue(500)},
			{"host": event.StringValue("a"), "status": event.IntValue(503)},
			{"host": event.StringValue("c"), "status": event.IntValue(200)},
		}
		return pipeline.NewRowScanIterator(rows, 16), nil
	}
	res, err := columnar.Run(context.Background(), c.Plan, &memTables{}, columnar.Options{
		TableFuncResolver: resolver,
	})
	if err != nil {
		t.Fatalf("columnar.Run table func: %v", err)
	}
	if gotTF == nil || gotTF.Name != "parquet" || gotTF.URI != "s3://bucket/logs.parquet" || gotTF.Options["region"] != "eu-north-1" {
		t.Fatalf("unexpected TableFunc passed to resolver: %+v", gotTF)
	}
	rows := res.Maps()
	if len(rows) != 2 || rows[0]["host"].AsString() != "a" || rows[1]["host"].AsString() != "b" {
		t.Fatalf("unexpected table func rows: %+v", rows)
	}
}

func TestBM25SQLPPLScores(t *testing.T) {
	// All non-null fields have length two. The absent field contributes
	// neither to N nor to average length. Filters must not change IDF.
	docs := []string{
		`{"id":1,"body":"error error"}`,
		`{"id":2,"body":"Error retry"}`,
		`{"id":3,"body":"retry retry"}`,
		`{"id":4}`,
	}
	tables := &memTables{tables: map[string]*colstore.Table{"logs": buildTableFromJSON(t, docs, nil)}}
	defer tables.Close()
	idf := math.Log1p(1.5 / 2.5)
	twice := idf * 2 * 2.2 / 3.2
	for _, tc := range []struct {
		q    string
		want []float64
	}{
		{"SELECT id, BM25(body,'error') AS score FROM logs ORDER BY score DESC LIMIT 4", []float64{twice, idf, 0, 0}},
		{"SELECT id, SCORE() AS score FROM logs WHERE MATCH(body,'error') ORDER BY score DESC LIMIT 4", []float64{twice, idf}},
		{"SELECT id, SCORE() AS score FROM logs WHERE MATCH(body,'error') AND id = 1", []float64{twice}},
		{"SELECT id, BM25(body,'error retry') AS score FROM logs WHERE MATCH(body,'error retry') ORDER BY score DESC LIMIT 4", []float64{2 * idf}},
		{"source=logs | where query_string('error') | sort - _score | head 4 | fields id,_score", []float64{twice, idf}},
		{"SELECT id, BM25(body,'error') AS score FROM logs ORDER BY BM25(body,'error') DESC LIMIT 1", []float64{twice}},
		{"source=logs body=error | sort - _score | head 4 | fields id,_score", []float64{twice, idf}},
		{"SELECT id, BM25(body,'error') AS score FROM logs WHERE BM25(body,'error') > 0.5", []float64{twice}},
		{"source=logs | where match(body,'error',boost=2) | sort - _score | head 4 | fields id,_score", []float64{twice * 2, idf * 2}},
		{"source=logs | where match(body,'error') AND _score > 0.5 | fields id,_score", []float64{twice}},
		{"source=logs | where query_string(['body'],'+error retry^2') | sort - _score | head 4 | fields id,_score", []float64{idf * 3, twice}},
	} {
		t.Run(tc.q, func(t *testing.T) {
			dialect, col := query.DialectSQL, "score"
			if strings.HasPrefix(tc.q, "source=") {
				dialect, col = query.DialectPPL, "_score"
			}
			compiled, err := query.CompileWith(tc.q, query.Options{Dialect: dialect})
			if err != nil {
				t.Fatal(err)
			}
			result := runCompiled(t, compiled, tables, time.Now())
			if result.Len() != len(tc.want) {
				t.Fatalf("got %s, expected %v", resultJSONLines(result), tc.want)
			}
			for i, row := range result.Maps() {
				if got, ok := row[col].TryAsFloat(); !ok || !(math.Abs(got-tc.want[i]) < 1e-6) {
					t.Fatalf("row %d: want %g, got %s", i, tc.want[i], resultJSONLines(result))
				}
			}
		})
	}
}

func TestSQLRangeExactBoundaries(t *testing.T) {
	base := time.Unix(1, 0)
	for _, tc := range []struct {
		name, order, bounds string
		keys                []string
		want                []int64
	}{
		{"asc_preceding", "ASC", "1 PRECEDING AND CURRENT ROW", []string{"-9223372036854775808", "-9223372036854775807", "-9223372036854775805", "9007199254740992", "9007199254740993", "9007199254740994", "9223372036854775806", "9223372036854775807"}, []int64{1, 2, 1, 1, 2, 2, 1, 2}},
		{"desc_following", "DESC", "CURRENT ROW AND 1 FOLLOWING", []string{"9007199254740992", "9007199254740993", "9007199254740994"}, []int64{1, 2, 2}},
		{"asc_following", "ASC", "1 FOLLOWING AND 1 FOLLOWING", []string{"9007199254740992", "9007199254740993", "9007199254740994"}, []int64{1, 1, 0}},
		{"desc_preceding", "DESC", "1 PRECEDING AND 1 PRECEDING", []string{"9007199254740992", "9007199254740993", "9007199254740994"}, []int64{1, 1, 0}},
		{"max_offset", "ASC", "9223372036854775807 PRECEDING AND CURRENT ROW", []string{"-9223372036854775808", "-1", "0", "9223372036854775807"}, []int64{1, 2, 2, 2}},
		{"zero_following", "ASC", "0 FOLLOWING AND 0 FOLLOWING", []string{"1", "1", "2", "null", "null", "4"}, []int64{2, 2, 1, 2, 2, 1}},
		{"zero_preceding", "DESC", "0 PRECEDING AND 0 PRECEDING", []string{"1", "1", "2", "null", "null", "4"}, []int64{2, 2, 1, 2, 2, 1}},
		{"mixed", "ASC", "1 PRECEDING AND CURRENT ROW", []string{"9007199254740992.0", "9007199254740993", "9007199254740994.0", "9007199254740996.0"}, []int64{1, 2, 2, 1}},
		{"mixed_large_int_frac", "ASC", "9007199254740993 PRECEDING AND CURRENT ROW", []string{"-0.75", "0.5", "9007199254740993"}, []int64{1, 2, 2}},
		{"mixed_2p63_boundary", "ASC", "1 PRECEDING AND CURRENT ROW", []string{"9223372036854775806", "9223372036854775807", "9223372036854775808.0"}, []int64{1, 2, 2}},
		{"fractional_keys", "ASC", "1 PRECEDING AND CURRENT ROW", []string{"-0.0000000000000001", "0", "1.0", "1.5"}, []int64{1, 2, 2, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			docs := make([]string, len(tc.keys))
			times := make([]time.Time, len(docs))
			for i, k := range tc.keys {
				docs[i] = fmt.Sprintf(`{"id":%d,"k":%s}`, i, k)
				times[i] = base.Add(time.Duration(i) * time.Second)
			}
			tables := &memTables{tables: map[string]*colstore.Table{"w": buildTableFromJSON(t, docs, times)}}
			defer tables.Close()
			q := fmt.Sprintf("SELECT id, COUNT(*) OVER (ORDER BY k %s RANGE BETWEEN %s) AS n FROM w ORDER BY id", tc.order, tc.bounds)
			c, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
			if err != nil {
				t.Fatal(err)
			}
			got := []int64{}
			for _, r := range runCompiled(t, c, tables, base).Maps() {
				got = append(got, r["n"].AsInt())
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSQLRangeNullableBoundaries(t *testing.T) {
	base := time.Unix(1, 0)
	// Combine an omitted field (exec.KindAny) and an explicit JSON null (vec.KindNull)
	// in the same NULL peer group.
	docs := []string{`{"id":0,"k":1}`, `{"id":1,"k":1}`, `{"id":2,"k":2.0}`, `{"id":3}`, `{"id":4,"k":null}`, `{"id":5,"k":4}`}
	times := make([]time.Time, len(docs))
	for i := range times {
		times[i] = base.Add(time.Duration(i) * time.Second)
	}
	tables := &memTables{tables: map[string]*colstore.Table{"w": buildTableFromJSON(t, docs, times)}}
	defer tables.Close()
	for _, tc := range []struct {
		order                string
		following, preceding []int64
	}{
		{"ASC NULLS FIRST", []int64{2, 2, 1, 6, 6, 0}, []int64{2, 2, 4, 2, 2, 5}},
		{"ASC NULLS LAST", []int64{4, 4, 3, 2, 2, 2}, []int64{0, 0, 2, 6, 6, 3}},
		{"DESC NULLS FIRST", []int64{0, 0, 2, 6, 6, 3}, []int64{4, 4, 3, 2, 2, 2}},
		{"DESC NULLS LAST", []int64{2, 2, 4, 2, 2, 5}, []int64{2, 2, 1, 6, 6, 0}},
	} {
		for _, bound := range []struct {
			frame string
			want  []int64
		}{
			{"1 FOLLOWING AND UNBOUNDED FOLLOWING", tc.following},
			{"UNBOUNDED PRECEDING AND 1 PRECEDING", tc.preceding},
		} {
			t.Run(tc.order+"/"+bound.frame, func(t *testing.T) {
				q := fmt.Sprintf("SELECT id, COUNT(*) OVER (ORDER BY k %s RANGE BETWEEN %s) AS n FROM w ORDER BY id", tc.order, bound.frame)
				c, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
				if err != nil {
					t.Fatal(err)
				}
				got := []int64{}
				for _, r := range runCompiled(t, c, tables, base).Maps() {
					got = append(got, r["n"].AsInt())
				}
				if !slices.Equal(got, bound.want) {
					t.Fatalf("got %v, want %v", got, bound.want)
				}
			})
		}
	}
	for _, order := range []string{"ASC NULLS FIRST", "ASC NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST"} {
		for _, side := range []string{"PRECEDING", "FOLLOWING"} {
			t.Run(order+"/"+side, func(t *testing.T) {
				q := fmt.Sprintf("SELECT id, COUNT(*) OVER (ORDER BY k %s RANGE BETWEEN 1 %s AND 1 %s) AS n FROM w ORDER BY id", order, side, side)
				want := []int64{0, 0, 2, 2, 2, 0}
				if strings.HasPrefix(order, "DESC") == (side == "PRECEDING") {
					want = []int64{1, 1, 0, 2, 2, 0}
				}
				c, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
				if err != nil {
					t.Fatal(err)
				}
				got := []int64{}
				for _, r := range runCompiled(t, c, tables, base).Maps() {
					got = append(got, r["n"].AsInt())
				}
				if !slices.Equal(got, want) {
					t.Fatalf("got %v, want %v", got, want)
				}
			})
		}
	}
}

func TestSQLRangeNonFiniteBoundaries(t *testing.T) {
	base := time.Unix(1, 0)
	// Row values after CAST(k AS DOUBLE):
	// id 0: -Inf, id 1: 1.0, id 2: 2.0, id 3: +Inf, id 4: +Inf, id 5: NaN, id 6: NaN, id 7: NULL (omitted)
	docs := []string{
		`{"id":0,"k":"-Inf"}`,
		`{"id":1,"k":"1.0"}`,
		`{"id":2,"k":"2.0"}`,
		`{"id":3,"k":"Inf"}`,
		`{"id":4,"k":"Inf"}`,
		`{"id":5,"k":"NaN"}`,
		`{"id":6,"k":"NaN"}`,
		`{"id":7}`,
	}
	times := make([]time.Time, len(docs))
	for i := range times {
		times[i] = base.Add(time.Duration(i) * time.Second)
	}
	tables := &memTables{tables: map[string]*colstore.Table{"w": buildTableFromJSON(t, docs, times)}}
	defer tables.Close()
	for _, tc := range []struct {
		name, order, frame string
		want               []int64
	}{
		{"asc_prec_cur", "ASC NULLS LAST", "1 PRECEDING AND CURRENT ROW", []int64{1, 1, 2, 2, 2, 2, 2, 1}},
		{"asc_cur_foll", "ASC NULLS LAST", "CURRENT ROW AND 1 FOLLOWING", []int64{1, 2, 1, 2, 2, 2, 2, 1}},
		{"asc_foll_unb", "ASC NULLS LAST", "1 FOLLOWING AND UNBOUNDED FOLLOWING", []int64{8, 6, 5, 5, 5, 3, 3, 1}},
		{"asc_unb_prec", "ASC NULLS LAST", "UNBOUNDED PRECEDING AND 1 PRECEDING", []int64{1, 1, 2, 5, 5, 7, 7, 8}},
		{"asc_prec_prec", "ASC NULLS LAST", "1 PRECEDING AND 1 PRECEDING", []int64{1, 0, 1, 2, 2, 2, 2, 1}},
		{"asc_foll_foll", "ASC NULLS LAST", "1 FOLLOWING AND 1 FOLLOWING", []int64{1, 1, 0, 2, 2, 2, 2, 1}},
		{"desc_nf_prec_cur", "DESC NULLS FIRST", "1 PRECEDING AND CURRENT ROW", []int64{1, 2, 1, 2, 2, 2, 2, 1}},
		{"desc_nf_cur_foll", "DESC NULLS FIRST", "CURRENT ROW AND 1 FOLLOWING", []int64{1, 1, 2, 2, 2, 2, 2, 1}},
		{"desc_nf_foll_unb", "DESC NULLS FIRST", "1 FOLLOWING AND UNBOUNDED FOLLOWING", []int64{1, 1, 2, 5, 5, 7, 7, 8}},
		{"desc_nf_unb_prec", "DESC NULLS FIRST", "UNBOUNDED PRECEDING AND 1 PRECEDING", []int64{8, 6, 5, 5, 5, 3, 3, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := fmt.Sprintf("SELECT id, COUNT(*) OVER (ORDER BY CAST(k AS DOUBLE) %s RANGE BETWEEN %s) AS n FROM w ORDER BY id", tc.order, tc.frame)
			c, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
			if err != nil {
				t.Fatal(err)
			}
			got := []int64{}
			for _, r := range runCompiled(t, c, tables, base).Maps() {
				got = append(got, r["n"].AsInt())
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
