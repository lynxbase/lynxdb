package sql_test

import (
	"bufio"
	"os"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

func loadSQLCorpus(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		out = append(out, line)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestClickBenchCorpusCompileAndValidate(t *testing.T) {
	queries := loadSQLCorpus(t, "parser/testdata/clickbench.sql")
	if len(queries) != 43 {
		t.Fatalf("got %d queries, want 43", len(queries))
	}
	for i, q := range queries {
		res, err := sql.Compile(q)
		if err != nil {
			t.Errorf("ClickBench Q%02d compile failed: %v\n  %s", i+1, err, q)
			continue
		}
		if err := ir.Validate(res.Plan); err != nil {
			t.Errorf("ClickBench Q%02d ir.Validate failed: %v\n%s", i+1, err, ir.Render(res.Plan))
		}
	}
}

func TestSearchBenchSereneDBCorpusCompileAndValidate(t *testing.T) {
	queries := loadSQLCorpus(t, "parser/testdata/searchbench_serenedb.sql")
	if len(queries) != 92 {
		t.Fatalf("got %d queries, want 92", len(queries))
	}
	for i, q := range queries {
		res, err := sql.Compile(q)
		if err != nil {
			t.Errorf("SearchBench SereneDB Q%02d compile failed: %v\n  %s", i+1, err, q)
			continue
		}
		if err := ir.Validate(res.Plan); err != nil {
			t.Errorf("SearchBench SereneDB Q%02d ir.Validate failed: %v\n%s", i+1, err, ir.Render(res.Plan))
		}
	}
}

func TestSearchBenchParadeDBCorpusCompileAndValidate(t *testing.T) {
	queries := loadSQLCorpus(t, "parser/testdata/searchbench_parade.sql")
	if len(queries) != 92 {
		t.Fatalf("got %d queries, want 92", len(queries))
	}
	for i, q := range queries {
		res, err := sql.Compile(q)
		if err != nil {
			t.Errorf("SearchBench ParadeDB Q%02d compile failed: %v\n  %s", i+1, err, q)
			continue
		}
		if err := ir.Validate(res.Plan); err != nil {
			t.Errorf("SearchBench ParadeDB Q%02d ir.Validate failed: %v\n%s", i+1, err, ir.Render(res.Plan))
		}
	}
}

func TestDotPathDisambiguation(t *testing.T) {
	// Stage 1: single quoted segment is never split.
	res, err := sql.Compile(`SELECT "a.b.c" FROM logs`)
	if err != nil {
		t.Fatalf("stage 1: %v", err)
	}
	if got := res.Plan.Schema().Names(); len(got) != 1 || got[0] != "a.b.c" {
		t.Fatalf("stage 1 schema = %v, want [a.b.c]", got)
	}

	// Stage 2 (single table): explicit alias stripped.
	res, err = sql.Compile(`SELECT w.http.status FROM web AS w`)
	if err != nil {
		t.Fatalf("stage 2 single alias: %v", err)
	}
	if !strings.Contains(ir.Render(res.Plan), "Project(http.status)") {
		t.Fatalf("stage 2 single alias plan:\n%s", ir.Render(res.Plan))
	}

	// Stage 2 (single table): implicit table name stripped (web.web.status -> web.status).
	res, err = sql.Compile(`SELECT web.web.status FROM web`)
	if err != nil {
		t.Fatalf("stage 2 implicit table: %v", err)
	}
	if !strings.Contains(ir.Render(res.Plan), "Project(web.status)") {
		t.Fatalf("stage 2 implicit table plan:\n%s", ir.Render(res.Plan))
	}

	// Stage 2 (multi-table JOIN): emits qualified FieldRefs and sets Join qualifiers.
	res, err = sql.Compile(`SELECT a.user.id, b.name FROM logs a JOIN users b ON a.user.id = b.id`)
	if err != nil {
		t.Fatalf("stage 2 join: %v", err)
	}
	rendered := ir.Render(res.Plan)
	if !strings.Contains(rendered, "qualify=a,b") {
		t.Fatalf("expected qualify=a,b in join plan:\n%s", rendered)
	}

	// Stage 3: closed-schema ambiguity error.
	_, err = sql.Compile(`SELECT id FROM (SELECT id FROM logs) a JOIN (SELECT id FROM users) b ON a.id = b.id`)
	if err == nil || !strings.Contains(err.Error(), `ambiguous column "id"`) {
		t.Fatalf("expected closed ambiguity error, got %v", err)
	}

	// Stage 4: single open-schema table nested JSON path.
	res, err = sql.Compile(`SELECT http.status FROM logs`)
	if err != nil {
		t.Fatalf("stage 4 open path: %v", err)
	}
	if !strings.Contains(ir.Render(res.Plan), "Project(http.status)") {
		t.Fatalf("stage 4 open path plan:\n%s", ir.Render(res.Plan))
	}

	// Stage 4: two open-schema tables unqualified field fails with ambiguity error.
	_, err = sql.Compile(`SELECT http.status FROM logs a JOIN users b ON a.id = b.id`)
	if err == nil || !strings.Contains(err.Error(), `unqualified field "http.status" is ambiguous across open-schema tables "a" and "b"`) {
		t.Fatalf("expected open ambiguity error, got %v", err)
	}
}

func TestJSONOperatorLowering(t *testing.T) {
	// Constant simple path on FieldRef folds directly to dotted FieldRef.
	res, err := sql.Compile(`SELECT payload->'$.http.status' AS s1, payload->'http'->'method' AS s2, payload->>'$.http.host' AS h FROM logs`)
	if err != nil {
		t.Fatalf("json fold: %v", err)
	}
	rendered := ir.Render(res.Plan)
	if strings.Contains(rendered, "json_extract") {
		t.Fatalf("expected simple JSON paths to fold to FieldRef without json_extract:\n%s", rendered)
	}
	if !strings.Contains(rendered, "payload.http.status") || !strings.Contains(rendered, "payload.http.method") || !strings.Contains(rendered, "CAST(payload.http.host AS string)") {
		t.Fatalf("unexpected folded JSON plan:\n%s", rendered)
	}

	// Non-simple path (array subscript) falls back to json_extract.
	res, err = sql.Compile(`SELECT payload->'$.items[0].name' AS n FROM logs`)
	if err != nil {
		t.Fatalf("json_extract fallback: %v", err)
	}
	if !strings.Contains(ir.Render(res.Plan), "json_extract") {
		t.Fatalf("expected json_extract fallback:\n%s", ir.Render(res.Plan))
	}
}

func TestLoweringMatrixConstructs(t *testing.T) {
	cases := []struct {
		name     string
		query    string
		contains []string
	}{
		{
			name:     "select_exclude",
			query:    `SELECT * EXCLUDE (raw, secret) FROM logs`,
			contains: []string{"Project(drop raw, secret)"},
		},
		{
			name:     "select_replace",
			query:    `SELECT * REPLACE (lower(host) AS host) FROM logs`,
			contains: []string{"Compute(host = lower(host))"},
		},
		{
			name:     "select_distinct",
			query:    `SELECT DISTINCT a, b FROM logs`,
			contains: []string{"Aggregate( BY a, b)"},
		},
		{
			name:     "group_by_all",
			query:    `SELECT host, status, count(*) AS c FROM logs GROUP BY ALL`,
			contains: []string{"Aggregate(c = count() BY host, status)"},
		},
		{
			name:     "order_by_all",
			query:    `SELECT host, status FROM logs ORDER BY ALL DESC NULLS LAST`,
			contains: []string{"Sort(host DESC NULLS LAST, status DESC NULLS LAST)"},
		},
		{
			name:     "having_only_agg",
			query:    `SELECT host FROM logs GROUP BY host HAVING count(*) > 10`,
			contains: []string{"Project(host)", "Filter(", "Aggregate("},
		},
		{
			name:     "time_bucket",
			query:    `SELECT time_bucket('5m', _time) AS tb, count(*) AS c FROM logs GROUP BY tb`,
			contains: []string{`time_bucket(_time, 5, "m")`},
		},
		{
			name:     "quantile_parametric",
			query:    `SELECT quantile(0.99)(latency_ms) AS p99 FROM logs`,
			contains: []string{"percentile(latency_ms, 99.0)"},
		},
		{
			name:     "quantiles_array",
			query:    `SELECT quantiles(0.5, 0.99)(latency_ms) AS qs FROM logs`,
			contains: []string{"percentile(latency_ms, 50.0)", "percentile(latency_ms, 99.0)", "array("},
		},
		{
			name:     "percentile_cont_within_group",
			query:    `SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95 FROM logs`,
			contains: []string{"percentile(latency_ms, 95.0)"},
		},
		{
			name:     "uniq_and_count_distinct",
			query:    `SELECT count(*), count(DISTINCT user_id), uniq(user_id) FROM logs`,
			contains: []string{"count()", "distinct_count(user_id)", "distinct_count_approx(user_id)"},
		},
		{
			name:     "window_and_qualify",
			query:    `SELECT host, latency, row_number() OVER (PARTITION BY host ORDER BY latency DESC) AS rn FROM logs QUALIFY rn <= 3`,
			contains: []string{"Window[", "row_number()", "ORDER BY latency DESC", "Filter("},
		},
		{
			name:     "cte_single_ref_inlined",
			query:    `WITH errs AS (SELECT host, status FROM logs WHERE status >= 500) SELECT host FROM errs`,
			contains: []string{"Scan(logs)"},
		},
		{
			name:     "cte_multi_ref_materialized",
			query:    `WITH errs AS (SELECT host, status FROM logs WHERE status >= 500) SELECT a.host FROM errs a JOIN errs b ON a.host = b.host`,
			contains: []string{"With(errs)", "cte errs [materialized]", "CTERef(errs)"},
		},
		{
			name:     "union_positional_alignment",
			query:    `SELECT a, b FROM t1 UNION ALL SELECT x, y FROM t2`,
			contains: []string{"Union(2 inputs)", "Rename(x -> a, y -> b)"},
		},
		{
			name:     "table_func_s3",
			query:    `SELECT * FROM s3('s3://bucket/data/*.parquet', region => 'eu-north-1')`,
			contains: []string{`Scan(s3("s3://bucket/data/*.parquet", region="eu-north-1"))`},
		},
		{
			name:     "match_and_phrase",
			query:    `SELECT * FROM logs WHERE MATCH(body, 'timeout') AND MATCH_PHRASE(body, 'connection refused', 2)`,
			contains: []string{`SEARCH_WORD(body, "timeout")`, `SEARCH_PHRASE(body, "connection refused", slop=2)`},
		},
		{
			name:     "search_canonicalization_at_lowering",
			query:    `SELECT * FROM logs WHERE body @@ ts_regexp('conn.*') AND body @@ ts_regexp('payment') AND body @@ ts_like('charg%') AND body @@ ts_like('timeout') AND MATCH_PHRASE(body, 'error', 2)`,
			contains: []string{`SEARCH_PREFIX(body, "conn")`, `SEARCH_WORD(body, "payment")`, `SEARCH_PREFIX(body, "charg")`, `SEARCH_WORD(body, "timeout")`, `SEARCH_WORD(body, "error")`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := sql.Compile(tc.query)
			if err != nil {
				t.Fatalf("Compile(%q) failed: %v", tc.query, err)
			}
			rendered := ir.Render(res.Plan)
			for _, want := range tc.contains {
				if !strings.Contains(rendered, want) {
					t.Errorf("plan missing %q:\n%s", want, rendered)
				}
			}
		})
	}

	// Single-ref CTE must NOT emit With/CTERef.
	res, err := sql.Compile(`WITH errs AS (SELECT host FROM logs WHERE status >= 500) SELECT host FROM errs`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(ir.Render(res.Plan), "With(") {
		t.Fatalf("single-ref CTE should inline, got:\n%s", ir.Render(res.Plan))
	}

	// Nested aggregates in GROUP BY ALL must be rejected.
	if _, err := sql.Compile(`SELECT host, sum(count(*)) FROM logs GROUP BY ALL`); err == nil {
		t.Fatal("nested aggregate in GROUP BY ALL must fail")
	}
}

func TestIntLiteralMinInt64AndLeadingZeros(t *testing.T) {
	t.Parallel()
	cases := []struct {
		query string
		want  string
	}{
		{`SELECT -9223372036854775808 AS n FROM logs`, `n = -9223372036854775808`},
		{`SELECT -(9223372036854775808) AS n FROM logs`, `n = -9223372036854775808`},
		{`SELECT -+9223372036854775808 AS n FROM logs`, `n = -9223372036854775808`},
		{`SELECT -0x8000000000000000 AS n FROM logs`, `n = -9223372036854775808`},
		{`SELECT 010 AS n FROM logs`, `n = 10`},
		{`SELECT 08 AS n FROM logs`, `n = 8`},
		{`SELECT 00000000000000000010 AS n FROM logs`, `n = 10`},
		{`SELECT 0x10 AS n FROM logs`, `n = 16`},
	}
	for _, tc := range cases {
		res, err := sql.Compile(tc.query)
		if err != nil {
			t.Fatalf("Compile(%q) failed: %v", tc.query, err)
		}
		got := ir.Render(res.Plan)
		if !strings.Contains(got, tc.want) {
			t.Fatalf("Compile(%q) rendered:\n%s\nwant substring %q", tc.query, got, tc.want)
		}
	}

	// Positive 2^63 must still fail as int64 overflow.
	if _, err := sql.Compile(`SELECT 9223372036854775808 AS n FROM logs`); err == nil {
		t.Fatal("expected positive 9223372036854775808 to fail with int64 overflow")
	}
}
