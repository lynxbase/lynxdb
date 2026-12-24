package parser

import (
	"bufio"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
)

func loadSQLFile(t *testing.T, path string) []string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var queries []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		queries = append(queries, line)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return queries
}

func TestClickBenchCorpus(t *testing.T) {
	queries := loadSQLFile(t, "testdata/clickbench.sql")
	if len(queries) != 43 {
		t.Fatalf("got %d ClickBench queries, want 43", len(queries))
	}
	for i, q := range queries {
		stmt, err := Parse(q)
		if err != nil {
			t.Errorf("ClickBench Q%02d failed: %v\n  %s", i+1, err, q)
			continue
		}
		if _, ok := stmt.(*ast.QueryStmt); !ok {
			t.Errorf("ClickBench Q%02d returned %T, want *ast.QueryStmt", i+1, stmt)
		}
	}
}

func TestSearchBenchSereneDBCorpus(t *testing.T) {
	queries := loadSQLFile(t, "testdata/searchbench_serenedb.sql")
	if len(queries) != 92 {
		t.Fatalf("got %d SereneDB SearchBench queries, want 92", len(queries))
	}
	for i, q := range queries {
		stmt, err := Parse(q)
		if err != nil {
			t.Errorf("SearchBench SereneDB Q%02d failed: %v\n  %s", i+1, err, q)
			continue
		}
		if _, ok := stmt.(*ast.QueryStmt); !ok {
			t.Errorf("SearchBench SereneDB Q%02d returned %T, want *ast.QueryStmt", i+1, stmt)
		}
	}
}

func TestSearchBenchParadeDBCorpus(t *testing.T) {
	queries := loadSQLFile(t, "testdata/searchbench_parade.sql")
	if len(queries) != 92 {
		t.Fatalf("got %d ParadeDB SearchBench queries, want 92", len(queries))
	}
	for i, q := range queries {
		stmt, err := Parse(q)
		if err != nil {
			t.Errorf("SearchBench ParadeDB Q%02d failed: %v\n  %s", i+1, err, q)
			continue
		}
		if _, ok := stmt.(*ast.QueryStmt); !ok {
			t.Errorf("SearchBench ParadeDB Q%02d returned %T, want *ast.QueryStmt", i+1, stmt)
		}
	}
}

func TestOperatorPrecedence(t *testing.T) {
	// a OR b AND NOT c = 1 + 2 * 3 || 'x'
	// => a OR (b AND (NOT (c = ((1 + (2 * 3)) || 'x'))))
	e, err := ParseExpr("a OR b AND NOT c = 1 + 2 * 3 || 'x'")
	if err != nil {
		t.Fatalf("ParseExpr failed: %v", err)
	}
	orExpr, ok := e.(*ast.BinaryExpr)
	if !ok || orExpr.Op != ast.OpOr {
		t.Fatalf("root = %T (%v), want OpOr", e, e)
	}
	andExpr, ok := orExpr.Right.(*ast.BinaryExpr)
	if !ok || andExpr.Op != ast.OpAnd {
		t.Fatalf("right of OR = %T, want OpAnd", orExpr.Right)
	}
	notExpr, ok := andExpr.Right.(*ast.UnaryExpr)
	if !ok || notExpr.Op != ast.UnaryNot {
		t.Fatalf("right of AND = %T, want UnaryNot", andExpr.Right)
	}
	eqExpr, ok := notExpr.Expr.(*ast.BinaryExpr)
	if !ok || eqExpr.Op != ast.OpEq {
		t.Fatalf("operand of NOT = %T, want OpEq", notExpr.Expr)
	}
	concatExpr, ok := eqExpr.Right.(*ast.BinaryExpr)
	if !ok || concatExpr.Op != ast.OpConcat {
		t.Fatalf("right of = = %T, want OpConcat", eqExpr.Right)
	}
	addExpr, ok := concatExpr.Left.(*ast.BinaryExpr)
	if !ok || addExpr.Op != ast.OpAdd {
		t.Fatalf("left of || = %T, want OpAdd", concatExpr.Left)
	}
	mulExpr, ok := addExpr.Right.(*ast.BinaryExpr)
	if !ok || mulExpr.Op != ast.OpMul {
		t.Fatalf("right of + = %T, want OpMul", addExpr.Right)
	}
}

func TestJSONCastSubscriptPrecedence(t *testing.T) {
	// data::JSON->'a'->>'b' => ((data::JSON)->'a')->>'b'
	e, err := ParseExpr("data::JSON->'a'->>'b'")
	if err != nil {
		t.Fatalf("ParseExpr failed: %v", err)
	}
	outer, ok := e.(*ast.JSONAccessExpr)
	if !ok || !outer.AsText {
		t.Fatalf("outer = %T, want ->> JSONAccessExpr", e)
	}
	inner, ok := outer.Base.(*ast.JSONAccessExpr)
	if !ok || inner.AsText {
		t.Fatalf("inner = %T, want -> JSONAccessExpr", outer.Base)
	}
	cast, ok := inner.Base.(*ast.CastExpr)
	if !ok || !cast.Postfix || cast.Type.Name != "JSON" {
		t.Fatalf("cast = %#v, want postfix JSON CastExpr", inner.Base)
	}

	// arr[0]::INT
	e2, err := ParseExpr("arr[0]::INT")
	if err != nil {
		t.Fatalf("ParseExpr failed: %v", err)
	}
	c2, ok := e2.(*ast.CastExpr)
	if !ok || c2.Type.Name != "INT" {
		t.Fatalf("got %#v, want CastExpr(INT)", e2)
	}
	if _, ok := c2.Expr.(*ast.SubscriptExpr); !ok {
		t.Fatalf("cast target = %T, want *ast.SubscriptExpr", c2.Expr)
	}

	// x::INT[]
	e3, err := ParseExpr("x::INT[]")
	if err != nil {
		t.Fatalf("ParseExpr failed: %v", err)
	}
	c3, ok := e3.(*ast.CastExpr)
	if !ok || c3.Type.Name != "INT" || !c3.Type.Array {
		t.Fatalf("got %#v, want array INT CastExpr", e3)
	}
}

func TestQuotedVsUnquotedMultipartIdents(t *testing.T) {
	stmt, err := Parse(`SELECT "a.b", a.b.c, a."b.c", ` + "`d.e`" + ` FROM "my.table"`)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
	if len(sel.Targets) != 4 {
		t.Fatalf("got %d targets, want 4", len(sel.Targets))
	}

	p0 := sel.Targets[0].Expr.(*ast.IdentRef).Parts
	if len(p0) != 1 || p0[0].Name != "a.b" || !p0[0].Quoted {
		t.Errorf("target 0 = %+v, want 1 quoted part 'a.b'", p0)
	}

	p1 := sel.Targets[1].Expr.(*ast.IdentRef).Parts
	if len(p1) != 3 || p1[0].Name != "a" || p1[1].Name != "b" || p1[2].Name != "c" || p1[0].Quoted {
		t.Errorf("target 1 = %+v, want 3 unquoted parts a.b.c", p1)
	}

	p2 := sel.Targets[2].Expr.(*ast.IdentRef).Parts
	if len(p2) != 2 || p2[0].Name != "a" || p2[0].Quoted || p2[1].Name != "b.c" || !p2[1].Quoted {
		t.Errorf("target 2 = %+v, want [a, quoted 'b.c']", p2)
	}

	p3 := sel.Targets[3].Expr.(*ast.IdentRef).Parts
	if len(p3) != 1 || p3[0].Name != "d.e" || !p3[0].Quoted {
		t.Errorf("target 3 = %+v, want 1 quoted part 'd.e'", p3)
	}

	tbl := sel.From[0].(*ast.TableName)
	if len(tbl.Parts) != 1 || tbl.Parts[0].Name != "my.table" || !tbl.Parts[0].Quoted {
		t.Errorf("table = %+v, want 1 quoted part 'my.table'", tbl.Parts)
	}
}

func TestNonReservedKeywordsAsColumns(t *testing.T) {
	q := `SELECT level, status, time, timestamp, source, value, count, type, host, body, window, offset, limit, match, score
	      FROM logs
	      WHERE level = 'ERROR' AND status >= 500 AND timestamp > TIMESTAMP '2025-01-01 00:00:00'
	      GROUP BY level, status
	      ORDER BY score DESC
	      LIMIT 10 OFFSET 5`
	stmt, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
	if len(sel.Targets) != 15 {
		t.Fatalf("got %d targets, want 15", len(sel.Targets))
	}
}

func TestDuckDBErgonomics(t *testing.T) {
	q := `SELECT DISTINCT ON (service)
	        * EXCLUDE (raw_payload, trace_blob) REPLACE (lower(service) AS service),
	        t.* EXCLUDE debug_info
	      FROM logs t
	      GROUP BY ALL
	      WINDOW w AS (PARTITION BY service ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW)
	      QUALIFY row_number() OVER w = 1
	      ORDER BY ALL DESC NULLS LAST
	      LIMIT 100`
	stmt, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	qs := stmt.(*ast.QueryStmt)
	sel := qs.Body.(*ast.SelectBody)
	if !sel.Distinct || len(sel.DistinctOn) != 1 {
		t.Fatalf("expected DISTINCT ON (service), got distinct=%v len=%d", sel.Distinct, len(sel.DistinctOn))
	}
	if !sel.Targets[0].Star || sel.Targets[0].StarSpec == nil || len(sel.Targets[0].StarSpec.Exclude) != 2 || len(sel.Targets[0].StarSpec.Replace) != 1 {
		t.Fatalf("target 0 = %+v", sel.Targets[0])
	}
	if !sel.Targets[1].Star || sel.Targets[1].StarSpec == nil || len(sel.Targets[1].StarSpec.Table) != 1 || len(sel.Targets[1].StarSpec.Exclude) != 1 {
		t.Fatalf("target 1 = %+v", sel.Targets[1])
	}
	if !sel.GroupAll {
		t.Errorf("expected GroupAll=true")
	}
	if len(sel.Windows) != 1 || sel.Windows[0].Name != "w" {
		t.Errorf("windows = %+v", sel.Windows)
	}
	if sel.Qualify == nil {
		t.Errorf("expected Qualify expr")
	}
	if !qs.OrderAll || !qs.OrderAllDesc || qs.OrderAllNullsFirst == nil || *qs.OrderAllNullsFirst {
		t.Errorf("OrderAll = %v, Desc = %v, NullsFirst = %v", qs.OrderAll, qs.OrderAllDesc, qs.OrderAllNullsFirst)
	}
}

func TestClickHouseParametricAndAggregates(t *testing.T) {
	q := `SELECT
	        quantile(0.99)(latency_ms) AS p99,
	        quantiles(0.5, 0.95, 0.99)(latency_ms) FILTER (WHERE status = 200) AS qs,
	        percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms DESC) AS pc95,
	        count(*) FILTER (WHERE status >= 500) OVER (PARTITION BY service ORDER BY ts RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS err_running
	      FROM app-*`
	stmt, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
	p0, ok := sel.Targets[0].Expr.(*ast.ParamCallExpr)
	if !ok || p0.Name != "quantile" || len(p0.Params) != 1 || len(p0.Args) != 1 {
		t.Fatalf("target 0 = %#v", sel.Targets[0].Expr)
	}
	p1, ok := sel.Targets[1].Expr.(*ast.ParamCallExpr)
	if !ok || len(p1.Params) != 3 || p1.Filter == nil {
		t.Fatalf("target 1 = %#v", sel.Targets[1].Expr)
	}
	c2, ok := sel.Targets[2].Expr.(*ast.CallExpr)
	if !ok || !c2.WithinGroup() || len(c2.OrderBy()) != 1 || !c2.OrderBy()[0].Desc {
		t.Fatalf("target 2 = %#v", sel.Targets[2].Expr)
	}
	w3, ok := sel.Targets[3].Expr.(*ast.WindowExpr)
	if !ok || w3.Spec == nil || w3.Spec.Frame == nil || w3.Spec.Frame.Unit != ast.FrameRange {
		t.Fatalf("target 3 = %#v", sel.Targets[3].Expr)
	}
	tbl := sel.From[0].(*ast.TableName)
	if tbl.Parts[0].Name != "app-*" {
		t.Errorf("glob table = %q, want app-*", tbl.Parts[0].Name)
	}
}

func TestTableFunctionsAndJoins(t *testing.T) {
	q := `WITH RECURSIVE
	        a (id, parent) AS MATERIALIZED (SELECT id, parent FROM s3('s3://bucket/prefix/*.parquet', region = 'eu-north-1') AS src),
	        b AS NOT MATERIALIZED (SELECT id FROM parquet('local.parquet') UNION ALL SELECT id FROM iceberg('s3://wh/db.tbl'))
	      SELECT a.id
	      FROM a
	      LEFT SEMI JOIN b USING (id)
	      LEFT ANTI JOIN ndjson('events.ndjson') c ON a.id = c.id
	      FULL OUTER JOIN (SELECT id FROM other) AS d (oid) ON a.id = d.oid
	      CROSS JOIN extra`
	stmt, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	qs := stmt.(*ast.QueryStmt)
	if !qs.Recursive || len(qs.With) != 2 {
		t.Fatalf("With = %+v, Recursive = %v", qs.With, qs.Recursive)
	}
	if qs.With[0].Materialized != ast.MaterializedYes || len(qs.With[0].Columns) != 2 {
		t.Errorf("CTE 0 = %+v", qs.With[0])
	}
	if qs.With[1].Materialized != ast.MaterializedNo {
		t.Errorf("CTE 1 = %+v", qs.With[1])
	}
	sel := qs.With[0].Query.Body.(*ast.SelectBody)
	tf, ok := sel.From[0].(*ast.TableFunc)
	if !ok || tf.Name != "s3" || len(tf.Args) != 1 || len(tf.NamedArgs) != 1 || tf.Alias != "src" {
		t.Fatalf("table func = %#v", sel.From[0])
	}
}

func TestFullTextSyntax(t *testing.T) {
	q := `SELECT id, BM25(body, 'timeout error', 1.2, 0.75) AS bm, SCORE() AS sc
	      FROM otel_logs
	      WHERE MATCH(body, 'timeout', operator = 'and')
	        AND MATCH_PHRASE(body, 'connection refused', 2)
	        AND body @@@ 'database'`
	stmt, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
	bm, ok := sel.Targets[1].Expr.(*ast.BM25Expr)
	if !ok || bm.Column == nil || bm.Query == nil || bm.K1 == nil || bm.B == nil {
		t.Fatalf("bm25 = %#v", sel.Targets[1].Expr)
	}
	if _, ok := sel.Targets[2].Expr.(*ast.ScoreExpr); !ok {
		t.Fatalf("score = %T", sel.Targets[2].Expr)
	}
	andOuter := sel.Where.(*ast.BinaryExpr)
	opMatch, ok := andOuter.Right.(*ast.MatchExpr)
	if !ok || !opMatch.Operator {
		t.Fatalf("right = %#v, want @@@ MatchExpr", andOuter.Right)
	}
	andInner := andOuter.Left.(*ast.BinaryExpr)
	m1, ok := andInner.Left.(*ast.MatchExpr)
	if !ok || m1.Phrase || len(m1.NamedOpts) != 1 {
		t.Fatalf("m1 = %#v", andInner.Left)
	}
	m2, ok := andInner.Right.(*ast.MatchExpr)
	if !ok || !m2.Phrase || len(m2.Options) != 1 {
		t.Fatalf("m2 = %#v", andInner.Right)
	}
}

func TestExplainDescribeShow(t *testing.T) {
	cases := []struct {
		sql   string
		check func(t *testing.T, s ast.Statement)
	}{
		{
			"EXPLAIN ANALYZE FORMAT JSON SELECT 1",
			func(t *testing.T, s ast.Statement) {
				ex := s.(*ast.ExplainStmt)
				if !ex.Analyze || ex.Format != "json" {
					t.Fatalf("got %+v", ex)
				}
			},
		},
		{
			"EXPLAIN (ANALYZE, FORMAT text) SELECT 1",
			func(t *testing.T, s ast.Statement) {
				ex := s.(*ast.ExplainStmt)
				if !ex.Analyze || ex.Format != "text" {
					t.Fatalf("got %+v", ex)
				}
			},
		},
		{
			"SHOW TABLES LIKE 'otel_%'",
			func(t *testing.T, s ast.Statement) {
				st := s.(*ast.ShowTablesStmt)
				if st.Like != "otel_%" {
					t.Fatalf("like = %q", st.Like)
				}
			},
		},
		{
			"DESCRIBE TABLE s3('s3://b/k.parquet')",
			func(t *testing.T, s ast.Statement) {
				ds := s.(*ast.DescribeStmt)
				if _, ok := ds.Target.(*ast.TableFunc); !ok {
					t.Fatalf("target = %T", ds.Target)
				}
			},
		},
		{
			"DESC otel_logs",
			func(t *testing.T, s ast.Statement) {
				ds := s.(*ast.DescribeStmt)
				if _, ok := ds.Target.(*ast.TableName); !ok {
					t.Fatalf("target = %T", ds.Target)
				}
			},
		},
	}
	for _, tc := range cases {
		stmt, err := Parse(tc.sql)
		if err != nil {
			t.Errorf("%q failed: %v", tc.sql, err)
			continue
		}
		tc.check(t, stmt)
	}
}

func TestSetOpPrecedenceAndExpressions(t *testing.T) {
	// INTERSECT binds tighter than UNION
	stmt, err := Parse("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 EXCEPT ALL (SELECT 4 ORDER BY 1 LIMIT 1)")
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	top := stmt.(*ast.QueryStmt).Body.(*ast.SetOpBody)
	if top.Op != ast.SetExcept || !top.All {
		t.Fatalf("top = %+v", top)
	}
	union := top.Left.(*ast.SetOpBody)
	if union.Op != ast.SetUnion {
		t.Fatalf("union = %+v", union)
	}
	inter := union.Right.(*ast.SetOpBody)
	if inter.Op != ast.SetIntersect {
		t.Fatalf("inter = %+v", inter)
	}

	// Additional expression forms: INTERVAL, CAST, TRY_CAST, IS BOOL, BETWEEN, IN subquery, CASE simple
	exprs := []string{
		"INTERVAL '5' MINUTE",
		"INTERVAL 5 DAY",
		"INTERVAL '1 hour'",
		"CAST(x AS DECIMAL(10, 2))",
		"TRY_CAST(ts AS TIMESTAMP WITH TIME ZONE)",
		"CAST(v AS DOUBLE PRECISION)",
		"a IS NOT NULL AND b IS TRUE AND c IS NOT FALSE",
		"x NOT BETWEEN 1 AND 10",
		"x IN (SELECT id FROM t)",
		"NOT EXISTS (SELECT 1 FROM t WHERE t.id = a.id)",
		"CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END",
		"a NOT ILIKE '%foo%' ESCAPE '!'",
		"a <=> b",
		"ARRAY[1, 2, 3]",
		"(a, b) IN ((1, 2), (3, 4))",
		"$1 + $name + ?",
	}
	for _, src := range exprs {
		if _, err := ParseExpr(src); err != nil {
			t.Errorf("ParseExpr(%q) failed: %v", src, err)
		}
	}
}

func TestSyntaxErrorsHintsAndMultiStatement(t *testing.T) {
	cases := []struct {
		name     string
		sql      string
		wantLine int
		wantCol  int
		wantHint string
		wantMsg  string
	}{
		{
			name:     "misspelled SELECT",
			sql:      "SELCT a FROM t",
			wantLine: 1, wantCol: 1,
			wantHint: "did you mean SELECT?",
		},
		{
			name:     "misspelled GROUP BY",
			sql:      "SELECT a FROM t GROPU BY a",
			wantLine: 1, wantCol: 17,
			wantHint: "did you mean GROUP?",
		},
		{
			name:     "misspelled ORDER BY",
			sql:      "SELECT a FROM t ODER BY a",
			wantLine: 1, wantCol: 17,
			wantHint: "did you mean ORDER?",
		},
		{
			name:     "misspelled QUALIFY",
			sql:      "SELECT a FROM t QULIFY rn = 1",
			wantLine: 1, wantCol: 17,
			wantHint: "did you mean QUALIFY?",
		},
		{
			name:     "misspelled FROM",
			sql:      "SELECT a FRM t",
			wantLine: 1, wantCol: 10,
			wantHint: "did you mean FROM?",
		},
		{
			name:     "multi-statement rejected",
			sql:      "SELECT 1; SELECT 2",
			wantLine: 1, wantCol: 11,
			wantMsg: "multiple statements are not supported",
		},
		{
			name:     "chained non-assoc comparison rejected",
			sql:      "SELECT a = b = c FROM t",
			wantLine: 1, wantCol: 14,
		},
		{
			name:     "empty query",
			sql:      "   -- just a comment\n",
			wantLine: 2, wantCol: 1,
			wantMsg: "empty query",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.sql)
			if err == nil {
				t.Fatalf("expected error for %q, got nil", tc.sql)
			}
			var se *SyntaxError
			if !errors.As(err, &se) {
				t.Fatalf("error = %T, want *SyntaxError", err)
			}
			if se.Pos.Line != tc.wantLine || se.Pos.Col != tc.wantCol {
				t.Errorf("pos = %d:%d, want %d:%d (err: %v)", se.Pos.Line, se.Pos.Col, tc.wantLine, tc.wantCol, se)
			}
			if tc.wantHint != "" && se.Hint != tc.wantHint {
				t.Errorf("hint = %q, want %q (err: %v)", se.Hint, tc.wantHint, se)
			}
			if tc.wantMsg != "" && !strings.Contains(se.Msg, tc.wantMsg) {
				t.Errorf("msg = %q, want substring %q", se.Msg, tc.wantMsg)
			}
		})
	}
}

func TestResourceLimitsAndConcurrency(t *testing.T) {
	// MaxQueryBytes
	big := "SELECT " + strings.Repeat("a", MaxQueryBytes+1)
	if _, err := Parse(big); err == nil {
		t.Fatalf("expected error for oversized query")
	}

	// MaxDepth
	deep := "SELECT " + strings.Repeat("(", MaxDepth+10) + "1" + strings.Repeat(")", MaxDepth+10)
	if _, err := Parse(deep); err == nil {
		t.Fatalf("expected error for deeply nested query")
	}

	// MaxTokens (stay under MaxQueryBytes: 70000 * 2 = 140000 bytes < 256 KiB)
	many := "SELECT " + strings.Repeat("1+", MaxTokens/2+10) + "1"
	if _, err := Parse(many); err == nil {
		t.Fatalf("expected error for query exceeding MaxTokens")
	}

	// Concurrent parsing safety under -race
	queries := loadSQLFile(t, "testdata/clickbench.sql")
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				q := queries[(id+iter)%len(queries)]
				if _, err := Parse(q); err != nil {
					t.Errorf("concurrent Parse failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
