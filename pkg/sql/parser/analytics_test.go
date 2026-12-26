package parser_test

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/parser"
)

func TestParseRegexOperators(t *testing.T) {
	cases := []struct {
		sql string
		op  ast.BinaryOp
	}{
		{"SELECT * FROM logs WHERE msg ~ 'err[0-9]+'", ast.OpRegexMatch},
		{"SELECT * FROM logs WHERE msg !~ 'ok'", ast.OpRegexNotMatch},
		{"SELECT * FROM logs WHERE msg ~* 'error'", ast.OpRegexIMatch},
		{"SELECT * FROM logs WHERE msg !~* 'debug'", ast.OpRegexINotMatch},
		{"SELECT * FROM logs WHERE msg REGEXP '^GET'", ast.OpRegexMatch},
		{"SELECT * FROM logs WHERE msg NOT REGEXP '^GET'", ast.OpRegexNotMatch},
		{"SELECT * FROM logs WHERE msg RLIKE '50[0-9]'", ast.OpRegexMatch},
		{"SELECT * FROM logs WHERE msg NOT RLIKE '20[0-9]'", ast.OpRegexNotMatch},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parser.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse failed: %v", err)
			}
			q := stmt.(*ast.QueryStmt)
			sel := q.Body.(*ast.SelectBody)
			bin, ok := sel.Where.(*ast.BinaryExpr)
			if !ok {
				t.Fatalf("Where = %T, want *ast.BinaryExpr", sel.Where)
			}
			if bin.Op != tc.op {
				t.Fatalf("op = %v, want %v", bin.Op, tc.op)
			}
		})
	}
}

func TestParseRegexpAndRlikeRemainValidIdentifiers(t *testing.T) {
	stmt, err := parser.Parse("SELECT regexp, rlike FROM logs WHERE regexp = 'a'")
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	q := stmt.(*ast.QueryStmt)
	sel := q.Body.(*ast.SelectBody)
	if len(sel.Targets) != 2 {
		t.Fatalf("got %d targets, want 2", len(sel.Targets))
	}
}

func TestParseIsDistinctFrom(t *testing.T) {
	for _, tc := range []struct {
		sql string
		op  ast.BinaryOp
	}{
		{"SELECT * FROM t WHERE a IS DISTINCT FROM b", ast.OpDistinctFrom},
		{"SELECT * FROM t WHERE a IS NOT DISTINCT FROM b", ast.OpNotDistinctFrom},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parser.Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse failed: %v", err)
			}
			sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
			bin, ok := sel.Where.(*ast.BinaryExpr)
			if !ok || bin.Op != tc.op {
				t.Fatalf("Where = %#v, want BinaryExpr(%v)", sel.Where, tc.op)
			}
		})
	}
}

func TestParseLimitBy(t *testing.T) {
	t.Run("basic_limit_by", func(t *testing.T) {
		stmt, err := parser.Parse("SELECT service, msg FROM logs ORDER BY _time DESC LIMIT 3 BY service")
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		q := stmt.(*ast.QueryStmt)
		if q.LimitByCount == nil || len(q.LimitBy) != 1 || q.Limit != nil {
			t.Fatalf("unexpected LimitBy AST: count=%v by=%v limit=%v", q.LimitByCount, q.LimitBy, q.Limit)
		}
	})

	t.Run("limit_by_with_outer_limit_offset", func(t *testing.T) {
		stmt, err := parser.Parse("SELECT service, host, msg FROM logs ORDER BY _time DESC LIMIT 2 OFFSET 1 BY service, host LIMIT 10 OFFSET 5")
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		q := stmt.(*ast.QueryStmt)
		if q.LimitByCount == nil || q.LimitByOffset == nil || len(q.LimitBy) != 2 {
			t.Fatalf("unexpected LimitBy AST: count=%v offset=%v by=%d", q.LimitByCount, q.LimitByOffset, len(q.LimitBy))
		}
		if q.Limit == nil || q.Offset == nil {
			t.Fatalf("expected outer LIMIT and OFFSET, got limit=%v offset=%v", q.Limit, q.Offset)
		}
	})
}

func TestParseUnnestAndQuantileIf(t *testing.T) {
	queries := []string{
		"SELECT host, tag FROM logs, UNNEST(tags) AS t(tag)",
		"SELECT host, tag FROM logs CROSS JOIN UNNEST(tags) AS tag",
		"SELECT host, unnest(split(path, '/')) AS seg FROM logs",
		"SELECT quantileIf(0.99)(duration_ms, status >= 500) FROM logs",
		"SELECT service, wma(count(*)) OVER (ORDER BY bucket ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) FROM logs GROUP BY service, time_bucket('5m', _time) AS bucket",
	}
	// Note: last query without AS inside GROUP BY
	queries[4] = "SELECT time_bucket('5m', _time) AS bucket, wma(count(*)) OVER (ORDER BY bucket ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) FROM logs GROUP BY bucket"
	for _, sql := range queries {
		if _, err := parser.Parse(sql); err != nil {
			t.Errorf("Parse(%q) failed: %v", sql, err)
		}
	}
}
