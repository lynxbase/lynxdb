package parser_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/sql/ast"
	"github.com/lynxbase/lynxdb/pkg/sql/parser"
)

func TestParseLambdaExpressions(t *testing.T) {
	t.Run("single_and_paren_params", func(t *testing.T) {
		for _, sql := range []string{
			"SELECT array_filter(tags, x -> x != '') FROM logs",
			"SELECT array_filter(tags, (x) -> x != '') FROM logs",
			"SELECT ARRAY_FILTER(tags, x -> x != '') FROM logs",
			"SELECT list_filter(tags, x -> x != '') FROM logs",
		} {
			stmt, err := parser.Parse(sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", sql, err)
			}
			sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
			call := sel.Targets[0].Expr.(*ast.CallExpr)
			if len(call.Args) != 2 {
				t.Fatalf("Parse(%q): got %d args, want 2", sql, len(call.Args))
			}
			lam, ok := call.Args[1].(*ast.LambdaExpr)
			if !ok || !slices.Equal(lam.Params, []string{"x"}) {
				t.Fatalf("Parse(%q): arg[1] = %#v, want LambdaExpr([x])", sql, call.Args[1])
			}
		}
	})

	t.Run("two_param_and_finisher_lambdas", func(t *testing.T) {
		stmt, err := parser.Parse("SELECT array_transform(arr, (x, i) -> x + i), array_reduce(arr, 0, (acc, x) -> acc + x, acc -> acc * 2) FROM t")
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)

		tr := sel.Targets[0].Expr.(*ast.CallExpr)
		trLam := tr.Args[1].(*ast.LambdaExpr)
		if !slices.Equal(trLam.Params, []string{"x", "i"}) {
			t.Fatalf("transform params = %v, want [x i]", trLam.Params)
		}

		red := sel.Targets[1].Expr.(*ast.CallExpr)
		if len(red.Args) != 4 {
			t.Fatalf("reduce args = %d, want 4", len(red.Args))
		}
		combLam := red.Args[2].(*ast.LambdaExpr)
		finLam := red.Args[3].(*ast.LambdaExpr)
		if !slices.Equal(combLam.Params, []string{"acc", "x"}) || !slices.Equal(finLam.Params, []string{"acc"}) {
			t.Fatalf("reduce lambdas = %v / %v", combLam.Params, finLam.Params)
		}
	})

	t.Run("nested_lambdas_with_keyword_param_row", func(t *testing.T) {
		stmt, err := parser.Parse("SELECT array_transform(matrix, row -> array_filter(row, x -> x > 0)) FROM t")
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		sel := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody)
		outer := sel.Targets[0].Expr.(*ast.CallExpr).Args[1].(*ast.LambdaExpr)
		if !slices.Equal(outer.Params, []string{"row"}) {
			t.Fatalf("outer params = %v, want [row]", outer.Params)
		}
		innerCall, ok := outer.Body.(*ast.CallExpr)
		if !ok {
			t.Fatalf("outer body = %T, want *ast.CallExpr", outer.Body)
		}
		inner, ok := innerCall.Args[1].(*ast.LambdaExpr)
		if !ok || !slices.Equal(inner.Params, []string{"x"}) {
			t.Fatalf("inner arg[1] = %#v, want LambdaExpr([x])", innerCall.Args[1])
		}
	})

	t.Run("json_arrow_vs_lambda_arrow_disambiguation", func(t *testing.T) {
		// DuckDB order: arg 0 is JSON access, arg 1 is lambda whose body has JSON access + AND + string literal.
		stmt, err := parser.Parse("SELECT array_filter(payload->'items', e -> e->'status' >= 500 AND e->>'level' = 'ERROR') FROM logs")
		if err != nil {
			t.Fatalf("Parse DuckDB order: %v", err)
		}
		call := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody).Targets[0].Expr.(*ast.CallExpr)
		if _, ok := call.Args[0].(*ast.JSONAccessExpr); !ok {
			t.Fatalf("arg[0] = %T, want *ast.JSONAccessExpr", call.Args[0])
		}
		lam, ok := call.Args[1].(*ast.LambdaExpr)
		if !ok {
			t.Fatalf("arg[1] = %T, want *ast.LambdaExpr", call.Args[1])
		}
		andExpr, ok := lam.Body.(*ast.BinaryExpr)
		if !ok || andExpr.Op != ast.OpAnd {
			t.Fatalf("lambda body = %#v, want AND BinaryExpr", lam.Body)
		}

		// ClickHouse order: arg 0 is lambda, arg 1 is JSON access.
		stmt2, err := parser.Parse("SELECT arrayFilter(x -> 'ok' = x AND x->'status' >= 500, payload->'items') FROM logs")
		if err != nil {
			t.Fatalf("Parse ClickHouse order: %v", err)
		}
		call2 := stmt2.(*ast.QueryStmt).Body.(*ast.SelectBody).Targets[0].Expr.(*ast.CallExpr)
		if _, ok := call2.Args[0].(*ast.LambdaExpr); !ok {
			t.Fatalf("ClickHouse arg[0] = %T, want *ast.LambdaExpr", call2.Args[0])
		}
		if _, ok := call2.Args[1].(*ast.JSONAccessExpr); !ok {
			t.Fatalf("ClickHouse arg[1] = %T, want *ast.JSONAccessExpr", call2.Args[1])
		}

		// String literal body: array_transform(tags, t -> 'prefix_' || t)
		stmt3, err := parser.Parse("SELECT array_transform(tags, t -> 'prefix_' || t) FROM logs")
		if err != nil {
			t.Fatalf("Parse string literal body: %v", err)
		}
		call3 := stmt3.(*ast.QueryStmt).Body.(*ast.SelectBody).Targets[0].Expr.(*ast.CallExpr)
		lam3, ok := call3.Args[1].(*ast.LambdaExpr)
		if !ok {
			t.Fatalf("arg[1] = %T, want *ast.LambdaExpr", call3.Args[1])
		}
		if bin, ok := lam3.Body.(*ast.BinaryExpr); !ok || bin.Op != ast.OpConcat {
			t.Fatalf("body = %#v, want OpConcat", lam3.Body)
		}

		// 1-arg arraySort(payload->'items') must parse payload->'items' as JSONAccessExpr,
		// whereas 2-arg arraySort(x -> x.k, payload->'items') parses arg 0 as LambdaExpr.
		stmt4, err := parser.Parse("SELECT arraySort(payload->'items'), arraySort(x -> x.k, payload->'items') FROM logs")
		if err != nil {
			t.Fatalf("Parse arraySort overloads: %v", err)
		}
		sel4 := stmt4.(*ast.QueryStmt).Body.(*ast.SelectBody)
		c4One := sel4.Targets[0].Expr.(*ast.CallExpr)
		if _, ok := c4One.Args[0].(*ast.JSONAccessExpr); !ok {
			t.Fatalf("1-arg arraySort(payload->'items') arg[0] = %T, want *ast.JSONAccessExpr", c4One.Args[0])
		}
		c4Two := sel4.Targets[1].Expr.(*ast.CallExpr)
		if _, ok := c4Two.Args[0].(*ast.LambdaExpr); !ok {
			t.Fatalf("2-arg arraySort arg[0] = %T, want *ast.LambdaExpr", c4Two.Args[0])
		}

		// Unchanged JSON access, EXISTS subquery, and FILTER (WHERE ...).
		stmt5, err := parser.Parse("SELECT payload -> 'key', COUNT(*) FILTER (WHERE status >= 500) FROM logs WHERE EXISTS (SELECT 1 FROM logs)")
		if err != nil {
			t.Fatalf("Parse SQL keywords & JSON access: %v", err)
		}
		sel5 := stmt5.(*ast.QueryStmt).Body.(*ast.SelectBody)
		if _, ok := sel5.Targets[0].Expr.(*ast.JSONAccessExpr); !ok {
			t.Fatalf("target[0] = %T, want *ast.JSONAccessExpr", sel5.Targets[0].Expr)
		}
		if sel5.Targets[1].Expr.(*ast.CallExpr).Filter() == nil {
			t.Fatal("expected FILTER clause on COUNT(*)")
		}
		if _, ok := sel5.Where.(*ast.ExistsExpr); !ok {
			t.Fatalf("where = %T, want *ast.ExistsExpr", sel5.Where)
		}
	})

	t.Run("multi_param_lambda_in_non_hof_parses_for_semantic_rejection", func(t *testing.T) {
		stmt, err := parser.Parse("SELECT coalesce(a, (x, y) -> x + y) FROM logs")
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		call := stmt.(*ast.QueryStmt).Body.(*ast.SelectBody).Targets[0].Expr.(*ast.CallExpr)
		if _, ok := call.Args[1].(*ast.LambdaExpr); !ok {
			t.Fatalf("arg[1] = %T, want *ast.LambdaExpr", call.Args[1])
		}
	})

	t.Run("syntax_errors", func(t *testing.T) {
		bad := []struct {
			sql  string
			want string
		}{
			{"SELECT array_reduce(arr, 0, (x, x) -> x) FROM logs", "duplicate lambda parameter"},
			{"SELECT array_filter(arr, () -> true) FROM logs", "requires at least one parameter"},
			{"SELECT array_filter(arr, x -> ) FROM logs", "expected an expression"},
		}
		for _, tc := range bad {
			_, err := parser.Parse(tc.sql)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse(%q) err = %v, want substring %q", tc.sql, err, tc.want)
			}
		}
	})
}
