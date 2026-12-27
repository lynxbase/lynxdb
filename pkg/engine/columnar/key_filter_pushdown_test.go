package columnar

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestKeyFilterPushdownExactness(t *testing.T) {
	t.Run("aggregate_having_and_post_filter_on_mixed_numbers", func(t *testing.T) {
		tbl := tableOfOpts(t, part.Options{},
			`{"ts":1,"x":9007199254740992,"s":5}`,
			`{"ts":2,"x":9007199254740992.0,"s":5.0}`,
			`{"ts":3,"only_other":1}`,
		)
		tables := testTables{"main": tbl}

		cases := []struct {
			name    string
			dialect query.Dialect
			q       string
		}{
			{
				name:    "sql_having_x_plus_1_on_2pow53",
				dialect: query.DialectSQL,
				q:       `SELECT x, COUNT(*) AS n FROM main GROUP BY x HAVING x + 1 = 9007199254740993`,
			},
			{
				name:    "sql_having_exact_2pow53_plus_1",
				dialect: query.DialectSQL,
				q:       `SELECT x, COUNT(*) AS n FROM main GROUP BY x HAVING x = 9007199254740993`,
			},
			{
				name:    "sql_having_length_on_mixed_int_float",
				dialect: query.DialectSQL,
				q:       `SELECT s, COUNT(*) AS n FROM main GROUP BY s HAVING LENGTH(s) = 3`,
			},
			{
				name:    "sql_having_lower_on_mixed_int_float",
				dialect: query.DialectSQL,
				q:       `SELECT s, COUNT(*) AS n FROM main GROUP BY s HAVING LOWER(s) = '5.0'`,
			},
			{
				name:    "ppl_post_stats_where_x_plus_1",
				dialect: query.DialectPPL,
				q:       `source=main | stats count() as n by x | where x + 1 == 9007199254740993`,
			},
			{
				name:    "ppl_post_stats_where_tostring",
				dialect: query.DialectPPL,
				q:       `source=main | stats count() as n by s | where tostring(s) == "5.0"`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				compiled, err := query.CompileWith(tc.q, query.Options{Dialect: tc.dialect})
				if err != nil {
					t.Fatalf("compile: %v", err)
				}
				got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
				if err != nil {
					t.Fatalf("columnar run: %v", err)
				}
				want, err := Run(t.Context(), compiled.Logical, tables, Options{Now: testNow, rows: true, noValueSet: true})
				if err != nil {
					t.Fatalf("logical oracle run: %v", err)
				}
				gotStr := exactRowsString(got.Maps())
				wantStr := exactRowsString(want.Maps())
				if gotStr != wantStr {
					t.Fatalf("mismatch:\ngot:\n%s\nwant:\n%s", gotStr, wantStr)
				}
			})
		}
	})

	t.Run("distinct_exists_on_mixed_2pow53_with_large_int_string_inner", func(t *testing.T) {
		tbl := tableOfOpts(t, part.Options{},
			`{"ts":1,"k":9007199254740992.0,"tag":"outer"}`,
			`{"ts":2,"k":9007199254740992,"tag":"outer"}`,
			`{"ts":3,"k":"9007199254740993","tag":"inner"}`,
		)
		tables := testTables{"main": tbl}
		q := `SELECT COUNT(*) AS c FROM (SELECT DISTINCT k FROM main WHERE tag = 'outer') a WHERE EXISTS (SELECT 1 FROM main b WHERE b.k = a.k AND b.k <> '' AND b.tag = 'inner')`
		compiled, err := query.CompileWith(q, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
		if err != nil {
			t.Fatalf("columnar run: %v", err)
		}
		want, err := Run(t.Context(), compiled.Logical, tables, Options{Now: testNow, rows: true, noValueSet: true})
		if err != nil {
			t.Fatalf("logical oracle run: %v", err)
		}
		if got.Maps()[0]["c"].AsInt() != 0 || want.Maps()[0]["c"].AsInt() != 0 {
			t.Fatalf("got=%d want=%d, expected 0", got.Maps()[0]["c"].AsInt(), want.Maps()[0]["c"].AsInt())
		}
	})

	t.Run("dedup_winner_preserved_before_representation_sensitive_filters", func(t *testing.T) {
		tbl := tableOfOpts(t, part.Options{},
			`{"ts":1,"seq":1,"x":9007199254740992.0,"s":5.0}`,
			`{"ts":2,"seq":2,"x":9007199254740992,"s":5,"m":null}`,
		)
		tables := testTables{"main": tbl}

		cases := []struct {
			name    string
			dialect query.Dialect
			q       string
		}{
			{
				name:    "ppl_dedup_where_x_plus_1",
				dialect: query.DialectPPL,
				q:       `source=main | sort seq | dedup x | where x + 1 == 9007199254740993 | fields seq, x`,
			},
			{
				name:    "ppl_dedup_where_typeof",
				dialect: query.DialectPPL,
				q:       `source=main | sort seq | dedup s | where typeof(s) == "int" | fields seq, s`,
			},
			{
				name:    "ppl_dedup_where_length",
				dialect: query.DialectPPL,
				q:       `source=main | sort seq | dedup s | where length(s) == 1 | fields seq, s`,
			},
			{
				name:    "sql_distinct_on_where_x_plus_1",
				dialect: query.DialectSQL,
				q:       `SELECT seq, x FROM (SELECT DISTINCT ON (x) seq, x FROM main ORDER BY x, seq) t WHERE x + 1 = 9007199254740993`,
			},
			{
				name:    "sql_dropped_filtered_col_distinct_count_star",
				dialect: query.DialectSQL,
				q:       `SELECT COUNT(*) AS c FROM (SELECT DISTINCT seq FROM (SELECT * EXCLUDE (seq) FROM main WHERE seq = 1) p) d`,
			},
			{
				name:    "sql_count_null_over_distinct_aliased_null",
				dialect: query.DialectSQL,
				q:       `SELECT COUNT(NULL) AS c FROM (SELECT DISTINCT seq AS "NULL" FROM main) sub`,
			},
			{
				name:    "sql_count_expr_over_nullable_distinct_aliased_expr",
				dialect: query.DialectSQL,
				q:       `SELECT COUNT(1 + 1) AS c FROM (SELECT DISTINCT m AS "(1) + (1)" FROM main) sub`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				compiled, err := query.CompileWith(tc.q, query.Options{Dialect: tc.dialect})
				if err != nil {
					t.Fatalf("compile: %v", err)
				}
				got, err := Run(t.Context(), compiled.Plan, tables, Options{Now: testNow})
				if err != nil {
					t.Fatalf("columnar run: %v", err)
				}
				want, err := Run(t.Context(), compiled.Logical, tables, Options{Now: testNow, rows: true, noValueSet: true})
				if err != nil {
					t.Fatalf("logical oracle run: %v", err)
				}
				gotStr := exactRowsString(got.Maps())
				wantStr := exactRowsString(want.Maps())
				if gotStr != wantStr {
					t.Fatalf("mismatch:\ngot:\n%s\nwant:\n%s", gotStr, wantStr)
				}
			})
		}
	})
}
