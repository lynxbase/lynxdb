package columnar

import (
	"context"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func runSQLBoth(t *testing.T, db *DB, src string) string {
	t.Helper()
	compiled, err := query.CompileWith(src, query.Options{Dialect: query.DialectSQL})
	if err != nil {
		t.Fatalf("compile %q: %v", src, err)
	}
	colRes, err := Run(context.Background(), compiled.Plan, db, Options{Workers: 2})
	if err != nil {
		t.Fatalf("columnar Run(%q): %v", src, err)
	}
	rowRes, err := Run(context.Background(), compiled.Plan, db, Options{Workers: 1, rows: true})
	if err != nil {
		t.Fatalf("row Run(%q): %v", src, err)
	}
	gotCol := exactRowsString(colRes.Maps())
	gotRow := exactRowsString(rowRes.Maps())
	if gotCol != gotRow {
		t.Fatalf("columnar != row for %q:\ncol:\n%s\nrow:\n%s", src, gotCol, gotRow)
	}
	return gotCol
}

func TestSQLSetOpNullsAndMultiset(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	create := func(name string, docs []string) {
		t.Helper()
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"_time"}}); err != nil {
			t.Fatal(err)
		}
		if len(docs) == 0 {
			return
		}
		if rejected, err := appendTo(db, name, []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
			t.Fatalf("append %s: %d rejected, %v", name, rejected, err)
		}
	}

	create("nulls", []string{
		`{"_time":"2026-01-01T00:00:00Z","k":null}`,
	})
	create("dups_l", []string{
		`{"_time":"2026-01-01T00:00:00Z","k":1}`,
		`{"_time":"2026-01-01T00:00:01Z","k":1}`,
		`{"_time":"2026-01-01T00:00:02Z","k":1}`,
		`{"_time":"2026-01-01T00:00:03Z","k":2}`,
		`{"_time":"2026-01-01T00:00:04Z","k":null}`,
		`{"_time":"2026-01-01T00:00:05Z","k":null}`,
	})
	create("dups_r", []string{
		`{"_time":"2026-01-01T00:00:00Z","k":1}`,
		`{"_time":"2026-01-01T00:00:01Z","k":1}`,
		`{"_time":"2026-01-01T00:00:02Z","k":null}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		src  string
		want string
	}{
		{
			name: "intersect_null",
			src:  `SELECT k FROM nulls INTERSECT SELECT k FROM nulls`,
			want: "k=null",
		},
		{
			name: "except_null",
			src:  `SELECT k FROM nulls EXCEPT SELECT k FROM nulls`,
			want: "",
		},
		{
			name: "intersect_all_counts",
			src:  `SELECT k FROM dups_l INTERSECT ALL SELECT k FROM dups_r ORDER BY k`,
			want: "k=int:1\nk=int:1\nk=null",
		},
		{
			name: "except_all_counts",
			src:  `SELECT k FROM dups_l EXCEPT ALL SELECT k FROM dups_r ORDER BY k`,
			want: "k=int:1\nk=int:2\nk=null",
		},
		{
			name: "intersect_distinct_counts",
			src:  `SELECT k FROM dups_l INTERSECT SELECT k FROM dups_r ORDER BY k`,
			want: "k=int:1\nk=null",
		},
		{
			name: "except_distinct_counts",
			src:  `SELECT k FROM dups_l EXCEPT SELECT k FROM dups_r ORDER BY k`,
			want: "k=int:2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runSQLBoth(t, db, tc.src)
			if got != tc.want {
				t.Fatalf("got:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
}

func TestSQLSelectAliasDoesNotOverwriteQualifiedInput(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("main", Settings{TimeFields: []string{"_time"}}); err != nil {
		t.Fatal(err)
	}
	docs := []string{
		`{"_time":"2026-01-01T00:00:00Z","i":1,"k":2,"a":10,"b":20}`,
		`{"_time":"2026-01-01T00:00:01Z","i":2,"k":1,"a":30,"b":40}`,
	}
	if rejected, err := appendTo(db, "main", []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
		t.Fatalf("append: %d rejected, %v", rejected, err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		src  string
		want string
	}{
		{
			name: "alias_and_qualified_ref",
			src:  `SELECT 1 AS k, m.k AS x FROM main m ORDER BY m.i`,
			want: "k=int:1 x=int:2\nk=int:1 x=int:1",
		},
		{
			name: "alias_and_order_by_qualified_limit",
			src:  `SELECT 1 AS k, i FROM main m ORDER BY m.k, i LIMIT 1`,
			want: "i=int:2 k=int:1",
		},
		{
			name: "column_swap_qualified",
			src:  `SELECT m.b AS a, m.a AS b FROM main m ORDER BY m.i`,
			want: "a=int:20 b=int:10\na=int:40 b=int:30",
		},
		{
			name: "lateral_alias_still_works",
			src:  `SELECT 1 AS k, k + 5 AS y FROM main m ORDER BY m.i LIMIT 1`,
			want: "k=int:1 y=int:6",
		},
		{
			name: "unaliased_lateral_alias_ref",
			src:  `SELECT 1 AS k, k FROM main m ORDER BY m.i LIMIT 1`,
			want: "k=int:1 k_2=int:1",
		},
		{
			name: "unaliased_lateral_alias_expr_name",
			src:  `SELECT 1 AS k, k + 1 FROM main m ORDER BY m.i LIMIT 1`,
			want: "k=int:1 k + 1=int:2",
		},
		{
			name: "open_star_alias_order_by_qualified",
			src:  `SELECT 1 AS k, m.k AS orig_k, * FROM main m ORDER BY m.k, m.i LIMIT 1`,
			want: "_time=timestamp:2026-01-01 00:00:01 +0000 UTC a=int:30 b=int:40 i=int:2 k=int:1 orig_k=int:1",
		},
		{
			name: "greatest_widens_int_to_float_before_div",
			src:  `SELECT greatest(1, 0.0) / 2 AS g, least(1, 2.0) / 2 AS l FROM main m ORDER BY m.i LIMIT 1`,
			want: "g=float:0.5 l=float:0.5",
		},
		{
			name: "group_by_pos_order_by_qualified",
			src:  `SELECT m.k AS x, count(*) AS c FROM main m GROUP BY 1 ORDER BY m.k`,
			want: "c=int:1 x=int:1\nc=int:1 x=int:2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runSQLBoth(t, db, tc.src)
			if got != tc.want {
				t.Fatalf("got:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
}

func TestSQLUsingAndNaturalJoin(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	create := func(name string, docs []string) {
		t.Helper()
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"_time"}}); err != nil {
			t.Fatal(err)
		}
		if rejected, err := appendTo(db, name, []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
			t.Fatalf("append %s: %d rejected, %v", name, rejected, err)
		}
	}

	create("main", []string{
		`{"_time":"2026-01-01T00:00:00Z","k":9}`,
	})
	create("left_t", []string{
		`{"_time":"2026-01-01T00:00:00Z","k":1,"a":"la"}`,
		`{"_time":"2026-01-01T00:00:01Z","k":2,"a":"lb"}`,
	})
	create("right_t", []string{
		`{"_time":"2026-01-01T00:00:00Z","k":2,"b":"rb"}`,
		`{"_time":"2026-01-01T00:00:01Z","k":3,"b":"rc"}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		src  string
		want string
	}{
		{
			name: "using_unqualified_key",
			src:  `SELECT k FROM (SELECT k FROM main) l JOIN (SELECT k FROM main) r USING (k)`,
			want: "k=int:9",
		},
		{
			name: "natural_unqualified_key",
			src:  `SELECT k FROM (SELECT k FROM main) l NATURAL JOIN (SELECT k FROM main) r`,
			want: "k=int:9",
		},
		{
			name: "using_select_star_no_duplicates",
			src:  `SELECT * FROM (SELECT k FROM main) l JOIN (SELECT k FROM main) r USING (k)`,
			want: "k=int:9",
		},
		{
			name: "natural_select_star_no_duplicates",
			src:  `SELECT * FROM (SELECT k, a FROM left_t) l NATURAL JOIN (SELECT k, b FROM right_t) r`,
			want: "a=string:lb b=string:rb k=int:2",
		},
		{
			name: "full_outer_using_coalesces_key",
			src:  `SELECT k, l.k AS lk, r.k AS rk, a, b FROM (SELECT k, a FROM left_t) l FULL OUTER JOIN (SELECT k, b FROM right_t) r USING (k) ORDER BY k`,
			want: "a=string:la k=int:1 lk=int:1\na=string:lb b=string:rb k=int:2 lk=int:2 rk=int:2\nb=string:rc k=int:3 rk=int:3",
		},
		{
			name: "natural_disjoint_inner_cross",
			src:  `SELECT x, y FROM (SELECT k AS x FROM main) l NATURAL JOIN (SELECT k AS y FROM main) r`,
			want: "x=int:9 y=int:9",
		},
		{
			name: "natural_disjoint_left_empty_right",
			src:  `SELECT x, y FROM (SELECT k AS x FROM main) l NATURAL LEFT JOIN (SELECT k AS y FROM main WHERE k = 0) r`,
			want: "x=int:9",
		},
		{
			name: "group_by_on_full_using_join",
			src:  `SELECT k, count(*) AS c FROM (SELECT k FROM left_t) l FULL OUTER JOIN (SELECT k FROM right_t) r USING (k) GROUP BY k ORDER BY k`,
			want: "c=int:1 k=int:1\nc=int:1 k=int:2\nc=int:1 k=int:3",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := runSQLBoth(t, db, tc.src)
			if got != tc.want {
				t.Fatalf("got:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
}
