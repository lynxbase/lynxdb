package columnar

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestPruneFDGroupKeysDifferential(t *testing.T) {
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

	create("empty", nil)
	create("events", []string{
		`{"_time":"2026-01-01T00:00:00Z","entity_id":100001,"a":10,"b":2,"host":"Web-01"}`,
		`{"_time":"2026-01-01T00:00:01Z","entity_id":100001,"a":10,"b":2,"host":"Web-01"}`,
		`{"_time":"2026-01-01T00:00:02Z","entity_id":100001,"a":10,"b":3,"host":"WEB-02"}`,
		`{"_time":"2026-01-01T00:00:03Z","entity_id":200002,"a":-5,"b":7,"host":"db-01"}`,
		`{"_time":"2026-01-01T00:00:04Z","entity_id":200002,"a":-5,"b":7,"host":"db-01"}`,
		`{"_time":"2026-01-01T00:00:05Z","entity_id":0,"a":0,"b":0,"host":""}`,
		`{"_time":"2026-01-01T00:00:06Z","entity_id":null,"a":null,"b":1,"host":null}`,
		`{"_time":"2026-01-01T00:00:07Z","a":10,"b":2}`,
		`{"_time":"2026-01-01T00:00:08Z","entity_id":-42,"a":3,"b":4,"host":"App-09"}`,
	})
	create("mixed", []string{
		`{"_time":"2026-01-01T00:00:00Z","entity_id":100}`,
		`{"_time":"2026-01-01T00:00:01Z","entity_id":100}`,
		`{"_time":"2026-01-01T00:00:02Z","entity_id":"abc"}`,
		`{"_time":"2026-01-01T00:00:03Z","entity_id":"200"}`,
		`{"_time":"2026-01-01T00:00:04Z","entity_id":null}`,
		`{"_time":"2026-01-01T00:00:05Z"}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		src     string
		dialect query.Dialect
	}{
		{
			name:    "sql_fd_offsets",
			src:     `SELECT entity_id, entity_id - 1, entity_id - 2, entity_id - 3, COUNT(*) AS c FROM events GROUP BY entity_id, entity_id - 1, entity_id - 2, entity_id - 3 ORDER BY c DESC, entity_id ASC LIMIT 10`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_fd_offsets",
			src:     `source=events | eval x1 = entity_id - 1, x2 = entity_id - 2, x3 = entity_id - 3 | stats count() as c by entity_id, x1, x2, x3 | sort - c, entity_id | head 10 | fields entity_id, x1, x2, x3, c`,
			dialect: query.DialectPPL,
		},
		{
			name:    "sql_fd_empty_table",
			src:     `SELECT entity_id, entity_id - 1, entity_id - 2, entity_id - 3, COUNT(*) AS c FROM empty GROUP BY entity_id, entity_id - 1, entity_id - 2, entity_id - 3 ORDER BY c DESC LIMIT 10`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_fd_empty_table",
			src:     `source=empty | eval x1 = entity_id - 1, x2 = entity_id - 2, x3 = entity_id - 3 | stats count() as c by entity_id, x1, x2, x3 | sort - c | head 10 | fields entity_id, x1, x2, x3, c`,
			dialect: query.DialectPPL,
		},
		{
			name:    "sql_reversed_group_key_order",
			src:     `SELECT entity_id - 1 AS id1, entity_id, COUNT(*) AS c FROM events GROUP BY entity_id - 1, entity_id ORDER BY c DESC, entity_id ASC`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_chained_eval_reversed_group_order",
			src:     `source=events | eval x1 = entity_id - 1, x2 = x1 - 1, x3 = x2 - 1 | stats count() as c by x3, x2, x1, entity_id | sort - c, entity_id`,
			dialect: query.DialectPPL,
		},
		{
			name:    "sql_multi_col_fd_and_having_and_order_on_pruned_key",
			src:     `SELECT a, b, a + b AS ab, COUNT(*) AS c FROM events GROUP BY a, b, a + b HAVING a + b > 0 ORDER BY ab DESC, a ASC`,
			dialect: query.DialectSQL,
		},
		{
			name:    "sql_string_deterministic_fd",
			src:     `SELECT host, LOWER(host) AS lh, LENGTH(host) AS hl, COUNT(*) AS c FROM events GROUP BY host, LOWER(host), LENGTH(host) ORDER BY c DESC, host ASC`,
			dialect: query.DialectSQL,
		},
		{
			name:    "sql_wildcard_char_in_unaliased_group_name",
			src:     `SELECT entity_id, entity_id * 2, COUNT(*) AS c FROM events GROUP BY entity_id, entity_id * 2 ORDER BY c DESC, entity_id ASC`,
			dialect: query.DialectSQL,
		},
		{
			name:    "sql_mixed_dynamic_types_and_nulls",
			src:     `SELECT entity_id, entity_id - 1, COUNT(*) AS c FROM mixed GROUP BY entity_id, entity_id - 1 ORDER BY c DESC, entity_id ASC`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_mixed_dynamic_types_and_nulls",
			src:     `source=mixed | eval x1 = entity_id - 1 | stats count() as c by entity_id, x1 | sort - c, entity_id`,
			dialect: query.DialectPPL,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			if !slices.ContainsFunc(compiled.Applied, func(a opt.Applied) bool { return a.Rule == "prune-fd-group-keys" }) {
				t.Fatalf("expected prune-fd-group-keys to fire; applied=%v", compiled.Applied)
			}

			optCol, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("optimized columnar run: %v", err)
			}
			if !optCol.Columnar {
				t.Fatalf("expected Columnar=true for optimized plan")
			}

			optRow, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1, rows: true})
			if err != nil {
				t.Fatalf("optimized row run: %v", err)
			}

			baseCol, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("logical columnar run: %v", err)
			}

			gotCol := strings.Join(shownRows(optCol.Maps()), "\n")
			gotRow := strings.Join(shownRows(optRow.Maps()), "\n")
			wantBase := strings.Join(shownRows(baseCol.Maps()), "\n")

			if gotCol != wantBase {
				t.Fatalf("optimized columnar != unoptimized logical:\ngot:\n%s\nwant:\n%s", gotCol, wantBase)
			}
			if gotRow != wantBase {
				t.Fatalf("optimized row != unoptimized logical:\ngot:\n%s\nwant:\n%s", gotRow, wantBase)
			}
			if !slices.Equal(optCol.Columns, baseCol.Columns) {
				t.Fatalf("columns mismatch: got %v, want %v", optCol.Columns, baseCol.Columns)
			}
		})
	}
}
