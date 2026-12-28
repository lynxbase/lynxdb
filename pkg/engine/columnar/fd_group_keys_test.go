package columnar

import (
	"context"
	"fmt"
	"math/rand/v2"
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
		`{"_time":"2026-01-01T00:00:03Z","entity_id":"200.0"}`,
		`{"_time":"2026-01-01T00:00:04Z","entity_id":null}`,
		`{"_time":"2026-01-01T00:00:05Z"}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		src       string
		dialect   query.Dialect
		wantPrune bool
	}{
		{
			name:      "sql_fd_offsets",
			src:       `SELECT entity_id, entity_id - 1, entity_id - 2, entity_id - 3, COUNT(*) AS c FROM events GROUP BY entity_id, entity_id - 1, entity_id - 2, entity_id - 3 ORDER BY c DESC, entity_id ASC LIMIT 10`,
			dialect:   query.DialectSQL,
			wantPrune: true,
		},
		{
			name:      "ppl_fd_offsets",
			src:       `source=events | eval x1 = entity_id - 1, x2 = entity_id - 2, x3 = entity_id - 3 | stats count() as c by entity_id, x1, x2, x3 | sort - c, entity_id | head 10 | fields entity_id, x1, x2, x3, c`,
			dialect:   query.DialectPPL,
			wantPrune: true,
		},
		{
			name:      "sql_fd_empty_table",
			src:       `SELECT entity_id, entity_id - 1, entity_id - 2, entity_id - 3, COUNT(*) AS c FROM empty GROUP BY entity_id, entity_id - 1, entity_id - 2, entity_id - 3 ORDER BY c DESC LIMIT 10`,
			dialect:   query.DialectSQL,
			wantPrune: true,
		},
		{
			name:      "ppl_fd_empty_table",
			src:       `source=empty | eval x1 = entity_id - 1, x2 = entity_id - 2, x3 = entity_id - 3 | stats count() as c by entity_id, x1, x2, x3 | sort - c | head 10 | fields entity_id, x1, x2, x3, c`,
			dialect:   query.DialectPPL,
			wantPrune: true,
		},
		{
			name:      "sql_reversed_group_key_order",
			src:       `SELECT entity_id - 1 AS id1, entity_id, COUNT(*) AS c FROM events GROUP BY entity_id - 1, entity_id ORDER BY c DESC, entity_id ASC`,
			dialect:   query.DialectSQL,
			wantPrune: true,
		},
		{
			name:      "ppl_chained_eval_reversed_group_order",
			src:       `source=events | eval x1 = entity_id - 1, x2 = x1 - 1, x3 = x2 - 1 | stats count() as c by x3, x2, x1, entity_id | sort - c, entity_id`,
			dialect:   query.DialectPPL,
			wantPrune: true,
		},
		{
			name:      "sql_multi_col_fd_and_having_and_order_on_pruned_key",
			src:       `SELECT a, b, a + b AS ab, COUNT(*) AS c FROM events GROUP BY a, b, a + b HAVING a + b > 0 ORDER BY ab DESC, a ASC`,
			dialect:   query.DialectSQL,
			wantPrune: true,
		},
		{
			name:      "sql_string_deterministic_fd",
			src:       `SELECT host, LOWER(host) AS lh, LENGTH(host) AS hl, COUNT(*) AS c FROM events GROUP BY host, LOWER(host), LENGTH(host) ORDER BY c DESC, host ASC`,
			dialect:   query.DialectSQL,
			wantPrune: true,
		},
		{
			name:      "sql_wildcard_char_in_unaliased_group_name",
			src:       `SELECT entity_id, entity_id * 2, COUNT(*) AS c FROM events GROUP BY entity_id, entity_id * 2 ORDER BY c DESC, entity_id ASC`,
			dialect:   query.DialectSQL,
			wantPrune: true,
		},
		{
			name:      "sql_mixed_dynamic_types_and_nulls",
			src:       `SELECT entity_id, entity_id - 1, COUNT(*) AS c FROM mixed GROUP BY entity_id, entity_id - 1 ORDER BY c DESC, entity_id ASC`,
			dialect:   query.DialectSQL,
			wantPrune: false,
		},
		{
			name:      "ppl_mixed_dynamic_types_and_nulls",
			src:       `source=mixed | eval x1 = entity_id - 1 | stats count() as c by entity_id, x1 | sort - c, entity_id`,
			dialect:   query.DialectPPL,
			wantPrune: false,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			applied := snapshotAppliedForTest(ctx, db, compiled.Plan.Root)
			gotPrune := slices.ContainsFunc(applied, func(a opt.Applied) bool { return a.Rule == "prune-fd-group-keys" })
			if gotPrune != tc.wantPrune {
				t.Fatalf("prune-fd-group-keys fired=%v, want %v; applied=%v", gotPrune, tc.wantPrune, applied)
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

			gotCol := exactRowsString(optCol.Maps())
			gotRow := exactRowsString(optRow.Maps())
			wantBase := exactRowsString(baseCol.Maps())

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

func TestPruneFDGroupKeysExactness(t *testing.T) {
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

	// Exact reproduction of issue #537 plus pure-float, mixed int/float string formatting, and numeric float text.
	create("repro537", []string{
		`{"_time":"2026-01-01T00:00:00Z","x":9007199254740992}`,
		`{"_time":"2026-01-01T00:00:01Z","x":9007199254740992.0}`,
	})
	create("pure_float53", []string{
		`{"_time":"2026-01-01T00:00:00Z","x":9007199254740992.0}`,
	})
	create("mixed_small_float", []string{
		`{"_time":"2026-01-01T00:00:00Z","x":5}`,
		`{"_time":"2026-01-01T00:00:01Z","x":5.0}`,
	})
	create("float_text", []string{
		`{"_time":"2026-01-01T00:00:00Z","x":"200.0"}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		src     string
		dialect query.Dialect
		want    string
	}{
		{
			name:    "sql_issue_537",
			src:     `SELECT x, x + 1 AS y, COUNT(*) AS n FROM repro537 GROUP BY x, x + 1 ORDER BY y`,
			dialect: query.DialectSQL,
			want:    "n=int:1 x=int:9007199254740992 y=int:9007199254740992\nn=int:1 x=int:9007199254740992 y=int:9007199254740993",
		},
		{
			name:    "ppl_issue_537",
			src:     `source=repro537 | eval y = x + 1 | stats count() as n by x, y | sort y`,
			dialect: query.DialectPPL,
			want:    "n=int:1 x=int:9007199254740992 y=int:9007199254740992\nn=int:1 x=int:9007199254740992 y=int:9007199254740993",
		},
		{
			name:    "sql_pure_float53_add_and_cmp",
			src:     `SELECT x, x + 1 AS y, x = 9007199254740993 AS eq, COUNT(*) AS n FROM pure_float53 GROUP BY x, x + 1, x = 9007199254740993`,
			dialect: query.DialectSQL,
			want:    "eq=bool:false n=int:1 x=int:9007199254740992 y=int:9007199254740992",
		},
		{
			name:    "sql_mixed_small_float_lower_length",
			src:     `SELECT x, LOWER(x) AS lx, LENGTH(x) AS lenx, COUNT(*) AS n FROM mixed_small_float GROUP BY x, LOWER(x), LENGTH(x) ORDER BY lenx`,
			dialect: query.DialectSQL,
			want:    "lenx=int:1 lx=string:5 n=int:1 x=int:5\nlenx=int:3 lx=string:5.0 n=int:1 x=int:5",
		},
		{
			name:    "sql_float_text_arith_key_canonicalization",
			src:     `SELECT x, x - 1 AS y, COUNT(*) AS n FROM float_text GROUP BY x, x - 1`,
			dialect: query.DialectSQL,
			want:    "n=int:1 x=string:200.0 y=int:199",
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			optCol, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("optimized columnar run: %v", err)
			}
			optRow, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1, rows: true})
			if err != nil {
				t.Fatalf("optimized row run: %v", err)
			}
			baseCol, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("logical columnar run: %v", err)
			}

			gotCol := exactRowsString(optCol.Maps())
			gotRow := exactRowsString(optRow.Maps())
			wantBase := exactRowsString(baseCol.Maps())

			if tc.want != "" && wantBase != tc.want {
				t.Fatalf("logical baseline unexpected:\ngot:\n%s\nwant:\n%s", wantBase, tc.want)
			}
			if gotCol != wantBase {
				t.Fatalf("optimized columnar != unoptimized logical:\ngot:\n%s\nwant:\n%s", gotCol, wantBase)
			}
			if gotRow != wantBase {
				t.Fatalf("optimized row != unoptimized logical:\ngot:\n%s\nwant:\n%s", gotRow, wantBase)
			}
		})
	}
}

func TestNumericRewritesRandomizedDifferential(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(536, 537))
	atomPool := []string{
		`0`, `-1`, `1`, `5`, `-20`, `-10`,
		`9007199254740991`, `9007199254740992`, `9007199254740993`,
		`-9007199254740992`, `-9007199254740993`,
		`4611686018427387904`, `-4611686018427387904`,
		`9223372036854775807`, `-9223372036854775807`, `-9223372036854775808`,
		`0.0`, `-0.0`, `5.0`, `1.5`, `-2.5`,
		`9007199254740992.0`, `-9007199254740992.0`,
		`10000000000000000.0`, `-10000000000000000.0`,
		`"200"`, `"200.0"`, `"9007199254740992.0"`, `"abc"`, `""`,
		`true`, `false`, `null`,
	}
	pureIntPool := []string{`-20`, `-10`, `-5`, `0`, `1`, `42`, `1920`, `65535`}

	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	for trial := range 16 {
		tbl := fmt.Sprintf("rnd_%d", trial)
		if _, _, err := db.Create(tbl, Settings{TimeFields: []string{"_time"}}); err != nil {
			t.Fatal(err)
		}
		pool := atomPool
		if trial%4 == 0 {
			pool = pureIntPool
		}
		nRows := 8 + rng.IntN(24)
		docs := make([]string, 0, nRows)
		for r := range nRows {
			g := []string{"a", "b", "c"}[rng.IntN(3)]
			if rng.IntN(10) == 0 {
				docs = append(docs, fmt.Sprintf(`{"_time":%d,"g":%q}`, 1700000000000000000+int64(r)*1000, g))
				continue
			}
			val := pool[rng.IntN(len(pool))]
			docs = append(docs, fmt.Sprintf(`{"_time":%d,"g":%q,"x":%s}`, 1700000000000000000+int64(r)*1000, g, val))
		}
		if rejected, err := appendTo(db, tbl, []byte(strings.Join(docs, "\n")+"\n")); err != nil || rejected != 0 {
			t.Fatalf("trial %d append: %d rejected, %v", trial, rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}

		queries := []struct {
			dialect query.Dialect
			src     string
		}{
			{query.DialectSQL, fmt.Sprintf(`SELECT g, SUM(x + 1) AS s1, SUM(x - 2) AS s2, SUM(x * 3) AS s3, AVG(x + 1) AS a1, AVG(x * 5) AS a2 FROM %s GROUP BY g ORDER BY g`, tbl)},
			{query.DialectPPL, fmt.Sprintf(`source=%s | stats sum(x + 1) as s1, sum(x - 2) as s2, sum(x * 3) as s3, avg(x + 1) as a1, avg(x * 5) as a2 by g | sort g`, tbl)},
			{query.DialectSQL, fmt.Sprintf(`SELECT x, x + 1 AS y1, x - 1 AS y2, COUNT(*) AS n FROM %s GROUP BY x, x + 1, x - 1 ORDER BY x ASC, y1 ASC, y2 ASC, n ASC`, tbl)},
			{query.DialectPPL, fmt.Sprintf(`source=%s | eval y1 = x + 1, y2 = x - 1 | stats count() as n by x, y1, y2 | sort x, y1, y2, n`, tbl)},
		}
		for qi, q := range queries {
			compiled, err := query.CompileWith(q.src, query.Options{Dialect: q.dialect})
			if err != nil {
				t.Fatalf("trial %d q %d compile: %v", trial, qi, err)
			}
			optCol, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("trial %d q %d optCol: %v", trial, qi, err)
			}
			baseCol, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("trial %d q %d baseCol: %v", trial, qi, err)
			}
			got := exactRowsString(optCol.Maps())
			want := exactRowsString(baseCol.Maps())
			if got != want {
				t.Fatalf("trial %d q %d (%s) mismatch:\ndocs:\n%s\ngot:\n%s\nwant:\n%s",
					trial, qi, q.src, strings.Join(docs, "\n"), got, want)
			}
		}
	}
}
