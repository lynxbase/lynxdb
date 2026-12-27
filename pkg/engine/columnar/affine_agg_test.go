package columnar

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func snapshotAppliedForTest(ctx context.Context, tables Tables, root ir.Node) []opt.Applied {
	r := &run{
		ctx:    ctx,
		acct:   mem.NewAccount(nil, "test"),
		tables: tables,
		opts:   Options{Now: testNow},
	}
	defer r.release()
	_, applied := r.optimizeWithSnapshots(root)
	return applied
}

func exactRowsString(rows []map[string]event.Value) string {
	lines := make([]string, len(rows))
	for i, row := range rows {
		keys := slices.Sorted(maps.Keys(row))
		parts := make([]string, len(keys))
		for j, k := range keys {
			v := row[k]
			switch v.Type() {
			case event.FieldTypeNull:
				parts[j] = k + "=null"
			case event.FieldTypeBool:
				parts[j] = fmt.Sprintf("%s=bool:%v", k, v.AsBool())
			case event.FieldTypeInt:
				parts[j] = fmt.Sprintf("%s=int:%d", k, v.AsInt())
			case event.FieldTypeFloat:
				f := v.AsFloat()
				s := strconv.FormatFloat(f, 'g', -1, 64)
				if f == 0 && math.Signbit(f) {
					s = "-0"
				}
				parts[j] = fmt.Sprintf("%s=float:%s", k, s)
			case event.FieldTypeString:
				parts[j] = fmt.Sprintf("%s=string:%s", k, v.AsString())
			default:
				parts[j] = fmt.Sprintf("%s=%s:%v", k, v.Type(), v.Interface())
			}
		}
		lines[i] = strings.Join(parts, " ")
	}
	return strings.Join(lines, "\n")
}

func TestFoldAffineAggregatesDifferential(t *testing.T) {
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
	create("allnull", []string{
		`{"_time":"2026-01-01T00:00:00Z","g":"a","x":null}`,
		`{"_time":"2026-01-01T00:00:01Z","g":"a"}`,
		`{"_time":"2026-01-01T00:00:02Z","g":"b","x":null}`,
	})
	create("ints", []string{
		`{"_time":"2026-01-01T00:00:00Z","g":"a","metric":1920,"flag":1}`,
		`{"_time":"2026-01-01T00:00:01Z","g":"a","metric":1366,"flag":0}`,
		`{"_time":"2026-01-01T00:00:02Z","g":"a","metric":null,"flag":1}`,
		`{"_time":"2026-01-01T00:00:03Z","g":"b","metric":-10,"flag":1}`,
		`{"_time":"2026-01-01T00:00:04Z","g":"b","metric":0,"flag":0}`,
		`{"_time":"2026-01-01T00:00:05Z","g":"c","metric":null,"flag":1}`,
		`{"_time":"2026-01-01T00:00:06Z","g":"c","flag":0}`,
	})
	create("mixed", []string{
		`{"_time":"2026-01-01T00:00:00Z","g":"a","v":10}`,
		`{"_time":"2026-01-01T00:00:01Z","g":"a","v":"20"}`,
		`{"_time":"2026-01-01T00:00:02Z","g":"a","v":"abc"}`,
		`{"_time":"2026-01-01T00:00:03Z","g":"a","v":true}`,
		`{"_time":"2026-01-01T00:00:04Z","g":"a","v":null}`,
		`{"_time":"2026-01-01T00:00:05Z","g":"b","v":"notanumber"}`,
		`{"_time":"2026-01-01T00:00:06Z","g":"b","v":false}`,
		`{"_time":"2026-01-01T00:00:07Z","g":"c","v":1.5}`,
		`{"_time":"2026-01-01T00:00:08Z","g":"c","v":"2.5"}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	// Build 90-term affine sum queries for SQL and PPL.
	var sqlAffineTerms, pplAffineTerms, pplEvalAssigns, pplEvalSums []string
	sqlAffineTerms = append(sqlAffineTerms, "SUM(metric)")
	pplAffineTerms = append(pplAffineTerms, "sum(metric) as s0")
	pplEvalSums = append(pplEvalSums, "sum(metric) as s0")
	for k := 1; k < 90; k++ {
		sqlAffineTerms = append(sqlAffineTerms, fmt.Sprintf("SUM(metric + %d)", k))
		pplAffineTerms = append(pplAffineTerms, fmt.Sprintf("sum(metric + %d) as s%d", k, k))
		pplEvalAssigns = append(pplEvalAssigns, fmt.Sprintf("w%d = metric + %d", k, k))
		pplEvalSums = append(pplEvalSums, fmt.Sprintf("sum(w%d) as s%d", k, k))
	}
	sqlAffine90 := "SELECT " + strings.Join(sqlAffineTerms, ", ") + " FROM ints"
	pplAffine90 := "source=ints | stats " + strings.Join(pplAffineTerms, ", ")
	pplEvalAffine90 := "source=ints | eval " + strings.Join(pplEvalAssigns, ", ") + " | stats " + strings.Join(pplEvalSums, ", ")

	cases := []struct {
		name         string
		src          string
		dialect      query.Dialect
		wantFold     bool
		wantColumnar bool
	}{
		{"sql_affine_90", sqlAffine90, query.DialectSQL, true, true},
		{"ppl_affine_90", pplAffine90, query.DialectPPL, true, true},
		{"ppl_eval_affine_90", pplEvalAffine90, query.DialectPPL, true, true},
		{"sql_empty_ungrouped", `SELECT SUM(metric), SUM(metric + 1), SUM(metric - 5), SUM(metric * 2), AVG(metric + 3) FROM empty`, query.DialectSQL, true, true},
		{"ppl_empty_ungrouped", `source=empty | stats sum(metric) as s0, sum(metric + 1) as s1, sum(metric - 5) as s2, avg(metric + 3) as a1`, query.DialectPPL, true, true},
		{"sql_empty_grouped", `SELECT g, SUM(metric + 1), AVG(metric - 2) FROM empty GROUP BY g ORDER BY g`, query.DialectSQL, true, true},
		{"ppl_empty_grouped", `source=empty | stats sum(metric + 1) as s1, avg(metric - 2) as a1 by g | sort g`, query.DialectPPL, true, true},
		{"sql_allnull_ungrouped", `SELECT SUM(x), SUM(x + 1), SUM(1 - x), SUM(x * 3), SUM(-x), AVG(x + 2) FROM allnull`, query.DialectSQL, true, true},
		{"ppl_allnull_ungrouped", `source=allnull | stats sum(x) as s0, sum(x + 1) as s1, sum(1 - x) as s2, sum(x * 3) as s3, avg(x + 2) as a1`, query.DialectPPL, true, true},
		{"sql_allnull_grouped", `SELECT g, SUM(x + 1) AS s1, AVG(x - 1) AS a1 FROM allnull GROUP BY g ORDER BY g`, query.DialectSQL, true, true},
		{"sql_grouped_mixed_nulls_and_negatives", `SELECT g, SUM(metric) AS s0, SUM(metric + 1) AS s1, SUM(10 + metric) AS s2, SUM(metric - 7) AS s3, SUM(100 - metric) AS s4, SUM(metric * -3) AS s5, SUM(-metric) AS s6, SUM(metric + 1.5) AS sf1, SUM(metric + 0.0) AS sf0, SUM(metric + 0) AS si0, AVG(metric + 2) AS a1, AVG(10 - metric) AS a2, AVG(metric * 2.5) AS a3 FROM ints GROUP BY g ORDER BY g`, query.DialectSQL, true, true},
		{"ppl_grouped_mixed_nulls_and_negatives", `source=ints | stats sum(metric) as s0, sum(metric + 1) as s1, sum(10 + metric) as s2, sum(metric - 7) as s3, sum(100 - metric) as s4, sum(metric * -3) as s5, sum(metric + 1.5) as sf1, avg(metric + 2) as a1, avg(metric * 2.5) as a3 by g | sort g`, query.DialectPPL, true, true},
		{"sql_filtered_aggregates", `SELECT g, SUM(metric + 1) FILTER (WHERE flag = 1) AS sf1, SUM(metric + 2) FILTER (WHERE flag = 1) AS sf2, SUM(metric + 3) FILTER (WHERE flag = 0) AS sf3 FROM ints GROUP BY g ORDER BY g`, query.DialectSQL, true, true},
		{"sql_having_order_limit", `SELECT g, SUM(metric + 5) AS s FROM ints GROUP BY g HAVING SUM(metric + 5) > 0 ORDER BY s DESC LIMIT 2`, query.DialectSQL, true, true},
		{"sql_mixed_dynamic_types_ungrouped", `SELECT SUM(v) AS s0, SUM(v + 1) AS s1, SUM(v - 2) AS s2, SUM(5 - v) AS s3, SUM(v * 3) AS s4, AVG(v + 4) AS a1 FROM mixed`, query.DialectSQL, false, true},
		{"sql_mixed_dynamic_types_grouped", `SELECT g, SUM(v) AS s0, SUM(v + 1) AS s1, SUM(v - 2) AS s2, SUM(v * 3) AS s4, AVG(v + 4) AS a1 FROM mixed GROUP BY g ORDER BY g`, query.DialectSQL, false, true},
		{"ppl_mixed_dynamic_types_grouped", `source=mixed | stats sum(v) as s0, sum(v + 1) as s1, sum(v - 2) as s2, sum(v * 3) as s4, avg(v + 4) as a1 by g | sort g`, query.DialectPPL, false, true},
		{"sql_star_in_name_interleaved_order", `SELECT SUM(metric * 2), COUNT(*), SUM(metric + 1) FROM ints`, query.DialectSQL, true, true},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			applied := snapshotAppliedForTest(ctx, db, compiled.Plan.Root)
			gotFold := slices.ContainsFunc(applied, func(a opt.Applied) bool { return a.Rule == "fold-affine-aggregates" })
			if gotFold != tc.wantFold {
				t.Fatalf("fold-affine-aggregates fired=%v, want %v; applied=%v", gotFold, tc.wantFold, applied)
			}

			optCol, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 2})
			if err != nil {
				t.Fatalf("optimized columnar run: %v", err)
			}
			if tc.wantColumnar && !optCol.Columnar {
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

func TestFoldAffineAggregatesExactness(t *testing.T) {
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

	// Exact reproduction of issue #536 plus boundary int64, 2^53, and float edge cases.
	create("repro536", []string{
		`{"_time":"2026-01-01T00:00:00Z","x":9223372036854775807,"g":"overflow"}`,
		`{"_time":"2026-01-01T00:00:01Z","x":-9223372036854775807,"g":"overflow"}`,
		`{"_time":"2026-01-01T00:00:02Z","x":10000000000000000.0,"g":"float"}`,
		`{"_time":"2026-01-01T00:00:03Z","x":-10000000000000000.0,"g":"float"}`,
	})
	create("int_edges", []string{
		`{"_time":"2026-01-01T00:00:00Z","g":"p53","x":9007199254740993}`,
		`{"_time":"2026-01-01T00:00:01Z","g":"big_sum","x":4611686018427387904}`,
		`{"_time":"2026-01-01T00:00:02Z","g":"big_sum","x":4611686018427387904}`,
		`{"_time":"2026-01-01T00:00:03Z","g":"min_int","x":-9223372036854775808}`,
	})
	create("small_avg", []string{
		`{"_time":"2026-01-01T00:00:00Z","g":"r","x":-20}`,
		`{"_time":"2026-01-01T00:00:01Z","g":"r","x":-20}`,
		`{"_time":"2026-01-01T00:00:02Z","g":"r","x":-10}`,
		`{"_time":"2026-01-01T00:00:03Z","g":"z","x":-5}`,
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
			name:    "sql_issue_536",
			src:     `SELECT g, SUM(x + 1) AS s, AVG(x + 1) AS a FROM repro536 GROUP BY g ORDER BY g`,
			dialect: query.DialectSQL,
			want:    "a=float:0 g=string:float s=float:0\na=float:-9.223372036854776e+18 g=string:overflow s=float:-1.8446744073709552e+19",
		},
		{
			name:    "ppl_issue_536",
			src:     `source=repro536 | stats sum(x + 1) as s, avg(x + 1) as a by g | sort g`,
			dialect: query.DialectPPL,
			want:    "a=float:0 g=string:float s=float:0\na=float:-9.223372036854776e+18 g=string:overflow s=float:-1.8446744073709552e+19",
		},
		{
			name:    "sql_int_edges",
			src:     `SELECT g, SUM(x + 1) AS s1, SUM(x - 1) AS s2, SUM(1 - x) AS s3, SUM(x * 2) AS s4, SUM(-x) AS s5, AVG(x + 1) AS a1 FROM int_edges GROUP BY g ORDER BY g`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_int_edges",
			src:     `source=int_edges | stats sum(x + 1) as s1, sum(x - 1) as s2, sum(1 - x) as s3, sum(x * 2) as s4, sum(-x) as s5, avg(x + 1) as a1 by g | sort g`,
			dialect: query.DialectPPL,
		},
		{
			name:    "sql_small_avg_no_double_rounding_or_neg_zero",
			src:     `SELECT g, AVG(x + 1) AS a1, AVG(x * 5) AS a2, AVG(x * 0) AS a0, AVG(-x) AS an FROM small_avg GROUP BY g ORDER BY g`,
			dialect: query.DialectSQL,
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
