package columnar

import (
	"context"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestSumAvgInt64OverflowPPL(t *testing.T) {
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

	create("pure", []string{
		`{"_time":"2026-01-01T00:00:00Z","u":5000000000000000000,"v":-5000000000000000000}`,
		`{"_time":"2026-01-01T00:00:01Z","u":5000000000000000000,"v":-5000000000000000000}`,
		`{"_time":"2026-01-01T00:00:02Z","u":5000000000000000000,"v":-5000000000000000000}`,
	})
	create("mix", []string{
		`{"_time":"2026-01-01T00:00:00Z","u":5000000000000000000}`,
		`{"_time":"2026-01-01T00:00:01Z","u":5000000000000000000}`,
		`{"_time":"2026-01-01T00:00:02Z","u":0.5}`,
	})
	create("chart_ovf", []string{
		`{"_time":"2026-01-01T00:00:00Z","g":"a","k":"s1","u":5000000000000000000}`,
		`{"_time":"2026-01-01T00:00:01Z","g":"b","k":"s1","u":5000000000000000000}`,
		`{"_time":"2026-01-01T00:00:02Z","g":"a","k":"s2","u":100}`,
	})
	create("scalar_ovf", []string{
		`{"_time":"2026-01-01T00:00:00Z","a":5000000000000000000,"b":5000000000000000000,"c":5000000000000000000,"d":-5000000000000000000}`,
	})
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	run := func(ppl string) []map[string]event.Value {
		t.Helper()
		compiled, err := query.Compile(ppl)
		if err != nil {
			t.Fatalf("compile %s: %v", ppl, err)
		}
		if diff := agree(db, ppl); diff != "" {
			t.Fatalf("columnar/row mismatch for %s:\n%s", ppl, diff)
		}
		res, err := Run(context.Background(), compiled.Plan, db, Options{Now: testNow, Workers: 4})
		if err != nil {
			t.Fatalf("%s: %v", ppl, err)
		}

		return res.Maps()
	}

	t.Run("stats_pure_int64", func(t *testing.T) {
		rows := run(`source=pure | stats sum(u) as s, avg(u) as a, avg(cast(u as double)) as a_dbl, sum(v) as sn, avg(v) as an`)
		if len(rows) != 1 {
			t.Fatalf("rows=%d, want 1", len(rows))
		}
		r := rows[0]
		if r["s"].Type() != event.FieldTypeFloat || r["s"].AsFloat() != 1.5e19 {
			t.Fatalf("s=%v (%v), want float 1.5e19", r["s"], r["s"].Type())
		}
		if r["a"].Type() != event.FieldTypeFloat || r["a"].AsFloat() != 5e18 {
			t.Fatalf("a=%v (%v), want float 5e18", r["a"], r["a"].Type())
		}
		if r["a"].AsFloat() != r["a_dbl"].AsFloat() {
			t.Fatalf("a=%v != a_dbl=%v", r["a"], r["a_dbl"])
		}
		if r["sn"].Type() != event.FieldTypeFloat || r["sn"].AsFloat() != -1.5e19 {
			t.Fatalf("sn=%v (%v), want float -1.5e19", r["sn"], r["sn"].Type())
		}
		if r["an"].Type() != event.FieldTypeFloat || r["an"].AsFloat() != -5e18 {
			t.Fatalf("an=%v (%v), want float -5e18", r["an"], r["an"].Type())
		}
	})

	t.Run("eventstats_pure_int64", func(t *testing.T) {
		rows := run(`source=pure | sort _time | eventstats sum(u) as es, avg(u) as ea | fields u, es, ea`)
		if len(rows) != 3 {
			t.Fatalf("rows=%d, want 3", len(rows))
		}
		for i, r := range rows {
			if r["es"].Type() != event.FieldTypeFloat || r["es"].AsFloat() != 1.5e19 {
				t.Fatalf("row %d es=%v (%v), want float 1.5e19", i, r["es"], r["es"].Type())
			}
			if r["ea"].Type() != event.FieldTypeFloat || r["ea"].AsFloat() != 5e18 {
				t.Fatalf("row %d ea=%v (%v), want float 5e18", i, r["ea"], r["ea"].Type())
			}
		}
	})

	t.Run("eventstats_above_stats_op_total", func(t *testing.T) {
		rows := run(`source=chart_ovf | stats sum(u) as s by g, k | eventstats sum(s) as tot | sort g, k`)
		if len(rows) != 3 {
			t.Fatalf("rows=%d, want 3", len(rows))
		}
		for i, r := range rows {
			if r["tot"].Type() != event.FieldTypeFloat || r["tot"].AsFloat() != 1e19 {
				t.Fatalf("row %d tot=%v (%v), want float 1e19", i, r["tot"], r["tot"].Type())
			}
		}
	})

	t.Run("streamstats_pure_int64", func(t *testing.T) {
		rows := run(`source=pure | sort _time | streamstats sum(u) as ss, avg(u) as sa | fields u, ss, sa`)
		if len(rows) != 3 {
			t.Fatalf("rows=%d, want 3", len(rows))
		}
		// Row 0 fits in int64; rows 1 and 2 promote to float64.
		if rows[0]["ss"].Type() != event.FieldTypeInt || rows[0]["ss"].AsInt() != 5_000_000_000_000_000_000 {
			t.Fatalf("row 0 ss=%v (%v), want int 5e18", rows[0]["ss"], rows[0]["ss"].Type())
		}
		if rows[1]["ss"].Type() != event.FieldTypeFloat || rows[1]["ss"].AsFloat() != 1e19 {
			t.Fatalf("row 1 ss=%v (%v), want float 1e19", rows[1]["ss"], rows[1]["ss"].Type())
		}
		if rows[2]["ss"].Type() != event.FieldTypeFloat || rows[2]["ss"].AsFloat() != 1.5e19 {
			t.Fatalf("row 2 ss=%v (%v), want float 1.5e19", rows[2]["ss"], rows[2]["ss"].Type())
		}
		for i, r := range rows {
			if r["sa"].Type() != event.FieldTypeFloat || r["sa"].AsFloat() != 5e18 {
				t.Fatalf("row %d sa=%v (%v), want float 5e18", i, r["sa"], r["sa"].Type())
			}
		}

		// Windowed streamstats also avoids overflow.
		wrows := run(`source=pure | sort _time | streamstats window=2 sum(u) as ws, avg(u) as wa | fields ws, wa`)
		if len(wrows) != 3 {
			t.Fatalf("wrows=%d, want 3", len(wrows))
		}
		if wrows[0]["ws"].Type() != event.FieldTypeInt || wrows[0]["ws"].AsInt() != 5_000_000_000_000_000_000 {
			t.Fatalf("wrow 0 ws=%v (%v), want int 5e18", wrows[0]["ws"], wrows[0]["ws"].Type())
		}
		for i := 1; i < 3; i++ {
			if wrows[i]["ws"].Type() != event.FieldTypeFloat || wrows[i]["ws"].AsFloat() != 1e19 {
				t.Fatalf("wrow %d ws=%v (%v), want float 1e19", i, wrows[i]["ws"], wrows[i]["ws"].Type())
			}
			if wrows[i]["wa"].Type() != event.FieldTypeFloat || wrows[i]["wa"].AsFloat() != 5e18 {
				t.Fatalf("wrow %d wa=%v (%v), want float 5e18", i, wrows[i]["wa"], wrows[i]["wa"].Type())
			}
		}
	})

	t.Run("mixed_int_float", func(t *testing.T) {
		rows := run(`source=mix | stats sum(u) as s, avg(u) as a`)
		if len(rows) != 1 {
			t.Fatalf("rows=%d, want 1", len(rows))
		}
		if rows[0]["s"].Type() != event.FieldTypeFloat || rows[0]["s"].AsFloat() != 1e19 {
			t.Fatalf("s=%v (%v), want float 1e19", rows[0]["s"], rows[0]["s"].Type())
		}
		wantA := 1e19 / 3.0
		if rows[0]["a"].Type() != event.FieldTypeFloat || rows[0]["a"].AsFloat() != wantA {
			t.Fatalf("a=%v (%v), want float %g", rows[0]["a"], rows[0]["a"].Type(), wantA)
		}
	})

	t.Run("chart_series_rank", func(t *testing.T) {
		// Agree compares columnar ChartSeries against row-pipeline ChartSeriesIterator.
		ppl := `source=chart_ovf | chart limit=1 sum(u) by g, k`
		rows := run(ppl)
		if len(rows) != 3 {
			t.Fatalf("rows=%d, want 3: %v", len(rows), rows)
		}
		// Also verify agreement with the legacy two-pass subquery chart plan.
		compiled, err := query.Compile(ppl)
		if err != nil {
			t.Fatal(err)
		}
		oldRes, err := Run(context.Background(), expandChartToOldPlan(compiled.Plan), db, Options{Now: testNow, Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		if got, want := strings.Join(shownRows(rows), "\n"), strings.Join(shownRows(oldRes.Maps()), "\n"); got != want {
			t.Fatalf("chart_series mismatch vs subquery plan:\ngot:\n%s\nwant:\n%s", got, want)
		}
		want := []struct {
			g, k string
			val  int64
		}{
			{"a", "OTHER", 100},
			{"a", "s1", 5_000_000_000_000_000_000},
			{"b", "s1", 5_000_000_000_000_000_000},
		}
		for i, w := range want {
			r := rows[i]
			if r["g"].AsString() != w.g || r["k"].AsString() != w.k || r["sum(u)"].Type() != event.FieldTypeInt || r["sum(u)"].AsInt() != w.val {
				t.Fatalf("row %d = %v, want (%s, %s, int:%d)", i, r, w.g, w.k, w.val)
			}
		}
	})

	t.Run("scalar_sum_and_avg", func(t *testing.T) {
		rows := run(`source=scalar_ovf | eval s3 = sum(a, b, c), sc = sum(a, b, d), sm = sum(a, b, 0.5), a3 = avg(a, b, c), ac = avg(a, b, d) | fields s3, sc, sm, a3, ac`)
		if len(rows) != 1 {
			t.Fatalf("rows=%d, want 1", len(rows))
		}
		r := rows[0]
		if r["s3"].Type() != event.FieldTypeFloat || r["s3"].AsFloat() != 1.5e19 {
			t.Fatalf("s3=%v (%v), want float 1.5e19", r["s3"], r["s3"].Type())
		}
		if r["sc"].Type() != event.FieldTypeInt || r["sc"].AsInt() != 5_000_000_000_000_000_000 {
			t.Fatalf("sc=%v (%v), want int 5e18", r["sc"], r["sc"].Type())
		}
		if r["sm"].Type() != event.FieldTypeFloat || r["sm"].AsFloat() != 1e19 {
			t.Fatalf("sm=%v (%v), want float 1e19", r["sm"], r["sm"].Type())
		}
		if r["a3"].Type() != event.FieldTypeFloat || r["a3"].AsFloat() != 5e18 {
			t.Fatalf("a3=%v (%v), want float 5e18", r["a3"], r["a3"].Type())
		}
		wantAC := float64(5_000_000_000_000_000_000) / 3.0
		if r["ac"].Type() != event.FieldTypeFloat || r["ac"].AsFloat() != wantAC {
			t.Fatalf("ac=%v (%v), want float %g", r["ac"], r["ac"].Type(), wantAC)
		}
	})

	t.Run("values_two_stage_and_having_topn", func(t *testing.T) {
		// Exercises two-stage values() rewrite (inTwo), post-agg having, and top-N sort over mixed int/float sums.
		rows := run(`source=chart_ovf | stats values(g) as gs, sum(u) as s, avg(u) as a by k | where s > 50 | sort -s | head 2`)
		if len(rows) != 2 {
			t.Fatalf("rows=%d, want 2: %v", len(rows), rows)
		}
		if rows[0]["k"].AsString() != "s1" || rows[0]["s"].Type() != event.FieldTypeFloat || rows[0]["s"].AsFloat() != 1e19 || rows[0]["a"].AsFloat() != 5e18 {
			t.Fatalf("row 0 = %v, want s1 sum=1e19 avg=5e18", rows[0])
		}
		if rows[1]["k"].AsString() != "s2" || rows[1]["s"].Type() != event.FieldTypeInt || rows[1]["s"].AsInt() != 100 || rows[1]["a"].AsFloat() != 100 {
			t.Fatalf("row 1 = %v, want s2 sum=100 avg=100", rows[1])
		}
	})
}
