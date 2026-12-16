package columnar

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/physical"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// expandChartToOldPlan rewrites any ChartSeries node in plan into the legacy
// two-pass SubqueryIn + Cast + coalesce + Case plan for differential testing.
func expandChartToOldPlan(plan *ir.Plan) *ir.Plan {
	root := ir.Transform(plan.Root, func(n ir.Node) ir.Node {
		cs, ok := n.(*ir.ChartSeries)
		if !ok {
			return n
		}
		agg, ok := cs.Input.(*ir.Aggregate)
		if !ok {
			return n
		}
		var rowKeys []ir.NamedExpr
		var series ir.NamedExpr
		found := false
		for _, g := range agg.Groups {
			if g.Name == cs.Series {
				series = g
				found = true
				continue
			}
			rowKeys = append(rowKeys, g)
		}
		if !found {
			return n
		}
		var valueType ir.Type
		for _, a := range agg.Aggs {
			if a.Name == cs.Value {
				valueType = a.Agg.T
				break
			}
		}

		input := agg.Input
		var label ir.Expr = &ir.Cast{X: series.Expr, To: ir.String}
		if cs.UseNull {
			label = &ir.Call{
				Func: ir.MustFunc("coalesce"),
				Args: []ir.Expr{label, ir.StringLit(cs.NullStr)},
				T:    ir.String,
			}
		} else {
			input = &ir.Filter{
				Input: input,
				Cond: &ir.Unary{
					Op: ir.OpNot,
					X:  &ir.Call{Func: ir.MustFunc("is_null"), Args: []ir.Expr{series.Expr}, T: ir.Bool},
					T:  ir.Bool,
				},
			}
		}
		labeled := ir.Node(&ir.Compute{
			Input:   input,
			Assigns: []ir.Assign{{Name: cs.Series, Expr: label}},
		})
		seriesRef := &ir.FieldRef{Name: cs.Series, T: ir.String}
		groups := append(append([]ir.NamedExpr(nil), rowKeys...), ir.NamedExpr{Name: cs.Series, Expr: seriesRef})
		if cs.Limit > 0 {
			perRow := &ir.Aggregate{Input: labeled, Groups: groups, Aggs: agg.Aggs}
			total := &ir.Aggregate{
				Input:  perRow,
				Groups: []ir.NamedExpr{{Name: cs.Series, Expr: seriesRef}},
				Aggs: []ir.NamedAgg{{
					Name: "__rank",
					Agg: &ir.AggCall{
						Func: ir.MustFunc("sum"),
						Args: []ir.Expr{&ir.FieldRef{Name: cs.Value, T: valueType}},
						T:    ir.Any,
					},
				}},
			}
			ranked := &ir.TopN{
				Input: total,
				Count: cs.Limit,
				Keys: []ir.SortKey{
					{Expr: &ir.FieldRef{Name: "__rank", T: ir.Any}, Desc: !cs.Bottom},
					{Expr: seriesRef, NullsFirst: true},
				},
			}
			top := &ir.Project{Input: ranked, Names: []string{cs.Series}}
			in := &ir.Subquery{Mode: ir.SubqueryIn, Plan: top, Args: []ir.Expr{seriesRef}, T: ir.Bool}
			if cs.UseOther {
				labeled = &ir.Compute{
					Input: labeled,
					Assigns: []ir.Assign{{
						Name: cs.Series,
						Expr: &ir.Case{
							Whens: []ir.When{{Cond: in, Then: seriesRef}},
							Else:  ir.StringLit(cs.OtherStr),
							T:     ir.String,
						},
					}},
				}
			} else {
				labeled = &ir.Filter{Input: labeled, Cond: in}
			}
		}
		return &ir.Aggregate{Input: labeled, Groups: groups, Aggs: agg.Aggs, DropNullGroups: agg.DropNullGroups}
	})
	optimized, _ := opt.Optimize(&ir.Plan{Root: root}, opt.Options{})

	return optimized
}

func chartTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("chartdata", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("chartsorted", Settings{
		TimeFields: []string{"ts"},
		SortKey:    []string{"svc"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("empty", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}

	// Build 3 separate parts so some series only appear in a subset of parts,
	// some blocks have all-null series, and literal "NULL"/"OTHER" collide with
	// null and folded OTHER buckets.
	baseTS := int64(1_700_000_000_000_000)
	services := []string{
		"alpha", "beta", "gamma", "delta", "epsilon",
		"zeta", "eta", "theta", "iota", "kappa",
		"lambda", "mu", "nu", "NULL", "OTHER",
	}
	sevs := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	tieSvcs := []string{"10", "2", "1", "20", "alpha", "beta"}

	var partLines [3][]string
	for i := 0; i < 450; i++ {
		partIdx := i / 150
		ts := baseTS + int64(i%8)*60_000_000 + int64(i)*1000
		sev := sevs[i%len(sevs)]
		val := (i%19 + 1) * 5
		fval := float64(val) + 0.25
		uid := fmt.Sprintf("u%02d", i%31)
		msg := fmt.Sprintf("m%03d", i)
		if i%9 == 0 {
			msg = fmt.Sprintf("%d", (i%7)+1)
		}

		// Restrict certain services to specific parts to test missing-in-part series.
		svcIdx := i % len(services)
		if partIdx == 0 && svcIdx >= 10 {
			svcIdx = i % 10
		} else if partIdx == 1 && svcIdx < 5 {
			svcIdx = 5 + (i % 10)
		}

		var b strings.Builder
		fmt.Fprintf(&b, `{"ts":%d,"val":%d,"fval":%.2f,"uid":%q,"msg":%q`, ts, val, fval, uid, msg)
		if i%17 != 0 {
			fmt.Fprintf(&b, `,"sev":%q`, sev)
		}
		// Leave svc null on some rows, including an all-null slice in part 2.
		if !(partIdx == 2 && i >= 420) && i%13 != 0 {
			fmt.Fprintf(&b, `,"svc":%q`, services[svcIdx])
		}
		// Tie series: equal counts (75 each across 450 rows).
		fmt.Fprintf(&b, `,"tie_svc":%q`, tieSvcs[i%len(tieSvcs)])
		// Numeric, float, bool, and mixed series columns.
		if i%11 != 0 {
			fmt.Fprintf(&b, `,"num_s":%d`, (i%8)-2)
		}
		switch i % 7 {
		case 0:
			b.WriteString(`,"flt_s":1.0`)
		case 1:
			b.WriteString(`,"flt_s":2.5`)
		case 2:
			b.WriteString(`,"flt_s":0.0`)
		case 3:
			b.WriteString(`,"flt_s":-0.0`)
		case 4:
			b.WriteString(`,"flt_s":10.0`)
		case 5:
			b.WriteString(`,"flt_s":null`)
		}
		switch i % 3 {
		case 0:
			b.WriteString(`,"bool_s":true`)
		case 1:
			b.WriteString(`,"bool_s":false`)
		}
		switch i % 10 {
		case 0:
			b.WriteString(`,"mixed_s":1`)
		case 1:
			b.WriteString(`,"mixed_s":1.0`)
		case 2:
			b.WriteString(`,"mixed_s":"1"`)
		case 3:
			b.WriteString(`,"mixed_s":"1.0"`)
		case 4:
			b.WriteString(`,"mixed_s":true`)
		case 5:
			b.WriteString(`,"mixed_s":"true"`)
		case 6:
			b.WriteString(`,"mixed_s":null`)
		case 7:
			b.WriteString(`,"mixed_s":"NULL"`)
		case 8:
			b.WriteString(`,"mixed_s":"OTHER"`)
		case 9:
			b.WriteString(`,"mixed_s":2.5`)
		}
		// mixed_num holds a float ONLY when svc is null or a low-ranked service (nu),
		// so dropping null/non-top groups tests int vs float output type parity.
		if (partIdx == 2 && i >= 420) || i%13 == 0 || services[svcIdx] == "nu" {
			b.WriteString(`,"mixed_num":3.5`)
		} else {
			fmt.Fprintf(&b, `,"mixed_num":%d`, (i%5)+1)
		}
		b.WriteString("}")
		partLines[partIdx] = append(partLines[partIdx], b.String())
	}

	for p := 0; p < 3; p++ {
		payload := []byte(strings.Join(partLines[p], "\n") + "\n")
		if rejected, err := appendTo(db, "chartdata", payload); err != nil || rejected != 0 {
			t.Fatalf("append chartdata part %d: %d rejected, %v", p, rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	// In chartsorted, write clean single-service parts alongside mixed parts so
	// Part.TimeCounts (CountedByTime) fires on constant-service blocks.
	for _, lines := range [][]string{
		func() []string {
			out := make([]string, 0, 100)
			for i := 0; i < 100; i++ {
				out = append(out, fmt.Sprintf(`{"ts":%d,"svc":"alpha","sev":"INFO","val":%d}`, baseTS+int64(i%5)*60_000_000+int64(i)*1000, i+1))
			}
			return out
		}(),
		func() []string {
			out := make([]string, 0, 100)
			for i := 0; i < 100; i++ {
				out = append(out, fmt.Sprintf(`{"ts":%d,"svc":"beta","sev":"WARN","val":%d}`, baseTS+int64(i%5)*60_000_000+int64(i)*1000, i+1))
			}
			return out
		}(),
		partLines[2],
	} {
		payload := []byte(strings.Join(lines, "\n") + "\n")
		if rejected, err := appendTo(db, "chartsorted", payload); err != nil || rejected != 0 {
			t.Fatalf("append chartsorted: %d rejected, %v", rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	return db
}

// runOldPlan executes the legacy two-pass plan directly via physical.Build
// (bypassing premapped's float-to-int key collapsing in both the subquery and
// outer query so Cast(float, string) uses exact IR semantics).
func runOldPlan(t *testing.T, db *DB, plan *ir.Plan, now time.Time) *Result {
	t.Helper()
	ctx := context.Background()
	opts := Options{Now: now, Workers: 1, rows: true}
	r := &run{ctx: ctx, tables: db, opts: opts}
	defer r.release()
	root := ir.Transform(plan.Root, func(n ir.Node) ir.Node {
		return ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
			sq, ok := e.(*ir.Subquery)
			if !ok || sq.Mode != ir.SubqueryIn {
				return e
			}
			sub := runOldPlan(t, db, &ir.Plan{Root: sq.Plan}, now)
			name := sq.Plan.Schema().Columns[0].Name
			var lits []ir.Expr
			for _, row := range sub.Maps() {
				lits = append(lits, &ir.Literal{V: row[name].AsString(), T: ir.String})
			}
			if len(lits) == 0 {
				return ir.BoolLit(false)
			}
			return &ir.InList{X: sq.Args[0], List: lits}
		})
	})
	iter, err := physical.Build(&ir.Plan{Root: root}, physical.Options{
		Source:   r.source,
		Describe: r.describe,
		Now:      now,
	})
	if err != nil {
		t.Fatalf("build old plan: %v", err)
	}
	rows, err := pipeline.CollectAll(ctx, iter)
	if err != nil {
		t.Fatalf("collect old plan: %v", err)
	}
	out := &Result{rows: rows}
	if schema := plan.Root.Schema(); !schema.Open {
		out.Columns = schema.Names()
	}

	return out
}

func assertResultsEqual(t *testing.T, labelA string, a *Result, labelB string, b *Result) {
	t.Helper()
	if !slices.Equal(a.Columns, b.Columns) {
		t.Fatalf("columns mismatch:\n  %s: %v\n  %s: %v", labelA, a.Columns, labelB, b.Columns)
	}
	ra, rb := shownRows(a.Maps()), shownRows(b.Maps())
	if !slices.Equal(ra, rb) {
		limit := min(len(ra), len(rb))
		for i := 0; i < limit; i++ {
			if ra[i] != rb[i] {
				t.Fatalf("row %d mismatch (len %d vs %d):\n  %s: %s\n  %s: %s",
					i, len(ra), len(rb), labelA, ra[i], labelB, rb[i])
			}
		}
		t.Fatalf("row count mismatch: %s=%d vs %s=%d", labelA, len(ra), labelB, len(rb))
	}
}

func hasChartSeries(n ir.Node) bool {
	found := false
	ir.WalkPlan(n, func(cur ir.Node) bool {
		if _, ok := cur.(*ir.ChartSeries); ok {
			found = true
			return false
		}
		return true
	})
	return found
}

// TestChartSeriesDifferential compiles every chart and timechart case, runs
// both the legacy two-pass SubqueryIn plan and the new single-pass ChartSeries
// plan (in both columnar and row-pipeline modes), and checks exact parity plus
// columnar ScanStats presence.
func TestChartSeriesDifferential(t *testing.T) {
	t.Parallel()
	db := chartTestDB(t)
	now := time.Unix(1_700_000_500, 0).UTC()

	cases := []struct {
		name           string
		ppl            string
		expectColumnar bool
		expectChart    bool
	}{
		// Basic chart over/by and timechart by.
		{"chart over by default", `source=chartdata | chart count() over sev by svc`, true, true},
		{"chart by only", `source=chartdata | chart count() by svc`, true, true},
		{"timechart default", `source=chartdata | timechart span=1m count() by svc`, true, true},
		{"timechart sorted", `source=chartsorted | timechart span=1m count() by svc`, true, true},

		// Limit variants, useother, usenull, nullstr, otherstr.
		{"limit 3", `source=chartdata | timechart span=1m limit=3 count() by svc`, true, true},
		{"limit 0", `source=chartdata | timechart span=1m limit=0 count() by svc`, true, true},
		{"limit larger than series", `source=chartdata | timechart span=1m limit=25 count() by svc`, true, true},
		{"limit top3", `source=chartdata | chart limit=top3 count() over sev by svc`, true, true},
		{"limit bottom3", `source=chartdata | chart limit=bottom3 count() over sev by svc`, true, true},
		{"useother false", `source=chartdata | timechart span=1m limit=3 useother=false count() by svc`, true, true},
		{"usenull false", `source=chartdata | timechart span=1m usenull=false count() by svc`, true, true},
		{"usenull false useother false", `source=chartsorted | timechart span=1m usenull=false useother=false count() by svc`, true, true},
		{"custom nullstr timechart", `source=chartdata | timechart span=1m limit=3 nullstr='MISSING' count() by svc`, true, true},
		{"custom nullstr otherstr chart", `source=chartdata | chart limit=3 nullstr='MISSING' otherstr='REST' count() over sev by svc`, true, true},
		{"literal NULL and OTHER collision", `source=chartdata | chart limit=3 count() over sev by svc`, true, true},
		{"literal OTHER kept", `source=chartdata | chart limit=12 count() over sev by svc`, true, true},

		// Numeric, float, boolean, mixed series formatted as Cast.
		{"int series default", `source=chartdata | timechart span=1m limit=4 count() by num_s`, true, true},
		{"int series usenull false", `source=chartdata | chart limit=4 usenull=false count() over sev by num_s`, true, true},
		{"float series default", `source=chartdata | timechart span=1m limit=3 count() by flt_s`, true, true},
		{"float series limit 0", `source=chartdata | chart limit=0 count() over sev by flt_s`, true, true},
		{"bool series", `source=chartdata | timechart span=1m count() by bool_s`, true, true},
		{"bool series usenull false", `source=chartdata | chart usenull=false count() over sev by bool_s`, true, true},
		{"mixed series collisions", `source=chartdata | chart limit=4 count() over sev by mixed_s`, true, true},
		{"mixed series limit 0", `source=chartdata | chart limit=0 count() over sev by mixed_s`, true, true},
		{"mixed series usenull false", `source=chartdata | chart limit=3 usenull=false useother=false count() over sev by mixed_s`, true, true},

		// Ranking ties (including numeric-string tie-break "1" < "2" < "10" < "20").
		{"ranking ties top2", `source=chartdata | chart limit=2 count() over sev by tie_svc`, true, true},
		{"ranking ties bottom2", `source=chartdata | chart limit=bottom2 count() over sev by tie_svc`, true, true},
		{"ranking ties useother false", `source=chartdata | timechart span=1m limit=3 useother=false count() by tie_svc`, true, true},

		// Aggregate functions.
		{"count field", `source=chartdata | timechart span=1m limit=4 count(sev) by svc`, true, true},
		{"count eval", `source=chartdata | timechart span=1m limit=4 count(eval(val > 40)) by svc`, true, true},
		{"sum int", `source=chartdata | timechart span=1m limit=4 sum(val) by svc`, true, true},
		{"sum float", `source=chartdata | chart limit=4 sum(fval) over sev by svc`, true, true},
		{"sum mixed_num drop float groups", `source=chartdata | chart limit=3 usenull=false useother=false sum(mixed_num) over sev by svc`, true, true},
		{"per_second", `source=chartdata | timechart span=1m limit=4 per_second(val) by svc`, true, true},
		{"per_minute", `source=chartdata | timechart span=1m limit=4 per_minute(val) by svc`, true, true},
		{"avg int", `source=chartdata | timechart span=1m limit=4 avg(val) by svc`, true, true},
		{"avg float", `source=chartdata | chart limit=4 avg(fval) over sev by svc`, true, true},
		{"min int", `source=chartdata | chart limit=4 min(val) over sev by svc`, true, true},
		{"max int", `source=chartdata | chart limit=4 max(val) over sev by svc`, true, true},
		{"min mixed_num drop float groups", `source=chartdata | chart limit=3 usenull=false useother=false min(mixed_num) over sev by svc`, true, true},
		{"max string", `source=chartdata | chart limit=4 max(sev) over num_s by svc`, true, true},
		{"stddev_samp", `source=chartdata | timechart span=1m limit=4 stddev_samp(val) by svc`, true, true},
		{"var_pop", `source=chartdata | chart limit=4 var_pop(fval) over sev by svc`, true, true},
		{"dc with OTHER folding", `source=chartdata | timechart span=1m limit=4 dc(uid) by svc`, true, true},
		{"dc useother false", `source=chartdata | chart limit=4 useother=false dc(uid) over sev by svc`, true, true},
		{"dc mixed series collisions", `source=chartdata | chart limit=3 dc(uid) over sev by mixed_s`, true, true},
		{"estdc", `source=chartdata | timechart span=1m limit=4 distinct_count_approx(uid) by svc`, true, true},
		{"p95", `source=chartdata | timechart span=1m limit=4 p95(val) by svc`, true, true},
		{"median", `source=chartdata | chart limit=4 median(fval) over sev by svc`, true, true},
		{"earliest string", `source=chartdata | timechart span=1m limit=4 earliest(msg) by svc`, true, true},
		{"latest string", `source=chartdata | chart limit=4 latest(msg) over sev by svc`, true, true},
		{"first int", `source=chartdata | chart limit=4 first(val) over sev by svc`, true, true},
		{"last int", `source=chartdata | timechart span=1m limit=4 last(val) by svc`, true, true},

		// Filtered and empty input.
		{"filtered input", `source=chartdata | where val >= 50 AND sev = 'ERROR' | timechart span=1m limit=3 avg(val) by svc`, true, true},
		{"filter matches no rows", `source=chartdata | where val > 999999 | timechart span=1m limit=3 count() by svc`, true, true},
		{"empty index timechart", `source=empty | timechart span=1m count() by svc`, true, true},
		{"empty index chart", `source=empty | chart count() over sev by svc`, true, true},

		// Post-chart eventstats above timechart's Sort runs Window in pipeline
		// and must sum surviving rows, not total scanned rows.
		{"post-chart total with dropped groups", `source=chartdata | timechart span=1m limit=3 usenull=false useother=false count() as n by svc | eventstats sum(n) as tot | sort _time, svc`, false, true},

		// Non-mergeable metrics remain on the two-pass plan and still agree.
		{"list stays on old plan", `source=chartdata | chart limit=3 list(val) over sev by svc`, false, false},
		{"take stays on old plan", `source=chartdata | chart limit=3 take(val, 2) over sev by svc`, false, false},
		{"values stays on old plan", `source=chartdata | chart limit=3 values(sev) over num_s by svc`, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.Compile(tc.ppl)
			if err != nil {
				t.Fatalf("compile %q: %v", tc.ppl, err)
			}
			if got := hasChartSeries(compiled.Plan.Root); got != tc.expectChart {
				t.Fatalf("hasChartSeries=%v, want %v\nplan:\n%s", got, tc.expectChart, ir.Render(compiled.Plan))
			}

			newCol, err := Run(context.Background(), compiled.Plan, db, Options{Now: now, Workers: 4})
			if err != nil {
				t.Fatalf("new columnar run: %v", err)
			}
			if tc.expectColumnar {
				if !newCol.Columnar {
					t.Fatalf("expected Columnar=true for %q", tc.ppl)
				}
				if _, ok := newCol.Stats(); !ok {
					t.Fatalf("expected ScanStats for %q", tc.ppl)
				}
			}

			newRows, err := Run(context.Background(), compiled.Plan, db, Options{Now: now, Workers: 1, rows: true})
			if err != nil {
				t.Fatalf("new row-pipeline run: %v", err)
			}
			assertResultsEqual(t, "new-columnar", newCol, "new-pipeline", newRows)

			if tc.expectChart {
				oldPlan := expandChartToOldPlan(compiled.Plan)
				oldRes := runOldPlan(t, db, oldPlan, now)
				assertResultsEqual(t, "old-plan", oldRes, "new-columnar", newCol)
			}
		})
	}

	// Verify CountedByTime fires on sorted timechart with both usenull=true and usenull=false.
	for _, q := range []string{
		`source=chartsorted | timechart span=1m count() by svc`,
		`source=chartsorted | timechart span=1m count() by svc usenull=false useother=false`,
	} {
		compiled, err := query.Compile(q)
		if err != nil {
			t.Fatal(err)
		}
		res, err := Run(context.Background(), compiled.Plan, db, Options{Now: now, Workers: 2})
		if err != nil {
			t.Fatal(err)
		}
		stats, ok := res.Stats()
		if !ok || stats.CountedByTime == 0 {
			t.Fatalf("%s: expected CountedByTime > 0, got ok=%v stats=%+v", q, ok, stats)
		}
	}
}

// TestChartSeriesMultipleMetricsDifferential verifies a single ChartSeries
// wrapping an Aggregate with multiple metrics of mixed kinds (count, sum, avg,
// min, max, dc, p95, earliest) matches the old two-pass plan in both columnar
// and row-pipeline execution.
func TestChartSeriesMultipleMetricsDifferential(t *testing.T) {
	t.Parallel()
	db := chartTestDB(t)
	now := time.Unix(1_700_000_500, 0).UTC()

	for _, tc := range []struct {
		name     string
		limit    int64
		useOther bool
		useNull  bool
		bottom   bool
	}{
		{"top3 with other", 3, true, true, false},
		{"top3 drop other drop null", 3, false, false, false},
		{"bottom3 with other", 3, true, true, true},
		{"limit 0", 0, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scan := &ir.Scan{
				Sources: []ir.Source{{Name: "chartdata"}},
				Out:     ir.Schema{Open: true},
			}
			agg := &ir.Aggregate{
				Input: scan,
				Groups: []ir.NamedExpr{
					{Name: "sev", Expr: &ir.FieldRef{Name: "sev", T: ir.Any}},
					{Name: "svc", Expr: &ir.FieldRef{Name: "svc", T: ir.Any}},
				},
				Aggs: []ir.NamedAgg{
					{Name: "c", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}},
					{Name: "s", Agg: &ir.AggCall{Func: ir.MustFunc("sum"), Args: []ir.Expr{&ir.FieldRef{Name: "val", T: ir.Any}}, T: ir.Any}},
					{Name: "a", Agg: &ir.AggCall{Func: ir.MustFunc("avg"), Args: []ir.Expr{&ir.FieldRef{Name: "fval", T: ir.Any}}, T: ir.Float}},
					{Name: "mn", Agg: &ir.AggCall{Func: ir.MustFunc("min"), Args: []ir.Expr{&ir.FieldRef{Name: "mixed_num", T: ir.Any}}, T: ir.Any}},
					{Name: "mx", Agg: &ir.AggCall{Func: ir.MustFunc("max"), Args: []ir.Expr{&ir.FieldRef{Name: "val", T: ir.Any}}, T: ir.Any}},
					{Name: "dc", Agg: &ir.AggCall{Func: ir.MustFunc("distinct_count"), Args: []ir.Expr{&ir.FieldRef{Name: "uid", T: ir.Any}}, T: ir.Int}},
					{Name: "p95", Agg: &ir.AggCall{Func: ir.MustFunc("percentile"), Args: []ir.Expr{&ir.FieldRef{Name: "val", T: ir.Any}, ir.FloatLit(95)}, T: ir.Float}},
					{Name: "first_msg", Agg: &ir.AggCall{Func: ir.MustFunc("earliest"), Args: []ir.Expr{&ir.FieldRef{Name: "msg", T: ir.Any}, &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp}}, T: ir.Any}},
				},
			}
			cs := &ir.ChartSeries{
				Input:    agg,
				Series:   "svc",
				Value:    "s",
				Limit:    tc.limit,
				Bottom:   tc.bottom,
				UseOther: tc.useOther,
				UseNull:  tc.useNull,
				NullStr:  "NULL",
				OtherStr: "OTHER",
			}
			sortNode := &ir.Sort{
				Input: cs,
				Keys: []ir.SortKey{
					{Expr: &ir.FieldRef{Name: "sev", T: ir.Any}, NullsFirst: true},
					{Expr: &ir.FieldRef{Name: "svc", T: ir.String}, NullsFirst: true},
				},
			}
			newPlan, _ := opt.Optimize(&ir.Plan{Root: sortNode}, opt.Options{})
			if err := ir.Validate(newPlan); err != nil {
				t.Fatalf("validate new plan: %v", err)
			}
			oldPlan := expandChartToOldPlan(newPlan)

			newCol, err := Run(context.Background(), newPlan, db, Options{Now: now, Workers: 4})
			if err != nil {
				t.Fatalf("new columnar: %v", err)
			}
			if !newCol.Columnar {
				t.Fatalf("expected Columnar=true")
			}
			if _, ok := newCol.Stats(); !ok {
				t.Fatalf("expected ScanStats")
			}
			newRows, err := Run(context.Background(), newPlan, db, Options{Now: now, Workers: 1, rows: true})
			if err != nil {
				t.Fatalf("new pipeline: %v", err)
			}
			oldRes := runOldPlan(t, db, oldPlan, now)
			assertResultsEqual(t, "old-plan", oldRes, "new-columnar", newCol)
			assertResultsEqual(t, "new-columnar", newCol, "new-pipeline", newRows)
		})
	}
}
