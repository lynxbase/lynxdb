package opt

import (
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func boundedIntStats(cols map[string]ColumnStats) func(*ir.Scan, string) (ColumnStats, bool) {
	return func(_ *ir.Scan, col string) (ColumnStats, bool) {
		st, ok := cols[col]
		return st, ok
	}
}

func TestFoldAffineAggregatesManyTerms(t *testing.T) {
	scan := &ir.Scan{Sources: []ir.Source{{Name: "events"}}, Out: ir.OpenSchema()}
	sumFunc := ir.MustFunc("sum")
	metric := &ir.FieldRef{Name: "metric", T: ir.Any}

	aggs := make([]ir.NamedAgg, 90)
	aggs[0] = ir.NamedAgg{
		Name: "sum(metric)",
		Agg:  &ir.AggCall{Func: sumFunc, Args: []ir.Expr{metric}, T: ir.Any},
	}
	for k := 1; k < 90; k++ {
		expr := &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(int64(k)), T: ir.Any}
		aggs[k] = ir.NamedAgg{
			Name: fmt.Sprintf("sum(metric + %d)", k),
			Agg:  &ir.AggCall{Func: sumFunc, Args: []ir.Expr{expr}, T: ir.Any},
		}
	}

	orig := &ir.Plan{Root: &ir.Aggregate{Input: scan, Aggs: aggs}}

	// Without ColumnStats, affine folding must not fire on unbounded dynamic columns.
	unboundedPlan, unboundedApplied := Optimize(orig, Options{})
	if err := ir.Validate(unboundedPlan); err != nil {
		t.Fatalf("Validate unbounded: %v", err)
	}
	if slices.ContainsFunc(unboundedApplied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" }) {
		t.Fatalf("must not fold without proven integer bounds: %v", unboundedApplied)
	}

	statsFn := boundedIntStats(map[string]ColumnStats{
		"metric": {PureInt: true, MaxRows: 100_000_000, MinInt: 0, MaxInt: 65535},
	})
	optPlan, applied := Optimize(orig, Options{ColumnStats: statsFn})
	if err := ir.Validate(optPlan); err != nil {
		t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
	}

	if !slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" && a.Count == 1 }) {
		t.Fatalf("expected fold-affine-aggregates rule to fire once, got %v", applied)
	}

	var gotAgg *ir.Aggregate
	ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
		if a, ok := n.(*ir.Aggregate); ok {
			gotAgg = a
		}
		return true
	})
	if gotAgg == nil {
		t.Fatalf("missing Aggregate in plan:\n%s", ir.Render(optPlan))
	}
	if len(gotAgg.Aggs) != 2 {
		t.Fatalf("expected 2 base aggregates (sum + count), got %d:\n%s", len(gotAgg.Aggs), ir.Render(optPlan))
	}
	if gotAgg.Aggs[0].Agg.Func.Name != "sum" || gotAgg.Aggs[1].Agg.Func.Name != "count" {
		t.Fatalf("unexpected base aggs: %v, %v", gotAgg.Aggs[0].Agg, gotAgg.Aggs[1].Agg)
	}
	if gotAgg.Aggs[1].Agg.Args[0].String() != "metric" {
		t.Fatalf("expected plain count(metric) for proven PureInt base, got %s", gotAgg.Aggs[1].Agg.Args[0])
	}

	gotNames := optPlan.Schema().Names()
	wantNames := orig.Schema().Names()
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("output schema names mismatch:\ngot:  %v\nwant: %v", gotNames, wantNames)
	}
}

func TestFoldAffineAggregatesTypedBaseAndAvg(t *testing.T) {
	scan := &ir.Scan{
		Sources: []ir.Source{{Name: "t"}},
		Out:     ir.ClosedSchema(ir.Column{Name: "x", Type: ir.Int}, ir.Column{Name: "g", Type: ir.String}),
	}
	x := &ir.FieldRef{Name: "x", T: ir.Int}
	g := &ir.FieldRef{Name: "g", T: ir.String}
	sumFunc := ir.MustFunc("sum")
	avgFunc := ir.MustFunc("avg")
	statsFn := boundedIntStats(map[string]ColumnStats{
		"x": {PureInt: true, MaxRows: 1000, MinInt: -5000, MaxInt: 5000},
	})

	t.Run("typed_int_shares_sum_and_count_across_sum_and_avg", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input:  scan,
			Groups: []ir.NamedExpr{{Name: "g", Expr: g}},
			Aggs: []ir.NamedAgg{
				{Name: "s1", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: x, R: ir.IntLit(5), T: ir.Int}}, T: ir.Int}},
				{Name: "s2", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpSub, L: x, R: ir.IntLit(3), T: ir.Int}}, T: ir.Int}},
				{Name: "s3", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpSub, L: ir.IntLit(10), R: x, T: ir.Int}}, T: ir.Int}},
				{Name: "s4", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpMul, L: x, R: ir.IntLit(2), T: ir.Int}}, T: ir.Int}},
				{Name: "s5", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Unary{Op: ir.OpNeg, X: x, T: ir.Int}}, T: ir.Int}},
				{Name: "a1", Agg: &ir.AggCall{Func: avgFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: x, R: ir.IntLit(4), T: ir.Int}}, T: ir.Float}},
				{Name: "af", Agg: &ir.AggCall{Func: avgFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: x, R: ir.FloatLit(1.5), T: ir.Float}}, T: ir.Float}},
			},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: statsFn})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if a, ok := n.(*ir.Aggregate); ok {
				gotAgg = a
			}
			return true
		})
		// Kept float-constant avg(x + 1.5) + shared sum(x) + count(x) = 3 aggs.
		if len(gotAgg.Aggs) != 3 {
			t.Fatalf("got %d aggs, want 3:\n%s", len(gotAgg.Aggs), ir.Render(optPlan))
		}
		wantNames := []string{"g", "s1", "s2", "s3", "s4", "s5", "a1", "af"}
		if !slices.Equal(optPlan.Schema().Names(), wantNames) {
			t.Fatalf("names = %v, want %v", optPlan.Schema().Names(), wantNames)
		}
	})

	t.Run("avg_uses_sum_and_count_without_double_rounding", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input: scan,
			Aggs: []ir.NamedAgg{
				{Name: "a1", Agg: &ir.AggCall{Func: avgFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: x, R: ir.IntLit(1), T: ir.Int}}, T: ir.Float}},
				{Name: "a2", Agg: &ir.AggCall{Func: avgFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpMul, L: ir.IntLit(5), R: x, T: ir.Int}}, T: ir.Float}},
			},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: statsFn})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if a, ok := n.(*ir.Aggregate); ok {
				gotAgg = a
			}
			return true
		})
		if len(gotAgg.Aggs) != 2 || gotAgg.Aggs[0].Agg.Func.Name != "sum" || gotAgg.Aggs[1].Agg.Func.Name != "count" {
			t.Fatalf("expected sum(x) + count(x), got:\n%s", ir.Render(optPlan))
		}
	})
}

func TestFoldAffineAggregatesComputeBelowAndGuards(t *testing.T) {
	scan := &ir.Scan{Sources: []ir.Source{{Name: "events"}}, Out: ir.OpenSchema()}
	sumFunc := ir.MustFunc("sum")
	avgFunc := ir.MustFunc("avg")
	metric := &ir.FieldRef{Name: "metric", T: ir.Any}
	safeStats := boundedIntStats(map[string]ColumnStats{
		"metric": {PureInt: true, MaxRows: 10_000, MinInt: -100_000, MaxInt: 100_000},
	})

	t.Run("ppl_eval_then_stats", func(t *testing.T) {
		comp := &ir.Compute{
			Input: scan,
			Assigns: []ir.Assign{
				{Name: "w1", Expr: &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(1), T: ir.Any}},
				{Name: "w2", Expr: &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(2), T: ir.Any}},
			},
		}
		agg := &ir.Aggregate{
			Input: comp,
			Aggs: []ir.NamedAgg{
				{Name: "s0", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{metric}, T: ir.Any}},
				{Name: "s1", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.FieldRef{Name: "w1", T: ir.Any}}, T: ir.Any}},
				{Name: "s2", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.FieldRef{Name: "w2", T: ir.Any}}, T: ir.Any}},
			},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: safeStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if a, ok := n.(*ir.Aggregate); ok {
				gotAgg = a
			}
			return true
		})
		if len(gotAgg.Aggs) != 2 {
			t.Fatalf("expected 2 base aggs for eval|stats, got %d:\n%s", len(gotAgg.Aggs), ir.Render(optPlan))
		}
	})

	t.Run("skip_compute_overwritten_base", func(t *testing.T) {
		comp := &ir.Compute{
			Input: scan,
			Assigns: []ir.Assign{
				{Name: "w1", Expr: &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(1), T: ir.Any}},
				{Name: "metric", Expr: ir.IntLit(0)},
			},
		}
		agg := &ir.Aggregate{
			Input: comp,
			Aggs: []ir.NamedAgg{
				{Name: "s1", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.FieldRef{Name: "w1", T: ir.Any}}, T: ir.Any}},
			},
		}
		optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: safeStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" }) {
			t.Fatalf("must not fold through Compute when base column is overwritten:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("skip_compute_self_reassigned_to_float", func(t *testing.T) {
		comp := &ir.Compute{
			Input: scan,
			Assigns: []ir.Assign{
				{Name: "metric", Expr: &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.FloatLit(1e16), T: ir.Float}},
				{Name: "w1", Expr: &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(1), T: ir.Any}},
			},
		}
		agg := &ir.Aggregate{
			Input: comp,
			Aggs: []ir.NamedAgg{
				{Name: "s1", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.FieldRef{Name: "w1", T: ir.Any}}, T: ir.Any}},
			},
		}
		optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: safeStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" }) {
			t.Fatalf("must not inherit pre-Compute int stats after self-reassignment:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("skip_chart_series_child_aggregate", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input:  scan,
			Groups: []ir.NamedExpr{{Name: "k", Expr: &ir.FieldRef{Name: "k", T: ir.Any}}},
			Aggs: []ir.NamedAgg{
				{Name: "v", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(1), T: ir.Any}}, T: ir.Any}},
			},
		}
		cs := &ir.ChartSeries{Input: agg, Series: "k", Value: "v"}
		optPlan, applied := Optimize(&ir.Plan{Root: cs}, Options{ColumnStats: safeStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" }) {
			t.Fatalf("must not wrap ChartSeries input Aggregate:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("skip_non_finite_float_null_volatile_mul_zero", func(t *testing.T) {
		randFunc := ir.MustFunc("rand")
		cases := []ir.Expr{
			&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.FloatLit(math.NaN()), T: ir.Float},
			&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.FloatLit(math.Inf(1)), T: ir.Float},
			&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.FloatLit(1.5), T: ir.Float},
			&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.FloatLit(0.0), T: ir.Float},
			&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.NullLit(), T: ir.Any},
			&ir.Binary{Op: ir.OpMul, L: metric, R: ir.IntLit(0), T: ir.Any},
			&ir.Binary{Op: ir.OpAdd, L: &ir.Call{Func: randFunc, T: ir.Float}, R: ir.IntLit(1), T: ir.Float},
		}
		for i, expr := range cases {
			agg := &ir.Aggregate{
				Input: scan,
				Aggs:  []ir.NamedAgg{{Name: "s", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{expr}, T: expr.Type()}}},
			}
			optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: safeStats})
			if err := ir.Validate(optPlan); err != nil {
				t.Fatalf("case %d Validate: %v", i, err)
			}
			if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" }) {
				t.Fatalf("case %d (%s) should not fold:\n%s", i, expr, ir.Render(optPlan))
			}
		}
	})

	t.Run("skip_overflowing_or_non_pure_int_bounds", func(t *testing.T) {
		badStats := []struct {
			name string
			st   ColumnStats
			c    int64
		}{
			{"non_pure_int", ColumnStats{PureInt: false, MaxRows: 2, MinInt: 1, MaxInt: 10}, 1},
			{"max_int64_row", ColumnStats{PureInt: true, MaxRows: 1, MinInt: 0, MaxInt: math.MaxInt64}, 1},
			{"min_int64_row", ColumnStats{PureInt: true, MaxRows: 1, MinInt: math.MinInt64, MaxInt: 0}, 1},
			{"sum_overflow", ColumnStats{PureInt: true, MaxRows: 2, MinInt: 0, MaxInt: 1 << 62}, 1},
			{"count_mul_overflow", ColumnStats{PureInt: true, MaxRows: 1000, MinInt: 0, MaxInt: 10}, math.MaxInt64 / 100},
			{"transformed_sum_overflow", ColumnStats{PureInt: true, MaxRows: 4, MinInt: 0, MaxInt: (math.MaxInt64 / 4) - 1}, 10},
		}
		for _, tc := range badStats {
			t.Run(tc.name, func(t *testing.T) {
				expr := &ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(tc.c), T: ir.Any}
				agg := &ir.Aggregate{
					Input: scan,
					Aggs: []ir.NamedAgg{
						{Name: "s", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{expr}, T: ir.Any}},
						{Name: "a", Agg: &ir.AggCall{Func: avgFunc, Args: []ir.Expr{expr}, T: ir.Float}},
					},
				}
				fn := boundedIntStats(map[string]ColumnStats{"metric": tc.st})
				optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: fn})
				if err := ir.Validate(optPlan); err != nil {
					t.Fatalf("Validate: %v", err)
				}
				if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "fold-affine-aggregates" }) {
					t.Fatalf("%s must not fold:\n%s", tc.name, ir.Render(optPlan))
				}
			})
		}
	})

	t.Run("preserve_distinct_filters", func(t *testing.T) {
		f1 := &ir.Binary{Op: ir.OpGt, L: &ir.FieldRef{Name: "a", T: ir.Any}, R: ir.IntLit(0), T: ir.Bool}
		f2 := &ir.Binary{Op: ir.OpGt, L: &ir.FieldRef{Name: "a", T: ir.Any}, R: ir.IntLit(10), T: ir.Bool}
		agg := &ir.Aggregate{
			Input: scan,
			Aggs: []ir.NamedAgg{
				{Name: "s1", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(1), T: ir.Any}}, Filter: f1, T: ir.Any}},
				{Name: "s2", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(2), T: ir.Any}}, Filter: f1, T: ir.Any}},
				{Name: "s3", Agg: &ir.AggCall{Func: sumFunc, Args: []ir.Expr{&ir.Binary{Op: ir.OpAdd, L: metric, R: ir.IntLit(3), T: ir.Any}}, Filter: f2, T: ir.Any}},
			},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: safeStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if a, ok := n.(*ir.Aggregate); ok {
				gotAgg = a
			}
			return true
		})
		if len(gotAgg.Aggs) != 4 {
			t.Fatalf("expected 4 base aggs (2 per distinct filter), got %d:\n%s", len(gotAgg.Aggs), ir.Render(optPlan))
		}
	})
}
