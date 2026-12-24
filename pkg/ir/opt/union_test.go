package opt

import (
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func scanNode(name string) *ir.Scan {
	return &ir.Scan{
		Sources: []ir.Source{{Name: name}},
		Out:     ir.OpenSchema(),
	}
}

func TestPushTopNBelowUnion(t *testing.T) {
	t.Run("union all pushes Count+Offset and preserves outer TopN", func(t *testing.T) {
		u := &ir.Union{
			Mode:    ir.UnionAll,
			Sources: []ir.Node{scanNode("a"), scanNode("b")},
		}
		plan := &ir.Plan{
			Root: &ir.TopN{
				Input:  u,
				Keys:   []ir.SortKey{{Expr: &ir.FieldRef{Name: "sev", T: ir.Int}, Desc: true}},
				Count:  10,
				Offset: 5,
			},
		}
		got, applied := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		outer, ok := got.Root.(*ir.TopN)
		if !ok || outer.Count != 10 || outer.Offset != 5 {
			t.Fatalf("outer = %s, want TopN(10, offset=5)", got.Root.Label())
		}
		nu := outer.Input.(*ir.Union)
		if nu.Mode != ir.UnionAll {
			t.Fatalf("mode = %v, want UnionAll", nu.Mode)
		}
		for i, src := range nu.Sources {
			bt, ok := src.(*ir.TopN)
			if !ok || bt.Count != 15 || bt.Offset != 0 || len(bt.Keys) != 1 {
				t.Fatalf("branch %d = %s, want TopN(15, sev DESC)", i, src.Label())
			}
		}
		if len(applied) == 0 {
			t.Fatal("expected rule applications")
		}
		// Fixed point: second optimize makes zero changes.
		_, second := Optimize(got, Options{})
		if len(second) != 0 {
			t.Fatalf("second Optimize applied rules: %v", second)
		}
	})

	t.Run("union by time appends _time tie-breaker and lowers to UnionAll", func(t *testing.T) {
		u := &ir.Union{
			Mode:    ir.UnionByTime,
			Sources: []ir.Node{scanNode("a"), scanNode("b")},
		}
		plan := &ir.Plan{
			Root: &ir.TopN{
				Input: u,
				Keys:  []ir.SortKey{{Expr: &ir.FieldRef{Name: "sev", T: ir.Int}, Desc: true}},
				Count: 10,
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		outer := got.Root.(*ir.TopN)
		if len(outer.Keys) != 2 || outer.Keys[1].Expr.String() != "_time" || !outer.Keys[1].Desc {
			t.Fatalf("outer keys = %s, want sev DESC, _time DESC", outer.Label())
		}
		nu := outer.Input.(*ir.Union)
		if nu.Mode != ir.UnionAll {
			t.Fatalf("mode = %v, want UnionAll", nu.Mode)
		}
		for i, src := range nu.Sources {
			bt := src.(*ir.TopN)
			if len(bt.Keys) != 2 || bt.Keys[1].Expr.String() != "_time" || !bt.Keys[1].Desc {
				t.Fatalf("branch %d = %s, want _time DESC tie-breaker", i, bt.Label())
			}
		}
		if _, second := Optimize(got, Options{}); len(second) != 0 {
			t.Fatalf("second Optimize applied rules: %v", second)
		}
	})

	t.Run("union by time sorting by _time does not duplicate _time key", func(t *testing.T) {
		u := &ir.Union{
			Mode:    ir.UnionByTime,
			Sources: []ir.Node{scanNode("a"), scanNode("b")},
		}
		plan := &ir.Plan{
			Root: &ir.TopN{
				Input: u,
				Keys:  []ir.SortKey{{Expr: &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp}, Desc: true}},
				Count: 10,
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		outer := got.Root.(*ir.TopN)
		if len(outer.Keys) != 1 {
			t.Fatalf("outer keys = %s, want 1 key", outer.Label())
		}
		nu := outer.Input.(*ir.Union)
		if nu.Mode != ir.UnionAll {
			t.Fatalf("mode = %v, want UnionAll", nu.Mode)
		}
		for i, src := range nu.Sources {
			if bt := src.(*ir.TopN); len(bt.Keys) != 1 {
				t.Fatalf("branch %d = %s, want 1 key", i, bt.Label())
			}
		}
	})

	t.Run("closed branch missing sort key degrades to Limit and validates", func(t *testing.T) {
		b0 := &ir.Project{Input: scanNode("a"), Names: []string{"host", "needs_page"}}
		b1 := &ir.Project{Input: scanNode("b"), Names: []string{"host"}}
		plan := &ir.Plan{
			Root: &ir.TopN{
				Input: &ir.Union{Mode: ir.UnionAll, Sources: []ir.Node{b0, b1}},
				Keys:  []ir.SortKey{{Expr: &ir.FieldRef{Name: "needs_page", T: ir.String}}},
				Count: 5,
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		nu := got.Root.(*ir.TopN).Input.(*ir.Union)
		if _, ok := nu.Sources[0].(*ir.TopN); !ok {
			t.Fatalf("branch 0 = %s, want TopN", nu.Sources[0].Label())
		}
		if _, ok := nu.Sources[1].(*ir.Limit); !ok {
			t.Fatalf("branch 1 = %s, want Limit", nu.Sources[1].Label())
		}
	})

	t.Run("nested union pushes TopN and Project into all leaves", func(t *testing.T) {
		inner := &ir.Union{Mode: ir.UnionAll, Sources: []ir.Node{scanNode("a"), scanNode("b")}}
		outerU := &ir.Union{Mode: ir.UnionAll, Sources: []ir.Node{inner, scanNode("c")}}
		plan := &ir.Plan{
			Root: &ir.Project{
				Input: &ir.TopN{
					Input: outerU,
					Keys:  []ir.SortKey{{Expr: &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp}, Desc: true}},
					Count: 10,
				},
				Names: []string{"_time", "ServiceName"},
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		var topCount, projCount int
		ir.WalkPlan(got.Root, func(n ir.Node) bool {
			switch x := n.(type) {
			case *ir.TopN:
				if _, isScan := x.Input.(*ir.Scan); isScan {
					topCount++
				}
			case *ir.Project:
				if t, ok := x.Input.(*ir.TopN); ok {
					if _, isScan := t.Input.(*ir.Scan); isScan {
						projCount++
					}
				}
			}
			return true
		})
		if topCount != 3 || projCount != 3 {
			t.Fatalf("leaf topCount=%d projCount=%d, want 3 each:\n%s", topCount, projCount, ir.Render(got))
		}
	})
}

func TestPushLimitBelowUnion(t *testing.T) {
	t.Run("union all pushes Count+Offset and respects tighter branch limit", func(t *testing.T) {
		u := &ir.Union{
			Mode: ir.UnionAll,
			Sources: []ir.Node{
				&ir.Limit{Input: scanNode("a"), Count: 3},
				scanNode("b"),
			},
		}
		plan := &ir.Plan{Root: &ir.Limit{Input: u, Count: 10, Offset: 2}}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		nu := got.Root.(*ir.Limit).Input.(*ir.Union)
		if l0 := nu.Sources[0].(*ir.Limit); l0.Count != 3 {
			t.Fatalf("branch 0 limit = %d, want 3", l0.Count)
		}
		if l1 := nu.Sources[1].(*ir.Limit); l1.Count != 12 {
			t.Fatalf("branch 1 limit = %d, want 12", l1.Count)
		}
		if _, second := Optimize(got, Options{}); len(second) != 0 {
			t.Fatalf("second Optimize applied rules: %v", second)
		}
	})

	t.Run("union by time lowers direct Limit to TopN by _time DESC over UnionAll", func(t *testing.T) {
		u := &ir.Union{Mode: ir.UnionByTime, Sources: []ir.Node{scanNode("a"), scanNode("b")}}
		plan := &ir.Plan{Root: &ir.Limit{Input: u, Count: 5, Offset: 3}}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		top, ok := got.Root.(*ir.TopN)
		if !ok || top.Count != 5 || top.Offset != 3 || len(top.Keys) != 1 || top.Keys[0].Expr.String() != "_time" {
			t.Fatalf("root = %s, want TopN(5, _time DESC, offset=3)", got.Root.Label())
		}
		nu := top.Input.(*ir.Union)
		if nu.Mode != ir.UnionAll {
			t.Fatalf("mode = %v, want UnionAll", nu.Mode)
		}
		for i, src := range nu.Sources {
			bt := src.(*ir.TopN)
			if bt.Count != 8 || bt.Offset != 0 {
				t.Fatalf("branch %d = %s, want TopN(8, _time DESC)", i, bt.Label())
			}
		}
	})

	t.Run("union by time with intervening Project pushes TopN by _time DESC and keeps UnionByTime", func(t *testing.T) {
		u := &ir.Union{Mode: ir.UnionByTime, Sources: []ir.Node{scanNode("a"), scanNode("b")}}
		plan := &ir.Plan{
			Root: &ir.Limit{
				Input: &ir.Project{Input: u, Names: []string{"host"}},
				Count: 5,
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		rendered := ir.Render(got)
		if !strings.Contains(rendered, "Union[by_time]") || strings.Count(rendered, "TopN(5, _time DESC NULLS LAST)") != 2 {
			t.Fatalf("unexpected plan:\n%s", rendered)
		}
		if _, second := Optimize(got, Options{}); len(second) != 0 {
			t.Fatalf("second Optimize applied rules: %v", second)
		}
	})
}

func TestPushAggBelowUnion(t *testing.T) {
	countFn := ir.MustFunc("count")
	sumFn := ir.MustFunc("sum")
	minFn := ir.MustFunc("min")
	maxFn := ir.MustFunc("max")
	avgFn := ir.MustFunc("avg")

	t.Run("mergeable grouped aggregates push into nested union and lower UnionByTime", func(t *testing.T) {
		inner := &ir.Union{Mode: ir.UnionByTime, Sources: []ir.Node{scanNode("a"), scanNode("b")}}
		outerU := &ir.Union{Mode: ir.UnionAll, Sources: []ir.Node{inner, scanNode("c")}}
		plan := &ir.Plan{
			Root: &ir.Aggregate{
				Input:  outerU,
				Groups: []ir.NamedExpr{{Name: "host", Expr: &ir.FieldRef{Name: "host", T: ir.Any}}},
				Aggs: []ir.NamedAgg{
					{Name: "c", Agg: &ir.AggCall{Func: countFn, T: ir.Int}},
					{Name: "s", Agg: &ir.AggCall{Func: sumFn, Args: []ir.Expr{&ir.FieldRef{Name: "bytes", T: ir.Any}}, T: ir.Any}},
					{Name: "lo", Agg: &ir.AggCall{Func: minFn, Args: []ir.Expr{&ir.FieldRef{Name: "lat", T: ir.Any}}, T: ir.Any}},
					{Name: "hi", Agg: &ir.AggCall{Func: maxFn, Args: []ir.Expr{&ir.FieldRef{Name: "lat", T: ir.Any}}, T: ir.Any}},
				},
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		outer := got.Root.(*ir.Aggregate)
		if outer.Aggs[0].Agg.Func.Name != "sum" || outer.Aggs[1].Agg.Func.Name != "sum" ||
			outer.Aggs[2].Agg.Func.Name != "min" || outer.Aggs[3].Agg.Func.Name != "max" {
			t.Fatalf("outer aggs = %s", outer.Label())
		}
		nu := outer.Input.(*ir.Union)
		if nu.Mode != ir.UnionAll || len(nu.Sources) != 3 {
			t.Fatalf("union = %s, want UnionAll with 3 inputs", nu.Label())
		}
		for i, src := range nu.Sources {
			pa, ok := src.(*ir.Aggregate)
			if !ok || len(pa.Aggs) != 4 || pa.Aggs[0].Agg.Func.Name != "count" {
				t.Fatalf("branch %d = %s, want partial Aggregate", i, src.Label())
			}
			scan := pa.Input.(*ir.Scan)
			wantCols := []string{"_time", "bytes", "host", "lat"}
			if !slices.Equal(scan.Columns, wantCols) {
				t.Fatalf("branch %d scan.Columns = %v, want %v", i, scan.Columns, wantCols)
			}
		}
		if _, second := Optimize(got, Options{}); len(second) != 0 {
			t.Fatalf("second Optimize applied rules: %v", second)
		}
	})

	t.Run("non-mergeable avg is not pushed", func(t *testing.T) {
		u := &ir.Union{Mode: ir.UnionAll, Sources: []ir.Node{scanNode("a"), scanNode("b")}}
		plan := &ir.Plan{
			Root: &ir.Aggregate{
				Input: u,
				Aggs: []ir.NamedAgg{
					{Name: "a", Agg: &ir.AggCall{Func: avgFn, Args: []ir.Expr{&ir.FieldRef{Name: "x", T: ir.Any}}, T: ir.Float}},
				},
			},
		}
		got, _ := Optimize(plan, Options{})
		if err := ir.Validate(got); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		nu := got.Root.(*ir.Aggregate).Input.(*ir.Union)
		for i, src := range nu.Sources {
			if _, ok := src.(*ir.Scan); !ok {
				t.Fatalf("branch %d = %s, want unchanged Scan", i, src.Label())
			}
		}
	})
}

func TestColumnPruningThroughUnion(t *testing.T) {
	u := &ir.Union{Mode: ir.UnionAll, Sources: []ir.Node{scanNode("a"), scanNode("b")}}
	plan := &ir.Plan{
		Root: &ir.Project{Input: u, Names: []string{"host", "status"}},
	}
	got, _ := Optimize(plan, Options{})
	if err := ir.Validate(got); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	want := []string{"_time", "host", "status"}
	var scans int
	ir.WalkPlan(got.Root, func(n ir.Node) bool {
		if s, ok := n.(*ir.Scan); ok {
			scans++
			if !slices.Equal(s.Columns, want) {
				t.Fatalf("scan %s columns = %v, want %v", s.Label(), s.Columns, want)
			}
		}
		return true
	})
	if scans != 2 {
		t.Fatalf("scans = %d, want 2", scans)
	}
}
