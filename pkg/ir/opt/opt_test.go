package opt

import (
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestPruneScanFieldSearches(t *testing.T) {
	cases := []struct {
		name      string
		cond      ir.Expr
		wantPrune []string
	}{
		{
			name:      "field word",
			cond:      &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "payment"},
			wantPrune: []string{`SEARCH_WORD(Body, "payment")`},
		},
		{
			name:      "field phrase",
			cond:      &ir.Search{Mode: ir.SearchPhrase, Field: "Body", Pattern: "failed order"},
			wantPrune: []string{`SEARCH_PHRASE(Body, "failed order")`},
		},
		{
			name: "field word disjunction on same field",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "WARN"},
				R:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "ERROR"},
				T:  ir.Bool,
			},
			wantPrune: []string{`SEARCH_WORD(level, "WARN") OR SEARCH_WORD(level, "ERROR")`},
		},
		{
			name: "field word disjunction across different fields is not pruned",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "WARN"},
				R:  &ir.Search{Mode: ir.SearchWord, Field: "host", Pattern: "web"},
				T:  ir.Bool,
			},
		},
		{
			name: "field fuzzy and token regex are not pruned",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchFuzzy, Field: "Body", Pattern: "payment", Edits: 1},
				&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "pay.*"},
			),
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plan := &ir.Plan{
				Root: &ir.Filter{
					Input: &ir.Scan{Out: ir.OpenSchema(ir.Column{Name: "_raw", Type: ir.String})},
					Cond:  c.cond,
				},
			}
			optPlan, _ := Optimize(plan, Options{})
			f := optPlan.Root.(*ir.Filter)
			scan := f.Input.(*ir.Scan)
			var got []string
			for _, p := range scan.Prune {
				got = append(got, p.String())
			}
			if !slices.Equal(got, c.wantPrune) {
				t.Fatalf("prune = %v, want %v", got, c.wantPrune)
			}
		})
	}
}

func TestColumnPruningNestedObjectProjectAndRename(t *testing.T) {
	baseScan := func() *ir.Scan {
		return &ir.Scan{Out: ir.OpenSchema()}
	}

	t.Run("member read above object projection", func(t *testing.T) {
		plan := &ir.Plan{
			Root: &ir.Aggregate{
				Input: &ir.Filter{
					Input: &ir.Project{Input: baseScan(), Names: []string{"http"}},
					Cond: &ir.Binary{
						Op: ir.OpEq,
						L:  &ir.FieldRef{Name: "http.status", T: ir.Any},
						R:  ir.IntLit(200),
						T:  ir.Bool,
					},
				},
			},
		}
		optPlan, _ := Optimize(plan, Options{})
		var scan *ir.Scan
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if s, ok := n.(*ir.Scan); ok {
				scan = s
			}
			return true
		})
		want := []string{"_time", "http.status"}
		if !slices.Equal(scan.Columns, want) {
			t.Fatalf("scan.Columns = %v, want %v", scan.Columns, want)
		}
	})

	t.Run("object read above member projection", func(t *testing.T) {
		plan := &ir.Plan{
			Root: &ir.Aggregate{
				Input:  &ir.Project{Input: baseScan(), Names: []string{"http.status", "host"}},
				Groups: []ir.NamedExpr{{Name: "http", Expr: &ir.FieldRef{Name: "http", T: ir.Object}}},
			},
		}
		optPlan, _ := Optimize(plan, Options{})
		var scan *ir.Scan
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if s, ok := n.(*ir.Scan); ok {
				scan = s
			}
			return true
		})
		want := []string{"_time", "http.status"}
		if !slices.Equal(scan.Columns, want) {
			t.Fatalf("scan.Columns = %v, want %v", scan.Columns, want)
		}
	})

	t.Run("member read above object rename", func(t *testing.T) {
		plan := &ir.Plan{
			Root: &ir.Aggregate{
				Input: &ir.RenameColumns{
					Input:   baseScan(),
					Renames: []ir.Rename{{From: "reply", To: "r"}},
				},
				Groups: []ir.NamedExpr{{Name: "u", Expr: &ir.FieldRef{Name: "r.parent.uri", T: ir.Any}}},
			},
		}
		optPlan, _ := Optimize(plan, Options{})
		var scan *ir.Scan
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if s, ok := n.(*ir.Scan); ok {
				scan = s
			}
			return true
		})
		want := []string{"_time", "reply.parent.uri"}
		if !slices.Equal(scan.Columns, want) {
			t.Fatalf("scan.Columns = %v, want %v", scan.Columns, want)
		}
	})
}

func TestPruneUnreferencedAggregates(t *testing.T) {
	baseScan := func() *ir.Scan {
		return &ir.Scan{Out: ir.OpenSchema()}
	}
	countAgg := func() *ir.AggCall {
		return &ir.AggCall{Func: &ir.Func{Name: "count", Kind: ir.AggregateFunc}, T: ir.Int}
	}
	sumAgg := func(col string) *ir.AggCall {
		return &ir.AggCall{Func: &ir.Func{Name: "sum", Kind: ir.AggregateFunc}, Args: []ir.Expr{&ir.FieldRef{Name: col, T: ir.Any}}, T: ir.Float}
	}

	t.Run("drops all aggs when downstream project keeps only group key", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input:  baseScan(),
			Groups: []ir.NamedExpr{{Name: "TraceId", Expr: &ir.FieldRef{Name: "TraceId", T: ir.Any}}},
			Aggs: []ir.NamedAgg{
				{Name: "c", Agg: countAgg()},
				{Name: "s", Agg: sumAgg("Duration")},
			},
		}
		plan := &ir.Plan{
			Root: &ir.Project{
				Input: &ir.Project{Input: agg, Names: []string{"c", "s", "TraceId"}},
				Names: []string{"TraceId"},
			},
		}
		optPlan, _ := Optimize(plan, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		var gotAgg *ir.Aggregate
		var gotScan *ir.Scan
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			switch x := n.(type) {
			case *ir.Aggregate:
				gotAgg = x
			case *ir.Scan:
				gotScan = x
			}
			return true
		})
		if len(gotAgg.Aggs) != 0 {
			t.Fatalf("Aggs = %v, want empty", gotAgg.Aggs)
		}
		wantCols := []string{"TraceId", "_time"}
		if !slices.Equal(gotScan.Columns, wantCols) {
			t.Fatalf("scan.Columns = %v, want %v", gotScan.Columns, wantCols)
		}
	})

	t.Run("keeps agg referenced by filter and drops unused sibling agg", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input:  baseScan(),
			Groups: []ir.NamedExpr{{Name: "TraceId", Expr: &ir.FieldRef{Name: "TraceId", T: ir.Any}}},
			Aggs: []ir.NamedAgg{
				{Name: "c", Agg: countAgg()},
				{Name: "s", Agg: sumAgg("Duration")},
			},
		}
		plan := &ir.Plan{
			Root: &ir.Project{
				Input: &ir.Filter{
					Input: agg,
					Cond:  &ir.Binary{Op: ir.OpGt, L: &ir.FieldRef{Name: "c", T: ir.Int}, R: ir.IntLit(1), T: ir.Bool},
				},
				Names: []string{"TraceId"},
			},
		}
		optPlan, _ := Optimize(plan, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if x, ok := n.(*ir.Aggregate); ok {
				gotAgg = x
			}
			return true
		})
		if len(gotAgg.Aggs) != 1 || gotAgg.Aggs[0].Name != "c" {
			t.Fatalf("Aggs = %v, want only c", gotAgg.Aggs)
		}
	})

	t.Run("does not prune ungrouped aggregate", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input: baseScan(),
			Aggs:  []ir.NamedAgg{{Name: "c", Agg: countAgg()}},
		}
		plan := &ir.Plan{
			Root: &ir.Project{Input: agg, Names: []string{"c"}},
		}
		optPlan, _ := Optimize(plan, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if x, ok := n.(*ir.Aggregate); ok {
				gotAgg = x
			}
			return true
		})
		if len(gotAgg.Aggs) != 1 {
			t.Fatalf("ungrouped Aggs = %d, want 1", len(gotAgg.Aggs))
		}
	})
}

func TestDedupFilterPushdownAndCountRewrite(t *testing.T) {
	trace := &ir.FieldRef{Name: "TraceId", T: ir.String}
	other := &ir.FieldRef{Name: "ServiceName", T: ir.String}
	scan := &ir.Scan{Sources: []ir.Source{{Name: "otel_logs"}}, Out: ir.OpenSchema()}

	t.Run("push_key_filter_and_rewrite_count", func(t *testing.T) {
		dedup := &ir.Dedup{Input: scan, Keys: []ir.Expr{trace}, Count: 1, Nulls: ir.DedupDropNulls}
		filt := &ir.Filter{Input: dedup, Cond: &ir.Binary{Op: ir.OpEq, L: trace, R: ir.StringLit("abc"), T: ir.Bool}}
		agg := &ir.Aggregate{
			Input: filt,
			Aggs:  []ir.NamedAgg{{Name: "count()", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		outAgg, ok := optPlan.Root.(*ir.Aggregate)
		if !ok || len(outAgg.Aggs) != 1 || outAgg.Aggs[0].Agg.Func.Name != "distinct_count" {
			t.Fatalf("expected distinct_count rewrite, got:\n%s", ir.Render(optPlan))
		}
		if _, ok := outAgg.Input.(*ir.Filter); !ok {
			t.Fatalf("expected pushed Filter under Aggregate, got:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("do_not_push_non_key_filter", func(t *testing.T) {
		dedup := &ir.Dedup{Input: scan, Keys: []ir.Expr{trace}, Count: 1, Nulls: ir.DedupDropNulls}
		filt := &ir.Filter{Input: dedup, Cond: &ir.Binary{Op: ir.OpEq, L: other, R: ir.StringLit("pay"), T: ir.Bool}}
		optPlan, _ := Optimize(&ir.Plan{Root: filt}, Options{})
		if _, ok := optPlan.Root.(*ir.Filter); !ok {
			t.Fatalf("non-key filter should stay above Dedup:\n%s", ir.Render(optPlan))
		}
		if _, ok := optPlan.Root.(*ir.Filter).Input.(*ir.Dedup); !ok {
			t.Fatalf("expected Dedup below Filter:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("do_not_rewrite_keep_nulls_or_consecutive", func(t *testing.T) {
		for _, d := range []*ir.Dedup{
			{Input: scan, Keys: []ir.Expr{trace}, Count: 1, Nulls: ir.DedupKeepNulls},
			{Input: scan, Keys: []ir.Expr{trace}, Count: 1, Consecutive: true, Nulls: ir.DedupDropNulls},
			{Input: scan, Keys: []ir.Expr{trace}, Count: 2, Nulls: ir.DedupDropNulls},
		} {
			agg := &ir.Aggregate{
				Input: d,
				Aggs:  []ir.NamedAgg{{Name: "count()", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
			}
			optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{})
			outAgg := optPlan.Root.(*ir.Aggregate)
			if outAgg.Aggs[0].Agg.Func.Name != "count" {
				t.Fatalf("unexpected rewrite for %s:\n%s", d.Label(), ir.Render(optPlan))
			}
		}
	})
}
