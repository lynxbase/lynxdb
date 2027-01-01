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
			name: "field fuzzy and non-canonicalizable token regex are not pruned",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchFuzzy, Field: "Body", Pattern: "payment", Edits: 1},
				&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "pay[0-9]+"},
			),
		},
		{
			name:      "canonicalized prefix token regex is pruned",
			cond:      &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "pay.*"},
			wantPrune: []string{`SEARCH_PREFIX(Body, "pay")`},
		},
		{
			name:      "canonicalized token regex alternation is pruned",
			cond:      &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*|charg.*"},
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn") OR SEARCH_PREFIX(Body, "charg")`},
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

	t.Run("distinct_aggregate_exists_pushdown_and_dc_rewrite", func(t *testing.T) {
		innerScan := &ir.Scan{Sources: []ir.Source{{Name: "otel_logs"}}, Out: ir.OpenSchema()}
		innerProj := &ir.Project{Input: innerScan, Names: []string{"TraceId"}}
		existsSQ := &ir.Subquery{Mode: ir.SubqueryExists, Args: []ir.Expr{trace}, Plan: innerProj, T: ir.Bool}

		outerFilt := &ir.Filter{
			Input: scan,
			Cond:  &ir.Binary{Op: ir.OpNe, L: trace, R: ir.StringLit(""), T: ir.Bool},
		}
		distinctAgg := &ir.Aggregate{
			Input:          outerFilt,
			Groups:         []ir.NamedExpr{{Name: "TraceId", Expr: trace}},
			DropNullGroups: false,
		}
		topFilt := &ir.Filter{Input: distinctAgg, Cond: existsSQ}
		countAgg := &ir.Aggregate{
			Input: topFilt,
			Aggs:  []ir.NamedAgg{{Name: "count(*)", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: countAgg}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		outAgg, ok := optPlan.Root.(*ir.Aggregate)
		if !ok || len(outAgg.Aggs) != 1 || outAgg.Aggs[0].Agg.Func.Name != "distinct_count" {
			t.Fatalf("expected distinct_count rewrite, got:\n%s", ir.Render(optPlan))
		}
		if _, ok := outAgg.Input.(*ir.Filter); !ok {
			t.Fatalf("expected merged Filter under Aggregate, got:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("do_not_rewrite_nullable_distinct_count_star", func(t *testing.T) {
		distinctAgg := &ir.Aggregate{
			Input:          scan,
			Groups:         []ir.NamedExpr{{Name: "TraceId", Expr: trace}},
			DropNullGroups: false,
		}
		countAgg := &ir.Aggregate{
			Input: distinctAgg,
			Aggs:  []ir.NamedAgg{{Name: "count(*)", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: countAgg}, Options{})
		outAgg := optPlan.Root.(*ir.Aggregate)
		if outAgg.Aggs[0].Agg.Func.Name != "count" {
			t.Fatalf("nullable DISTINCT count(*) must not rewrite to distinct_count:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("do_not_rewrite_not_exists_over_nullable_distinct", func(t *testing.T) {
		innerProj := &ir.Project{Input: scan, Names: []string{"TraceId"}}
		notExists := &ir.Subquery{Mode: ir.SubqueryExists, Args: []ir.Expr{trace}, Plan: innerProj, Not: true, T: ir.Bool}
		distinctAgg := &ir.Aggregate{
			Input:          scan,
			Groups:         []ir.NamedExpr{{Name: "TraceId", Expr: trace}},
			DropNullGroups: false,
		}
		countAgg := &ir.Aggregate{
			Input: &ir.Filter{Input: distinctAgg, Cond: notExists},
			Aggs:  []ir.NamedAgg{{Name: "count(*)", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: countAgg}, Options{})
		outAgg := optPlan.Root.(*ir.Aggregate)
		if outAgg.Aggs[0].Agg.Func.Name != "count" {
			t.Fatalf("NOT EXISTS over nullable DISTINCT must not rewrite to distinct_count:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("rewrite_count_col_over_nullable_distinct", func(t *testing.T) {
		distinctAgg := &ir.Aggregate{
			Input:          scan,
			Groups:         []ir.NamedExpr{{Name: "TraceId", Expr: trace}},
			DropNullGroups: false,
		}
		countAgg := &ir.Aggregate{
			Input: distinctAgg,
			Aggs:  []ir.NamedAgg{{Name: "count(TraceId)", Agg: &ir.AggCall{Func: ir.MustFunc("count"), Args: []ir.Expr{trace}, T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: countAgg}, Options{})
		outAgg := optPlan.Root.(*ir.Aggregate)
		if outAgg.Aggs[0].Agg.Func.Name != "distinct_count" {
			t.Fatalf("count(col) over DISTINCT should rewrite to distinct_count:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("do_not_rewrite_when_project_drops_non_null_filtered_col", func(t *testing.T) {
		filtered := &ir.Filter{
			Input: scan,
			Cond:  &ir.Binary{Op: ir.OpEq, L: trace, R: ir.StringLit("abc"), T: ir.Bool},
		}
		dropped := &ir.Project{Input: filtered, Names: []string{"ServiceName"}}
		distinctAgg := &ir.Aggregate{
			Input:          dropped,
			Groups:         []ir.NamedExpr{{Name: "TraceId", Expr: trace}},
			DropNullGroups: false,
		}
		countAgg := &ir.Aggregate{
			Input: distinctAgg,
			Aggs:  []ir.NamedAgg{{Name: "count(*)", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: countAgg}, Options{})
		outAgg := optPlan.Root.(*ir.Aggregate)
		if outAgg.Aggs[0].Agg.Func.Name != "count" {
			t.Fatalf("dropped column becomes NULL and must not rewrite to distinct_count:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("do_not_rewrite_count_null_or_const_expr_matching_group_alias", func(t *testing.T) {
		for _, tc := range []struct {
			alias string
			arg   ir.Expr
		}{
			{alias: "NULL", arg: ir.NullLit()},
			{alias: "(1) + (1)", arg: &ir.Binary{Op: ir.OpAdd, L: ir.IntLit(1), R: ir.IntLit(1), T: ir.Int}},
		} {
			distinctAgg := &ir.Aggregate{
				Input:          scan,
				Groups:         []ir.NamedExpr{{Name: tc.alias, Expr: trace}},
				DropNullGroups: false,
			}
			countAgg := &ir.Aggregate{
				Input: distinctAgg,
				Aggs:  []ir.NamedAgg{{Name: "c", Agg: &ir.AggCall{Func: ir.MustFunc("count"), Args: []ir.Expr{tc.arg}, T: ir.Int}}},
			}
			optPlan, _ := Optimize(&ir.Plan{Root: countAgg}, Options{})
			outAgg, ok := optPlan.Root.(*ir.Aggregate)
			if !ok || outAgg.Aggs[0].Agg.Func.Name != "count" {
				t.Fatalf("alias=%q arg=%s must not rewrite to distinct_count:\n%s", tc.alias, tc.arg, ir.Render(optPlan))
			}
		}
	})

	t.Run("key_filter_pushdown_guards_canonicalization_sensitive_predicates", func(t *testing.T) {
		xRef := &ir.FieldRef{Name: "x", T: ir.Any}
		addOneEq := &ir.Binary{
			Op: ir.OpEq,
			L:  &ir.Binary{Op: ir.OpAdd, L: xRef, R: ir.IntLit(1), T: ir.Any},
			R:  ir.IntLit((1 << 53) + 1),
			T:  ir.Bool,
		}
		lengthEq := &ir.Binary{
			Op: ir.OpEq,
			L:  &ir.Call{Func: ir.MustFunc("length"), Args: []ir.Expr{xRef}, T: ir.Int},
			R:  ir.IntLit(3),
			T:  ir.Bool,
		}
		typeofCall := &ir.Binary{
			Op: ir.OpEq,
			L:  &ir.Call{Func: ir.MustFunc("typeof"), Args: []ir.Expr{xRef}, T: ir.String},
			R:  ir.StringLit("int"),
			T:  ir.Bool,
		}
		for _, cond := range []ir.Expr{addOneEq, lengthEq, typeofCall} {
			aggPlan := &ir.Plan{
				Root: &ir.Filter{
					Input: &ir.Aggregate{
						Input:  scan,
						Groups: []ir.NamedExpr{{Name: "x", Expr: xRef}},
						Aggs:   []ir.NamedAgg{{Name: "n", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
					},
					Cond: cond,
				},
			}
			optAgg, _ := Optimize(aggPlan, Options{})
			if _, ok := optAgg.Root.(*ir.Filter); !ok {
				t.Fatalf("unproven key filter %s must stay above Aggregate:\n%s", cond, ir.Render(optAgg))
			}

			dedupPlan := &ir.Plan{
				Root: &ir.Filter{
					Input: &ir.Dedup{Input: scan, Keys: []ir.Expr{xRef}, Count: 1, Nulls: ir.DedupNullGroups},
					Cond:  cond,
				},
			}
			optDedup, _ := Optimize(dedupPlan, Options{})
			if _, ok := optDedup.Root.(*ir.Filter); !ok {
				t.Fatalf("unproven key filter %s must stay above Dedup:\n%s", cond, ir.Render(optDedup))
			}
		}

		// With proven PureInt stats, deterministic arithmetic key filters push
		// below Aggregate and Dedup while typeof remains above.
		pureIntOpts := Options{
			ColumnStats: func(_ *ir.Scan, col string) (ColumnStats, bool) {
				if col == "x" {
					return ColumnStats{PureInt: true, MaxRows: 10, MinInt: 0, MaxInt: 1 << 54}, true
				}
				return ColumnStats{}, false
			},
		}
		optAggPure, _ := Optimize(&ir.Plan{
			Root: &ir.Filter{
				Input: &ir.Aggregate{
					Input:  scan,
					Groups: []ir.NamedExpr{{Name: "x", Expr: xRef}},
					Aggs:   []ir.NamedAgg{{Name: "n", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
				},
				Cond: addOneEq,
			},
		}, pureIntOpts)
		if _, ok := optAggPure.Root.(*ir.Aggregate); !ok {
			t.Fatalf("proven PureInt arithmetic filter should push below Aggregate:\n%s", ir.Render(optAggPure))
		}

		optTypeofPure, _ := Optimize(&ir.Plan{
			Root: &ir.Filter{
				Input: &ir.Aggregate{
					Input:  scan,
					Groups: []ir.NamedExpr{{Name: "x", Expr: xRef}},
					Aggs:   []ir.NamedAgg{{Name: "n", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
				},
				Cond: typeofCall,
			},
		}, pureIntOpts)
		if _, ok := optTypeofPure.Root.(*ir.Filter); !ok {
			t.Fatalf("typeof must never push below Aggregate:\n%s", ir.Render(optTypeofPure))
		}
	})
}
