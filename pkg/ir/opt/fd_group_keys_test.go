package opt

import (
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestPruneFDGroupKeysOffsets(t *testing.T) {
	scan := &ir.Scan{Sources: []ir.Source{{Name: "events"}}, Out: ir.OpenSchema()}
	id := &ir.FieldRef{Name: "entity_id", T: ir.Any}
	countAgg := ir.NamedAgg{Name: "c", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}
	pureIntStats := boundedIntStats(map[string]ColumnStats{
		"entity_id": {PureInt: true, MaxRows: 100_000_000, MinInt: 0, MaxInt: 1 << 32},
	})

	t.Run("unhinted_dynamic_column_does_not_prune_arithmetic_fd", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input: scan,
			Groups: []ir.NamedExpr{
				{Name: "entity_id", Expr: id},
				{Name: "entity_id + 1", Expr: &ir.Binary{Op: ir.OpAdd, L: id, R: ir.IntLit(1), T: ir.Any}},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "prune-fd-group-keys" }) {
			t.Fatalf("must not prune arithmetic FD on unhinted dynamic column:\n%s", ir.Render(optPlan))
		}
	})

	t.Run("duplicate_bare_key_still_prunes_without_stats", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input: scan,
			Groups: []ir.NamedExpr{
				{Name: "k1", Expr: id},
				{Name: "k2", Expr: id},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if !slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "prune-fd-group-keys" }) {
			t.Fatalf("expected duplicate bare key to prune, got %v", applied)
		}
	})

	t.Run("sql_offset_keys", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input: scan,
			Groups: []ir.NamedExpr{
				{Name: "entity_id", Expr: id},
				{Name: "entity_id - 1", Expr: &ir.Binary{Op: ir.OpSub, L: id, R: ir.IntLit(1), T: ir.Any}},
				{Name: "entity_id - 2", Expr: &ir.Binary{Op: ir.OpSub, L: id, R: ir.IntLit(2), T: ir.Any}},
				{Name: "entity_id - 3", Expr: &ir.Binary{Op: ir.OpSub, L: id, R: ir.IntLit(3), T: ir.Any}},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		top := &ir.TopN{
			Input: agg,
			Keys:  []ir.SortKey{{Expr: &ir.FieldRef{Name: "c", T: ir.Int}, Desc: true}},
			Count: 10,
		}
		optPlan, applied := Optimize(&ir.Plan{Root: top}, Options{ColumnStats: pureIntStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		if !slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "prune-fd-group-keys" && a.Count == 1 }) {
			t.Fatalf("expected prune-fd-group-keys to fire once, got %v", applied)
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if a, ok := n.(*ir.Aggregate); ok {
				gotAgg = a
			}
			return true
		})
		if len(gotAgg.Groups) != 1 || gotAgg.Groups[0].Name != "entity_id" {
			t.Fatalf("expected 1 group key entity_id, got %v:\n%s", gotAgg.Groups, ir.Render(optPlan))
		}
		wantNames := []string{"entity_id", "entity_id - 1", "entity_id - 2", "entity_id - 3", "c"}
		if !slices.Equal(optPlan.Schema().Names(), wantNames) {
			t.Fatalf("names = %v, want %v", optPlan.Schema().Names(), wantNames)
		}
	})

	t.Run("ppl_drops_dead_pre_agg_compute", func(t *testing.T) {
		comp := &ir.Compute{
			Input: scan,
			Assigns: []ir.Assign{
				{Name: "x1", Expr: &ir.Binary{Op: ir.OpSub, L: id, R: ir.IntLit(1), T: ir.Any}},
				{Name: "x2", Expr: &ir.Binary{Op: ir.OpSub, L: id, R: ir.IntLit(2), T: ir.Any}},
				{Name: "x3", Expr: &ir.Binary{Op: ir.OpSub, L: id, R: ir.IntLit(3), T: ir.Any}},
			},
		}
		agg := &ir.Aggregate{
			Input: comp,
			Groups: []ir.NamedExpr{
				{Name: "entity_id", Expr: id},
				{Name: "x1", Expr: &ir.FieldRef{Name: "x1", T: ir.Any}},
				{Name: "x2", Expr: &ir.FieldRef{Name: "x2", T: ir.Any}},
				{Name: "x3", Expr: &ir.FieldRef{Name: "x3", T: ir.Any}},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		optPlan, applied := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: pureIntStats})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		if !slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "prune-fd-group-keys" }) {
			t.Fatalf("expected prune-fd-group-keys to fire, got %v", applied)
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if a, ok := n.(*ir.Aggregate); ok {
				gotAgg = a
			}
			return true
		})
		if len(gotAgg.Groups) != 1 || gotAgg.Groups[0].Name != "entity_id" {
			t.Fatalf("expected 1 group key entity_id, got %v", gotAgg.Groups)
		}
		if _, ok := gotAgg.Input.(*ir.Scan); !ok {
			t.Fatalf("expected dead pre-agg Compute to be removed, got %T:\n%s", gotAgg.Input, ir.Render(optPlan))
		}
		wantNames := []string{"entity_id", "x1", "x2", "x3", "c"}
		if !slices.Equal(optPlan.Schema().Names(), wantNames) {
			t.Fatalf("names = %v, want %v", optPlan.Schema().Names(), wantNames)
		}
	})
}

func TestPruneFDGroupKeysComplexAndGuards(t *testing.T) {
	scan := &ir.Scan{Sources: []ir.Source{{Name: "t"}}, Out: ir.OpenSchema()}
	a := &ir.FieldRef{Name: "a", T: ir.Any}
	b := &ir.FieldRef{Name: "b", T: ir.Any}
	s := &ir.FieldRef{Name: "s", T: ir.Any}
	m := &ir.FieldRef{Name: "m", T: ir.Any}
	countAgg := ir.NamedAgg{Name: "c", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}
	statsFn := boundedIntStats(map[string]ColumnStats{
		"a": {PureInt: true, MaxRows: 1000, MinInt: -100, MaxInt: 100},
		"b": {PureInt: true, MaxRows: 1000, MinInt: -100, MaxInt: 100},
		"s": {PureString: true, MaxRows: 1000},
	})

	t.Run("reversed_order_and_chained_fds", func(t *testing.T) {
		comp := &ir.Compute{
			Input: scan,
			Assigns: []ir.Assign{
				{Name: "x1", Expr: &ir.Binary{Op: ir.OpSub, L: a, R: ir.IntLit(1), T: ir.Any}},
				{Name: "x2", Expr: &ir.Binary{Op: ir.OpSub, L: &ir.FieldRef{Name: "x1", T: ir.Any}, R: ir.IntLit(1), T: ir.Any}},
				{Name: "x3", Expr: &ir.Binary{Op: ir.OpSub, L: &ir.FieldRef{Name: "x2", T: ir.Any}, R: ir.IntLit(1), T: ir.Any}},
			},
		}
		agg := &ir.Aggregate{
			Input: comp,
			Groups: []ir.NamedExpr{
				{Name: "x3", Expr: &ir.FieldRef{Name: "x3", T: ir.Any}},
				{Name: "x2", Expr: &ir.FieldRef{Name: "x2", T: ir.Any}},
				{Name: "x1", Expr: &ir.FieldRef{Name: "x1", T: ir.Any}},
				{Name: "a", Expr: a},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: statsFn})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if x, ok := n.(*ir.Aggregate); ok {
				gotAgg = x
			}
			return true
		})
		if len(gotAgg.Groups) != 1 || gotAgg.Groups[0].Name != "a" {
			t.Fatalf("expected 1 group key a, got %v:\n%s", gotAgg.Groups, ir.Render(optPlan))
		}
		wantNames := []string{"x3", "x2", "x1", "a", "c"}
		if !slices.Equal(optPlan.Schema().Names(), wantNames) {
			t.Fatalf("names = %v, want %v", optPlan.Schema().Names(), wantNames)
		}
	})

	t.Run("multi_column_and_composite_fd", func(t *testing.T) {
		sumAB := &ir.Binary{Op: ir.OpAdd, L: a, R: b, T: ir.Any}
		agg := &ir.Aggregate{
			Input: scan,
			Groups: []ir.NamedExpr{
				{Name: "a", Expr: a},
				{Name: "b", Expr: b},
				{Name: "ab", Expr: sumAB},
				{Name: "ab2", Expr: &ir.Binary{Op: ir.OpMul, L: sumAB, R: ir.IntLit(2), T: ir.Any}},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: statsFn})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		var gotAgg *ir.Aggregate
		ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
			if x, ok := n.(*ir.Aggregate); ok {
				gotAgg = x
			}
			return true
		})
		if len(gotAgg.Groups) != 2 {
			t.Fatalf("expected 2 group keys (a, b), got %v:\n%s", gotAgg.Groups, ir.Render(optPlan))
		}
	})

	t.Run("wildcard_char_in_group_name_uses_drop_project", func(t *testing.T) {
		agg := &ir.Aggregate{
			Input: scan,
			Groups: []ir.NamedExpr{
				{Name: "a * 2", Expr: &ir.Binary{Op: ir.OpMul, L: a, R: ir.IntLit(2), T: ir.Any}},
				{Name: "a", Expr: a},
			},
			Aggs: []ir.NamedAgg{countAgg},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{ColumnStats: statsFn})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v\n%s", err, ir.Render(optPlan))
		}
		prj, ok := optPlan.Root.(*ir.Project)
		if !ok || !prj.Drop || hasPattern(prj.Names) {
			t.Fatalf("expected drop-mode Project without wildcard patterns, got:\n%s", ir.Render(optPlan))
		}
		wantNames := []string{"a * 2", "a", "c"}
		if !slices.Equal(optPlan.Schema().Names(), wantNames) {
			t.Fatalf("names = %v, want %v", optPlan.Schema().Names(), wantNames)
		}
	})

	t.Run("guards_prevent_unsafe_pruning", func(t *testing.T) {
		randFunc := ir.MustFunc("rand")
		typeofFunc := ir.MustFunc("typeof")
		isNullFunc := ir.MustFunc("is_null")
		nowFunc := ir.MustFunc("now")
		toNumberFunc := ir.MustFunc("tonumber")

		guardPlans := []struct {
			name string
			root ir.Node
		}{
			{
				name: "drop_null_groups",
				root: &ir.Aggregate{
					Input:          scan,
					DropNullGroups: true,
					Groups: []ir.NamedExpr{
						{Name: "a", Expr: a},
						{Name: "a1", Expr: &ir.Binary{Op: ir.OpSub, L: a, R: ir.IntLit(1), T: ir.Any}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "mixed_or_float_column",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "m", Expr: m},
						{Name: "m1", Expr: &ir.Binary{Op: ir.OpAdd, L: m, R: ir.IntLit(1), T: ir.Any}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "string_column_in_arithmetic",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "s", Expr: s},
						{Name: "s1", Expr: &ir.Binary{Op: ir.OpSub, L: s, R: ir.IntLit(1), T: ir.Any}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "string_column_tonumber_may_emit_whole_float",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "s", Expr: s},
						{Name: "n", Expr: &ir.Call{Func: toNumberFunc, Args: []ir.Expr{s}, T: ir.Any}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "volatile_rand",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "a", Expr: a},
						{Name: "r", Expr: &ir.Binary{Op: ir.OpAdd, L: a, R: &ir.Call{Func: randFunc, T: ir.Float}, T: ir.Float}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "query_constant_now",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "a", Expr: a},
						{Name: "t", Expr: &ir.Call{Func: nowFunc, T: ir.Timestamp}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "rep_sensitive_typeof",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "a", Expr: a},
						{Name: "ty", Expr: &ir.Call{Func: typeofFunc, Args: []ir.Expr{a}, T: ir.String}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "rep_sensitive_is_null",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "a", Expr: a},
						{Name: "n", Expr: &ir.Call{Func: isNullFunc, Args: []ir.Expr{a}, T: ir.Bool}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "constant_key_untouched",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "one", Expr: ir.IntLit(1)},
						{Name: "a", Expr: a},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "depends_on_non_group_col",
				root: &ir.Aggregate{
					Input: scan,
					Groups: []ir.NamedExpr{
						{Name: "a", Expr: a},
						{Name: "ab", Expr: &ir.Binary{Op: ir.OpAdd, L: a, R: b, T: ir.Any}},
					},
					Aggs: []ir.NamedAgg{countAgg},
				},
			},
			{
				name: "chart_series_child",
				root: &ir.ChartSeries{
					Input: &ir.Aggregate{
						Input: scan,
						Groups: []ir.NamedExpr{
							{Name: "a", Expr: a},
							{Name: "a1", Expr: &ir.Binary{Op: ir.OpSub, L: a, R: ir.IntLit(1), T: ir.Any}},
						},
						Aggs: []ir.NamedAgg{countAgg},
					},
					Series: "a1",
					Value:  "c",
				},
			},
		}

		for _, tc := range guardPlans {
			t.Run(tc.name, func(t *testing.T) {
				optPlan, applied := Optimize(&ir.Plan{Root: tc.root}, Options{ColumnStats: statsFn})
				if err := ir.Validate(optPlan); err != nil {
					t.Fatalf("Validate: %v", err)
				}
				if slices.ContainsFunc(applied, func(a Applied) bool { return a.Rule == "prune-fd-group-keys" }) {
					t.Fatalf("%s should not prune group keys:\n%s", tc.name, ir.Render(optPlan))
				}
			})
		}
	})
}
