package opt

import (
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func findScans(root ir.Node) []*ir.Scan {
	var scans []*ir.Scan
	ir.WalkPlan(root, func(n ir.Node) bool {
		if s, ok := n.(*ir.Scan); ok {
			scans = append(scans, s)
		}
		return true
	})
	return scans
}

func scanByName(t *testing.T, root ir.Node, name string) *ir.Scan {
	t.Helper()
	for _, s := range findScans(root) {
		if len(s.Sources) == 1 && s.Sources[0].Name == name {
			return s
		}
	}
	t.Fatalf("scan %q not found in:\n%s", name, ir.Render(&ir.Plan{Root: root}))
	return nil
}

func TestPruneJoinAndLookup(t *testing.T) {
	otelScan := func() *ir.Scan {
		return &ir.Scan{Sources: []ir.Source{{Name: "otel_logs"}}, Out: ir.OpenSchema()}
	}
	tiersScan := func() *ir.Scan {
		return &ir.Scan{Sources: []ir.Source{{Name: "service_tiers"}}, Out: ir.OpenSchema()}
	}
	countAgg := func() *ir.AggCall {
		return &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}
	}

	t.Run("sql qualified left join prunes wide left scan", func(t *testing.T) {
		j := &ir.Join{
			Left:           otelScan(),
			Right:          tiersScan(),
			Kind:           ir.JoinLeft,
			LeftKeys:       []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
			RightKeys:      []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
			Collision:      ir.CollisionLeft,
			LeftQualifier:  "l",
			RightQualifier: "t",
		}
		agg := &ir.Aggregate{
			Input:  j,
			Groups: []ir.NamedExpr{{Name: "tier", Expr: &ir.FieldRef{Name: "t.tier", T: ir.Any}}},
			Aggs:   []ir.NamedAgg{{Name: "cnt", Agg: countAgg()}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		left := scanByName(t, optPlan.Root, "otel_logs")
		right := scanByName(t, optPlan.Root, "service_tiers")
		if want := []string{"ServiceName", "_time"}; !slices.Equal(left.Columns, want) {
			t.Fatalf("left.Columns = %v, want %v", left.Columns, want)
		}
		if want := []string{"ServiceName", "_time", "tier"}; !slices.Equal(right.Columns, want) {
			t.Fatalf("right.Columns = %v, want %v", right.Columns, want)
		}
	})

	t.Run("ppl lookup replace and append prune left and right scans", func(t *testing.T) {
		for _, mode := range []string{"replace", "append"} {
			t.Run(mode, func(t *testing.T) {
				right := ir.Node(&ir.Project{Input: tiersScan(), Names: []string{"ServiceName", "tier"}})
				right = &ir.RenameColumns{Input: right, Renames: []ir.Rename{{From: "tier", To: "__lookup_0"}}}
				right = &ir.Compute{Input: right, Assigns: []ir.Assign{{Name: "__lookup_match", Expr: ir.BoolLit(true)}}}
				j := &ir.Join{
					Left:       otelScan(),
					Right:      right,
					Kind:       ir.JoinLeft,
					MaxMatches: 1,
					Collision:  ir.CollisionLeft,
					LeftKeys:   []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
					RightKeys:  []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
				}
				var assignExpr ir.Expr
				if mode == "append" {
					assignExpr = &ir.Call{
						Func: ir.MustFunc("coalesce"),
						Args: []ir.Expr{&ir.FieldRef{Name: "tier", T: ir.Any}, &ir.FieldRef{Name: "__lookup_0", T: ir.Any}},
						T:    ir.Any,
					}
				} else {
					matched := &ir.Unary{
						Op: ir.OpNot,
						X:  &ir.Call{Func: ir.MustFunc("is_null"), Args: []ir.Expr{&ir.FieldRef{Name: "__lookup_match", T: ir.Bool}}, T: ir.Bool},
						T:  ir.Bool,
					}
					assignExpr = &ir.Case{
						Whens: []ir.When{{Cond: matched, Then: &ir.FieldRef{Name: "__lookup_0", T: ir.Any}}},
						Else:  &ir.FieldRef{Name: "tier", T: ir.Any},
						T:     ir.Any,
					}
				}
				root := ir.Node(&ir.Compute{Input: j, Assigns: []ir.Assign{{Name: "tier", Expr: assignExpr}}})
				root = &ir.Project{Input: root, Names: []string{"__lookup_0", "__lookup_match"}, Drop: true}
				root = &ir.Aggregate{
					Input:  root,
					Groups: []ir.NamedExpr{{Name: "tier", Expr: &ir.FieldRef{Name: "tier", T: ir.Any}}},
					Aggs:   []ir.NamedAgg{{Name: "cnt", Agg: countAgg()}},
				}
				optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
				if err := ir.Validate(optPlan); err != nil {
					t.Fatal(err)
				}
				left := scanByName(t, optPlan.Root, "otel_logs")
				rightScan := scanByName(t, optPlan.Root, "service_tiers")
				// Left keeps tier (in case left has an existing tier on unmatched rows)
				// and excludes synthetic __lookup_* columns.
				if want := []string{"ServiceName", "_time", "tier"}; !slices.Equal(left.Columns, want) {
					t.Fatalf("left.Columns = %v, want %v", left.Columns, want)
				}
				if want := []string{"ServiceName", "_time", "tier"}; !slices.Equal(rightScan.Columns, want) {
					t.Fatalf("right.Columns = %v, want %v", rightScan.Columns, want)
				}
			})
		}
	})

	t.Run("semi join only requests key columns from right", func(t *testing.T) {
		j := &ir.Join{
			Left:      otelScan(),
			Right:     tiersScan(),
			Kind:      ir.JoinSemi,
			LeftKeys:  []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
			RightKeys: []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
		}
		root := &ir.Project{Input: j, Names: []string{"Body"}}
		optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		left := scanByName(t, optPlan.Root, "otel_logs")
		right := scanByName(t, optPlan.Root, "service_tiers")
		if want := []string{"Body", "ServiceName", "_time"}; !slices.Equal(left.Columns, want) {
			t.Fatalf("left.Columns = %v, want %v", left.Columns, want)
		}
		if want := []string{"ServiceName", "_time"}; !slices.Equal(right.Columns, want) {
			t.Fatalf("right.Columns = %v, want %v", right.Columns, want)
		}
	})

	t.Run("join with residual cond includes cond columns", func(t *testing.T) {
		j := &ir.Join{
			Left:           otelScan(),
			Right:          tiersScan(),
			Kind:           ir.JoinInner,
			LeftKeys:       []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
			RightKeys:      []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
			Cond:           &ir.Binary{Op: ir.OpGt, L: &ir.FieldRef{Name: "l.SeverityNumber", T: ir.Any}, R: &ir.FieldRef{Name: "t.min_sev", T: ir.Any}, T: ir.Bool},
			LeftQualifier:  "l",
			RightQualifier: "t",
		}
		root := &ir.Project{Input: j, Names: []string{"t.tier"}}
		optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		left := scanByName(t, optPlan.Root, "otel_logs")
		right := scanByName(t, optPlan.Root, "service_tiers")
		if want := []string{"ServiceName", "SeverityNumber", "_time"}; !slices.Equal(left.Columns, want) {
			t.Fatalf("left.Columns = %v, want %v", left.Columns, want)
		}
		if want := []string{"ServiceName", "_time", "min_sev", "tier"}; !slices.Equal(right.Columns, want) {
			t.Fatalf("right.Columns = %v, want %v", right.Columns, want)
		}
	})
}

func TestPruneWindowFillNullUnionAndWith(t *testing.T) {
	baseScan := func(name string) *ir.Scan {
		return &ir.Scan{Sources: []ir.Source{{Name: name}}, Out: ir.OpenSchema()}
	}

	t.Run("window partition and running prune columns and preserve overwritten input", func(t *testing.T) {
		for _, kind := range []ir.FrameKind{ir.FramePartition, ir.FrameRunning, ir.FrameBounds} {
			frame := ir.Frame{Kind: kind}
			if kind == ir.FrameBounds {
				frame.Unit = ir.FrameUnitRows
				frame.Start = ir.FrameBound{Kind: ir.BoundUnboundedPreceding}
				frame.End = ir.FrameBound{Kind: ir.BoundCurrentRow}
			}
			w := &ir.Window{
				Input:       baseScan("otel_logs"),
				PartitionBy: []ir.NamedExpr{{Name: "ServiceName", Expr: &ir.FieldRef{Name: "ServiceName", T: ir.Any}}},
				Funcs: []ir.NamedAgg{
					// Window alias overwrites SeverityNumber while reading SeverityNumber.
					{Name: "SeverityNumber", Agg: &ir.AggCall{Func: ir.MustFunc("sum"), Args: []ir.Expr{&ir.FieldRef{Name: "SeverityNumber", T: ir.Any}}, T: ir.Float}},
					{Name: "cnt", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}},
				},
				Frame: frame,
			}
			root := &ir.Project{Input: w, Names: []string{"ServiceName", "SeverityNumber", "cnt"}}
			optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
			if err := ir.Validate(optPlan); err != nil {
				t.Fatal(err)
			}
			scan := scanByName(t, optPlan.Root, "otel_logs")
			want := []string{"ServiceName", "SeverityNumber", "_time"}
			if !slices.Equal(scan.Columns, want) {
				t.Fatalf("frame=%v: scan.Columns = %v, want %v", kind, scan.Columns, want)
			}
		}
	})

	t.Run("fillnull fields and default propagate only required columns", func(t *testing.T) {
		fn := &ir.FillNull{
			Input: baseScan("logs"),
			Fields: []ir.Assign{
				{Name: "a", Expr: &ir.FieldRef{Name: "fallback_a", T: ir.Any}},
				{Name: "b", Expr: &ir.FieldRef{Name: "fallback_b", T: ir.Any}},
			},
		}
		root := &ir.Project{Input: fn, Names: []string{"a", "c"}}
		optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		scan := scanByName(t, optPlan.Root, "logs")
		want := []string{"_time", "a", "c", "fallback_a"}
		if !slices.Equal(scan.Columns, want) {
			t.Fatalf("scan.Columns = %v, want %v", scan.Columns, want)
		}

		fnDef := &ir.FillNull{
			Input:   baseScan("logs"),
			Default: &ir.FieldRef{Name: "def_col", T: ir.Any},
		}
		rootDef := &ir.Project{Input: fnDef, Names: []string{"a"}}
		optDef, _ := Optimize(&ir.Plan{Root: rootDef}, Options{})
		if err := ir.Validate(optDef); err != nil {
			t.Fatal(err)
		}
		scanDef := scanByName(t, optDef.Root, "logs")
		wantDef := []string{"_time", "a", "def_col"}
		if !slices.Equal(scanDef.Columns, wantDef) {
			t.Fatalf("default fillnull scan.Columns = %v, want %v", scanDef.Columns, wantDef)
		}
	})

	t.Run("union prunes every branch independently", func(t *testing.T) {
		u := &ir.Union{
			Sources: []ir.Node{baseScan("a"), baseScan("b")},
			Mode:    ir.UnionAll,
		}
		root := &ir.Project{Input: u, Names: []string{"ServiceName"}}
		optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"a", "b"} {
			scan := scanByName(t, optPlan.Root, name)
			want := []string{"ServiceName", "_time"}
			if !slices.Equal(scan.Columns, want) {
				t.Fatalf("%s.Columns = %v, want %v", name, scan.Columns, want)
			}
		}
	})

	t.Run("with and multiple cterefs prune cte to union of referenced columns", func(t *testing.T) {
		ctePlan := &ir.Project{
			Input: baseScan("otel_logs"),
			Names: []string{"_time", "ServiceName", "SeverityText", "Body", "TraceId"},
		}
		cteSchema := ctePlan.Schema()
		body := &ir.Project{
			Input: &ir.Join{
				Left:           &ir.CTERef{Name: "e", Out: cteSchema},
				Right:          &ir.CTERef{Name: "e", Out: cteSchema},
				Kind:           ir.JoinInner,
				LeftKeys:       []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
				RightKeys:      []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
				LeftQualifier:  "a",
				RightQualifier: "b",
			},
			Names: []string{"a.ServiceName", "b.SeverityText"},
		}
		root := &ir.With{
			CTEs: []ir.NamedCTE{{Name: "e", Plan: ctePlan, Materialized: true}},
			Body: body,
		}
		optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		scan := scanByName(t, optPlan.Root, "otel_logs")
		want := []string{"ServiceName", "SeverityText", "_time"}
		if !slices.Equal(scan.Columns, want) {
			t.Fatalf("CTE scan.Columns = %v, want %v", scan.Columns, want)
		}
	})

	t.Run("with chained ctes propagates requirements backwards", func(t *testing.T) {
		c1Plan := &ir.Project{
			Input: baseScan("otel_logs"),
			Names: []string{"_time", "ServiceName", "Body", "TraceId"},
		}
		c2Plan := &ir.Project{
			Input: &ir.CTERef{Name: "c1", Out: c1Plan.Schema()},
			Names: []string{"ServiceName", "TraceId"},
		}
		body := &ir.Project{
			Input: &ir.CTERef{Name: "c2", Out: c2Plan.Schema()},
			Names: []string{"ServiceName"},
		}
		root := &ir.With{
			CTEs: []ir.NamedCTE{
				{Name: "c1", Plan: c1Plan, Materialized: true},
				{Name: "c2", Plan: c2Plan, Materialized: true},
			},
			Body: body,
		}
		optPlan, _ := Optimize(&ir.Plan{Root: root}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		scan := scanByName(t, optPlan.Root, "otel_logs")
		want := []string{"ServiceName", "_time"}
		if !slices.Equal(scan.Columns, want) {
			t.Fatalf("chained CTE scan.Columns = %v, want %v", scan.Columns, want)
		}
	})
}

func TestPushFilterBelowProjectComputeRenameAndJoin(t *testing.T) {
	baseScan := func(name string) *ir.Scan {
		return &ir.Scan{Sources: []ir.Source{{Name: name}}, Out: ir.OpenSchema()}
	}
	t0 := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)

	t.Run("cte derived table pushes alias and time filters to scan", func(t *testing.T) {
		// Mirrors: WITH e AS (SELECT _time, ServiceName AS svc, Body FROM otel_logs)
		//          SELECT count(*) FROM e WHERE svc = 'payment' AND _time >= '2025-09-23T00:00:00Z'
		comp := &ir.Compute{
			Input:   baseScan("otel_logs"),
			Assigns: []ir.Assign{{Name: "svc", Expr: &ir.FieldRef{Name: "ServiceName", T: ir.Any}}},
		}
		proj := &ir.Project{Input: comp, Names: []string{"_time", "svc", "Body"}}
		filt := &ir.Filter{
			Input: proj,
			Cond: ir.And(
				&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "svc", T: ir.Any}, R: ir.StringLit("payment"), T: ir.Bool},
				&ir.Binary{Op: ir.OpGe, L: &ir.FieldRef{Name: "_time", T: ir.Timestamp}, R: ir.TimestampLit(t0), T: ir.Bool},
			),
		}
		agg := &ir.Aggregate{
			Input: filt,
			Aggs:  []ir.NamedAgg{{Name: "cnt", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: agg}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		scan := scanByName(t, optPlan.Root, "otel_logs")
		if len(scan.Prune) != 1 || scan.Prune[0].String() != `ServiceName = "payment"` {
			t.Fatalf("scan.Prune = %v, want [ServiceName = \"payment\"]", scan.Prune)
		}
		if scan.Time == nil || scan.Time.Earliest == nil || scan.Time.Earliest.Abs == nil || !scan.Time.Earliest.Abs.Equal(t0) {
			t.Fatalf("scan.Time = %+v, want Earliest=%v", scan.Time, t0)
		}
		if want := []string{"ServiceName", "_time"}; !slices.Equal(scan.Columns, want) {
			t.Fatalf("scan.Columns = %v, want %v", scan.Columns, want)
		}
	})

	t.Run("rename pushdown remaps columns and rejects renamed-away source", func(t *testing.T) {
		rn := &ir.RenameColumns{
			Input:   baseScan("logs"),
			Renames: []ir.Rename{{From: "ServiceName", To: "svc"}},
		}
		filt := &ir.Filter{
			Input: rn,
			Cond: ir.And(
				&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "svc", T: ir.Any}, R: ir.StringLit("pay"), T: ir.Bool},
				&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "ServiceName", T: ir.Any}, R: ir.StringLit("old"), T: ir.Bool},
			),
		}
		optPlan, _ := Optimize(&ir.Plan{Root: filt}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		// svc = "pay" pushed as ServiceName = "pay", while ServiceName = "old" stays above Rename.
		topF, ok := optPlan.Root.(*ir.Filter)
		if !ok || topF.Cond.String() != `ServiceName = "old"` {
			t.Fatalf("top filter = %v, want ServiceName = \"old\"\n%s", optPlan.Root.Label(), ir.Render(optPlan))
		}
		scan := scanByName(t, optPlan.Root, "logs")
		if len(scan.Prune) != 1 || scan.Prune[0].String() != `ServiceName = "pay"` {
			t.Fatalf("scan.Prune = %v, want [ServiceName = \"pay\"]", scan.Prune)
		}
	})

	t.Run("left join does not push nullable right predicate and converts strict right predicate to inner", func(t *testing.T) {
		mkJoin := func() *ir.Join {
			return &ir.Join{
				Left:           baseScan("otel_logs"),
				Right:          baseScan("service_tiers"),
				Kind:           ir.JoinLeft,
				LeftKeys:       []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
				RightKeys:      []ir.Expr{&ir.FieldRef{Name: "ServiceName", T: ir.Any}},
				Collision:      ir.CollisionLeft,
				LeftQualifier:  "l",
				RightQualifier: "t",
			}
		}

		// Case 1: t.tier IS NULL must NOT push to Right and must stay JoinLeft.
		fNull := &ir.Filter{
			Input: mkJoin(),
			Cond: ir.And(
				&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "l.ServiceName", T: ir.Any}, R: ir.StringLit("pay"), T: ir.Bool},
				&ir.Call{Func: ir.MustFunc("is_null"), Args: []ir.Expr{&ir.FieldRef{Name: "t.tier", T: ir.Any}}, T: ir.Bool},
			),
		}
		optNull, _ := Optimize(&ir.Plan{Root: fNull}, Options{})
		if err := ir.Validate(optNull); err != nil {
			t.Fatal(err)
		}
		topF, ok := optNull.Root.(*ir.Filter)
		if !ok {
			t.Fatalf("expected residual Filter above JoinLeft:\n%s", ir.Render(optNull))
		}
		jOut, ok := topF.Input.(*ir.Join)
		if !ok || jOut.Kind != ir.JoinLeft {
			t.Fatalf("expected JoinLeft preserved, got:\n%s", ir.Render(optNull))
		}
		if _, isScan := jOut.Right.(*ir.Scan); !isScan {
			t.Fatalf("right side must not receive is_null filter:\n%s", ir.Render(optNull))
		}
		leftScan := scanByName(t, optNull.Root, "otel_logs")
		if len(leftScan.Prune) != 1 || leftScan.Prune[0].String() != `ServiceName = "pay"` {
			t.Fatalf("leftScan.Prune = %v, want ServiceName = \"pay\"", leftScan.Prune)
		}

		// Case 2: t.tier = "gold" is NULL-rejecting -> converts JoinLeft to JoinInner and pushes to Right.
		fStrict := &ir.Filter{
			Input: mkJoin(),
			Cond: ir.And(
				&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "l.ServiceName", T: ir.Any}, R: ir.StringLit("pay"), T: ir.Bool},
				&ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "t.tier", T: ir.Any}, R: ir.StringLit("gold"), T: ir.Bool},
			),
		}
		optStrict, _ := Optimize(&ir.Plan{Root: fStrict}, Options{})
		if err := ir.Validate(optStrict); err != nil {
			t.Fatal(err)
		}
		jInner, ok := optStrict.Root.(*ir.Join)
		if !ok || jInner.Kind != ir.JoinInner {
			t.Fatalf("expected JoinLeft converted to JoinInner, got:\n%s", ir.Render(optStrict))
		}
		rightScan := scanByName(t, optStrict.Root, "service_tiers")
		if len(rightScan.Prune) != 1 || rightScan.Prune[0].String() != `tier = "gold"` {
			t.Fatalf("rightScan.Prune = %v, want tier = \"gold\"", rightScan.Prune)
		}

		// Case 3: JoinLeft with MaxMatches == 1 (lookup) does NOT push right predicate or convert to inner.
		jMax := mkJoin()
		jMax.MaxMatches = 1
		fMax := &ir.Filter{
			Input: jMax,
			Cond:  &ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "t.tier", T: ir.Any}, R: ir.StringLit("gold"), T: ir.Bool},
		}
		optMax, _ := Optimize(&ir.Plan{Root: fMax}, Options{})
		if err := ir.Validate(optMax); err != nil {
			t.Fatal(err)
		}
		if jOut2, ok := optMax.Root.(*ir.Filter).Input.(*ir.Join); !ok || jOut2.Kind != ir.JoinLeft {
			t.Fatalf("expected MaxMatches=1 JoinLeft preserved, got:\n%s", ir.Render(optMax))
		}
	})

	t.Run("filter never crosses hide security boundary", func(t *testing.T) {
		hide := &ir.Hide{Input: baseScan("otel_logs"), Fields: ir.HiddenFields{"secret"}}
		proj := &ir.Project{Input: hide, Names: []string{"_time", "ServiceName", "secret"}}
		filt := &ir.Filter{
			Input: proj,
			Cond:  &ir.Binary{Op: ir.OpEq, L: &ir.FieldRef{Name: "secret", T: ir.Any}, R: ir.StringLit("x"), T: ir.Bool},
		}
		optPlan, _ := Optimize(&ir.Plan{Root: filt}, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatal(err)
		}
		// Filter pushed below Project stops above Hide (never below Hide).
		pOut, ok := optPlan.Root.(*ir.Project)
		if !ok {
			t.Fatalf("expected Project at root, got:\n%s", ir.Render(optPlan))
		}
		fOut, ok := pOut.Input.(*ir.Filter)
		if !ok {
			t.Fatalf("expected Filter below Project, got:\n%s", ir.Render(optPlan))
		}
		if _, ok := fOut.Input.(*ir.Hide); !ok {
			t.Fatalf("expected Filter to stop above Hide, got:\n%s", ir.Render(optPlan))
		}
		scan := scanByName(t, optPlan.Root, "otel_logs")
		if slices.Contains(scan.Columns, "secret") {
			t.Fatalf("hidden column secret must remain pruned from scan.Columns: %v", scan.Columns)
		}
	})
}
