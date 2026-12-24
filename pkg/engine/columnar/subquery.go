package columnar

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// valueSetCardinalityThreshold is the distinct-key cap above which an IN
// subquery switches from a single in-memory ValueSet to a partitioned
// semi-join when the outer side also exceeds the threshold.
var valueSetCardinalityThreshold = 40_000_000

// resolved returns the plan under n with every subquery replaced by what it
// gives, after running it once: an EXISTS by whether it has a row, a scalar
// subquery by the value of its row, and a test for membership among its
// rows by a compact ValueSet (ir.InSet) or a literal InList. It returns the
// warnings of the subqueries too.
func resolved(r *run, n ir.Node) (ir.Node, []string, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, nil, err
	}
	var failed error
	var warnings []string
	out := ir.Transform(n, func(node ir.Node) ir.Node {
		if failed != nil {
			return node
		}
		answer := func(e ir.Expr) ir.Expr {
			sq, ok := e.(*ir.Subquery)
			if !ok || failed != nil {
				return e
			}
			if failed = r.ctx.Err(); failed != nil {
				return e
			}
			res, warned, err := answered(r, sq, node)
			if err != nil {
				failed = err

				return e
			}
			warnings = append(warnings, warned...)

			return res
		}

		return ir.RewriteNodeExprs(node, answer)
	})

	return out, warnings, failed
}

// answered runs a subquery and returns the expression that stands for it
// and the warnings of the run.
func answered(r *run, sq *ir.Subquery, outer ir.Node) (ir.Expr, []string, error) {
	plan := sq.Plan
	switch sq.Mode {
	case ir.SubqueryExists:
		plan = &ir.Limit{Input: plan, Count: 1}
	case ir.SubqueryScalar:
		plan = &ir.Limit{Input: plan, Count: 2}
	}
	names := sq.Plan.Schema().Names()
	if sq.Mode != ir.SubqueryExists && len(names) == 0 {
		return nil, nil, fmt.Errorf("subquery: its columns are not known before it runs; end it with fields or stats")
	}
	if sq.Mode == ir.SubqueryIn && len(names) != len(sq.Args) {
		return nil, nil, fmt.Errorf("subquery: %d columns for a test of %d values", len(names), len(sq.Args))
	}
	if expr, warnings, used, err := answeredValueSet(r, sq, outer); used || err != nil {
		return expr, warnings, err
	}
	res, err := Run(r.ctx, &ir.Plan{Root: plan}, r.tables, r.opts)
	if err != nil {
		return nil, nil, fmt.Errorf("subquery: %w", r.budget.Check(err))
	}
	sqAcct := mem.NewAccount(r.budget, "subquery")
	defer sqAcct.ReleaseAll()
	if r.budget != nil {
		if err := sqAcct.ReserveNow(res.RetainedBytes()); err != nil {
			return nil, nil, err
		}
	}
	switch sq.Mode {
	case ir.SubqueryExists:
		return ir.BoolLit(res.Len() > 0), res.Warnings, nil
	case ir.SubqueryScalar:
		switch res.Len() {
		case 0:
			return ir.NullLit(), res.Warnings, nil
		case 1:
			lit, err := literalOf(res.Values(names[0])[0])

			return lit, res.Warnings, err
		}

		return nil, nil, fmt.Errorf("subquery: a scalar subquery gives more than one row")
	}
	if len(sq.Args) == 1 {
		// The values of a long list are read from their column: a map for
		// each row would take several times their bytes.
		if err := sqAcct.ReserveNow(int64(res.Len()) * 32); err != nil {
			return nil, nil, err
		}
		values, err := res.values(r.ctx, names[0])
		if err != nil {
			return nil, nil, err
		}
		if err := r.acct.ReserveNow(int64(len(values)) * 16); err != nil {
			return nil, nil, err
		}
		list := make([]ir.Expr, len(values))
		for i, v := range values {
			if i&4095 == 0 {
				if err := r.ctx.Err(); err != nil {
					return nil, nil, r.budget.Check(err)
				}
			}
			if list[i], err = literalOf(v); err != nil {
				return nil, nil, err
			}
			if err := r.acct.Add(48 + pipeline.ValueBytes(v)); err != nil {
				return nil, nil, err
			}
		}
		if err := r.acct.Flush(); err != nil {
			return nil, nil, err
		}
		if len(list) == 0 {
			return ir.BoolLit(sq.Not), res.Warnings, nil
		}

		return &ir.InList{X: sq.Args[0], List: list, Not: sq.Not}, res.Warnings, nil
	}
	// Multi-column (a, b) IN [...] stays on the literal disjunction path
	// because partial-NULL tuples require per-column three-valued comparisons.
	rows := res.rows
	if res.table != nil {
		// rowsOfChecked accounts for the table as well as the new maps.
		sqAcct.ReleaseAll()
		rows, err = rowsOfChecked(r.ctx, res.table, res.schema, &sqAcct)
		if err != nil {
			return nil, nil, err
		}
	}
	if err := r.acct.ReserveNow(int64(len(rows)) * 16); err != nil {
		return nil, nil, err
	}
	equal := make([]ir.Expr, len(rows))
	for i, row := range rows {
		if i&1023 == 0 {
			if err := r.ctx.Err(); err != nil {
				return nil, nil, r.budget.Check(err)
			}
		}
		all := make([]ir.Expr, len(names))
		var rowBytes int64
		for j, name := range names {
			v := row[name]
			lit, err := literalOf(v)
			if err != nil {
				return nil, nil, err
			}
			all[j] = &ir.Binary{Op: ir.OpEq, L: sq.Args[j], R: lit, T: ir.Bool}
			rowBytes += 128 + pipeline.ValueBytes(v)
		}
		equal[i] = ir.And(all...)
		if err := r.acct.Add(rowBytes); err != nil {
			return nil, nil, err
		}
	}
	if err := r.acct.Flush(); err != nil {
		return nil, nil, err
	}
	if len(equal) == 0 {
		return ir.BoolLit(sq.Not), res.Warnings, nil
	}
	in := equal[0]
	for _, e := range equal[1:] {
		in = &ir.Binary{Op: ir.OpOr, L: in, R: e, T: ir.Bool}
	}
	if sq.Not {
		in = &ir.Unary{Op: ir.OpNot, X: in, T: ir.Bool}
	}

	return in, res.Warnings, nil
}

// answeredValueSet streams a recognized single-column IN/NOT IN subquery
// straight into an exec.ValueSet (or runs a partitioned semi-join when both
// sides exceed valueSetCardinalityThreshold). It reports used == false when
// the subquery has an unrecognized shape or cannot run on the columnar scan
// path, letting the caller fall back to the legacy InList path.
func answeredValueSet(r *run, sq *ir.Subquery, outer ir.Node) (ir.Expr, []string, bool, error) {
	if r.opts.rows || r.opts.noValueSet || sq.Mode != ir.SubqueryIn || len(sq.Args) != 1 {
		return nil, nil, false, nil
	}
	streamPlan, innerScan, dropNulls, ok := extractValueSetSubquery(sq.Plan)
	if !ok {
		return nil, nil, false, nil
	}
	subRoot, subWarnings, err := resolved(r, streamPlan)
	if err != nil {
		return nil, nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
	}
	before := r.acct.Held()
	innerExecPlan, err := irplan.Plan(&ir.Plan{Root: subRoot}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		_ = r.acct.Set(before)
		var le *mem.LimitError
		if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
		}

		return nil, nil, false, nil
	}
	innerSnap, err := r.openSnapshot(innerScan)
	if err != nil {
		_ = r.acct.Set(before)

		return nil, nil, true, fmt.Errorf("subquery: %w", err)
	}
	defer innerSnap.Release()

	warnings := append(subWarnings, r.absentFields(sq.Plan)...)

	outerKeyPlan, outerScan, canProbeOuter := buildOuterProbePlan(irplan.BindScanTime(outer, r.opts.Now), sq)
	threshold := valueSetCardinalityThreshold
	maxKeys := 0
	if canProbeOuter && threshold > 0 {
		if outerRows, ok := r.estimateScanRows(outerScan); ok && outerRows > uint64(threshold) {
			maxKeys = threshold
		}
	}

	vs, err := exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
		ScanText:   r.opts.scanText,
		Workers:    r.opts.Workers,
		MaxWorkers: r.opts.MaxWorkers,
		Budget:     r.budget,
		MaxKeys:    maxKeys,
		DropNulls:  dropNulls,
		Op:         "subquery",
	})
	switch {
	case errors.Is(err, exec.ErrUnsupported):
		_ = r.acct.Set(before)

		return nil, nil, false, nil
	case errors.Is(err, exec.ErrValueSetTooLarge) && canProbeOuter && threshold > 0:
		vs, err = r.partitionedSemiJoin(innerSnap, innerExecPlan, dropNulls, outerScan, outerKeyPlan, threshold)
		if errors.Is(err, exec.ErrUnsupported) {
			vs, err = exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
				ScanText:   r.opts.scanText,
				Workers:    r.opts.Workers,
				MaxWorkers: r.opts.MaxWorkers,
				Budget:     r.budget,
				DropNulls:  dropNulls,
				Op:         "subquery",
			})
		}
	}
	if err != nil {
		if errors.Is(err, exec.ErrUnsupported) {
			_ = r.acct.Set(before)

			return nil, nil, false, nil
		}

		return nil, nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
	}
	if vs.IsEmpty() {
		vs.Release()

		return ir.BoolLit(sq.Not), warnings, true, nil
	}
	r.sets = append(r.sets, vs)

	return &ir.InSet{X: sq.Args[0], Set: vs, Not: sq.Not}, warnings, true, nil
}

// extractValueSetSubquery recognizes single-column IN subqueries ending in
// fields X, dedup X, or stats ... by X | fields X, strips redundant Aggregate
// or Dedup nodes, and verifies that the remaining plan is a linear scan chain.
func extractValueSetSubquery(root ir.Node) (streamPlan ir.Node, scan *ir.Scan, dropNulls, ok bool) {
	if root == nil {
		return nil, nil, false, false
	}
	switch n := root.(type) {
	case *ir.Project:
		if n.Drop || len(n.Names) != 1 || ir.IsNamePattern(n.Names[0]) {
			return nil, nil, false, false
		}
		col := n.Names[0]
		in := unwrapPassthroughProjects(n.Input, col)
		switch src := in.(type) {
		case *ir.Aggregate:
			if len(src.Groups) != 1 || src.Groups[0].Name != col {
				return nil, nil, false, false
			}
			dropNulls = src.DropNullGroups
			streamPlan = projectExpr(src.Input, col, src.Groups[0].Expr)
		case *ir.Dedup:
			if src.Count < 1 || len(src.Keys) != 1 {
				return nil, nil, false, false
			}
			ref, isRef := src.Keys[0].(*ir.FieldRef)
			if !isRef || ref.Name != col {
				return nil, nil, false, false
			}
			dropNulls = src.Nulls == ir.DedupDropNulls
			streamPlan = &ir.Project{Input: src.Input, Names: []string{col}}
		default:
			streamPlan = n
		}
	case *ir.Dedup:
		names := n.Schema().Names()
		if len(names) != 1 || n.Count < 1 || len(n.Keys) != 1 {
			return nil, nil, false, false
		}
		col := names[0]
		ref, isRef := n.Keys[0].(*ir.FieldRef)
		if !isRef || ref.Name != col {
			return nil, nil, false, false
		}
		dropNulls = n.Nulls == ir.DedupDropNulls
		if prj, isPrj := n.Input.(*ir.Project); isPrj && !prj.Drop && len(prj.Names) == 1 && prj.Names[0] == col {
			streamPlan = prj
		} else {
			streamPlan = &ir.Project{Input: n.Input, Names: []string{col}}
		}
	default:
		return nil, nil, false, false
	}
	scan, ok = linearScanOf(streamPlan)
	if !ok {
		return nil, nil, false, false
	}

	return streamPlan, scan, dropNulls, true
}

func unwrapPassthroughProjects(n ir.Node, col string) ir.Node {
	for {
		p, ok := n.(*ir.Project)
		if !ok {
			return n
		}
		if p.Drop {
			if slices.Contains(p.Names, col) || slices.ContainsFunc(p.Names, ir.IsNamePattern) {
				return n
			}
		} else if !slices.Contains(p.Names, col) {
			return n
		}
		n = p.Input
	}
}

func projectExpr(input ir.Node, name string, expr ir.Expr) ir.Node {
	if ref, ok := expr.(*ir.FieldRef); ok && ref.Name == name {
		return &ir.Project{Input: input, Names: []string{name}}
	}

	return &ir.Project{
		Input: &ir.Compute{Input: input, Assigns: []ir.Assign{{Name: name, Expr: expr}}},
		Names: []string{name},
	}
}

// linearScanOf returns the underlying Scan when n is a linear chain of
// scan-side row operators without aggregates, sorts, limits, dedups, or joins.
func linearScanOf(n ir.Node) (*ir.Scan, bool) {
	for cur := n; cur != nil; {
		switch x := cur.(type) {
		case *ir.Scan:
			return x, true
		case *ir.Filter, *ir.Compute, *ir.Project, *ir.RenameColumns, *ir.Extract, *ir.FillNull, *ir.Hide:
			ins := cur.Inputs()
			if len(ins) != 1 {
				return nil, false
			}
			cur = ins[0]
		default:
			return nil, false
		}
	}

	return nil, false
}

// buildOuterProbePlan builds a single-column scan plan yielding the outer side's
// values for sq.Args[0], preserving non-subquery top-level filter conjuncts when
// sq is a top-level conjunct of outer.
func buildOuterProbePlan(outer ir.Node, sq *ir.Subquery) (ir.Node, *ir.Scan, bool) {
	f, ok := outer.(*ir.Filter)
	if !ok {
		return nil, nil, false
	}
	scan, ok := linearScanOf(f.Input)
	if !ok {
		return nil, nil, false
	}
	base := f.Input
	if isTopLevelConjunct(f.Cond, sq) {
		var keep []ir.Expr
		for _, c := range ir.AppendConjuncts(nil, f.Cond) {
			if c == sq || hasSubquery(c) {
				continue
			}
			keep = append(keep, c)
		}
		if len(keep) > 0 {
			base = &ir.Filter{Input: base, Cond: ir.And(keep...)}
		}
	}
	if hasSubquery(sq.Args[0]) {
		return nil, nil, false
	}

	return projectExpr(base, "\x00semi_key", sq.Args[0]), scan, true
}

func isTopLevelConjunct(cond ir.Expr, target *ir.Subquery) bool {
	for _, c := range ir.AppendConjuncts(nil, cond) {
		if c == target {
			return true
		}
	}

	return false
}

func hasSubquery(e ir.Expr) bool {
	found := false
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if _, ok := x.(*ir.Subquery); ok {
			found = true

			return false
		}

		return !found
	})

	return found
}

// openSnapshot opens the combined snapshot for scan without adding it to
// r.snaps; the caller releases it.
func (r *run) openSnapshot(scan *ir.Scan) (*colstore.Snapshot, error) {
	var snaps []*colstore.Snapshot
	defer func() {
		for _, snap := range snaps {
			snap.Release()
		}
	}()
	names, named := r.sources(scan)
	for _, name := range names {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		snap, ok := r.tables.Snapshot(name)
		switch {
		case ok:
			snaps = append(snaps, snap)
		case named[name] && name != defaultIndex:
			return nil, fmt.Errorf("%w: %s", ErrNoIndex, name)
		}
	}
	return colstore.Union(snaps...), nil
}

// estimateScanRows returns an upper bound on rows matching scan's time range
// using part metadata alone.
func (r *run) estimateScanRows(scan *ir.Scan) (uint64, bool) {
	if scan == nil {
		return 0, false
	}
	snap, err := r.openSnapshot(scan)
	if err != nil {
		return 0, false
	}
	defer snap.Release()

	earliest, latest := scan.Time.Resolve(r.opts.Now)
	hasMin, hasMax := !earliest.IsZero(), !latest.IsZero()
	minT, maxT := earliest.UnixNano(), latest.UnixNano()
	var total uint64
	for _, h := range snap.Parts() {
		if hasMin && h.MaxTime < minT {
			continue
		}
		if hasMax && h.MinTime >= maxT {
			continue
		}
		total += h.Rows
	}

	return total, true
}

// partitionedSemiJoin runs when both sides exceed valueSetCardinalityThreshold.
// It first checks whether the outer side's filtered key set fits under the
// threshold (filtering inner against outerSet in one pass), and otherwise
// partitions the 64-shard key space into disjoint rounds so peak memory stays
// bounded to 1/rounds of the inner set plus the intersection.
func (r *run) partitionedSemiJoin(innerSnap *colstore.Snapshot, innerExecPlan exec.Node, dropNulls bool, outerScan *ir.Scan, outerKeyPlan ir.Node, threshold int) (out *exec.ValueSet, err error) {
	before := r.acct.Held()
	outerExecPlan, err := irplan.Plan(&ir.Plan{Root: outerKeyPlan}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		_ = r.acct.Set(before)
		var le *mem.LimitError
		if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, r.budget.Check(err)
		}

		return nil, exec.ErrUnsupported
	}
	outerSnap, err := r.openSnapshot(outerScan)
	if err != nil {
		_ = r.acct.Set(before)

		return nil, err
	}
	defer outerSnap.Release()

	// Step 1: check if the outer side's filtered keys fit below threshold.
	outerSet, err := exec.CollectValueSet(r.ctx, outerSnap, outerExecPlan, exec.ValueSetOptions{
		ScanText:   r.opts.scanText,
		Workers:    r.opts.Workers,
		MaxWorkers: r.opts.MaxWorkers,
		Budget:     r.budget,
		MaxKeys:    threshold,
		DropNulls:  true,
		Op:         "subquery",
	})
	if err == nil {
		defer outerSet.Release()

		return exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
			ScanText:   r.opts.scanText,
			Workers:    r.opts.Workers,
			MaxWorkers: r.opts.MaxWorkers,
			Budget:     r.budget,
			DropNulls:  dropNulls,
			Filter:     outerSet,
			Op:         "subquery",
		})
	}
	if !errors.Is(err, exec.ErrValueSetTooLarge) {
		return nil, err
	}

	// Step 2: both sides' filtered keys exceed threshold; run disjoint
	// shard-partitioned rounds, doubling rounds up to 64 if any partition
	// still exceeds threshold.
	var dst, partInner *exec.ValueSet
	defer func() {
		partInner.Release()
		if out == nil {
			dst.Release()
		}
	}()
	rounds := 4
	for {
		dst = exec.NewValueSet(r.budget, "subquery")
		stride := 64 / rounds
		tooLarge := false
		for round := 0; round < rounds; round++ {
			if err := r.ctx.Err(); err != nil {
				return nil, err
			}
			start := round * stride
			end := start + stride
			capKeys := threshold
			if rounds == 64 {
				capKeys = 0
			}
			partInner, err = exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
				ScanText:   r.opts.scanText,
				Workers:    r.opts.Workers,
				MaxWorkers: r.opts.MaxWorkers,
				Budget:     r.budget,
				MaxKeys:    capKeys,
				DropNulls:  dropNulls,
				ShardStart: start,
				ShardEnd:   end,
				Op:         "subquery",
			})
			if errors.Is(err, exec.ErrValueSetTooLarge) && rounds < 64 {
				tooLarge = true

				break
			}
			if err != nil {
				return nil, err
			}
			dst.CopyMetadataFrom(partInner)
			err = exec.IntersectValueSet(r.ctx, outerSnap, outerExecPlan, exec.ValueSetOptions{
				ScanText:   r.opts.scanText,
				Workers:    r.opts.Workers,
				MaxWorkers: r.opts.MaxWorkers,
				Budget:     r.budget,
				Op:         "subquery",
			}, partInner, dst, start, end)
			partInner.Release()
			partInner = nil
			if err != nil {
				return nil, err
			}
		}
		if tooLarge {
			dst.Release()
			rounds *= 2

			continue
		}
		if err := dst.Freeze(r.ctx); err != nil {
			return nil, err
		}

		return dst, nil
	}
}

// literalOf returns a scalar value of a row as a literal of a plan.
func literalOf(v event.Value) (*ir.Literal, error) {
	switch v.Type() {
	case event.FieldTypeNull:
		return ir.NullLit(), nil
	case event.FieldTypeBool:
		return ir.BoolLit(v.AsBool()), nil
	case event.FieldTypeInt:
		return ir.IntLit(v.AsInt()), nil
	case event.FieldTypeFloat:
		return &ir.Literal{V: v.AsFloat(), T: ir.Float}, nil
	case event.FieldTypeString:
		return ir.StringLit(v.AsString()), nil
	case event.FieldTypeTimestamp:
		return &ir.Literal{V: v.AsTimestamp(), T: ir.Timestamp}, nil
	case event.FieldTypeDuration:
		return &ir.Literal{V: v.AsDuration(), T: ir.Duration}, nil
	}

	return nil, fmt.Errorf("subquery: a value of type %s is not a value to compare with", v.Type())
}
