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
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// valueSetCardinalityThreshold is the distinct-key cap above which an IN,
// EXISTS, or semi/anti join switches from a single in-memory ValueSet to a
// partitioned semi-join when the outer side also exceeds the threshold.
var valueSetCardinalityThreshold = 40_000_000

// sideSelectMinRows is the minimum candidate row count before fused semi-join
// distinct_count samples both sides to pick the smaller build side.
const sideSelectMinRows = 8_192

// generalFlipMinRows is the minimum inner candidate row count before a
// non-fused semi-join (where flipping adds an extra scan of outer) samples
// both sides to decide whether building on outer first is cheaper.
const generalFlipMinRows = 500_000

// resolved returns the plan under n with every subquery replaced by what it
// gives, after running it once, and every eligible single-key semi/anti join
// lowered to a compact ValueSet filter. It returns the warnings of the
// subqueries too.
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

		node = ir.RewriteNodeExprs(node, answer)
		if failed != nil {
			return node
		}
		if j, ok := node.(*ir.Join); ok {
			rewritten, warned, err := resolvedJoin(r, j)
			if err != nil {
				failed = err

				return node
			}
			warnings = append(warnings, warned...)

			return rewritten
		}

		return node
	})

	return out, warnings, failed
}

// answered runs a subquery and returns the expression that stands for it
// and the warnings of the run.
func answered(r *run, sq *ir.Subquery, outer ir.Node) (ir.Expr, []string, error) {
	plan := sq.Plan
	correlatedExists := sq.Mode == ir.SubqueryExists && len(sq.Args) > 0
	switch sq.Mode {
	case ir.SubqueryExists:
		if !correlatedExists {
			plan = &ir.Limit{Input: plan, Count: 1}
		}
	case ir.SubqueryScalar:
		plan = &ir.Limit{Input: plan, Count: 2}
	}
	names := sq.Plan.Schema().Names()
	if (sq.Mode != ir.SubqueryExists || correlatedExists) && len(names) == 0 {
		return nil, nil, fmt.Errorf("subquery: its columns are not known before it runs; end it with fields or stats")
	}
	if (sq.Mode == ir.SubqueryIn || correlatedExists) && len(names) != len(sq.Args) {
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
		if !correlatedExists {
			return ir.BoolLit((res.Len() > 0) != sq.Not), res.Warnings, nil
		}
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

	// Single-column IN and correlated EXISTS from unrecognized subquery shapes
	// (e.g. HAVING, LIMIT, JOIN) still deduplicate keys into a compact
	// ValueSet when the ValueSet path is enabled.
	if len(sq.Args) == 1 && !r.opts.rows && !r.opts.noValueSet {
		vs, ok, err := valueSetFromResult(r, res, names[0], correlatedExists, "subquery")
		if err != nil {
			return nil, nil, fmt.Errorf("subquery: %w", r.budget.Check(err))
		}
		if ok {
			mode := ir.InSetSQL
			if correlatedExists {
				mode = ir.InSetExists
			}
			if (mode == ir.InSetSQL && vs.IsEmpty()) || (mode != ir.InSetSQL && vs.Len() == 0) {
				vs.Release()

				return ir.BoolLit(sq.Not), res.Warnings, nil
			}
			r.sets = append(r.sets, vs)

			return &ir.InSet{X: sq.Args[0], Set: vs, Not: sq.Not, Mode: mode}, res.Warnings, nil
		}
	}

	if len(sq.Args) == 1 && !correlatedExists {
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

	// Multi-column tuple IN and fallback/oracle correlated EXISTS build an
	// explicit disjunction over the subquery's rows.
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
	equal := make([]ir.Expr, 0, len(rows))
	for i, row := range rows {
		if i&1023 == 0 {
			if err := r.ctx.Err(); err != nil {
				return nil, nil, r.budget.Check(err)
			}
		}
		if correlatedExists {
			hasNull := false
			for _, name := range names {
				if row[name].IsNull() {
					hasNull = true

					break
				}
			}
			if hasNull {
				continue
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
		equal = append(equal, ir.And(all...))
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
	if correlatedExists {
		// EXISTS is strictly two-valued: NULL comparisons evaluate to FALSE
		// before applying NOT.
		in = &ir.Call{Func: ir.MustFunc("coalesce"), Args: []ir.Expr{in, ir.BoolLit(false)}, T: ir.Bool}
	}
	if sq.Not {
		in = &ir.Unary{Op: ir.OpNot, X: in, T: ir.Bool}
	}

	return in, res.Warnings, nil
}

// valueSetFromResult builds a frozen ValueSet from column col of res. It
// returns ok=false when the column holds a non-scalar (array/object) value
// that must stay on the legacy expression/join path.
func valueSetFromResult(r *run, res *Result, col string, dropNulls bool, op string) (vs *exec.ValueSet, ok bool, err error) {
	vs = exec.NewValueSet(r.budget, op)
	defer func() {
		if !ok || err != nil {
			vs.Release()
			vs = nil
		}
	}()
	wr := vs.NewWriter(r.ctx, 0)
	defer wr.Release()
	if res.table != nil {
		colIdx := -1
		for i := range res.table.Columns {
			if res.table.Columns[i].Name == col {
				colIdx = i

				break
			}
		}
		if colIdx >= 0 {
			for row := 0; row < res.table.Rows; row++ {
				if row&4095 == 0 {
					if err := r.ctx.Err(); err != nil {
						return nil, false, r.budget.Check(err)
					}
				}
				v := res.table.Value(row, colIdx)
				if v.IsNull() {
					if !dropNulls {
						wr.AddNull()
					}

					continue
				}
				if v.Kind == vec.KindVariant {
					return nil, false, nil
				}
				if err := wr.AddValue(v); err != nil {
					return nil, false, err
				}
			}
		} else if !dropNulls && res.table.Rows > 0 {
			wr.AddNull()
		}
	} else {
		var buf []byte
		for i, row := range res.rows {
			if i&4095 == 0 {
				if err := r.ctx.Err(); err != nil {
					return nil, false, r.budget.Check(err)
				}
			}
			v, exists := row[col]
			if !exists || v.IsNull() {
				if !dropNulls {
					wr.AddNull()
				}

				continue
			}
			if v.Type() == event.FieldTypeArray || v.Type() == event.FieldTypeObject {
				return nil, false, nil
			}
			var ev exec.Value
			ev, buf = pipeline.ExecValue(v, buf[:0])
			if err := wr.AddValue(ev); err != nil {
				return nil, false, err
			}
		}
	}
	if err := wr.Flush(); err != nil {
		return nil, false, err
	}
	if err := vs.Freeze(r.ctx); err != nil {
		return nil, false, err
	}

	return vs, true, nil
}

// resolvedJoin lowers a single-key left semi or left anti join without a
// residual condition into an ir.Filter with an InSetKey ValueSet filter so the
// outer query stays on the native columnar executor.
func resolvedJoin(r *run, j *ir.Join) (ir.Node, []string, error) {
	if r.opts.rows || r.opts.noValueSet {
		return j, nil, nil
	}
	if (j.Kind != ir.JoinSemi && j.Kind != ir.JoinAnti) || j.Cond != nil || len(j.LeftKeys) != 1 || len(j.RightKeys) != 1 {
		return j, nil, nil
	}
	if hasSubquery(j.LeftKeys[0]) || hasSubquery(j.RightKeys[0]) {
		return j, nil, nil
	}
	rightPlan := projectExpr(j.Right, "\x00join_key", j.RightKeys[0])
	not := j.Kind == ir.JoinAnti
	allowSpillFallback := spill.StoreFrom(r.ctx) != nil

	if streamPlan, innerScan, _, ok := extractValueSetSubquery(rightPlan); ok {
		outerKeyPlan, outerScan, canProbeOuter := buildJoinOuterProbePlan(irplan.BindScanTime(j.Left, r.opts.Now), j.LeftKeys[0])
		vs, warnings, used, err := r.resolveValueSet(streamPlan, innerScan, true, outerKeyPlan, outerScan, canProbeOuter, not, ir.InSetKey, "join", allowSpillFallback)
		if err != nil {
			return nil, nil, err
		}
		if used {
			if vs == nil || (vs.Len() == 0 && !vs.HasNaN()) {
				vs.Release()
				if not {
					return j.Left, warnings, nil
				}

				return &ir.Filter{Input: j.Left, Cond: ir.BoolLit(false)}, warnings, nil
			}
			r.sets = append(r.sets, vs)

			return &ir.Filter{
				Input: j.Left,
				Cond:  &ir.InSet{X: j.LeftKeys[0], Set: vs, Not: not, Mode: ir.InSetKey},
			}, warnings, nil
		}
		// ErrSpillRequired or unsupported scan shape: leave as ir.Join for
		// Hybrid Grace Hash Join (#107).
		return j, nil, nil
	}

	// Non-linear right side (e.g. HAVING, LIMIT, nested JOIN): run right side
	// once and deduplicate its join key into a ValueSet when it fits in RAM.
	if allowSpillFallback && r.budget != nil && r.budget.ShouldSpill() {
		return j, nil, nil
	}
	res, err := Run(r.ctx, &ir.Plan{Root: rightPlan}, r.tables, r.opts)
	if err != nil {
		return nil, nil, r.budget.Check(err)
	}
	names := rightPlan.Schema().Names()
	if len(names) != 1 {
		return j, res.Warnings, nil
	}
	vs, ok, err := valueSetFromResult(r, res, names[0], true, "join")
	if err != nil {
		return nil, nil, r.budget.Check(err)
	}
	if !ok {
		return j, res.Warnings, nil
	}
	if vs.Len() == 0 && !vs.HasNaN() {
		vs.Release()
		if not {
			return j.Left, res.Warnings, nil
		}

		return &ir.Filter{Input: j.Left, Cond: ir.BoolLit(false)}, res.Warnings, nil
	}
	r.sets = append(r.sets, vs)

	return &ir.Filter{
		Input: j.Left,
		Cond:  &ir.InSet{X: j.LeftKeys[0], Set: vs, Not: not, Mode: ir.InSetKey},
	}, res.Warnings, nil
}

// answeredValueSet streams a recognized single-column IN/NOT IN or correlated
// EXISTS/NOT EXISTS subquery straight into an exec.ValueSet (picking the
// smaller build side when asymmetric, or running a partitioned semi-join when
// both sides exceed valueSetCardinalityThreshold).
func answeredValueSet(r *run, sq *ir.Subquery, outer ir.Node) (ir.Expr, []string, bool, error) {
	if r.opts.rows || r.opts.noValueSet || len(sq.Args) != 1 {
		return nil, nil, false, nil
	}
	var mode ir.InSetMode
	switch sq.Mode {
	case ir.SubqueryIn:
		mode = ir.InSetSQL
	case ir.SubqueryExists:
		mode = ir.InSetExists
	default:
		return nil, nil, false, nil
	}
	streamPlan, innerScan, dropNulls, ok := extractValueSetSubquery(sq.Plan)
	if !ok {
		return nil, nil, false, nil
	}
	if mode == ir.InSetExists {
		dropNulls = true
	}
	subRoot, subWarnings, err := resolved(r, streamPlan)
	if err != nil {
		return nil, nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
	}
	outerKeyPlan, outerScan, canProbeOuter := buildOuterProbePlan(irplan.BindScanTime(outer, r.opts.Now), sq)
	vs, warnings, used, err := r.resolveValueSet(subRoot, innerScan, dropNulls, outerKeyPlan, outerScan, canProbeOuter, sq.Not, mode, "subquery", false)
	if err != nil {
		return nil, nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
	}
	if !used {
		return nil, nil, false, nil
	}
	warnings = append(subWarnings, warnings...)
	warnings = append(warnings, r.absentFields(sq.Plan)...)
	if vs == nil || (mode == ir.InSetSQL && vs.IsEmpty()) || (mode != ir.InSetSQL && vs.Len() == 0) {
		vs.Release()

		return ir.BoolLit(sq.Not), warnings, true, nil
	}
	r.sets = append(r.sets, vs)

	return &ir.InSet{X: sq.Args[0], Set: vs, Not: sq.Not, Mode: mode}, warnings, true, nil
}

// resolveValueSet collects the key set of streamPlan over innerScan, choosing
// the smaller side as the build side when outerKeyPlan is available and
// significantly smaller than inner, or falling back to partitionedSemiJoin
// when cardinality exceeds valueSetCardinalityThreshold.
func (r *run) resolveValueSet(
	streamPlan ir.Node,
	innerScan *ir.Scan,
	dropNulls bool,
	outerKeyPlan ir.Node,
	outerScan *ir.Scan,
	canProbeOuter bool,
	not bool,
	mode ir.InSetMode,
	op string,
	allowSpillFallback bool,
) (*exec.ValueSet, []string, bool, error) {
	before := r.acct.Held()
	innerExecPlan, err := irplan.Plan(&ir.Plan{Root: streamPlan}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		_ = r.acct.Set(before)
		var le *mem.LimitError
		if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, true, r.budget.Check(err)
		}

		return nil, nil, false, nil
	}
	innerSnap, err := r.openSnapshot(innerScan)
	if err != nil {
		_ = r.acct.Set(before)

		return nil, nil, true, err
	}
	defer innerSnap.Release()

	threshold := valueSetCardinalityThreshold
	maxKeys := 0
	var outerExecPlan exec.Node
	var outerSnap *colstore.Snapshot
	if canProbeOuter {
		if outerRows, ok := r.estimateScanRows(outerScan); ok && threshold > 0 && outerRows > uint64(threshold) {
			maxKeys = threshold
		}
		if innerRows, ok := r.estimateScanRows(innerScan); ok && innerRows > generalFlipMinRows {
			ep, perr := irplan.Plan(&ir.Plan{Root: outerKeyPlan}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
			if perr == nil {
				if osnap, serr := r.openSnapshot(outerScan); serr == nil {
					outerExecPlan, outerSnap = ep, osnap
					defer outerSnap.Release()
				}
			}
		}
	}

	// Adaptive side selection for non-fused queries: flipping turns 2 scans
	// into 3 scans (outer build + inner filter + outer query), so flip only
	// when inner is large (>= generalFlipMinRows) and outer is at least 4x
	// smaller.
	if outerExecPlan != nil && outerSnap != nil {
		opts := exec.ValueSetOptions{
			ScanText:   r.opts.scanText,
			Workers:    r.opts.Workers,
			MaxWorkers: r.opts.MaxWorkers,
			Budget:     r.budget,
			Op:         op,
		}
		estInner, _, err1 := exec.EstimateFilterRows(r.ctx, innerSnap, innerExecPlan, opts)
		estOuter, _, err2 := exec.EstimateFilterRows(r.ctx, outerSnap, outerExecPlan, opts)
		if err1 == nil && err2 == nil && estInner >= generalFlipMinRows && estOuter*4 < estInner {
			outerSet, oerr := exec.CollectValueSet(r.ctx, outerSnap, outerExecPlan, exec.ValueSetOptions{
				ScanText:    r.opts.scanText,
				Workers:     r.opts.Workers,
				MaxWorkers:  r.opts.MaxWorkers,
				Budget:      r.budget,
				MaxKeys:     threshold,
				DropNulls:   true,
				StopOnSpill: allowSpillFallback,
				Op:          op,
			})
			switch {
			case oerr == nil:
				if outerSet.IsEmpty() && (!not || mode != ir.InSetSQL) {
					outerSet.Release()

					return nil, nil, true, nil
				}
				if !outerSet.IsEmpty() {
					vs, ierr := exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
						ScanText:    r.opts.scanText,
						Workers:     r.opts.Workers,
						MaxWorkers:  r.opts.MaxWorkers,
						Budget:      r.budget,
						DropNulls:   dropNulls,
						Filter:      outerSet,
						StopOnSpill: allowSpillFallback,
						Op:          op,
					})
					outerSet.Release()
					if ierr == nil {
						return vs, nil, true, nil
					}
					if errors.Is(ierr, exec.ErrSpillRequired) {
						_ = r.acct.Set(before)

						return nil, nil, false, nil
					}
					if errors.Is(ierr, exec.ErrUnsupported) {
						_ = r.acct.Set(before)

						return nil, nil, false, nil
					}

					return nil, nil, true, r.budget.Check(ierr)
				}
				outerSet.Release()
			case errors.Is(oerr, exec.ErrSpillRequired):
				_ = r.acct.Set(before)

				return nil, nil, false, nil
			case errors.Is(oerr, exec.ErrValueSetTooLarge):
				// Both sides exceed threshold; fall through to partitionedSemiJoin below.
			case errors.Is(oerr, exec.ErrUnsupported):
				// Fall through to standard inner build.
			default:
				return nil, nil, true, r.budget.Check(oerr)
			}
		}
	}

	vs, err := exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
		ScanText:    r.opts.scanText,
		Workers:     r.opts.Workers,
		MaxWorkers:  r.opts.MaxWorkers,
		Budget:      r.budget,
		MaxKeys:     maxKeys,
		DropNulls:   dropNulls,
		StopOnSpill: allowSpillFallback,
		Op:          op,
	})
	switch {
	case errors.Is(err, exec.ErrSpillRequired):
		_ = r.acct.Set(before)

		return nil, nil, false, nil
	case errors.Is(err, exec.ErrUnsupported):
		_ = r.acct.Set(before)

		return nil, nil, false, nil
	case errors.Is(err, exec.ErrValueSetTooLarge) && canProbeOuter && threshold > 0:
		vs, err = r.partitionedSemiJoin(innerSnap, innerExecPlan, dropNulls, outerScan, outerKeyPlan, threshold, op)
		if errors.Is(err, exec.ErrUnsupported) {
			vs, err = exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, exec.ValueSetOptions{
				ScanText:    r.opts.scanText,
				Workers:     r.opts.Workers,
				MaxWorkers:  r.opts.MaxWorkers,
				Budget:      r.budget,
				DropNulls:   dropNulls,
				StopOnSpill: allowSpillFallback,
				Op:          op,
			})
		}
	}
	if err != nil {
		if errors.Is(err, exec.ErrUnsupported) || errors.Is(err, exec.ErrSpillRequired) {
			_ = r.acct.Set(before)

			return nil, nil, false, nil
		}

		return nil, nil, true, r.budget.Check(err)
	}

	return vs, nil, true, nil
}

// tryFusedSemiJoinDC executes an ungrouped distinct_count(K) directly over an
// IN, NOT IN, correlated EXISTS/NOT EXISTS, or left semi/anti join on the same
// key K in two scans and a single hash table: it builds a ValueSet on the
// smaller side and counts distinct matches on the larger side with a dense-ID
// bitset, making execution symmetric regardless of which side is in the
// subquery.
func tryFusedSemiJoinDC(r *run, root ir.Node) (*Result, bool, error) {
	if r.opts.rows || r.opts.noValueSet {
		return nil, false, nil
	}
	agg, ok := root.(*ir.Aggregate)
	if !ok || len(agg.Groups) != 0 || len(agg.Aggs) != 1 {
		return nil, false, nil
	}
	a := agg.Aggs[0]
	if a.Agg == nil || a.Agg.Func == nil || a.Agg.Func.Name != "distinct_count" || a.Agg.Filter != nil || len(a.Agg.Args) != 1 {
		return nil, false, nil
	}
	dcKey := a.Agg.Args[0]
	dcKeyStr := dcKey.String()

	var (
		innerRaw     ir.Node
		outerKeyPlan ir.Node
		outerScan    *ir.Scan
		dropNulls    bool
		not          bool
		mode         ir.InSetMode
		op           string
	)
	switch in := agg.Input.(type) {
	case *ir.Filter:
		var sq *ir.Subquery
		for _, c := range ir.AppendConjuncts(nil, in.Cond) {
			if s, isSq := c.(*ir.Subquery); isSq {
				if sq != nil {
					return nil, false, nil
				}
				sq = s
			} else if hasSubquery(c) {
				return nil, false, nil
			}
		}
		if sq == nil || len(sq.Args) != 1 || sq.Args[0].String() != dcKeyStr {
			return nil, false, nil
		}
		switch sq.Mode {
		case ir.SubqueryIn:
			mode = ir.InSetSQL
		case ir.SubqueryExists:
			mode = ir.InSetExists
		default:
			return nil, false, nil
		}
		var okOuter bool
		outerKeyPlan, outerScan, okOuter = buildOuterProbePlan(irplan.BindScanTime(in, r.opts.Now), sq)
		if !okOuter {
			return nil, false, nil
		}
		innerRaw, not, op = sq.Plan, sq.Not, "subquery"
	case *ir.Join:
		if (in.Kind != ir.JoinSemi && in.Kind != ir.JoinAnti) || in.Cond != nil || len(in.LeftKeys) != 1 || len(in.RightKeys) != 1 {
			return nil, false, nil
		}
		if in.LeftKeys[0].String() != dcKeyStr {
			return nil, false, nil
		}
		if nodeHasSubquery(in.Left) || nodeHasSubquery(in.Right) {
			return nil, false, nil
		}
		var okOuter bool
		outerKeyPlan, outerScan, okOuter = buildJoinOuterProbePlan(irplan.BindScanTime(in.Left, r.opts.Now), in.LeftKeys[0])
		if !okOuter {
			return nil, false, nil
		}
		innerRaw = projectExpr(in.Right, "\x00join_key", in.RightKeys[0])
		not = in.Kind == ir.JoinAnti
		mode = ir.InSetKey
		op = "join"
	default:
		return nil, false, nil
	}

	streamPlan, innerScan, extractedDropNulls, ok := extractValueSetSubquery(innerRaw)
	if !ok {
		return nil, false, nil
	}
	if nodeHasSubquery(streamPlan) {
		return nil, false, nil
	}
	dropNulls = extractedDropNulls || mode != ir.InSetSQL

	before := r.acct.Held()
	innerExecPlan, err := irplan.Plan(&ir.Plan{Root: streamPlan}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		_ = r.acct.Set(before)
		return nil, false, nil
	}
	outerExecPlan, err := irplan.Plan(&ir.Plan{Root: outerKeyPlan}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	if err != nil {
		_ = r.acct.Set(before)
		return nil, false, nil
	}
	innerSnap, err := r.openSnapshot(innerScan)
	if err != nil {
		_ = r.acct.Set(before)
		if op == "subquery" {
			return nil, true, fmt.Errorf("subquery: %w", err)
		}

		return nil, true, err
	}
	defer innerSnap.Release()
	outerSnap, err := r.openSnapshot(outerScan)
	if err != nil {
		_ = r.acct.Set(before)

		return nil, true, err
	}
	defer outerSnap.Release()

	opts := exec.ValueSetOptions{
		ScanText:   r.opts.scanText,
		Workers:    r.opts.Workers,
		MaxWorkers: r.opts.MaxWorkers,
		Budget:     r.budget,
		Op:         op,
	}

	// Pick the smaller side as build side.
	buildOuter := false
	innerTotal, okI := r.estimateScanRows(innerScan)
	outerTotal, okO := r.estimateScanRows(outerScan)
	if okI && okO && (innerTotal > sideSelectMinRows || outerTotal > sideSelectMinRows) {
		estInner, _, err1 := exec.EstimateFilterRows(r.ctx, innerSnap, innerExecPlan, opts)
		estOuter, _, err2 := exec.EstimateFilterRows(r.ctx, outerSnap, outerExecPlan, opts)
		if err1 == nil && err2 == nil {
			buildOuter = estOuter < estInner
		}
	} else if okI && okO {
		buildOuter = outerTotal < innerTotal
	}

	// For negative modes (NOT IN / NOT EXISTS / ANTI), fused bitset counting
	// applies when outer is the build side (count = |outer| - |outer ∩ inner|).
	// When inner is smaller, the standard resolved() + exec.Run path already
	// builds on inner and probes outer in two scans.
	if not && !buildOuter {
		_ = r.acct.Set(before)

		return nil, false, nil
	}

	buildSnap, buildPlan := innerSnap, innerExecPlan
	probeSnap, probePlan := outerSnap, outerExecPlan
	if buildOuter {
		buildSnap, buildPlan = outerSnap, outerExecPlan
		probeSnap, probePlan = innerSnap, innerExecPlan
	}

	threshold := valueSetCardinalityThreshold
	maxKeys := 0
	if threshold > 0 {
		if probeTotal, ok := r.estimateScanRows(outerScan); ok && probeTotal > uint64(threshold) {
			maxKeys = threshold
		} else if probeTotal, ok := r.estimateScanRows(innerScan); ok && probeTotal > uint64(threshold) {
			maxKeys = threshold
		}
	}

	buildOpts := opts
	buildOpts.MaxKeys = maxKeys
	buildOpts.DropNulls = true
	buildOpts.StopOnSpill = (op == "join" && spill.StoreFrom(r.ctx) != nil)

	buildSet, err := exec.CollectValueSet(r.ctx, buildSnap, buildPlan, buildOpts)
	if err != nil {
		_ = r.acct.Set(before)
		if errors.Is(err, exec.ErrUnsupported) || errors.Is(err, exec.ErrValueSetTooLarge) || errors.Is(err, exec.ErrSpillRequired) {
			return nil, false, nil
		}
		if op == "subquery" {
			return nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
		}

		return nil, true, r.budget.Check(err)
	}
	defer buildSet.Release()

	makeResult := func(count int64) *Result {
		warnings := r.absentFields(root)
		coldWarnings, coldIncomplete := r.missingColdWarnings(root)
		warnings = append(warnings, coldWarnings...)
		out := &Result{
			Columns:    agg.Schema().Names(),
			Columnar:   true,
			Warnings:   warnings,
			incomplete: coldIncomplete,
			table:      exec.IntScalarResult(a.Name, count),
			schema:     agg.Schema(),
		}
		if tracker := colstore.SkippedS3TrackerFrom(r.ctx); tracker != nil && tracker.HasSkipped() {
			out.Warnings = append(out.Warnings, tracker.Warnings()...)
			out.incomplete = true
		}

		return out
	}

	if buildSet.IsEmpty() {
		return makeResult(0), true, nil
	}
	if !buildSet.HasStrings() || buildSet.HasNumber() || buildSet.HasBool() || buildSet.HasOther() || buildSet.HasNaN() {
		_ = r.acct.Set(before)

		return nil, false, nil
	}

	requireStringOnly := mode != ir.InSetKey && !buildSet.NumericTexts().Empty()
	pruneByProbe := !not || mode != ir.InSetSQL
	stats, err := exec.CountValueSetMatches(r.ctx, probeSnap, probePlan, opts, buildSet, requireStringOnly, pruneByProbe)
	if err != nil {
		_ = r.acct.Set(before)
		if errors.Is(err, exec.ErrUnsupported) {
			return nil, false, nil
		}
		if op == "subquery" {
			return nil, true, fmt.Errorf("subquery: %w", r.budget.Check(err))
		}

		return nil, true, r.budget.Check(err)
	}

	if !not {
		return makeResult(stats.Matched), true, nil
	}
	if mode == ir.InSetSQL {
		if !dropNulls && stats.SawNull {
			return makeResult(0), true, nil
		}
		if stats.SawOther {
			_ = r.acct.Set(before)

			return nil, false, nil
		}
	}

	return makeResult(int64(buildSet.StringLen()) - stats.Matched), true, nil
}

func nodeHasSubquery(root ir.Node) bool {
	found := false
	ir.WalkPlan(root, func(n ir.Node) bool {
		if found {
			return false
		}
		for _, e := range ir.NodeExprs(n) {
			if hasSubquery(e) {
				found = true

				return false
			}
		}

		return true
	})

	return found
}

// extractValueSetSubquery recognizes single-column IN/EXISTS/join subqueries
// ending in fields X, dedup X, or stats ... by X | fields X, strips redundant
// Aggregate or Dedup nodes, and verifies that the remaining plan is a linear
// scan chain.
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
	if ref, ok := expr.(*ir.FieldRef); ok {
		return &ir.Project{Input: input, Names: []string{ref.Name}}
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

// buildJoinOuterProbePlan builds a single-column scan plan yielding leftKey
// from a linear left input of a semi/anti join.
func buildJoinOuterProbePlan(left ir.Node, leftKey ir.Expr) (ir.Node, *ir.Scan, bool) {
	scan, ok := linearScanOf(left)
	if !ok || hasSubquery(leftKey) {
		return nil, nil, false
	}

	return projectExpr(left, "\x00semi_key", leftKey), scan, true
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
func (r *run) partitionedSemiJoin(innerSnap *colstore.Snapshot, innerExecPlan exec.Node, dropNulls bool, outerScan *ir.Scan, outerKeyPlan ir.Node, threshold int, op string) (out *exec.ValueSet, err error) {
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
		Op:         op,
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
			Op:         op,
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
		dst = exec.NewValueSet(r.budget, op)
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
				Op:         op,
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
				Op:         op,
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
