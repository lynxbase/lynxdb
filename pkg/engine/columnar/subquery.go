package columnar

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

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

const defaultValueSetCardinalityThreshold = 40_000_000

// valueSetCardinalityThreshold is the distinct-key cap above which an IN,
// EXISTS, or semi/anti join switches from a single in-memory ValueSet to a
// partitioned semi-join when the outer side also exceeds the threshold.
var valueSetCardinalityThreshold = defaultValueSetCardinalityThreshold

// sideSelectMinRows is the minimum candidate row count before fused semi-join
// distinct_count samples both sides to pick the smaller build side.
const sideSelectMinRows = 8_192

// generalFlipMinRows is the minimum inner candidate row count before a
// non-fused semi-join (where flipping adds an extra scan of outer) samples
// both sides to decide whether building on outer first is cheaper.
const generalFlipMinRows = 500_000

// resolved returns the plan under n with every subquery replaced by what it
// gives, after running it once, and every eligible single-key semi/anti join
// lowered to a compact ValueSet filter. Symmetric ungrouped dc(X) semi-joins
// are intercepted top-down so build/probe sides can be swapped by estimated
// cardinality or evaluated via 64-partition hash intersection. It returns the
// warnings of the subqueries too.
func resolved(r *run, n ir.Node) (ir.Node, []string, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, nil, err
	}
	if w, ok := n.(*ir.With); ok {
		return resolveWith(r, w)
	}
	if agg, ok := n.(*ir.Aggregate); ok {
		if rewritten, warned, handled, err := resolveSymmetricSemiJoinDC(r, agg); handled || err != nil {
			return rewritten, warned, err
		}
	}
	var warnings []string
	if ins := n.Inputs(); len(ins) > 0 {
		changed := false
		nins := make([]ir.Node, len(ins))
		for i, in := range ins {
			nin, w, err := resolved(r, in)
			if err != nil {
				return nil, nil, err
			}
			warnings = append(warnings, w...)
			nins[i] = nin
			changed = changed || nin != in
		}
		if changed {
			n = n.WithInputs(nins)
		}
	}
	var failed error
	out := ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
		sq, ok := e.(*ir.Subquery)
		if !ok || failed != nil {
			return e
		}
		if failed = r.ctx.Err(); failed != nil {
			return e
		}
		res, warned, err := answered(r, sq, n)
		if err != nil {
			failed = err

			return e
		}
		warnings = append(warnings, warned...)

		return res
	})
	if failed != nil {
		return nil, nil, failed
	}
	if j, ok := out.(*ir.Join); ok {
		rewritten, warned, err := resolvedJoin(r, j)
		if err != nil {
			return nil, nil, err
		}
		warnings = append(warnings, warned...)

		return rewritten, warnings, nil
	}

	return out, warnings, nil
}

// resolveWith materializes each multi-reference CTE once (using the columnar
// executor when eligible, otherwise the row engine) and substitutes CTERef
// nodes in subsequent CTEs and Body (including inside subqueries) with scans
// over the materialized result.
func resolveWith(r *run, w *ir.With) (ir.Node, []string, error) {
	var warnings []string
	cteScans := make(map[string]*ir.Scan, len(w.CTEs))
	for _, cte := range w.CTEs {
		ctePlan := substituteCTERefs(cte.Plan, cteScans)
		ctePlan, w1, err := resolved(r, ctePlan)
		if err != nil {
			return nil, nil, err
		}
		warnings = append(warnings, w1...)
		ctePlan, lw, err := r.resolveLookups(ctePlan, nil)
		if err != nil {
			return nil, nil, err
		}
		warnings = append(warnings, lw...)
		warnings = append(warnings, r.absentFields(ctePlan)...)
		ctePlan, err = r.resolveWindows(ctePlan)
		if err != nil {
			return nil, nil, err
		}
		ctePlan, err = r.resolveDedupCounts(ctePlan)
		if err != nil {
			return nil, nil, err
		}
		r.recordColdWarnings(ctePlan)

		pushedPlan, err := r.push(prepareAggs(ctePlan), false)
		if err != nil {
			return nil, nil, err
		}
		// If the CTE ran completely in the columnar executor as a materialized table, reuse it directly.
		if scan, ok := pushedPlan.(*ir.Scan); ok && len(scan.Sources) == 1 {
			if p := r.ran[scan.Sources[0].Name]; p != nil && p.table != nil {
				cteScans[cte.Name] = scan
				continue
			}
		}
		// Otherwise materialize rows once into r.acct against the query budget.
		bound := irplan.BindScanTime(pushedPlan, r.opts.Now)
		it, err := r.build(bound)
		if err != nil {
			return nil, nil, err
		}
		rows, err := pipeline.CollectAllInto(r.ctx, it, &r.acct)
		if err != nil {
			return nil, nil, r.budget.Check(err)
		}
		name := fmt.Sprintf("%s_cte_%d", pushedSource, len(r.ran))
		if r.ran == nil {
			r.ran = map[string]*pushed{}
		}
		schema := ctePlan.Schema()
		if rows == nil {
			rows = []map[string]event.Value{}
		}
		r.ran[name] = &pushed{rows: rows, hasRows: true, schema: schema}
		cteScans[cte.Name] = &ir.Scan{Sources: []ir.Source{{Name: name}}, Out: schema}
	}
	body := substituteCTERefs(w.Body, cteScans)
	resBody, w2, err := resolved(r, body)
	if err != nil {
		return nil, nil, err
	}
	warnings = append(warnings, w2...)
	return resBody, warnings, nil
}

func substituteCTERefs(root ir.Node, cteScans map[string]*ir.Scan) ir.Node {
	if len(cteScans) == 0 {
		return root
	}
	return ir.Transform(root, func(n ir.Node) ir.Node {
		if ref, ok := n.(*ir.CTERef); ok {
			if scan, found := cteScans[ref.Name]; found {
				cp := *scan
				cp.Out = ref.Out
				return &cp
			}
		}
		return ir.RewriteNodeExprs(n, func(e ir.Expr) ir.Expr {
			if sq, ok := e.(*ir.Subquery); ok {
				cp := *sq
				cp.Plan = substituteCTERefs(sq.Plan, cteScans)
				return &cp
			}
			return e
		})
	})
}

type symmetricSemiJoinDC struct {
	outerCol    string
	innerCol    string
	outerKey    ir.Expr
	outerFilter *ir.Filter
	outerBase   ir.Node
	outerScan   *ir.Scan
	innerBase   ir.Node
	innerScan   *ir.Scan
	sq          *ir.Subquery
	keepConjs   []ir.Expr
	inSetMode   ir.InSetMode
	op          string
}

// matchSymmetricSemiJoinDC recognizes an ungrouped distinct_count(X) over a
// positive single-column IN subquery, correlated EXISTS subquery, or left semi
// join on X where both sides scan direct columns without nested subqueries.
func matchSymmetricSemiJoinDC(agg *ir.Aggregate) (symmetricSemiJoinDC, bool) {
	var zero symmetricSemiJoinDC
	if agg == nil || len(agg.Groups) != 0 || len(agg.Aggs) == 0 {
		return zero, false
	}
	var outerCol string
	for _, ag := range agg.Aggs {
		if ag.Agg == nil || ag.Agg.Func == nil || ag.Agg.Func.Name != "distinct_count" ||
			ag.Agg.Filter != nil || len(ag.Agg.Args) != 1 {
			return zero, false
		}
		ref, ok := ag.Agg.Args[0].(*ir.FieldRef)
		if !ok || ref.Name == "" {
			return zero, false
		}
		if outerCol == "" {
			outerCol = ref.Name
		} else if outerCol != ref.Name {
			return zero, false
		}
	}
	in := unwrapPassthroughProjects(agg.Input, outerCol)
	switch node := in.(type) {
	case *ir.Filter:
		var conjBuf [8]ir.Expr
		conjs := ir.AppendConjuncts(conjBuf[:0], node.Cond)
		var sq *ir.Subquery
		var keep []ir.Expr
		for _, c := range conjs {
			if cand, isSQ := c.(*ir.Subquery); isSQ {
				if sq != nil || (cand.Mode != ir.SubqueryIn && cand.Mode != ir.SubqueryExists) || cand.Not || len(cand.Args) != 1 {
					return zero, false
				}
				ref, ok := cand.Args[0].(*ir.FieldRef)
				if !ok || ref.Name != outerCol {
					return zero, false
				}
				sq = cand

				continue
			}
			if hasSubquery(c) {
				return zero, false
			}
			keep = append(keep, c)
		}
		if sq == nil {
			return zero, false
		}
		outerBase := node.Input
		if len(keep) > 0 {
			outerBase = &ir.Filter{Input: outerBase, Cond: ir.And(keep...)}
		}
		outerScan, ok := linearScanOf(outerBase)
		if !ok || !isDirectScanColumn(outerBase, outerCol) {
			return zero, false
		}

		streamPlan, innerScan, _, ok := extractValueSetSubquery(sq.Plan)
		if !ok {
			return zero, false
		}
		innerProj, ok := streamPlan.(*ir.Project)
		if !ok || innerProj.Drop || len(innerProj.Names) != 1 {
			return zero, false
		}
		innerCol := innerProj.Names[0]
		innerBase := innerProj.Input
		if !isDirectScanColumn(innerBase, innerCol) {
			return zero, false
		}

		inSetMode := ir.InSetSQL
		if sq.Mode == ir.SubqueryExists {
			inSetMode = ir.InSetExists
		}

		return symmetricSemiJoinDC{
			outerCol:    outerCol,
			innerCol:    innerCol,
			outerKey:    sq.Args[0],
			outerFilter: node,
			outerBase:   outerBase,
			outerScan:   outerScan,
			innerBase:   innerBase,
			innerScan:   innerScan,
			sq:          sq,
			keepConjs:   keep,
			inSetMode:   inSetMode,
			op:          "subquery",
		}, true

	case *ir.Join:
		if node.Kind != ir.JoinSemi || node.Cond != nil || len(node.LeftKeys) != 1 || len(node.RightKeys) != 1 {
			return zero, false
		}
		leftRef, ok := node.LeftKeys[0].(*ir.FieldRef)
		if !ok || leftRef.Name != outerCol {
			return zero, false
		}
		rightRef, ok := node.RightKeys[0].(*ir.FieldRef)
		if !ok || rightRef.Name == "" {
			return zero, false
		}
		outerScan, ok := linearScanOf(node.Left)
		if !ok || !isDirectScanColumn(node.Left, outerCol) {
			return zero, false
		}
		innerScan, ok := linearScanOf(node.Right)
		if !ok || !isDirectScanColumn(node.Right, rightRef.Name) {
			return zero, false
		}

		return symmetricSemiJoinDC{
			outerCol:  outerCol,
			innerCol:  rightRef.Name,
			outerKey:  leftRef,
			outerBase: node.Left,
			outerScan: outerScan,
			innerBase: node.Right,
			innerScan: innerScan,
			inSetMode: ir.InSetKey,
			op:        "join",
		}, true

	default:
		return zero, false
	}
}

// isNonEmptyColPred reports whether e is a direct col != "" predicate on col.
func isNonEmptyColPred(e ir.Expr, col string) bool {
	x, ok := e.(*ir.Binary)
	if !ok || x.Op != ir.OpNe {
		return false
	}
	if ref, ok := x.L.(*ir.FieldRef); ok && ref.Name == col {
		if lit, ok := x.R.(*ir.Literal); ok {
			s, isStr := lit.V.(string)
			return isStr && s == ""
		}
	}
	if ref, ok := x.R.(*ir.FieldRef); ok && ref.Name == col {
		if lit, ok := x.L.(*ir.Literal); ok {
			s, isStr := lit.V.(string)
			return isStr && s == ""
		}
	}
	return false
}

func overlapsColPath(a, b string) bool {
	return a == b || hasDotPrefix(a, b) || hasDotPrefix(b, a)
}

func projectKeepsCol(x *ir.Project, col string) bool {
	if x.Drop {
		return !slices.ContainsFunc(x.Names, func(name string) bool {
			return ir.IsNamePattern(name) || overlapsColPath(name, col)
		})
	}
	return slices.Contains(x.Names, col)
}

func hideKeepsCol(x *ir.Hide, col string) bool {
	if x.Fields.Hides(col) {
		return false
	}
	for _, h := range x.Fields {
		if overlapsColPath(h, col) {
			return false
		}
	}
	return true
}

func (r *run) isColstoreSnapshotScan(scan *ir.Scan) bool {
	if scan == nil || scan.TableFunc != nil {
		return false
	}
	for _, src := range scan.Sources {
		if strings.HasPrefix(src.Name, pushedSource) || r.ran[src.Name] != nil || strings.HasPrefix(src.Name, "system.") {
			return false
		}
	}
	if _, isExt, err := r.externalSource(scan); err != nil || isExt {
		return false
	}
	return true
}

// nodeHasNonEmptyFilter reports whether any filter along the linear chain of n
// already contains a col != "" conjunct.
func nodeHasNonEmptyFilter(n ir.Node, col string) bool {
	var buf [8]ir.Expr
	for cur := n; cur != nil; {
		switch x := cur.(type) {
		case *ir.Filter:
			for _, c := range ir.AppendConjuncts(buf[:0], x.Cond) {
				if isNonEmptyColPred(c, col) {
					return true
				}
			}
			cur = x.Input
		case *ir.Project:
			if !projectKeepsCol(x, col) {
				return false
			}
			cur = x.Input
		case *ir.Hide:
			if !hideKeepsCol(x, col) {
				return false
			}
			cur = x.Input
		case *ir.Compute:
			for _, a := range x.Assigns {
				if overlapsColPath(a.Name, col) {
					return false
				}
			}
			cur = x.Input
		default:
			return false
		}
	}
	return false
}

// stripNonEmptyColFilter removes direct col != "" conjuncts along the linear
// chain of n when empty strings are already dropped by SkipEmpty.
func stripNonEmptyColFilter(n ir.Node, col string) ir.Node {
	switch x := n.(type) {
	case *ir.Filter:
		in := stripNonEmptyColFilter(x.Input, col)
		var buf, keptBuf [8]ir.Expr
		conjs := ir.AppendConjuncts(buf[:0], x.Cond)
		kept := keptBuf[:0]
		removed := false
		for _, c := range conjs {
			if isNonEmptyColPred(c, col) {
				removed = true
				continue
			}
			kept = append(kept, c)
		}
		if !removed {
			if in == x.Input {
				return x
			}
			return &ir.Filter{Input: in, Cond: x.Cond}
		}
		if len(kept) == 0 {
			return in
		}
		if len(kept) == 1 {
			return &ir.Filter{Input: in, Cond: kept[0]}
		}
		return &ir.Filter{Input: in, Cond: ir.And(slices.Clone(kept)...)}
	case *ir.Project:
		if !projectKeepsCol(x, col) {
			return x
		}
		in := stripNonEmptyColFilter(x.Input, col)
		if in == x.Input {
			return x
		}
		return x.WithInputs([]ir.Node{in})
	case *ir.Hide:
		if !hideKeepsCol(x, col) {
			return x
		}
		in := stripNonEmptyColFilter(x.Input, col)
		if in == x.Input {
			return x
		}
		return x.WithInputs([]ir.Node{in})
	case *ir.Compute:
		for _, a := range x.Assigns {
			if overlapsColPath(a.Name, col) {
				return x
			}
		}
		in := stripNonEmptyColFilter(x.Input, col)
		if in == x.Input {
			return x
		}
		return x.WithInputs([]ir.Node{in})
	default:
		return n
	}
}

func stripNonEmptyConjuncts(conjs []ir.Expr, col string) []ir.Expr {
	if !slices.ContainsFunc(conjs, func(c ir.Expr) bool { return isNonEmptyColPred(c, col) }) {
		return conjs
	}
	out := make([]ir.Expr, 0, len(conjs)-1)
	for _, c := range conjs {
		if !isNonEmptyColPred(c, col) {
			out = append(out, c)
		}
	}
	return out
}

func (r *run) semiJoinValueSetCap() (maxKeys int, explicit bool) {
	threshold := valueSetCardinalityThreshold
	if threshold != defaultValueSetCardinalityThreshold {
		return threshold, true
	}
	maxKeys = threshold
	if r.budget != nil && r.budget.Limit() > 0 {
		avail := r.budget.Limit() - r.budget.Used()
		// Reserve up to 40% of remaining budget (~32 B/key including hash slots).
		byBudget := int(max(0, avail*2/5) / 32)
		maxKeys = min(maxKeys, max(1_000_000, byBudget))
	}
	return maxKeys, false
}

// addColFilter attaches cond to the nearest Filter above Scan (or directly
// above Scan) along a direct-column linear chain, avoiding filters above Hide.
func addColFilter(n ir.Node, cond ir.Expr) ir.Node {
	switch x := n.(type) {
	case *ir.Filter:
		return &ir.Filter{Input: x.Input, Cond: ir.And(x.Cond, cond)}
	case *ir.Scan:
		return &ir.Filter{Input: x, Cond: cond}
	case *ir.Project, *ir.Hide, *ir.Compute:
		ins := n.Inputs()
		if len(ins) == 1 {
			return n.WithInputs([]ir.Node{addColFilter(ins[0], cond)})
		}
	}
	return &ir.Filter{Input: n, Cond: cond}
}

func nonEmptyColExpr(col string) ir.Expr {
	return &ir.Binary{
		Op: ir.OpNe,
		L:  &ir.FieldRef{Name: col, T: ir.Any},
		R:  ir.StringLit(""),
		T:  ir.Bool,
	}
}

func isDirectScanColumn(n ir.Node, col string) bool {
	for cur := n; cur != nil; {
		switch x := cur.(type) {
		case *ir.Scan:
			for _, e := range x.Prune {
				if hasSubquery(e) {
					return false
				}
			}

			return true
		case *ir.Filter:
			if hasSubquery(x.Cond) {
				return false
			}
			cur = x.Input
		case *ir.Project:
			if !projectKeepsCol(x, col) {
				return false
			}
			cur = x.Input
		case *ir.Hide:
			if !hideKeepsCol(x, col) {
				return false
			}
			cur = x.Input
		case *ir.Compute:
			for _, a := range x.Assigns {
				if overlapsColPath(a.Name, col) || hasSubquery(a.Expr) {
					return false
				}
			}
			cur = x.Input
		default:
			return false
		}
	}

	return false
}

// snapshotStringOnly reports whether every part in snap is open and holds only
// string (and possibly null) values at path, with no shredded sub-objects or
// unshredded overflow values. When true on both sides of a dc(X) semi-join,
// membership is pure string equality so build and probe sides are
// mathematically symmetric.
func snapshotStringOnly(snap *colstore.Snapshot, path string) bool {
	if snap == nil {
		return false
	}
	const (
		nullBit   = uint8(1 << vec.KindNull)
		strOrNull = uint8(1<<vec.KindString) | nullBit
	)
	for _, h := range snap.Parts() {
		p, lease, ok := h.TryPin()
		if !ok || p.HasRest() || p.HasObject(path) {
			lease.Release()
			return false
		}
		for i := 1; i < len(path); i++ {
			if path[i] == '.' {
				if ancID, ok := p.PathID(path[:i]); ok {
					kinds, known := p.CachedKinds(ancID)
					if !known || kinds&^nullBit != 0 {
						lease.Release()
						return false
					}
				}
			}
		}
		id, ok := p.PathID(path)
		if !ok {
			lease.Release()
			continue
		}
		kinds, ok := p.CachedKinds(id)
		lease.Release()
		if !ok || kinds&^strOrNull != 0 {
			return false
		}
	}

	return true
}

func (r *run) prepareScanSnapshot(scan *ir.Scan) (*colstore.Snapshot, error) {
	snap, err := r.openSnapshot(scan)
	if err != nil {
		return nil, err
	}
	if !snap.NeedsPrepare() {
		return snap, nil
	}
	hasLo, lo, hasHi, hi, empty := scan.Time.ResolveNanos(r.opts.Now)
	minT, maxT := int64(-1<<63), int64(1<<63-1)
	if empty {
		minT, maxT = math.MaxInt64, math.MinInt64
	} else {
		if hasLo {
			minT = lo
		}
		if hasHi {
			maxT = hi
		}
	}
	prepared, owned, err := snap.PrepareTimeRange(r.ctx, minT, maxT)
	if err != nil {
		snap.Release()

		return nil, err
	}
	if owned {
		snap.Release()

		return prepared, nil
	}

	return snap, nil
}

// resolveSymmetricSemiJoinDC handles symmetric string-only ungrouped dc(X)
// semi-joins using sub-millisecond row estimation:
//   - When both sides exceed valueSetCardinalityThreshold, runs 64-partitioned
//     hash intersection directly and replaces agg with the 1-row count.
//   - Otherwise builds ValueSet on the smaller estimated side and probes the
//     larger side (which fuses onto ValueSet's atomic bitmap in exec).
func resolveSymmetricSemiJoinDC(r *run, agg *ir.Aggregate) (ir.Node, []string, bool, error) {
	if r.opts.rows || r.opts.noValueSet {
		return nil, nil, false, nil
	}
	m, ok := matchSymmetricSemiJoinDC(agg)
	if !ok || !r.isColstoreSnapshotScan(m.outerScan) || !r.isColstoreSnapshotScan(m.innerScan) {
		return nil, nil, false, nil
	}
	wrapInnerErr := func(err error) error {
		err = r.budget.Check(err)
		if m.op == "subquery" {
			return fmt.Errorf("subquery: %w", err)
		}
		return err
	}

	outerSnap, err := r.prepareScanSnapshot(m.outerScan)
	if err != nil {
		return nil, nil, true, err
	}
	defer outerSnap.Release()
	innerSnap := outerSnap
	if !sameScanSnapshot(m.outerScan, m.innerScan) {
		var err error
		innerSnap, err = r.prepareScanSnapshot(m.innerScan)
		if err != nil {
			return nil, nil, true, wrapInnerErr(err)
		}
		defer innerSnap.Release()
	}

	if !snapshotStringOnly(outerSnap, m.outerCol) || !snapshotStringOnly(innerSnap, m.innerCol) {
		return nil, nil, false, nil
	}

	// Propagate col != "" across the equi-join key for block-bounds row
	// estimation, then strip row-level col != "" filters from the scan/probe
	// plans and let ValueSetOptions.SkipEmpty skip empty strings without
	// decoding stringLengths on every block.
	outerNonEmpty := nodeHasNonEmptyFilter(m.outerBase, m.outerCol)
	innerNonEmpty := nodeHasNonEmptyFilter(m.innerBase, m.innerCol)
	skipEmpty := outerNonEmpty || innerNonEmpty

	estOuterBase := m.outerBase
	estInnerBase := m.innerBase
	if outerNonEmpty && !innerNonEmpty {
		estInnerBase = addColFilter(estInnerBase, nonEmptyColExpr(m.innerCol))
	} else if innerNonEmpty && !outerNonEmpty {
		estOuterBase = addColFilter(estOuterBase, nonEmptyColExpr(m.outerCol))
	}

	execOuterBase := m.outerBase
	execInnerBase := m.innerBase
	execKeepConjs := m.keepConjs
	if skipEmpty {
		execOuterBase = stripNonEmptyColFilter(execOuterBase, m.outerCol)
		execInnerBase = stripNonEmptyColFilter(execInnerBase, m.innerCol)
		execKeepConjs = stripNonEmptyConjuncts(execKeepConjs, m.outerCol)
	}

	before := r.acct.Held()
	planProj := func(base ir.Node, col string) (exec.Node, error) {
		projIR := &ir.Project{Input: irplan.BindScanTime(base, r.opts.Now), Names: []string{col}}
		return irplan.Plan(&ir.Plan{Root: projIR}, irplan.Options{Now: r.opts.Now, Ctx: r.ctx, Account: &r.acct})
	}
	estOuterPlan, err := planProj(estOuterBase, m.outerCol)
	if err != nil {
		_ = r.acct.Set(before)
		var le *mem.LimitError
		if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, true, r.budget.Check(err)
		}

		return nil, nil, false, nil
	}
	estInnerPlan, err := planProj(estInnerBase, m.innerCol)
	if err != nil {
		_ = r.acct.Set(before)
		var le *mem.LimitError
		if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil, true, wrapInnerErr(err)
		}

		return nil, nil, false, nil
	}
	outerExecPlan := estOuterPlan
	if execOuterBase != estOuterBase {
		outerExecPlan, err = planProj(execOuterBase, m.outerCol)
		if err != nil {
			_ = r.acct.Set(before)
			var le *mem.LimitError
			if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, nil, true, r.budget.Check(err)
			}

			return nil, nil, false, nil
		}
	}
	innerExecPlan := estInnerPlan
	if execInnerBase != estInnerBase {
		innerExecPlan, err = planProj(execInnerBase, m.innerCol)
		if err != nil {
			_ = r.acct.Set(before)
			var le *mem.LimitError
			if errors.As(err, &le) || r.budget.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, nil, true, wrapInnerErr(err)
			}

			return nil, nil, false, nil
		}
	}

	estOpts := exec.Options{ScanText: r.opts.scanText}
	estOuter, err := exec.EstimateRows(r.ctx, outerSnap, estOuterPlan, estOpts)
	if err != nil {
		_ = r.acct.Set(before)
		if errors.Is(err, exec.ErrUnsupported) {
			return nil, nil, false, nil
		}

		return nil, nil, true, r.budget.Check(err)
	}
	estInner, err := exec.EstimateRows(r.ctx, innerSnap, estInnerPlan, estOpts)
	if err != nil {
		_ = r.acct.Set(before)
		if errors.Is(err, exec.ErrUnsupported) {
			return nil, nil, false, nil
		}

		return nil, nil, true, wrapInnerErr(err)
	}

	aggNames := make([]string, len(agg.Aggs))
	for i, ag := range agg.Aggs {
		aggNames[i] = ag.Name
	}
	makeScalarNode := func(count int64) (ir.Node, []string, bool, error) {
		r.recordColdWarnings(agg)
		var warnings []string
		if m.sq != nil {
			r.recordColdWarnings(m.sq.Plan)
			warnings = append(warnings, r.absentFields(m.sq.Plan)...)
		}
		warnings = append(warnings, r.absentFields(agg)...)
		res := exec.NewScalarIntResult(aggNames, count)

		return r.registerPushed(res, agg.Schema()), warnings, true, nil
	}
	makeSwappedNode := func(vs *exec.ValueSet) (ir.Node, []string, bool, error) {
		r.sets = append(r.sets, vs)
		r.recordColdWarnings(m.outerBase)
		warnings := r.absentFields(agg)
		swappedFilter := &ir.Filter{
			Input: execInnerBase,
			Cond:  &ir.InSet{X: &ir.FieldRef{Name: m.innerCol, T: ir.Any}, Set: vs, Mode: m.inSetMode},
		}
		swappedAggs := make([]ir.NamedAgg, len(agg.Aggs))
		for i, ag := range agg.Aggs {
			cp := *ag.Agg
			cp.Args = []ir.Expr{&ir.FieldRef{Name: m.innerCol, T: ir.Any}}
			swappedAggs[i] = ir.NamedAgg{Name: ag.Name, Agg: &cp}
		}

		return &ir.Aggregate{Input: swappedFilter, Aggs: swappedAggs}, warnings, true, nil
	}
	makeDirectNode := func(vs *exec.ValueSet) (ir.Node, []string, bool, error) {
		r.sets = append(r.sets, vs)
		var warnings []string
		if m.sq != nil {
			warnings = r.absentFields(m.sq.Plan)
		}
		inSet := &ir.InSet{X: m.outerKey, Set: vs, Mode: m.inSetMode}
		var outFilter ir.Node
		if m.outerFilter != nil {
			var cond ir.Expr = inSet
			if len(execKeepConjs) > 0 {
				cond = ir.And(append(slices.Clone(execKeepConjs), inSet)...)
			}
			outFilter = &ir.Filter{Input: m.outerFilter.Input, Cond: cond}
		} else {
			outFilter = &ir.Filter{Input: execOuterBase, Cond: inSet}
		}
		cp := *agg
		cp.Input = outFilter

		return &cp, warnings, true, nil
	}

	maxKeys, explicitCap := r.semiJoinValueSetCap()
	vsOpts := exec.ValueSetOptions{
		ScanText:   r.opts.scanText,
		Workers:    r.opts.Workers,
		MaxWorkers: r.opts.MaxWorkers,
		Budget:     r.budget,
		DropNulls:  true,
		SkipEmpty:  skipEmpty,
		Op:         m.op,
	}

	runPartitioned := func() (ir.Node, []string, bool, error) {
		cnt, ierr := exec.IntersectDistinct(r.ctx, outerSnap, outerExecPlan, innerSnap, innerExecPlan, estOuter, estInner, vsOpts)
		if errors.Is(ierr, exec.ErrUnsupported) {
			_ = r.acct.Set(before)

			return nil, nil, false, nil
		}
		if ierr != nil {
			return nil, nil, true, wrapInnerErr(ierr)
		}

		return makeScalarNode(cnt)
	}

	// When both sides exceed maxKeys, run 64-partitioned hash intersection
	// directly without an aborted ValueSet build pass.
	if maxKeys > 0 && estOuter > uint64(maxKeys) && estInner > uint64(maxKeys) {
		return runPartitioned()
	}

	buildOpts := vsOpts
	buildOpts.MaxKeys = maxKeys
	buildOpts.StopOnSpill = !explicitCap && r.budget != nil && r.budget.Limit() > 0

	isTooLarge := func(err error) bool {
		return errors.Is(err, exec.ErrValueSetTooLarge) || errors.Is(err, exec.ErrSpillRequired)
	}

	outerPageScan := exec.PlanHasPageScanFilter(outerExecPlan)
	innerPageScan := exec.PlanHasPageScanFilter(innerExecPlan)
	buildOuterFirst := estOuter < estInner
	if outerPageScan && !innerPageScan && (maxKeys <= 0 || estInner <= uint64(maxKeys)) && estInner <= 4*max(1, estOuter) {
		buildOuterFirst = false
	} else if innerPageScan && !outerPageScan && (maxKeys <= 0 || estOuter <= uint64(maxKeys)) && estOuter <= 4*max(1, estInner) {
		buildOuterFirst = true
	}

	if buildOuterFirst {
		// Outer is chosen as build side: build ValueSet on outer and probe inner.
		vs, cerr := exec.CollectValueSet(r.ctx, outerSnap, outerExecPlan, buildOpts)
		switch {
		case errors.Is(cerr, exec.ErrUnsupported):
			_ = r.acct.Set(before)

			return nil, nil, false, nil
		case isTooLarge(cerr):
			// Outer exceeded threshold; try inner only if it may fit below maxKeys.
			if maxKeys <= 0 || estInner <= uint64(maxKeys) {
				innerVS, ierr := exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, buildOpts)
				switch {
				case ierr == nil:
					if innerVS.IsEmpty() {
						innerVS.Release()

						return makeScalarNode(0)
					}

					return makeDirectNode(innerVS)
				case isTooLarge(ierr):
					return runPartitioned()
				case errors.Is(ierr, exec.ErrUnsupported):
					_ = r.acct.Set(before)

					return nil, nil, false, nil
				default:
					return nil, nil, true, wrapInnerErr(ierr)
				}
			}

			return runPartitioned()
		case cerr != nil:
			return nil, nil, true, r.budget.Check(cerr)
		}
		if vs.IsEmpty() {
			vs.Release()

			return makeScalarNode(0)
		}

		return makeSwappedNode(vs)
	}

	// Inner is chosen as build side: build ValueSet on inner and probe outer.
	vs, cerr := exec.CollectValueSet(r.ctx, innerSnap, innerExecPlan, buildOpts)
	switch {
	case errors.Is(cerr, exec.ErrUnsupported):
		_ = r.acct.Set(before)

		return nil, nil, false, nil
	case isTooLarge(cerr):
		// Inner exceeded threshold; try outer only if it may fit below maxKeys.
		if maxKeys <= 0 || estOuter <= uint64(maxKeys) {
			outerVS, oerr := exec.CollectValueSet(r.ctx, outerSnap, outerExecPlan, buildOpts)
			switch {
			case oerr == nil:
				if outerVS.IsEmpty() {
					outerVS.Release()

					return makeScalarNode(0)
				}

				return makeSwappedNode(outerVS)
			case isTooLarge(oerr):
				return runPartitioned()
			case errors.Is(oerr, exec.ErrUnsupported):
				_ = r.acct.Set(before)

				return nil, nil, false, nil
			default:
				return nil, nil, true, r.budget.Check(oerr)
			}
		}

		return runPartitioned()
	case cerr != nil:
		return nil, nil, true, wrapInnerErr(cerr)
	}
	if vs.IsEmpty() {
		vs.Release()

		return makeScalarNode(0)
	}

	return makeDirectNode(vs)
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
	res, err := runPlan(r.ctx, &ir.Plan{Root: plan}, r.tables, r.opts, r.ran)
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
	if !r.isColstoreSnapshotScan(innerScan) {
		return nil, nil, false, nil
	}
	if canProbeOuter && !r.isColstoreSnapshotScan(outerScan) {
		canProbeOuter = false
	}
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
	if !ok || !r.isColstoreSnapshotScan(outerScan) || !r.isColstoreSnapshotScan(innerScan) {
		return nil, false, nil
	}
	// Let resolveSymmetricSemiJoinDC handle positive direct-column IN, EXISTS,
	// and left semi joins so they use sub-ms EstimateRows, non-empty predicate
	// pushdown, 64-partition IntersectDistinct above the threshold, and fusedDC
	// with deferred unindexed post-filters (match_phrase).
	if !not {
		if _, sym := matchSymmetricSemiJoinDC(agg); sym {
			return nil, false, nil
		}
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
		if !ok || !projectKeepsCol(p, col) {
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
			if x.TableFunc != nil {
				return nil, false
			}
			for _, src := range x.Sources {
				if strings.HasPrefix(src.Name, pushedSource) {
					return nil, false
				}
			}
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
	ut, _ := r.tables.(unavailableTables)
	names, named := r.sources(scan)
	for _, name := range names {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		snap, ok := r.tableSnapshot(name)
		switch {
		case ok:
			snaps = append(snaps, snap)
		case ut != nil && ut.IsSkippedUnavailable(name):
			// Multi-index scan already recorded a warning for this set-aside index.
		case named[name] && name != defaultIndex:
			return nil, fmt.Errorf("%w: %s", ErrNoIndex, name)
		}
	}
	if len(snaps) == 1 {
		out := snaps[0]
		snaps = nil

		return out, nil
	}

	return colstore.Union(snaps...), nil
}

func sameScanSnapshot(a, b *ir.Scan) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil || len(a.Sources) != len(b.Sources) {
		return false
	}
	for i := range a.Sources {
		if a.Sources[i] != b.Sources[i] {
			return false
		}
	}
	if (a.Time == nil) != (b.Time == nil) {
		return false
	}
	if a.Time != nil && *a.Time != *b.Time {
		return false
	}

	return true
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

	hasMin, minT, hasMax, maxT, empty := scan.Time.ResolveNanos(r.opts.Now)
	if empty {
		return 0, true
	}
	var total uint64
	for _, h := range snap.Parts() {
		lo, hi := h.MetaTimeBounds()
		if hasMin && hi < minT {
			continue
		}
		if hasMax && lo >= maxT {
			continue
		}
		total += h.MetaRows()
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
