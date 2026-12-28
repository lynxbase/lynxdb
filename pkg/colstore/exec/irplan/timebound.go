package irplan

import (
	"math"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// BindScanTime returns root with every Scan directly beneath a Filter narrowed
// by query-constant comparisons against _time resolved at now, including inside
// subqueries. It never mutates root and returns root unchanged when no scan
// tightens.
func BindScanTime(root ir.Node, now time.Time) ir.Node {
	if root == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	out, _ := bindScanTimeNode(root, now)

	return out
}

func bindScanTimeNode(n ir.Node, now time.Time) (ir.Node, bool) {
	switch x := n.(type) {
	case *ir.Filter:
		in, inChanged := bindScanTimeNode(x.Input, now)
		cond, condChanged := bindScanTimeSubqueries(x.Cond, now)
		if scan, isScan := in.(*ir.Scan); isScan {
			if narrowed, ok := narrowScanFromFilter(scan, cond, now); ok {
				in, inChanged = narrowed, true
			}
		}
		if !inChanged && !condChanged {
			return n, false
		}

		return &ir.Filter{Input: in, Cond: cond}, true
	case *ir.Compute:
		in, inChanged := bindScanTimeNode(x.Input, now)
		var assigns []ir.Assign
		for i, a := range x.Assigns {
			e, changed := bindScanTimeSubqueries(a.Expr, now)
			if changed && assigns == nil {
				assigns = make([]ir.Assign, len(x.Assigns))
				copy(assigns, x.Assigns[:i])
			}
			if assigns != nil {
				assigns[i] = ir.Assign{Name: a.Name, Expr: e}
			}
		}
		if !inChanged && assigns == nil {
			return n, false
		}
		if assigns == nil {
			assigns = x.Assigns
		}

		return &ir.Compute{Input: in, Assigns: assigns}, true
	}
	var inBuf [2]ir.Node
	ins := ir.AppendInputs(inBuf[:0], n)
	if len(ins) == 0 {
		return n, false
	}
	var outs []ir.Node
	for i, in := range ins {
		next, changed := bindScanTimeNode(in, now)
		if changed && outs == nil {
			outs = make([]ir.Node, len(ins))
			copy(outs, ins[:i])
		}
		if outs != nil {
			outs[i] = next
		}
	}
	if outs == nil {
		return n, false
	}

	return n.WithInputs(outs), true
}

func bindScanTimeSubqueries(e ir.Expr, now time.Time) (ir.Expr, bool) {
	if !exprHasSubquery(e) {
		return e, false
	}
	changed := false
	out := ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
		sq, ok := x.(*ir.Subquery)
		if !ok {
			return x
		}
		next, subChanged := bindScanTimeNode(sq.Plan, now)
		if !subChanged {
			return x
		}
		changed = true
		cp := *sq
		cp.Plan = next

		return &cp
	})

	return out, changed
}

func exprHasSubquery(e ir.Expr) bool {
	if e == nil {
		return false
	}
	if _, ok := e.(*ir.Subquery); ok {
		return true
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if exprHasSubquery(c) {
			return true
		}
	}

	return false
}

// ScanTimeRange returns the effective [earliest, latest) bounds for scan after
// intersecting scan.Time with any query-constant _time comparisons in cond
// (which may be nil when no filter sits directly above scan) at reference time
// now. When empty is true, the combined time predicate is unsatisfiable and no
// events can match. Zero earliest or latest indicates an open end.
func ScanTimeRange(scan *ir.Scan, cond ir.Expr, now time.Time) (earliest, latest time.Time, empty bool) {
	if scan != nil && scan.Time != nil {
		earliest, latest = scan.Time.Resolve(now)
	}
	if cond != nil {
		hasLo, lo, hasHi, hi, condEmpty := filterTimeBounds(cond, now)
		if condEmpty {
			return earliest, latest, true
		}
		if hasLo {
			t := time.Unix(0, lo).UTC()
			if earliest.IsZero() || t.After(earliest) {
				earliest = t
			}
		}
		if hasHi {
			t := time.Unix(0, hi).UTC()
			if latest.IsZero() || t.Before(latest) {
				latest = t
			}
		}
	}
	if !earliest.IsZero() && earliest.After(ir.MaxNanoTime) {
		return earliest, latest, true
	}
	if !latest.IsZero() && !latest.After(ir.MinNanoTime) {
		return earliest, latest, true
	}
	if !earliest.IsZero() && !latest.IsZero() && !latest.After(earliest) {
		return earliest, latest, true
	}

	return earliest, latest, false
}

// filterTimeBounds extracts tight [lo, hi) nanosecond bounds from any
// query-constant _time conjuncts in cond at reference time now.
func filterTimeBounds(cond ir.Expr, now time.Time) (hasLo bool, lo int64, hasHi bool, hi int64, empty bool) {
	var t *translator
	var buf [8]ir.Expr
	for _, c := range ir.AppendConjuncts(buf[:0], cond) {
		op, rhs, ok := timeFilterComparison(c)
		if !ok || !isQueryConstExpr(rhs) {
			continue
		}
		v, ok := evalTimeExpr(&t, rhs, now)
		if !ok {
			continue
		}
		switch op {
		case ir.OpGe:
			if !hasLo || v > lo {
				lo, hasLo = v, true
			}
		case ir.OpGt:
			if v == math.MaxInt64 {
				empty = true
			} else if next := v + 1; !hasLo || next > lo {
				lo, hasLo = next, true
			}
		case ir.OpLt:
			if !hasHi || v < hi {
				hi, hasHi = v, true
			}
		case ir.OpLe:
			if v < math.MaxInt64 {
				if next := v + 1; !hasHi || next < hi {
					hi, hasHi = next, true
				}
			}
		case ir.OpEq:
			if !hasLo || v > lo {
				lo, hasLo = v, true
			}
			if v < math.MaxInt64 {
				if next := v + 1; !hasHi || next < hi {
					hi, hasHi = next, true
				}
			}
		}
	}

	return hasLo, lo, hasHi, hi, empty
}

// narrowScanFromFilter intersects scan.Time with any query-constant comparisons
// against _time in cond, returning a shallow copy of scan when tightened.
func narrowScanFromFilter(scan *ir.Scan, cond ir.Expr, now time.Time) (*ir.Scan, bool) {
	hasLo, lo, hasHi, hi, empty := filterTimeBounds(cond, now)
	if !hasLo && !hasHi && !empty {
		return scan, false
	}

	hasFinalLo, finalLo, hasFinalHi, finalHi, curEmpty := scan.Time.ResolveNanos(now)
	if curEmpty {
		return scan, false
	}

	narrowed := false
	if empty {
		if !hasFinalLo || !hasFinalHi || finalLo < finalHi {
			finalLo, hasFinalLo = math.MaxInt64, true
			finalHi, hasFinalHi = math.MinInt64, true
			narrowed = true
		}
	} else {
		if hasLo && (!hasFinalLo || lo > finalLo) {
			finalLo, hasFinalLo = lo, true
			narrowed = true
		}
		if hasHi && (!hasFinalHi || hi < finalHi) {
			finalHi, hasFinalHi = hi, true
			narrowed = true
		}
	}
	if !narrowed {
		return scan, false
	}

	cp := *scan
	tr := ir.TimeRange{}
	if hasFinalLo {
		tr.Earliest = ir.AbsoluteBound(time.Unix(0, finalLo))
	}
	if hasFinalHi {
		tr.Latest = ir.AbsoluteBound(time.Unix(0, finalHi))
	}
	cp.Time = &tr

	return &cp, true
}

// timeFilterComparison unpacks a comparison (or its negation) between _time and
// another expression, normalizing _time onto the left-hand side.
func timeFilterComparison(e ir.Expr) (ir.BinaryOp, ir.Expr, bool) {
	neg := false
	for {
		u, ok := e.(*ir.Unary)
		if !ok || u.Op != ir.OpNot {
			break
		}
		neg = !neg
		e = u.X
	}
	b, ok := e.(*ir.Binary)
	if !ok {
		return 0, nil, false
	}
	op := b.Op
	if neg {
		inv, hasInv := opposite[op]
		if !hasInv {
			return 0, nil, false
		}
		op = inv
	}
	switch op {
	case ir.OpEq, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
	default:
		return 0, nil, false
	}
	if f, ok := b.L.(*ir.FieldRef); ok && f.Name == ir.TimeColumn {
		return op, b.R, true
	}
	if f, ok := b.R.(*ir.FieldRef); ok && f.Name == ir.TimeColumn {
		return flipIRCompare(op), b.L, true
	}

	return 0, nil, false
}

func flipIRCompare(op ir.BinaryOp) ir.BinaryOp {
	switch op {
	case ir.OpLt:
		return ir.OpGt
	case ir.OpLe:
		return ir.OpGe
	case ir.OpGt:
		return ir.OpLt
	case ir.OpGe:
		return ir.OpLe
	}

	return op
}

// isQueryConstExpr reports whether e depends only on literals, relative times,
// and non-volatile scalar functions (including query-constant clock functions
// such as now, curdate, curtime, and unix_timestamp).
func isQueryConstExpr(e ir.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *ir.Literal, *ir.RelativeTime:
		return true
	case *ir.FieldRef, *ir.LambdaParam, *ir.Lambda, *ir.Subquery, *ir.AggCall, *ir.Search, *ir.InSet, *ir.Lookup:
		return false
	case *ir.Call:
		if x.Func == nil || x.Func.Kind != ir.ScalarFunc || x.Func.Volatile {
			return false
		}
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if !isQueryConstExpr(c) {
			return false
		}
	}

	return true
}

// evalTimeExpr resolves a query-constant timestamp expression to Unix
// nanoseconds at now. Common literal, relative-time, now(), curdate(), and
// duration-offset forms run without allocating; general expressions fall back
// to the irplan translator.
func evalTimeExpr(tp **translator, e ir.Expr, now time.Time) (int64, bool) {
	if ns, ok := evalSimpleTimeExpr(e, now); ok {
		return ns, true
	}
	t := *tp
	if t == nil {
		// Query-constant expressions contain no field refs or lambdas, so
		// env and params maps are never written.
		t = &translator{now: now, rows: true, fold: true}
		*tp = t
	}
	x, err := t.expr(e)
	if err != nil || x == nil || x.Op != exec.OpLiteral || x.Value.Kind != vec.KindInt {
		return 0, false
	}

	return x.Value.Int, true
}

func timeToNanoChecked(tm time.Time) (int64, bool) {
	if tm.Before(ir.MinNanoTime) || tm.After(ir.MaxNanoTime) {
		return 0, false
	}

	return tm.UnixNano(), true
}

func evalSimpleTimeExpr(e ir.Expr, now time.Time) (int64, bool) {
	switch x := e.(type) {
	case *ir.Literal:
		if tm, ok := x.V.(time.Time); ok {
			return timeToNanoChecked(tm)
		}
	case *ir.RelativeTime:
		if x.Bound != nil {
			return timeToNanoChecked(x.Bound.Resolve(now))
		}
	case *ir.Call:
		if x.Func != nil {
			if len(x.Args) == 0 {
				switch x.Func.Name {
				case "now":
					return timeToNanoChecked(now)
				case "curdate":
					u := now.UTC()
					y, m, d := u.Date()

					return timeToNanoChecked(time.Date(y, m, d, 0, 0, 0, 0, time.UTC))
				}
			}
			if x.Func.Name == "date_add" && len(x.Args) == 3 {
				if base, ok := evalSimpleTimeExpr(x.Args[0], now); ok {
					if n, ok := intLit(x.Args[1]); ok {
						if unit, ok := text(x.Args[2]); ok {
							if out, ok := irfunc.AddCalendar(time.Unix(0, base).UTC(), n, unit); ok {
								return timeToNanoChecked(out)
							}
						}
					}
				}
			}
		}
	case *ir.Binary:
		if x.Op != ir.OpAdd && x.Op != ir.OpSub {
			return 0, false
		}
		if d, ok := durationLit(x.R); ok {
			if base, ok := evalSimpleTimeExpr(x.L, now); ok {
				di := int64(d)
				if x.Op == ir.OpAdd {
					if (di > 0 && base > math.MaxInt64-di) || (di < 0 && base < math.MinInt64-di) {
						return 0, false
					}

					return base + di, true
				}
				if (di > 0 && base < math.MinInt64+di) || (di < 0 && base > math.MaxInt64+di) {
					return 0, false
				}

				return base - di, true
			}
		}
		if x.Op == ir.OpAdd {
			if d, ok := durationLit(x.L); ok {
				if base, ok := evalSimpleTimeExpr(x.R, now); ok {
					di := int64(d)
					if (di > 0 && base > math.MaxInt64-di) || (di < 0 && base < math.MinInt64-di) {
						return 0, false
					}

					return base + di, true
				}
			}
		}
	}

	return 0, false
}

func durationLit(e ir.Expr) (time.Duration, bool) {
	lit, ok := e.(*ir.Literal)
	if !ok {
		return 0, false
	}
	d, ok := lit.V.(time.Duration)

	return d, ok
}

func intLit(e ir.Expr) (int64, bool) {
	lit, ok := e.(*ir.Literal)
	if !ok {
		return 0, false
	}
	n, ok := lit.V.(int64)

	return n, ok
}
