package opt

import (
	"math"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// ColumnStats describes proven snapshot-wide value properties for a physical
// column read by a Scan.
type ColumnStats struct {
	// PureInt reports that every non-null value of the column across the
	// source is a 64-bit integer (no floats, strings, booleans, variants,
	// nested sub-objects, or unshredded overflow values).
	PureInt bool
	// PureString reports that every non-null value of the column across the
	// source is a string (no numbers, booleans, variants, nested sub-objects,
	// or unshredded overflow values).
	PureString bool
	// MaxRows is an upper bound on the number of non-null values the column
	// can contribute (zero when the column is absent or all-null).
	MaxRows uint64
	// MinInt and MaxInt bound every non-null integer value of the column when
	// PureInt is true and MaxRows > 0.
	MinInt int64
	MaxInt int64
}

func overlapsObjectPath(a, b string) bool {
	return a == b || hasObjectPrefix(a, b) || hasObjectPrefix(b, a)
}

// safeComputeDefs returns column definitions from an immediately preceding
// Compute whose values are unchanged at the Compute's output (not overwritten
// later and referencing only columns not reassigned at or after that index).
func safeComputeDefs(input ir.Node) map[string]ir.Expr {
	comp, ok := input.(*ir.Compute)
	if !ok || len(comp.Assigns) == 0 {
		return nil
	}
	defs := make(map[string]ir.Expr, len(comp.Assigns))
	for i, a := range comp.Assigns {
		overwritten := false
		for j := i + 1; j < len(comp.Assigns); j++ {
			if overlapsObjectPath(comp.Assigns[j].Name, a.Name) {
				overwritten = true
				break
			}
		}
		if overwritten {
			continue
		}
		safe := true
		ir.WalkExpr(a.Expr, func(x ir.Expr) bool {
			if !safe {
				return false
			}
			if ref, isRef := x.(*ir.FieldRef); isRef {
				for j := i; j < len(comp.Assigns); j++ {
					if overlapsObjectPath(ref.Name, comp.Assigns[j].Name) {
						safe = false
						break
					}
				}
			}
			return safe
		})
		if safe {
			defs[a.Name] = a.Expr
		}
	}
	return defs
}

// resolveScanColumnStats traces col backward through row-preserving operators
// to its originating Scan and queries opts.ColumnStats.
func resolveScanColumnStats(input ir.Node, col string, opts *Options) (ColumnStats, bool) {
	if opts == nil || opts.ColumnStats == nil || col == "" {
		return ColumnStats{}, false
	}
	for cur := input; cur != nil; {
		switch x := cur.(type) {
		case *ir.Scan:
			return opts.ColumnStats(x, col)
		case *ir.Filter, *ir.Sort, *ir.Reverse, *ir.Dedup:
			cur = x.Inputs()[0]
		case *ir.Limit:
			if x.Count == 0 {
				return ColumnStats{PureInt: true, PureString: true, MaxRows: 0}, true
			}
			st, ok := resolveScanColumnStats(x.Input, col, opts)
			if !ok {
				return ColumnStats{}, false
			}
			if x.Count > 0 && uint64(x.Count) < st.MaxRows {
				st.MaxRows = uint64(x.Count)
			}
			return st, true
		case *ir.TopN:
			if x.Count == 0 {
				return ColumnStats{PureInt: true, PureString: true, MaxRows: 0}, true
			}
			st, ok := resolveScanColumnStats(x.Input, col, opts)
			if !ok {
				return ColumnStats{}, false
			}
			if x.Count > 0 && uint64(x.Count) < st.MaxRows {
				st.MaxRows = uint64(x.Count)
			}
			return st, true
		case *ir.Project:
			if x.Drop {
				for _, name := range x.Names {
					if name == col || (ir.IsNamePattern(name) && ir.MatchName(name, col)) || overlapsObjectPath(name, col) {
						return ColumnStats{}, false
					}
				}
			} else {
				kept := false
				for _, name := range x.Names {
					if name == col || (ir.IsNamePattern(name) && ir.MatchName(name, col)) {
						kept = true
						break
					}
				}
				if !kept {
					return ColumnStats{}, false
				}
			}
			cur = x.Input
		case *ir.Hide:
			if x.Fields.Hides(col) {
				return ColumnStats{}, false
			}
			for _, h := range x.Fields {
				if overlapsObjectPath(h, col) {
					return ColumnStats{}, false
				}
			}
			cur = x.Input
		case *ir.Compute:
			for _, a := range x.Assigns {
				if overlapsObjectPath(a.Name, col) {
					return ColumnStats{}, false
				}
			}
			cur = x.Input
		default:
			return ColumnStats{}, false
		}
	}
	return ColumnStats{}, false
}

// resolveExprIntStats derives proven pure-integer bounds for expression e
// evaluated at aggInput.
func resolveExprIntStats(e ir.Expr, aggInput ir.Node, compDefs map[string]ir.Expr, opts *Options, depth int) (ColumnStats, bool) {
	if e == nil || depth > 8 || opts == nil || opts.ColumnStats == nil {
		return ColumnStats{}, false
	}
	switch x := e.(type) {
	case *ir.FieldRef:
		if comp, isComp := aggInput.(*ir.Compute); isComp {
			assigned := false
			for _, a := range comp.Assigns {
				if overlapsObjectPath(a.Name, x.Name) {
					assigned = true
					break
				}
			}
			if assigned {
				def, ok := compDefs[x.Name]
				if !ok {
					return ColumnStats{}, false
				}
				return resolveExprIntStats(def, aggInput, compDefs, opts, depth+1)
			}
			return resolveScanColumnStats(comp.Input, x.Name, opts)
		}
		return resolveScanColumnStats(aggInput, x.Name, opts)
	case *ir.Literal:
		if v, ok := x.V.(int64); ok && v != math.MinInt64 {
			return ColumnStats{PureInt: true, MaxRows: math.MaxUint64, MinInt: v, MaxInt: v}, true
		}
		return ColumnStats{}, false
	case *ir.Unary:
		if x.Op != ir.OpNeg || x.T.Kind == ir.KindFloat {
			return ColumnStats{}, false
		}
		st, ok := resolveExprIntStats(x.X, aggInput, compDefs, opts, depth+1)
		if !ok || !st.PureInt {
			return ColumnStats{}, false
		}
		if st.MaxRows == 0 {
			return ColumnStats{PureInt: true, MaxRows: 0}, true
		}
		if st.MinInt == math.MinInt64 || st.MaxInt == math.MinInt64 {
			return ColumnStats{}, false
		}
		return ColumnStats{
			PureInt: true,
			MaxRows: st.MaxRows,
			MinInt:  -st.MaxInt,
			MaxInt:  -st.MinInt,
		}, true
	case *ir.Binary:
		if x.T.Kind == ir.KindFloat {
			return ColumnStats{}, false
		}
		switch x.Op {
		case ir.OpAdd, ir.OpSub, ir.OpMul:
		default:
			return ColumnStats{}, false
		}
		stL, okL := resolveExprIntStats(x.L, aggInput, compDefs, opts, depth+1)
		if !okL || !stL.PureInt {
			return ColumnStats{}, false
		}
		stR, okR := resolveExprIntStats(x.R, aggInput, compDefs, opts, depth+1)
		if !okR || !stR.PureInt {
			return ColumnStats{}, false
		}
		if stL.MaxRows == 0 || stR.MaxRows == 0 {
			return ColumnStats{PureInt: true, MaxRows: 0}, true
		}
		maxRows := min(stL.MaxRows, stR.MaxRows)
		if maxRows == math.MaxUint64 {
			return ColumnStats{}, false
		}
		var corners [4]int64
		inputs := [4][2]int64{
			{stL.MinInt, stR.MinInt},
			{stL.MinInt, stR.MaxInt},
			{stL.MaxInt, stR.MinInt},
			{stL.MaxInt, stR.MaxInt},
		}
		for i, pair := range inputs {
			var v int64
			var ok bool
			switch x.Op {
			case ir.OpAdd:
				v, ok = addBoundedInt64(pair[0], pair[1])
			case ir.OpSub:
				v, ok = subBoundedInt64(pair[0], pair[1])
			case ir.OpMul:
				v, ok = mulBoundedInt64(pair[0], pair[1])
			}
			if !ok {
				return ColumnStats{}, false
			}
			corners[i] = v
		}
		lo, hi := corners[0], corners[0]
		for _, v := range corners[1:] {
			lo = min(lo, v)
			hi = max(hi, v)
		}
		return ColumnStats{PureInt: true, MaxRows: maxRows, MinInt: lo, MaxInt: hi}, true
	}
	return ColumnStats{}, false
}

func absInt64(v int64) uint64 {
	if v >= 0 {
		return uint64(v)
	}
	return uint64(-v)
}

func productFitsMaxInt64(a, b uint64) bool {
	hi, lo := bits.Mul64(a, b)
	return hi == 0 && lo <= math.MaxInt64
}

func addBoundedInt64(a, b int64) (int64, bool) {
	lo, carry := bits.Add64(uint64(a), uint64(b), 0)
	hi := (a >> 63) + (b >> 63) + int64(carry)
	v := int64(lo)
	if hi != (v>>63) || v == math.MinInt64 {
		return 0, false
	}
	return v, true
}

func subBoundedInt64(a, b int64) (int64, bool) {
	lo, borrow := bits.Sub64(uint64(a), uint64(b), 0)
	hi := (a >> 63) - (b >> 63) - int64(borrow)
	v := int64(lo)
	if hi != (v>>63) || v == math.MinInt64 {
		return 0, false
	}
	return v, true
}

func mulBoundedInt64(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	neg := (a < 0) != (b < 0)
	hi, lo := bits.Mul64(absInt64(a), absInt64(b))
	if hi != 0 || lo > math.MaxInt64 {
		return 0, false
	}
	if neg {
		return -int64(lo), true
	}
	return int64(lo), true
}
