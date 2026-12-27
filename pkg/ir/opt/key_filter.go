package opt

import (
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

const maxExactFloat64Int = 1 << 53

// canPushKeyFilter reports whether filter conjunct e over group or dedup key
// columns preserves semantics when evaluated before key canonicalization
// (whole-valued float64 -> int64 and MISSING -> NULL).
func canPushKeyFilter(
	e ir.Expr,
	input ir.Node,
	opts *Options,
	mapCol func(col string) (srcCol string, ok bool),
) bool {
	if e == nil {
		return false
	}
	valid := true
	hasUnprovenCol := false
	colSafeCache := make(map[string]bool, 4)
	isColFloatFree := func(srcCol string) bool {
		if safe, cached := colSafeCache[srcCol]; cached {
			return safe
		}
		safe := scanColFDRep(input, srcCol, opts) != fdRepUnknown || nodeGuaranteesString(input, srcCol)
		colSafeCache[srcCol] = safe
		return safe
	}

	ir.WalkExpr(e, func(x ir.Expr) bool {
		if !valid {
			return false
		}
		switch v := x.(type) {
		case *ir.FieldRef:
			srcCol, ok := mapCol(v.Name)
			if !ok || srcCol == "" {
				valid = false
				return false
			}
			if !isColFloatFree(srcCol) {
				hasUnprovenCol = true
			}
		case *ir.Search:
			if v.Field == "" {
				valid = false
				return false
			}
			if _, ok := mapCol(v.Field); !ok {
				valid = false
				return false
			}
		case *ir.Call:
			if v.Func == nil || !v.Func.Deterministic() {
				valid = false
				return false
			}
			switch v.Func.Name {
			case "typeof", "is_missing", "is_present":
				valid = false
				return false
			}
		case *ir.AggCall, *ir.BM25:
			valid = false
			return false
		}
		return valid
	})
	if !valid {
		return false
	}
	if !hasUnprovenCol {
		return true
	}
	return isFiberInvariantBool(e, mapCol, isColFloatFree)
}

func exprAllColsFloatFree(
	e ir.Expr,
	mapCol func(string) (string, bool),
	isColFloatFree func(string) bool,
) bool {
	safe := true
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if !safe {
			return false
		}
		if ref, ok := x.(*ir.FieldRef); ok {
			srcCol, found := mapCol(ref.Name)
			if !found || !isColFloatFree(srcCol) {
				safe = false
				return false
			}
		}
		return true
	})
	return safe
}

// isFiberInvariantBool reports whether boolean expression e evaluates to the
// exact same 3-valued truth value across every member of every AppendKey
// equivalence class ({MISSING, NULL} and {int64(i), float64(v)} with
// float64(i) == v).
func isFiberInvariantBool(
	e ir.Expr,
	mapCol func(string) (string, bool),
	isColFloatFree func(string) bool,
) bool {
	if e == nil {
		return false
	}
	if exprAllColsFloatFree(e, mapCol, isColFloatFree) {
		return true
	}
	isKeyRef := func(x ir.Expr) bool {
		ref, ok := x.(*ir.FieldRef)
		if !ok {
			return false
		}
		_, found := mapCol(ref.Name)
		return found
	}
	switch x := e.(type) {
	case *ir.Literal:
		return true
	case *ir.Search:
		if x.Field == "" {
			return false
		}
		_, found := mapCol(x.Field)
		return found
	case *ir.Unary:
		if x.Op == ir.OpNot {
			return isFiberInvariantBool(x.X, mapCol, isColFloatFree)
		}
		return false
	case *ir.Binary:
		switch x.Op {
		case ir.OpAnd, ir.OpOr, ir.OpXor:
			return isFiberInvariantBool(x.L, mapCol, isColFloatFree) &&
				isFiberInvariantBool(x.R, mapCol, isColFloatFree)
		case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
			return (isKeyRef(x.L) && isFiberSafeCmpLiteral(x.R)) ||
				(isFiberSafeCmpLiteral(x.L) && isKeyRef(x.R))
		default:
			return false
		}
	case *ir.InList:
		if !isKeyRef(x.X) {
			return false
		}
		for _, item := range x.List {
			if !isFiberSafeCmpLiteral(item) {
				return false
			}
		}
		return true
	case *ir.Call:
		if x.Func == nil || len(x.Args) != 1 {
			return false
		}
		switch x.Func.Name {
		case "is_null", "is_notnull":
			return isKeyRef(x.Args[0])
		}
		return false
	default:
		return false
	}
}

func isFiberSafeCmpLiteral(e ir.Expr) bool {
	lit, ok := e.(*ir.Literal)
	if !ok {
		return false
	}
	if lit.V == nil {
		return true
	}
	switch v := lit.V.(type) {
	case bool, float64:
		return true
	case int64:
		return v >= -maxExactFloat64Int && v <= maxExactFloat64Int
	case string:
		trimmed := trimASCIISpace(v)
		if n, ok := parseDecimalInt64(trimmed); ok {
			return n >= -maxExactFloat64Int && n <= maxExactFloat64Int
		}
		return true
	default:
		return false
	}
}

// nodeGuaranteesString reports whether n filters col such that every output row
// carries a vec.KindString value in col.
func nodeGuaranteesString(n ir.Node, col string) bool {
	if col == "" {
		return false
	}
	for cur := n; cur != nil; {
		switch x := cur.(type) {
		case *ir.Filter:
			for _, c := range ir.AppendConjuncts(nil, x.Cond) {
				if conjunctGuaranteesString(c, col) {
					return true
				}
			}
			cur = x.Input
		case *ir.Sort, *ir.Reverse, *ir.Dedup, *ir.Limit, *ir.TopN:
			ins := cur.Inputs()
			if len(ins) != 1 {
				return false
			}
			cur = ins[0]
		case *ir.Project:
			if !projectPreservesCol(x, col) {
				return false
			}
			cur = x.Input
		case *ir.Hide:
			if !hidePreservesCol(x, col) {
				return false
			}
			cur = x.Input
		case *ir.Compute:
			for _, a := range x.Assigns {
				if overlapsObjectPath(a.Name, col) {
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

func conjunctGuaranteesString(e ir.Expr, col string) bool {
	switch x := e.(type) {
	case *ir.Search:
		return x.Field == col
	case *ir.Binary:
		switch x.Op {
		case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
			return (isColFieldRef(x.L, col) && isNonNumericStringLit(x.R)) ||
				(isNonNumericStringLit(x.L) && isColFieldRef(x.R, col))
		}
	case *ir.InList:
		if x.Not || len(x.List) == 0 || !isColFieldRef(x.X, col) {
			return false
		}
		for _, item := range x.List {
			if !isNonNumericStringLit(item) {
				return false
			}
		}
		return true
	}
	return false
}

func isColFieldRef(e ir.Expr, col string) bool {
	ref, ok := e.(*ir.FieldRef)
	return ok && ref.Name == col
}

func isNonNumericStringLit(e ir.Expr) bool {
	lit, ok := e.(*ir.Literal)
	if !ok {
		return false
	}
	s, ok := lit.V.(string)
	return ok && isNonNumericText(s)
}

// isNonNumericText matches exec.numberText failure exactly: when true,
// compareScalar against a string literal with this text returns NULL for every
// non-string operand.
func isNonNumericText(s string) bool {
	if len(s) == 0 {
		return true
	}
	c0 := s[0]
	if (c0 < '0' || c0 > '9') && c0 != '-' && c0 != '+' && c0 != '.' &&
		c0 != ' ' && c0 != '\t' && c0 != '\n' && c0 != '\r' {
		return true
	}
	s = trimASCIISpace(s)
	if len(s) == 0 || len(s) > 64 {
		return true
	}
	if _, ok := parseDecimalInt64(s); ok {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && c != '+' && c != '-' && c != '.' && c != 'e' && c != 'E' {
			return true
		}
	}
	_, err := strconv.ParseFloat(s, 64)
	return err != nil
}

func trimASCIISpace(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t' || s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

func parseDecimalInt64(s string) (int64, bool) {
	neg := false
	if len(s) > 0 && (s[0] == '-' || s[0] == '+') {
		neg, s = s[0] == '-', s[1:]
	}
	if len(s) == 0 || len(s) > 19 {
		return 0, false
	}
	var n uint64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + uint64(c-'0')
	}
	switch {
	case neg && n <= 1<<63:
		return -int64(n), true
	case !neg && n < 1<<63:
		return int64(n), true
	default:
		return 0, false
	}
}

func projectPreservesCol(x *ir.Project, col string) bool {
	if x.Drop {
		for _, name := range x.Names {
			if name == col || (ir.IsNamePattern(name) && ir.MatchName(name, col)) || overlapsObjectPath(name, col) {
				return false
			}
		}
		return true
	}
	for _, name := range x.Names {
		if name == col || (ir.IsNamePattern(name) && ir.MatchName(name, col)) {
			return true
		}
	}
	return false
}

func hidePreservesCol(x *ir.Hide, col string) bool {
	if x.Fields.Hides(col) {
		return false
	}
	for _, h := range x.Fields {
		if overlapsObjectPath(h, col) {
			return false
		}
	}
	return true
}
