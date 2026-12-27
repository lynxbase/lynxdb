package opt

import (
	"math"
	"slices"
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

type affineKind uint8

const (
	affineNone affineKind = iota
	affineAdd             // base + c or c + base
	affineSub             // base - c
	affineRSub            // c - base
	affineMul             // base * c or c * base
	affineNeg             // -base
)

type affineMatch struct {
	base ir.Expr
	kind affineKind
	c    *ir.Literal
}

type affineBaseKey struct {
	fn     string
	base   string
	filter string
}

// foldAffineAggregatesTree rewrites affine sum/avg aggregates across a plan,
// skipping any Aggregate directly beneath ChartSeries (which requires an
// Aggregate as its immediate input).
func foldAffineAggregatesTree(n ir.Node, protected bool) (ir.Node, int) {
	if n == nil {
		return nil, 0
	}
	var count int
	if cs, ok := n.(*ir.ChartSeries); ok {
		in, c := foldAffineAggregatesTree(cs.Input, true)
		count += c
		if in != cs.Input {
			n = cs.WithInputs([]ir.Node{in})
		}
		return n, count
	}
	ins := n.Inputs()
	if len(ins) > 0 {
		changed := false
		nins := make([]ir.Node, len(ins))
		for i, in := range ins {
			nin, c := foldAffineAggregatesTree(in, false)
			count += c
			nins[i] = nin
			changed = changed || nin != in
		}
		if changed {
			n = n.WithInputs(nins)
		}
	}
	if !protected {
		if agg, ok := n.(*ir.Aggregate); ok {
			if out, ok := foldAffineAggregate(agg); ok {
				return out, count + 1
			}
		}
	}
	return n, count
}

// foldAffineAggregate rewrites affine sum/avg calls over a common base
// expression and finite numeric constant into shared sum/avg/count aggregates
// followed by a post-aggregate Compute (and Project when helper columns are
// added) that restores exact output column names, order, and types.
func foldAffineAggregate(agg *ir.Aggregate) (ir.Node, bool) {
	if len(agg.Aggs) == 0 {
		return agg, false
	}
	sumFunc, okSum := ir.LookupFunc("sum")
	avgFunc, okAvg := ir.LookupFunc("avg")
	cntFunc, okCnt := ir.LookupFunc("count")
	if !okSum || !okAvg || !okCnt {
		return agg, false
	}

	compDefs := safeComputeDefs(agg.Input)

	matches := make([]affineMatch, len(agg.Aggs))
	anyFolded := false
	for i, a := range agg.Aggs {
		if a.Agg == nil || a.Agg.Func == nil || len(a.Agg.Args) != 1 {
			continue
		}
		fn := a.Agg.Func.Name
		if fn != "sum" && fn != "avg" {
			continue
		}
		arg := a.Agg.Args[0]
		if ref, ok := arg.(*ir.FieldRef); ok {
			if def, found := compDefs[ref.Name]; found {
				arg = def
			}
		}
		m, ok := matchAffine(arg)
		if !ok {
			continue
		}
		// Skip sum(x * 0): for overflowing integer sums, float64(sum(x)) * 0
		// would widen the result from int to float.
		if fn == "sum" && m.kind == affineMul && isZeroIntLit(m.c) {
			continue
		}
		matches[i] = m
		anyFolded = true
	}
	if !anyFolded {
		return agg, false
	}

	// Track all original output names so synthetic helpers never collide.
	taken := make(map[string]bool, len(agg.Groups)+len(agg.Aggs))
	origNames := make([]string, 0, len(agg.Groups)+len(agg.Aggs))
	for _, g := range agg.Groups {
		taken[g.Name] = true
		origNames = append(origNames, g.Name)
	}
	for _, a := range agg.Aggs {
		taken[a.Name] = true
		origNames = append(origNames, a.Name)
	}

	nextID := 0
	fresh := func(prefix string) string {
		for {
			name := prefix + strconv.Itoa(nextID)
			nextID++
			if !taken[name] {
				taken[name] = true
				return name
			}
		}
	}

	filterKey := func(e ir.Expr) string {
		if e == nil {
			return ""
		}
		return e.String()
	}

	// Build kept aggregates first so folded aggregates reuse any base sum/avg/count
	// that the query already computes. When any original output column name
	// contains wildcard characters ('*' or '?', e.g. unaliased "sum(x * 2)" or
	// "count(*)"), keep-mode Project would treat that name as a pattern; in that
	// case we drop only clean synthetic helper names and preserve exact column
	// order by routing any kept aggregate that follows a folded one through a
	// synthetic alias.
	patternNames := hasPattern(origNames)
	firstFolded := -1
	for i := range agg.Aggs {
		if matches[i].kind != affineNone {
			firstFolded = i
			break
		}
	}

	var newAggs []ir.NamedAgg
	var dropNames []string
	keptAlias := make(map[int]string)
	existing := make(map[affineBaseKey]*ir.FieldRef, len(agg.Aggs))
	for i, a := range agg.Aggs {
		if matches[i].kind != affineNone {
			continue
		}
		aggName := a.Name
		if patternNames && i > firstFolded {
			aggName = fresh("__affine_keep_")
			keptAlias[i] = aggName
			dropNames = append(dropNames, aggName)
		}
		newAggs = append(newAggs, ir.NamedAgg{Name: aggName, Agg: a.Agg})
		if a.Agg == nil || a.Agg.Func == nil || len(a.Agg.Args) != 1 {
			continue
		}
		fn := a.Agg.Func.Name
		if fn != "sum" && fn != "avg" && fn != "count" {
			continue
		}
		key := affineBaseKey{
			fn:     fn,
			base:   a.Agg.Args[0].String(),
			filter: filterKey(a.Agg.Filter),
		}
		if _, ok := existing[key]; !ok {
			existing[key] = &ir.FieldRef{Name: aggName, T: a.Agg.T}
		}
	}

	ensureAgg := func(fnName string, fn *ir.Func, arg ir.Expr, filter ir.Expr, prefix string) (*ir.FieldRef, bool) {
		key := affineBaseKey{
			fn:     fnName,
			base:   arg.String(),
			filter: filterKey(filter),
		}
		if ref, ok := existing[key]; ok {
			return ref, true
		}
		resType, err := fn.Check([]ir.Type{arg.Type()})
		if err != nil {
			return nil, false
		}
		name := fresh(prefix)
		call := &ir.AggCall{
			Func:   fn,
			Args:   []ir.Expr{arg},
			Filter: filter,
			T:      resType,
		}
		newAggs = append(newAggs, ir.NamedAgg{Name: name, Agg: call})
		dropNames = append(dropNames, name)
		ref := &ir.FieldRef{Name: name, T: resType}
		existing[key] = ref
		return ref, true
	}

	var assigns []ir.Assign
	for i, a := range agg.Aggs {
		m := matches[i]
		if m.kind == affineNone {
			if alias, ok := keptAlias[i]; ok {
				assigns = append(assigns, ir.Assign{Name: a.Name, Expr: &ir.FieldRef{Name: alias, T: a.Agg.T}})
			}
			continue
		}
		fn := a.Agg.Func.Name
		var postExpr ir.Expr
		if fn == "sum" {
			sumRef, ok := ensureAgg("sum", sumFunc, m.base, a.Agg.Filter, "__affine_sum_")
			if !ok {
				newAggs = append(newAggs, a)
				continue
			}
			var cntRef *ir.FieldRef
			if sumNeedsCount(m) {
				cntArg := numericCountArg(m.base)
				var okCnt bool
				cntRef, okCnt = ensureAgg("count", cntFunc, cntArg, a.Agg.Filter, "__affine_cnt_")
				if !okCnt {
					newAggs = append(newAggs, a)
					continue
				}
			}
			postExpr = buildAffineSumExpr(m, sumRef, cntRef, a.Agg.T)
		} else {
			avgRef, ok := ensureAgg("avg", avgFunc, m.base, a.Agg.Filter, "__affine_avg_")
			if !ok {
				newAggs = append(newAggs, a)
				continue
			}
			postExpr = buildAffineAvgExpr(m, avgRef, a.Agg.T)
		}
		assigns = append(assigns, ir.Assign{Name: a.Name, Expr: postExpr})
	}

	if len(assigns) == 0 {
		return agg, false
	}

	newAgg := *agg
	newAgg.Aggs = newAggs
	comp := &ir.Compute{Input: &newAgg, Assigns: assigns}

	if schemaMatchesNames(comp.Schema(), origNames) {
		return comp, true
	}
	if patternNames && len(dropNames) > 0 {
		return &ir.Project{Input: comp, Names: dropNames, Drop: true}, true
	}
	return &ir.Project{Input: comp, Names: origNames}, true
}

// safeComputeDefs returns column definitions from an immediately preceding
// Compute whose values are unchanged at the Compute's output (not overwritten
// later and referencing only columns not reassigned at or after that index).
func safeComputeDefs(input ir.Node) map[string]ir.Expr {
	comp, ok := input.(*ir.Compute)
	if !ok || len(comp.Assigns) == 0 {
		return nil
	}
	lastIdx := make(map[string]int, len(comp.Assigns))
	for i, a := range comp.Assigns {
		lastIdx[a.Name] = i
	}
	defs := make(map[string]ir.Expr, len(comp.Assigns))
	for i, a := range comp.Assigns {
		if lastIdx[a.Name] != i {
			continue
		}
		safe := true
		ir.WalkExpr(a.Expr, func(x ir.Expr) bool {
			if !safe {
				return false
			}
			if ref, isRef := x.(*ir.FieldRef); isRef {
				if idx, reassigned := lastIdx[ref.Name]; reassigned && idx >= i {
					safe = false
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

func matchAffine(e ir.Expr) (affineMatch, bool) {
	switch x := e.(type) {
	case *ir.Unary:
		if x.Op == ir.OpNeg && isValidAffineBase(x.X) {
			return affineMatch{base: x.X, kind: affineNeg}, true
		}
	case *ir.Binary:
		switch x.Op {
		case ir.OpAdd:
			if c, ok := finiteNumLit(x.R); ok && isValidAffineBase(x.L) {
				return affineMatch{base: x.L, kind: affineAdd, c: c}, true
			}
			if c, ok := finiteNumLit(x.L); ok && isValidAffineBase(x.R) {
				return affineMatch{base: x.R, kind: affineAdd, c: c}, true
			}
		case ir.OpSub:
			if c, ok := finiteNumLit(x.R); ok && isValidAffineBase(x.L) {
				return affineMatch{base: x.L, kind: affineSub, c: c}, true
			}
			if c, ok := finiteNumLit(x.L); ok && isValidAffineBase(x.R) {
				return affineMatch{base: x.R, kind: affineRSub, c: c}, true
			}
		case ir.OpMul:
			if c, ok := finiteNumLit(x.R); ok && isValidAffineBase(x.L) {
				return affineMatch{base: x.L, kind: affineMul, c: c}, true
			}
			if c, ok := finiteNumLit(x.L); ok && isValidAffineBase(x.R) {
				return affineMatch{base: x.R, kind: affineMul, c: c}, true
			}
		}
	}
	return affineMatch{}, false
}

func finiteNumLit(e ir.Expr) (*ir.Literal, bool) {
	if u, ok := e.(*ir.Unary); ok && u.Op == ir.OpNeg {
		lit, ok := finiteNumLit(u.X)
		if !ok {
			return nil, false
		}
		switch v := lit.V.(type) {
		case int64:
			if v == math.MinInt64 {
				return nil, false
			}
			return ir.IntLit(-v), true
		case float64:
			return ir.FloatLit(-v), true
		}
		return nil, false
	}
	lit, ok := e.(*ir.Literal)
	if !ok || lit.V == nil {
		return nil, false
	}
	switch v := lit.V.(type) {
	case int64:
		return lit, true
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, false
		}
		return lit, true
	default:
		return nil, false
	}
}

func isValidAffineBase(e ir.Expr) bool {
	if e == nil {
		return false
	}
	if _, isLit := e.(*ir.Literal); isLit {
		return false
	}
	switch e.Type().Kind {
	case ir.KindInt, ir.KindFloat, ir.KindAny, ir.KindString:
	default:
		return false
	}
	hasField := false
	ok := true
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if !ok {
			return false
		}
		switch v := x.(type) {
		case *ir.FieldRef:
			hasField = true
		case *ir.Call:
			if v.Func == nil || v.Func.Kind != ir.ScalarFunc || !v.Func.Deterministic() {
				ok = false
			}
		case *ir.Subquery, *ir.AggCall, *ir.Lambda, *ir.LambdaParam, *ir.Search, *ir.BM25, *ir.Lookup:
			ok = false
		}
		return ok
	})
	return ok && hasField
}

func isZeroIntLit(l *ir.Literal) bool {
	if l == nil {
		return false
	}
	v, ok := l.V.(int64)
	return ok && v == 0
}

func isOneIntLit(l *ir.Literal) bool {
	if l == nil {
		return false
	}
	v, ok := l.V.(int64)
	return ok && v == 1
}

func isZeroFloatLit(l *ir.Literal) bool {
	if l == nil {
		return false
	}
	v, ok := l.V.(float64)
	return ok && v == 0
}

func sumNeedsCount(m affineMatch) bool {
	switch m.kind {
	case affineAdd, affineSub, affineRSub:
		return !isZeroIntLit(m.c) && !isZeroFloatLit(m.c)
	default:
		return false
	}
}

// numericCountArg returns an expression whose non-NULL rows match the rows
// counted by sum(base): base itself when statically numeric, or base + 0 when
// dynamic/string values may hold non-numeric text or booleans that sum ignores.
func numericCountArg(base ir.Expr) ir.Expr {
	if base.Type().IsNumeric() {
		return base
	}
	return &ir.Binary{Op: ir.OpAdd, L: base, R: ir.IntLit(0), T: ir.Any}
}

func buildAffineSumExpr(m affineMatch, sumRef, cntRef *ir.FieldRef, outType ir.Type) ir.Expr {
	countTerm := func() ir.Expr {
		if isOneIntLit(m.c) {
			return cntRef
		}
		t := ir.Int
		if m.c.T.Kind == ir.KindFloat {
			t = ir.Float
		}
		return &ir.Binary{Op: ir.OpMul, L: m.c, R: cntRef, T: t}
	}
	switch m.kind {
	case affineAdd:
		if isZeroIntLit(m.c) {
			return sumRef
		}
		if isZeroFloatLit(m.c) {
			return &ir.Binary{Op: ir.OpAdd, L: sumRef, R: m.c, T: outType}
		}
		return &ir.Binary{Op: ir.OpAdd, L: sumRef, R: countTerm(), T: outType}
	case affineSub:
		if isZeroIntLit(m.c) {
			return sumRef
		}
		if isZeroFloatLit(m.c) {
			return &ir.Binary{Op: ir.OpSub, L: sumRef, R: m.c, T: outType}
		}
		return &ir.Binary{Op: ir.OpSub, L: sumRef, R: countTerm(), T: outType}
	case affineRSub:
		if isZeroIntLit(m.c) {
			return &ir.Unary{Op: ir.OpNeg, X: sumRef, T: outType}
		}
		if isZeroFloatLit(m.c) {
			return &ir.Binary{Op: ir.OpSub, L: m.c, R: sumRef, T: outType}
		}
		return &ir.Binary{Op: ir.OpSub, L: countTerm(), R: sumRef, T: outType}
	case affineMul:
		if isOneIntLit(m.c) {
			return sumRef
		}
		return &ir.Binary{Op: ir.OpMul, L: sumRef, R: m.c, T: outType}
	case affineNeg:
		return &ir.Unary{Op: ir.OpNeg, X: sumRef, T: outType}
	}
	return sumRef
}

func buildAffineAvgExpr(m affineMatch, avgRef *ir.FieldRef, outType ir.Type) ir.Expr {
	switch m.kind {
	case affineAdd:
		if isZeroIntLit(m.c) {
			return avgRef
		}
		return &ir.Binary{Op: ir.OpAdd, L: avgRef, R: m.c, T: outType}
	case affineSub:
		if isZeroIntLit(m.c) {
			return avgRef
		}
		return &ir.Binary{Op: ir.OpSub, L: avgRef, R: m.c, T: outType}
	case affineRSub:
		if isZeroIntLit(m.c) {
			return &ir.Unary{Op: ir.OpNeg, X: avgRef, T: outType}
		}
		return &ir.Binary{Op: ir.OpSub, L: m.c, R: avgRef, T: outType}
	case affineMul:
		if isOneIntLit(m.c) {
			return avgRef
		}
		return &ir.Binary{Op: ir.OpMul, L: avgRef, R: m.c, T: outType}
	case affineNeg:
		return &ir.Unary{Op: ir.OpNeg, X: avgRef, T: outType}
	}
	return avgRef
}

func schemaMatchesNames(s ir.Schema, names []string) bool {
	if s.Open || len(s.Columns) != len(names) {
		return false
	}
	return slices.EqualFunc(s.Columns, names, func(c ir.Column, name string) bool {
		return c.Name == name
	})
}
