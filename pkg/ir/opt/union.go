package opt

import (
	"math"
	"slices"
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// pushTopNBelowUnion pushes a TopN of Count+Offset rows into each branch of a
// Union so each scan can run in the columnar executor while the outer TopN
// (plus Offset) merges only the per-branch winners.
//
// For UnionAll (append, union, appendpipe), input-order tie breaking is
// preserved because each branch keeps its first Count+Offset winners in branch
// order and UnionAll concatenates branches in order.
//
// For UnionByTime (multisearch), rows exit the union ordered by _time DESC
// NULLS LAST (ties by branch, then branch position). Appending _time DESC
// NULLS LAST as a tie-breaker key when _time is not already a sort key
// preserves exact multisearch tie breaking; when TopN sits directly above
// UnionByTime, the union itself lowers to UnionAll with the tie-breaker key
// on the outer TopN, eliminating the blocking full-input time sort.
func pushTopNBelowUnion(n ir.Node, _ *Options) (ir.Node, bool) {
	top, ok := n.(*ir.TopN)
	if !ok || top.Count < 0 || top.Offset < 0 || top.Count > math.MaxInt64-top.Offset {
		return n, false
	}
	bound := top.Count + top.Offset
	if bound <= 0 {
		return n, false
	}
	for _, k := range top.Keys {
		if exprHasSubqueryOrVolatile(k.Expr) {
			return n, false
		}
	}

	keyCols, allCols := sortKeyCols(top.Keys)
	if allCols {
		return n, false
	}

	// Walk through order- and row-count-preserving operators that do not alter
	// any sort key column (or _time for UnionByTime).
	var between []ir.Node
	cur := top.Input
	for {
		switch x := cur.(type) {
		case *ir.Union:
			return rewriteTopNOverUnion(top, between, x, bound)
		case *ir.Project:
			if hasPattern(x.Names) || !projectPreservesCols(x, keyCols) {
				return n, false
			}
			between = append(between, x)
			cur = x.Input
		case *ir.Hide:
			if hideAffectsCols(x.Fields, keyCols) {
				return n, false
			}
			between = append(between, x)
			cur = x.Input
		case *ir.Compute:
			if computeAffectsCols(x, keyCols) || computeIsVolatileOrHasSubquery(x) {
				return n, false
			}
			between = append(between, x)
			cur = x.Input
		default:
			return n, false
		}
	}
}

func rewriteTopNOverUnion(top *ir.TopN, between []ir.Node, u *ir.Union, bound int64) (ir.Node, bool) {
	if len(u.Sources) == 0 {
		return top, false
	}
	if u.Mode == ir.UnionByTime {
		for _, mid := range between {
			switch x := mid.(type) {
			case *ir.Hide:
				if x.Fields.Hides(ir.TimeColumn) {
					return top, false
				}
			case *ir.Compute:
				for _, a := range x.Assigns {
					if a.Name == ir.TimeColumn {
						return top, false
					}
				}
			}
		}
	}

	needTimeTie := u.Mode == ir.UnionByTime && !keysHaveTime(top.Keys)
	timeKey := ir.SortKey{Expr: &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp}, Desc: true}

	sources := make([]ir.Node, len(u.Sources))
	changed := false
	for i, src := range u.Sources {
		if rb, ok := rowBound(src); ok && rb <= bound {
			sources[i] = src
			continue
		}
		bKeys, ok := adaptSortKeys(top.Keys, src.Schema(), needTimeTie, timeKey)
		if !ok {
			sources[i] = src
			continue
		}
		if len(bKeys) == 0 {
			sources[i] = boundBranchLimit(src, bound)
		} else {
			sources[i] = &ir.TopN{Input: src, Keys: bKeys, Count: bound}
		}
		changed = true
	}

	// When TopN sits directly above UnionByTime, lower UnionByTime to UnionAll
	// and carry the _time DESC tie-breaker on the outer TopN so multisearch
	// never sorts all rows by time before TopN runs.
	if len(between) == 0 && u.Mode == ir.UnionByTime {
		outerKeys := top.Keys
		if needTimeTie {
			if _, hasTime := u.Schema().Resolve(ir.TimeColumn); hasTime {
				outerKeys = append(slices.Clone(top.Keys), timeKey)
			}
		}
		nu := &ir.Union{Sources: sources, Mode: ir.UnionAll}
		nt := *top
		nt.Input = nu
		nt.Keys = outerKeys
		return &nt, true
	}

	if !changed {
		return top, false
	}
	nu := &ir.Union{Sources: sources, Mode: u.Mode}
	var rebuilt ir.Node = nu
	for i := len(between) - 1; i >= 0; i-- {
		rebuilt = between[i].WithInputs([]ir.Node{rebuilt})
	}
	return top.WithInputs([]ir.Node{rebuilt}), true
}

// pushLimitBelowUnion pushes a Limit of Count+Offset rows into each branch of
// a Union when only row-count- and order-preserving operators separate them.
//
// For UnionAll, each branch is capped at Count+Offset rows in branch order.
// For UnionByTime (multisearch), each branch is capped at its top Count+Offset
// rows by _time DESC NULLS LAST; when Limit sits directly above UnionByTime,
// it lowers to TopN(_time DESC) over UnionAll.
func pushLimitBelowUnion(n ir.Node, _ *Options) (ir.Node, bool) {
	lim, ok := n.(*ir.Limit)
	if !ok || lim.Count < 0 || lim.Offset < 0 || lim.Count > math.MaxInt64-lim.Offset {
		return n, false
	}
	bound := lim.Count + lim.Offset

	var between []ir.Node
	cur := lim.Input
	for {
		switch x := cur.(type) {
		case *ir.Union:
			return rewriteLimitOverUnion(lim, between, x, bound)
		case *ir.Project, *ir.Compute, *ir.RenameColumns, *ir.FillNull, *ir.Extract, *ir.Hide:
			between = append(between, x)
			cur = x.Inputs()[0]
		default:
			return n, false
		}
	}
}

func rewriteLimitOverUnion(lim *ir.Limit, between []ir.Node, u *ir.Union, bound int64) (ir.Node, bool) {
	if len(u.Sources) == 0 {
		return lim, false
	}
	timeKeys := []ir.SortKey{{Expr: &ir.FieldRef{Name: ir.TimeColumn, T: ir.Timestamp}, Desc: true}}

	sources := make([]ir.Node, len(u.Sources))
	changed := false
	for i, src := range u.Sources {
		if rb, ok := rowBound(src); ok && rb <= bound {
			sources[i] = src
			continue
		}
		if u.Mode == ir.UnionByTime && bound > 0 {
			if _, hasTime := src.Schema().Resolve(ir.TimeColumn); hasTime {
				sources[i] = &ir.TopN{Input: src, Keys: timeKeys, Count: bound}
				changed = true
				continue
			}
		}
		sources[i] = boundBranchLimit(src, bound)
		changed = true
	}

	if len(between) == 0 && u.Mode == ir.UnionByTime {
		nu := &ir.Union{Sources: sources, Mode: ir.UnionAll}
		if bound > 0 {
			if _, hasTime := u.Schema().Resolve(ir.TimeColumn); hasTime {
				return &ir.TopN{Input: nu, Keys: timeKeys, Count: lim.Count, Offset: lim.Offset}, true
			}
		}
		return lim.WithInputs([]ir.Node{nu}), true
	}

	if !changed {
		return lim, false
	}
	nu := &ir.Union{Sources: sources, Mode: u.Mode}
	var rebuilt ir.Node = nu
	for i := len(between) - 1; i >= 0; i-- {
		rebuilt = between[i].WithInputs([]ir.Node{rebuilt})
	}
	return lim.WithInputs([]ir.Node{rebuilt}), true
}

// pushProjectBelowUnion pushes a non-dropping explicit column projection into
// each branch of a Union (passing through TopN, Limit, and Sort) so per-branch
// columnar scans only materialize needed columns and sort keys instead of
// decoding whole events.
func pushProjectBelowUnion(n ir.Node, _ *Options) (ir.Node, bool) {
	prj, ok := n.(*ir.Project)
	if !ok || prj.Drop || len(prj.Names) == 0 || hasPattern(prj.Names) {
		return n, false
	}

	needed := make([]string, 0, len(prj.Names))
	for _, name := range prj.Names {
		needed = appendNeededCol(needed, name)
	}

	var between []ir.Node
	cur := prj.Input
	for {
		switch x := cur.(type) {
		case *ir.Union:
			if len(x.Sources) == 0 {
				return n, false
			}
			if x.Mode == ir.UnionByTime {
				needed = appendNeededCol(needed, ir.TimeColumn)
			}
			sources := make([]ir.Node, len(x.Sources))
			changed := false
			for i, src := range x.Sources {
				bs := src.Schema()
				if schemaCoveredBy(bs, needed) {
					sources[i] = src
					continue
				}
				bCols := needed
				if !bs.Open {
					bCols = make([]string, 0, len(needed))
					for _, col := range needed {
						if _, ok := bs.Resolve(col); ok {
							bCols = append(bCols, col)
						}
					}
					if len(bCols) == 0 {
						sources[i] = src
						continue
					}
				}
				sources[i] = &ir.Project{Input: src, Names: bCols}
				changed = true
			}
			if !changed {
				return n, false
			}
			var rebuilt ir.Node = &ir.Union{Sources: sources, Mode: x.Mode}
			for i := len(between) - 1; i >= 0; i-- {
				rebuilt = between[i].WithInputs([]ir.Node{rebuilt})
			}
			return prj.WithInputs([]ir.Node{rebuilt}), true
		case *ir.TopN:
			cols, all := sortKeyCols(x.Keys)
			if all {
				return n, false
			}
			for _, c := range cols {
				needed = appendNeededCol(needed, c)
			}
			between = append(between, x)
			cur = x.Input
		case *ir.Sort:
			cols, all := sortKeyCols(x.Keys)
			if all {
				return n, false
			}
			for _, c := range cols {
				needed = appendNeededCol(needed, c)
			}
			between = append(between, x)
			cur = x.Input
		case *ir.Limit:
			between = append(between, x)
			cur = x.Input
		default:
			return n, false
		}
	}
}

// pushAggBelowUnion splits a mergeable Aggregate (count, sum, min, max, or
// pure group-by distinct keys) above a Union into partial per-branch
// Aggregates and a combining Aggregate over UnionAll.
func pushAggBelowUnion(n ir.Node, _ *Options) (ir.Node, bool) {
	agg, ok := n.(*ir.Aggregate)
	if !ok || (len(agg.Groups) == 0 && len(agg.Aggs) == 0) {
		return n, false
	}
	u, ok := agg.Input.(*ir.Union)
	if !ok || len(u.Sources) == 0 {
		return n, false
	}
	for _, g := range agg.Groups {
		if exprHasSubqueryOrVolatile(g.Expr) {
			return n, false
		}
	}
	for _, a := range agg.Aggs {
		call := a.Agg
		if call == nil || call.Func == nil {
			return n, false
		}
		switch call.Func.Name {
		case "count":
			if len(call.Args) > 1 {
				return n, false
			}
		case "sum", "min", "max":
			if len(call.Args) != 1 {
				return n, false
			}
		default:
			return n, false
		}
		for _, arg := range call.Args {
			if exprHasSubqueryOrVolatile(arg) {
				return n, false
			}
		}
		if call.Filter != nil && exprHasSubqueryOrVolatile(call.Filter) {
			return n, false
		}
	}

	branches := flattenUnionBranches(u)
	if len(branches) == 0 {
		return n, false
	}

	// Stop once every branch is already an Aggregate, and skip unions whose
	// branches hold no unaggregated Scan (e.g. literal Values).
	allAgg := true
	hasScanTarget := false
	for _, b := range branches {
		if _, isAgg := b.(*ir.Aggregate); !isAgg {
			allAgg = false
			if hasUnaggregatedScan(b) {
				hasScanTarget = true
			}
		}
		if !branchResolvesAgg(b.Schema(), agg) {
			return n, false
		}
	}
	if allAgg || !hasScanTarget {
		return n, false
	}

	sumFunc, ok := ir.LookupFunc("sum")
	if !ok {
		return n, false
	}
	taken := make([]string, 0, len(agg.Groups)+len(agg.Aggs))
	for _, g := range agg.Groups {
		taken = append(taken, g.Name)
	}
	for _, a := range agg.Aggs {
		taken = append(taken, a.Name)
	}
	fresh := func() string {
		for i := len(taken); ; i++ {
			s := "part" + strconv.Itoa(i)
			if !slices.Contains(taken, s) {
				taken = append(taken, s)
				return s
			}
		}
	}

	partialAggs := make([]ir.NamedAgg, len(agg.Aggs))
	outerAggs := make([]ir.NamedAgg, len(agg.Aggs))
	for i, a := range agg.Aggs {
		partName := fresh()
		partialAggs[i] = ir.NamedAgg{Name: partName, Agg: a.Agg}
		combineFunc := a.Agg.Func
		if combineFunc.Name == "count" {
			combineFunc = sumFunc
		}
		outerAggs[i] = ir.NamedAgg{
			Name: a.Name,
			Agg: &ir.AggCall{
				Func: combineFunc,
				Args: []ir.Expr{&ir.FieldRef{Name: partName, T: a.Agg.T}},
				T:    a.Agg.T,
			},
		}
	}

	outerGroups := make([]ir.NamedExpr, len(agg.Groups))
	for i, g := range agg.Groups {
		outerGroups[i] = ir.NamedExpr{
			Name: g.Name,
			Expr: &ir.FieldRef{Name: g.Name, T: g.Expr.Type()},
		}
	}

	partialBranches := make([]ir.Node, len(branches))
	for i, b := range branches {
		partialBranches[i] = &ir.Aggregate{
			Input:          b,
			Groups:         slices.Clone(agg.Groups),
			Aggs:           slices.Clone(partialAggs),
			DropNullGroups: agg.DropNullGroups,
		}
	}

	return &ir.Aggregate{
		Input:          &ir.Union{Sources: partialBranches, Mode: ir.UnionAll},
		Groups:         outerGroups,
		Aggs:           outerAggs,
		DropNullGroups: agg.DropNullGroups,
	}, true
}

func flattenUnionBranches(u *ir.Union) []ir.Node {
	out := make([]ir.Node, 0, len(u.Sources))
	for _, s := range u.Sources {
		if sub, ok := s.(*ir.Union); ok {
			out = append(out, flattenUnionBranches(sub)...)
		} else {
			out = append(out, s)
		}
	}
	return out
}

func hasUnaggregatedScan(n ir.Node) bool {
	switch x := n.(type) {
	case *ir.Scan:
		return true
	case *ir.Aggregate, *ir.Values, *ir.SourceSchema:
		return false
	default:
		for _, in := range x.Inputs() {
			if hasUnaggregatedScan(in) {
				return true
			}
		}
		return false
	}
}

func branchResolvesAgg(s ir.Schema, agg *ir.Aggregate) bool {
	if s.Open {
		return true
	}
	for _, g := range agg.Groups {
		if !exprResolvesInSchema(g.Expr, s) {
			return false
		}
	}
	for _, a := range agg.Aggs {
		for _, arg := range a.Agg.Args {
			if !exprResolvesInSchema(arg, s) {
				return false
			}
		}
		if a.Agg.Filter != nil && !exprResolvesInSchema(a.Agg.Filter, s) {
			return false
		}
	}
	return true
}

func exprResolvesInSchema(e ir.Expr, s ir.Schema) bool {
	if s.Open {
		return true
	}
	ok := true
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if !ok {
			return false
		}
		switch v := x.(type) {
		case *ir.FieldRef:
			if _, found := s.Resolve(v.Name); !found {
				ok = false
			}
		case *ir.Search:
			if v.Field != "" {
				if _, found := s.Resolve(v.Field); !found {
					ok = false
				}
			}
		}
		return ok
	})
	return ok
}

// rowBound returns an upper bound on the number of rows n can emit, or false
// when the output row count is unbounded.
func rowBound(n ir.Node) (int64, bool) {
	switch x := n.(type) {
	case *ir.Limit:
		if x.Count >= 0 {
			if inner, ok := rowBound(x.Input); ok && inner < x.Count {
				return inner, true
			}
			return x.Count, true
		}
		return rowBound(x.Input)
	case *ir.TopN:
		if inner, ok := rowBound(x.Input); ok && inner < x.Count {
			return inner, true
		}
		return x.Count, true
	case *ir.Values:
		return int64(len(x.Rows)), true
	case *ir.Aggregate:
		if len(x.Groups) == 0 {
			return 1, true
		}
		return 0, false
	case *ir.Project, *ir.Compute, *ir.RenameColumns, *ir.FillNull, *ir.Extract, *ir.Hide, *ir.Sort, *ir.Reverse:
		return rowBound(x.Inputs()[0])
	case *ir.Filter, *ir.Dedup:
		return rowBound(x.Inputs()[0])
	}
	return 0, false
}

func boundBranchLimit(src ir.Node, bound int64) ir.Node {
	switch x := src.(type) {
	case *ir.Limit:
		if x.Count < 0 || x.Count > bound {
			cp := *x
			cp.Count = bound
			return &cp
		}
	case *ir.TopN:
		if x.Count > bound {
			cp := *x
			cp.Count = bound
			return &cp
		}
	}
	return &ir.Limit{Input: src, Count: bound}
}

func keysHaveTime(keys []ir.SortKey) bool {
	for _, k := range keys {
		if ref, ok := k.Expr.(*ir.FieldRef); ok && ref.Name == ir.TimeColumn {
			return true
		}
	}
	return false
}

// adaptSortKeys adapts outer sort keys (plus optional _time DESC tie-breaker)
// to a branch's schema. For a closed branch schema, plain FieldRef keys absent
// from the branch are constant NULL and omitted; non-FieldRef expressions
// referencing absent columns return ok=false.
func adaptSortKeys(keys []ir.SortKey, s ir.Schema, needTimeTie bool, timeKey ir.SortKey) ([]ir.SortKey, bool) {
	out := make([]ir.SortKey, 0, len(keys)+1)
	for _, k := range keys {
		if !s.Open {
			if ref, ok := k.Expr.(*ir.FieldRef); ok {
				if _, found := s.Resolve(ref.Name); !found {
					continue
				}
			} else if !exprResolvesInSchema(k.Expr, s) {
				return nil, false
			}
		}
		out = append(out, k)
	}
	if needTimeTie {
		if _, found := s.Resolve(ir.TimeColumn); found {
			out = append(out, timeKey)
		}
	}
	return out, true
}

func sortKeyCols(keys []ir.SortKey) ([]string, bool) {
	var cols []string
	all := false
	for _, k := range keys {
		ir.WalkExpr(k.Expr, func(x ir.Expr) bool {
			switch v := x.(type) {
			case *ir.FieldRef:
				if !slices.Contains(cols, v.Name) {
					cols = append(cols, v.Name)
				}
			case *ir.Search:
				if v.Field == "" {
					all = true
				} else if !slices.Contains(cols, v.Field) {
					cols = append(cols, v.Field)
				}
			}
			return !all
		})
		if all {
			return nil, true
		}
	}
	return cols, false
}

func exprHasSubqueryOrVolatile(e ir.Expr) bool {
	bad := false
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if bad {
			return false
		}
		switch v := x.(type) {
		case *ir.Subquery:
			bad = true
		case *ir.Call:
			if v.Func != nil && v.Func.Volatile {
				bad = true
			}
		}
		return !bad
	})
	return bad
}

func projectPreservesCols(p *ir.Project, cols []string) bool {
	for _, c := range cols {
		if p.Drop {
			for _, name := range p.Names {
				if c == name || hasObjectPrefix(c, name) || hasObjectPrefix(name, c) {
					return false
				}
			}
		} else {
			kept := false
			for _, name := range p.Names {
				if c == name || hasObjectPrefix(c, name) {
					kept = true
					break
				}
			}
			if !kept {
				return false
			}
		}
	}
	return true
}

func hideAffectsCols(hidden ir.HiddenFields, cols []string) bool {
	for _, c := range cols {
		if hidden.Hides(c) || hidden.Partial(c) {
			return true
		}
	}
	return false
}

func computeAffectsCols(comp *ir.Compute, cols []string) bool {
	for _, a := range comp.Assigns {
		for _, c := range cols {
			if c == a.Name || hasObjectPrefix(c, a.Name) || hasObjectPrefix(a.Name, c) {
				return true
			}
		}
	}
	return false
}

func computeIsVolatileOrHasSubquery(comp *ir.Compute) bool {
	for _, a := range comp.Assigns {
		if exprHasSubqueryOrVolatile(a.Expr) {
			return true
		}
	}
	return false
}

func appendNeededCol(needed []string, col string) []string {
	for _, existing := range needed {
		if col == existing || hasObjectPrefix(col, existing) {
			return needed
		}
	}
	// If col is a parent object of already-listed sub-fields, drop the narrower
	// entries so the projection does not list both an object and its member.
	kept := needed[:0]
	for _, existing := range needed {
		if !hasObjectPrefix(existing, col) {
			kept = append(kept, existing)
		}
	}
	return append(kept, col)
}

func colCoveredBy(col string, needed []string) bool {
	for _, name := range needed {
		if col == name || hasObjectPrefix(col, name) {
			return true
		}
	}
	return false
}

func schemaCoveredBy(s ir.Schema, needed []string) bool {
	if s.Open {
		return false
	}
	for _, c := range s.Columns {
		if !colCoveredBy(c.Name, needed) {
			return false
		}
	}
	return true
}
