// Package opt rewrites canonical IR plans into cheaper equivalent plans.
//
// Every rule preserves the plan's result: rules that hand predicates to a
// scan for data skipping keep the predicates in the plan above the scan, so
// a storage engine may use any subset of them.
package opt

import (
	"math"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// Options configures Optimize.
type Options struct {
	// Fold evaluates a constant expression; when nil, constant folding is
	// skipped.
	Fold func(ir.Expr) (*ir.Literal, bool)
	// ColumnStats returns proven value statistics for a column read by scan.
	// When nil or returning false, value-range and single-representation
	// rewrites stay disabled for that column.
	ColumnStats func(scan *ir.Scan, col string) (ColumnStats, bool)
}

// Applied records how often a rule fired.
type Applied struct {
	Rule  string
	Count int
}

type rule struct {
	name  string
	apply func(ir.Node, *Options) (ir.Node, bool)
}

var rules = [...]rule{
	{"fold-constants", foldConstants},
	{"canonicalize-search", canonicalizeSearch},
	{"push-filter-below-project", pushFilterBelowProject},
	{"push-filter-below-rename", pushFilterBelowRename},
	{"push-filter-below-compute", pushFilterBelowCompute},
	{"push-filter-below-join", pushFilterBelowJoin},
	{"push-filter-below-aggregate", pushFilterBelowAggregate},
	{"push-filter-below-dedup", pushFilterBelowDedup},
	{"dedup-count-to-dc", dedupCountToDC},
	{"merge-filters", mergeFilters},
	{"remove-true-filter", removeTrueFilter},
	{"prune-scan", pruneScan},
	{"time-range-to-scan", timeRangeToScan},
	{"sort-limit-to-topn", sortLimitToTopN},
	{"bm25-filter-and-topn-fusion", fuseBM25TopN},
	{"canonicalize-search-bool", canonicalizeSearchBool},
	{"push-topn-below-union", pushTopNBelowUnion},
	{"push-limit-below-union", pushLimitBelowUnion},
	{"push-project-below-union", pushProjectBelowUnion},
	{"push-agg-below-union", pushAggBelowUnion},
	{"limit-into-scan", limitIntoScan},
}

// Optimize applies the rewrite rules until the plan stops changing, at
// most a fixed number of passes.
func Optimize(p *ir.Plan, opts Options) (*ir.Plan, []Applied) {
	var counts [len(rules)]int
	affineCount := 0
	fdCount := 0
	root := p.Root
	for pass := 0; pass < 8; pass++ {
		changed := false
		for i := range rules {
			apply := rules[i].apply
			root = ir.Transform(root, func(n ir.Node) ir.Node {
				out, ok := apply(n, &opts)
				if ok {
					counts[i]++
					changed = true
					return out
				}
				return n
			})
			if rules[i].name == "fold-constants" {
				if out, c := foldAffineAggregatesTree(root, false, &opts); c > 0 {
					root = out
					affineCount += c
					changed = true
				}
				if out, c := pruneFDGroupKeysTree(root, false, &opts); c > 0 {
					root = out
					fdCount += c
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}
	root = columnPruning(root)
	var applied []Applied
	for i, r := range rules {
		if c := counts[i]; c > 0 {
			applied = append(applied, Applied{Rule: r.name, Count: c})
		}
		if r.name == "fold-constants" {
			if affineCount > 0 {
				applied = append(applied, Applied{Rule: "fold-affine-aggregates", Count: affineCount})
			}
			if fdCount > 0 {
				applied = append(applied, Applied{Rule: "prune-fd-group-keys", Count: fdCount})
			}
		}
	}
	return &ir.Plan{Root: root, Optimized: true}, applied
}

func foldConstants(n ir.Node, o *Options) (ir.Node, bool) {
	if o.Fold == nil {
		return n, false
	}
	changed := false
	fold := func(e ir.Expr) ir.Expr {
		if !hasFoldable(e) {
			return e
		}
		return ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
			if !foldable(x) {
				return x
			}
			lit, ok := o.Fold(x)
			if !ok {
				return x
			}
			changed = true
			return lit
		})
	}
	switch x := n.(type) {
	case *ir.Filter:
		c := fold(x.Cond)
		if changed {
			return &ir.Filter{Input: x.Input, Cond: c}, true
		}
	case *ir.Compute:
		var assigns []ir.Assign
		for i, a := range x.Assigns {
			e := fold(a.Expr)
			if e != a.Expr && assigns == nil {
				assigns = make([]ir.Assign, len(x.Assigns))
				copy(assigns, x.Assigns[:i])
			}
			if assigns != nil {
				assigns[i] = ir.Assign{Name: a.Name, Expr: e}
			}
		}
		if changed {
			return &ir.Compute{Input: x.Input, Assigns: assigns}, true
		}
	}
	return n, false
}

// hasFoldable reports whether e or one of its sub-expressions is foldable.
func hasFoldable(e ir.Expr) bool {
	if e == nil {
		return false
	}
	if foldable(e) {
		return true
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if hasFoldable(c) {
			return true
		}
	}
	return false
}

// foldable reports whether e is a deterministic computation over literals
// that is not already a literal.
func foldable(e ir.Expr) bool {
	switch x := e.(type) {
	case *ir.Literal, *ir.FieldRef, *ir.LambdaParam, *ir.Lambda, *ir.Subquery, *ir.AggCall, *ir.Search, *ir.BM25, *ir.RelativeTime, *ir.InSet, *ir.Lookup:
		return false
	case *ir.Call:
		if !x.Func.Foldable() {
			return false
		}
	}
	var buf [4]ir.Expr
	for _, c := range ir.AppendExprChildren(buf[:0], e) {
		if _, ok := c.(*ir.Literal); !ok {
			return false
		}
	}
	return true
}

func mergeFilters(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	inner, ok := f.Input.(*ir.Filter)
	if !ok {
		return n, false
	}
	return &ir.Filter{Input: inner.Input, Cond: ir.And(inner.Cond, f.Cond)}, true
}

// pushFilterBelowAggregate moves deterministic conjuncts that depend only on
// direct-column group keys of a grouped Aggregate below the Aggregate when
// invariant under group-key canonicalization.
func pushFilterBelowAggregate(n ir.Node, opts *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	agg, ok := f.Input.(*ir.Aggregate)
	if !ok || len(agg.Groups) == 0 {
		return n, false
	}
	aggNames := make(map[string]bool, len(agg.Aggs))
	for _, a := range agg.Aggs {
		aggNames[a.Name] = true
	}
	groupMap := make(map[string]string, len(agg.Groups))
	for _, g := range agg.Groups {
		if aggNames[g.Name] {
			continue
		}
		if ref, isRef := g.Expr.(*ir.FieldRef); isRef && ref.Name != "" {
			groupMap[g.Name] = ref.Name
		}
	}
	if len(groupMap) == 0 {
		return n, false
	}
	mapGroupCol := func(col string) (string, bool) {
		dst, found := groupMap[col]
		return dst, found
	}
	inSchema := agg.Input.Schema()
	var buf [8]ir.Expr
	var push, keep []ir.Expr
	for _, c := range ir.AppendConjuncts(buf[:0], f.Cond) {
		if !canPushKeyFilter(c, agg.Input, opts, mapGroupCol) {
			keep = append(keep, c)
			continue
		}
		mapped, ok := remapExprCols(c, mapGroupCol)
		if ok && exprResolvesInSchema(mapped, inSchema) {
			push = append(push, mapped)
		} else {
			keep = append(keep, c)
		}
	}
	if len(push) == 0 {
		return n, false
	}
	na := *agg
	na.Input = &ir.Filter{Input: agg.Input, Cond: ir.And(push...)}
	if len(keep) == 0 {
		return &na, true
	}
	return &ir.Filter{Input: &na, Cond: ir.And(keep...)}, true
}

// pushFilterBelowDedup moves deterministic conjuncts that depend only on a
// non-consecutive Dedup's key columns below the Dedup when invariant under
// dedup-key canonicalization.
func pushFilterBelowDedup(n ir.Node, opts *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	d, ok := f.Input.(*ir.Dedup)
	if !ok || d.Consecutive || d.Count < 1 || len(d.Keys) == 0 {
		return n, false
	}
	keyNames := make(map[string]bool, len(d.Keys))
	for _, k := range d.Keys {
		ref, isRef := k.(*ir.FieldRef)
		if !isRef {
			return n, false
		}
		keyNames[ref.Name] = true
	}
	mapDedupCol := func(col string) (string, bool) {
		if !keyNames[col] {
			return "", false
		}
		return col, true
	}
	var push, keep []ir.Expr
	for _, c := range ir.AppendConjuncts(nil, f.Cond) {
		if canPushKeyFilter(c, d.Input, opts, mapDedupCol) {
			push = append(push, c)
		} else {
			keep = append(keep, c)
		}
	}
	if len(push) == 0 {
		return n, false
	}
	nd := *d
	nd.Input = &ir.Filter{Input: d.Input, Cond: ir.And(push...)}
	if len(keep) == 0 {
		return &nd, true
	}
	return &ir.Filter{Input: &nd, Cond: ir.And(keep...)}, true
}

// dedupCountToDC rewrites an ungrouped count() over a single-key, count=1,
// non-consecutive Dedup or single-key DISTINCT Aggregate into distinct_count(key)
// whenever NULL keys cannot change the count (drop-nulls, all count(key), or a
// filter below rejects NULL keys), so the columnar executor runs it in one pass
// without materializing deduplicated rows.
func dedupCountToDC(n ir.Node, _ *Options) (ir.Node, bool) {
	agg, ok := n.(*ir.Aggregate)
	if !ok || len(agg.Groups) != 0 || len(agg.Aggs) == 0 {
		return n, false
	}
	var (
		input     ir.Node
		keyExpr   ir.Expr
		keyName   string
		fromAgg   bool
		dropNulls bool
	)
	switch src := agg.Input.(type) {
	case *ir.Dedup:
		if src.Count != 1 || src.Consecutive || len(src.Keys) != 1 {
			return n, false
		}
		if src.Nulls != ir.DedupDropNulls && src.Nulls != ir.DedupNullGroups {
			return n, false
		}
		input = src.Input
		keyExpr = src.Keys[0]
		dropNulls = src.Nulls == ir.DedupDropNulls
	case *ir.Aggregate:
		if len(src.Groups) != 1 || len(src.Aggs) != 0 {
			return n, false
		}
		input = src.Input
		keyExpr = src.Groups[0].Expr
		keyName = src.Groups[0].Name
		fromAgg = true
		dropNulls = src.DropNullGroups
	default:
		return n, false
	}
	if exprHasVolatile(keyExpr) {
		return n, false
	}

	hasZeroArgCount := false
	for _, a := range agg.Aggs {
		if a.Agg == nil || a.Agg.Func == nil || a.Agg.Func.Name != "count" || a.Agg.Filter != nil {
			return n, false
		}
		switch len(a.Agg.Args) {
		case 0:
			hasZeroArgCount = true
		case 1:
			arg := a.Agg.Args[0]
			if fromAgg {
				ref, isRef := arg.(*ir.FieldRef)
				if !isRef || ref.Name != keyName {
					return n, false
				}
			} else if keyRef, isKeyRef := keyExpr.(*ir.FieldRef); isKeyRef {
				ref, isRef := arg.(*ir.FieldRef)
				if !isRef || ref.Name != keyRef.Name {
					return n, false
				}
			} else {
				if _, isRef := arg.(*ir.FieldRef); isRef || arg.String() != keyExpr.String() {
					return n, false
				}
			}
		default:
			return n, false
		}
	}
	if !dropNulls && hasZeroArgCount && !nodeRejectsNull(input, keyExpr) {
		return n, false
	}
	dcFunc := ir.MustFunc("distinct_count")
	aggs := make([]ir.NamedAgg, len(agg.Aggs))
	for i, a := range agg.Aggs {
		aggs[i] = ir.NamedAgg{
			Name: a.Name,
			Agg:  &ir.AggCall{Func: dcFunc, Args: []ir.Expr{keyExpr}, T: ir.Int},
		}
	}
	return &ir.Aggregate{Input: input, Aggs: aggs}, true
}

func exprHasVolatile(e ir.Expr) bool {
	volatile := false
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if volatile {
			return false
		}
		if c, ok := x.(*ir.Call); ok && (c.Func == nil || !c.Func.Deterministic()) {
			volatile = true
			return false
		}
		return true
	})
	return volatile
}

// nodeRejectsNull reports whether n is guaranteed to reject rows where key is NULL.
func nodeRejectsNull(n ir.Node, key ir.Expr) bool {
	ref, ok := key.(*ir.FieldRef)
	if !ok || ref.Name == "" {
		return false
	}
	col := ref.Name
	classify := func(name string) (joinSide, string) {
		if name == col {
			return sideRight, name
		}
		return sideLeft, name
	}
	for cur := n; cur != nil; {
		switch x := cur.(type) {
		case *ir.Filter:
			if evalWithSideNull(x.Cond, sideRight, classify).rejects() {
				return true
			}
			cur = x.Input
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
		case *ir.Sort, *ir.Dedup:
			ins := cur.Inputs()
			if len(ins) != 1 {
				return false
			}
			cur = ins[0]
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

func removeTrueFilter(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	if lit, ok := f.Cond.(*ir.Literal); ok {
		if b, isBool := lit.V.(bool); isBool && b {
			return f.Input, true
		}
	}
	return n, false
}

// pruneScan copies the indexable conjuncts of a filter directly above a
// scan into the scan's pruning predicates.
func pruneScan(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	scan, ok := f.Input.(*ir.Scan)
	if !ok {
		return n, false
	}
	var add []ir.Expr
	var buf [8]ir.Expr
	known := pruneSet{list: scan.Prune}
	for _, c := range ir.AppendConjuncts(buf[:0], f.Cond) {
		if indexable(c) && !known.contains(c) {
			add = append(add, c)
		}
	}
	if len(add) == 0 {
		return n, false
	}
	cp := *scan
	cp.Prune = append(append([]ir.Expr(nil), scan.Prune...), add...)
	return &ir.Filter{Input: &cp, Cond: f.Cond}, true
}

// pruneSet answers whether a predicate is already among a scan's pruning
// predicates, comparing rendered expressions. Predicates the rule added
// earlier are the same values, so identity settles most lookups without
// rendering.
type pruneSet struct {
	list    []ir.Expr
	ptrs    map[ir.Expr]bool
	strings map[string]bool
}

func (s *pruneSet) contains(e ir.Expr) bool {
	if len(s.list) == 0 {
		return false
	}
	if len(s.list) <= 8 {
		for _, x := range s.list {
			if x == e {
				return true
			}
		}
	} else {
		if s.ptrs == nil {
			s.ptrs = make(map[ir.Expr]bool, len(s.list))
			for _, x := range s.list {
				s.ptrs[x] = true
			}
		}
		if s.ptrs[e] {
			return true
		}
	}
	if s.strings == nil {
		s.strings = make(map[string]bool, len(s.list))
		for _, x := range s.list {
			s.strings[x.String()] = true
		}
	}
	return s.strings[e.String()]
}

// indexable reports whether a predicate can be answered or narrowed by the
// term index, blooms or zone maps: token-index searches, a column equal to a
// string literal, and disjunctions of words over the same scope.
func indexable(e ir.Expr) bool {
	switch x := e.(type) {
	case *ir.Search:
		switch x.Mode {
		case ir.SearchWord, ir.SearchPhrase, ir.SearchPhrasePrefix, ir.SearchPrefix, ir.SearchGlob:
			return true
		}
	case *ir.Binary:
		switch x.Op {
		case ir.OpEq:
			_, isField := x.L.(*ir.FieldRef)
			lit, isLit := x.R.(*ir.Literal)
			if isField && isLit {
				_, isStr := lit.V.(string)
				return isStr
			}
		case ir.OpOr:
			_, ok := searchScope(x)
			return ok
		}
	}
	return false
}

func searchScope(e ir.Expr) (string, bool) {
	if b, ok := e.(*ir.Binary); ok && b.Op == ir.OpOr {
		lf, lok := searchScope(b.L)
		rf, rok := searchScope(b.R)
		return lf, lok && rok && lf == rf
	}
	s, ok := e.(*ir.Search)
	if !ok {
		return "", false
	}
	switch s.Mode {
	case ir.SearchWord, ir.SearchPhrase, ir.SearchPhrasePrefix, ir.SearchPrefix, ir.SearchGlob:
		return s.Field, true
	}
	return "", false
}

// timeRangeToScan narrows a scan's time range by comparisons of the time
// column with constants in a filter directly above it. The comparisons
// stay in the filter.
func timeRangeToScan(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	scan, ok := f.Input.(*ir.Scan)
	if !ok {
		return n, false
	}
	tr := ir.TimeRange{}
	if scan.Time != nil {
		tr = *scan.Time
	}
	changed := false
	var buf [8]ir.Expr
	for _, c := range ir.AppendConjuncts(buf[:0], f.Cond) {
		b, ok := c.(*ir.Binary)
		if !ok {
			continue
		}
		op, rhs, ok := timeComparison(b)
		if !ok {
			continue
		}
		bound := constantBound(rhs)
		if bound == nil || bound.Abs == nil {
			continue
		}
		switch op {
		case ir.OpGe:
			if tr.Earliest == nil || (tr.Earliest.Abs != nil && bound.Abs.After(*tr.Earliest.Abs)) {
				tr.Earliest, changed = bound, true
			}
		case ir.OpGt:
			next := bound.Abs.Add(1)
			if tr.Earliest == nil || (tr.Earliest.Abs != nil && next.After(*tr.Earliest.Abs)) {
				tr.Earliest, changed = ir.AbsoluteBound(next), true
			}
		case ir.OpLt:
			if tr.Latest == nil || (tr.Latest.Abs != nil && bound.Abs.Before(*tr.Latest.Abs)) {
				tr.Latest, changed = bound, true
			}
		case ir.OpLe:
			if bound.Abs.Before(ir.MaxNanoTime) {
				next := bound.Abs.Add(1)
				if tr.Latest == nil || (tr.Latest.Abs != nil && next.Before(*tr.Latest.Abs)) {
					tr.Latest, changed = ir.AbsoluteBound(next), true
				}
			}
		case ir.OpEq:
			if tr.Earliest == nil || (tr.Earliest.Abs != nil && bound.Abs.After(*tr.Earliest.Abs)) {
				tr.Earliest, changed = bound, true
			}
			if bound.Abs.Before(ir.MaxNanoTime) {
				next := bound.Abs.Add(1)
				if tr.Latest == nil || (tr.Latest.Abs != nil && next.Before(*tr.Latest.Abs)) {
					tr.Latest, changed = ir.AbsoluteBound(next), true
				}
			}
		}
	}
	if !changed {
		return n, false
	}
	cp := *scan
	cp.Time = &tr
	return &ir.Filter{Input: &cp, Cond: f.Cond}, true
}

func timeComparison(b *ir.Binary) (ir.BinaryOp, ir.Expr, bool) {
	if f, ok := b.L.(*ir.FieldRef); ok && f.Name == ir.TimeColumn {
		return b.Op, b.R, true
	}
	if f, ok := b.R.(*ir.FieldRef); ok && f.Name == ir.TimeColumn {
		switch b.Op {
		case ir.OpEq:
			return ir.OpEq, b.L, true
		case ir.OpLt:
			return ir.OpGt, b.L, true
		case ir.OpLe:
			return ir.OpGe, b.L, true
		case ir.OpGt:
			return ir.OpLt, b.L, true
		case ir.OpGe:
			return ir.OpLe, b.L, true
		}
	}
	return 0, nil, false
}

func constantBound(e ir.Expr) *ir.TimeBound {
	lit, ok := e.(*ir.Literal)
	if !ok || lit.T.Kind != ir.KindTimestamp {
		return nil
	}
	if t, ok := lit.V.(interface{ IsZero() bool }); ok && t.IsZero() {
		return nil
	}
	return timestampBound(lit)
}

func sortLimitToTopN(n ir.Node, _ *Options) (ir.Node, bool) {
	l, ok := n.(*ir.Limit)
	if !ok || l.Count < 0 {
		return n, false
	}
	top, ok := BoundSort(l.Input, l.Count+l.Offset)
	if !ok {
		return n, false
	}
	if l.Offset > 0 {
		return l.WithInputs([]ir.Node{top}), true
	}
	return top, true
}

// BoundSort caps the nearest sort beneath operators that preserve both
// order and row count. Sort keys are evaluated before any projection that
// hides or replaces them.
func BoundSort(input ir.Node, count int64) (ir.Node, bool) {
	switch n := input.(type) {
	case *ir.Sort:
		if count == 0 {
			return &ir.Limit{Input: n.Input}, true
		}
		return &ir.TopN{Input: n.Input, Keys: n.Keys, Count: count}, true
	case *ir.TopN:
		if count < n.Count {
			if count == 0 {
				return &ir.Limit{Input: n.Input}, true
			}
			cp := *n
			cp.Count = count
			return &cp, true
		}
	case *ir.Limit:
		// A PPL head with an offset keeps the offset in front of the
		// bounded sort. Include those skipped rows in the sort's input.
		if (n.Count < 0 || count < n.Count) && count <= math.MaxInt64-n.Offset {
			if in, ok := BoundSort(n.Input, n.Offset+count); ok {
				cp := *n
				cp.Input, cp.Count = in, count
				return &cp, true
			}
		}
	case *ir.Project, *ir.Compute, *ir.RenameColumns, *ir.FillNull, *ir.Extract:
		if child, ok := BoundSort(input.Inputs()[0], count); ok {
			return input.WithInputs([]ir.Node{child}), true
		}
	}
	return input, false
}

// limitIntoScan tells a scan how many rows the operators above it read
// when only row-preserving operators separate a limit from the scan.
func limitIntoScan(n ir.Node, _ *Options) (ir.Node, bool) {
	l, ok := n.(*ir.Limit)
	if !ok || l.Count < 0 {
		return n, false
	}
	bound := l.Count + l.Offset
	var path []ir.Node
	cur := l.Input
	for {
		switch x := cur.(type) {
		case *ir.Compute, *ir.Project, *ir.RenameColumns:
			path = append(path, x)
			cur = x.Inputs()[0]
			continue
		case *ir.Scan:
			if x.Limit > 0 && x.Limit <= bound {
				return n, false
			}
			cp := *x
			cp.Limit = bound
			var rebuilt ir.Node = &cp
			for i := len(path) - 1; i >= 0; i-- {
				rebuilt = path[i].WithInputs([]ir.Node{rebuilt})
			}
			return l.WithInputs([]ir.Node{rebuilt}), true
		}
		return n, false
	}
}
