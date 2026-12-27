package opt

import (
	"strconv"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

// pruneFDGroupKeysTree eliminates functionally dependent group keys from
// Aggregate operators across a plan, skipping any Aggregate directly beneath
// ChartSeries (which requires an Aggregate as its immediate input).
func pruneFDGroupKeysTree(n ir.Node, protected bool, opts *Options) (ir.Node, int) {
	if n == nil {
		return nil, 0
	}
	var count int
	if cs, ok := n.(*ir.ChartSeries); ok {
		in, c := pruneFDGroupKeysTree(cs.Input, true, opts)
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
			nin, c := pruneFDGroupKeysTree(in, false, opts)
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
			if out, ok := pruneFDGroupKeys(agg, opts); ok {
				return out, count + 1
			}
		}
	}
	return n, count
}

type availGroup struct {
	idx int
	ref *ir.FieldRef
}

type fdRepKind uint8

const (
	fdRepUnknown fdRepKind = iota
	fdRepEmpty
	fdRepPureInt
	fdRepPureString
	fdRepPureBool
)

func mergeFDRep(a, b fdRepKind) fdRepKind {
	if a == fdRepUnknown || b == fdRepUnknown {
		return fdRepUnknown
	}
	if a == fdRepEmpty {
		return b
	}
	if b == fdRepEmpty || a == b {
		return a
	}
	return fdRepUnknown
}

// pruneFDGroupKeys removes group keys from agg that are deterministic,
// key-equivalence-preserving expressions of other group keys (either directly
// in agg.Groups or via an immediately preceding Compute, as emitted for PPL
// eval | stats) and computes them in a Compute above agg.
func pruneFDGroupKeys(agg *ir.Aggregate, opts *Options) (ir.Node, bool) {
	if len(agg.Groups) < 2 || agg.DropNullGroups {
		return agg, false
	}

	compDefs := safeComputeDefs(agg.Input)
	m := len(agg.Groups)

	// Resolve each group key expression through an immediately preceding
	// Compute when safe, and determine its proven single-representation kind.
	resolved := make([]ir.Expr, m)
	fromComp := make([]bool, m)
	groupRep := make([]fdRepKind, m)
	groupNameRep := make(map[string]fdRepKind, m)
	for i, g := range agg.Groups {
		resolved[i] = g.Expr
		if ref, ok := g.Expr.(*ir.FieldRef); ok {
			if def, found := compDefs[ref.Name]; found {
				resolved[i] = def
				fromComp[i] = true
			}
		}
		rep := resolveInputFDRep(resolved[i], agg.Input, compDefs, opts, 0)
		groupRep[i] = rep
		groupNameRep[g.Name] = rep
	}

	// Track which group keys are pruned, their rewritten post-agg expressions,
	// and the group indices each pruned key depends on.
	pruned := make([]bool, m)
	prunedExpr := make([]ir.Expr, m)
	deps := make([][]int, m)
	keptCount := m

	// Reachability check: reports whether start can reach target via current
	// pruned dependency edges (preventing cycles).
	reaches := func(start, target int) bool {
		if start == target {
			return true
		}
		seen := make([]bool, m)
		stack := []int{start}
		seen[start] = true
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for _, d := range deps[cur] {
				if d == target {
					return true
				}
				if !seen[d] {
					seen[d] = true
					stack = append(stack, d)
				}
			}
		}
		return false
	}

	// Build available group-expression lookup excluding group j and any group
	// that transitively depends on j.
	buildAvail := func(j int) map[string]availGroup {
		avail := make(map[string]availGroup, m*2)
		for k := 0; k < m; k++ {
			if k == j || reaches(k, j) {
				continue
			}
			g := agg.Groups[k]
			ag := availGroup{idx: k, ref: &ir.FieldRef{Name: g.Name, T: g.Expr.Type()}}
			// Prefer earlier keys on duplicate expressions.
			if _, exists := avail[g.Expr.String()]; !exists {
				avail[g.Expr.String()] = ag
			}
			if fromComp[k] {
				if _, exists := avail[resolved[k].String()]; !exists {
					avail[resolved[k].String()] = ag
				}
			}
		}
		return avail
	}

	for progress := true; progress && keptCount > 1; {
		progress = false
		for j := 0; j < m && keptCount > 1; j++ {
			if pruned[j] {
				continue
			}
			cand := resolved[j]
			if !isDeterministicGroupExpr(cand) {
				continue
			}
			avail := buildAvail(j)
			// For a bare FieldRef not defined by Compute, only prune when an
			// earlier kept/available group carries the exact same column.
			if _, isRef := cand.(*ir.FieldRef); isRef && !fromComp[j] {
				ag, ok := avail[cand.String()]
				if !ok || ag.idx >= j {
					continue
				}
				pruned[j] = true
				prunedExpr[j] = ag.ref
				deps[j] = []int{ag.idx}
				keptCount--
				progress = true
				continue
			}
			rewritten, usedDeps, ok := rewriteFDExpr(cand, avail)
			if !ok || len(usedDeps) == 0 {
				continue
			}
			// Guard against any dependency that transitively reaches j.
			cyclic := false
			for _, d := range usedDeps {
				if reaches(d, j) {
					cyclic = true
					break
				}
			}
			if cyclic {
				continue
			}
			// Direct copy of an earlier identical group expression needs no
			// post-aggregate evaluation and preserves canonicalized keys as-is.
			_, bareCopy := rewritten.(*ir.FieldRef)
			if !(bareCopy && len(usedDeps) == 1 && usedDeps[0] < j) {
				if !isFDSafeExpr(cand) {
					continue
				}
				depsPure := true
				for _, d := range usedDeps {
					if groupRep[d] == fdRepUnknown {
						depsPure = false
						break
					}
				}
				if !depsPure {
					continue
				}
				outRep := evalFDRep(rewritten, func(name string) fdRepKind {
					return groupNameRep[name]
				})
				if outRep == fdRepUnknown {
					continue
				}
			}
			pruned[j] = true
			prunedExpr[j] = rewritten
			deps[j] = usedDeps
			keptCount--
			progress = true
		}
	}

	if keptCount == m {
		return agg, false
	}

	// Emit pruned keys in topological order (dependencies before dependents).
	topoOrder := make([]int, 0, m-keptCount)
	visited := make([]bool, m)
	var visit func(int)
	visit = func(i int) {
		if visited[i] || !pruned[i] {
			return
		}
		visited[i] = true
		for _, d := range deps[i] {
			visit(d)
		}
		topoOrder = append(topoOrder, i)
	}
	for i := 0; i < m; i++ {
		visit(i)
	}

	origNames := make([]string, 0, m+len(agg.Aggs))
	taken := make(map[string]bool, m+len(agg.Aggs))
	for _, g := range agg.Groups {
		origNames = append(origNames, g.Name)
		taken[g.Name] = true
	}
	for _, a := range agg.Aggs {
		origNames = append(origNames, a.Name)
		taken[a.Name] = true
	}

	patternNames := hasPattern(origNames)
	firstPruned := -1
	for i := 0; i < m; i++ {
		if pruned[i] {
			firstPruned = i
			break
		}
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

	// Build rewritten Aggregate input, dropping an immediately preceding
	// Compute if none of its assigned columns remain referenced.
	var keptGroups []ir.NamedExpr
	var newAggs []ir.NamedAgg
	var dropNames []string
	var assigns []ir.Assign

	if !patternNames {
		for i, g := range agg.Groups {
			if !pruned[i] {
				keptGroups = append(keptGroups, g)
			}
		}
		newAggs = agg.Aggs
		for _, i := range topoOrder {
			assigns = append(assigns, ir.Assign{Name: agg.Groups[i].Name, Expr: prunedExpr[i]})
		}
	} else {
		// Avoid keep-mode Project on wildcard-containing column names by
		// staging every column from firstPruned onward through clean synthetic
		// aliases, then dropping only those synthetic aliases.
		aliasFor := make(map[string]string, m)
		keptGroupAlias := make(map[int]string)
		keptAggAlias := make(map[int]string)
		for i, g := range agg.Groups {
			if pruned[i] {
				continue
			}
			if i > firstPruned {
				al := fresh("__fd_keep_")
				keptGroupAlias[i] = al
				aliasFor[g.Name] = al
				dropNames = append(dropNames, al)
				keptGroups = append(keptGroups, ir.NamedExpr{Name: al, Expr: g.Expr})
			} else {
				keptGroups = append(keptGroups, g)
			}
		}
		for i, a := range agg.Aggs {
			al := fresh("__fd_keep_")
			keptAggAlias[i] = al
			dropNames = append(dropNames, al)
			newAggs = append(newAggs, ir.NamedAgg{Name: al, Agg: a.Agg})
		}
		prunedAlias := make(map[int]string, len(topoOrder))
		for _, i := range topoOrder {
			al := fresh("__fd_tmp_")
			prunedAlias[i] = al
			expr := remapFieldRefs(prunedExpr[i], aliasFor)
			assigns = append(assigns, ir.Assign{Name: al, Expr: expr})
			aliasFor[agg.Groups[i].Name] = al
			dropNames = append(dropNames, al)
		}
		for i := firstPruned; i < m; i++ {
			g := agg.Groups[i]
			if pruned[i] {
				assigns = append(assigns, ir.Assign{Name: g.Name, Expr: &ir.FieldRef{Name: prunedAlias[i], T: g.Expr.Type()}})
			} else {
				assigns = append(assigns, ir.Assign{Name: g.Name, Expr: &ir.FieldRef{Name: keptGroupAlias[i], T: g.Expr.Type()}})
			}
		}
		for i, a := range agg.Aggs {
			assigns = append(assigns, ir.Assign{Name: a.Name, Expr: &ir.FieldRef{Name: keptAggAlias[i], T: a.Agg.T}})
		}
	}

	newAgg := *agg
	newAgg.Groups = keptGroups
	newAgg.Aggs = newAggs
	if comp, ok := agg.Input.(*ir.Compute); ok && computeUnusedByAgg(comp, &newAgg) {
		newAgg.Input = comp.Input
	}

	comp := &ir.Compute{Input: &newAgg, Assigns: assigns}
	if schemaMatchesNames(comp.Schema(), origNames) {
		return comp, true
	}
	if patternNames && len(dropNames) > 0 {
		return &ir.Project{Input: comp, Names: dropNames, Drop: true}, true
	}
	return &ir.Project{Input: comp, Names: origNames}, true
}

// computeUnusedByAgg reports whether none of comp's assigned columns are read
// by agg's remaining groups or aggregates.
func computeUnusedByAgg(comp *ir.Compute, agg *ir.Aggregate) bool {
	assigned := make([]string, len(comp.Assigns))
	for i, a := range comp.Assigns {
		assigned[i] = a.Name
	}
	overlaps := func(col string) bool {
		for _, a := range assigned {
			if col == a || hasObjectPrefix(col, a) || hasObjectPrefix(a, col) {
				return true
			}
		}
		return false
	}
	unused := true
	checkExpr := func(e ir.Expr) {
		ir.WalkExpr(e, func(x ir.Expr) bool {
			if !unused {
				return false
			}
			switch v := x.(type) {
			case *ir.FieldRef:
				if overlaps(v.Name) {
					unused = false
				}
			case *ir.Search:
				if v.Field == "" || overlaps(v.Field) {
					unused = false
				}
			}
			return unused
		})
	}
	for _, g := range agg.Groups {
		checkExpr(g.Expr)
	}
	for _, a := range agg.Aggs {
		checkExpr(a.Agg)
	}
	return unused
}

// isDeterministicGroupExpr reports whether e is a pure deterministic scalar
// expression without volatile functions, aggregates, or subqueries.
func isDeterministicGroupExpr(e ir.Expr) bool {
	if e == nil {
		return false
	}
	ok := true
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if !ok {
			return false
		}
		switch v := x.(type) {
		case *ir.Call:
			if v.Func == nil || v.Func.Kind != ir.ScalarFunc || !v.Func.Deterministic() {
				ok = false
			}
		case *ir.Subquery, *ir.AggCall, *ir.Lambda, *ir.LambdaParam, *ir.Search, *ir.BM25, *ir.Lookup:
			ok = false
		}
		return ok
	})
	return ok
}

// resolveInputFDRep derives the proven float-free single representation of e
// evaluated at aggInput.
func resolveInputFDRep(e ir.Expr, aggInput ir.Node, compDefs map[string]ir.Expr, opts *Options, depth int) fdRepKind {
	if e == nil || depth > 8 || opts == nil || opts.ColumnStats == nil {
		return fdRepUnknown
	}
	return evalFDRep(e, func(col string) fdRepKind {
		if comp, isComp := aggInput.(*ir.Compute); isComp {
			assigned := false
			for _, a := range comp.Assigns {
				if overlapsObjectPath(a.Name, col) {
					assigned = true
					break
				}
			}
			if assigned {
				def, ok := compDefs[col]
				if !ok {
					return fdRepUnknown
				}
				return resolveInputFDRep(def, aggInput, compDefs, opts, depth+1)
			}
			return scanColFDRep(comp.Input, col, opts)
		}
		return scanColFDRep(aggInput, col, opts)
	})
}

func scanColFDRep(input ir.Node, col string, opts *Options) fdRepKind {
	st, ok := resolveScanColumnStats(input, col, opts)
	if !ok {
		return fdRepUnknown
	}
	if st.MaxRows == 0 && st.PureInt && st.PureString {
		return fdRepEmpty
	}
	if st.PureInt {
		return fdRepPureInt
	}
	if st.PureString {
		return fdRepPureString
	}
	return fdRepUnknown
}

// evalFDRep returns the proven float-free runtime representation of e given
// fieldRep for referenced FieldRefs, or fdRepUnknown if e could read or emit
// floats, variants, or mixed numeric/string representations.
func evalFDRep(e ir.Expr, fieldRep func(string) fdRepKind) fdRepKind {
	if e == nil {
		return fdRepUnknown
	}
	switch x := e.(type) {
	case *ir.Literal:
		if x.V == nil {
			return fdRepEmpty
		}
		switch x.V.(type) {
		case int64:
			return fdRepPureInt
		case string:
			return fdRepPureString
		case bool:
			return fdRepPureBool
		default:
			return fdRepUnknown
		}
	case *ir.FieldRef:
		return fieldRep(x.Name)
	case *ir.Unary:
		switch x.Op {
		case ir.OpNeg:
			if x.T.Kind == ir.KindFloat {
				return fdRepUnknown
			}
			r := evalFDRep(x.X, fieldRep)
			if r == fdRepPureInt || r == fdRepEmpty {
				return fdRepPureInt
			}
			return fdRepUnknown
		case ir.OpNot:
			r := evalFDRep(x.X, fieldRep)
			if r == fdRepPureBool || r == fdRepEmpty {
				return fdRepPureBool
			}
			return fdRepUnknown
		default:
			return fdRepUnknown
		}
	case *ir.Binary:
		switch x.Op {
		case ir.OpAdd, ir.OpSub, ir.OpMul, ir.OpDiv, ir.OpMod:
			if x.T.Kind == ir.KindFloat {
				return fdRepUnknown
			}
			rl, rr := evalFDRep(x.L, fieldRep), evalFDRep(x.R, fieldRep)
			if (rl == fdRepPureInt || rl == fdRepEmpty) && (rr == fdRepPureInt || rr == fdRepEmpty) {
				return fdRepPureInt
			}
			return fdRepUnknown
		case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe:
			if evalFDRep(x.L, fieldRep) != fdRepUnknown && evalFDRep(x.R, fieldRep) != fdRepUnknown {
				return fdRepPureBool
			}
			return fdRepUnknown
		case ir.OpAnd, ir.OpOr, ir.OpXor:
			rl, rr := evalFDRep(x.L, fieldRep), evalFDRep(x.R, fieldRep)
			if (rl == fdRepPureBool || rl == fdRepEmpty) && (rr == fdRepPureBool || rr == fdRepEmpty) {
				return fdRepPureBool
			}
			return fdRepUnknown
		default:
			return fdRepUnknown
		}
	case *ir.InList:
		if evalFDRep(x.X, fieldRep) == fdRepUnknown {
			return fdRepUnknown
		}
		for _, item := range x.List {
			if evalFDRep(item, fieldRep) == fdRepUnknown {
				return fdRepUnknown
			}
		}
		return fdRepPureBool
	case *ir.Case:
		if x.T.Kind == ir.KindFloat {
			return fdRepUnknown
		}
		acc := fdRepEmpty
		for _, w := range x.Whens {
			rc := evalFDRep(w.Cond, fieldRep)
			if rc != fdRepPureBool && rc != fdRepEmpty {
				return fdRepUnknown
			}
			acc = mergeFDRep(acc, evalFDRep(w.Then, fieldRep))
			if acc == fdRepUnknown {
				return fdRepUnknown
			}
		}
		if x.Else != nil {
			acc = mergeFDRep(acc, evalFDRep(x.Else, fieldRep))
		}
		return acc
	case *ir.Cast:
		if evalFDRep(x.X, fieldRep) == fdRepUnknown {
			return fdRepUnknown
		}
		switch x.To.Kind {
		case ir.KindInt:
			return fdRepPureInt
		case ir.KindBool:
			return fdRepPureBool
		case ir.KindString:
			return fdRepPureString
		default:
			return fdRepUnknown
		}
	case *ir.Call:
		if x.Func == nil || x.Func.Kind != ir.ScalarFunc || !x.Func.Deterministic() || isRepSensitiveFunc(x.Func.Name) {
			return fdRepUnknown
		}
		for _, a := range x.Args {
			if evalFDRep(a, fieldRep) == fdRepUnknown {
				return fdRepUnknown
			}
		}
		switch x.Func.Name {
		case "coalesce", "nullif":
			acc := fdRepEmpty
			for _, a := range x.Args {
				acc = mergeFDRep(acc, evalFDRep(a, fieldRep))
			}
			return acc
		case "if":
			if len(x.Args) != 3 {
				return fdRepUnknown
			}
			rc := evalFDRep(x.Args[0], fieldRep)
			if rc != fdRepPureBool && rc != fdRepEmpty {
				return fdRepUnknown
			}
			return mergeFDRep(evalFDRep(x.Args[1], fieldRep), evalFDRep(x.Args[2], fieldRep))
		}
		switch x.T.Kind {
		case ir.KindInt:
			return fdRepPureInt
		case ir.KindString:
			return fdRepPureString
		case ir.KindBool:
			return fdRepPureBool
		default:
			return fdRepUnknown
		}
	default:
		return fdRepUnknown
	}
}

// isFDSafeExpr reports whether e is deterministic, side-effect-free, and
// invariant under Aggregate group-key canonicalization (int/whole-float
// unification and NULL/missing unification).
func isFDSafeExpr(e ir.Expr) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *ir.Literal:
		// Reject float literals so whole-float values (e.g. 1.0) are not
		// emitted as float64 where AppendKey would canonicalize them to int64.
		if _, isFloat := x.V.(float64); isFloat {
			return false
		}
		return true
	case *ir.FieldRef, *ir.RelativeTime:
		return true
	case *ir.Unary:
		if x.Op == ir.OpNeg && x.T.Kind == ir.KindFloat {
			return false
		}
		return isFDSafeExpr(x.X)
	case *ir.Binary:
		switch x.Op {
		case ir.OpAdd, ir.OpSub, ir.OpMul, ir.OpMod:
			if x.T.Kind == ir.KindFloat {
				return false
			}
			return isFDSafeExpr(x.L) && isFDSafeExpr(x.R)
		case ir.OpDiv:
			// Integer vs float division differs on int64(1) vs float64(1.0)
			// when operand types are dynamic; allow only statically typed ints.
			if x.L.Type().Kind != ir.KindInt || x.R.Type().Kind != ir.KindInt {
				return false
			}
			return isFDSafeExpr(x.L) && isFDSafeExpr(x.R)
		case ir.OpEq, ir.OpNe, ir.OpLt, ir.OpLe, ir.OpGt, ir.OpGe, ir.OpAnd, ir.OpOr, ir.OpXor:
			return isFDSafeExpr(x.L) && isFDSafeExpr(x.R)
		default:
			return false
		}
	case *ir.InList:
		if !isFDSafeExpr(x.X) {
			return false
		}
		for _, item := range x.List {
			if !isFDSafeExpr(item) {
				return false
			}
		}
		return true
	case *ir.Case:
		if x.T.Kind == ir.KindFloat {
			return false
		}
		for _, w := range x.Whens {
			if !isFDSafeExpr(w.Cond) || !isFDSafeExpr(w.Then) {
				return false
			}
		}
		if x.Else != nil && !isFDSafeExpr(x.Else) {
			return false
		}
		return true
	case *ir.Cast:
		switch x.To.Kind {
		case ir.KindInt, ir.KindBool, ir.KindTimestamp, ir.KindDuration:
			return isFDSafeExpr(x.X)
		case ir.KindString:
			if x.X.Type().Kind == ir.KindAny || x.X.Type().Kind == ir.KindFloat {
				return false
			}
			return isFDSafeExpr(x.X)
		default:
			return false
		}
	case *ir.Call:
		if x.Func == nil || x.Func.Kind != ir.ScalarFunc || !x.Func.Deterministic() {
			return false
		}
		if x.T.Kind == ir.KindFloat || isRepSensitiveFunc(x.Func.Name) {
			return false
		}
		for _, a := range x.Args {
			if !isFDSafeExpr(a) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isRepSensitiveFunc(name string) bool {
	switch name {
	case "typeof",
		"is_null", "is_missing", "is_notnull", "is_present", "is_empty", "is_blank",
		"is_int", "is_float", "is_num", "is_str", "is_bool", "is_array", "is_object",
		"to_string", "tostring", "json_object", "json_array", "to_json",
		"mvcount", "scalar_avg", "round", "floor", "ceil", "ceiling", "trunc", "abs":
		return true
	}
	return false
}

// rewriteFDExpr rewrites e top-down by substituting any sub-expression matching
// an entry in avail with that group's output FieldRef. It fails if any
// unmatched FieldRef remains.
func rewriteFDExpr(e ir.Expr, avail map[string]availGroup) (ir.Expr, []int, bool) {
	var used []int
	seenDep := map[int]bool{}
	addDep := func(idx int) {
		if !seenDep[idx] {
			seenDep[idx] = true
			used = append(used, idx)
		}
	}

	ok := true
	var walk func(ir.Expr) ir.Expr
	walk = func(cur ir.Expr) ir.Expr {
		if !ok || cur == nil {
			return cur
		}
		if ag, found := avail[cur.String()]; found {
			addDep(ag.idx)
			return ag.ref
		}
		switch x := cur.(type) {
		case *ir.Literal, *ir.RelativeTime:
			return cur
		case *ir.FieldRef:
			ok = false
			return cur
		case *ir.Unary:
			nx := walk(x.X)
			if nx == x.X {
				return x
			}
			cp := *x
			cp.X = nx
			return &cp
		case *ir.Binary:
			nl, nr := walk(x.L), walk(x.R)
			if nl == x.L && nr == x.R {
				return x
			}
			cp := *x
			cp.L, cp.R = nl, nr
			return &cp
		case *ir.InList:
			nx := walk(x.X)
			changed := nx != x.X
			list := make([]ir.Expr, len(x.List))
			for i, item := range x.List {
				list[i] = walk(item)
				changed = changed || list[i] != item
			}
			if !changed {
				return x
			}
			cp := *x
			cp.X, cp.List = nx, list
			return &cp
		case *ir.Case:
			changed := false
			whens := make([]ir.When, len(x.Whens))
			for i, w := range x.Whens {
				nc, nt := walk(w.Cond), walk(w.Then)
				whens[i] = ir.When{Cond: nc, Then: nt}
				changed = changed || nc != w.Cond || nt != w.Then
			}
			var els ir.Expr
			if x.Else != nil {
				els = walk(x.Else)
				changed = changed || els != x.Else
			}
			if !changed {
				return x
			}
			return &ir.Case{Whens: whens, Else: els, T: x.T}
		case *ir.Cast:
			nx := walk(x.X)
			if nx == x.X {
				return x
			}
			return &ir.Cast{X: nx, To: x.To}
		case *ir.Call:
			changed := false
			args := make([]ir.Expr, len(x.Args))
			for i, a := range x.Args {
				args[i] = walk(a)
				changed = changed || args[i] != a
			}
			if !changed {
				return x
			}
			cp := *x
			cp.Args = args
			return &cp
		default:
			ok = false
			return cur
		}
	}

	out := walk(e)
	if !ok {
		return nil, nil, false
	}
	return out, used, true
}

func remapFieldRefs(e ir.Expr, aliases map[string]string) ir.Expr {
	if len(aliases) == 0 {
		return e
	}
	return ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
		if ref, ok := x.(*ir.FieldRef); ok {
			if al, found := aliases[ref.Name]; found {
				cp := *ref
				cp.Name = al
				return &cp
			}
		}
		return x
	})
}
