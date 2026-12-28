package columnar

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// MaxLookupRows is the maximum number of right-side rows eligible for
// vectorized small-join LookupTable execution before falling back to the
// general hash join.
const MaxLookupRows = 100_000

// maxLookupRows is overridden in unit tests to exercise row-cap fallback
// without building 100k-row fixtures.
var maxLookupRows = MaxLookupRows

// planHasJoin reports whether n or any descendant is an *ir.Join without
// allocating. Single-table queries short-circuit resolveLookups via this check.
func planHasJoin(n ir.Node) bool {
	if n == nil {
		return false
	}
	if _, ok := n.(*ir.Join); ok {
		return true
	}
	var buf [2]ir.Node
	for _, in := range ir.AppendInputs(buf[:0], n) {
		if planHasJoin(in) {
			return true
		}
	}

	return false
}

// resolveLookups walks root top-down tracking required output columns and
// rewrites eligible small left joins (both PPL lookup and unique-key SQL
// LEFT JOIN) into vectorized Compute(ir.Lookup) nodes so the outer query runs
// on the multi-core columnar executor.
func (r *run) resolveLookups(n ir.Node, needed map[string]bool) (ir.Node, []string, error) {
	if r.opts.rows || n == nil || !planHasJoin(n) {
		return n, nil, nil
	}
	if err := r.ctx.Err(); err != nil {
		return nil, nil, err
	}

	// Pattern 1: PPL lookup (Project[drop __lookup_*] -> [Filter]* -> Compute -> JoinLeft[max=1]).
	if prj, ok := n.(*ir.Project); ok && prj.Drop {
		if rewritten, warnings, handled, err := r.tryResolvePPLLookup(prj, needed); handled || err != nil {
			return rewritten, warnings, err
		}
	}

	switch x := n.(type) {
	case *ir.Aggregate:
		childNeed := map[string]bool{}
		for _, g := range x.Groups {
			childNeed = addNeededCols(childNeed, g.Expr)
		}
		for _, a := range x.Aggs {
			childNeed = addNeededCols(childNeed, a.Agg)
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Project:
		var childNeed map[string]bool
		switch {
		case x.Drop:
			childNeed = needed
		case hasWildcard(x.Names):
			childNeed = nil
		case needed == nil:
			childNeed = make(map[string]bool, len(x.Names))
			for _, name := range x.Names {
				childNeed[name] = true
			}
		default:
			childNeed = make(map[string]bool, len(needed))
			for c := range needed {
				for _, name := range x.Names {
					switch {
					case c == name || hasDotPrefix(c, name):
						childNeed[c] = true
					case hasDotPrefix(name, c):
						childNeed[name] = true
					}
				}
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Filter:
		childNeed := needed
		if childNeed != nil {
			childNeed = addNeededCols(maps.Clone(childNeed), x.Cond)
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Compute:
		var childNeed map[string]bool
		if needed != nil {
			childNeed = maps.Clone(needed)
			for _, a := range x.Assigns {
				delete(childNeed, a.Name)
			}
			for _, a := range x.Assigns {
				childNeed = addNeededCols(childNeed, a.Expr)
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Sort:
		childNeed := needed
		if childNeed != nil {
			childNeed = maps.Clone(childNeed)
			for _, k := range x.Keys {
				childNeed = addNeededCols(childNeed, k.Expr)
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.TopN:
		childNeed := needed
		if childNeed != nil {
			childNeed = maps.Clone(childNeed)
			for _, k := range x.Keys {
				childNeed = addNeededCols(childNeed, k.Expr)
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Limit, *ir.Reverse:
		in, w, err := r.resolveLookups(x.Inputs()[0], needed)
		if err != nil || in == x.Inputs()[0] {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.RenameColumns:
		var childNeed map[string]bool
		if needed != nil && !hasPatternRename(x.Renames) {
			childNeed = maps.Clone(needed)
			for i := len(x.Renames) - 1; i >= 0; i-- {
				rn := x.Renames[i]
				if rn.From == rn.To {
					continue
				}
				next := make(map[string]bool, len(childNeed))
				for c := range childNeed {
					switch {
					case c == rn.To:
						next[rn.From] = true
					case hasDotPrefix(c, rn.To):
						next[rn.From+c[len(rn.To):]] = true
					case hasDotPrefix(rn.To, c):
						next[c] = true
						next[rn.From] = true
					default:
						next[c] = true
					}
				}
				childNeed = next
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Window:
		var childNeed map[string]bool
		if needed != nil {
			childNeed = maps.Clone(needed)
			for _, f := range x.Funcs {
				delete(childNeed, f.Name)
			}
			for _, p := range x.PartitionBy {
				childNeed = addNeededCols(childNeed, p.Expr)
			}
			for _, k := range x.OrderBy {
				childNeed = addNeededCols(childNeed, k.Expr)
			}
			for _, f := range x.Funcs {
				childNeed = addNeededCols(childNeed, f.Agg)
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.FillNull:
		var childNeed map[string]bool
		if needed != nil {
			childNeed = maps.Clone(needed)
			for _, f := range x.Fields {
				if colNeededMap(childNeed, f.Name) {
					childNeed = addNeededCols(childNeed, f.Expr)
				}
			}
			if x.Default != nil {
				childNeed = addNeededCols(childNeed, x.Default)
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Hide:
		var childNeed map[string]bool
		if needed != nil {
			childNeed = maps.Clone(needed)
			for c := range childNeed {
				if x.Fields.Hides(c) {
					delete(childNeed, c)
				}
			}
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.ChartSeries:
		var childNeed map[string]bool
		if needed != nil {
			childNeed = maps.Clone(needed)
			childNeed[x.Series] = true
			childNeed[x.Value] = true
		}
		in, w, err := r.resolveLookups(x.Input, childNeed)
		if err != nil || in == x.Input {
			return n, w, err
		}

		return x.WithInputs([]ir.Node{in}), w, nil

	case *ir.Union:
		var warnings []string
		changed := false
		outs := make([]ir.Node, len(x.Sources))
		for i, src := range x.Sources {
			var branchNeed map[string]bool
			if needed != nil {
				branchNeed = maps.Clone(needed)
				if x.Mode == ir.UnionByTime {
					branchNeed[ir.TimeColumn] = true
				}
			}
			ns, w, err := r.resolveLookups(src, branchNeed)
			if err != nil {
				return nil, nil, err
			}
			warnings = append(warnings, w...)
			outs[i] = ns
			changed = changed || ns != src
		}
		if !changed {
			return n, warnings, nil
		}

		return x.WithInputs(outs), warnings, nil

	case *ir.Join:
		return r.resolveJoinLookup(x, needed)
	}

	// Default for other operators (Extract, Dedup, Patterns, etc.): pass nil
	// needed downward so nested joins still have their children traversed.
	ins := n.Inputs()
	if len(ins) == 0 {
		return n, nil, nil
	}
	var warnings []string
	changed := false
	outs := make([]ir.Node, len(ins))
	for i, in := range ins {
		out, w, err := r.resolveLookups(in, nil)
		if err != nil {
			return nil, nil, err
		}
		warnings = append(warnings, w...)
		outs[i] = out
		changed = changed || out != in
	}
	if !changed {
		return n, warnings, nil
	}

	return n.WithInputs(outs), warnings, nil
}

type pplLookupOutput struct {
	target   string
	tmpCol   string
	isAppend bool
	cur      ir.Expr
	outType  ir.Type
}

// tryResolvePPLLookup matches the IR pattern emitted by pkg/ppl compiler.lookup
// (even when push-filter-below-project moved filters between Project[drop] and
// Compute) and rewrites it into a Compute of exec.OpLookup expressions.
func (r *run) tryResolvePPLLookup(prj *ir.Project, needed map[string]bool) (ir.Node, []string, bool, error) {
	if !prj.Drop || !slices.Contains(prj.Names, "__lookup_match") {
		return nil, nil, false, nil
	}
	dropped := make(map[string]bool, len(prj.Names))
	for _, name := range prj.Names {
		if name != "__lookup_match" && !strings.HasPrefix(name, "__lookup_") {
			return nil, nil, false, nil
		}
		dropped[name] = true
	}

	// Walk through any Filter nodes pushed between Project(drop) and Compute.
	var between []ir.Node
	cur := prj.Input
	for {
		f, ok := cur.(*ir.Filter)
		if !ok {
			break
		}
		for _, col := range ir.ColumnsRead(f.Cond) {
			if dropped[col] {
				return nil, nil, false, nil
			}
		}
		between = append(between, f)
		cur = f.Input
	}
	comp, ok := cur.(*ir.Compute)
	if !ok || len(comp.Assigns) == 0 {
		return nil, nil, false, nil
	}
	j, ok := comp.Input.(*ir.Join)
	if !ok || j.Kind != ir.JoinLeft || j.MaxMatches != 1 || j.Cond != nil ||
		len(j.LeftKeys) == 0 || len(j.LeftKeys) != len(j.RightKeys) ||
		j.LeftQualifier != "" || j.RightQualifier != "" {
		return nil, nil, false, nil
	}

	outs := make([]pplLookupOutput, 0, len(comp.Assigns))
	valNames := make([]string, 0, len(comp.Assigns))
	for _, a := range comp.Assigns {
		out, ok := parsePPLLookupAssign(a, dropped)
		if !ok {
			return nil, nil, false, nil
		}
		outs = append(outs, out)
		valNames = append(valNames, out.tmpCol)
	}

	// Resolve nested lookups on Left and Right first.
	var warnings []string
	var leftNeed map[string]bool
	if needed != nil {
		leftNeed = maps.Clone(needed)
		for _, b := range between {
			if f, isF := b.(*ir.Filter); isF {
				leftNeed = addNeededCols(leftNeed, f.Cond)
			}
		}
		for _, k := range j.LeftKeys {
			leftNeed = addNeededCols(leftNeed, k)
		}
	}
	left, w1, err := r.resolveLookups(j.Left, leftNeed)
	if err != nil {
		return nil, nil, true, err
	}
	warnings = append(warnings, w1...)
	right, w2, err := r.resolveLookups(j.Right, nil)
	if err != nil {
		return nil, nil, true, err
	}
	warnings = append(warnings, w2...)

	lt, w3, ok, err := r.materializeLookupTable(right, j.RightKeys, valNames, false)
	if err != nil {
		return nil, nil, true, err
	}
	warnings = append(warnings, w3...)
	if !ok {
		if left == j.Left && right == j.Right {
			return prj, warnings, true, nil
		}
		nj := j.WithInputs([]ir.Node{left, right})
		nc := comp.WithInputs([]ir.Node{nj})
		rebuilt := nc
		for i := len(between) - 1; i >= 0; i-- {
			rebuilt = between[i].WithInputs([]ir.Node{rebuilt})
		}

		return prj.WithInputs([]ir.Node{rebuilt}), warnings, true, nil
	}

	r.lookups = append(r.lookups, lt)
	r.recordColdWarnings(right)

	// Build vectorized Compute assignments over left.
	assigns := make([]ir.Assign, len(outs))
	coalesceFn := ir.MustFunc("coalesce")
	for i, o := range outs {
		lookupExpr := &ir.Lookup{Keys: j.LeftKeys, Table: lt, Col: i, T: o.outType}
		lacks := false
		if lit, isLit := o.cur.(*ir.Literal); isLit && lit.IsNull() {
			lacks = true
		} else if ref, isRef := o.cur.(*ir.FieldRef); isRef && ref.Name == o.target {
			lacks = r.leftLacksField(left, o.target)
		}
		var expr ir.Expr
		switch {
		case lacks:
			expr = lookupExpr
		case o.isAppend:
			expr = &ir.Call{Func: coalesceFn, Args: []ir.Expr{o.cur, lookupExpr}, T: o.outType}
		default:
			matchExpr := &ir.Lookup{Keys: j.LeftKeys, Table: lt, Col: exec.LookupMatchCol, T: ir.Bool}
			expr = &ir.Case{
				Whens: []ir.When{{Cond: matchExpr, Then: lookupExpr}},
				Else:  o.cur,
				T:     o.outType,
			}
		}
		assigns[i] = ir.Assign{Name: o.target, Expr: expr}
	}

	var rebuilt ir.Node = &ir.Compute{Input: left, Assigns: assigns}
	for i := len(between) - 1; i >= 0; i-- {
		rebuilt = between[i].WithInputs([]ir.Node{rebuilt})
	}

	return rebuilt, warnings, true, nil
}

func parsePPLLookupAssign(a ir.Assign, dropped map[string]bool) (pplLookupOutput, bool) {
	// append mode: coalesce(cur, __lookup_i)
	if call, ok := a.Expr.(*ir.Call); ok && call.Func != nil && call.Func.Name == "coalesce" && len(call.Args) == 2 {
		if ref, isRef := call.Args[1].(*ir.FieldRef); isRef && dropped[ref.Name] && ref.Name != "__lookup_match" {
			return pplLookupOutput{
				target:   a.Name,
				tmpCol:   ref.Name,
				isAppend: true,
				cur:      call.Args[0],
				outType:  a.Expr.Type(),
			}, true
		}
	}
	// replace/output mode: CASE WHEN NOT is_null(__lookup_match) THEN __lookup_i ELSE cur END
	if cs, ok := a.Expr.(*ir.Case); ok && len(cs.Whens) == 1 && cs.Else != nil {
		w := cs.Whens[0]
		u, isNot := w.Cond.(*ir.Unary)
		if !isNot || u.Op != ir.OpNot {
			return pplLookupOutput{}, false
		}
		c, isCall := u.X.(*ir.Call)
		if !isCall || c.Func == nil || c.Func.Name != "is_null" || len(c.Args) != 1 {
			return pplLookupOutput{}, false
		}
		mref, isMRef := c.Args[0].(*ir.FieldRef)
		if !isMRef || mref.Name != "__lookup_match" {
			return pplLookupOutput{}, false
		}
		tref, isTRef := w.Then.(*ir.FieldRef)
		if !isTRef || !dropped[tref.Name] || tref.Name == "__lookup_match" {
			return pplLookupOutput{}, false
		}

		return pplLookupOutput{
			target:   a.Name,
			tmpCol:   tref.Name,
			isAppend: false,
			cur:      cs.Else,
			outType:  a.Expr.Type(),
		}, true
	}

	return pplLookupOutput{}, false
}

// resolveJoinLookup handles general/SQL small LEFT JOINs whose right side has
// <= MaxLookupRows rows (and unique non-null keys when MaxMatches == 0) and
// whose requested columns above the join are known and unambiguous.
func (r *run) resolveJoinLookup(j *ir.Join, needed map[string]bool) (ir.Node, []string, error) {
	// Propagate finite needed columns to child joins so multi-way SQL LEFT
	// JOIN chains vectorize from the innermost join outward.
	var leftNeed, rightNeed map[string]bool
	if needed != nil {
		ls, rs := j.Left.Schema(), j.Right.Schema()
		lq, rq := j.LeftQualifier, j.RightQualifier
		leftNeed = map[string]bool{}
		rightNeed = map[string]bool{}
		route := func(c string) {
			if j.Kind == ir.JoinSemi || j.Kind == ir.JoinAnti {
				if leftNeed != nil {
					leftNeed[c] = true
				}

				return
			}
			switch {
			case lq != "" && lq != rq && hasDotPrefix(c, lq):
				if leftNeed != nil {
					leftNeed[c[len(lq)+1:]] = true
				}
			case rq != "" && rq != lq && hasDotPrefix(c, rq):
				if rightNeed != nil {
					rightNeed[c[len(rq)+1:]] = true
				}
			case lq != "" && c == lq:
				leftNeed = nil
			case rq != "" && c == rq:
				rightNeed = nil
			default:
				if (ls.Open || schemaHasColOrChildLookup(ls, c)) && leftNeed != nil {
					leftNeed[c] = true
				}
				if (rs.Open || schemaHasColOrChildLookup(rs, c)) && rightNeed != nil {
					rightNeed[c] = true
				}
			}
		}
		for c := range needed {
			route(c)
		}
		for _, k := range j.LeftKeys {
			leftNeed = addNeededCols(leftNeed, k)
		}
		for _, k := range j.RightKeys {
			rightNeed = addNeededCols(rightNeed, k)
		}
		if j.Cond != nil {
			ir.WalkExpr(j.Cond, func(x ir.Expr) bool {
				switch v := x.(type) {
				case *ir.FieldRef:
					route(v.Name)
				case *ir.Search:
					if v.Field == "" {
						leftNeed, rightNeed = nil, nil

						return false
					}
					route(v.Field)
				}

				return leftNeed != nil || rightNeed != nil
			})
		}
	}

	left, w1, err := r.resolveLookups(j.Left, leftNeed)
	if err != nil {
		return nil, nil, err
	}
	right, w2, err := r.resolveLookups(j.Right, rightNeed)
	if err != nil {
		return nil, nil, err
	}
	warnings := append(w1, w2...)
	if left != j.Left || right != j.Right {
		j = j.WithInputs([]ir.Node{left, right}).(*ir.Join)
	}

	if (j.Kind != ir.JoinLeft && j.Kind != ir.JoinInner) || j.Cond != nil || len(j.LeftKeys) == 0 ||
		len(j.LeftKeys) != len(j.RightKeys) || (j.MaxMatches != 0 && j.MaxMatches != 1) {
		return j, warnings, nil
	}

	ls, rs := j.Left.Schema(), j.Right.Schema()
	lq, rq := j.LeftQualifier, j.RightQualifier
	if needed == nil && (lq != "" || rs.Open) {
		return j, warnings, nil
	}

	type leftAlias struct {
		out string
		src string
		typ ir.Type
	}
	type rightBind struct {
		out      string
		rightCol string
		typ      ir.Type
		// checkAlwaysPresent marks unqualified inner-join right columns that
		// may collide with Left and therefore require every matched right row
		// to have the column present.
		checkAlwaysPresent bool
		// identityKey marks an unqualified column that is an identical join key
		// on both sides; skipped when the lookup table's key kind is string.
		identityKey bool
	}

	var leftAliases []leftAlias
	var rightBinds []rightBind
	var valNames []string
	valIdx := map[string]int{}

	addRight := func(outName, rightCol string, t ir.Type, checkAlwaysPresent, identityKey bool) {
		if _, exists := valIdx[rightCol]; !exists {
			valIdx[rightCol] = len(valNames)
			valNames = append(valNames, rightCol)
		}
		rightBinds = append(rightBinds, rightBind{
			out:                outName,
			rightCol:           rightCol,
			typ:                t,
			checkAlwaysPresent: checkAlwaysPresent,
			identityKey:        identityKey,
		})
	}

	// Build set of identical unqualified join key column names (LeftKeys[i] == RightKeys[i] == FieldRef(col)).
	identicalJoinKeys := map[string]bool{}
	for i := range j.LeftKeys {
		lr, lok := j.LeftKeys[i].(*ir.FieldRef)
		rr, rok := j.RightKeys[i].(*ir.FieldRef)
		if lok && rok && lr.Name == rr.Name {
			identicalJoinKeys[lr.Name] = true
		}
	}

	// Collect requested output columns deterministically. When needed == nil
	// (open output above a closed-schema right side such as a stats subsearch),
	// every right column is attached onto Left.
	var reqCols []string
	if needed != nil {
		reqCols = make([]string, 0, len(needed))
		for c := range needed {
			reqCols = append(reqCols, c)
		}
		slices.Sort(reqCols)
	} else {
		reqCols = make([]string, 0, len(rs.Columns)*2)
		for _, rc := range rs.Columns {
			reqCols = append(reqCols, rc.Name)
			if rq != "" {
				reqCols = append(reqCols, rq+"."+rc.Name)
			}
		}
		slices.Sort(reqCols)
	}

	for _, col := range reqCols {
		switch {
		case lq != "" && lq != rq && hasDotPrefix(col, lq):
			base := col[len(lq)+1:]
			t, _ := ls.Resolve(base)
			leftAliases = append(leftAliases, leftAlias{out: col, src: base, typ: t})
		case rq != "" && rq != lq && hasDotPrefix(col, rq):
			base := col[len(rq)+1:]
			t, _ := rs.Resolve(base)
			addRight(col, base, t, false, false)
		case (lq != "" && col == lq) || (rq != "" && col == rq):
			return j, warnings, nil
		default:
			inR := rs.Open
			if !inR {
				_, inR = rs.Resolve(col)
			} else if r.leftLacksField(j.Right, col) {
				inR = false
			}
			if !inR {
				// Pure left column; already present on j.Left.
				continue
			}
			// Unqualified column guaranteed absent from Left needs no collision check.
			if r.leftLacksField(j.Left, col) {
				t, _ := rs.Resolve(col)
				addRight(col, col, t, false, false)

				continue
			}
			// Unqualified column that may exist on both sides.
			if identicalJoinKeys[col] {
				if j.Collision == ir.CollisionLeft {
					// Left's join key value always wins (matches on equality, kept on miss).
					continue
				}
				t, _ := rs.Resolve(col)
				addRight(col, col, t, j.Kind == ir.JoinInner, true)

				continue
			}
			if j.Kind == ir.JoinInner && j.Collision == ir.CollisionRight {
				t, _ := rs.Resolve(col)
				addRight(col, col, t, true, false)

				continue
			}
			// Potential unqualified left/right collision with sparse presence: stay on general join.
			return j, warnings, nil
		}
	}

	rejectDuplicates := j.MaxMatches == 0
	lt, w3, ok, err := r.materializeLookupTable(j.Right, j.RightKeys, valNames, rejectDuplicates)
	if err != nil {
		return nil, nil, err
	}
	warnings = append(warnings, w3...)
	if !ok {
		return j, warnings, nil
	}

	// Verify deferred presence/key-identity preconditions against the built LookupTable.
	leftKeyCols := map[string]bool{}
	for _, k := range j.LeftKeys {
		for _, col := range ir.ColumnsRead(k) {
			leftKeyCols[col] = true
		}
	}
	finalRightBinds := rightBinds[:0]
	keyOverwrites := 0
	for _, rb := range rightBinds {
		colIdx := valIdx[rb.rightCol]
		if rb.identityKey {
			if len(j.LeftKeys) == 1 && lt.KeyKind == vec.KindString {
				// Single-key string lookup: matched left keys are byte-identical
				// to right keys, and unmatched left keys stay untouched.
				continue
			}
			if j.Kind != ir.JoinInner {
				lt.Release()

				return j, warnings, nil
			}
		}
		if rb.checkAlwaysPresent && lt.Len() > 0 && !lt.ColAlwaysPresent(colIdx) {
			lt.Release()

			return j, warnings, nil
		}
		if leftKeyCols[rb.out] {
			keyOverwrites++
		}
		finalRightBinds = append(finalRightBinds, rb)
	}
	if keyOverwrites > 1 {
		lt.Release()

		return j, warnings, nil
	}

	r.lookups = append(r.lookups, lt)
	r.recordColdWarnings(j.Right)

	out := j.Left
	if j.Kind == ir.JoinInner {
		if lt.Len() == 0 {
			out = &ir.Filter{Input: out, Cond: ir.BoolLit(false)}
		} else {
			out = &ir.Filter{
				Input: out,
				Cond:  &ir.Lookup{Keys: j.LeftKeys, Table: lt, Col: exec.LookupMatchCol, T: ir.Bool},
			}
		}
	}

	assigns := make([]ir.Assign, 0, len(leftAliases)+len(finalRightBinds))
	var lateAssigns []ir.Assign
	for _, la := range leftAliases {
		a := ir.Assign{Name: la.out, Expr: &ir.FieldRef{Name: la.src, T: la.typ}}
		if leftKeyCols[la.out] {
			lateAssigns = append(lateAssigns, a)
		} else {
			assigns = append(assigns, a)
		}
	}
	for _, rb := range finalRightBinds {
		colIdx := valIdx[rb.rightCol]
		a := ir.Assign{
			Name: rb.out,
			Expr: &ir.Lookup{Keys: j.LeftKeys, Table: lt, Col: colIdx, Field: true, T: rb.typ},
		}
		if leftKeyCols[rb.out] {
			lateAssigns = append(lateAssigns, a)
		} else {
			assigns = append(assigns, a)
		}
	}
	assigns = append(assigns, lateAssigns...)
	if len(assigns) == 0 {
		return out, warnings, nil
	}

	return &ir.Compute{Input: out, Assigns: assigns}, warnings, nil
}

// materializeLookupTable runs right once (capped at maxLookupRows+1 rows with
// Workers=1 for deterministic duplicate-key order) and builds an immutable
// exec.LookupTable charged to r.budget.
func (r *run) materializeLookupTable(
	right ir.Node,
	rightKeys []ir.Expr,
	valNames []string,
	rejectDuplicates bool,
) (*exec.LookupTable, []string, bool, error) {
	if spill.StoreFrom(r.ctx) != nil && r.budget != nil && r.budget.ShouldSpill() {
		return nil, nil, false, nil
	}

	rs := right.Schema()
	numKeys := len(rightKeys)
	numVals := len(valNames)
	assigns := make([]ir.Assign, 0, numKeys+numVals)
	projNames := make([]string, 0, numKeys+numVals)

	for i, k := range rightKeys {
		name := "\x00lk_k" + strconv.Itoa(i)
		assigns = append(assigns, ir.Assign{Name: name, Expr: k})
		projNames = append(projNames, name)
	}
	for i, vn := range valNames {
		name := "\x00lk_v" + strconv.Itoa(i)
		var expr ir.Expr = &ir.FieldRef{Name: vn, T: ir.Any}
		if !rs.Open {
			if t, ok := rs.Resolve(vn); ok {
				expr = &ir.FieldRef{Name: vn, T: t}
			} else {
				expr = ir.NullLit()
			}
		}
		assigns = append(assigns, ir.Assign{Name: name, Expr: expr})
		projNames = append(projNames, name)
	}

	limit := maxLookupRows
	if limit <= 0 {
		limit = MaxLookupRows
	}
	rightPlan := ir.Node(&ir.Compute{Input: right, Assigns: assigns})
	rightPlan = &ir.Project{Input: rightPlan, Names: projNames}
	rightPlan = &ir.Limit{Input: rightPlan, Count: int64(limit) + 1}

	rightOpts := r.opts
	if !rejectDuplicates {
		// MaxMatches == 1 keeps the first right row per key, so scan right
		// serially for deterministic first-wins order.
		rightOpts.Workers = 1
	}
	rightOpts.pageRows = 0
	res, err := runPlan(r.ctx, &ir.Plan{Root: rightPlan}, r.tables, rightOpts, r.ran)
	if err != nil {
		return nil, nil, false, r.budget.Check(err)
	}
	if res.Len() > limit {
		return nil, res.Warnings, false, nil
	}

	keyCols := make([]int, numKeys)
	for i := range keyCols {
		keyCols[i] = i
	}
	valCols := make([]int, numVals)
	for i := range valCols {
		valCols[i] = numKeys + i
	}

	var lt *exec.LookupTable
	if res.table != nil {
		lt, err = exec.BuildLookupTableFromResult(r.ctx, r.budget, res.table, keyCols, valCols, rejectDuplicates, limit)
	} else {
		lt, err = buildLookupTableFromRows(r, res.rows, projNames[:numKeys], projNames[numKeys:], rejectDuplicates, limit)
	}
	if err != nil {
		if errors.Is(err, exec.ErrLookupTooLarge) || errors.Is(err, exec.ErrLookupDuplicateKey) {
			return nil, res.Warnings, false, nil
		}

		return nil, nil, false, r.budget.Check(err)
	}

	return lt, res.Warnings, true, nil
}

func buildLookupTableFromRows(
	r *run,
	rows []map[string]event.Value,
	keyNames, valNames []string,
	rejectDuplicates bool,
	limit int,
) (*exec.LookupTable, error) {
	b := exec.NewLookupBuilderHint(r.budget, len(keyNames), len(valNames), rejectDuplicates, limit, len(rows))
	defer b.Close()

	keys := make([]exec.Value, len(keyNames))
	vals := make([]exec.Value, len(valNames))
	var kbuf, vbuf []byte
	for i, row := range rows {
		if i&1023 == 0 {
			if err := r.ctx.Err(); err != nil {
				return nil, err
			}
		}
		kbuf = kbuf[:0]
		for ki, kn := range keyNames {
			v, exists := row[kn]
			if !exists || v.IsNull() {
				keys[ki] = exec.Value{Kind: vec.KindNull}

				continue
			}
			var ev exec.Value
			ev, kbuf = pipeline.ExecValue(v, kbuf)
			keys[ki] = ev
		}
		vbuf = vbuf[:0]
		for vi, vn := range valNames {
			v, exists := row[vn]
			if !exists {
				vals[vi] = exec.Value{}

				continue
			}
			if v.IsNull() {
				vals[vi] = exec.Value{Kind: vec.KindNull}

				continue
			}
			var ev exec.Value
			ev, vbuf = pipeline.ExecValue(v, vbuf)
			vals[vi] = ev
		}
		if err := b.AddRow(keys, vals); err != nil {
			return nil, err
		}
	}

	return b.Freeze()
}

// leftLacksField reports whether col is guaranteed to be absent from every row
// produced by n (allowing lookup replace/append to emit a bare OpLookup without
// reading a non-existent left column or wrapping in Case/Coalesce).
func (r *run) leftLacksField(n ir.Node, col string) bool {
	if s := n.Schema(); !s.Open {
		if _, ok := s.Resolve(col); !ok {
			return true
		}
	}
	for cur := n; cur != nil; {
		switch x := cur.(type) {
		case *ir.Hide:
			if x.Fields.Hides(col) {
				return true
			}
			cur = x.Input
		case *ir.Filter, *ir.Limit, *ir.Sort, *ir.TopN, *ir.Reverse, *ir.Dedup:
			cur = cur.Inputs()[0]
		case *ir.Project:
			if x.Drop {
				if slices.Contains(x.Names, col) {
					return true
				}
				for _, name := range x.Names {
					if hasDotPrefix(col, name) {
						return true
					}
				}
			} else if !hasWildcard(x.Names) {
				kept := false
				for _, name := range x.Names {
					if col == name || hasDotPrefix(col, name) || hasDotPrefix(name, col) {
						kept = true

						break
					}
				}
				if !kept {
					return true
				}
			}
			cur = x.Input
		case *ir.Scan:
			if x.TableFunc != nil || (len(x.Sources) == 1 && r.ran[x.Sources[0].Name] != nil) {
				return false
			}
			if _, isExt, err := r.externalSource(x); err != nil || isExt {
				return false
			}
			snap, err := r.openSnapshot(x)
			if err != nil {
				return false
			}
			defer snap.Release()
			for _, h := range snap.Parts() {
				p, lease, ok := h.TryPin()
				if !ok || p.HasRest() || p.HasObject(col) {
					lease.Release()
					return false
				}
				if _, ok := p.PathID(col); ok {
					lease.Release()
					return false
				}
				if _, ok := p.PathID(shred.RestPath); ok {
					lease.Release()
					return false
				}
				lease.Release()
			}

			return true
		default:
			return false
		}
	}

	return false
}

func addNeededCols(dst map[string]bool, e ir.Expr) map[string]bool {
	if dst == nil || e == nil {
		return dst
	}
	all := false
	ir.WalkExpr(e, func(x ir.Expr) bool {
		switch v := x.(type) {
		case *ir.FieldRef:
			dst[v.Name] = true
		case *ir.Search:
			if v.Field == "" {
				all = true
			} else {
				dst[v.Field] = true
			}
		}

		return !all
	})
	if all {
		return nil
	}

	return dst
}

func colNeededMap(m map[string]bool, name string) bool {
	if m[name] {
		return true
	}
	for c := range m {
		if hasDotPrefix(c, name) || hasDotPrefix(name, c) {
			return true
		}
	}

	return false
}

func hasDotPrefix(name, prefix string) bool {
	return len(name) > len(prefix) && name[len(prefix)] == '.' && strings.HasPrefix(name, prefix)
}

func hasWildcard(names []string) bool {
	for _, n := range names {
		if ir.IsNamePattern(n) {
			return true
		}
	}

	return false
}

func hasPatternRename(renames []ir.Rename) bool {
	for _, rn := range renames {
		if ir.IsNamePattern(rn.From) {
			return true
		}
	}

	return false
}

func schemaHasColOrChildLookup(s ir.Schema, col string) bool {
	if _, ok := s.Resolve(col); ok {
		return true
	}
	for _, c := range s.Columns {
		if hasDotPrefix(c.Name, col) {
			return true
		}
	}

	return false
}
