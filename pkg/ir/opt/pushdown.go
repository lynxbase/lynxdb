package opt

import (
	"github.com/lynxbase/lynxdb/pkg/ir"
)

// pushFilterBelowProject pushes conjuncts whose referenced columns are kept
// unchanged by a non-pattern Project directly onto Project.Input.
func pushFilterBelowProject(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	p, ok := f.Input.(*ir.Project)
	if !ok || hasPattern(p.Names) {
		return n, false
	}
	inSchema := p.Input.Schema()
	var buf [8]ir.Expr
	var push, keep []ir.Expr
	for _, c := range ir.AppendConjuncts(buf[:0], f.Cond) {
		if canPushBelowProject(c, p) && exprResolvesInSchema(c, inSchema) {
			push = append(push, c)
		} else {
			keep = append(keep, c)
		}
	}
	if len(push) == 0 {
		return n, false
	}
	np := *p
	np.Input = &ir.Filter{Input: p.Input, Cond: ir.And(push...)}
	if len(keep) == 0 {
		return &np, true
	}
	return &ir.Filter{Input: &np, Cond: ir.And(keep...)}, true
}

func canPushBelowProject(e ir.Expr, p *ir.Project) bool {
	ok := true
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if !ok {
			return false
		}
		switch v := x.(type) {
		case *ir.FieldRef:
			if !projectKeepsExact(p, v.Name) {
				ok = false
			}
		case *ir.Search:
			if v.Field == "" || !projectKeepsExact(p, v.Field) {
				ok = false
			}
		case *ir.Call:
			if v.Func != nil && v.Func.Volatile {
				ok = false
			}
		}
		return ok
	})
	return ok
}

// projectKeepsExact reports whether col has the exact same value above and
// below p. Projecting a sub-member (e.g. http.status) changes the parent
// object (http), so only exact matches or descendants of a kept column pass.
func projectKeepsExact(p *ir.Project, col string) bool {
	if p.Drop {
		for _, name := range p.Names {
			if col == name || hasObjectPrefix(col, name) || hasObjectPrefix(name, col) {
				return false
			}
		}
		return true
	}
	for _, name := range p.Names {
		if col == name || hasObjectPrefix(col, name) {
			return true
		}
	}
	return false
}

// pushFilterBelowRename remaps conjunct column references backwards through a
// non-pattern RenameColumns and pushes them onto RenameColumns.Input.
func pushFilterBelowRename(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	rn, ok := f.Input.(*ir.RenameColumns)
	if !ok || hasPatternRename(rn.Renames) {
		return n, false
	}
	inSchema := rn.Input.Schema()
	var buf [8]ir.Expr
	var push, keep []ir.Expr
	for _, c := range ir.AppendConjuncts(buf[:0], f.Cond) {
		mapped, ok := remapExprCols(c, func(col string) (string, bool) {
			return remapColThroughRenames(col, rn.Renames)
		})
		if ok && exprResolvesInSchema(mapped, inSchema) {
			push = append(push, mapped)
		} else {
			keep = append(keep, c)
		}
	}
	if len(push) == 0 {
		return n, false
	}
	nr := *rn
	nr.Input = &ir.Filter{Input: rn.Input, Cond: ir.And(push...)}
	if len(keep) == 0 {
		return &nr, true
	}
	return &ir.Filter{Input: &nr, Cond: ir.And(keep...)}, true
}

func remapColThroughRenames(col string, renames []ir.Rename) (string, bool) {
	for i := len(renames) - 1; i >= 0; i-- {
		r := renames[i]
		if r.From == r.To {
			continue
		}
		switch {
		case col == r.To:
			col = r.From
		case hasObjectPrefix(col, r.To):
			col = r.From + col[len(r.To):]
		case col == r.From || hasObjectPrefix(col, r.From):
			return "", false
		case hasObjectPrefix(r.To, col) || hasObjectPrefix(r.From, col):
			return "", false
		}
	}
	return col, true
}

// pushFilterBelowCompute pushes conjuncts below Compute when every referenced
// column is either disjoint from all assigned targets or maps cleanly back
// through simple FieldRef aliases (as emitted for SQL SELECT col AS alias).
func pushFilterBelowCompute(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	comp, ok := f.Input.(*ir.Compute)
	if !ok {
		return n, false
	}
	inSchema := comp.Input.Schema()
	var buf [8]ir.Expr
	var push, keep []ir.Expr
	for _, c := range ir.AppendConjuncts(buf[:0], f.Cond) {
		mapped, ok := remapExprCols(c, func(col string) (string, bool) {
			return remapColThroughCompute(col, comp.Assigns)
		})
		if ok && exprResolvesInSchema(mapped, inSchema) {
			push = append(push, mapped)
		} else {
			keep = append(keep, c)
		}
	}
	if len(push) == 0 {
		return n, false
	}
	nc := *comp
	nc.Input = &ir.Filter{Input: comp.Input, Cond: ir.And(push...)}
	if len(keep) == 0 {
		return &nc, true
	}
	return &ir.Filter{Input: &nc, Cond: ir.And(keep...)}, true
}

func remapColThroughCompute(col string, assigns []ir.Assign) (string, bool) {
	for i := len(assigns) - 1; i >= 0; i-- {
		a := assigns[i]
		switch {
		case col == a.Name:
			ref, ok := a.Expr.(*ir.FieldRef)
			if !ok {
				return "", false
			}
			col = ref.Name
		case hasObjectPrefix(col, a.Name):
			ref, ok := a.Expr.(*ir.FieldRef)
			if !ok {
				return "", false
			}
			col = ref.Name + col[len(a.Name):]
		case hasObjectPrefix(a.Name, col):
			return "", false
		}
	}
	return col, true
}

func remapExprCols(e ir.Expr, remap func(string) (string, bool)) (ir.Expr, bool) {
	ok := true
	out := ir.RewriteExpr(e, func(x ir.Expr) ir.Expr {
		if !ok {
			return x
		}
		switch v := x.(type) {
		case *ir.FieldRef:
			mapped, good := remap(v.Name)
			if !good {
				ok = false
				return x
			}
			if mapped == v.Name {
				return x
			}
			cp := *v
			cp.Name = mapped
			return &cp
		case *ir.Search:
			if v.Field == "" {
				ok = false
				return x
			}
			mapped, good := remap(v.Field)
			if !good {
				ok = false
				return x
			}
			if mapped == v.Field {
				return x
			}
			cp := *v
			cp.Field = mapped
			return &cp
		case *ir.Call:
			if v.Func != nil && v.Func.Volatile {
				ok = false
			}
		}
		return x
	})
	if !ok {
		return nil, false
	}
	return out, true
}

type joinSide uint8

const (
	sideNone joinSide = iota
	sideLeft
	sideRight
	sideBoth
)

// pushFilterBelowJoin classifies filter conjuncts above a Join by side,
// simplifies outer joins to inner joins when a strict NULL-rejecting predicate
// rules out NULL-padded rows, and pushes side-local conjuncts below the Join.
func pushFilterBelowJoin(n ir.Node, _ *Options) (ir.Node, bool) {
	f, ok := n.(*ir.Filter)
	if !ok {
		return n, false
	}
	j, ok := f.Input.(*ir.Join)
	if !ok || j.Kind == ir.JoinFull {
		return n, false
	}

	ls, rs := j.Left.Schema(), j.Right.Schema()
	classifyCol := func(col string) (joinSide, string) {
		return classifyJoinCol(j, ls, rs, col)
	}

	var buf [8]ir.Expr
	conjs := ir.AppendConjuncts(buf[:0], f.Cond)

	type classified struct {
		orig     ir.Expr
		side     joinSide
		remapped ir.Expr
	}
	items := make([]classified, len(conjs))
	for i, c := range conjs {
		side, remapped := classifyJoinConjunct(c, classifyCol, ls, rs)
		items[i] = classified{orig: c, side: side, remapped: remapped}
	}

	// Outer-to-inner join simplification (only when MaxMatches == 0 so row
	// selection order for capped joins like lookup is never altered).
	kind := j.Kind
	if j.MaxMatches == 0 {
		switch kind {
		case ir.JoinLeft:
			for _, it := range items {
				if isNullRejectingOnSide(it.orig, sideRight, classifyCol) {
					kind = ir.JoinInner
					break
				}
			}
		case ir.JoinRight:
			for _, it := range items {
				if isNullRejectingOnSide(it.orig, sideLeft, classifyCol) {
					kind = ir.JoinInner
					break
				}
			}
		}
	}

	canPushLeft := kind == ir.JoinInner || kind == ir.JoinLeft || kind == ir.JoinSemi || kind == ir.JoinAnti || kind == ir.JoinCross
	canPushRight := j.MaxMatches == 0 && (kind == ir.JoinInner || kind == ir.JoinRight || kind == ir.JoinCross)

	var pushLeft, pushRight, keep []ir.Expr
	for _, it := range items {
		switch {
		case it.side == sideLeft && canPushLeft:
			pushLeft = append(pushLeft, it.remapped)
		case it.side == sideRight && canPushRight:
			pushRight = append(pushRight, it.remapped)
		default:
			keep = append(keep, it.orig)
		}
	}

	if len(pushLeft) == 0 && len(pushRight) == 0 && kind == j.Kind {
		return n, false
	}

	nj := *j
	nj.Kind = kind
	if len(pushLeft) > 0 {
		nj.Left = &ir.Filter{Input: j.Left, Cond: ir.And(pushLeft...)}
	}
	if len(pushRight) > 0 {
		nj.Right = &ir.Filter{Input: j.Right, Cond: ir.And(pushRight...)}
	}
	if len(keep) == 0 {
		return &nj, true
	}
	return &ir.Filter{Input: &nj, Cond: ir.And(keep...)}, true
}

func classifyJoinCol(j *ir.Join, ls, rs ir.Schema, col string) (joinSide, string) {
	if j.Kind == ir.JoinSemi || j.Kind == ir.JoinAnti {
		if ls.Open || schemaHasColOrChild(ls, col) {
			return sideLeft, col
		}
		return sideBoth, col
	}
	lq, rq := j.LeftQualifier, j.RightQualifier
	if lq != "" && lq != rq && hasObjectPrefix(col, lq) {
		return sideLeft, col[len(lq)+1:]
	}
	if rq != "" && rq != lq && hasObjectPrefix(col, rq) {
		return sideRight, col[len(rq)+1:]
	}
	if (lq != "" && col == lq) || (rq != "" && col == rq) {
		return sideBoth, col
	}
	maybeL := ls.Open || schemaHasColOrChild(ls, col)
	maybeR := rs.Open || schemaHasColOrChild(rs, col)
	switch {
	case maybeL && !maybeR:
		return sideLeft, col
	case !maybeL && maybeR:
		return sideRight, col
	case maybeL && maybeR:
		// On JoinLeft/JoinInner with CollisionLeft, an equi-join key FieldRef
		// on Left always carries Left's value (non-null on matches, Left's own
		// value on unmatched rows). Symmetrically for JoinRight/CollisionRight.
		if (j.Kind == ir.JoinLeft || j.Kind == ir.JoinInner) && j.Collision == ir.CollisionLeft && isJoinKeyField(j.LeftKeys, col) {
			return sideLeft, col
		}
		if (j.Kind == ir.JoinRight || j.Kind == ir.JoinInner) && j.Collision == ir.CollisionRight && isJoinKeyField(j.RightKeys, col) {
			return sideRight, col
		}
	}
	return sideBoth, col
}

func isJoinKeyField(keys []ir.Expr, col string) bool {
	for _, k := range keys {
		if ref, ok := k.(*ir.FieldRef); ok && ref.Name == col {
			return true
		}
	}
	return false
}

func schemaHasColOrChild(s ir.Schema, col string) bool {
	if _, ok := s.Resolve(col); ok {
		return true
	}
	for _, c := range s.Columns {
		if hasObjectPrefix(c.Name, col) {
			return true
		}
	}
	return false
}

func classifyJoinConjunct(e ir.Expr, classifyCol func(string) (joinSide, string), ls, rs ir.Schema) (joinSide, ir.Expr) {
	side := sideNone
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if side == sideBoth {
			return false
		}
		switch v := x.(type) {
		case *ir.FieldRef:
			s, _ := classifyCol(v.Name)
			side = mergeJoinSide(side, s)
		case *ir.Search:
			if v.Field == "" {
				side = sideBoth
				return false
			}
			s, _ := classifyCol(v.Field)
			side = mergeJoinSide(side, s)
		case *ir.Call:
			if v.Func != nil && v.Func.Volatile {
				side = sideBoth
				return false
			}
		case *ir.Subquery:
			if len(v.Args) == 0 {
				side = sideBoth
				return false
			}
		}
		return side != sideBoth
	})
	if side != sideLeft && side != sideRight {
		return sideBoth, e
	}
	remapped, ok := remapExprCols(e, func(col string) (string, bool) {
		s, stripped := classifyCol(col)
		if s != side {
			return "", false
		}
		return stripped, true
	})
	if !ok {
		return sideBoth, e
	}
	targetSchema := ls
	if side == sideRight {
		targetSchema = rs
	}
	if !exprResolvesInSchema(remapped, targetSchema) {
		return sideBoth, e
	}
	return side, remapped
}

func mergeJoinSide(a, b joinSide) joinSide {
	if a == sideNone {
		return b
	}
	if a == b {
		return a
	}
	return sideBoth
}

type nullOutcome uint8

const (
	outcomeUnknown nullOutcome = iota
	outcomeNull
	outcomeFalse
	outcomeTrue
	outcomeNonNull
	outcomeNotTrue // known to be FALSE or NULL
)

func (o nullOutcome) rejects() bool {
	return o == outcomeNull || o == outcomeFalse || o == outcomeNotTrue
}

// isNullRejectingOnSide reports whether e can never evaluate to TRUE when
// every column belonging exclusively to nullSide is NULL/absent.
func isNullRejectingOnSide(e ir.Expr, nullSide joinSide, classifyCol func(string) (joinSide, string)) bool {
	return evalWithSideNull(e, nullSide, classifyCol).rejects()
}

func evalWithSideNull(e ir.Expr, nullSide joinSide, classifyCol func(string) (joinSide, string)) nullOutcome {
	if e == nil {
		return outcomeUnknown
	}
	switch x := e.(type) {
	case *ir.FieldRef:
		if s, _ := classifyCol(x.Name); s == nullSide {
			return outcomeNull
		}
		return outcomeUnknown
	case *ir.Search:
		if x.Field != "" {
			if s, _ := classifyCol(x.Field); s == nullSide {
				return outcomeNull
			}
		}
		return outcomeUnknown
	case *ir.Literal:
		if x.V == nil {
			return outcomeNull
		}
		if b, ok := x.V.(bool); ok {
			if b {
				return outcomeTrue
			}
			return outcomeFalse
		}
		return outcomeNonNull
	case *ir.Unary:
		v := evalWithSideNull(x.X, nullSide, classifyCol)
		if x.Op == ir.OpNeg {
			if v == outcomeNull {
				return outcomeNull
			}
			return outcomeUnknown
		}
		switch v {
		case outcomeNull:
			return outcomeNull
		case outcomeTrue:
			return outcomeFalse
		case outcomeFalse:
			return outcomeTrue
		default:
			return outcomeUnknown
		}
	case *ir.Binary:
		l := evalWithSideNull(x.L, nullSide, classifyCol)
		r := evalWithSideNull(x.R, nullSide, classifyCol)
		switch x.Op {
		case ir.OpAnd:
			if l == outcomeFalse || r == outcomeFalse {
				return outcomeFalse
			}
			if l == outcomeTrue && r == outcomeTrue {
				return outcomeTrue
			}
			if l.rejects() || r.rejects() {
				return outcomeNotTrue
			}
			return outcomeUnknown
		case ir.OpOr:
			if l == outcomeTrue || r == outcomeTrue {
				return outcomeTrue
			}
			if l == outcomeFalse && r == outcomeFalse {
				return outcomeFalse
			}
			if l.rejects() && r.rejects() {
				return outcomeNotTrue
			}
			return outcomeUnknown
		default:
			// Arithmetic, comparisons, and XOR are strict on NULL.
			if l == outcomeNull || r == outcomeNull {
				return outcomeNull
			}
			return outcomeUnknown
		}
	case *ir.Cast:
		if evalWithSideNull(x.X, nullSide, classifyCol) == outcomeNull {
			return outcomeNull
		}
		return outcomeUnknown
	case *ir.InList:
		if evalWithSideNull(x.X, nullSide, classifyCol) == outcomeNull {
			if len(x.List) == 0 {
				if x.Not {
					return outcomeTrue
				}
				return outcomeFalse
			}
			return outcomeNull
		}
		return outcomeUnknown
	case *ir.InSet:
		if evalWithSideNull(x.X, nullSide, classifyCol) == outcomeNull {
			if !x.Not {
				return outcomeNotTrue
			}
			if x.Mode == ir.InSetSQL && x.Set != nil && x.Set.Len() > 0 {
				return outcomeNull
			}
		}
		return outcomeUnknown
	case *ir.Subquery:
		if !x.Not && (x.Mode == ir.SubqueryIn || x.Mode == ir.SubqueryExists) && len(x.Args) > 0 {
			for _, arg := range x.Args {
				if evalWithSideNull(arg, nullSide, classifyCol) == outcomeNull {
					return outcomeNotTrue
				}
			}
		}
		return outcomeUnknown
	case *ir.Call:
		if x.Func == nil {
			return outcomeUnknown
		}
		if x.Func.Name == "is_null" && len(x.Args) == 1 {
			switch evalWithSideNull(x.Args[0], nullSide, classifyCol) {
			case outcomeNull:
				return outcomeTrue
			case outcomeTrue, outcomeFalse, outcomeNonNull:
				return outcomeFalse
			default:
				return outcomeUnknown
			}
		}
		if x.Func.Nulls == ir.NullStrict {
			for _, a := range x.Args {
				if evalWithSideNull(a, nullSide, classifyCol) == outcomeNull {
					return outcomeNull
				}
			}
		}
		return outcomeUnknown
	}
	return outcomeUnknown
}
