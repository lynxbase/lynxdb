package opt

import "github.com/lynxbase/lynxdb/pkg/ir"

// fuseBM25TopN shares one score between the predicate and descending TopN.
// Keep an unfiltered ORDER BY untouched: it may need zero-score rows. A
// search buried under OR with a different filter is not interchangeable
// with a positive score either.
func fuseBM25TopN(n ir.Node, _ *Options) (ir.Node, bool) {
	top, ok := n.(*ir.TopN)
	if !ok || len(top.Keys) != 1 || !top.Keys[0].Desc {
		return n, false
	}
	key := top.Keys[0].Expr
	in := top.Input
	comp, _ := in.(*ir.Compute)
	if comp != nil {
		if len(comp.Assigns) != 1 {
			return n, false
		}
		a := comp.Assigns[0]
		if ref, ok := key.(*ir.FieldRef); ok && ref.Name == a.Name {
			key = a.Expr
		} else if _, ok := a.Expr.(*ir.BM25); !ok {
			return n, false
		}
		in = comp.Input
	}
	score, ok := key.(*ir.BM25)
	if !ok {
		return n, false
	}
	f, ok := in.(*ir.Filter)
	if !ok {
		return n, false
	}
	var conditions, other []ir.Expr
	for _, cond := range ir.AppendConjuncts(nil, f.Cond) {
		if _, exact := ir.ScoreSearch(cond); exact {
			conditions = append(conditions, cond)
		} else {
			other = append(other, cond)
		}
	}
	if len(conditions) == 0 {
		return n, false
	}
	search, exact := ir.ScoreSearch(ir.And(conditions...))
	if !exact || len(search.Clauses) != len(score.Clauses) || search.MinShouldMatch != score.MinShouldMatch {
		return n, false
	}
	for i, c := range score.Clauses {
		if c.Must || c.MustNot || *c.Search != *search.Clauses[i].Search {
			return n, false
		}
	}
	if len(score.Clauses) > 1 && search.Op != score.Op {
		// SQL MATCH defaults to AND. An additive BM25 over those same
		// terms has the same value on every row surviving that filter.
		// The inverse rewrite would lose rows matching only one term.
		if search.Op != ir.BM25And || score.Op != ir.BM25Or {
			return n, false
		}
		required := *score
		required.Op = ir.BM25And
		if comp != nil {
			a := comp.Assigns[0]
			if a.Expr != score {
				return n, false
			}
			comp = &ir.Compute{Input: comp.Input, Assigns: []ir.Assign{{Name: a.Name, Expr: &required}}}
		}
		if top.Keys[0].Expr == score {
			k := top.Keys[0]
			k.Expr = &required
			cp := *top
			cp.Keys = []ir.SortKey{k}
			top = &cp
		}
		score = &required
	}
	positive := &ir.Binary{Op: ir.OpGt, L: score, R: ir.FloatLit(0), T: ir.Bool}
	var out ir.Node = &ir.Filter{Input: f.Input, Cond: ir.And(append(other, positive)...)}
	if comp != nil {
		out = comp.WithInputs([]ir.Node{out})
	}
	return top.WithInputs([]ir.Node{out}), true
}
