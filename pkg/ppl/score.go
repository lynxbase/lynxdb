package ppl

import (
	"math"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl/ast"
)

// An explicit assignment shadows the virtual column, just like other eval
// bindings. The first unbound reference materializes it once for the pipe.
func (c *compiler) resolveRef(f *ast.Field, name string, s ir.Schema) (*ir.FieldRef, error) {
	if name == "_score" && c.st != nil {
		if _, exists := s.Lookup(name); !exists {
			c.st.scoreRequested = true
			return &ir.FieldRef{Name: name, T: ir.Float}, nil
		}
	}
	return resolveName(f, name, s)
}

type scoreWeight struct {
	boost, tie float64
}

// recordWeights associates options with the search nodes belonging to this
// call, so two MATCH calls on one field can have different boosts.
func (p *pipe) recordWeights(n *ast.Call, e ir.Expr) error {
	w := scoreWeight{boost: 1, tie: 1}
	for _, a := range n.NamedArgs {
		if a.Name != "boost" && a.Name != "tie_breaker" {
			continue
		}
		raw, _ := relevanceText(a.Value)
		v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if a.Name == "boost" {
			if err != nil || !(v > 0 && v <= math.MaxFloat32) {
				return semanticErr(a.Value, "boost must be positive")
			}
			w.boost = v
		} else {
			if err != nil || !(v >= 0 && v <= 1) {
				return semanticErr(a.Value, "tie_breaker must be in [0, 1]")
			}
			w.tie = v
		}
	}
	var fields map[string]float64
	if list, ok := firstArg(n).(*ast.Call); ok && list.Name == "array" {
		for _, a := range list.Args {
			text, _ := relevanceText(a)
			if field, raw, ok := strings.Cut(text, "^"); ok {
				v, err := strconv.ParseFloat(raw, 64)
				if err != nil || !(v > 0 && v <= math.MaxFloat32) {
					return semanticErr(a, "field boost must be positive")
				}
				if fields == nil {
					fields = make(map[string]float64)
				}
				fields[canonicalField(strings.TrimSpace(field))] = v
			}
		}
	}
	if w.boost == 1 && w.tie == 1 && fields == nil {
		return nil
	}
	p.applyWeight(e, w, fields)
	for _, extra := range p.optional[e] {
		p.applyWeight(extra, w, fields)
	}
	return nil
}

func (p *pipe) applyWeight(e ir.Expr, w scoreWeight, fields map[string]float64) {
	if p.weights == nil {
		p.weights = make(map[*ir.Search]scoreWeight)
	}
	ir.WalkExpr(e, func(x ir.Expr) bool {
		if s, ok := x.(*ir.Search); ok {
			weight := w
			if v, ok := fields[s.Field]; ok {
				weight.boost *= v
			}
			if prior, ok := p.weights[s]; ok {
				weight.boost *= prior.boost
			}
			p.weights[s] = weight
		}
		return true
	})
}

// addScore runs only after a command reads _score. Include the command's
// own predicate so WHERE MATCH(...) AND _score > n can use the same search.
func (p *pipe) addScore(cmd ast.Command, input ir.Node) error {
	var pred ir.Expr
	for node := p.node; ; {
		if f, ok := node.(*ir.Filter); ok {
			pred = ir.And(f.Cond, pred)
		}
		ins := node.Inputs()
		if len(ins) != 1 {
			break
		}
		node = ins[0]
	}
	score, _ := ir.ScoreSearch(pred)
	if len(p.optional) > 0 {
		ir.WalkExpr(pred, func(e ir.Expr) bool {
			for _, arg := range p.optional[e] {
				extra, _ := ir.ScoreSearch(arg)
				if score.Op == ir.BM25And || len(score.Clauses) == 1 {
					for i, c := range score.Clauses {
						score.Clauses[i].Must = !c.MustNot
					}
				}
				score.Op = ir.BM25Or
				score.Clauses = append(score.Clauses, extra.Clauses...)
			}
			return true
		})
	}
	if len(score.Clauses) == 0 {
		return semanticErr(cmd, "_score requires a search predicate")
	}
	for i, c := range score.Clauses {
		if w, ok := p.weights[c.Search]; ok {
			score.Clauses[i].Boost = w.boost
			score.TieBreaker = w.tie
		}
	}
	compute := &ir.Compute{Input: input, Assigns: []ir.Assign{{Name: "_score", Expr: score}}}
	p.node = ir.Transform(p.node, func(n ir.Node) ir.Node {
		if n == input {
			return compute
		}
		return n
	})
	return nil
}
