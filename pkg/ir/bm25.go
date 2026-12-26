package ir

import (
	"fmt"
	"strings"
)

// BM25Op determines which positive clauses must match for a nonzero score.
type BM25Op uint8

const (
	BM25Or BM25Op = iota + 1
	BM25And
)

// BM25Clause is a weighted search. Prohibited clauses only exclude rows.
type BM25Clause struct {
	Search        *Search
	Boost         float64
	Must, MustNot bool
}

// BM25 scores a row against a fixed corpus. TieBreaker is the fraction of
// the scores of fields other than the best field to include in the sum.
type BM25 struct {
	Clauses           []BM25Clause
	Op                BM25Op
	MinShouldMatch    int
	K1, B, TieBreaker float64
}

func (*BM25) Type() Type { return Float }
func (*BM25) isExpr()    {}
func (b *BM25) String() string {
	var s strings.Builder
	op := "OR"
	if b.Op == BM25And {
		op = "AND"
	}
	fmt.Fprintf(&s, "BM25(%s, k1=%g, b=%g, tie_breaker=%g, minimum_should_match=%d", op, b.K1, b.B, b.TieBreaker, b.MinShouldMatch)
	for _, c := range b.Clauses {
		s.WriteString(", ")
		if c.MustNot {
			s.WriteByte('-')
		} else if c.Must {
			s.WriteByte('+')
		}
		fmt.Fprintf(&s, "%s^%g", c.Search, c.Boost)
	}
	s.WriteByte(')')
	return s.String()
}

// NewBM25 constructs an additive score over the supplied search clauses.
func NewBM25() *BM25 {
	return &BM25{Op: BM25Or, K1: 1.2, B: 0.75, TieBreaker: 1}
}

// ScoreSearch extracts scoring terms from a search predicate. The boolean
// result reports whether a positive score exactly implements the filter.
// Mixed boolean trees still need their original filter. Flattening their
// positive terms as optional prevents rejecting a matching branch.
func ScoreSearch(predicate Expr) (*BM25, bool) {
	b := NewBM25()
	exact := true
	var collect func(Expr, bool)
	var and, or bool
	collect = func(e Expr, neg bool) {
		switch x := e.(type) {
		case *Search:
			// Whole-event boolean search may also match non-text fields.
			if x.Field == "" {
				exact = false
			}
			b.Clauses = append(b.Clauses, BM25Clause{Search: x, Boost: 1, MustNot: neg})
		case *Unary:
			if x.Op == OpNot {
				// SQL NOT NULL is NULL, unlike an absent prohibited word.
				exact = false
				collect(x.X, !neg)
				return
			}
			exact = false
		case *Binary:
			switch x.Op {
			case OpAnd:
				and = true
			case OpOr:
				or = true
			default:
				exact = false
				return
			}
			collect(x.L, neg)
			collect(x.R, neg)
		case *Call:
			if x.Func != nil && len(x.Args) > 1 {
				switch x.Func.Name {
				case "coalesce":
					if l, ok := x.Args[1].(*Literal); ok && l.V == false && len(x.Args) == 2 {
						collect(x.Args[0], neg)
						return
					}
				case "at_least":
					if l, ok := x.Args[0].(*Literal); ok {
						if k, ok := l.V.(int64); ok && k > 0 && k < int64(len(x.Args)) {
							if b.MinShouldMatch != 0 {
								exact = false
							}
							b.MinShouldMatch = int(k)
							for _, arg := range x.Args[1:] {
								collect(arg, neg)
							}
							return
						}
					}
				}
			}
			exact = false
		default:
			exact = false
		}
	}
	collect(predicate, false)
	if and && !or {
		b.Op = BM25And
	}
	if and && or {
		// Expanded disjunctions of conjunctions (k-of-n) can mention a
		// word in every branch. Score a matching search once.
		seen := make(map[Search]bool, len(b.Clauses))
		unique := b.Clauses[:0]
		for _, c := range b.Clauses {
			if !c.MustNot && !seen[*c.Search] {
				seen[*c.Search] = true
				unique = append(unique, c)
			}
		}
		b.Clauses = unique
	}
	if and && or || b.MinShouldMatch != 0 && (and || or || !exact) {
		exact = false
		b.MinShouldMatch = 0
		b.Op = BM25Or
	}
	return b, exact && len(b.Clauses) != 0
}
