package wordexp

import (
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// verdict is what a node selects in a block, as in package exec.
type verdict uint8

const (
	some verdict = iota
	none
	all
)

// node is a query node compiled for the scan of today: a leaf holds its
// LynxDB pattern.
type node struct {
	q    *Q
	pat  tokenfilter.Pattern
	args []*node
}

func compileToday(q *Q) *node {
	n := &node{q: q}
	switch q.Op {
	case OpTerm, OpPrefix, OpSubstr, OpRegex:
		n.pat = q.Pattern()
	case OpPhrase, OpFuzzy, OpAtLeast:
		panic("today has no " + q.String())
	}
	for _, a := range q.Args {
		n.args = append(n.args, compileToday(a))
	}

	return n
}

// conjunctTokens returns the token sets that a block must hold for the
// filter to select a row of it, as pushdown in package exec derives them
// from the conjuncts of the filter.
func conjunctTokens(q *Q) [][]uint64 {
	var sets [][]uint64
	add := func(c *Q) {
		switch c.Op {
		case OpTerm, OpPrefix, OpSubstr, OpRegex:
			if h := c.Pattern().Tokens(nil); len(h) > 0 {
				sets = append(sets, h)
			}
		}
	}
	if q.Op == OpAnd {
		for _, a := range q.Args {
			add(a)
		}
	} else {
		add(q)
	}

	return sets
}

// Plan0 is a query compiled for the scan of today.
type Plan0 struct {
	root *node
	sets [][]uint64
}

// CompileToday compiles the filter LynxDB runs today.
func CompileToday(q *Q) *Plan0 { return &Plan0{root: compileToday(q), sets: conjunctTokens(q)} }

// mayHold reports whether the token filters of the block admit the filter.
func (p *Plan0) mayHold(b *Block) bool {
	for _, set := range p.sets {
		may, err := b.Part.MayContainTokensIn(b.Index, b.PathID, vec.KindString, set)
		if err != nil {
			panic(err)
		}
		if !may {
			return false
		}
	}

	return true
}

type selection struct {
	listed bool
	list   []uint32
	mask   []uint8
}

// worker0 holds what one goroutine of the scan of today reuses.
type worker0 struct {
	b     part.Block
	col   vec.Column
	rows  int
	sels  []selection
	table []uint8
	idx   []uint32
}

func sized[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}

	return s[:n]
}

func (w *worker0) mask(depth int) []uint8 {
	s := &w.sels[depth]
	s.mask = sized(s.mask, w.rows)
	s.listed = false

	return s.mask
}

func (w *worker0) toMask(s *selection) {
	if !s.listed {
		return
	}
	s.mask = sized(s.mask, w.rows)
	vec.MaskFromIndexes(s.mask, s.list)
	s.listed = false
}

// decode opens the block and decodes its Body, as the executor does.
func (w *worker0) decode(b *Block) *vec.Column {
	if err := b.Part.OpenBlock(b.Index, &w.b); err != nil {
		panic(err)
	}
	ref, _ := w.b.Column(b.PathID, vec.KindString)
	if err := w.b.Decode(ref, &w.col); err != nil {
		panic(err)
	}
	w.rows = b.Rows

	return &w.col
}

// Count0 counts the rows of the block that the filter selects, the way the
// executor does today: one pass of a pattern over the block's values for
// every leaf, then selections combined.
func (w *worker0) count(p *Plan0, b *Block) int {
	c := w.decode(b)
	for len(w.sels) < 32 {
		w.sels = append(w.sels, selection{})
	}
	switch w.eval(p.root, 0, c) {
	case none:
		return 0
	case all:
		return b.Rows
	}
	if s := &w.sels[0]; s.listed {
		return len(s.list)
	}

	return vec.MaskCount(w.sels[0].mask)
}

func (w *worker0) eval(n *node, depth int, c *vec.Column) verdict {
	switch n.q.Op {
	case OpAnd:
		acc, next := &w.sels[depth], &w.sels[depth+1]
		have := false
		for _, a := range n.args {
			v := w.eval(a, depth+1, c)
			switch {
			case v == none:
				return none
			case v == all:
				continue
			case !have:
				*acc, *next = *next, *acc
				have = true
			default:
				intersect(acc, next)
			}
			if empty(acc) {
				return none
			}
		}
		if !have {
			return all
		}

		return some
	case OpOr:
		acc, next := &w.sels[depth], &w.sels[depth+1]
		have := false
		for _, a := range n.args {
			v := w.eval(a, depth+1, c)
			switch {
			case v == all:
				return all
			case v == none:
				continue
			case !have:
				*acc, *next = *next, *acc
				have = true
			default:
				w.toMask(acc)
				w.toMask(next)
				vec.MaskOr(acc.mask, acc.mask, next.mask)
			}
		}
		if !have {
			return none
		}

		return some
	case OpNot:
		v := w.eval(n.args[0], depth, c)
		switch v {
		case none:
			return all
		case all:
			return none
		}
		s := &w.sels[depth]
		w.toMask(s)
		vec.MaskNot(s.mask, s.mask)

		return some
	}

	return w.evalStr(n, depth, c)
}

func (w *worker0) evalStr(n *node, depth int, c *vec.Column) verdict {
	if c.Layout == vec.Dict && c.DictLen() <= w.rows {
		d := c.DictLen()
		w.table = sized(w.table, max(d, 256))
		clear(w.table)
		w.idx = n.pat.AppendMatches(w.idx[:0], c.Offsets[:d+1], c.Data)
		for _, code := range w.idx {
			w.table[code] = 0xFF
		}
		switch len(w.idx) {
		case 0:
			return none
		case d:
			return all
		}
		m := w.mask(depth)
		if len(c.Codes8) != 0 {
			vec.MaskLookup8(m, c.Codes8, w.table)
		} else {
			vec.MaskLookup16(m, c.Codes16, w.table)
		}

		return some
	}
	s := &w.sels[depth]
	s.list = n.pat.AppendMatches(s.list[:0], c.Offsets[:c.Rows+1], c.Data)
	if len(s.list) == 0 {
		return none
	}
	s.listed = true

	return some
}

func intersect(acc, other *selection) {
	switch {
	case !acc.listed && !other.listed:
		vec.MaskAnd(acc.mask, acc.mask, other.mask)
	case acc.listed && !other.listed:
		acc.list = vec.IndexesAndMask(acc.list, other.mask)
	case !acc.listed:
		other.list = vec.IndexesAndMask(other.list, acc.mask)
		*acc, *other = *other, *acc
	default:
		n, j := 0, 0
		for _, r := range acc.list {
			for j < len(other.list) && other.list[j] < r {
				j++
			}
			if j < len(other.list) && other.list[j] == r {
				acc.list[n] = r
				n++
			}
		}
		acc.list = acc.list[:n]
	}
}

func empty(s *selection) bool {
	if s.listed {
		return len(s.list) == 0
	}

	return vec.MaskCount(s.mask) == 0
}
