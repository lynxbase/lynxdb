package wordexp

import (
	"slices"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Selective is the scan of today with the arguments of an AND taken rarest
// first: the first is searched in the whole block, every other only in the
// values still selected, one value at a time. Rarity comes from known word
// counts, standing in for statistics that a part could keep.
type Selective struct {
	root   *node
	sets   [][]uint64
	Steady []int
	ws     slots[selWorker]
}

type selWorker struct {
	w0    worker0
	vals  []uint32
	table []uint8
}

// CompileSelective orders the arguments of every AND of q by the rows of
// their words in counts, negations and regular expressions last.
func CompileSelective(q *Q, counts map[string]int) *Selective {
	root := compileToday(q)
	var order func(n *node)
	order = func(n *node) {
		for _, a := range n.args {
			order(a)
		}
		if n.q.Op != OpAnd {
			return
		}
		rank := func(n *node) int {
			switch n.q.Op {
			case OpTerm:
				if c, ok := counts[n.q.Word]; ok {
					return c
				}
			case OpNot, OpRegex:
				return 1 << 40
			}

			return 1 << 30
		}
		slices.SortStableFunc(n.args, func(a, b *node) int { return rank(a) - rank(b) })
	}
	order(root)

	return &Selective{root: root, sets: conjunctTokens(q)}
}

// holdsValue decides the node on one value.
func holdsValue(n *node, v []byte) bool {
	switch n.q.Op {
	case OpAnd:
		for _, a := range n.args {
			if !holdsValue(a, v) {
				return false
			}
		}

		return true
	case OpOr:
		for _, a := range n.args {
			if holdsValue(a, v) {
				return true
			}
		}

		return false
	case OpNot:
		return !holdsValue(n.args[0], v)
	}

	return n.pat.Match(v)
}

// Counter returns the counter of one goroutine.
func (sv *Selective) Counter(slot int) Counter {
	sw := sv.ws.get(slot, func() *selWorker { return &selWorker{} })
	w := &sw.w0
	plan := &Plan0{root: sv.root, sets: sv.sets}
	probe := sv.Steady == nil
	vals, table := sw.vals, sw.table
	defer func() { sw.vals, sw.table = vals, table }()

	return func(b *Block) int {
		if probe && !plan.mayHold(b) {
			return 0
		}
		c := w.decode(b)
		for len(w.sels) < 32 {
			w.sels = append(w.sels, selection{})
		}
		n := sv.root
		if n.q.Op != OpAnd {
			switch w.eval(n, 0, c) {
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
		dict := c.Layout == vec.Dict
		count := c.Rows
		if dict {
			count = c.DictLen()
		}
		// The first argument over every value, as a list of values.
		vals = vals[:0]
		first := n.args[0]
		if first.q.Op == OpTerm || first.q.Op == OpPrefix || first.q.Op == OpSubstr || first.q.Op == OpRegex {
			vals = first.pat.AppendMatches(vals, c.Offsets[:count+1], c.Data)
		} else {
			for v := 0; v < count; v++ {
				if holdsValue(first, c.Data[c.Offsets[v]:c.Offsets[v+1]]) {
					vals = append(vals, uint32(v))
				}
			}
		}
		for _, a := range n.args[1:] {
			out := vals[:0]
			for _, v := range vals {
				if holdsValue(a, c.Data[c.Offsets[v]:c.Offsets[v+1]]) {
					out = append(out, v)
				}
			}
			vals = out
			if len(vals) == 0 {
				return 0
			}
		}
		if !dict {
			return len(vals)
		}
		table = sized(table, count)
		clear(table)
		for _, v := range vals {
			table[v] = 1
		}
		total := 0
		if len(c.Codes8) != 0 {
			for _, code := range c.Codes8 {
				total += int(table[code])
			}
		} else {
			for _, code := range c.Codes16 {
				total += int(table[code])
			}
		}

		return total
	}
}
