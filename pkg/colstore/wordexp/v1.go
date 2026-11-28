package wordexp

import "github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"

// Plan1 is a filter of terms, phrases and their combinations compiled for
// one tokenizing pass: every value is split into token hashes once, each
// hash looked up among the query's terms, and the filter decided from the
// bits of the terms found.
type Plan1 struct {
	hashes []uint64
	// seen has a bit for the top twelve bits of every term hash, so that most
	// tokens of a value are passed over after one test.
	seen    [64]uint64
	phrases []phrase1
	root    *expr1
	// truth decides the filter for every combination of bits when there
	// are few enough of them.
	truth []bool
	sets  [][]uint64
}

// phrase1 is a phrase whose words have the term bits seq; bit is set when
// they occur one after another.
type phrase1 struct {
	seq  []int
	need uint64
	bit  int
	// fail is the failure function of seq for a KMP walk over the tokens.
	fail []int
}

type expr1 struct {
	op   Op
	bit  int
	k    int
	args []*expr1
}

// CompileOnePass compiles q for one tokenizing pass, or reports that it
// holds a node the pass cannot decide, such as a prefix.
func CompileOnePass(q *Q) (*Plan1, bool) {
	p := &Plan1{}
	root, ok := p.compile(q)
	n := len(p.hashes) + len(p.phrases)
	if !ok || n > 64 {
		return nil, false
	}
	p.fix(root)
	p.root = root
	if n <= 16 {
		p.truth = make([]bool, 1<<n)
		for m := range p.truth {
			p.truth[m] = root.eval(uint64(m))
		}
	}
	p.sets = conjunctTokens1(q)

	return p, true
}

func (p *Plan1) term(word string) int {
	h := tokenfilter.AppendHashes(nil, []byte(word))
	if len(h) != 1 {
		panic("a term is one token: " + word)
	}
	for i, x := range p.hashes {
		if x == h[0] {
			return i
		}
	}
	p.hashes = append(p.hashes, h[0])
	p.seen[h[0]>>58] |= 1 << (h[0] >> 52 & 63)

	return len(p.hashes) - 1
}

func (p *Plan1) compile(q *Q) (*expr1, bool) {
	switch q.Op {
	case OpTerm:
		return &expr1{op: OpTerm, bit: p.term(q.Word)}, true
	case OpPhrase:
		ph := phrase1{}
		for _, w := range q.Words {
			b := p.term(w)
			ph.seq = append(ph.seq, b)
			ph.need |= 1 << b
		}
		ph.fail = kmpFail(ph.seq)
		// The phrase's own bit goes past the term bits, which are known only
		// once the whole query is compiled; fix places it.
		ph.bit = -1 - len(p.phrases)
		p.phrases = append(p.phrases, ph)

		return &expr1{op: OpPhrase, bit: ph.bit}, true
	case OpAnd, OpOr, OpNot, OpAtLeast:
		e := &expr1{op: q.Op, k: q.K}
		for _, a := range q.Args {
			x, ok := p.compile(a)
			if !ok {
				return nil, false
			}
			e.args = append(e.args, x)
		}

		return e, true
	}

	return nil, false
}

func kmpFail(seq []int) []int {
	fail := make([]int, len(seq)+1)
	fail[0] = -1
	for i := 1; i <= len(seq); i++ {
		k := fail[i-1]
		for k >= 0 && seq[k] != seq[i-1] {
			k = fail[k]
		}
		fail[i] = k + 1
	}

	return fail
}

// phraseBit maps the placeholder bit of a phrase to its place past the terms.
func (p *Plan1) phraseBit(b int) int {
	if b >= 0 {
		return b
	}

	return len(p.hashes) + (-1 - b)
}

func (e *expr1) eval(m uint64) bool {
	switch e.op {
	case OpTerm, OpPhrase:
		return m>>uint(e.bit)&1 != 0
	case OpAnd:
		for _, a := range e.args {
			if !a.eval(m) {
				return false
			}
		}

		return true
	case OpOr:
		for _, a := range e.args {
			if a.eval(m) {
				return true
			}
		}

		return false
	case OpNot:
		return !e.args[0].eval(m)
	}
	n := 0
	for _, a := range e.args {
		if a.eval(m) {
			n++
		}
	}

	return n >= e.k
}

// fix places the phrase bits past the term bits once every term is known.
func (p *Plan1) fix(e *expr1) {
	if e.op == OpPhrase {
		e.bit = p.phraseBit(e.bit)
	}
	for _, a := range e.args {
		p.fix(a)
	}
}

// conjunctTokens1 is conjunctTokens for the nodes of the pass: a phrase
// needs its words like a term does.
func conjunctTokens1(q *Q) [][]uint64 {
	var sets [][]uint64
	add := func(c *Q) {
		switch c.Op {
		case OpTerm:
			sets = append(sets, tokenfilter.AppendHashes(nil, []byte(c.Word)))
		case OpPhrase:
			var h []uint64
			for _, w := range c.Words {
				h = tokenfilter.AppendHashes(h, []byte(w))
			}
			sets = append(sets, h)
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

// worker1 holds what one goroutine of the one-pass scan reuses.
type worker1 struct {
	w0     worker0
	hashes []uint64
	table  []uint8
}

// match returns the term and phrase bits of one value.
func (p *Plan1) match(hashes []uint64) uint64 {
	var m uint64
	for _, h := range hashes {
		if p.seen[h>>58]>>(h>>52&63)&1 == 0 {
			continue
		}
		for i, x := range p.hashes {
			if x == h {
				m |= 1 << uint(i)

				break
			}
		}
	}
	if m == 0 {
		return 0
	}
	for i := range p.phrases {
		ph := &p.phrases[i]
		if m&ph.need == ph.need && ph.in(p, hashes) {
			m |= 1 << uint(len(p.hashes)+i)
		}
	}

	return m
}

// in reports whether the words of the phrase occur one after another.
func (ph *phrase1) in(p *Plan1, hashes []uint64) bool {
	k := 0
	for _, h := range hashes {
		for k >= 0 && p.hashes[ph.seq[k]] != h {
			k = ph.fail[k]
		}
		k++
		if k == len(ph.seq) {
			return true
		}
	}

	return false
}

func (p *Plan1) decide(m uint64) bool {
	if p.truth != nil && m < uint64(len(p.truth)) {
		return p.truth[m]
	}

	return p.root.eval(m)
}

// count counts the selected rows of the block with one pass over the
// decoded values; values are the rows of a flat block and the entries of
// a dictionary block.
func (w *worker1) count(p *Plan1, b *Block) int {
	c := w.w0.decode(b)
	n := c.Rows
	dict := len(c.Codes8) != 0 || len(c.Codes16) != 0
	if dict {
		n = c.DictLen()
		w.table = sized(w.table, n)
	}
	empty := p.decide(0)
	total := 0
	for i := 0; i < n; i++ {
		v := c.Data[c.Offsets[i]:c.Offsets[i+1]]
		w.hashes = tokenfilter.AppendHashes(w.hashes[:0], v)
		ok := empty
		if m := p.match(w.hashes); m != 0 {
			ok = p.decide(m)
		}
		if dict {
			w.table[i] = b2u(ok)
		} else if ok {
			total++
		}
	}
	if !dict {
		return total
	}
	if len(c.Codes8) != 0 {
		for _, code := range c.Codes8 {
			total += int(w.table[code])
		}
	} else {
		for _, code := range c.Codes16 {
			total += int(w.table[code])
		}
	}

	return total
}

func b2u(b bool) uint8 {
	if b {
		return 1
	}

	return 0
}

// OnePass is the one-pass scan in the two states of Today.
type OnePass struct {
	Plan   *Plan1
	Steady []int
	ws     slots[worker1]
}

// Counter returns the counter of one goroutine.
func (o *OnePass) Counter(slot int) Counter {
	w := o.ws.get(slot, func() *worker1 { return &worker1{} })
	probe := o.Steady == nil
	t := &Plan0{sets: o.Plan.sets}

	return func(b *Block) int {
		if probe && !t.mayHold(b) {
			return 0
		}

		return w.count(o.Plan, b)
	}
}

// Blocks returns the blocks the scan visits.
func (o *OnePass) Blocks(s *Store) []int {
	if o.Steady != nil {
		return o.Steady
	}

	return AllBlocks(s)
}
