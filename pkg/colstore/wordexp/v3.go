package wordexp

import (
	"encoding/binary"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// tri is a decision on a template: no row of it matches, every row does,
// or its rows need their text, since a # hides what decides.
type tri uint8

const (
	triF tri = iota
	triT
	triM
)

func triAnd(a, b tri) tri {
	switch {
	case a == triF || b == triF:
		return triF
	case a == triT && b == triT:
		return triT
	}

	return triM
}

func triOr(a, b tri) tri {
	switch {
	case a == triT || b == triT:
		return triT
	case a == triF && b == triF:
		return triF
	}

	return triM
}

func triNot(a tri) tri {
	switch a {
	case triT:
		return triF
	case triF:
		return triT
	}

	return triM
}

// templateTokens splits a template into its tokens; a hidden mark is one.
func templateTokens(dst [][]byte, t []byte) [][]byte { return splitRuns(dst, t, true) }

// textTokens splits text into its tokens.
func textTokens(dst [][]byte, t []byte) [][]byte { return splitRuns(dst, t, false) }

func splitRuns(dst [][]byte, t []byte, marks bool) [][]byte {
	start := -1
	for i := 0; i < len(t); {
		r, n := rune(t[i]), 1
		if r >= 0x80 {
			r, n = utf8.DecodeRune(t[i:])
		}
		tok := isToken(r) || marks && r == hidden
		switch {
		case tok && start < 0:
			start = i
		case !tok && start >= 0:
			dst = append(dst, t[start:i])
			start = -1
		}
		i += n
	}
	if start >= 0 {
		dst = append(dst, t[start:])
	}

	return dst
}

func hasDigit(w string) bool { return strings.ContainsAny(w, "0123456789") }

// levenshtein returns the edit distance of a and b, or k+1 when it is
// above k.
func levenshtein(a, b []byte, k int) int {
	if d := len(a) - len(b); d > k || -d > k {
		return k + 1
	}
	prev := make([]int, len(b)+1)
	cur := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		best := cur[0]
		for j := 1; j <= len(b); j++ {
			c := prev[j-1]
			if a[i-1] != b[j-1] {
				c++
			}
			c = min(c, prev[j]+1, cur[j-1]+1)
			cur[j] = c
			best = min(best, c)
		}
		if best > k {
			return k + 1
		}
		prev, cur = cur, prev
	}

	return prev[len(b)]
}

// Plan3 is a query over the template column.
type Plan3 struct {
	q    *Q
	t    *Templates
	sets [][]uint64
	pats map[*Q]tokenfilter.Pattern
	ph   map[*Q]*Plan1
	once []sync.Once
	dec  [][]tri
	// hidden[i][q] says whether a token with a digit of part i may match
	// leaf q, which its letter runs decide for patterns of enough letters.
	hidden []map[*Q]bool
}

// CompileTemplates compiles q for the template column of t.
func CompileTemplates(q *Q, t *Templates) *Plan3 {
	p := &Plan3{q: q, t: t, pats: map[*Q]tokenfilter.Pattern{}, ph: map[*Q]*Plan1{},
		once: make([]sync.Once, len(t.Dicts)), dec: make([][]tri, len(t.Dicts)), hidden: make([]map[*Q]bool, len(t.Dicts))}
	var walk func(q *Q)
	walk = func(q *Q) {
		switch q.Op {
		case OpTerm, OpPrefix, OpSubstr, OpRegex:
			p.pats[q] = q.Pattern()
		case OpPhrase:
			p.ph[q], _ = CompileOnePass(q)
		}
		for _, a := range q.Args {
			walk(a)
		}
	}
	walk(q)
	p.sets = conjunctTokens1(q)

	return p
}

// mayHide reports whether a token with a digit, of which the part has the
// letter runs runs, may match the leaf q.
func mayHide(q *Q, runs []string) bool {
	any := func(f func(r string) bool) bool {
		for _, r := range runs {
			if f(r) {
				return true
			}
		}

		return false
	}
	core := strings.ToLower(q.Core)
	switch q.Op {
	case OpPrefix:
		if len(q.Word) < minRun {
			return true
		}

		return any(func(r string) bool { return strings.HasPrefix(r, "^"+strings.ToLower(q.Word)) })
	case OpSubstr:
		core = strings.ToLower(q.Word)
	case OpFuzzy:
		// One edit that is a digit leaves the other letters of the word in
		// two runs; the longer holds half of them at least.
		w := strings.ToLower(q.Word)
		piece := (len(w) - q.K + q.K) / (q.K + 1)
		if piece < minRun {
			return true
		}

		return any(func(r string) bool { return len(r) >= piece && strings.Contains(w, r) || strings.Contains(r, w) })
	}
	if len(core) < minRun {
		return true
	}

	return any(func(r string) bool { return strings.Contains(r, core) })
}

// leaf decides a leaf on the tokens of a template.
func (p *Plan3) leaf(q *Q, tmpl []byte, toks [][]byte, part int) tri {
	hash := false
	for _, t := range toks {
		if len(t) == 1 && t[0] == hidden {
			hash = true

			break
		}
	}
	maybe := triF
	if hash {
		maybe = triM
	}
	switch q.Op {
	case OpTerm:
		if hasDigit(q.Word) {
			return maybe
		}
	}
	if q.Op != OpTerm && q.Op != OpPhrase && maybe == triM && !p.hidden[part][q] {
		maybe = triF
	}
	switch q.Op {
	case OpTerm:
		w := strings.ToLower(q.Word)
		for _, t := range toks {
			if string(t) == w {
				return triT
			}
		}

		return triF
	case OpPhrase:
		best := triF
		for i := 0; i+len(q.Words) <= len(toks); i++ {
			d := triT
			for j, w := range q.Words {
				t := toks[i+j]
				switch {
				case hasDigit(w) && len(t) == 1 && t[0] == hidden:
					d = triAnd(d, triM)
				case string(t) == strings.ToLower(w):
				default:
					d = triF
				}
				if d == triF {
					break
				}
			}
			best = triOr(best, d)
			if best == triT {
				return triT
			}
		}

		return best
	case OpFuzzy:
		w := []byte(strings.ToLower(q.Word))
		for _, t := range toks {
			if levenshtein(t, w, q.K) <= q.K {
				return triT
			}
		}

		return maybe
	}
	// A pattern: what it finds in the template is in the row, since a #
	// stands for a whole token between separators; what it does not find
	// may hide behind a #.
	if p.pats[q].Match(tmpl) {
		return triT
	}

	return maybe
}

func (p *Plan3) decide(q *Q, tmpl []byte, toks [][]byte, part int) tri {
	switch q.Op {
	case OpAnd:
		d := triT
		for _, a := range q.Args {
			if d = triAnd(d, p.decide(a, tmpl, toks, part)); d == triF {
				return triF
			}
		}

		return d
	case OpOr:
		d := triF
		for _, a := range q.Args {
			if d = triOr(d, p.decide(a, tmpl, toks, part)); d == triT {
				return triT
			}
		}

		return d
	case OpNot:
		return triNot(p.decide(q.Args[0], tmpl, toks, part))
	case OpAtLeast:
		yes, maybe := 0, 0
		for _, a := range q.Args {
			switch p.decide(a, tmpl, toks, part) {
			case triT:
				yes++
			case triM:
				maybe++
			}
		}
		switch {
		case yes >= q.K:
			return triT
		case yes+maybe >= q.K:
			return triM
		}

		return triF
	}

	return p.leaf(q, tmpl, toks, part)
}

// decisions returns the decision on every template of part i.
func (p *Plan3) decisions(i int) []tri {
	p.once[i].Do(func() {
		p.hidden[i] = map[*Q]bool{}
		var walk func(q *Q)
		walk = func(q *Q) {
			p.hidden[i][q] = mayHide(q, p.t.Runs[i])
			for _, a := range q.Args {
				walk(a)
			}
		}
		walk(p.q)
		d := &p.t.Dicts[i]
		out := make([]tri, d.Len())
		for c := range out {
			out[c] = p.decide(p.q, d.At(c), d.Tokens[c], i)
		}
		p.dec[i] = out
	})

	return p.dec[i]
}

// holdsText decides q on the text of one value.
func (p *Plan3) holdsText(q *Q, text []byte, hashes *[]uint64) bool {
	switch q.Op {
	case OpAnd:
		for _, a := range q.Args {
			if !p.holdsText(a, text, hashes) {
				return false
			}
		}

		return true
	case OpOr:
		for _, a := range q.Args {
			if p.holdsText(a, text, hashes) {
				return true
			}
		}

		return false
	case OpNot:
		return !p.holdsText(q.Args[0], text, hashes)
	case OpAtLeast:
		n := 0
		for _, a := range q.Args {
			if p.holdsText(a, text, hashes) {
				n++
			}
		}

		return n >= q.K
	case OpPhrase:
		p1 := p.ph[q]
		*hashes = tokenfilter.AppendHashes((*hashes)[:0], text)

		return p1.decide(p1.match(*hashes))
	case OpFuzzy:
		w := []byte(strings.ToLower(q.Word))
		for _, t := range textTokens(nil, appendLowerASCII(nil, text)) {
			if levenshtein(t, w, q.K) <= q.K {
				return true
			}
		}

		return false
	}

	return p.pats[q].Match(text)
}

func appendLowerASCII(dst, text []byte) []byte {
	for _, c := range text {
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}

	return dst
}

// Counter returns the counter of one goroutine of the template scan: the
// filters rule blocks out, the histogram counts the rows of templates
// that decide, and the text of the rows of the others is checked.
func (p *Plan3) Counter(slot int) Counter {
	tw := p.t.ws.get(slot, func() *templateWorker { return &templateWorker{} })
	b, col := &tw.b, &tw.col
	codes, hashes := tw.codes, tw.hashes
	defer func() { tw.codes, tw.hashes = codes, hashes }()
	partOf := map[*part.Part]int{}
	for i, pp := range p.t.Parts {
		partOf[pp] = i
	}
	plan0 := &Plan0{sets: p.sets}

	return func(blk *Block) int {
		if !plan0.mayHold(blk) {
			return 0
		}
		dec := p.decisions(partOf[blk.Part])
		hist := decompress(nil, p.t.Hist[blk.Seq])
		total, maybe := 0, false
		code := -1
		for len(hist) > 0 {
			gap, k := binary.Uvarint(hist)
			hist = hist[k:]
			rows, k := binary.Uvarint(hist)
			hist = hist[k:]
			code += int(gap) + 1
			switch dec[code] {
			case triT:
				total += int(rows)
			case triM:
				maybe = true
			}
		}
		if !maybe {
			return total
		}
		codes = decompress(codes[:0], p.t.Frames[blk.Seq])
		if err := blk.Part.OpenBlock(blk.Index, b); err != nil {
			panic(err)
		}
		ref, _ := b.Column(blk.PathID, vec.KindString)
		if err := b.Decode(ref, col); err != nil {
			panic(err)
		}
		n := len(codes) / 4
		var vr []int
		if col.Layout == vec.Dict {
			vr = make([]int, n)
			for r := 0; r < col.Rows; r++ {
				vr[col.Code(r)]++
			}
		}
		for v := 0; v < n; v++ {
			if dec[binary.LittleEndian.Uint32(codes[4*v:])] != triM {
				continue
			}
			if p.holdsText(p.q, col.Data[col.Offsets[v]:col.Offsets[v+1]], &hashes) {
				if vr != nil {
					total += vr[v]
				} else {
					total++
				}
			}
		}

		return total
	}
}

// MaybeRows returns the rows whose templates leave q undecided.
func (p *Plan3) MaybeRows(s *Store) int {
	partOf := map[*part.Part]int{}
	for i, pp := range p.t.Parts {
		partOf[pp] = i
	}
	n := 0
	for _, blk := range s.Blocks {
		dec := p.decisions(partOf[blk.Part])
		vr := valueRows(blk)
		for v, c := range p.t.Codes[blk.Seq] {
			if dec[c] == triM {
				n += vr[v]
			}
		}
	}

	return n
}
