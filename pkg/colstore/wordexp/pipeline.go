package wordexp

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Pipe is a store with postings for the frequent tokens of every block and,
// when PageValues is set, its Body cut into pages of that many values.
//
// A query term is, in a block, in class A when it has a list there, B when
// the block's token filter rules it out, and C otherwise: it is held by
// fewer than T rows, maybe none. The filter is decided from the lists in
// value space (the rows of a flat block, the entries of a dictionary
// block) as a lower and an upper bound; only the values between them have
// their text checked, all terms at once.
type Pipe struct {
	S          *Store
	Opts       IndexOpts
	Ix         []Index
	PageValues int
	Pages      []Pages
	// Filters holds the filters of the pages of each block when the
	// options ask for them.
	Filters [][]pageFilter
	// BuildNanos sums the time of building the indexes block by block, and
	// PageNanos that of cutting the pages.
	BuildNanos int64
	PageNanos  int64
	Stats      PipeStats
	ws         slots[pworker]
	scans      slots[scanWorker]
}

type scanWorker struct {
	w    pworker
	w0   worker0
	page vec.Column
	off  []uint32
	data []byte
}

// PipeStats counts what the scans of a pipe did, for the queries that ask.
type PipeStats struct {
	Blocks, Skipped, Exact, Checked, Values, Pages, Decoded atomic.Int64
	// Bytes is the stored bytes the scans read: directories, lists, pages
	// or Body chunks, codes and page filters.
	Bytes atomic.Int64
}

// IndexBytes returns the bytes of the indexes.
func (p *Pipe) IndexBytes() (dir, lists int) {
	for i := range p.Ix {
		dir += len(p.Ix[i].Dir)
		lists += len(p.Ix[i].Lists)
	}

	return dir, lists
}

// FilterBytes returns the bytes of the page filters.
func (p *Pipe) FilterBytes() int {
	n := 0
	for _, fs := range p.Filters {
		for _, f := range fs {
			n += len(f.data)
		}
	}

	return n
}

// PageBytes returns the bytes of the pages.
func (p *Pipe) PageBytes() int {
	n := 0
	for i := range p.Pages {
		n += p.Pages[i].Bytes()
	}

	return n
}

// BuildPipe builds the indexes, and the pages when pageValues is not zero,
// on workers goroutines.
func BuildPipe(s *Store, o IndexOpts, pageValues, workers int) *Pipe {
	p := &Pipe{S: s, Opts: o, PageValues: pageValues, Ix: make([]Index, len(s.Blocks))}
	if pageValues > 0 {
		p.Pages = make([]Pages, len(s.Blocks))
		if o.PageFilters {
			p.Filters = make([][]pageFilter, len(s.Blocks))
		}
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	var buildNanos, pageNanos atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var bd builder
			var scratch []byte
			for {
				i := int(next.Add(1) - 1)
				if i >= len(s.Blocks) {
					return
				}
				start := time.Now()
				p.Ix[i] = bd.build(s.Blocks[i], o)
				if p.Filters != nil {
					p.Filters[i] = bd.pageFilters(s.Blocks[i], o, pageValues)
				}
				buildNanos.Add(int64(time.Since(start)))
				if pageValues > 0 {
					start = time.Now()
					p.Pages[i], scratch = cutPages(s.Blocks[i], pageValues, scratch)
					pageNanos.Add(int64(time.Since(start)))
				}
			}
		}()
	}
	wg.Wait()
	p.BuildNanos, p.PageNanos = buildNanos.Load(), pageNanos.Load()

	return p
}

// Scanners of the text check.
const (
	// ScanHash tokenizes a value once and probes the query's term hashes.
	ScanHash = iota
	// ScanTeddy tries the query words at every position, Teddy style.
	ScanTeddy
	// ScanStarts tries the query words at token starts only.
	ScanStarts
)

type pnode struct {
	op      Op
	term    int
	words   []int
	bigrams []uint64
	k       int
	args    []*pnode
}

// PipePlan is a query compiled for a pipe.
type PipePlan struct {
	p1     *Plan1
	hashes []uint64
	root   *pnode
	// conj lists the terms that each conjunct of the filter needs.
	conj [][]int
	td   *teddy
	scan int
}

// Compile compiles q for the pipe, or reports a node it cannot decide.
func (p *Pipe) Compile(q *Q, scan int) (*PipePlan, bool) {
	p1, ok := CompileOnePass(q)
	if !ok {
		return nil, false
	}
	pp := &PipePlan{p1: p1, hashes: p1.hashes, scan: scan}
	index := func(w string) int {
		h := tokenfilter.AppendHashes(nil, []byte(w))[0]
		for i, x := range p1.hashes {
			if x == h {
				return i
			}
		}
		panic("no term " + w)
	}
	var compile func(q *Q) *pnode
	compile = func(q *Q) *pnode {
		n := &pnode{op: q.Op, k: q.K}
		switch q.Op {
		case OpTerm:
			n.term = index(q.Word)
		case OpPhrase:
			for i, w := range q.Words {
				n.words = append(n.words, index(w))
				if i > 0 {
					n.bigrams = append(n.bigrams, bigram(p1.hashes[n.words[i-1]], p1.hashes[n.words[i]]))
				}
			}
		}
		for _, a := range q.Args {
			n.args = append(n.args, compile(a))
		}

		return n
	}
	pp.root = compile(q)
	need := func(n *pnode) []int {
		switch n.op {
		case OpTerm:
			return []int{n.term}
		case OpPhrase:
			return n.words
		}

		return nil
	}
	if pp.root.op == OpAnd {
		for _, a := range pp.root.args {
			if t := need(a); t != nil {
				pp.conj = append(pp.conj, t)
			}
		}
	} else if t := need(pp.root); t != nil {
		pp.conj = append(pp.conj, t)
	}
	words := make([]string, len(p1.hashes))
	var collect func(q *Q)
	collect = func(q *Q) {
		switch q.Op {
		case OpTerm:
			words[index(q.Word)] = q.Word
		case OpPhrase:
			for _, w := range q.Words {
				words[index(w)] = w
			}
		}
		for _, a := range q.Args {
			collect(a)
		}
	}
	collect(q)
	pp.td = newTeddy(words)

	return pp, true
}

// Term classes in a block.
const (
	classA = iota
	classB
	classC
)

const (
	setZero = iota
	setOnes
	setBits
)

type set struct {
	k uint8
	b []uint64
}

// pworker holds what one goroutine of a pipe's scan reuses.
type pworker struct {
	p     *Pipe
	b     part.Block
	col   vec.Column
	codes vec.Column
	uni   dir
	bi    dir
	lists []byte
	// listed is set once the block's lists are decoded.
	listed  bool
	n       int // values of the block
	words   int // words of a bitmap of the block's values
	cls     []uint8
	pagesOf []uint64
	bm      [][]uint64
	arena   [][]uint64
	used    int
	counter []uint8
	hashes  []uint64
	// pages holds the decoded pages of the block, by number.
	pageOff  [][]uint32
	pageData [][]byte
	pageOK   []bool
	decoded  bool
	stats    bool
}

func (w *pworker) alloc() []uint64 {
	if w.used == len(w.arena) {
		w.arena = append(w.arena, nil)
	}
	b := sized(w.arena[w.used], w.words)
	w.arena[w.used] = b
	w.used++

	return b
}

// tail clears the bits past the block's values.
func (w *pworker) tail(b []uint64) {
	if r := w.n & 63; r != 0 {
		b[len(b)-1] &= 1<<uint(r) - 1
	}
}

func (w *pworker) and(x, y set) set {
	switch {
	case x.k == setZero || y.k == setZero:
		return set{k: setZero}
	case x.k == setOnes:
		return y
	case y.k == setOnes:
		return x
	}
	b := w.alloc()
	for i := range b {
		b[i] = x.b[i] & y.b[i]
	}

	return set{k: setBits, b: b}
}

func (w *pworker) or(x, y set) set {
	switch {
	case x.k == setOnes || y.k == setOnes:
		return set{k: setOnes}
	case x.k == setZero:
		return y
	case y.k == setZero:
		return x
	}
	b := w.alloc()
	for i := range b {
		b[i] = x.b[i] | y.b[i]
	}

	return set{k: setBits, b: b}
}

func (w *pworker) not(x set) set {
	switch x.k {
	case setZero:
		return set{k: setOnes}
	case setOnes:
		return set{k: setZero}
	}
	b := w.alloc()
	for i := range b {
		b[i] = ^x.b[i]
	}
	w.tail(b)

	return set{k: setBits, b: b}
}

// atLeast returns the values that k of the sets hold.
func (w *pworker) atLeast(k int, xs []set) set {
	w.counter = sized(w.counter, w.n)
	clear(w.counter)
	base := 0
	for _, x := range xs {
		switch x.k {
		case setOnes:
			base++
		case setBits:
			for i, word := range x.b {
				for ; word != 0; word &= word - 1 {
					w.counter[i<<6+bits.TrailingZeros64(word)]++
				}
			}
		}
	}
	if base >= k {
		return set{k: setOnes}
	}
	b := w.alloc()
	clear(b)
	any := false
	for v, c := range w.counter {
		if int(c)+base >= k {
			b[v>>6] |= 1 << (v & 63)
			any = true
		}
	}
	if !any {
		return set{k: setZero}
	}

	return set{k: setBits, b: b}
}

// list returns the values of the list at lo:hi of the block's lists.
func (w *pworker) list(ix *Index, lo, hi uint32) []uint64 {
	if !w.listed {
		w.lists = decompress(w.lists[:0], ix.Lists)
		w.listed = true
		if w.stats {
			w.p.Stats.Bytes.Add(int64(len(ix.Lists)))
		}
	}
	b := w.alloc()
	clear(b)
	orList(b, w.lists[lo:hi], w.n)

	return b
}

// bounds returns the values that surely and that maybe hold the node.
func (w *pworker) bounds(n *pnode, ix *Index) (lo, hi set) {
	switch n.op {
	case OpTerm:
		switch w.cls[n.term] {
		case classA:
			s := set{k: setBits, b: w.bm[n.term]}

			return s, s
		case classB:
			return set{k: setZero}, set{k: setZero}
		}

		return set{k: setZero}, w.maybe(n.term)
	case OpPhrase:
		hi = set{k: setOnes}
		for _, t := range n.words {
			switch w.cls[t] {
			case classB:
				return set{k: setZero}, set{k: setZero}
			case classA:
				hi = w.and(hi, set{k: setBits, b: w.bm[t]})
			default:
				hi = w.and(hi, w.maybe(t))
			}
		}
		if len(n.words) == 1 {
			if w.cls[n.words[0]] == classA {
				return hi, hi
			}

			return set{k: setZero}, hi
		}
		lo = set{k: setZero}
		for _, h := range n.bigrams {
			if a, b, ok := w.bi.find(h); ok {
				s := set{k: setBits, b: w.list(ix, a, b)}
				hi = w.and(hi, s)
				if len(n.words) == 2 {
					lo = s
				}
			}
		}

		return lo, hi
	case OpAnd, OpOr:
		lo, hi = w.bounds(n.args[0], ix)
		for _, a := range n.args[1:] {
			l, h := w.bounds(a, ix)
			exact := same(lo, hi) && same(l, h)
			if n.op == OpAnd {
				lo = w.and(lo, l)
			} else {
				lo = w.or(lo, l)
			}
			switch {
			case exact:
				hi = lo
			case n.op == OpAnd:
				hi = w.and(hi, h)
			default:
				hi = w.or(hi, h)
			}
		}

		return lo, hi
	case OpNot:
		l, h := w.bounds(n.args[0], ix)
		if same(l, h) {
			s := w.not(l)

			return s, s
		}

		return w.not(h), w.not(l)
	case OpAtLeast:
		los := make([]set, len(n.args))
		his := make([]set, len(n.args))
		exact := true
		for i, a := range n.args {
			los[i], his[i] = w.bounds(a, ix)
			exact = exact && same(los[i], his[i])
		}
		lo = w.atLeast(n.k, los)
		if exact {
			return lo, lo
		}

		return lo, w.atLeast(n.k, his)
	}
	panic("pipe: no bounds of " + n.op.String())
}

// maybe returns the values that may hold term t of class C: those of the
// pages whose filters admit it, or every value.
func (w *pworker) maybe(t int) set {
	if w.p.Filters == nil {
		return set{k: setOnes}
	}
	m := w.pagesOf[t]
	pv := w.p.PageValues
	if pages := (w.n + pv - 1) / pv; m == 1<<pages-1 {
		return set{k: setOnes}
	}
	b := w.alloc()
	clear(b)
	for ; m != 0; m &= m - 1 {
		pg := bits.TrailingZeros64(m)
		for v := pg * pv; v < min((pg+1)*pv, w.n); v += 64 {
			b[v>>6] = ^uint64(0)
		}
	}
	w.tail(b)

	return set{k: setBits, b: b}
}

// same reports sets that are one.
func same(a, b set) bool { return a.k == b.k && (a.k != setBits || &a.b[0] == &b.b[0]) }

// text returns value v of the block, decoding what holds it.
func (w *pworker) text(blk *Block, v int) []byte {
	if w.p.Pages == nil {
		if !w.decoded {
			if err := blk.Part.OpenBlock(blk.Index, &w.b); err != nil {
				panic(err)
			}
			ref, _ := w.b.Column(blk.PathID, vec.KindString)
			if err := w.b.Decode(ref, &w.col); err != nil {
				panic(err)
			}
			w.decoded = true
			if w.stats {
				w.p.Stats.Decoded.Add(1)
				w.p.Stats.Bytes.Add(int64(blk.Layout.Size))
			}
		}

		return w.col.Data[w.col.Offsets[v]:w.col.Offsets[v+1]]
	}
	pv := w.p.PageValues
	pg := v / pv
	if !w.pageOK[pg] {
		w.pageOff[pg], w.pageData[pg] = w.p.Pages[blk.Seq].page(pg, w.pageOff[pg], w.pageData[pg])
		w.pageOK[pg] = true
		if w.stats {
			w.p.Stats.Pages.Add(1)
			w.p.Stats.Bytes.Add(int64(len(w.p.Pages[blk.Seq].Frames[pg])))
		}
	}
	off := w.pageOff[pg][v-pg*pv:]

	return w.pageData[pg][off[0]:off[1]]
}

// holds decides the whole filter on the text of one value.
func (w *pworker) holds(pp *PipePlan, text []byte) bool {
	p1 := pp.p1
	if pp.scan == ScanHash {
		w.hashes = tokenfilter.AppendHashes(w.hashes[:0], text)

		return p1.decide(p1.match(w.hashes))
	}
	var m uint64
	if pp.scan == ScanTeddy {
		m = pp.td.scan(text)
	} else {
		m = pp.td.scanStarts(text)
	}
	if len(p1.phrases) > 0 {
		hashed := false
		for i := range p1.phrases {
			ph := &p1.phrases[i]
			if m&ph.need != ph.need {
				continue
			}
			if !hashed {
				w.hashes = tokenfilter.AppendHashes(w.hashes[:0], text)
				hashed = true
			}
			if ph.in(p1, w.hashes) {
				m |= 1 << uint(len(p1.hashes)+i)
			}
		}
	}

	return p1.decide(m)
}

// count counts the rows of the block that the plan selects.
func (w *pworker) count(pp *PipePlan, blk *Block) int {
	p := w.p
	ix := &p.Ix[blk.Seq]
	if w.stats {
		p.Stats.Blocks.Add(1)
		p.Stats.Bytes.Add(int64(len(ix.Dir)))
		if p.Filters != nil {
			for _, f := range p.Filters[blk.Seq] {
				p.Stats.Bytes.Add(int64(len(f.data)))
			}
		}
	}
	w.n = blk.Values()
	w.words = (w.n + 63) / 64
	w.used, w.listed, w.decoded = 0, false, false
	rest, base := readDir(ix.Dir, &w.uni, 0)
	readDir(rest, &w.bi, base)
	nt := len(pp.hashes)
	w.cls = sized(w.cls, nt)
	w.bm = sized(w.bm, nt)
	type span struct{ lo, hi uint32 }
	var spans [64]span
	w.pagesOf = sized(w.pagesOf, nt)
	for t, h := range pp.hashes {
		if lo, hi, ok := w.uni.find(h); ok {
			w.cls[t] = classA
			spans[t] = span{lo, hi}
		} else if p.Filters != nil {
			var m uint64
			for pg, f := range p.Filters[blk.Seq] {
				if f.data != nil && tokenfilter.MayContain(f.data, h, f.cells) {
					m |= 1 << pg
				}
			}
			w.pagesOf[t] = m
			if m == 0 {
				w.cls[t] = classB
			} else {
				w.cls[t] = classC
			}
		} else if mayContain(blk, h) {
			w.cls[t] = classC
		} else {
			w.cls[t] = classB
		}
	}
	for _, c := range pp.conj {
		for _, t := range c {
			if w.cls[t] == classB {
				if w.stats {
					p.Stats.Skipped.Add(1)
				}

				return 0
			}
		}
	}
	for t := range pp.hashes {
		if w.cls[t] == classA {
			w.bm[t] = w.list(ix, spans[t].lo, spans[t].hi)
		}
	}
	lo, hi := w.bounds(pp.root, ix)
	if hi.k == setZero {
		if w.stats {
			p.Stats.Skipped.Add(1)
		}

		return 0
	}
	result := lo
	if !same(lo, hi) {
		// The values between the bounds need their text.
		var undecided []uint64
		switch {
		case hi.k == setOnes && lo.k == setZero:
			undecided = nil // every value
		default:
			undecided = w.alloc()
			for i := range undecided {
				h := ^uint64(0)
				if hi.k == setBits {
					h = hi.b[i]
				}
				l := uint64(0)
				if lo.k == setBits {
					l = lo.b[i]
				} else if lo.k == setOnes {
					l = ^uint64(0)
				}
				undecided[i] = h &^ l
			}
			w.tail(undecided)
			none := true
			for _, x := range undecided {
				if x != 0 {
					none = false

					break
				}
			}
			if none {
				if w.stats {
					p.Stats.Exact.Add(1)
				}

				return w.rows(blk, lo)
			}
		}
		out := w.alloc()
		switch lo.k {
		case setZero:
			clear(out)
		case setOnes:
			for i := range out {
				out[i] = ^uint64(0)
			}
			w.tail(out)
		default:
			copy(out, lo.b)
		}
		if p.Pages != nil {
			np := len(p.Pages[blk.Seq].Frames)
			w.pageOK = sized(w.pageOK, np)
			clear(w.pageOK)
			w.pageOff = sized(w.pageOff, np)
			w.pageData = sized(w.pageData, np)
		}
		checked := 0
		check := func(v int) {
			checked++
			if w.holds(pp, w.text(blk, v)) {
				out[v>>6] |= 1 << (v & 63)
			}
		}
		if undecided == nil {
			for v := 0; v < w.n; v++ {
				check(v)
			}
		} else {
			for i, word := range undecided {
				for ; word != 0; word &= word - 1 {
					check(i<<6 + bits.TrailingZeros64(word))
				}
			}
		}
		if w.stats {
			p.Stats.Checked.Add(1)
			p.Stats.Values.Add(int64(checked))
		}
		result = set{k: setBits, b: out}
	} else if w.stats {
		p.Stats.Exact.Add(1)
	}

	return w.rows(blk, result)
}

// rows counts the rows of the block whose value is in s.
func (w *pworker) rows(blk *Block, s set) int {
	switch s.k {
	case setZero:
		return 0
	case setOnes:
		return blk.Rows
	}
	if !blk.Dict() {
		n := 0
		for _, word := range s.b {
			n += bits.OnesCount64(word)
		}

		return n
	}
	c := &w.col
	if !w.decoded {
		if err := blk.Part.OpenBlock(blk.Index, &w.b); err != nil {
			panic(err)
		}
		ref, _ := w.b.Column(blk.PathID, vec.KindString)
		if _, ok := w.b.DecodeCodes(ref, &w.codes); !ok {
			panic("pipe: no codes")
		}
		c = &w.codes
		if w.stats {
			w.p.Stats.Bytes.Add(int64(blk.Layout.Suffix))
		}
	}
	n := 0
	if len(c.Codes8) != 0 {
		for _, code := range c.Codes8 {
			n += int(s.b[code>>6] >> (code & 63) & 1)
		}
	} else {
		for _, code := range c.Codes16 {
			n += int(s.b[code>>6] >> (code & 63) & 1)
		}
	}

	return n
}

// Counter returns the counter of one goroutine of the pipe's scan.
func (p *Pipe) Counter(pp *PipePlan, stats bool) Counters {
	return func(slot int) Counter {
		w := p.ws.get(slot, func() *pworker { return &pworker{} })
		w.p, w.stats = p, stats

		return func(b *Block) int { return w.count(pp, b) }
	}
}

// ScanCounter returns the counter of one goroutine of a scan of every page
// for a filter that the lists cannot decide, such as a prefix: the scan of
// today, page by page.
func (p *Pipe) ScanCounter(q *Q) Counters {
	plan := CompileToday(q)

	return func(slot int) Counter {
		sw := p.scans.get(slot, func() *scanWorker { return &scanWorker{} })
		w, w0, page := &sw.w, &sw.w0, &sw.page
		w.p, w.stats = p, false

		return func(blk *Block) int {
			if !plan.mayHold(blk) {
				return 0
			}
			if p.Pages == nil {
				return w0.count(plan, blk)
			}
			w.n = blk.Values()
			w.words = (w.n + 63) / 64
			w.used, w.decoded = 0, false
			out := w.alloc()
			clear(out)
			for len(w0.sels) < 32 {
				w0.sels = append(w0.sels, selection{})
			}
			pv := p.PageValues
			for pg := range p.Pages[blk.Seq].Frames {
				sw.off, sw.data = p.Pages[blk.Seq].page(pg, sw.off, sw.data)
				page.Layout, page.Rows, page.Offsets, page.Data = vec.Flat, len(sw.off)-1, sw.off, sw.data
				w0.rows = page.Rows
				switch w0.eval(plan.root, 0, page) {
				case none:
					continue
				case all:
					for v := pg * pv; v < pg*pv+page.Rows; v++ {
						out[v>>6] |= 1 << (v & 63)
					}

					continue
				}
				s := &w0.sels[0]
				if !s.listed {
					s.list = vec.MaskIndexes(s.list[:0], s.mask)
				}
				for _, v := range s.list {
					x := pg*pv + int(v)
					out[x>>6] |= 1 << (x & 63)
				}
			}

			return w.rows(blk, set{k: setBits, b: out})
		}
	}
}
