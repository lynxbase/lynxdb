package exec

import (
	"cmp"
	"context"
	"math"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type scoredBlock struct {
	place int64
	bound float64
	at    int
}

func scorePositive(s *sexpr) bool {
	if s == nil || s.op != OpGt || len(s.args) != 2 || s.args[0].op != OpFunc || s.args[0].name != scoreName {
		return false
	}
	v := s.args[1]
	return v.op == OpLiteral && (v.lit.Kind == vec.KindInt && v.lit.Int == 0 || v.lit.Kind == vec.KindFloat && v.lit.Float == 0)
}

type wandPlan struct {
	variant                    bool
	residual                   *pred
	p                          *scorePlan
	blocks                     []scoredBlock
	bounds                     []termImpact
	remote                     map[int][][]part.BlockImpact
	filtered                   bool
	skippedBlocks, skippedMini int64
}

func (w *wandPlan) addBlock(ord, block int) []termImpact {
	at := len(w.blocks) * len(w.p.terms)
	w.blocks = append(w.blocks, scoredBlock{place: int64(ord)<<44 | int64(block)<<16, at: at})
	return w.bounds[at : at+len(w.p.terms)]
}

func (q *query) planWand(prj *Project, filter *Expr) {
	if prj == nil || q.agg != nil || q.dedup != nil || q.stream != nil || q.limit <= 0 || len(q.order) != 2 || !q.order[0].desc || q.snap.HasKeyFilter() || q.restPath >= 0 || len(q.scores) != 1 {
		return
	}
	p := q.scores[0]
	if len(p.fields) != 1 || len(p.terms) > 64 || len(p.terms) == 0 {
		return
	}
	for _, t := range p.terms {
		if !t.exact {
			return
		}
	}
	for _, c := range p.clauses {
		if c.must && p.expr.MinShouldMatch > 0 || c.exclude || c.must != p.clauses[0].must || c.hi-c.lo > 1 && len(p.clauses) > 1 {
			return
		}
	}
	if prj.Exprs[q.order[0].col].Expr.Op != opBM25 {
		return
	}
	for i, e := range q.rowExprs {
		if e.op != opPlace && prj.Exprs[i].Expr.Op != opBM25 {
			return
		}
	}
	if filter != nil && filter.Op == OpAnd && q.filter.kind == predAnd {
		// Retain every structured predicate, removing only the exact scoring
		// condition. The worker evaluates this residual into a row mask.
		residual := *q.filter
		residual.args = nil
		for _, arg := range q.filter.args {
			if arg.kind == predExpr && scorePositive(arg.left) {
				continue
			}
			residual.args = append(residual.args, arg)
		}
		if len(residual.args) == len(q.filter.args) || len(residual.args) == 0 {
			return
		}
		q.wand = &wandPlan{p: p, filtered: true, residual: &residual}
		return
	}
	if filter != nil {
		if filter.Op != OpGt || filter.Args[0].Op != opBM25 || !reflect.DeepEqual(filter.Args[0].score.expr, p.expr) {
			return
		}
		v := filter.Args[1]
		if v.Op != OpLiteral || !(v.Value.Kind == vec.KindInt && v.Value.Int == 0 || v.Value.Kind == vec.KindFloat && v.Value.Float == 0) {
			return
		}
	}
	q.wand = &wandPlan{p: p, filtered: filter != nil}
}

type bm25Hit struct {
	score float64
	place int64
}

func (a bm25Hit) better(b bm25Hit) bool {
	return a.score > b.score || a.score == b.score && a.place < b.place
}

type hitHeap []bm25Hit

func (h *hitHeap) offer(v bm25Hit) {
	a := *h
	if len(a) < cap(a) {
		i := len(a)
		a = append(a, v)
		for i > 0 {
			j := (i - 1) / 2
			if !a[j].better(v) {
				break
			}
			a[i] = a[j]
			i = j
		}
		a[i] = v
		*h = a
		return
	}
	if !v.better(a[0]) {
		return
	}
	i := 0
	for 2*i+1 < len(a) {
		j := 2*i + 1
		if j+1 < len(a) && a[j].better(a[j+1]) {
			j++
		}
		if !v.better(a[j]) {
			break
		}
		a[i] = a[j]
		i = j
	}
	a[i] = v
}

// Only the merge takes the lock. A stale threshold can admit additional
// candidates, never suppress one. Keep equal scores for snapshot-place ties.
type bm25TopState struct {
	threshold atomic.Uint64
	mu        sync.Mutex
	heap      hitHeap
}

func (s *bm25TopState) floor() float64 { return math.Float64frombits(s.threshold.Load()) }
func (s *bm25TopState) merge(h hitHeap) {
	if len(h) == 0 {
		return
	}
	s.mu.Lock()
	for _, v := range h {
		s.heap.offer(v)
	}
	if len(s.heap) == cap(s.heap) {
		s.threshold.Store(math.Float64bits(s.heap[0].score))
	}
	s.mu.Unlock()
}

func (x *execution) runWand(snap *colstore.Snapshot, stats *colstore.ScanStats) error {
	w := x.q.wand
	need := w.p.requiredTerms()
	for j := range w.blocks {
		b := &w.blocks[j]
		active := 0
		for i := range w.p.scorers {
			s := &w.p.scorers[i]
			v := w.bounds[b.at+i]
			if v.tf != 0 {
				active++
				b.bound += s.upperBound(v.tf, v.norm)
			}
		}
		if active < need {
			b.bound = 0
		}
	}
	slices.SortFunc(w.blocks, func(a, b scoredBlock) int {
		if a.bound == b.bound {
			return cmp.Compare(a.place, b.place)
		}
		return cmp.Compare(b.bound, a.bound)
	})
	n := min(len(x.workers), len(w.blocks))
	k := x.q.limit
	// Bound heap allocation by the number of rows even for a huge SQL LIMIT.
	var rows uint64
	for _, h := range snap.Parts() {
		rows += h.MetaRows()
	}
	if uint64(k) > rows {
		k = int(rows)
	}
	if k == 0 {
		return nil
	}
	acct := mem.NewAccount(x.budget, "bm25")
	defer acct.ReleaseAll()
	if k > math.MaxInt/(16*(n+1)) {
		return unsupported("BM25 limit too large")
	}
	if err := acct.ReserveNow(int64(k)*16*int64(n+1) + int64(n)*8192); err != nil {
		return err
	}
	state := bm25TopState{heap: make(hitHeap, 0, k)}
	workers := make([]wandWorker, n)
	ctx := mem.WithBudget(x.ctx, x.budget)
	for i := range workers {
		a := &workers[i]
		a.block = scoreBlocks.Get()
		a.block.SetContext(ctx)
		a.acct = mem.NewAccount(x.budget, "bm25")
		defer a.acct.ReleaseAll()
		defer scoreBlocks.Put(a.block)
		a.local = make(hitHeap, 0, k)
		a.p = w.p
		a.state = &state
		slot := postingPool.Get()
		defer postingPool.Put(slot)
		*slot = fit(*slot, len(w.p.terms))
		a.cursors = *slot
		a.scratch = w.p.scratch()
	}
	if w.residual != nil {
		x.q.filter = w.residual
	}
	var next atomic.Int64
	err := forEachChecked(x.ctx, x.budget, n, n, func(slot, _ int) error {
		a := &workers[slot]
		for {
			j := int(next.Add(1)) - 1
			if j >= len(w.blocks) {
				return nil
			}
			candidate := w.blocks[j]
			if candidate.bound == 0 || candidate.bound < state.floor() {
				return nil
			}
			if err := x.check(); err != nil {
				return err
			}
			ord, block := int(candidate.place>>44), int(candidate.place>>16&0xfffffff)
			h := snap.Parts()[ord]
			pt, lease, err := snap.PinPart(ctx, h)
			if err != nil {
				return err
			}
			if runs, ok := w.remote[ord]; ok {
				pt.PrefetchImpacts(ctx, runs, block)
			}
			if err := pt.OpenBlock(block, a.block); err != nil {
				lease.Release()
				return err
			}
			id, _ := pt.PathID(w.p.fields[0])
			ref, ok := a.block.Column(id, vec.KindString)
			if !ok {
				a.block.Release()
				lease.Release()
				return part.ErrCorrupt
			}
			a.place = candidate.place
			a.local = a.local[:0]
			a.visited++
			if w.residual != nil {
				if x.workers[slot] == nil {
					x.workers[slot] = newWorker(x)
				}
				worker := x.workers[slot]
				worker.open(pt, a.block)
				v, _, err := worker.evalBlock()
				if err != nil {
					a.block.Release()
					lease.Release()
					return err
				}
				a.mask = nil
				if v == none {
					a.block.Release()
					lease.Release()
					continue
				}
				if v == some {
					sel := &worker.sels[0]
					worker.toMask(sel)
					a.mask = sel.mask
				}
			}
			err = a.scoreBlock(ref, w.bounds[candidate.at:candidate.at+len(w.p.terms)])
			a.block.Release()
			lease.Release()
			if err != nil {
				return err
			}
			state.merge(a.local)
		}
	})
	if err != nil {
		return err
	}
	if x.workers[0] == nil {
		x.workers[0] = newWorker(x)
	}
	result := x.workers[0]
	for i := range workers {
		a := &workers[i]
		stats.Blocks += a.visited
		result.wordsByList += a.lists
		result.wordsByText += a.text
		w.skippedMini += a.skipped
	}
	w.skippedBlocks = int64(len(w.blocks)) - stats.Blocks
	if !w.filtered && len(state.heap) < k {
		if err := state.topUp(ctx, snap); err != nil {
			return err
		}
	}
	result.partialCount = true
	result.blocks = stats.Blocks
	result.matched = int64(len(state.heap))
	if len(state.heap) == 0 {
		return nil
	}
	batch := make([]colVec, len(x.q.rowExprs))
	for i, e := range x.q.rowExprs {
		if e.op == opPlace {
			dst := batch[i].bulkInts(len(state.heap))
			for j, v := range state.heap {
				dst[j] = v.place
			}
		} else {
			for _, v := range state.heap {
				batch[i].appendFloat(v.score)
			}
		}
	}
	return result.sink.add(batch)
}

// At this point all positive rows fit. Fill using block row counts only,
// skipping the already selected places. No text or postings need reopening.
func (s *bm25TopState) topUp(ctx context.Context, snap *colstore.Snapshot) error {
	seen := make(map[int64]bool, len(s.heap))
	for _, hit := range s.heap {
		seen[hit.place] = true
	}
	for ord, h := range snap.Parts() {
		pt, lease, err := snap.PinPart(ctx, h)
		if err != nil {
			return err
		}
		for i := range pt.NumBlocks() {
			n, _, _ := pt.BlockStats(i)
			for r := range n {
				place := int64(ord)<<44 | int64(i)<<16 | int64(r)
				if !seen[place] {
					s.heap.offer(bm25Hit{place: place})
				}
				if len(s.heap) == cap(s.heap) {
					lease.Release()
					return nil
				}
			}
		}
		lease.Release()
	}
	return nil
}

// Retain posting buffers, but never a slice of a pinned mini-block.
var postingPool = mem.Pool[[]posting]{Reset: func(slot *[]posting) bool {
	cs := (*slot)[:cap(*slot)]
	size := 0
	for i := range cs {
		c := &cs[i]
		c.mini = nil
		size += 4 * (cap(c.rows) + cap(c.tf))
	}
	return size <= 1<<20
}}

type posting struct {
	rows, tf []uint32
	mini     []byte
	bound    float64
	pos      int
}
type wandWorker struct {
	p                             *scorePlan
	state                         *bm25TopState
	block                         *part.Block
	entries                       []float64
	mask                          []byte
	acct                          mem.Account
	col                           vec.Column
	local                         hitHeap
	place                         int64
	cursors                       []posting
	scratch                       scoreScratch
	visited, lists, text, skipped int64
}

func (a *wandWorker) floor() float64 {
	v := a.state.floor()
	if len(a.local) == cap(a.local) {
		return max(v, a.local[0].score)
	}
	return v
}

func (a *wandWorker) scoreBlock(ref *part.ColumnRef, bounds []termImpact) error {
	b := a.block
	x, err := b.Words(ref)
	if err != nil {
		return err
	}
	if x == nil {
		return a.scan(ref)
	}
	m, err := b.BM25(ref, x)
	if err != nil {
		return err
	}
	if m == nil || x.Entries() && a.p.clauses[0].phrase != nil {
		return a.scan(ref)
	}
	var bytes int64
	for i := range a.p.terms {
		t := &a.p.terms[i]
		c := &a.cursors[i]
		c.rows, c.tf, c.mini, c.pos, c.bound = c.rows[:0], c.tf[:0], nil, 0, 0
		if bounds[i].tf == 0 {
			continue
		}
		id, ok := x.Find(t.word)
		if !ok {
			return a.scan(ref)
		}
		n := min(x.Rows(id), x.Universe())
		bytes += int64(n) * 4
		if bounds[i].tf > 1 {
			bytes += int64(n) * 4
		}
		if err := a.acct.SetNow(max(a.acct.Held(), bytes)); err != nil {
			return err
		}
		if cap(c.rows) < n {
			c.rows = make([]uint32, 0, n)
		}
		c.rows, err = x.AppendList(id, c.rows)
		if err != nil {
			return err
		}
		if bounds[i].tf > 1 {
			if cap(c.tf) < n {
				c.tf = make([]uint32, 0, n)
			}
			c.tf, err = m.AppendTF(id, c.tf)
			if err != nil {
				return err
			}
			if len(c.tf) != len(c.rows) {
				return part.ErrCorrupt
			}
		}
		c.mini, err = m.MiniMax(id)
		if err != nil {
			return err
		}
		c.bound = a.p.scorers[i].upperBound(bounds[i].tf, bounds[i].norm)
		a.lists++
	}
	norms, err := m.Norms()
	if err != nil {
		return err
	}
	if !x.Entries() {
		return a.rank(norms, ref, nil)
	}
	// Rank dictionary entries once and fan scores out through codes. Entry
	// order is lexical, so only actual row IDs participate in tie breaking.
	if err := a.acct.SetNow(max(a.acct.Held(), bytes+int64(8*len(norms)+3*b.Rows))); err != nil {
		return err
	}
	size, ok, err := b.DecodeCodes(ref, &a.col)
	if err != nil {
		return err
	}
	if !ok {
		return a.scan(ref)
	}
	if size != len(norms) {
		return part.ErrCorrupt
	}
	a.entries = fit(a.entries, size)
	clear(a.entries)
	if err := a.rank(norms, ref, a.entries); err != nil {
		return err
	}
	for row := range b.Rows {
		if !a.col.IsValid(row) || a.mask != nil && a.mask[row] == 0 {
			continue
		}
		score := a.entries[a.col.Code(row)]
		if score > 0 {
			a.local.offer(bm25Hit{score, a.place | int64(row)})
		}
	}
	return nil
}

func (a *wandWorker) decode(ref *part.ColumnRef) error {
	if err := a.block.Decode(ref, &a.col); err != nil {
		return err
	}
	return a.acct.SetNow(max(a.acct.Held(), int64(a.col.Retained())))
}
func (a *wandWorker) scan(ref *part.ColumnRef) error {
	if err := a.decode(ref); err != nil {
		return err
	}
	a.text++
	s := &a.scratch
	for row := range a.block.Rows {
		if !a.col.IsValid(row) || a.mask != nil && a.mask[row] == 0 {
			continue
		}
		text := a.col.Bytes(row)
		clear(s.tf)
		s.norms[0] = part.EncodeNorm(a.p.count(0, text, s.tf))
		score := a.p.value(s, []Value{{Kind: vec.KindString, Bytes: text}})
		if score > 0 && score >= a.state.floor() {
			a.local.offer(bm25Hit{score, a.place | int64(row)})
		}
	}
	return nil
}

// pivot returns the first mini-block where the active cursors can reach
// floor. Terms sharing a pivot are evaluated together, including ties.
func pivot(cs []posting, floor float64) int {
	var order [3]int
	n := 0
	for i := range cs {
		c := &cs[i]
		if c.pos == len(c.rows) {
			continue
		}
		j := n
		for j > 0 {
			prev := &cs[order[j-1]]
			if prev.rows[prev.pos] <= c.rows[c.pos] {
				break
			}
			order[j] = order[j-1]
			j--
		}
		order[j] = i
		n++
	}
	bound := 0.0
	for _, i := range order[:n] {
		c := &cs[i]
		bound += c.bound
		if bound*(1+1e-14) >= floor {
			return int(c.rows[c.pos] >> 7)
		}
	}
	return math.MaxInt
}

func (c *posting) advance(row uint32) {
	if c.pos < len(c.rows) && c.rows[c.pos] < row {
		n, _ := slices.BinarySearch(c.rows[c.pos:], row)
		c.pos += n
	}
}

func (p *scorePlan) requiredTerms() int {
	if p.clauses[0].must || len(p.clauses) == 1 {
		return len(p.terms)
	}
	return max(1, p.expr.MinShouldMatch)
}

func (a *wandWorker) rank(norms []byte, ref *part.ColumnRef, entries []float64) error {
	cs := a.cursors
	var order [64]int
	for i := range cs {
		order[i] = i
	}
	need := a.p.requiredTerms()
	maxScore := len(cs) >= 4 && need == 1
	if maxScore {
		slices.SortFunc(order[:len(cs)], func(i, j int) int { return cmp.Compare(cs[i].bound, cs[j].bound) })
	}
	var essential int
	var optional float64
	decoded := false
	for mb := 0; mb*128 < len(norms); mb++ {
		floor := a.floor()
		if len(cs) <= 3 {
			next := pivot(cs, floor)
			if next == math.MaxInt {
				break
			}
			if next > mb {
				a.skipped += int64(next - mb)
				mb = next
			}
		}
		if maxScore {
			// Allow for a different order of addition in the upper bound. Scores
			// themselves always sum in clause order so ties match the row scorer.
			for essential < len(cs) && (optional+cs[order[essential]].bound)*(1+1e-13) < floor {
				optional += cs[order[essential]].bound
				essential++
			}
			if essential == len(cs) {
				break
			}
		}
		base, end := uint32(mb*128), uint32(min((mb+1)*128, len(norms)))
		bound := 0.0
		active := 0
		for i := range cs {
			c := &cs[i]
			c.advance(base)
			if c.pos == len(c.rows) || c.rows[c.pos] >= end {
				continue
			}
			active++
			if c.mini != nil {
				bound += a.p.scorers[i].upperBound(c.mini[mb*2], c.mini[mb*2+1])
			} else {
				bound += c.bound
			}
		}
		if active < need || bound < floor {
			a.skipped++
			continue
		}
		var acc [128]float64
		var hits [128]uint8
		var mask [2]uint64
		// With MaxScore, a row absent from every essential posting cannot win.
		if essential > 0 {
			for _, i := range order[essential:len(cs)] {
				c := &cs[i]
				for _, r := range c.rows[c.pos:] {
					if r >= end {
						break
					}
					mask[(r>>6)&1] |= 1 << (r & 63)
				}
			}
			if mask[0]|mask[1] == 0 {
				a.skipped++
				continue
			}
		}
		for i := range cs {
			c := &cs[i]
			s := &a.p.scorers[i]
			for c.pos < len(c.rows) && c.rows[c.pos] < end {
				j := c.pos
				c.pos++
				r := c.rows[j]
				if essential != 0 && mask[(r>>6)&1]>>(r&63)&1 == 0 {
					continue
				}
				k := r & 127
				tf := uint32(1)
				if len(c.tf) > 0 {
					tf = c.tf[j]
				}
				acc[k] += s.score(tf, norms[r])
				hits[k]++
			}
		}
		for j, score := range acc[:end-base] {
			if int(hits[j]) < need || score < floor {
				continue
			}
			row := int(base) + j
			if entries != nil {
				entries[row] = score
				continue
			}
			if a.mask != nil && a.mask[row] == 0 {
				continue
			}
			hit := bm25Hit{score, a.place | int64(row)}
			if len(a.local) == cap(a.local) && !hit.better(a.local[0]) {
				continue
			}
			if phrase := a.p.clauses[0].phrase; phrase != nil {
				if !decoded {
					if err := a.decode(ref); err != nil {
						return err
					}
					decoded = true
				}
				if !phrase.Match(a.col.Bytes(row)) {
					continue
				}
			}
			a.local.offer(hit)
		}
	}
	return nil
}
