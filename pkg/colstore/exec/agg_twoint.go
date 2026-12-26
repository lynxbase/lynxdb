package exec

import (
	"sync"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// twoIntEligible reports whether q is a 2-key grouped aggregation eligible for
// the flat two-integer key fast path (e.g., GROUP BY k0, k1).
func twoIntEligible(q *query) bool {
	ap := q.agg
	if ap == nil || len(ap.keys) != 2 {
		return false
	}
	if len(ap.states) > 0 || ap.distinct > 0 || ap.picks || ap.hasList || ap.chart != nil || ap.chartDrop {
		return false
	}
	if q.stream != nil || q.dedup != nil || q.least != nil || q.seeded != nil || q.fusedDC != nil || q.restPath >= 0 {
		return false
	}
	for _, k := range ap.keys {
		if k.op != OpColumn || (k.kind != vec.KindInt && k.kind != KindAny) {
			return false
		}
	}

	return true
}

// twoIntPartition holds the merged groups for one hash partition in flat
// [2]int64 key layout.
type twoIntPartition struct {
	mu    sync.Mutex
	table *vec.Int2Table
	words []int64
	n     int
	acct  mem.Account
	_     [128]byte
}

func (tp *twoIntPartition) held() int {
	if tp.table == nil {
		return 0
	}

	return tp.table.Retained() + 8*cap(tp.words)
}

func (tp *twoIntPartition) release() {
	if tp.table != nil {
		tp.table.Release()
		wordPool.Put(tp.words)
		tp.table = nil
		tp.words = nil
		tp.n = 0
	}
	tp.acct.ReleaseAll()
}

func (tp *twoIntPartition) reset() {
	if tp.table != nil {
		tp.table.Clear()
	}
	tp.words, tp.n = tp.words[:0], 0
}

func (tp *twoIntPartition) merge(plan *aggPlan, chunk []int64, x *execution) error {
	if tp.table == nil {
		tp.table = vec.NewInt2Table()
	}
	stride := len(plan.words)
	recLen := 3 + stride
	checked := 0
	for at := 0; at < len(chunk); at += recLen {
		h := uint64(chunk[at])
		k0, k1 := chunk[at+1], chunk[at+2]
		id, isNew := tp.table.IDHashed(k0, k1, h)
		if isNew {
			tp.n++
			if stride > 0 {
				tp.words = wordPool.Grow(tp.words, stride)
				tp.words = append(tp.words, chunk[at+3:at+recLen]...)
			}
		} else if stride > 0 {
			plan.mergeWords(tp.words[id*stride:(id+1)*stride], chunk[at+3:at+recLen])
		}
		if checked++; checked&4095 == 0 {
			if x.budget != nil {
				if err := tp.acct.Set(int64(tp.held())); err != nil {
					return err
				}
			}
			if err := x.check(); err != nil {
				return err
			}
		}
	}
	if x.budget != nil {
		if err := tp.acct.Set(int64(tp.held())); err != nil {
			return err
		}

		return x.check()
	}

	return nil
}

// pureIntKey extracts a non-null int64 source from keyPart p: either a dense
// or block-indexed slice of int64s, or a constant int64 when isConst is true.
func pureIntKey(p *keyPart) (vals []int64, constVal int64, isConst, ok bool) {
	if p.nullable || p.dense || p.computed {
		return nil, 0, false, false
	}
	switch p.mode {
	case partInts:
		if p.one {
			return nil, p.lo, true, true
		}
		if p.ints != nil && (p.col == nil || p.col.Valid == nil) {
			return p.ints, 0, false, true
		}
	case partRows:
		if p.col != nil && p.col.Kind == vec.KindInt && p.col.Valid == nil {
			if p.col.Layout == vec.Const {
				return nil, p.col.Ints[0], true, true
			}

			return p.col.Ints, 0, false, true
		}
	}

	return nil, 0, false, false
}

// repeatingTwoIntSample checks the first 512 rows for repeating (k0, k1) pairs
// to decide whether to fold into the worker's local Int2Table or stream
// directly to partitioned staging.
func repeatingTwoIntSample(n int, idx []uint32, vals0 []int64, c0 int64, isConst0 bool, vals1 []int64, c1 int64, isConst1 bool) bool {
	const sample = 512
	if n < sample {
		return true
	}
	var last [256]uint64
	repeats := 0
	for j := 0; j < sample; j++ {
		r := j
		if idx != nil {
			r = int(idx[j])
		}
		k0 := c0
		if !isConst0 {
			k0 = vals0[r]
		}
		k1 := c1
		if !isConst1 {
			k1 = vals1[r]
		}
		h := vec.HashTwoInts(k0, k1)
		slot := &last[uint8(h)]
		if *slot == h {
			repeats++
			if repeats == 4 {
				return true
			}
		}
		*slot = h
	}

	return false
}

// tryTwoIntBlock handles a block whose two group keys are both non-null int64
// columns without variable-length byte encoding or ByteTable indirection.
func (a *aggWorker) tryTwoIntBlock(n int, idx []uint32) (bool, error) {
	x := a.w.x
	if !x.q.twoInt || x.twoIntDisabled.Load() || x.spilling.Load() {
		a.usedGeneric = true

		return false, nil
	}
	s := a.s
	vals0, c0, isConst0, ok0 := pureIntKey(&s.parts[0])
	vals1, c1, isConst1, ok1 := pureIntKey(&s.parts[1])
	if !ok0 || !ok1 {
		a.usedGeneric = true

		return false, nil
	}
	if n == 0 {
		return true, nil
	}
	if isConst0 && isConst1 {
		id := a.twoIntGroup(c0, c1, vec.HashTwoInts(c0, c1))
		if err := a.feed(&target{words: a.twoIntWords, one: id}, n, idx); err != nil {
			return true, err
		}

		return true, a.charge()
	}

	fold := repeatingTwoIntSample(n, idx, vals0, c0, isConst0, vals1, c1, isConst1)
	if fold {
		if a.plan.rowsOnly && a.stride == 1 {
			rowsWord := a.plan.rows
			for j := 0; j < n; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				k0 := c0
				if !isConst0 {
					k0 = vals0[r]
				}
				k1 := c1
				if !isConst1 {
					k1 = vals1[r]
				}
				id := a.twoIntGroup(k0, k1, vec.HashTwoInts(k0, k1))
				a.twoIntWords[id+rowsWord]++
			}
		} else {
			s.gid = sized(s.gid, n)
			gid := s.gid
			for j := 0; j < n; j++ {
				r := j
				if idx != nil {
					r = int(idx[j])
				}
				k0 := c0
				if !isConst0 {
					k0 = vals0[r]
				}
				k1 := c1
				if !isConst1 {
					k1 = vals1[r]
				}
				gid[j] = uint32(a.twoIntGroup(k0, k1, vec.HashTwoInts(k0, k1)))
			}
			if err := a.feed(&target{words: a.twoIntWords, gid: gid}, n, idx); err != nil {
				return true, err
			}
		}
		if a.twoIntTable != nil && (a.twoIntTable.Len() >= min(warmGroups, x.limits.TableGroups) || x.shouldSpill()) {
			a.spillTwoInt()
		}

		return true, a.charge()
	}

	// High-cardinality streaming path: coalesce adjacent equal
	// pairs and write aligned [h, k0, k1, words...] directly into Int2Partitions.
	a.ensureTwoIntStaged()
	if a.plan.rowsOnly && a.stride == 1 {
		var prev0, prev1 int64
		var run int64
		for j := 0; j < n; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			k0 := c0
			if !isConst0 {
				k0 = vals0[r]
			}
			k1 := c1
			if !isConst1 {
				k1 = vals1[r]
			}
			if j == 0 {
				prev0, prev1, run = k0, k1, 1

				continue
			}
			if k0 == prev0 && k1 == prev1 {
				run++

				continue
			}
			a.twoIntStaged.AddRowCount(vec.HashTwoInts(prev0, prev1), prev0, prev1, run)
			prev0, prev1, run = k0, k1, 1
		}
		a.twoIntStaged.AddRowCount(vec.HashTwoInts(prev0, prev1), prev0, prev1, run)
		a.maybeUnstageTwoInt()

		return true, a.charge()
	}

	s.gid = sized(s.gid, n)
	gid := s.gid
	k0s := s.twoIntK0[:0]
	k1s := s.twoIntK1[:0]
	hs := s.twoIntH[:0]
	var prev0, prev1 int64
	cur := -1
	if idx == nil && !isConst0 && !isConst1 {
		for j := 0; j < n; j++ {
			k0, k1 := vals0[j], vals1[j]
			if cur < 0 || k0 != prev0 || k1 != prev1 {
				cur++
				k0s = append(k0s, k0)
				k1s = append(k1s, k1)
				hs = append(hs, vec.HashTwoInts(k0, k1))
				prev0, prev1 = k0, k1
			}
			gid[j] = uint32(cur)
		}
	} else {
		for j := 0; j < n; j++ {
			r := j
			if idx != nil {
				r = int(idx[j])
			}
			k0 := c0
			if !isConst0 {
				k0 = vals0[r]
			}
			k1 := c1
			if !isConst1 {
				k1 = vals1[r]
			}
			if cur < 0 || k0 != prev0 || k1 != prev1 {
				cur++
				k0s = append(k0s, k0)
				k1s = append(k1s, k1)
				hs = append(hs, vec.HashTwoInts(k0, k1))
				prev0, prev1 = k0, k1
			}
			gid[j] = uint32(cur)
		}
	}
	s.twoIntK0, s.twoIntK1, s.twoIntH = k0s, k1s, hs
	groups := len(hs)
	if a.stride > 0 {
		s.lwords = sized(s.lwords, groups*a.stride)
		initW := a.plan.init
		stride := a.stride
		for g := 0; g < groups; g++ {
			copy(s.lwords[g*stride:], initW)
		}
		if err := a.feed(&target{words: s.lwords, gid: gid}, n, idx); err != nil {
			return true, err
		}
		staged := a.twoIntStaged
		for g := 0; g < groups; g++ {
			staged.Add(hs[g], k0s[g], k1s[g], s.lwords[g*stride:(g+1)*stride])
		}
	} else {
		staged := a.twoIntStaged
		for g := 0; g < groups; g++ {
			staged.Add(hs[g], k0s[g], k1s[g], nil)
		}
	}
	a.maybeUnstageTwoInt()

	return true, a.charge()
}

func (a *aggWorker) twoIntGroup(k0, k1 int64, h uint64) int {
	if a.twoIntTable == nil {
		a.twoIntTable = vec.NewInt2Table()
	}
	id, isNew := a.twoIntTable.IDHashed(k0, k1, h)
	if !isNew {
		return id
	}
	if a.stride > 0 {
		if cap(a.twoIntWords)-len(a.twoIntWords) < a.stride {
			old := cap(a.twoIntWords)
			a.twoIntWords = wordPool.Grow(a.twoIntWords, a.stride)
			_ = a.acct.ReserveNow(8 * int64(cap(a.twoIntWords)-old))
		}
		a.twoIntWords = append(a.twoIntWords, a.plan.init...)
	}

	return id
}

func (a *aggWorker) ensureTwoIntStaged() {
	if a.twoIntStaged != nil {
		return
	}
	x := a.w.x
	stageArena := a.w.arena
	if a.sp != nil {
		if a.sp.stageArena == nil {
			a.sp.stageArena = mem.NewArenaWithBudget(x.budget, x.op)
		}
		stageArena = a.sp.stageArena
	}
	a.twoIntStaged = vec.NewInt2Partitions(stageArena, x.partBits, a.stride)
}

func (a *aggWorker) spillTwoInt() {
	if a.twoIntTable == nil || a.twoIntTable.Len() == 0 {
		return
	}
	a.ensureTwoIntStaged()
	keys := a.twoIntTable.Keys()
	n := a.twoIntTable.Len()
	stride := a.stride
	for g := 0; g < n; g++ {
		k0, k1 := keys[2*g], keys[2*g+1]
		var words []int64
		if stride > 0 {
			words = a.twoIntWords[g*stride : (g+1)*stride]
		}
		a.twoIntStaged.Add(vec.HashTwoInts(k0, k1), k0, k1, words)
	}
	a.twoIntTable.Clear()
	a.twoIntWords = a.twoIntWords[:0]
	a.maybeUnstageTwoInt()
}

func (a *aggWorker) maybeUnstageTwoInt() {
	if a.twoIntStaged == nil {
		return
	}
	x := a.w.x
	share := x.limits.StageBudget / len(x.workers)
	held := a.twoIntStaged.Size()
	if held <= share && !(x.spill != nil && held >= 256<<10 && (x.spilling.Load() || x.shouldSpill())) {
		return
	}
	if x.spill != nil && (x.spilling.Load() || x.shouldSpill()) {
		// Fall back to standard disk spill when memory pressure hits.
		x.twoIntDisabled.Store(true)
		a.usedGeneric = true
		a.drainTwoIntWorkerToGeneric()
		if a.staged != nil {
			a.spillStagedToDisk()
		}

		return
	}
	a.unstageTwoInt()
}

func (a *aggWorker) unstageTwoInt() {
	x := a.w.x
	log := a.twoIntStaged
	parts := log.Partitions()
	a.s.busy = a.s.busy[:0]
	if a.order == 0 {
		a.order = int(x.unstaged.Add(1))
	}
	first := (a.order - 1) * parts / len(x.workers)
	take := func(p int) {
		if x.check() != nil {
			return
		}
		tp := x.twoIntPartition(p)
		log.Drain(p, func(chunk []int64) {
			if x.check() != nil {
				return
			}
			_ = tp.merge(a.plan, chunk, x)
		})
	}
	for i := 0; i < parts; i++ {
		if x.check() != nil {
			return
		}
		p := (first + i) % parts
		if log.Len(p) == 0 {
			continue
		}
		if mu := &x.twoIntPartition(p).mu; mu.TryLock() {
			locked(mu, take, p)
		} else {
			a.s.busy = append(a.s.busy, uint32(p))
		}
	}
	for _, p := range a.s.busy {
		if x.check() != nil {
			return
		}
		mu := &x.twoIntPartition(int(p)).mu
		mu.Lock()
		locked(mu, take, int(p))
	}
}

func (x *execution) twoIntPartition(p int) *twoIntPartition {
	x.twoIntPartsOnce.Do(func() {
		x.twoIntParts = make([]twoIntPartition, 1<<x.partBits)
		for i := range x.twoIntParts {
			x.twoIntParts[i].acct = mem.NewAccount(x.budget, x.op)
		}
	})

	return &x.twoIntParts[p]
}

// drainTwoIntWorkerToGeneric re-encodes any two-int groups held by a into the
// canonical 18-byte tagged key format in a.staged for generic merge or spill.
func (a *aggWorker) drainTwoIntWorkerToGeneric() {
	var keyBuf [18]byte
	stride := a.stride
	if a.twoIntTable != nil && a.twoIntTable.Len() > 0 {
		keys := a.twoIntTable.Keys()
		n := a.twoIntTable.Len()
		for g := 0; g < n; g++ {
			key := encodeTwoIntCanonical(keyBuf[:0], keys[2*g], keys[2*g+1])
			var words []int64
			if stride > 0 {
				words = a.twoIntWords[g*stride : (g+1)*stride]
			}
			a.stage(keyHash(key), 0, false, key, words)
		}
		a.twoIntTable.Clear()
		a.twoIntWords = a.twoIntWords[:0]
	}
	if a.twoIntStaged != nil {
		recLen := a.twoIntStaged.RecLen()
		for p := 0; p < a.twoIntStaged.Partitions(); p++ {
			a.twoIntStaged.Drain(p, func(chunk []int64) {
				for at := 0; at < len(chunk); at += recLen {
					key := encodeTwoIntCanonical(keyBuf[:0], chunk[at+1], chunk[at+2])
					var words []int64
					if stride > 0 {
						words = chunk[at+3 : at+recLen]
					}
					a.stage(keyHash(key), 0, false, key, words)
				}
			})
		}
	}
}

func encodeTwoIntCanonical(dst []byte, k0, k1 int64) []byte {
	dst = appendKeyInt(dst, k0)
	dst = appendKeyInt(dst, k1)

	return dst
}

// flushTwoIntToGeneric drains all two-int worker and partition state into the
// generic merge pipeline when any block required fallback (nulls/non-int/spill).
func (x *execution) flushTwoIntToGeneric(ws []*worker) {
	for _, w := range ws {
		w.agg.drainTwoIntWorkerToGeneric()
	}
	if x.twoIntParts == nil || len(ws) == 0 {
		return
	}
	w0 := ws[0]
	stride := len(x.q.agg.words)
	var keyBuf [18]byte
	for i := range x.twoIntParts {
		tp := &x.twoIntParts[i]
		if tp.table == nil || tp.n == 0 {
			continue
		}
		keys := tp.table.Keys()
		n := tp.table.Len()
		for g := 0; g < n; g++ {
			key := encodeTwoIntCanonical(keyBuf[:0], keys[2*g], keys[2*g+1])
			var words []int64
			if stride > 0 {
				words = tp.words[g*stride : (g+1)*stride]
			}
			w0.agg.stage(keyHash(key), 0, false, key, words)
		}
		tp.release()
	}
}

// finishTwoIntAggregate merges and emits pure two-int groups using Int2Table.
// It returns handled=false (after flushing to generic state) if any worker
// encountered non-int/null keys or triggered disk spill.
func (x *execution) finishTwoIntAggregate(ws []*worker, floats []bool) ([]*sink, bool, error) {
	if !x.q.twoInt {
		return nil, false, nil
	}
	hasTwoInt := x.twoIntParts != nil
	hasGeneric := x.twoIntDisabled.Load() || x.spilling.Load()
	staged := x.twoIntParts != nil
	total := 0
	for _, w := range ws {
		if w.agg.usedGeneric || w.agg.staged != nil || w.agg.groups > 0 {
			hasGeneric = true
		}
		if w.agg.twoIntStaged != nil && w.agg.twoIntStaged.Size() > 0 {
			hasTwoInt = true
			staged = true
		}
		if w.agg.twoIntTable != nil && w.agg.twoIntTable.Len() > 0 {
			hasTwoInt = true
			total += w.agg.twoIntTable.Len()
		}
	}
	if !hasTwoInt {
		return nil, false, nil
	}
	if hasGeneric {
		x.flushTwoIntToGeneric(ws)

		return nil, false, nil
	}

	plan := x.q.agg
	stride := len(plan.words)
	slots := len(x.workers)

	if !staged && total <= x.limits.SerialGroups {
		m := x.merger(0)
		if len(ws) == 1 {
			if w := ws[0]; w.agg.twoIntTable != nil && w.agg.twoIntTable.Len() > 0 {
				if err := m.emitTwoInt(x, w.agg.twoIntTable, w.agg.twoIntWords, floats); err != nil {
					return nil, true, err
				}
			}
		} else {
			if m.twoIntOwn.table == nil {
				m.twoIntOwn.table = vec.NewInt2Table()
			} else {
				m.twoIntOwn.reset()
			}
			own := &m.twoIntOwn
			for _, w := range ws {
				if w.agg.twoIntTable == nil {
					continue
				}
				keys := w.agg.twoIntTable.Keys()
				n := w.agg.twoIntTable.Len()
				for g := 0; g < n; g++ {
					if g&1023 == 0 {
						if err := x.check(); err != nil {
							return nil, true, err
						}
					}
					id, isNew := own.table.ID(keys[2*g], keys[2*g+1])
					if isNew {
						own.n++
						if stride > 0 {
							own.words = wordPool.Grow(own.words, stride)
							own.words = append(own.words, w.agg.twoIntWords[g*stride:(g+1)*stride]...)
						}
					} else if stride > 0 {
						plan.mergeWords(own.words[id*stride:(id+1)*stride], w.agg.twoIntWords[g*stride:(g+1)*stride])
					}
				}
			}
			if own.n > 0 {
				if err := m.emitTwoInt(x, own.table, own.words, floats); err != nil {
					return nil, true, err
				}
			}
		}
	} else {
		if err := forEachChecked(x.ctx, x.budget, len(ws), slots, func(_, i int) error {
			ws[i].agg.spillTwoInt()

			return x.check()
		}); err != nil {
			return nil, true, err
		}
		err := forEachChecked(x.ctx, x.budget, 1<<x.partBits, slots, func(slot, p int) error {
			m := x.merger(slot)
			tp, cold := &m.twoIntOwn, false
			if x.twoIntParts != nil && x.twoIntParts[p].table != nil {
				tp, cold = &x.twoIntParts[p], true
			} else {
				tp.reset()
			}
			var mergeErr error
			for _, w := range ws {
				if w.agg.twoIntStaged != nil {
					w.agg.twoIntStaged.Chunks(p, func(chunk []int64) {
						if mergeErr != nil {
							return
						}
						mergeErr = tp.merge(plan, chunk, x)
					})
					if mergeErr != nil {
						return mergeErr
					}
				}
			}
			if tp.n > 0 {
				if err := m.emitTwoInt(x, tp.table, tp.words, floats); err != nil {
					if cold {
						tp.release()
					}

					return err
				}
			}
			if cold {
				tp.release()
			}

			return x.check()
		})
		if err != nil {
			return nil, true, err
		}
	}

	var sinks []*sink
	for i := range x.mergers {
		if x.mergers[i].arena != nil {
			sinks = append(sinks, &x.mergers[i].sink)
		}
	}

	return sinks, true, nil
}

// twoIntTopKFilter describes an exact integer top-K pre-filter over (count, k0, k1)
// that skips computing non-sort aggregate columns (like SUM/AVG) for losing groups.
type twoIntTopKFilter struct {
	rowsWord int
	outCol   int
	k0Col    int
	k1Col    int
	descC    bool
	descK0   bool
	descK1   bool
}

func resolveTwoIntTopKFilter(q *query) (twoIntTopKFilter, bool) {
	ap := q.agg
	if q.having != nil || q.limit <= 0 || len(q.ranked) < 3 || len(ap.keyCols) != 2 || ap.rows < 0 {
		return twoIntTopKFilter{}, false
	}
	resolveCol := func(outIdx int) (int, bool) {
		if q.post == nil || q.postAfterTop {
			return outIdx, true
		}
		if outIdx < 0 || outIdx >= len(q.post) {
			return -1, false
		}
		pe := q.post[outIdx]
		if pe.op != OpColumn {
			return -1, false
		}

		return pe.col, true
	}
	src0, ok := resolveCol(q.ranked[0].col)
	if !ok || src0 < len(ap.keyCols) {
		return twoIntTopKFilter{}, false
	}
	outSpec := ap.outs[src0-len(ap.keyCols)]
	if outSpec.fn != Count || outSpec.rows < 0 {
		return twoIntTopKFilter{}, false
	}
	src1, ok := resolveCol(q.ranked[1].col)
	if !ok || src1 != 0 || ap.keyCols[0].varIdx != 0 {
		return twoIntTopKFilter{}, false
	}
	src2, ok := resolveCol(q.ranked[2].col)
	if !ok || src2 != 1 || ap.keyCols[1].varIdx != 1 {
		return twoIntTopKFilter{}, false
	}

	return twoIntTopKFilter{
		rowsWord: ap.rows,
		outCol:   q.ranked[0].col,
		k0Col:    q.ranked[1].col,
		k1Col:    q.ranked[2].col,
		descC:    q.ranked[0].desc,
		descK0:   q.ranked[1].desc,
		descK1:   q.ranked[2].desc,
	}, true
}

// emitTwoInt emits n groups from a flat Int2Table and word array into m.sink.
func (m *merger) emitTwoInt(x *execution, table *vec.Int2Table, words []int64, floats []bool) error {
	keys := table.Keys()
	n := table.Len()
	if n == 0 {
		return nil
	}
	if m.sink.top.k > 0 {
		if spec, ok := resolveTwoIntTopKFilter(x.q); ok {
			return m.emitTwoIntTopK(x, keys, n, words, floats, spec)
		}
	}
	plan := x.q.agg
	stride := len(plan.words)
	const batch = 4096
	for base := 0; base < n; base += batch {
		if err := x.check(); err != nil {
			return err
		}
		end := min(base+batch, n)
		cnt := end - base
		var subWords []int64
		if stride > 0 {
			subWords = words[base*stride : end*stride]
		}
		if err := m.emitTwoIntSlice(x, keys[2*base:2*end], subWords, floats, cnt); err != nil {
			return err
		}
	}

	return nil
}

// emitTwoIntTopK pre-filters groups in registers using (count, k0, k1) against
// the current top-K heap root so losing groups never compute SUM/AVG columns.
func (m *merger) emitTwoIntTopK(x *execution, keys []int64, n int, words []int64, floats []bool, spec twoIntTopKFilter) error {
	plan := x.q.agg
	stride := len(plan.words)
	top := &m.sink.top
	kLimit := top.k
	var winKeys [128]int64
	winWords := m.twoIntWinWords[:0]
	if need := 64 * stride; cap(winWords) < need {
		winWords = make([]int64, 0, need)
		m.twoIntWinWords = winWords
	}
	winN := 0

	var rootC, rootK0, rootK1 int64
	full := len(top.rows) == kLimit
	refreshRoot := func() {
		full = len(top.rows) == kLimit
		if full {
			root := top.rows[0]
			rootC = root[spec.outCol].Int
			rootK0 = root[spec.k0Col].Int
			rootK1 = root[spec.k1Col].Int
		}
	}
	refreshRoot()

	flush := func() error {
		if winN == 0 {
			return nil
		}
		err := m.emitTwoIntSlice(x, winKeys[:2*winN], winWords, floats, winN)
		winN = 0
		winWords = winWords[:0]
		refreshRoot()

		return err
	}

	rowsWord := spec.rowsWord
	descC, descK0, descK1 := spec.descC, spec.descK0, spec.descK1
	for g := 0; g < n; g++ {
		c := words[g*stride+rowsWord]
		k0, k1 := keys[2*g], keys[2*g+1]
		if full {
			if c != rootC {
				if (c > rootC) != descC {
					continue
				}
			} else if k0 != rootK0 {
				if (k0 > rootK0) != descK0 {
					continue
				}
			} else if k1 != rootK1 && (k1 > rootK1) != descK1 {
				continue
			}
		}
		winKeys[2*winN] = k0
		winKeys[2*winN+1] = k1
		winN++
		if stride > 0 {
			winWords = append(winWords, words[g*stride:(g+1)*stride]...)
		}
		if winN == 64 || (!full && len(top.rows)+winN == kLimit) {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	return flush()
}

func (m *merger) emitTwoIntSlice(x *execution, keys []int64, words []int64, floats []bool, n int) error {
	plan := x.q.agg
	keyCols := len(plan.keyCols)
	m.batch = fit(m.batch, len(plan.names))
	for i, kc := range plan.keyCols {
		switch kc.varIdx {
		case 0:
			dst := m.batch[i].bulkInts(n)
			for g := 0; g < n; g++ {
				dst[g] = keys[2*g]
			}
		case 1:
			dst := m.batch[i].bulkInts(n)
			for g := 0; g < n; g++ {
				dst[g] = keys[2*g+1]
			}
		default:
			if m.sink.top.k > 0 {
				m.batch[i].viewConst(kc.val, n)
			} else {
				m.batch[i].fillConst(kc.val, n)
			}
		}
	}
	for i := range plan.outs {
		plan.column(&plan.outs[i], words, &m.own.heap, n, floats, nil, &m.batch[keyCols+i])
	}
	out := m.batch
	if x.q.having != nil && !x.q.early {
		out = m.having.run(x.q, out, n)
		n = out[0].len()
	}
	if x.q.post != nil && !x.q.early && !x.q.postAfterTop {
		out = m.post.run(x.q, out, n)
	}
	err := m.sink.add(out)
	for i := range m.batch[:keyCols] {
		m.batch[i].keys, m.batch[i].isConst, m.batch[i].constVal = nil, false, Value{}
	}

	return err
}
