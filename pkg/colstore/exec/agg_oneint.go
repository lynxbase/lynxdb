package exec

import (
	"sync"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// oneIntEligible reports whether q is a 1-key grouped aggregation eligible for
// the flat single-integer key fast path (e.g., GROUP BY k0).
func oneIntEligible(q *query) bool {
	ap := q.agg
	if ap == nil || len(ap.keys) != 1 {
		return false
	}
	if len(ap.states) > 0 || ap.distinct > 0 || ap.picks || ap.hasList || ap.chart != nil || ap.chartDrop {
		return false
	}
	if q.stream != nil || q.dedup != nil || q.least != nil || q.seeded != nil || q.fusedDC != nil || q.restPath >= 0 {
		return false
	}
	k := ap.keys[0]
	if k.op != OpColumn || (k.kind != vec.KindInt && k.kind != KindAny) {
		return false
	}

	return true
}

// oneIntPartition holds the merged groups for one hash partition in flat int64
// key layout.
type oneIntPartition struct {
	mu    sync.Mutex
	table *vec.Int1Table
	words []int64
	n     int
	acct  mem.Account
	_     [128]byte
}

func (op *oneIntPartition) held() int {
	if op.table == nil {
		return 0
	}

	return op.table.Retained() + 8*cap(op.words)
}

func (op *oneIntPartition) release() {
	if op.table != nil {
		op.table.Release()
		wordPool.Put(op.words)
		op.table = nil
		op.words = nil
		op.n = 0
	}
	op.acct.ReleaseAll()
}

func (op *oneIntPartition) reset() {
	if op.table != nil {
		op.table.Clear()
	}
	op.words, op.n = op.words[:0], 0
}

func (op *oneIntPartition) merge(plan *aggPlan, chunk []int64, x *execution) error {
	if op.table == nil {
		op.table = vec.NewInt1Table()
	}
	stride := len(plan.words)
	recLen := 2 + stride
	rowsCountOnly := plan.rowsOnly && stride == 1
	checked := 0
	for at := 0; at < len(chunk); at += recLen {
		h := uint64(chunk[at])
		k := chunk[at+1]
		id, isNew := op.table.IDHashed(k, h)
		if rowsCountOnly {
			cnt := chunk[at+2]
			if isNew {
				op.n++
				op.words = append(wordPool.Grow(op.words, 1), cnt)
			} else {
				op.words[id] += cnt
			}
		} else if isNew {
			op.n++
			if stride > 0 {
				op.words = wordPool.Grow(op.words, stride)
				op.words = append(op.words, chunk[at+2:at+recLen]...)
			}
		} else if stride > 0 {
			plan.mergeWords(op.words[id*stride:(id+1)*stride], chunk[at+2:at+recLen])
		}
		if checked++; checked&4095 == 0 {
			if x.budget != nil {
				if err := op.acct.Set(int64(op.held())); err != nil {
					return err
				}
			}
			if err := x.check(); err != nil {
				return err
			}
		}
	}
	if x.budget != nil {
		if err := op.acct.Set(int64(op.held())); err != nil {
			return err
		}

		return x.check()
	}

	return nil
}

// repeatingOneIntSample checks the first 512 rows for repeating int64 keys to
// decide whether to fold into the worker's local Int1Table or stream directly
// to Int1Partitions.
func repeatingOneIntSample(n int, idx []uint32, vals []int64) bool {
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
		h := vec.HashInt(vals[r])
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

// tryOneIntBlock handles a block whose single group key is a non-null int64
// column without 9-byte tagged encoding or ByteTable indirection.
func (a *aggWorker) tryOneIntBlock(n int, idx []uint32, codes bool, domain int) (bool, error) {
	x := a.w.x
	if !x.q.oneInt || x.oneIntDisabled.Load() || x.spilling.Load() {
		a.usedGeneric = true

		return false, nil
	}
	s := a.s
	vals, c0, isConst, ok := pureIntKey(&s.parts[0])
	if !ok {
		a.usedGeneric = true

		return false, nil
	}
	if n == 0 {
		return true, nil
	}
	if isConst {
		id := a.oneIntGroup(c0, vec.HashInt(c0))
		if err := a.feed(&target{words: a.oneIntWords, one: id}, n, idx); err != nil {
			return true, err
		}

		return true, a.charge()
	}

	// Narrow-range integer block with rowsOnly: histogram in L1 cache first
	// so each distinct value touches Int1Table once instead of per row.
	p := &s.parts[0]
	if codes && a.plan.rowsOnly && p.mode == partInts && domain <= 4096 && p.step == 1 {
		s.hist = sized(s.hist, domain)
		hist := s.hist[:domain]
		clear(hist)
		lo := p.lo
		if idx == nil {
			for _, v := range vals[:n] {
				hist[uint32(v-lo)]++
			}
		} else {
			for _, r := range idx {
				hist[uint32(vals[r]-lo)]++
			}
		}
		if a.stride == 1 {
			rowsWord := a.plan.rows
			for d, cnt := range hist {
				if cnt != 0 {
					k := lo + int64(d)
					id := a.oneIntGroup(k, vec.HashInt(k))
					a.oneIntWords[id+rowsWord] += int64(cnt)
				}
			}
		} else {
			for d, cnt := range hist {
				if cnt != 0 {
					k := lo + int64(d)
					a.oneIntGroup(k, vec.HashInt(k))
				}
			}
		}
		if a.oneIntTable != nil && (a.oneIntTable.Len() >= min(warmGroups, x.limits.TableGroups) || x.shouldSpill()) {
			a.spillOneInt()
		}

		return true, a.charge()
	}

	fold := repeatingOneIntSample(n, idx, vals)
	if fold {
		if a.plan.rowsOnly && a.stride == 1 {
			rowsWord := a.plan.rows
			if idx == nil {
				for _, k := range vals[:n] {
					id := a.oneIntGroup(k, vec.HashInt(k))
					a.oneIntWords[id+rowsWord]++
				}
			} else {
				for _, r := range idx {
					k := vals[r]
					id := a.oneIntGroup(k, vec.HashInt(k))
					a.oneIntWords[id+rowsWord]++
				}
			}
		} else {
			s.gid = sized(s.gid, n)
			gid := s.gid
			if idx == nil {
				for j, k := range vals[:n] {
					gid[j] = uint32(a.oneIntGroup(k, vec.HashInt(k)))
				}
			} else {
				for j, r := range idx {
					k := vals[r]
					gid[j] = uint32(a.oneIntGroup(k, vec.HashInt(k)))
				}
			}
			if err := a.feed(&target{words: a.oneIntWords, gid: gid}, n, idx); err != nil {
				return true, err
			}
		}
		if a.oneIntTable != nil && (a.oneIntTable.Len() >= min(warmGroups, x.limits.TableGroups) || x.shouldSpill()) {
			a.spillOneInt()
		}

		return true, a.charge()
	}

	// High-cardinality streaming path: coalesce adjacent equal keys and write
	// aligned [h, k, words...] directly into Int1Partitions.
	a.ensureOneIntStaged()
	if a.plan.rowsOnly && a.stride == 1 {
		staged := a.oneIntStaged
		var prev, run int64
		if idx == nil {
			prev, run = vals[0], 1
			for _, k := range vals[1:n] {
				if k == prev {
					run++

					continue
				}
				staged.AddRowCount(vec.HashInt(prev), prev, run)
				prev, run = k, 1
			}
		} else {
			prev, run = vals[idx[0]], 1
			for _, r := range idx[1:] {
				k := vals[r]
				if k == prev {
					run++

					continue
				}
				staged.AddRowCount(vec.HashInt(prev), prev, run)
				prev, run = k, 1
			}
		}
		staged.AddRowCount(vec.HashInt(prev), prev, run)
		a.maybeUnstageOneInt()

		return true, a.charge()
	}

	s.gid = sized(s.gid, n)
	gid := s.gid
	ks := s.twoIntK0[:0]
	hs := s.twoIntH[:0]
	var prev int64
	cur := -1
	if idx == nil {
		for j, k := range vals[:n] {
			if cur < 0 || k != prev {
				cur++
				ks = append(ks, k)
				hs = append(hs, vec.HashInt(k))
				prev = k
			}
			gid[j] = uint32(cur)
		}
	} else {
		for j, r := range idx {
			k := vals[r]
			if cur < 0 || k != prev {
				cur++
				ks = append(ks, k)
				hs = append(hs, vec.HashInt(k))
				prev = k
			}
			gid[j] = uint32(cur)
		}
	}
	s.twoIntK0, s.twoIntH = ks, hs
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
		staged := a.oneIntStaged
		for g := 0; g < groups; g++ {
			staged.Add(hs[g], ks[g], s.lwords[g*stride:(g+1)*stride])
		}
	} else {
		staged := a.oneIntStaged
		for g := 0; g < groups; g++ {
			staged.Add(hs[g], ks[g], nil)
		}
	}
	a.maybeUnstageOneInt()

	return true, a.charge()
}

func (a *aggWorker) oneIntGroup(k int64, h uint64) int {
	if a.oneIntTable == nil {
		a.oneIntTable = vec.NewInt1Table()
	}
	id, isNew := a.oneIntTable.IDHashed(k, h)
	if !isNew {
		return id
	}
	if a.stride > 0 {
		if cap(a.oneIntWords)-len(a.oneIntWords) < a.stride {
			old := cap(a.oneIntWords)
			a.oneIntWords = wordPool.Grow(a.oneIntWords, a.stride)
			_ = a.acct.ReserveNow(8 * int64(cap(a.oneIntWords)-old))
		}
		a.oneIntWords = append(a.oneIntWords, a.plan.init...)
	}

	return id
}

func (a *aggWorker) ensureOneIntStaged() {
	if a.oneIntStaged != nil {
		return
	}
	x := a.w.x
	stageArena := a.w.arena
	if a.sp != nil {
		if a.sp.typedStageArena == nil {
			a.sp.typedStageArena = mem.NewArenaWithBudget(x.budget, x.op)
		}
		stageArena = a.sp.typedStageArena
	}
	a.oneIntStaged = vec.NewInt1Partitions(stageArena, x.partBits, a.stride)
}

func (a *aggWorker) spillOneInt() {
	if a.oneIntTable == nil || a.oneIntTable.Len() == 0 {
		return
	}
	a.ensureOneIntStaged()
	keys := a.oneIntTable.Keys()
	n := a.oneIntTable.Len()
	stride := a.stride
	for g := 0; g < n; g++ {
		k := keys[g]
		var words []int64
		if stride > 0 {
			words = a.oneIntWords[g*stride : (g+1)*stride]
		}
		a.oneIntStaged.Add(vec.HashInt(k), k, words)
	}
	a.oneIntTable.Clear()
	a.oneIntWords = a.oneIntWords[:0]
	a.maybeUnstageOneInt()
}

func (a *aggWorker) maybeUnstageOneInt() {
	if a.oneIntStaged == nil {
		return
	}
	x := a.w.x
	share := x.limits.StageBudget / len(x.workers)
	held := a.oneIntStaged.Size()
	if held <= share && !(x.spill != nil && held >= 256<<10 && (x.spilling.Load() || x.shouldSpill())) {
		return
	}
	if x.spill != nil && (x.spilling.Load() || x.shouldSpill()) {
		x.oneIntDisabled.Store(true)
		a.usedGeneric = true
		a.drainOneIntWorkerToGeneric()
		if a.staged != nil {
			a.spillStagedToDisk()
		}

		return
	}
	a.unstageOneInt()
}

func (a *aggWorker) unstageOneInt() {
	x := a.w.x
	log := a.oneIntStaged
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
		op := x.oneIntPartition(p)
		log.Drain(p, func(chunk []int64) {
			if x.check() != nil {
				return
			}
			_ = op.merge(a.plan, chunk, x)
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
		if mu := &x.oneIntPartition(p).mu; mu.TryLock() {
			locked(mu, take, p)
		} else {
			a.s.busy = append(a.s.busy, uint32(p))
		}
	}
	for _, p := range a.s.busy {
		if x.check() != nil {
			return
		}
		mu := &x.oneIntPartition(int(p)).mu
		mu.Lock()
		locked(mu, take, int(p))
	}
}

func (x *execution) oneIntPartition(p int) *oneIntPartition {
	x.oneIntPartsOnce.Do(func() {
		x.oneIntParts = make([]oneIntPartition, 1<<x.partBits)
		for i := range x.oneIntParts {
			x.oneIntParts[i].acct = mem.NewAccount(x.budget, x.op)
		}
	})

	return &x.oneIntParts[p]
}

// drainOneIntWorkerToGeneric re-encodes any one-int groups held by a into the
// canonical 9-byte tagged key format in a.staged for generic merge or spill.
func (a *aggWorker) drainOneIntWorkerToGeneric() {
	var keyBuf [9]byte
	stride := a.stride
	if a.oneIntTable != nil && a.oneIntTable.Len() > 0 {
		keys := a.oneIntTable.Keys()
		n := a.oneIntTable.Len()
		for g := 0; g < n; g++ {
			key := appendKeyInt(keyBuf[:0], keys[g])
			var words []int64
			if stride > 0 {
				words = a.oneIntWords[g*stride : (g+1)*stride]
			}
			a.stage(keyHash(key), 0, false, key, words)
		}
		a.oneIntTable.Clear()
		a.oneIntWords = a.oneIntWords[:0]
	}
	if a.oneIntStaged != nil {
		recLen := a.oneIntStaged.RecLen()
		for p := 0; p < a.oneIntStaged.Partitions(); p++ {
			a.oneIntStaged.Drain(p, func(chunk []int64) {
				for at := 0; at < len(chunk); at += recLen {
					key := appendKeyInt(keyBuf[:0], chunk[at+1])
					var words []int64
					if stride > 0 {
						words = chunk[at+2 : at+recLen]
					}
					a.stage(keyHash(key), 0, false, key, words)
				}
			})
		}
		a.oneIntStaged = nil
		if a.sp != nil && a.sp.typedStageArena != nil {
			a.sp.typedStageArena.Free()
		}
	}
}

func (x *execution) flushOneIntToGeneric(ws []*worker) {
	for _, w := range ws {
		w.agg.drainOneIntWorkerToGeneric()
	}
	if x.oneIntParts == nil || len(ws) == 0 {
		return
	}
	w0 := ws[0]
	stride := len(x.q.agg.words)
	var keyBuf [9]byte
	for i := range x.oneIntParts {
		op := &x.oneIntParts[i]
		if op.table == nil || op.n == 0 {
			continue
		}
		keys := op.table.Keys()
		n := op.table.Len()
		for g := 0; g < n; g++ {
			key := appendKeyInt(keyBuf[:0], keys[g])
			var words []int64
			if stride > 0 {
				words = op.words[g*stride : (g+1)*stride]
			}
			w0.agg.stage(keyHash(key), 0, false, key, words)
		}
		op.release()
	}
}

// finishOneIntAggregate merges and emits pure single-int groups using Int1Table.
func (x *execution) finishOneIntAggregate(ws []*worker, floats []bool) ([]*sink, bool, error) {
	if !x.q.oneInt {
		return nil, false, nil
	}
	hasOneInt := x.oneIntParts != nil
	hasGeneric := x.oneIntDisabled.Load() || x.spilling.Load()
	staged := x.oneIntParts != nil
	total := 0
	for _, w := range ws {
		if w.agg.usedGeneric || w.agg.staged != nil || w.agg.groups > 0 {
			hasGeneric = true
		}
		if w.agg.oneIntStaged != nil && w.agg.oneIntStaged.Size() > 0 {
			hasOneInt = true
			staged = true
		}
		if w.agg.oneIntTable != nil && w.agg.oneIntTable.Len() > 0 {
			hasOneInt = true
			total += w.agg.oneIntTable.Len()
		}
	}
	if !hasOneInt {
		return nil, false, nil
	}
	if hasGeneric {
		x.flushOneIntToGeneric(ws)

		return nil, false, nil
	}

	plan := x.q.agg
	stride := len(plan.words)
	slots := len(x.workers)

	if !staged && total <= x.limits.SerialGroups {
		m := x.merger(0)
		if len(ws) == 1 {
			if w := ws[0]; w.agg.oneIntTable != nil && w.agg.oneIntTable.Len() > 0 {
				if err := m.emitOneInt(x, w.agg.oneIntTable, w.agg.oneIntWords, floats); err != nil {
					return nil, true, err
				}
			}
		} else {
			if m.oneIntOwn.table == nil {
				m.oneIntOwn.table = vec.NewInt1Table()
			} else {
				m.oneIntOwn.reset()
			}
			own := &m.oneIntOwn
			for _, w := range ws {
				if w.agg.oneIntTable == nil {
					continue
				}
				keys := w.agg.oneIntTable.Keys()
				n := w.agg.oneIntTable.Len()
				for g := 0; g < n; g++ {
					if g&1023 == 0 {
						if err := x.check(); err != nil {
							return nil, true, err
						}
					}
					id, isNew := own.table.ID(keys[g])
					if isNew {
						own.n++
						if stride > 0 {
							own.words = wordPool.Grow(own.words, stride)
							own.words = append(own.words, w.agg.oneIntWords[g*stride:(g+1)*stride]...)
						}
					} else if stride > 0 {
						plan.mergeWords(own.words[id*stride:(id+1)*stride], w.agg.oneIntWords[g*stride:(g+1)*stride])
					}
				}
			}
			if own.n > 0 {
				if err := m.emitOneInt(x, own.table, own.words, floats); err != nil {
					return nil, true, err
				}
			}
		}
	} else {
		if err := forEachChecked(x.ctx, x.budget, len(ws), slots, func(_, i int) error {
			ws[i].agg.spillOneInt()

			return x.check()
		}); err != nil {
			return nil, true, err
		}
		if x.oneIntDisabled.Load() || x.spilling.Load() {
			x.flushOneIntToGeneric(ws)

			return nil, false, nil
		}
		err := forEachChecked(x.ctx, x.budget, 1<<x.partBits, slots, func(slot, p int) error {
			m := x.merger(slot)
			op, cold := &m.oneIntOwn, false
			if x.oneIntParts != nil && x.oneIntParts[p].table != nil {
				op, cold = &x.oneIntParts[p], true
			} else {
				op.reset()
			}
			var mergeErr error
			for _, w := range ws {
				if w.agg.oneIntStaged != nil {
					w.agg.oneIntStaged.Chunks(p, func(chunk []int64) {
						if mergeErr != nil {
							return
						}
						mergeErr = op.merge(plan, chunk, x)
					})
					if mergeErr != nil {
						return mergeErr
					}
				}
			}
			if op.n > 0 {
				if err := m.emitOneInt(x, op.table, op.words, floats); err != nil {
					if cold {
						op.release()
					}

					return err
				}
			}
			if cold {
				op.release()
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

type oneIntTopKFilter struct {
	rowsWord int
	outCol   int
	k0Col    int
	hasK0    bool
	descC    bool
	descK0   bool
}

func resolveOneIntTopKFilter(q *query) (oneIntTopKFilter, bool) {
	ap := q.agg
	if q.having != nil || q.early || q.limit <= 0 || len(q.ranked) == 0 || ap.rows < 0 {
		return oneIntTopKFilter{}, false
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
		return oneIntTopKFilter{}, false
	}
	outSpec := ap.outs[src0-len(ap.keyCols)]
	if outSpec.fn != Count || outSpec.rows < 0 {
		return oneIntTopKFilter{}, false
	}
	f := oneIntTopKFilter{
		rowsWord: ap.rows,
		outCol:   q.ranked[0].col,
		descC:    q.ranked[0].desc,
	}
	if len(q.ranked) >= 2 {
		if src1, ok := resolveCol(q.ranked[1].col); ok && src1 >= 0 && src1 < len(ap.keyCols) && ap.keyCols[src1].varIdx == 0 {
			f.hasK0 = true
			f.k0Col = q.ranked[1].col
			f.descK0 = q.ranked[1].desc
		}
	}

	return f, true
}

func (m *merger) emitOneInt(x *execution, table *vec.Int1Table, words []int64, floats []bool) error {
	keys := table.Keys()
	n := table.Len()
	if n == 0 {
		return nil
	}
	if m.sink.top.k > 0 {
		if spec, ok := resolveOneIntTopKFilter(x.q); ok {
			return m.emitOneIntTopK(x, keys, n, words, floats, spec)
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
		if err := m.emitOneIntSlice(x, keys[base:end], subWords, floats, cnt); err != nil {
			return err
		}
	}

	return nil
}

func (m *merger) emitOneIntTopK(x *execution, keys []int64, n int, words []int64, floats []bool, spec oneIntTopKFilter) error {
	plan := x.q.agg
	stride := len(plan.words)
	top := &m.sink.top
	kLimit := top.k
	var winKeys [64]int64
	winWords := m.twoIntWinWords[:0]
	if need := 64 * stride; cap(winWords) < need {
		winWords = make([]int64, 0, need)
		m.twoIntWinWords = winWords
	}
	winN := 0

	var rootC, rootK0 int64
	full := false
	refreshRoot := func() {
		if len(top.rows) == kLimit && top.rows[0][spec.outCol].Kind == vec.KindInt {
			full = true
			rootC = top.rows[0][spec.outCol].Int
			if spec.hasK0 && top.rows[0][spec.k0Col].Kind == vec.KindInt {
				rootK0 = top.rows[0][spec.k0Col].Int
			}
		} else {
			full = false
		}
	}
	refreshRoot()

	flush := func() error {
		if winN == 0 {
			return nil
		}
		err := m.emitOneIntSlice(x, winKeys[:winN], winWords, floats, winN)
		winN = 0
		winWords = winWords[:0]
		refreshRoot()

		return err
	}

	rowsWord := spec.rowsWord
	descC, descK0, hasK0 := spec.descC, spec.descK0, spec.hasK0
	for g := 0; g < n; g++ {
		c := words[g*stride+rowsWord]
		k0 := keys[g]
		if full {
			if c != rootC {
				if (c > rootC) != descC {
					continue
				}
			} else if hasK0 && k0 != rootK0 && (k0 > rootK0) != descK0 {
				continue
			}
		}
		winKeys[winN] = k0
		winN++
		if stride > 0 {
			winWords = append(winWords, words[g*stride:(g+1)*stride]...)
		}
		if winN == len(winKeys) || (!full && len(top.rows)+winN == kLimit) {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	return flush()
}

func (m *merger) emitOneIntSlice(x *execution, keys []int64, words []int64, floats []bool, n int) error {
	plan := x.q.agg
	keyCols := len(plan.keyCols)
	m.batch = fit(m.batch, len(plan.names))
	for i, kc := range plan.keyCols {
		if kc.varIdx == 0 {
			dst := m.batch[i].bulkInts(n)
			copy(dst, keys[:n])
		} else if m.sink.top.k > 0 {
			m.batch[i].viewConst(kc.val, n)
		} else {
			m.batch[i].fillConst(kc.val, n)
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
