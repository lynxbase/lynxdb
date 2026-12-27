package exec

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// twoIntWordPagePools pools exact-sized Int2PageSize*stride word pages for
// non-power-of-two strides (e.g. stride 3, 5, 6, 7) without power-of-two waste.
var twoIntWordPagePools [16]sync.Pool

func getTwoIntWordPage(stride int) []int64 {
	capWords := vec.Int2PageSize * stride
	if capWords > 0 && capWords&(capWords-1) == 0 {
		return wordPool.Get(capWords)[:0]
	}
	if stride > 0 && stride < len(twoIntWordPagePools) {
		if v, ok := twoIntWordPagePools[stride].Get().(*int64); ok {
			return unsafe.Slice(v, capWords)[:0]
		}
	}

	return make([]int64, 0, capWords)
}

func putTwoIntWordPage(s []int64) {
	c := cap(s)
	if c == 0 {
		return
	}
	if c&(c-1) == 0 {
		wordPool.Put(s)

		return
	}
	if c%vec.Int2PageSize == 0 {
		stride := c / vec.Int2PageSize
		if stride > 0 && stride < len(twoIntWordPagePools) {
			twoIntWordPagePools[stride].Put(unsafe.SliceData(s[:c]))
		}
	}
}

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

// twoIntPartition holds the merged groups for one hash partition in paged
// [2]int64 key and word layout (vec.Int2PageSize groups per page).
type twoIntPartition struct {
	mu        sync.Mutex
	table     *vec.Int2Table
	wordPages [][]int64
	n         int
	acct      mem.Account
	_         [128]byte
}

func (tp *twoIntPartition) held() int {
	if tp.table == nil {
		return 0
	}
	n := tp.table.Retained() + 24*cap(tp.wordPages)
	for _, wp := range tp.wordPages {
		n += 8 * cap(wp)
	}

	return n
}

func (tp *twoIntPartition) release() {
	if tp.table != nil {
		tp.table.Release()
		tp.table = nil
	}
	for i := range tp.wordPages {
		putTwoIntWordPage(tp.wordPages[i])
		tp.wordPages[i] = nil
	}
	tp.wordPages = nil
	tp.n = 0
	tp.acct.ReleaseAll()
}

func (tp *twoIntPartition) reset() {
	if tp.table != nil {
		tp.table.Clear()
	}
	if len(tp.wordPages) > 0 {
		for i := 1; i < len(tp.wordPages); i++ {
			putTwoIntWordPage(tp.wordPages[i])
			tp.wordPages[i] = nil
		}
		tp.wordPages[0] = tp.wordPages[0][:0]
		tp.wordPages = tp.wordPages[:1]
	}
	tp.n = 0
}

func (tp *twoIntPartition) appendWords(id, stride int, src []int64) {
	p := id >> vec.Int2PageShift
	pageCap := vec.Int2PageSize * stride
	if p >= len(tp.wordPages) {
		var wp []int64
		if p == 0 {
			initCap := min(pageCap, max(64, 32*stride))
			wp = wordPool.Get(initCap)[:0]
			if cap(wp) > pageCap {
				wordPool.Put(wp)
				wp = getTwoIntWordPage(stride)
			}
		} else {
			wp = getTwoIntWordPage(stride)
		}
		tp.wordPages = append(tp.wordPages, wp)
	}
	wp := tp.wordPages[p]
	if cap(wp)-len(wp) < stride {
		next := min(pageCap, max(len(wp)+stride, 2*cap(wp)))
		var out []int64
		if next < pageCap {
			out = wordPool.Get(next)[:len(wp)]
			if cap(out) > pageCap {
				wordPool.Put(out)
				out = getTwoIntWordPage(stride)[:len(wp)]
			}
		} else {
			out = getTwoIntWordPage(stride)[:len(wp)]
		}
		copy(out, wp)
		putTwoIntWordPage(wp)
		wp = out
	}
	tp.wordPages[p] = append(wp, src...)
}

func (tp *twoIntPartition) appendRowCount(id int, cnt int64) {
	p := id >> vec.Int2PageShift
	if p >= len(tp.wordPages) {
		var wp []int64
		if p == 0 {
			wp = wordPool.Get(64)[:0]
		} else {
			wp = wordPool.Get(vec.Int2PageSize)[:0]
		}
		tp.wordPages = append(tp.wordPages, wp)
	}
	wp := tp.wordPages[p]
	if cap(wp)-len(wp) < 1 {
		next := min(vec.Int2PageSize, max(len(wp)+1, 2*cap(wp)))
		out := wordPool.Get(next)[:len(wp)]
		copy(out, wp)
		wordPool.Put(wp)
		wp = out
	}
	tp.wordPages[p] = append(wp, cnt)
}

func (tp *twoIntPartition) merge(plan *aggPlan, chunk []int64, x *execution) error {
	if tp.table == nil {
		tp.table = vec.NewInt2Table()
	}
	stride := len(plan.words)
	recLen := 2 + stride
	rowsCountOnly := plan.rowsOnly && stride == 1
	const batchSize = 64
	var k0s, k1s [batchSize]int64
	var hs [batchSize]uint64
	var ids [batchSize]uint32
	var isNew [batchSize]bool

	checked := 0
	for at := 0; at < len(chunk); {
		n := 0
		base := at
		for n < batchSize && at < len(chunk) {
			k0, k1 := chunk[at], chunk[at+1]
			k0s[n] = k0
			k1s[n] = k1
			hs[n] = vec.HashTwoInts(k0, k1)
			n++
			at += recLen
		}
		tp.table.IDsHashed(ids[:n], isNew[:n], k0s[:n], k1s[:n], hs[:n])
		if rowsCountOnly {
			for j := 0; j < n; j++ {
				id := int(ids[j])
				cnt := chunk[base+j*recLen+2]
				if isNew[j] {
					tp.n++
					tp.appendRowCount(id, cnt)
				} else {
					tp.wordPages[id>>vec.Int2PageShift][id&vec.Int2PageMask] += cnt
				}
			}
		} else {
			for j := 0; j < n; j++ {
				id := int(ids[j])
				rec := base + j*recLen
				if isNew[j] {
					tp.n++
					if stride > 0 {
						tp.appendWords(id, stride, chunk[rec+2:rec+recLen])
					}
				} else if stride > 0 {
					wp := tp.wordPages[id>>vec.Int2PageShift]
					off := (id & vec.Int2PageMask) * stride
					plan.mergeWords(wp[off:off+stride], chunk[rec+2:rec+recLen])
				}
			}
		}
		checked += n
		if checked >= 4096 {
			checked = 0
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

// pureIntKey extracts a non-null int64 source from keyPart p: either a
// block-indexed slice of int64s, or a constant int64 when isConst is true.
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

// pureIntKeyDense is pureIntKey that also accepts non-null computed integer
// vectors (indexed densely by selected row j rather than block row r).
func pureIntKeyDense(p *keyPart) (vals []int64, constVal int64, isConst, dense, ok bool) {
	if p.computed {
		if !p.nullable && p.valid == nil && p.ints != nil {
			return p.ints, 0, false, true, true
		}

		return nil, 0, false, false, false
	}
	v, c, ic, found := pureIntKey(p)

	return v, c, ic, false, found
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

	// High-cardinality streaming path: release any idle worker-local Int2Table,
	// coalesce adjacent equal pairs, and write aligned [k0, k1, words...]
	// directly into Int2Partitions.
	if a.twoIntTable != nil {
		a.spillTwoInt()
	}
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
		a.twoIntStaged.AddBatch(hs, k0s, k1s, s.lwords, stride)
	} else {
		a.twoIntStaged.AddBatch(hs, k0s, k1s, nil, 0)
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

func (a *aggWorker) releaseTwoIntTable() {
	if a.twoIntTable != nil {
		a.twoIntTable.Release()
		a.twoIntTable = nil
	}
	if a.twoIntWords != nil {
		wordPool.Put(a.twoIntWords)
		a.twoIntWords = nil
	}
}

func (a *aggWorker) freeTwoIntWorkerRAM() {
	a.releaseTwoIntTable()
	a.twoIntStaged = nil
	if a.sp != nil {
		if a.sp.typedStageArena != nil {
			a.sp.typedStageArena.Free()
		}
		a.sp.spillBuf = nil
	}
	_ = a.acct.SetNow(0)
}

func (a *aggWorker) ensureTwoIntStaged() {
	if a.twoIntStaged != nil {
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
	a.twoIntStaged = vec.NewInt2Partitions(stageArena, x.partBits, a.stride)
}

func (a *aggWorker) spillTwoInt() {
	if a.twoIntTable == nil || a.twoIntTable.Len() == 0 {
		a.releaseTwoIntTable()

		return
	}
	a.ensureTwoIntStaged()
	stride := a.stride
	base := 0
	for pg := 0; pg < a.twoIntTable.NumPages(); pg++ {
		keys := a.twoIntTable.PageKeys(pg)
		pgN := len(keys) / 2
		for g := 0; g < pgN; g++ {
			k0, k1 := keys[2*g], keys[2*g+1]
			var words []int64
			if stride > 0 {
				off := (base + g) * stride
				words = a.twoIntWords[off : off+stride]
			}
			a.twoIntStaged.Add(vec.HashTwoInts(k0, k1), k0, k1, words)
		}
		base += pgN
	}
	a.releaseTwoIntTable()
	a.maybeUnstageTwoInt()
}

func (a *aggWorker) maybeUnstageTwoInt() {
	if a.twoIntStaged == nil {
		return
	}
	x := a.w.x
	share := x.limits.StageBudget / len(x.workers)
	held := a.twoIntStaged.Size()
	spilling := x.twoIntSpilling.Load() || x.spilling.Load()
	if held <= share && !(x.spill != nil && held >= 256<<10 && (spilling || x.shouldSpill())) {
		return
	}
	if x.spill != nil && x.spilling.Load() {
		// Generic spill already active due to a prior non-int/null fallback.
		x.twoIntDisabled.Store(true)
		a.usedGeneric = true
		a.drainTwoIntWorkerToGeneric()
		if a.staged != nil {
			a.spillStagedToDisk()
		}

		return
	}
	if x.spill != nil && (x.twoIntSpilling.Load() || x.shouldSpill()) {
		a.spillTwoIntStagedToDisk()

		return
	}
	// Avoid allocating 1<<partBits in-RAM twoIntPartitions when their combined
	// baseline footprint would crowd a tight SoftLimit; spill staged directly.
	if x.spill != nil && x.budget != nil {
		if soft := x.budget.SoftLimit(); soft > 0 && int64(1<<x.partBits)*partitionBaseBytes > soft/2 {
			if held >= 64<<10 {
				a.spillTwoIntStagedToDisk()
			}

			return
		}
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
		if x.check() != nil || x.twoIntSpilling.Load() {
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
		if x.check() != nil || x.twoIntSpilling.Load() {
			break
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
		if x.check() != nil || x.twoIntSpilling.Load() {
			break
		}
		mu := &x.twoIntPartition(int(p)).mu
		mu.Lock()
		locked(mu, take, int(p))
	}
	if x.twoIntSpilling.Load() && log.Size() > 0 {
		a.spillTwoIntStagedToDisk()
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

func appendTwoIntRecordBytes(dst []byte, k0, k1 int64, words []int64) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, uint64(k0))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(k1))
	for _, w := range words {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(w))
	}

	return dst
}

func appendTwoIntSliceBytes(dst []byte, chunk []int64) []byte {
	for _, v := range chunk {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
	}

	return dst
}

func decodeTwoIntFrame(dst []int64, raw []byte) []int64 {
	n := len(raw) / 8
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	for i := 0; i < n; i++ {
		dst[i] = int64(binary.LittleEndian.Uint64(raw[8*i:]))
	}

	return dst
}

// enterTwoIntSpill transitions native two-integer group aggregation onto disk
// once, flushing any in-RAM x.twoIntParts in parallel across worker goroutines
// as fixed-width [k0, k1, words...] records and releasing their RAM immediately.
func (x *execution) enterTwoIntSpill() error {
	if x.twoIntSpilling.Load() {
		return nil
	}
	st := x.ensureAggSpill()
	x.spillMu.Lock()
	defer x.spillMu.Unlock()
	if x.twoIntSpilling.Load() {
		return nil
	}
	if x.twoIntParts != nil {
		if err := x.flushInRAMTwoIntPartsLocked(st); err != nil {
			x.recordSpillErr(err)

			return err
		}
	}
	x.twoIntSpilling.Store(true)

	return nil
}

func (x *execution) flushInRAMTwoIntPartsLocked(st *aggSpillState) error {
	if len(x.twoIntParts) == 0 {
		return nil
	}
	stride := len(x.q.agg.words)
	recBytes := (2 + stride) * 8
	targetChunk := max(recBytes, x.spillChunkTarget()-x.spillChunkTarget()%recBytes)
	workers := min(max(1, len(x.workers)), len(x.twoIntParts))

	var nextPart atomic.Int32
	var firstErr atomic.Pointer[error]

	flushWorker := func() {
		var f spill.File
		var fid uint32
		var recBuf []byte
		var pending []partChunkRef
		var rawBytes int64

		for {
			if firstErr.Load() != nil {
				break
			}
			p := int(nextPart.Add(1) - 1)
			if p >= len(x.twoIntParts) {
				break
			}
			tp := &x.twoIntParts[p]
			tp.mu.Lock()
			if tp.table == nil || tp.n == 0 {
				tp.release()
				tp.mu.Unlock()

				continue
			}
			if f == nil {
				var err error
				f, err = x.spill.Create(x.queryID, spill.OpAgg)
				if err != nil {
					tp.mu.Unlock()
					recordFirstErr(&firstErr, err)

					break
				}
				if err := f.InitHeader(spill.KindAggPartition); err != nil {
					_ = f.Close()
					f = nil
					tp.mu.Unlock()
					recordFirstErr(&firstErr, err)

					break
				}
				fid = st.addFile(f)
				x.noteSpilled(spill.FileHeaderSize)
			}
			recBuf = recBuf[:0]
			rowsInChunk := uint32(0)
			flushChunk := func() error {
				if len(recBuf) == 0 {
					return nil
				}
				off, frameBytes, err := f.WriteFrame(uint32(p), rowsInChunk, recBuf)
				if err != nil {
					return err
				}
				x.noteSpilled(int64(frameBytes))
				pending = append(pending, partChunkRef{
					part: p,
					ref: spill.ChunkRef{
						Offset:   off,
						FileID:   fid,
						RowCount: rowsInChunk,
					},
				})
				rawBytes += int64(len(recBuf))
				recBuf = recBuf[:0]
				rowsInChunk = 0

				return nil
			}
			var writeErr error
			for pg := 0; pg < tp.table.NumPages() && writeErr == nil; pg++ {
				keys := tp.table.PageKeys(pg)
				pgN := len(keys) / 2
				var wp []int64
				if stride > 0 {
					wp = tp.wordPages[pg]
				}
				for g := 0; g < pgN; g++ {
					var words []int64
					if stride > 0 {
						words = wp[g*stride : (g+1)*stride]
					}
					recBuf = appendTwoIntRecordBytes(recBuf, keys[2*g], keys[2*g+1], words)
					rowsInChunk++
					if len(recBuf) >= targetChunk {
						if writeErr = flushChunk(); writeErr != nil {
							break
						}
					}
				}
			}
			if writeErr == nil {
				writeErr = flushChunk()
			}
			tp.release()
			tp.mu.Unlock()
			if writeErr != nil {
				recordFirstErr(&firstErr, writeErr)

				break
			}
		}

		if f != nil {
			if firstErr.Load() == nil {
				before := f.BytesWritten()
				if err := f.FinishWrite(); err != nil {
					recordFirstErr(&firstErr, err)
				} else {
					x.noteSpilled(f.BytesWritten() - before)
				}
			}
			st.mu.Lock()
			for _, pr := range pending {
				st.twoIntDir[pr.part] = append(st.twoIntDir[pr.part], pr.ref)
			}
			st.rawGroupBytes += rawBytes
			st.fileFinished[fid] = true
			st.mu.Unlock()
		}
	}

	if workers == 1 {
		flushWorker()
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				flushWorker()
			}()
		}
		wg.Wait()
	}
	if ep := firstErr.Load(); ep != nil {
		return *ep
	}

	return nil
}

// spillTwoIntStagedToDisk drains a worker's staged Int2Partitions natively as
// fixed-width little-endian [k0, k1, words...] frames into its worker-local
// .lxsp file and immediately releases stageArena slabs.
func (a *aggWorker) spillTwoIntStagedToDisk() {
	if a.twoIntStaged == nil || a.twoIntStaged.Size() == 0 {
		return
	}
	x := a.w.x
	if err := x.enterTwoIntSpill(); err != nil {
		return
	}
	if a.sp == nil {
		a.sp = &aggWorkerSpill{}
	}
	sp := a.sp
	st := x.ensureAggSpill()
	if sp.groupSpill == nil {
		f, err := x.spill.Create(x.queryID, spill.OpAgg)
		if err != nil {
			x.recordSpillErr(err)

			return
		}
		if err := f.InitHeader(spill.KindAggPartition); err != nil {
			_ = f.Close()
			x.recordSpillErr(err)

			return
		}
		if err := f.AttachAccount(&a.acct); err != nil {
			_ = f.Close()
			x.recordSpillErr(err)

			return
		}
		sp.groupSpill = f
		sp.groupSpillID = st.addFile(f)
		x.noteSpilled(spill.FileHeaderSize)
	}

	recLen := a.twoIntStaged.RecLen()
	recBytes := recLen * 8
	targetChunk := max(recBytes, x.spillChunkTarget()-x.spillChunkTarget()%recBytes)
	parts := a.twoIntStaged.Partitions()
	type pendingRef struct {
		p   int
		ref spill.ChunkRef
		raw int64
	}
	var refs []pendingRef
	buf := sp.spillBuf[:0]
	for p := range parts {
		if a.twoIntStaged.Len(p) == 0 {
			continue
		}
		if x.check() != nil {
			break
		}
		buf = buf[:0]
		flush := func() bool {
			if len(buf) == 0 {
				return true
			}
			rows := uint32(len(buf) / recBytes)
			off, frameBytes, err := sp.groupSpill.WriteFrame(uint32(p), rows, buf)
			if err != nil {
				x.recordSpillErr(err)

				return false
			}
			x.noteSpilled(int64(frameBytes))
			refs = append(refs, pendingRef{
				p:   p,
				ref: spill.ChunkRef{Offset: off, FileID: sp.groupSpillID, RowCount: rows},
				raw: int64(len(buf)),
			})
			buf = buf[:0]

			return true
		}
		var stop bool
		a.twoIntStaged.Chunks(p, func(chunk []int64) {
			if stop || len(chunk) == 0 {
				return
			}
			for at := 0; at < len(chunk); {
				remRecs := (targetChunk - len(buf)) / recBytes
				if remRecs <= 0 {
					if !flush() {
						stop = true

						return
					}
					remRecs = targetChunk / recBytes
				}
				take := min(len(chunk)-at, remRecs*recLen)
				buf = appendTwoIntSliceBytes(buf, chunk[at:at+take])
				at += take
				if len(buf) >= targetChunk {
					if !flush() {
						stop = true

						return
					}
				}
			}
		})
		if !stop {
			flush()
		}
	}
	sp.spillBuf = buf[:0]

	if len(refs) > 0 {
		st.mu.Lock()
		for _, r := range refs {
			st.twoIntDir[r.p] = append(st.twoIntDir[r.p], r.ref)
			st.rawGroupBytes += r.raw
		}
		st.mu.Unlock()
	}

	a.twoIntStaged = nil
	if sp.typedStageArena != nil {
		sp.typedStageArena.Free()
	}
}

// drainTwoIntWorkerToGeneric re-encodes any two-int groups held by a into the
// canonical 18-byte tagged key format in a.staged for generic merge or spill.
func (a *aggWorker) drainTwoIntWorkerToGeneric() {
	var keyBuf [18]byte
	stride := a.stride
	if a.twoIntTable != nil && a.twoIntTable.Len() > 0 {
		base := 0
		for pg := 0; pg < a.twoIntTable.NumPages(); pg++ {
			keys := a.twoIntTable.PageKeys(pg)
			pgN := len(keys) / 2
			for g := 0; g < pgN; g++ {
				key := encodeTwoIntCanonical(keyBuf[:0], keys[2*g], keys[2*g+1])
				var words []int64
				if stride > 0 {
					off := (base + g) * stride
					words = a.twoIntWords[off : off+stride]
				}
				a.stage(keyHash(key), 0, false, key, words)
			}
			base += pgN
		}
	}
	a.releaseTwoIntTable()
	if a.twoIntStaged != nil {
		recLen := a.twoIntStaged.RecLen()
		for p := 0; p < a.twoIntStaged.Partitions(); p++ {
			a.twoIntStaged.Drain(p, func(chunk []int64) {
				for at := 0; at < len(chunk); at += recLen {
					key := encodeTwoIntCanonical(keyBuf[:0], chunk[at], chunk[at+1])
					var words []int64
					if stride > 0 {
						words = chunk[at+2 : at+recLen]
					}
					a.stage(keyHash(key), 0, false, key, words)
				}
			})
		}
		a.twoIntStaged = nil
		if a.sp != nil && a.sp.typedStageArena != nil {
			a.sp.typedStageArena.Free()
		}
	}
}

func encodeTwoIntCanonical(dst []byte, k0, k1 int64) []byte {
	dst = appendKeyInt(dst, k0)
	dst = appendKeyInt(dst, k1)

	return dst
}

// flushTwoIntToGeneric drains all two-int worker, partition, and native-spill
// state into the generic merge/spill pipeline when a block encountered null or
// non-integer keys.
func (x *execution) flushTwoIntToGeneric(ws []*worker) error {
	for _, w := range ws {
		w.agg.drainTwoIntWorkerToGeneric()
	}
	stride := len(x.q.agg.words)
	var keyBuf [18]byte
	if x.twoIntParts != nil && len(ws) > 0 {
		w0 := ws[0]
		for i := range x.twoIntParts {
			tp := &x.twoIntParts[i]
			if tp.table == nil || tp.n == 0 {
				continue
			}
			for pg := 0; pg < tp.table.NumPages(); pg++ {
				keys := tp.table.PageKeys(pg)
				pgN := len(keys) / 2
				var wp []int64
				if stride > 0 {
					wp = tp.wordPages[pg]
				}
				for g := 0; g < pgN; g++ {
					key := encodeTwoIntCanonical(keyBuf[:0], keys[2*g], keys[2*g+1])
					var words []int64
					if stride > 0 {
						words = wp[g*stride : (g+1)*stride]
					}
					w0.agg.stage(keyHash(key), 0, false, key, words)
				}
			}
			tp.release()
		}
	}
	if !x.twoIntSpilling.Load() || x.aggSpill == nil {
		return nil
	}
	// Native two-int spill frames exist on disk while a later block required
	// generic fallback; convert native frames into canonical generic spill frames
	// re-partitioned by the canonical key hash.
	if err := x.enterGroupSpill(); err != nil {
		return err
	}
	st := x.aggSpill
	if err := st.finishAllFiles(); err != nil {
		return err
	}
	for _, w := range ws {
		if w.agg.sp != nil {
			w.agg.sp.groupSpill = nil
		}
	}
	parts := 1 << x.partBits
	f, err := x.spill.Create(x.queryID, spill.OpAgg)
	if err != nil {
		return err
	}
	if err := f.InitHeader(spill.KindAggPartition); err != nil {
		_ = f.Close()

		return err
	}
	fid := st.addFile(f)
	x.noteSpilled(spill.FileHeaderSize)

	recLen := 2 + stride
	targetChunk := x.spillChunkTarget()
	pBufs := make([][]byte, parts)
	flushP := func(p int) error {
		if len(pBufs[p]) == 0 {
			return nil
		}
		off, fb, err := f.WriteFrame(uint32(p), 1, pBufs[p])
		if err != nil {
			return err
		}
		x.noteSpilled(int64(fb))
		st.groupDir[p] = append(st.groupDir[p], spill.ChunkRef{Offset: off, FileID: fid, RowCount: 1})
		st.rawGroupBytes += int64(len(pBufs[p]))
		pBufs[p] = pBufs[p][:0]

		return nil
	}
	var dst, stored, scratch []byte
	var intBuf []int64
	for p := range st.twoIntDir {
		for _, ref := range st.twoIntDir[p] {
			if err := x.check(); err != nil {
				return err
			}
			_, dst, stored, scratch, err = spill.ReadFrameAtScratch(st.files[ref.FileID], ref.Offset, dst, stored, scratch)
			if err != nil {
				return err
			}
			intBuf = decodeTwoIntFrame(intBuf, dst)
			for at := 0; at+recLen <= len(intBuf); at += recLen {
				key := encodeTwoIntCanonical(keyBuf[:0], intBuf[at], intBuf[at+1])
				gh := keyHash(key)
				gp := vec.PartitionOf(gh, x.partBits)
				var words []int64
				if stride > 0 {
					words = intBuf[at+2 : at+recLen]
				}
				pBufs[gp] = appendKeyPartRecord(pBufs[gp], gh, key, words, nil)
				if len(pBufs[gp]) >= targetChunk {
					if err := flushP(gp); err != nil {
						return err
					}
				}
			}
		}
		st.twoIntDir[p] = nil
	}
	for p := range parts {
		if err := flushP(p); err != nil {
			return err
		}
	}
	before := f.BytesWritten()
	if err := f.FinishWrite(); err != nil {
		return err
	}
	x.noteSpilled(f.BytesWritten() - before)
	st.fileFinished[fid] = true

	return nil
}

// finishSpilledTwoIntAggregate merges natively spilled fixed-width two-int
// partitions one at a time across bounded-RAM mergers directly into Int2Table
// and emits via emitTwoInt / emitTwoIntTopK, recursively sub-partitioning any
// skewed partition that exceeds SoftLimit/M.
func (x *execution) finishSpilledTwoIntAggregate(ws []*worker, floats []bool) ([]*sink, error) {
	if err := x.enterTwoIntSpill(); err != nil {
		return nil, err
	}
	if err := forEachChecked(x.ctx, x.budget, len(ws), len(x.workers), func(_, i int) error {
		w := ws[i]
		w.agg.spillTwoInt()
		w.agg.spillTwoIntStagedToDisk()
		w.agg.freeTwoIntWorkerRAM()

		return x.check()
	}); err != nil {
		return nil, err
	}
	st := x.ensureAggSpill()
	// Flush any partition populated concurrently while enterTwoIntSpill ran.
	x.spillMu.Lock()
	flushErr := x.flushInRAMTwoIntPartsLocked(st)
	x.spillMu.Unlock()
	if flushErr != nil {
		return nil, flushErr
	}
	if err := st.finishAllFiles(); err != nil {
		return nil, err
	}

	parts := 1 << x.partBits
	slots := x.mergerSlots(st.rawGroupBytes, parts)
	maxPartMem := x.maxPartitionBytes(slots)

	err := forEachChecked(x.ctx, x.budget, parts, slots, func(slot, p int) error {
		refs := st.twoIntDir[p]
		if len(refs) == 0 {
			return nil
		}
		m := x.merger(slot)

		return m.mergeSpilledTwoIntPartition(x, st.files, refs, floats, maxPartMem, 0)
	})
	if err != nil {
		return nil, err
	}

	var sinks []*sink
	for i := range x.mergers {
		if x.mergers[i].arena != nil {
			sinks = append(sinks, &x.mergers[i].sink)
		}
	}

	return sinks, nil
}

func (m *merger) mergeSpilledTwoIntPartition(
	x *execution,
	files []spill.File,
	refs []spill.ChunkRef,
	floats []bool,
	maxPartMem int64,
	depth int,
) error {
	plan := x.q.agg
	tp := &m.twoIntOwn
	tp.release()
	tp.acct = mem.NewAccount(x.budget, x.op)

	for idx, ref := range refs {
		if err := x.check(); err != nil {
			tp.release()

			return err
		}
		var err error
		_, m.spillDst, m.spillStored, m.spillScratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, m.spillDst, m.spillStored, m.spillScratch)
		if err != nil {
			tp.release()

			return err
		}
		m.spillIntBuf = decodeTwoIntFrame(m.spillIntBuf, m.spillDst)
		if err := tp.merge(plan, m.spillIntBuf, x); err != nil {
			tp.release()

			return err
		}
		if depth < 2 && maxPartMem > 0 && idx+1 < len(refs) && int64(tp.held()) > maxPartMem {
			return m.skewSplitTwoIntPartition(x, files, refs[idx+1:], floats, maxPartMem, depth)
		}
	}
	if tp.n > 0 {
		if err := m.emitTwoInt(x, tp.table, tp.wordPages, floats); err != nil {
			tp.release()

			return err
		}
	}
	tp.release()

	return x.check()
}

func (m *merger) skewSplitTwoIntPartition(
	x *execution,
	files []spill.File,
	remaining []spill.ChunkRef,
	floats []bool,
	maxPartMem int64,
	depth int,
) error {
	plan := x.q.agg
	stride := len(plan.words)
	recLen := 2 + stride
	recBytes := recLen * 8
	shift := uint(24 - 8*depth) // depth 0 -> bits [24..31], depth 1 -> bits [16..23]

	subFile, err := x.spill.Create(x.queryID, spill.OpAgg)
	if err != nil {
		m.twoIntOwn.release()

		return err
	}
	defer subFile.Close()
	if err := subFile.InitHeader(spill.KindAggPartition); err != nil {
		m.twoIntOwn.release()

		return err
	}
	x.noteSpilled(spill.FileHeaderSize)

	var subDir [256][]spill.ChunkRef
	var subBufs [256][]byte
	subFlushTarget := max(recBytes, (8<<10)-((8<<10)%recBytes))
	flushSub := func(sp int) error {
		if len(subBufs[sp]) == 0 {
			return nil
		}
		rows := uint32(len(subBufs[sp]) / recBytes)
		off, frameBytes, err := subFile.WriteFrame(uint32(sp), rows, subBufs[sp])
		if err != nil {
			return err
		}
		x.noteSpilled(int64(frameBytes))
		subDir[sp] = append(subDir[sp], spill.ChunkRef{Offset: off, FileID: 0, RowCount: rows})
		subBufs[sp] = subBufs[sp][:0]

		return nil
	}

	tp := &m.twoIntOwn
	if tp.table != nil && tp.n > 0 {
		for pg := 0; pg < tp.table.NumPages(); pg++ {
			keys := tp.table.PageKeys(pg)
			pgN := len(keys) / 2
			var wp []int64
			if stride > 0 {
				wp = tp.wordPages[pg]
			}
			for g := 0; g < pgN; g++ {
				k0, k1 := keys[2*g], keys[2*g+1]
				sp := int((vec.HashTwoInts(k0, k1) >> shift) & 0xFF)
				var words []int64
				if stride > 0 {
					words = wp[g*stride : (g+1)*stride]
				}
				subBufs[sp] = appendTwoIntRecordBytes(subBufs[sp], k0, k1, words)
				if len(subBufs[sp]) >= subFlushTarget {
					if err := flushSub(sp); err != nil {
						tp.release()

						return err
					}
				}
			}
		}
	}
	tp.release()

	var dst, stored, scratch []byte
	var intBuf []int64
	for _, ref := range remaining {
		if err := x.check(); err != nil {
			return err
		}
		_, dst, stored, scratch, err = spill.ReadFrameAtScratch(files[ref.FileID], ref.Offset, dst, stored, scratch)
		if err != nil {
			return err
		}
		intBuf = decodeTwoIntFrame(intBuf, dst)
		for at := 0; at+recLen <= len(intBuf); at += recLen {
			sp := int((vec.HashTwoInts(intBuf[at], intBuf[at+1]) >> shift) & 0xFF)
			subBufs[sp] = appendTwoIntSliceBytes(subBufs[sp], intBuf[at:at+recLen])
			if len(subBufs[sp]) >= subFlushTarget {
				if err := flushSub(sp); err != nil {
					return err
				}
			}
		}
	}
	for sp := range 256 {
		if err := flushSub(sp); err != nil {
			return err
		}
		subBufs[sp] = nil
	}
	before := subFile.BytesWritten()
	if err := subFile.FinishWrite(); err != nil {
		return err
	}
	x.noteSpilled(subFile.BytesWritten() - before)

	subFiles := []spill.File{subFile}
	for sp := range 256 {
		if len(subDir[sp]) == 0 {
			continue
		}
		if err := m.mergeSpilledTwoIntPartition(x, subFiles, subDir[sp], floats, maxPartMem, depth+1); err != nil {
			return err
		}
	}

	return nil
}

// finishTwoIntAggregate merges and emits pure two-int groups using Int2Table.
// It returns handled=false (after flushing to generic state) only if a worker
// encountered non-int/null keys.
func (x *execution) finishTwoIntAggregate(ws []*worker, floats []bool) ([]*sink, bool, error) {
	if !x.q.twoInt {
		return nil, false, nil
	}
	hasNativeSpill := x.twoIntSpilling.Load()
	hasTwoInt := x.twoIntParts != nil || hasNativeSpill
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
		if err := x.flushTwoIntToGeneric(ws); err != nil {
			return nil, true, err
		}

		return nil, false, nil
	}
	if hasNativeSpill {
		sinks, err := x.finishSpilledTwoIntAggregate(ws, floats)

		return sinks, true, err
	}

	plan := x.q.agg
	stride := len(plan.words)
	slots := len(x.workers)

	if !staged && total <= x.limits.SerialGroups {
		m := x.merger(0)
		if len(ws) == 1 {
			if w := ws[0]; w.agg.twoIntTable != nil && w.agg.twoIntTable.Len() > 0 {
				var flatPages [][]int64
				if stride > 0 {
					numPages := w.agg.twoIntTable.NumPages()
					flatPages = make([][]int64, numPages)
					base := 0
					for pg := 0; pg < numPages; pg++ {
						pgN := len(w.agg.twoIntTable.PageKeys(pg)) / 2
						flatPages[pg] = w.agg.twoIntWords[base*stride : (base+pgN)*stride]
						base += pgN
					}
				}
				if err := m.emitTwoInt(x, w.agg.twoIntTable, flatPages, floats); err != nil {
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
				base := 0
				for pg := 0; pg < w.agg.twoIntTable.NumPages(); pg++ {
					keys := w.agg.twoIntTable.PageKeys(pg)
					pgN := len(keys) / 2
					for g := 0; g < pgN; g++ {
						if g&1023 == 0 {
							if err := x.check(); err != nil {
								return nil, true, err
							}
						}
						id, isNew := own.table.ID(keys[2*g], keys[2*g+1])
						if isNew {
							own.n++
							if stride > 0 {
								off := (base + g) * stride
								own.appendWords(id, stride, w.agg.twoIntWords[off:off+stride])
							}
						} else if stride > 0 {
							off := (base + g) * stride
							wp := own.wordPages[id>>vec.Int2PageShift]
							dstOff := (id & vec.Int2PageMask) * stride
							plan.mergeWords(wp[dstOff:dstOff+stride], w.agg.twoIntWords[off:off+stride])
						}
					}
					base += pgN
				}
			}
			if own.n > 0 {
				if err := m.emitTwoInt(x, own.table, own.wordPages, floats); err != nil {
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
		// If tail spillTwoInt pushed the query over SoftLimit, finish on the
		// native spilled path so peak RAM stays bounded to one partition per merger.
		if x.twoIntSpilling.Load() {
			sinks, err := x.finishSpilledTwoIntAggregate(ws, floats)

			return sinks, true, err
		}
		maxPartMem := x.maxPartitionBytes(slots)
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
						if cold {
							tp.release()
						}

						return mergeErr
					}
				}
			}
			if tp.n > 0 {
				if err := m.emitTwoInt(x, tp.table, tp.wordPages, floats); err != nil {
					if cold {
						tp.release()
					}

					return err
				}
			}
			if cold || (maxPartMem > 0 && int64(tp.held()) > maxPartMem/2) {
				tp.release()
			}

			return x.check()
		})
		if err != nil {
			return nil, true, err
		}
		for _, w := range ws {
			w.agg.freeTwoIntWorkerRAM()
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

// emitTwoInt emits groups from a paged Int2Table and wordPages into m.sink.
func (m *merger) emitTwoInt(x *execution, table *vec.Int2Table, wordPages [][]int64, floats []bool) error {
	if table.Len() == 0 {
		return nil
	}
	if m.sink.top.k > 0 {
		if spec, ok := resolveTwoIntTopKFilter(x.q); ok {
			return m.emitTwoIntTopK(x, table, wordPages, floats, spec)
		}
	}
	stride := len(x.q.agg.words)
	for pg := 0; pg < table.NumPages(); pg++ {
		if err := x.check(); err != nil {
			return err
		}
		keys := table.PageKeys(pg)
		cnt := len(keys) / 2
		if cnt == 0 {
			continue
		}
		var subWords []int64
		if stride > 0 {
			subWords = wordPages[pg]
		}
		if err := m.emitTwoIntSlice(x, keys, subWords, floats, cnt); err != nil {
			return err
		}
	}

	return nil
}

// emitTwoIntTopK pre-filters groups in registers using (count, k0, k1) against
// the current top-K heap root so losing groups never compute SUM/AVG columns.
func (m *merger) emitTwoIntTopK(x *execution, table *vec.Int2Table, wordPages [][]int64, floats []bool, spec twoIntTopKFilter) error {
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
	for pg := 0; pg < table.NumPages(); pg++ {
		keys := table.PageKeys(pg)
		pgN := len(keys) / 2
		words := wordPages[pg]
		for g := 0; g < pgN; g++ {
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
