package exec

import (
	"cmp"
	"context"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// groupWordParts tracks parts and individual blocks already settled by
// countGroupWords before snap.Scan opens blocks. Keyed by stable part CacheID
// so evicted and remapped pooled parts are still recognized.
type groupWordParts struct {
	whole        map[uint64]struct{}
	blockBitmaps map[uint64][]uint64
	allDone      bool

	blocks         int64
	skippedByTime  int64
	skippedByToken int64
	skippedAsEmpty int64
	skippedByStats int64
	byDirectory    int64
	wordsByList    int64
	blocksMatched  int64
	rowsMatched    int64
}

func (g *groupWordParts) skip(p *part.Part, blk int) bool {
	if g == nil {
		return false
	}
	id := p.CacheID()
	if g.whole != nil {
		if _, ok := g.whole[id]; ok {
			return true
		}
	}
	if g.blockBitmaps != nil {
		if bm := g.blockBitmaps[id]; bm != nil {
			word := blk >> 6

			return word < len(bm) && bm[word]&(uint64(1)<<(uint(blk)&63)) != 0
		}
	}

	return false
}

// groupWordPlan describes a single-column boolean word filter eligible for
// blockless group-batch counting over GroupWordDirs and GroupWordLists.
type groupWordPlan struct {
	root        *pred
	pathIdx     int
	pathName    string
	lo, hi      int64
	hasAnyKind  bool
	hasNonASCII bool
}

func planGroupWordCount(q *query) (*groupWordPlan, bool) {
	ap := q.agg
	if ap == nil || !ap.rowsOnly || len(ap.keys) != 0 {
		return nil, false
	}
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	filter := q.filter
	if q.cut != nil {
		lo, hi = q.cut.lo, q.cut.hi
		filter = q.cut.untimed
	}
	if filter == nil {
		return nil, false
	}
	plan := &groupWordPlan{
		root:    filter,
		pathIdx: -1,
		lo:      lo,
		hi:      hi,
	}
	if !plan.collect(filter) || plan.pathIdx < 0 {
		return nil, false
	}
	plan.pathName = q.paths[plan.pathIdx]

	return plan, true
}

func (p *groupWordPlan) collect(n *pred) bool {
	if n == nil {
		return false
	}
	switch n.kind {
	case predStr:
		if !n.exact && !n.prefixed && !n.wordPat {
			return false
		}
		if p.pathIdx < 0 {
			p.pathIdx = n.path
		} else if p.pathIdx != n.path {
			return false
		}
		if n.lowerFallback != nil {
			if n.lowerAnyKind {
				p.hasAnyKind = true
			}
			if !n.lowerASCIISafe {
				p.hasNonASCII = true
			}
		}

		return true
	case predNot:
		if len(n.args) != 1 {
			return false
		}
		if n.within && p.pathIdx >= 0 && n.path != p.pathIdx {
			return false
		}
		ok := p.collect(n.args[0])
		if ok && n.within && n.path != p.pathIdx {
			return false
		}

		return ok
	case predAnd, predOr, predAtLeast:
		if len(n.args) == 0 {
			return false
		}
		for _, a := range n.args {
			if !p.collect(a) {
				return false
			}
		}

		return true
	default:
		return false
	}
}

// countGroupWords evaluates ungrouped COUNT(*) queries with single-column
// boolean word filters in parallel across filter groups directly from
// GroupWordDirs and GroupWordLists without calling OpenBlock. Any unindexed,
// boundary-time, dict-list, or unsettled block is left for snap.Scan.
func (x *execution) countGroupWords(ctx context.Context, snap *colstore.Snapshot, counted *countedParts, rp *reusePlan, workers int) (*groupWordParts, error) {
	if x.shared != nil || x.scanText || snap.HasKeyFilter() {
		return nil, nil
	}
	// Preserve ResultCache hit/population semantics when result reuse is active.
	if rp != nil && (len(rp.hits) > 0 || len(rp.missed) > 0) {
		return nil, nil
	}
	plan, ok := planGroupWordCount(x.q)
	if !ok {
		return nil, nil
	}
	// When a leaf requires non-ASCII lowerFallback checking on raw text, stay
	// on the standard block path so non-ASCII bytes are checked directly.
	if plan.hasNonASCII {
		return nil, nil
	}

	parts := snap.Parts()
	if len(parts) == 0 {
		return nil, nil
	}

	type groupJob struct {
		partIdx  int
		h        *colstore.Handle
		pathID   uint32
		groupIdx int
		startBlk int
		endBlk   int
		empty    *part.Misses
	}

	var jobs []groupJob
	partHasJob := make([]bool, len(parts))
	partAllCovered := make([]bool, len(parts))
	partSettledBM := make([][]uint64, len(parts))
	partUnsettled := make([]atomic.Int32, len(parts))
	allDone := true
	var outOfRangeTimeSkips int64

	q := x.q
	cond := x.condition

	for pi, h := range parts {
		if err := x.check(); err != nil {
			return nil, err
		}
		numBlocks := h.MetaNumBlocks()
		if h.MetaRows() == 0 || numBlocks == 0 {
			continue
		}
		if counted != nil && counted.skipID(h.MetaCacheID(), 0) {
			continue
		}
		hMinT, hMaxT := h.MetaTimeBounds()
		if plan.lo > plan.hi || hMaxT < plan.lo || hMinT > plan.hi {
			outOfRangeTimeSkips += int64(numBlocks)

			continue
		}
		if h.Transient || h.MetaHasRest() {
			allDone = false

			continue
		}
		pathID, hasPath := h.MetaPathID(plan.pathName)
		if !hasPath {
			allDone = false

			continue
		}
		if plan.hasAnyKind {
			kinds, known := h.MetaCachedKinds(pathID)
			if !known || kinds&kindBit(vec.KindVariant) != 0 {
				allDone = false

				continue
			}
		}

		p, lease, err := snap.PinPart(ctx, h)
		if err != nil {
			allDone = false

			continue
		}
		if p.HasRest() || !p.HasGroupWordIndex() || p.NoWords(pathID) {
			lease.Release()
			allDone = false

			continue
		}
		if plan.hasAnyKind {
			kinds, known := p.CachedKinds(pathID)
			if !known || kinds&kindBit(vec.KindVariant) != 0 {
				lease.Release()
				allDone = false

				continue
			}
		}

		var empty *part.Misses
		if cond != "" {
			empty = p.Misses(cond)
		}

		nGroups := p.NumGroups()
		groupCount := 0
		coveredBlocks := 0
		for gi := range nGroups {
			if !p.GroupWordColExists(gi, pathID) {
				continue
			}
			sBlk, eBlk := p.GroupBlockRange(gi)
			if sBlk >= eBlk {
				continue
			}
			jobs = append(jobs, groupJob{
				partIdx:  pi,
				h:        h,
				pathID:   pathID,
				groupIdx: gi,
				startBlk: sBlk,
				endBlk:   eBlk,
				empty:    empty,
			})
			groupCount++
			coveredBlocks += eBlk - sBlk
		}
		lease.Release()
		if groupCount == 0 {
			allDone = false

			continue
		}
		partHasJob[pi] = true
		partAllCovered[pi] = coveredBlocks == numBlocks
		if !partAllCovered[pi] {
			allDone = false
		}
		partSettledBM[pi] = make([]uint64, vec.BitmapWords(numBlocks))
	}

	if len(jobs) == 0 {
		return nil, nil
	}

	// Subdivide large filter-group jobs when fewer groups exist than 2*workers
	// so time-windowed or small-part queries keep all workers busy.
	targetJobs := max(workers*4, 1)
	if workers > 1 && len(jobs) < targetJobs {
		totalBlks := 0
		for i := range jobs {
			totalBlks += jobs[i].endBlk - jobs[i].startBlk
		}
		chunk := max(8, (totalBlks+targetJobs-1)/targetJobs)
		if totalBlks > chunk {
			split := make([]groupJob, 0, targetJobs+len(jobs))
			for i := range jobs {
				j := jobs[i]
				for s := j.startBlk; s < j.endBlk; s += chunk {
					sub := j
					sub.startBlk = s
					sub.endBlk = min(s+chunk, j.endBlk)
					split = append(split, sub)
				}
			}
			jobs = split
		}
	}

	nWorkers := min(max(workers, 1), len(jobs))
	type workerTotals struct {
		blocks         int64
		skippedByTime  int64
		skippedByToken int64
		skippedAsEmpty int64
		skippedByStats int64
		byDirectory    int64
		wordsByList    int64
		blocksMatched  int64
		rowsMatched    int64
	}
	totals := make([]workerTotals, nWorkers)
	var nextJob atomic.Int64
	var firstErr atomic.Pointer[error]
	recordErr := func(err error) {
		if err != nil {
			e := err
			firstErr.CompareAndSwap(nil, &e)
		}
	}
	var wg sync.WaitGroup
	var panics panicerr.Group

	runWorker := func(wi int) {
		gw := getGroupWordWorker()
		defer putGroupWordWorker(gw)
		cursor := &gw.cursor
		fc := &gw.fc
		wx := &gw.wx
		ev := &gw.ev
		ev.init(plan, q.probes+1)
		var lastH *colstore.Handle
		var lastPart *part.Part
		var lastLease colstore.PartLease
		defer func() { lastLease.Release() }()
		lastGroup := -1
		var t workerTotals

		for {
			if firstErr.Load() != nil || x.check() != nil {
				break
			}
			idx := int(nextJob.Add(1) - 1)
			if idx >= len(jobs) {
				break
			}
			job := &jobs[idx]
			if job.h != lastH {
				lastLease.Release()
				p, lease, perr := snap.PinPart(ctx, job.h)
				if perr != nil {
					recordErr(perr)

					break
				}
				lastH = job.h
				lastPart = p
				lastLease = lease
				fc.Reset(p, ctx)
				lastGroup = -1
			}
			p := lastPart
			if job.groupIdx != lastGroup {
				ok, err := cursor.Init(ctx, p, job.groupIdx, job.pathID)
				if err != nil {
					recordErr(err)

					break
				}
				if !ok {
					partUnsettled[job.partIdx].Add(int32(job.endBlk - job.startBlk))

					continue
				}
				lastGroup = job.groupIdx
			}

			bm := partSettledBM[job.partIdx]
			unsettled := int32(0)
		blockLoop:
			for blk := job.startBlk; blk < job.endBlk; blk++ {
				if blk&63 == 0 {
					if firstErr.Load() != nil || x.check() != nil {
						break blockLoop
					}
				}
				rows, bMinT, bMaxT := p.BlockStats(blk)
				if bMaxT < plan.lo || bMinT > plan.hi {
					t.skippedByTime++
					setBitAtomic(bm, blk)

					continue
				}
				if bMinT < plan.lo || bMaxT > plan.hi {
					unsettled++

					continue
				}
				if job.empty != nil && job.empty.Has(blk) {
					t.skippedAsEmpty++
					setBitAtomic(bm, blk)

					continue
				}
				may, ferr := fcMayHoldSinglePath(fc, p, blk, job.pathID, &q.opts)
				if ferr != nil {
					recordErr(ferr)

					break blockLoop
				}
				if !may {
					t.skippedByToken++
					setBitAtomic(bm, blk)

					continue
				}

				status, blkRows, ref, berr := cursor.BindBlock(blk, wx)
				if berr != nil {
					recordErr(berr)

					break blockLoop
				}
				if status == part.GroupBlockFallback {
					unsettled++

					continue
				}
				if blkRows != rows {
					rows = blkRows
				}
				gw.ref = ref

				var matched int
				var settled bool
				var usedLists int64
				var usedDir bool
				switch status {
				case part.GroupBlockAbsent:
					matched, settled = ev.evalAbsent(rows), true
				case part.GroupBlockConst:
					matched, settled = ev.evalConst(gw.ref.ConstBytes(), gw.ref.Count, rows)
				case part.GroupBlockIndexed:
					matched, settled, usedDir, usedLists, berr = ev.evalIndexed(wx, &gw.ref, rows)
					if berr != nil {
						recordErr(berr)

						break blockLoop
					}
				}
				if !settled {
					unsettled++

					continue
				}

				t.blocks++
				t.wordsByList += usedLists
				if usedDir {
					t.byDirectory++
				}
				if matched == 0 {
					if !usedDir && usedLists == ev.emptyLists {
						t.skippedByStats++
					}
					if job.empty != nil {
						job.empty.Add(blk)
					}
				} else {
					t.blocksMatched++
					t.rowsMatched += int64(matched)
				}
				setBitAtomic(bm, blk)
			}
			if unsettled > 0 {
				partUnsettled[job.partIdx].Add(unsettled)
			}
		}
		totals[wi] = t
	}

	for wi := 1; wi < nWorkers; wi++ {
		id := wi
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer panics.Recover(nil)
			runWorker(id)
		}()
	}
	runWorker(0)
	wg.Wait()
	if err := panics.Err(); err != nil {
		panic(err)
	}
	if ep := firstErr.Load(); ep != nil {
		return nil, *ep
	}
	if err := x.check(); err != nil {
		return nil, err
	}

	gw := &groupWordParts{}
	for wi := range nWorkers {
		t := &totals[wi]
		gw.blocks += t.blocks
		gw.skippedByTime += t.skippedByTime
		gw.skippedByToken += t.skippedByToken
		gw.skippedAsEmpty += t.skippedAsEmpty
		gw.skippedByStats += t.skippedByStats
		gw.byDirectory += t.byDirectory
		gw.wordsByList += t.wordsByList
		gw.blocksMatched += t.blocksMatched
		gw.rowsMatched += t.rowsMatched
	}

	for pi, h := range parts {
		if !partHasJob[pi] {
			continue
		}
		pid := h.MetaCacheID()
		if partAllCovered[pi] && partUnsettled[pi].Load() == 0 {
			if gw.whole == nil {
				gw.whole = make(map[uint64]struct{}, len(parts))
			}
			gw.whole[pid] = struct{}{}
		} else {
			allDone = false
			if gw.blockBitmaps == nil {
				gw.blockBitmaps = make(map[uint64][]uint64, len(parts))
			}
			gw.blockBitmaps[pid] = partSettledBM[pi]
		}
	}
	gw.allDone = allDone
	if allDone {
		gw.skippedByTime += outOfRangeTimeSkips
	}

	if gw.whole == nil && gw.blockBitmaps == nil {
		return nil, nil
	}

	w := x.workers[0]
	if w == nil {
		w = newWorker(x)
		x.workers[0] = w
	}
	if gw.rowsMatched > 0 && w.agg.plan.rows >= 0 {
		w.agg.words[w.agg.plan.rows] += gw.rowsMatched
	}
	w.undecoded += gw.skippedByStats
	w.byDirectory += gw.byDirectory
	w.wordsByList += gw.wordsByList
	w.blocks += gw.blocksMatched
	w.matched += gw.rowsMatched

	return gw, nil
}

// setBitAtomic marks bit blk in a per-part bitmap shared by disjoint filter
// group jobs; adjacent groups can share a 64-bit word at a 64-block boundary.
func setBitAtomic(bm []uint64, blk int) {
	// Groups are contiguous block runs; two groups can straddle one uint64 word.
	// Use atomic OR on the word pointer via sync/atomic.Uint64 overlay.
	word := blk >> 6
	bit := uint64(1) << (uint(blk) & 63)
	// Safe: Go guarantees slice elements of []uint64 are 8-byte aligned.
	atomicOrUint64(&bm[word], bit)
}

func atomicOrUint64(addr *uint64, mask uint64) {
	for {
		old := atomic.LoadUint64(addr)
		if old&mask == mask || atomic.CompareAndSwapUint64(addr, old, old|mask) {
			return
		}
	}
}

// fcMayHoldSinglePath evaluates ScanOptions token pushdown (Tokens,
// ColumnTokens, and Either) against block blk for the single string column
// pathID using fc.
func fcMayHoldSinglePath(fc *part.FilterCursor, p *part.Part, blk int, pathID uint32, opts *colstore.ScanOptions) (bool, error) {
	if p.FilterBytes() == 0 {
		return true, nil
	}
	if len(opts.Tokens) > 0 {
		may, err := fc.MayContainTokens(blk, opts.Tokens)
		if err != nil || !may {
			return may, err
		}
	}
	for i := range opts.ColumnTokens {
		may, err := fcMayHoldSet(fc, blk, pathID, &opts.ColumnTokens[i])
		if err != nil || !may {
			return may, err
		}
	}
	for i := range opts.Either {
		may, err := fcMayHoldTest(fc, blk, pathID, &opts.Either[i])
		if err != nil || !may {
			return may, err
		}
	}

	return true, nil
}

func fcMayHoldSet(fc *part.FilterCursor, blk int, pathID uint32, set *colstore.ColumnTokens) (bool, error) {
	if set.Any {
		if len(set.Hashes) == 0 {
			return true, nil
		}

		return fc.MayContainAnyTokenIn(blk, pathID, vec.KindString, set.Hashes)
	}
	fp := part.FilterProbe{
		Hashes:   set.Hashes,
		Prefixes: set.Prefixes,
		Ngrams:   set.Ngrams,
		Chars:    set.Chars,
	}
	if fp.Empty() {
		return true, nil
	}

	return fc.MayContainProbeIn(blk, pathID, vec.KindString, fp)
}

func fcMayHoldTest(fc *part.FilterCursor, blk int, pathID uint32, test *colstore.TokenTest) (bool, error) {
	if len(test.Args) == 0 {
		return fcMayHoldSet(fc, blk, pathID, &test.Set)
	}
	if !test.Or {
		for i := range test.Args {
			may, err := fcMayHoldTest(fc, blk, pathID, &test.Args[i])
			if err != nil || !may {
				return may, err
			}
		}

		return true, nil
	}
	need := max(test.Need, 1)
	if len(test.Args) < need {
		return false, nil
	}
	hits := 0
	for i := range test.Args {
		may, err := fcMayHoldTest(fc, blk, pathID, &test.Args[i])
		if err != nil {
			return true, err
		}
		if may {
			hits++
			if hits >= need {
				return true, nil
			}
		}
		if hits+(len(test.Args)-i-1) < need {
			return false, nil
		}
	}

	return false, nil
}

// Leaf directory resolution states inside groupWordEval.
type gwState uint8

const (
	gwUnsettled gwState = iota
	gwNone
	gwAll
	gwSingle    // 1 word ID in id
	gwRange     // prefix [lo, hi), hi-lo >= 2
	gwIDs       // pattern ids[from:to], len >= 2
	gwNotSingle // NOT(single word ID); within tracks field negation
	gwExpr      // general multi-term node requiring posting-list evaluation
)

type gwVal struct {
	state  gwState
	id     int
	lo, hi int // range or slice [lo:hi] into ev.ids
	within bool
	node   *pred
}

type groupWordWorker struct {
	cursor part.GroupWordCursor
	fc     part.FilterCursor
	wx     part.WordIndex
	ref    part.ColumnRef
	ev     groupWordEval
}

var groupWordWorkerPool = sync.Pool{
	New: func() any { return new(groupWordWorker) },
}

func getGroupWordWorker() *groupWordWorker {
	return groupWordWorkerPool.Get().(*groupWordWorker)
}

func putGroupWordWorker(gw *groupWordWorker) {
	gw.cursor.Close()
	gw.fc.Close()
	gw.wx.Release()
	gw.ref = part.ColumnRef{}
	gw.ev.plan = nil
	groupWordWorkerPool.Put(gw)
}

// groupWordEval holds reusable per-worker scratch for evaluating a boolean
// word filter over one block's WordIndex.
type groupWordEval struct {
	plan       *groupWordPlan
	ids        []int
	leafVal    []gwVal
	leafGen    []uint32
	gen        uint32
	bm         [8]vec.Bitmap // reusable bitmaps per recursion depth (row or group space)
	counts     [8][]uint8    // reusable per-row / per-group hit counts per recursion depth
	lists      int64         // posting-list leaves evaluated in current block
	emptyLists int64         // prefix/pattern leaves settled empty from WordIndex directory
}

func (ev *groupWordEval) init(plan *groupWordPlan, probes int) {
	ev.plan = plan
	if cap(ev.leafVal) < probes {
		ev.leafVal = make([]gwVal, probes)
		ev.leafGen = make([]uint32, probes)
		ev.gen = 0
	}
	ev.leafVal = ev.leafVal[:probes]
	ev.leafGen = ev.leafGen[:probes]
}

func (ev *groupWordEval) nextBlock() {
	ev.gen++
	if ev.gen == 0 {
		clear(ev.leafGen)
		ev.gen = 1
	}
}

func (ev *groupWordEval) evalAbsent(rows int) int {
	if evalNodeAbsent(ev.plan.root) {
		return rows
	}

	return 0
}

func evalNodeAbsent(p *pred) bool {
	switch p.kind {
	case predStr:
		return false
	case predNot:
		if p.within {
			return false
		}

		return !evalNodeAbsent(p.args[0])
	case predAnd:
		for _, a := range p.args {
			if !evalNodeAbsent(a) {
				return false
			}
		}

		return true
	case predOr:
		for _, a := range p.args {
			if evalNodeAbsent(a) {
				return true
			}
		}

		return false
	case predAtLeast:
		hits := 0
		for _, a := range p.args {
			if evalNodeAbsent(a) {
				hits++
				if hits >= p.need {
					return true
				}
			}
		}

		return false
	}

	return false
}

func (ev *groupWordEval) evalConst(val []byte, count, rows int) (int, bool) {
	present := evalNodeConst(ev.plan.root, val)
	absent := evalNodeAbsent(ev.plan.root)
	n := 0
	if present {
		n += count
	}
	if absent {
		n += rows - count
	}

	return n, true
}

func evalNodeConst(p *pred, val []byte) bool {
	switch p.kind {
	case predStr:
		return p.test(val)
	case predNot:
		return !evalNodeConst(p.args[0], val)
	case predAnd:
		for _, a := range p.args {
			if !evalNodeConst(a, val) {
				return false
			}
		}

		return true
	case predOr:
		for _, a := range p.args {
			if evalNodeConst(a, val) {
				return true
			}
		}

		return false
	case predAtLeast:
		hits := 0
		for _, a := range p.args {
			if evalNodeConst(a, val) {
				hits++
				if hits >= p.need {
					return true
				}
			}
		}

		return false
	}

	return false
}

// evalIndexed evaluates ev.plan.root over wx. Returns (matchedRows, settled,
// usedDirectoryOnly, usedListCount, err).
func (ev *groupWordEval) evalIndexed(wx *part.WordIndex, ref *part.ColumnRef, rows int) (int, bool, bool, int64, error) {
	ev.ids = ev.ids[:0]
	ev.lists = 0
	ev.emptyLists = 0
	ev.nextBlock()

	// Phase 1: Pure directory resolution + algebraic reduction (0 posting lists!).
	v := ev.reduce(ev.plan.root, wx, ref, rows, false)
	switch v.state {
	case gwUnsettled:
		return 0, false, false, 0, nil
	case gwNone:
		usedDir := ev.plan.root.kind == predStr && ev.plan.root.exact
		return 0, true, usedDir, ev.emptyLists, nil
	case gwAll:
		return rows, true, true, 0, nil
	case gwSingle:
		return wx.Rows(v.id), true, true, 0, nil
	case gwNotSingle:
		base := rows
		if v.within {
			base = ref.Count
		}
		n := wx.Rows(v.id)
		if n > base {
			return 0, false, false, 0, part.ErrCorrupt
		}

		return base - n, true, true, 0, nil
	}

	// Phase 3: Posting-list evaluation requires flat WordIndex (!wx.Entries()).
	if wx.Entries() {
		return 0, false, false, 0, nil
	}

	// Fast path for flat/grouped single prefix or single pattern leaf.
	if wx.IsGrouped() {
		// In group-ID space, group 0 holds rows with no listed words (both
		// absent rows and present strings lacking listed words). If the query
		// has a top-level NOT(within) on a sparse block, fall back so presence
		// is applied accurately.
		nGroups := wx.Groups()
		if ref.Count < rows && hasUnsafeWithinNot(ev.plan.root, ev.plan.pathIdx) {
			return 0, false, false, 0, nil
		}
		dst := ev.bitmap(0, nGroups)
		clear(dst)
		ok, err := ev.evalBitmap(ev.plan.root, wx, ref, rows, true, nGroups, dst, 0)
		if err != nil || !ok {
			return 0, false, false, 0, err
		}
		n, err := wx.CountGroupBitmap(dst)
		if err != nil {
			return 0, false, false, 0, err
		}

		return n, true, false, ev.lists, nil
	}

	if ref.Count < rows && hasUnsafeWithinNot(ev.plan.root, ev.plan.pathIdx) {
		return 0, false, false, 0, nil
	}
	dst := ev.bitmap(0, rows)
	clear(dst)
	ok, err := ev.evalBitmap(ev.plan.root, wx, ref, rows, false, rows, dst, 0)
	if err != nil || !ok {
		return 0, false, false, 0, err
	}

	return dst.Count(), true, false, ev.lists, nil
}

func (ev *groupWordEval) countBuf(depth, universe int) []uint8 {
	if depth >= len(ev.counts) {
		return make([]uint8, universe)
	}
	if cap(ev.counts[depth]) < universe {
		ev.counts[depth] = make([]uint8, universe)
	}
	ev.counts[depth] = ev.counts[depth][:universe]

	return ev.counts[depth]
}

func (ev *groupWordEval) bitmap(depth, universe int) vec.Bitmap {
	words := vec.BitmapWords(universe)
	if depth >= len(ev.bm) {
		return make(vec.Bitmap, words)
	}
	if cap(ev.bm[depth]) < words {
		ev.bm[depth] = make(vec.Bitmap, words)
	}
	ev.bm[depth] = ev.bm[depth][:words]

	return ev.bm[depth]
}

// reduce resolves leaves against wx's directory and algebraically simplifies p
// without decompressing any posting lists.
func (ev *groupWordEval) reduce(p *pred, wx *part.WordIndex, ref *part.ColumnRef, rows int, hasPosSibling bool) gwVal {
	switch p.kind {
	case predStr:
		return ev.resolveLeaf(p, wx, ref, rows)
	case predNot:
		c := ev.reduce(p.args[0], wx, ref, rows, false)
		switch c.state {
		case gwUnsettled:
			return gwVal{state: gwUnsettled}
		case gwAll:
			return gwVal{state: gwNone}
		case gwNone:
			if !p.within || ref.Count == rows || hasPosSibling {
				return gwVal{state: gwAll}
			}

			return gwVal{state: gwUnsettled}
		case gwSingle:
			return gwVal{state: gwNotSingle, id: c.id, within: p.within && !hasPosSibling}
		default:
			return gwVal{state: gwExpr, node: p}
		}
	case predOr:
		var live gwVal
		liveCount := 0
		for _, a := range p.args {
			v := ev.reduce(a, wx, ref, rows, false)
			switch v.state {
			case gwUnsettled:
				return gwVal{state: gwUnsettled}
			case gwAll:
				return gwVal{state: gwAll}
			case gwNone:
				continue
			default:
				if liveCount == 0 {
					live = v
				} else if liveCount == 1 && live.state == gwSingle && v.state == gwSingle && live.id == v.id {
					continue
				}
				liveCount++
			}
		}
		if liveCount == 0 {
			return gwVal{state: gwNone}
		}
		if liveCount == 1 {
			return live
		}

		return gwVal{state: gwExpr, node: p}
	case predAnd:
		// First check if any positive sibling exists (so NOT(within) knows
		// present rows are guaranteed).
		posSib := hasPosSibling
		if !posSib {
			for _, a := range p.args {
				if guaranteedPresentOnPath(a, ev.plan.pathIdx) {
					posSib = true

					break
				}
			}
		}
		var live gwVal
		liveCount := 0
		for _, a := range p.args {
			v := ev.reduce(a, wx, ref, rows, posSib)
			switch v.state {
			case gwNone:
				return gwVal{state: gwNone}
			case gwUnsettled:
				return gwVal{state: gwUnsettled}
			case gwAll:
				continue
			default:
				if liveCount == 0 {
					live = v
				} else if liveCount == 1 && live.state == gwSingle && v.state == gwSingle && live.id == v.id {
					continue
				}
				liveCount++
			}
		}
		if liveCount == 0 {
			return gwVal{state: gwAll}
		}
		if liveCount == 1 {
			return live
		}

		return gwVal{state: gwExpr, node: p}
	case predAtLeast:
		need := p.need
		open := 0
		var live gwVal
		for _, a := range p.args {
			v := ev.reduce(a, wx, ref, rows, false)
			switch v.state {
			case gwUnsettled:
				return gwVal{state: gwUnsettled}
			case gwAll:
				need--
			case gwNone:
				continue
			default:
				if open == 0 {
					live = v
				}
				open++
			}
		}
		if need <= 0 {
			return gwVal{state: gwAll}
		}
		if open < need {
			return gwVal{state: gwNone}
		}
		if open == 1 && need == 1 {
			return live
		}

		return gwVal{state: gwExpr, node: p}
	}

	return gwVal{state: gwUnsettled}
}

func (ev *groupWordEval) resolveLeaf(p *pred, wx *part.WordIndex, ref *part.ColumnRef, rows int) gwVal {
	if p.probe > 0 && p.probe < len(ev.leafGen) && ev.leafGen[p.probe] == ev.gen {
		return ev.leafVal[p.probe]
	}
	v := ev.resolveLeafUncached(p, wx, ref, rows)
	if p.probe > 0 && p.probe < len(ev.leafGen) {
		ev.leafVal[p.probe] = v
		ev.leafGen[p.probe] = ev.gen
	}

	return v
}

func (ev *groupWordEval) resolveLeafUncached(p *pred, wx *part.WordIndex, ref *part.ColumnRef, rows int) gwVal {
	switch {
	case p.exact:
		id, ok := wx.Find(p.word)
		if !ok {
			if wx.CanSettlePrefix(p.word) {
				return gwVal{state: gwNone}
			}

			return gwVal{state: gwUnsettled}
		}
		if wx.Rows(id) == rows {
			return gwVal{state: gwAll}
		}

		return gwVal{state: gwSingle, id: id}
	case p.prefixed:
		if !wx.CanSettlePrefix(p.prefix) {
			return gwVal{state: gwUnsettled}
		}
		lo, hi := wx.FindPrefix(p.prefix)
		if lo == hi {
			ev.emptyLists++

			return gwVal{state: gwNone}
		}
		if p.prefixIK && wx.HasNonASCIIWord(lo, hi) {
			return gwVal{state: gwUnsettled}
		}
		if !prefixUseLists(wx, ref, lo, hi) {
			return gwVal{state: gwUnsettled}
		}
		if hi-lo == 1 {
			if wx.Rows(lo) == rows {
				return gwVal{state: gwAll}
			}

			return gwVal{state: gwSingle, id: lo}
		}
		for i := lo; i < hi; i++ {
			if wx.Rows(i) == rows {
				return gwVal{state: gwAll}
			}
		}

		return gwVal{state: gwRange, lo: lo, hi: hi}
	case p.wordPat:
		if !wx.CanSettlePattern(&p.pat) {
			return gwVal{state: gwUnsettled}
		}
		from := len(ev.ids)
		ids, sawNonASCII := wx.AppendMatchingWordsChecked(ev.ids, &p.pat)
		ev.ids = ids
		matched := ids[from:]
		if p.wordPatIK && sawNonASCII {
			ev.ids = ev.ids[:from]

			return gwVal{state: gwUnsettled}
		}
		if len(matched) == 0 {
			ev.emptyLists++

			return gwVal{state: gwNone}
		}
		if !patUseLists(wx, ref, matched) {
			ev.ids = ev.ids[:from]

			return gwVal{state: gwUnsettled}
		}
		if len(matched) == 1 {
			id := matched[0]
			ev.ids = ev.ids[:from]
			if wx.Rows(id) == rows {
				return gwVal{state: gwAll}
			}

			return gwVal{state: gwSingle, id: id}
		}
		for _, id := range matched {
			if wx.Rows(id) == rows {
				ev.ids = ev.ids[:from]

				return gwVal{state: gwAll}
			}
		}

		return gwVal{state: gwIDs, lo: from, hi: len(ev.ids)}
	}

	return gwVal{state: gwUnsettled}
}

// evalBitmap populates dst (assumed cleared on entry, sized for universe) with
// the matching row or group bits of p. Returns (ok, err).
func (ev *groupWordEval) evalBitmap(p *pred, wx *part.WordIndex, ref *part.ColumnRef, rows int, grouped bool, universe int, dst vec.Bitmap, depth int) (bool, error) {
	switch p.kind {
	case predStr:
		v := ev.resolveLeaf(p, wx, ref, rows)
		switch v.state {
		case gwUnsettled:
			return false, nil
		case gwNone:
			return true, nil
		case gwAll:
			dst.SetAll(universe)

			return true, nil
		case gwSingle:
			ev.lists++
			var one [1]int
			one[0] = v.id
			if grouped {
				return true, wx.OrWordsToGroups(one[:], dst)
			}

			return true, wx.OrWords(one[:], dst)
		case gwRange:
			ev.lists++
			if grouped {
				return true, wx.OrRangeToGroups(v.lo, v.hi, dst)
			}

			return true, wx.OrRange(v.lo, v.hi, dst)
		case gwIDs:
			ev.lists++
			if grouped {
				return true, wx.OrWordsToGroups(ev.ids[v.lo:v.hi], dst)
			}

			return true, wx.OrWords(ev.ids[v.lo:v.hi], dst)
		}

		return false, nil

	case predNot:
		ok, err := ev.evalBitmap(p.args[0], wx, ref, rows, grouped, universe, dst, depth)
		if err != nil || !ok {
			return ok, err
		}
		invertBitmap(dst, universe)

		return true, nil

	case predOr:
		return ev.evalOrArgs(p.args, wx, ref, rows, grouped, universe, dst, depth)

	case predAnd:
		return ev.evalAndArgs(p.args, wx, ref, rows, grouped, universe, dst, depth)

	case predAtLeast:
		need := p.need
		var liveBuf [16]*pred
		live := liveBuf[:0]
		for _, a := range p.args {
			c := ev.reduce(a, wx, ref, rows, false)
			switch c.state {
			case gwUnsettled:
				return false, nil
			case gwAll:
				need--
			case gwNone:
				continue
			default:
				live = append(live, a)
			}
		}
		if need <= 0 {
			dst.SetAll(universe)

			return true, nil
		}
		if len(live) < need {
			return true, nil
		}
		if need == 1 {
			return ev.evalOrArgs(live, wx, ref, rows, grouped, universe, dst, depth)
		}
		if need == len(live) {
			return ev.evalAndArgs(live, wx, ref, rows, grouped, universe, dst, depth)
		}
		if need == 2 {
			seen1 := ev.bitmap(depth+1, universe)
			clear(seen1)
			tmp := ev.bitmap(depth+2, universe)
			for _, a := range live {
				clear(tmp)
				ok, err := ev.evalBitmap(a, wx, ref, rows, grouped, universe, tmp, depth+3)
				if err != nil || !ok {
					return ok, err
				}
				for i, w := range tmp {
					dst[i] |= seen1[i] & w
					seen1[i] |= w
				}
			}

			return true, nil
		}
		if need == 3 {
			seen1 := ev.bitmap(depth+1, universe)
			seen2 := ev.bitmap(depth+2, universe)
			clear(seen1)
			clear(seen2)
			tmp := ev.bitmap(depth+3, universe)
			for _, a := range live {
				clear(tmp)
				ok, err := ev.evalBitmap(a, wx, ref, rows, grouped, universe, tmp, depth+4)
				if err != nil || !ok {
					return ok, err
				}
				for i, w := range tmp {
					dst[i] |= seen2[i] & w
					seen2[i] |= seen1[i] & w
					seen1[i] |= w
				}
			}

			return true, nil
		}
		counts := ev.countBuf(depth, universe)
		clear(counts)
		tmp := ev.bitmap(depth+1, universe)
		for _, a := range live {
			clear(tmp)
			ok, err := ev.evalBitmap(a, wx, ref, rows, grouped, universe, tmp, depth+2)
			if err != nil || !ok {
				return ok, err
			}
			for wi, word := range tmp {
				base := wi << 6
				for word != 0 {
					counts[base+bits.TrailingZeros64(word)]++
					word &= word - 1
				}
			}
		}
		needB := uint8(need)
		for i, c := range counts {
			if c >= needB {
				dst[i>>6] |= 1 << (uint(i) & 63)
			}
		}

		return true, nil
	}

	return false, nil
}

func (ev *groupWordEval) evalOrArgs(args []*pred, wx *part.WordIndex, ref *part.ColumnRef, rows int, grouped bool, universe int, dst vec.Bitmap, depth int) (bool, error) {
	// Coalesce single-word leaves into one batched OrWords / OrWordsToGroups
	// call so multi-section advising and decoding run once per OR node.
	var idBuf [16]int
	batchIDs := idBuf[:0]
	for _, a := range args {
		if a.kind == predStr {
			v := ev.resolveLeaf(a, wx, ref, rows)
			switch v.state {
			case gwUnsettled:
				return false, nil
			case gwNone:
				continue
			case gwAll:
				dst.SetAll(universe)

				return true, nil
			case gwSingle:
				batchIDs = append(batchIDs, v.id)
				ev.lists++

				continue
			case gwRange:
				ev.lists++
				var err error
				if grouped {
					err = wx.OrRangeToGroups(v.lo, v.hi, dst)
				} else {
					err = wx.OrRange(v.lo, v.hi, dst)
				}
				if err != nil {
					return false, err
				}

				continue
			case gwIDs:
				batchIDs = append(batchIDs, ev.ids[v.lo:v.hi]...)
				ev.lists++

				continue
			}
		}
		tmp := ev.bitmap(depth+1, universe)
		clear(tmp)
		ok, err := ev.evalBitmap(a, wx, ref, rows, grouped, universe, tmp, depth+1)
		if err != nil || !ok {
			return ok, err
		}
		for i, w := range tmp {
			dst[i] |= w
		}
	}
	if len(batchIDs) > 0 {
		var err error
		if grouped {
			err = wx.OrWordsToGroups(batchIDs, dst)
		} else {
			err = wx.OrWords(batchIDs, dst)
		}
		if err != nil {
			return false, err
		}
	}

	return true, nil
}

func (ev *groupWordEval) evalAndArgs(args []*pred, wx *part.WordIndex, ref *part.ColumnRef, rows int, grouped bool, universe int, dst vec.Bitmap, depth int) (bool, error) {
	type clause struct {
		p       *pred
		val     gwVal
		neg     bool
		estRows int
	}
	var posBuf [16]clause
	var negBuf [8]clause
	pos := posBuf[:0]
	neg := negBuf[:0]
	for _, a := range args {
		if a.kind == predNot {
			c := ev.reduce(a.args[0], wx, ref, rows, false)
			switch c.state {
			case gwUnsettled:
				return false, nil
			case gwAll:
				return true, nil // NOT(all) == none -> whole AND is empty
			case gwNone:
				continue // NOT(none) == all -> drop
			default:
				est := rows
				if c.state == gwSingle {
					est = wx.Rows(c.id)
				}
				neg = append(neg, clause{p: a.args[0], val: c, neg: true, estRows: est})
			}

			continue
		}
		c := ev.reduce(a, wx, ref, rows, false)
		switch c.state {
		case gwUnsettled:
			return false, nil
		case gwNone:
			return true, nil // whole AND is empty
		case gwAll:
			continue
		default:
			est := rows
			if c.state == gwSingle {
				est = wx.Rows(c.id)
			}
			pos = append(pos, clause{p: a, val: c, estRows: est})
		}
	}
	if len(pos) == 0 && len(neg) == 0 {
		dst.SetAll(universe)

		return true, nil
	}
	// Order positive clauses rarest-first so sparse intersections short-circuit
	// before decompressing higher-frequency terms.
	if len(pos) > 1 {
		slices.SortFunc(pos, func(a, b clause) int {
			return cmp.Compare(a.estRows, b.estRows)
		})
	}
	if len(pos) > 0 {
		ok, err := ev.evalClauseInto(pos[0].p, pos[0].val, wx, ref, rows, grouped, universe, dst, depth)
		if err != nil || !ok {
			return ok, err
		}
		if bitmapEmpty(dst) {
			return true, nil
		}
		for _, cl := range pos[1:] {
			tmp := ev.bitmap(depth+1, universe)
			clear(tmp)
			ok, err := ev.evalClauseInto(cl.p, cl.val, wx, ref, rows, grouped, universe, tmp, depth+1)
			if err != nil || !ok {
				return ok, err
			}
			var anyBits uint64
			for i, w := range tmp {
				v := dst[i] & w
				dst[i] = v
				anyBits |= v
			}
			if anyBits == 0 {
				return true, nil
			}
		}
	} else {
		dst.SetAll(universe)
	}
	for _, cl := range neg {
		tmp := ev.bitmap(depth+1, universe)
		clear(tmp)
		ok, err := ev.evalClauseInto(cl.p, cl.val, wx, ref, rows, grouped, universe, tmp, depth+1)
		if err != nil || !ok {
			return ok, err
		}
		var anyBits uint64
		for i, w := range tmp {
			v := dst[i] &^ w
			dst[i] = v
			anyBits |= v
		}
		if anyBits == 0 {
			return true, nil
		}
	}

	return true, nil
}

func (ev *groupWordEval) evalClauseInto(p *pred, v gwVal, wx *part.WordIndex, ref *part.ColumnRef, rows int, grouped bool, universe int, dst vec.Bitmap, depth int) (bool, error) {
	switch v.state {
	case gwSingle:
		ev.lists++
		var one [1]int
		one[0] = v.id
		if grouped {
			return true, wx.OrWordsToGroups(one[:], dst)
		}

		return true, wx.OrWords(one[:], dst)
	case gwRange:
		ev.lists++
		if grouped {
			return true, wx.OrRangeToGroups(v.lo, v.hi, dst)
		}

		return true, wx.OrRange(v.lo, v.hi, dst)
	case gwIDs:
		ev.lists++
		if grouped {
			return true, wx.OrWordsToGroups(ev.ids[v.lo:v.hi], dst)
		}

		return true, wx.OrWords(ev.ids[v.lo:v.hi], dst)
	default:
		return ev.evalBitmap(p, wx, ref, rows, grouped, universe, dst, depth)
	}
}

func bitmapEmpty(bm vec.Bitmap) bool {
	for _, w := range bm {
		if w != 0 {
			return false
		}
	}

	return true
}

func invertBitmap(bm vec.Bitmap, n int) {
	if len(bm) == 0 || n == 0 {
		return
	}
	for i := range bm {
		bm[i] = ^bm[i]
	}
	if rem := uint(n) & 63; rem != 0 {
		bm[len(bm)-1] &= (uint64(1) << rem) - 1
	}
}
