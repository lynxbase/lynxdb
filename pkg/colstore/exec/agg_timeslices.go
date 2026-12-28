package exec

import (
	"bytes"
	"context"
	"math"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// maxAggTimeSlices and maxAggTimeSliceBytes bound when part-level minute
	// time slices are read to settle or count blocks without opening them.
	maxAggTimeSlices     = 1440
	maxAggTimeSliceBytes = 2 << 20
	// aggMinuteNanos is one UTC minute in nanoseconds.
	aggMinuteNanos int64 = 60_000_000_000
	aggSecondNanos int64 = 1_000_000_000
)

// partTimeWindow lazily caches WindowBlocks for one part across all workers
// during a single execution when open blocks fall back to byTime (for example,
// when an untimed filter passes all rows of a block on a multi-day part whose
// per-block SEC_TIME_COUNTS dropped 1-minute records).
type partTimeWindow struct {
	once sync.Once
	buf  part.WindowBlocksBuf
	ok   bool
	err  error
}

type tsWinKey struct {
	p      *part.Part
	lo, hi int64
}

func (x *execution) getPartTimeWindow(p *part.Part, lo, hi int64) (*partTimeWindow, bool) {
	if !p.HasTimeSlices() || (lo == math.MinInt64 && hi == math.MaxInt64) || lo > hi {
		return nil, false
	}
	nSlices, sliceBytes, ok := p.TimeSliceWindowInfo(lo, hi)
	if !ok || (nSlices > maxAggTimeSlices && sliceBytes > maxAggTimeSliceBytes) {
		return nil, false
	}
	key := tsWinKey{p: p, lo: lo, hi: hi}
	x.tsWinMu.Lock()
	if x.tsWins == nil {
		x.tsWins = make(map[tsWinKey]*partTimeWindow, 8)
	}
	pw := x.tsWins[key]
	if pw == nil {
		pw = &partTimeWindow{}
		x.tsWins[key] = pw
	}
	x.tsWinMu.Unlock()
	pw.once.Do(func() {
		pw.ok, pw.err = p.WindowBlocks(x.ctx, lo, hi, &pw.buf)
	})
	if pw.err != nil || !pw.ok {
		return nil, false
	}

	return pw, true
}

var winBufPool = sync.Pool{New: func() any { return new(part.WindowBlocksBuf) }}

func getWinBuf() *part.WindowBlocksBuf {
	return winBufPool.Get().(*part.WindowBlocksBuf)
}

func putWinBuf(wb *part.WindowBlocksBuf) {
	if cap(wb.Bounds) <= 65536 {
		winBufPool.Put(wb)
	}
}

// timeSlicedParts tracks parts and individual blocks already settled from
// part-level SEC_TIME_SLICES before snap.Scan runs. Single-part queries store
// the part inline to avoid map allocations.
type timeSlicedParts struct {
	singlePart    *part.Part
	singleWhole   bool
	singleBM      []uint64
	whole         map[*part.Part]struct{}
	blockBitmaps  map[*part.Part][]uint64
	skippedByTime int64
	allDone       bool
}

func (ts *timeSlicedParts) skip(p *part.Part, block int) bool {
	if ts == nil {
		return false
	}
	if p == ts.singlePart {
		if ts.singleWhole {
			return true
		}
		word := block >> 6
		return word < len(ts.singleBM) && ts.singleBM[word]&(uint64(1)<<(uint(block)&63)) != 0
	}
	if ts.whole != nil {
		if _, ok := ts.whole[p]; ok {
			return true
		}
	}
	if ts.blockBitmaps != nil {
		if bm := ts.blockBitmaps[p]; bm != nil {
			word := block >> 6
			return word < len(bm) && bm[word]&(uint64(1)<<(uint(block)&63)) != 0
		}
	}

	return false
}

// countByTimeSlices settles row-count aggregates over bounded time windows
// directly from part-level minute time slices (and sort-key metadata when
// grouping by sort-key columns) before snap.Scan opens blocks.
func (x *execution) countByTimeSlices(ctx context.Context, snap *colstore.Snapshot, counted *countedParts, rp *reusePlan, workers int) (*timeSlicedParts, error) {
	q := x.q
	ap := q.agg
	if ap == nil || !ap.rowsOnly || q.timeKeys == nil || x.shared != nil || snap.HasKeyFilter() {
		return nil, nil
	}
	if q.timeGranule != 0 && q.timeGranule%aggMinuteNanos != 0 {
		return nil, nil
	}
	hasColKeys := false
	for _, tk := range q.timeKeys {
		if tk.op == 0 {
			hasColKeys = true

			break
		}
	}
	var lo, hi int64
	switch {
	case q.cut != nil && q.cut.untimed == nil:
		lo, hi = q.cut.lo, q.cut.hi
		if lo > hi {
			return nil, nil
		}
	case q.cut == nil && q.filter == nil && !hasColKeys && q.timeGranule != 0:
		lo, hi = math.MinInt64, math.MaxInt64
	default:
		return nil, nil
	}

	// Build a set of parts/blocks already handled by countedParts or ResultCache.
	var cachedParts map[*part.Part]struct{}
	if rp != nil && (len(rp.hits) > 0 || len(rp.missed) > 0) {
		cachedParts = make(map[*part.Part]struct{}, len(rp.hits)+len(rp.missed))
		for i := range rp.hits {
			cachedParts[rp.hits[i].p] = struct{}{}
		}
		for i := range rp.missed {
			cachedParts[rp.missed[i].h.Part] = struct{}{}
		}
	}

	type partJob struct {
		h        *colstore.Handle
		colPos   []int // sort-key column index per aggregate key (-1 for time keys)
		maxDepth int
	}

	parts := snap.Parts()
	var jobs []partJob
	if len(parts) > 1 {
		jobs = make([]partJob, 0, len(parts))
	}
	var singleJob partJob
	var singleColPos [4]int
	jobCount := 0
	var skippedOutOfRange int64
	allPartsCovered := true

	for _, h := range parts {
		if h.MetaRows() == 0 {
			continue
		}
		hMinT, hMaxT := h.MetaTimeBounds()
		if hMaxT < lo || hMinT > hi {
			if p, lease, ok := h.TryPin(); ok {
				skippedOutOfRange += int64(p.NumBlocks())
				lease.Release()
			} else {
				skippedOutOfRange++
			}
			continue
		}
		if !h.IsOpen() {
			if _, err := h.EnsureOpen(ctx); err != nil {
				// Leave unopened/unavailable remote parts to snap.Scan error policy.
				allPartsCovered = false
				continue
			}
		}
		if counted != nil && counted.skip(h.Part, 0) {
			continue
		}
		if cachedParts != nil {
			if _, ok := cachedParts[h.Part]; ok {
				allPartsCovered = false
				continue
			}
		}
		if !h.Part.HasTimeSlices() {
			allPartsCovered = false
			continue
		}
		if !hasColKeys {
			if len(parts) == 1 {
				singleJob = partJob{h: h}
				jobCount = 1
			} else {
				jobs = append(jobs, partJob{h: h})
				jobCount = len(jobs)
			}
			continue
		}
		if !h.Ordered() || h.HasRest() {
			allPartsCovered = false
			continue
		}
		sortKey := h.SortKey()
		var colPos []int
		if len(parts) == 1 && len(q.timeKeys) <= len(singleColPos) {
			colPos = singleColPos[:len(q.timeKeys)]
		} else {
			colPos = make([]int, len(q.timeKeys))
		}
		maxDepth := 0
		ok := true
		for k, tk := range q.timeKeys {
			if tk.op != 0 {
				colPos[k] = -1
				continue
			}
			e := ap.keys[k]
			if e.kind == vec.KindFloat {
				ok = false
				break
			}
			name := q.paths[e.path]
			pos := -1
			for si, sp := range sortKey {
				if sp == name {
					pos = si
					break
				}
			}
			if pos < 0 {
				ok = false
				break
			}
			colPos[k] = pos
			if pos+1 > maxDepth {
				maxDepth = pos + 1
			}
		}
		if !ok {
			allPartsCovered = false
			continue
		}
		nSlices, sliceBytes, tsOK := h.Part.TimeSliceWindowInfo(lo, hi)
		if !tsOK || (nSlices > maxAggTimeSlices && sliceBytes > maxAggTimeSliceBytes) {
			allPartsCovered = false
			continue
		}
		if len(parts) == 1 {
			singleJob = partJob{h: h, colPos: colPos, maxDepth: maxDepth}
			jobCount = 1
		} else {
			jobs = append(jobs, partJob{h: h, colPos: colPos, maxDepth: maxDepth})
			jobCount = len(jobs)
		}
	}
	if jobCount == 0 {
		return nil, nil
	}

	if len(parts) == 1 {
		w := x.workers[0]
		if w == nil {
			w = newWorker(x)
			x.workers[0] = w
		}
		var winBuf *part.WindowBlocksBuf
		if hasColKeys && q.timeGranule == 0 {
			winBuf = getWinBuf()
			defer putWinBuf(winBuf)
		}
		keyScratch := w.agg.s.key[:0]
		strScratch := w.agg.s.value[:0]
		var res partTimeSliceResult
		var err error
		if !hasColKeys {
			res, err = x.settlePartNoColKeys(ctx, w, singleJob.h.Part, lo, hi, winBuf)
		} else if q.timeGranule == 0 {
			res, err = x.settlePartSortKeyNoTimeKey(ctx, w, singleJob.h.Part, lo, hi, singleJob.colPos, singleJob.maxDepth, winBuf, &keyScratch, &strScratch)
		} else {
			res, err = x.settlePartSortKeyWithTimeKey(ctx, w, singleJob.h.Part, lo, hi, singleJob.colPos, singleJob.maxDepth, &keyScratch, &strScratch)
		}
		w.agg.s.key = keyScratch
		w.agg.s.value = strScratch
		if err != nil {
			return nil, err
		}
		if err := x.check(); err != nil {
			return nil, err
		}
		if res.p == nil || (!res.whole && res.settledBM == nil) {
			return nil, nil
		}
		return &timeSlicedParts{
			singlePart:    res.p,
			singleWhole:   res.whole,
			singleBM:      res.settledBM,
			skippedByTime: skippedOutOfRange + res.skipped,
			allDone:       allPartsCovered && !res.unsettled && (rp == nil || (len(rp.hits) == 0 && len(rp.missed) == 0)),
		}, nil
	}

	nWorkers := min(max(workers, 1), len(jobs))
	results := make([]partTimeSliceResult, len(jobs))
	var nextJob atomic.Int64
	var firstErr atomic.Pointer[error]

	runWorker := func(wi int) {
		w := x.workers[wi]
		if w == nil {
			w = newWorker(x)
			x.workers[wi] = w
		}
		winBuf := getWinBuf()
		defer putWinBuf(winBuf)
		keyScratch := w.agg.s.key[:0]
		strScratch := w.agg.s.value[:0]
		for {
			if firstErr.Load() != nil || x.check() != nil {
				break
			}
			ji := int(nextJob.Add(1) - 1)
			if ji >= len(jobs) {
				break
			}
			job := &jobs[ji]
			var res partTimeSliceResult
			var err error
			if !hasColKeys {
				res, err = x.settlePartNoColKeys(ctx, w, job.h.Part, lo, hi, winBuf)
			} else if q.timeGranule == 0 {
				res, err = x.settlePartSortKeyNoTimeKey(ctx, w, job.h.Part, lo, hi, job.colPos, job.maxDepth, winBuf, &keyScratch, &strScratch)
			} else {
				res, err = x.settlePartSortKeyWithTimeKey(ctx, w, job.h.Part, lo, hi, job.colPos, job.maxDepth, &keyScratch, &strScratch)
			}
			if err != nil {
				e := err
				firstErr.CompareAndSwap(nil, &e)
				break
			}
			results[ji] = res
		}
		w.agg.s.key = keyScratch
		w.agg.s.value = strScratch
	}

	if nWorkers == 1 {
		runWorker(0)
	} else {
		var wg sync.WaitGroup
		for wi := range nWorkers {
			wg.Go(func() { runWorker(wi) })
		}
		wg.Wait()
	}
	if ep := firstErr.Load(); ep != nil {
		return nil, *ep
	}
	if err := x.check(); err != nil {
		return nil, err
	}

	ts := &timeSlicedParts{skippedByTime: skippedOutOfRange}
	anySettled := false
	settledParts := 0
	for i := range results {
		r := &results[i]
		if r.p == nil {
			allPartsCovered = false
			continue
		}
		ts.skippedByTime += r.skipped
		if r.whole || r.settledBM != nil {
			settledParts++
			anySettled = true
			if r.unsettled {
				allPartsCovered = false
			}
		} else {
			allPartsCovered = false
		}
	}
	if !anySettled {
		return nil, nil
	}
	if settledParts == 1 {
		for i := range results {
			r := &results[i]
			if r.p != nil && (r.whole || r.settledBM != nil) {
				ts.singlePart = r.p
				ts.singleWhole = r.whole
				ts.singleBM = r.settledBM
				break
			}
		}
	} else {
		for i := range results {
			r := &results[i]
			if r.p == nil {
				continue
			}
			if r.whole {
				if ts.whole == nil {
					ts.whole = make(map[*part.Part]struct{}, settledParts)
				}
				ts.whole[r.p] = struct{}{}
			} else if r.settledBM != nil {
				if ts.blockBitmaps == nil {
					ts.blockBitmaps = make(map[*part.Part][]uint64, settledParts)
				}
				ts.blockBitmaps[r.p] = r.settledBM
			}
		}
	}
	ts.allDone = allPartsCovered && (rp == nil || (len(rp.hits) == 0 && len(rp.missed) == 0))

	return ts, nil
}

type partTimeSliceResult struct {
	p         *part.Part
	whole     bool
	settledBM []uint64
	skipped   int64
	unsettled bool
}

// settlePartNoColKeys aggregates a part when every group key (if any) is a
// pure function of _time whose granule is a multiple of 1 minute. Minute-aligned
// windows read only the SEC_TIME_SLICES footer (zero body I/O, zero block opens).
func (x *execution) settlePartNoColKeys(
	ctx context.Context,
	w *worker,
	p *part.Part,
	lo, hi int64,
	winBuf *part.WindowBlocksBuf,
) (res partTimeSliceResult, err error) {
	a := &w.agg
	keys := x.q.timeKeys
	numBlocks := p.NumBlocks()

	// Inspect footer minutes first to see if any minute is partially cut.
	hasBoundary := false
	var firstBoundary, lastBoundary int64
	var fullCount int
	var fullRowsTotal uint64
	ok := p.TimeSliceMinuteRows(lo, hi, func(m int64, rows uint32, full bool) bool {
		if !full {
			if !hasBoundary {
				firstBoundary = m
				hasBoundary = true
			}
			lastBoundary = m
		} else {
			fullCount++
			fullRowsTotal += uint64(rows)
		}

		return true
	})
	if !ok {
		return res, nil
	}
	if !hasBoundary {
		// All overlapping minutes are completely inside [lo, hi]: answer
		// straight from the footer directory with zero body reads.
		if fullCount == 0 {
			res.p = p
			res.whole = true
			res.skipped = int64(numBlocks)

			return res, nil
		}
		if len(keys) == 0 {
			a.words[a.plan.rows] += int64(fullRowsTotal)
		} else {
			ts := &a.s.time
			ts.prev, ts.cur = fit(ts.prev, len(keys)), fit(ts.cur, len(keys))
			runRows := uint64(0)
			p.TimeSliceMinuteRows(lo, hi, func(m int64, rows uint32, _ bool) bool {
				start := m * aggMinuteNanos
				same := runRows > 0
				for k, tk := range keys {
					v := timeKeyValue(tk, start)
					ts.cur[k], same = v, same && v == ts.prev[k]
				}
				if !same && runRows > 0 {
					if aerr := a.addTimeOnlyGroup(ts.prev, runRows); aerr != nil {
						err = aerr
						return false
					}
					runRows = 0
				}
				ts.prev, ts.cur = ts.cur, ts.prev
				runRows += uint64(rows)

				return true
			})
			if err != nil {
				return res, err
			}
			if runRows > 0 {
				if err := a.addTimeOnlyGroup(ts.prev, runRows); err != nil {
					return res, err
				}
			}
		}
		w.byTime += int64(numBlocks)
		w.blocks += int64(numBlocks)
		w.matched += int64(fullRowsTotal)
		res.p = p
		res.whole = true

		return res, nil
	}

	// Sub-minute boundary: inspect ONLY the 1 or 2 boundary minute slices first.
	var uncovered []uint64
	anyUncovered := false
	type exactBoundary struct {
		minute int64
		rows   uint32
	}
	var exactBounds []exactBoundary
	checkBoundary := func(m int64) error {
		mStart := m * aggMinuteNanos
		mEnd := mStart + aggMinuteNanos - 1
		var bRows uint32
		_, ferr := p.ForEachTimeSlice(ctx, mStart, mEnd, func(_ int64, blk uint32, rows uint32, minSec, maxSec uint8) bool {
			eLo := mStart + int64(minSec)*aggSecondNanos
			eHi := mStart + int64(maxSec+1)*aggSecondNanos - 1
			if eHi < lo || eLo > hi {
				return true
			}
			if eLo >= lo && eHi <= hi {
				bRows += rows
				return true
			}
			if uncovered == nil {
				uncovered = make([]uint64, (numBlocks+63)/64)
			}
			uncovered[blk>>6] |= uint64(1) << (blk & 63)
			anyUncovered = true

			return true
		})
		if ferr != nil {
			return ferr
		}
		if bRows > 0 {
			exactBounds = append(exactBounds, exactBoundary{minute: m, rows: bRows})
		}

		return nil
	}
	if err := checkBoundary(firstBoundary); err != nil {
		return res, err
	}
	if lastBoundary != firstBoundary {
		if err := checkBoundary(lastBoundary); err != nil {
			return res, err
		}
	}

	if !anyUncovered {
		// Every block's 1-second bounds in the boundary minutes lay either
		// strictly inside or strictly outside [lo, hi]: 0 block opens needed.
		total := fullRowsTotal
		for _, eb := range exactBounds {
			total += uint64(eb.rows)
		}
		if total == 0 {
			res.p = p
			res.whole = true
			res.skipped = int64(numBlocks)

			return res, nil
		}
		if len(keys) == 0 {
			a.words[a.plan.rows] += int64(total)
		} else {
			ts := &a.s.time
			ts.prev, ts.cur = fit(ts.prev, len(keys)), fit(ts.cur, len(keys))
			runRows := uint64(0)
			addMin := func(m int64, rows uint32) error {
				start := m * aggMinuteNanos
				same := runRows > 0
				for k, tk := range keys {
					v := timeKeyValue(tk, start)
					ts.cur[k], same = v, same && v == ts.prev[k]
				}
				if !same && runRows > 0 {
					if aerr := a.addTimeOnlyGroup(ts.prev, runRows); aerr != nil {
						return aerr
					}
					runRows = 0
				}
				ts.prev, ts.cur = ts.cur, ts.prev
				runRows += uint64(rows)

				return nil
			}
			ebIdx := 0
			p.TimeSliceMinuteRows(lo, hi, func(m int64, rows uint32, full bool) bool {
				if full {
					if aerr := addMin(m, rows); aerr != nil {
						err = aerr
						return false
					}
				} else if ebIdx < len(exactBounds) && exactBounds[ebIdx].minute == m {
					if aerr := addMin(m, exactBounds[ebIdx].rows); aerr != nil {
						err = aerr
						return false
					}
					ebIdx++
				}

				return true
			})
			if err != nil {
				return res, err
			}
			if runRows > 0 {
				if err := a.addTimeOnlyGroup(ts.prev, runRows); err != nil {
					return res, err
				}
			}
		}
		w.byTime += int64(numBlocks)
		w.blocks += int64(numBlocks)
		w.matched += int64(total)
		res.p = p
		res.whole = true

		return res, nil
	}

	// Some blocks straddle a sub-minute boundary. For ungrouped count() within
	// a narrow window, settle all non-straddling blocks from WindowBlocks and
	// leave only the straddling blocks for snap.Scan.
	if len(keys) == 0 {
		nSlices, sliceBytes, tsOK := p.TimeSliceWindowInfo(lo, hi)
		if tsOK && (nSlices <= maxAggTimeSlices || sliceBytes <= maxAggTimeSliceBytes) {
			if winBuf == nil {
				winBuf = getWinBuf()
				defer putWinBuf(winBuf)
			}
			okW, werr := p.WindowBlocks(ctx, lo, hi, winBuf)
			if werr != nil {
				return res, werr
			}
			if okW {
				settled := make([]uint64, (numBlocks+63)/64)
				var settledRows uint64
				var settledMatched, settledEmpty int64
				for blk := range numBlocks {
					if !winBuf.Has(blk) {
						settled[blk>>6] |= uint64(1) << (uint(blk) & 63)
						settledEmpty++
						continue
					}
					tb := winBuf.At(blk)
					if tb.Exact {
						settled[blk>>6] |= uint64(1) << (uint(blk) & 63)
						settledRows += uint64(tb.Rows)
						settledMatched++
					}
				}
				if settledRows > 0 {
					a.words[a.plan.rows] += int64(settledRows)
					w.byTime += settledMatched
					w.blocks += settledMatched
					w.matched += int64(settledRows)
				}
				res.p = p
				res.settledBM = settled
				res.skipped = settledEmpty
				res.unsettled = true

				return res, nil
			}
		}
	}

	return res, nil
}

// settlePartSortKeyNoTimeKey handles `stats count() by <sort_key_cols>` over a
// time window, opening only the multi-key boundary blocks and sub-minute
// straddling blocks.
func (x *execution) settlePartSortKeyNoTimeKey(
	ctx context.Context,
	w *worker,
	p *part.Part,
	lo, hi int64,
	colPos []int,
	maxDepth int,
	winBuf *part.WindowBlocksBuf,
	keyScratch *[]byte,
	strScratch *[]byte,
) (res partTimeSliceResult, err error) {
	ok, werr := p.WindowBlocks(ctx, lo, hi, winBuf)
	if werr != nil || !ok {
		return res, werr
	}
	a := &w.agg
	numBlocks := p.NumBlocks()
	settled := make([]uint64, (numBlocks+63)/64)
	var settledEmpty, unsettledCount int64
	var havePrev bool
	var prevPrefix []byte
	var prevDrop bool
	var runRows uint64

	flushRun := func() error {
		if runRows == 0 {
			return nil
		}
		if !prevDrop {
			if aerr := a.addConstGroup(*keyScratch, int(runRows)); aerr != nil {
				return aerr
			}
		}
		runRows = 0

		return nil
	}

	for blk := range numBlocks {
		if blk&255 == 0 {
			if cerr := x.check(); cerr != nil {
				return res, cerr
			}
		}
		if !winBuf.Has(blk) {
			settled[blk>>6] |= uint64(1) << (uint(blk) & 63)
			settledEmpty++

			continue
		}
		tb := winBuf.At(blk)
		if !tb.Exact || p.KeyRuns(blk, maxDepth) != 1 {
			unsettledCount++

			continue
		}
		firstKey := p.FirstKey(blk)
		prefix := part.KeyPrefix(firstKey, maxDepth)
		if havePrev && bytes.Equal(prefix, prevPrefix) {
			runRows += uint64(tb.Rows)
			settled[blk>>6] |= uint64(1) << (uint(blk) & 63)
			w.byTime++
			w.blocks++
			w.matched += int64(tb.Rows)

			continue
		}
		if err := flushRun(); err != nil {
			return res, err
		}
		var decOK, drop bool
		*keyScratch, decOK, drop = encodeSortKeyGroup((*keyScratch)[:0], firstKey, colPos, a.plan, strScratch)
		if !decOK {
			havePrev = false
			unsettledCount++

			continue
		}
		havePrev = true
		prevPrefix = prefix
		prevDrop = drop
		runRows = uint64(tb.Rows)
		settled[blk>>6] |= uint64(1) << (uint(blk) & 63)
		w.byTime++
		w.blocks++
		w.matched += int64(tb.Rows)
	}
	if err := flushRun(); err != nil {
		return res, err
	}

	res.p = p
	res.skipped = settledEmpty
	if unsettledCount == 0 {
		res.whole = true
	} else {
		res.settledBM = settled
		res.unsettled = true
	}

	return res, nil
}

// settlePartSortKeyWithTimeKey handles `stats count() by <sort_key_cols>,
// span(_time, ...)/hour(_time)` over a bounded time window.
func (x *execution) settlePartSortKeyWithTimeKey(
	ctx context.Context,
	w *worker,
	p *part.Part,
	lo, hi int64,
	colPos []int,
	maxDepth int,
	keyScratch *[]byte,
	strScratch *[]byte,
) (res partTimeSliceResult, err error) {
	a := &w.agg
	keys := x.q.timeKeys
	numBlocks := p.NumBlocks()
	words := (numBlocks + 63) / 64

	// Pre-mark blocks that are key-constant from footer sort-key metadata.
	eligible := make([]uint64, words)
	var eligibleCount int
	for blk := range numBlocks {
		if p.KeyRuns(blk, maxDepth) != 1 {
			continue
		}
		if sortKeyColsDecodable(p.FirstKey(blk), colPos, a.plan) {
			eligible[blk>>6] |= uint64(1) << (uint(blk) & 63)
			eligibleCount++
		}
	}
	if eligibleCount == 0 {
		return res, nil
	}

	// Exclude any block that straddles a sub-minute boundary on lo or hi.
	loMin := floorDiv64(lo, aggMinuteNanos)
	hiMin := floorDiv64(hi, aggMinuteNanos)
	checkStraddle := func(m int64) error {
		mStart := m * aggMinuteNanos
		mEnd := mStart + aggMinuteNanos - 1
		if mStart >= lo && mEnd <= hi {
			return nil
		}
		_, ferr := p.ForEachTimeSlice(ctx, mStart, mEnd, func(_ int64, blk uint32, _ uint32, minSec, maxSec uint8) bool {
			eLo := mStart + int64(minSec)*aggSecondNanos
			eHi := mStart + int64(maxSec+1)*aggSecondNanos - 1
			if eHi < lo || eLo > hi {
				return true
			}
			if eLo < lo || eHi > hi {
				eligible[blk>>6] &^= uint64(1) << (blk & 63)
			}

			return true
		})

		return ferr
	}
	if err := checkStraddle(loMin); err != nil {
		return res, err
	}
	if hiMin != loMin {
		if err := checkStraddle(hiMin); err != nil {
			return res, err
		}
	}

	matchedBM := make([]uint64, words)
	var totalMatched uint64
	var cbErr error
	_, ferr := p.ForEachTimeSlice(ctx, lo, hi, func(m int64, blk uint32, rows uint32, minSec, maxSec uint8) bool {
		if eligible[blk>>6]&(uint64(1)<<(blk&63)) == 0 {
			return true
		}
		mStart := m * aggMinuteNanos
		eLo := mStart + int64(minSec)*aggSecondNanos
		eHi := mStart + int64(maxSec+1)*aggSecondNanos - 1
		if eHi < lo || eLo > hi {
			return true
		}
		matchedBM[blk>>6] |= uint64(1) << (blk & 63)
		totalMatched += uint64(rows)

		var decOK, drop bool
		*keyScratch, decOK, drop = encodeSortKeyAndTimeGroup((*keyScratch)[:0], p.FirstKey(int(blk)), colPos, keys, mStart, a.plan, strScratch)
		if !decOK {
			return true
		}
		if !drop {
			if aerr := a.addConstGroup(*keyScratch, int(rows)); aerr != nil {
				cbErr = aerr
				return false
			}
		}

		return true
	})
	if ferr != nil {
		return res, ferr
	}
	if cbErr != nil {
		return res, cbErr
	}

	var settledMatched, settledEmpty, unsettledCount int64
	for blk := range numBlocks {
		bit := uint64(1) << (uint(blk) & 63)
		if eligible[blk>>6]&bit == 0 {
			unsettledCount++
			continue
		}
		if matchedBM[blk>>6]&bit != 0 {
			settledMatched++
		} else {
			settledEmpty++
		}
	}
	w.byTime += settledMatched
	w.blocks += settledMatched
	w.matched += int64(totalMatched)

	res.p = p
	res.skipped = settledEmpty
	if unsettledCount == 0 {
		res.whole = true
	} else {
		res.settledBM = eligible
		res.unsettled = true
	}

	return res, nil
}

func timeKeyValue(tk timeKey, start int64) int64 {
	if tk.op == OpHourOfDay {
		return hourOfDay(start)
	}

	return tk.binDiv().floorDiv(start) * tk.granule
}

func (a *aggWorker) addTimeOnlyGroup(vals []int64, rows uint64) error {
	key := a.s.key[:0]
	for k := range a.w.q.timeKeys {
		key = appendKeyInt(key, vals[k])
	}
	a.s.key = key

	return a.addConstGroup(key, int(rows))
}

func sortKeyColsDecodable(firstKey []byte, colPos []int, plan *aggPlan) bool {
	for k, pos := range colPos {
		if pos < 0 {
			continue
		}
		kind := part.KeyKind(firstKey, pos)
		if kind == vec.KindFloat {
			return false
		}
		ek := plan.keys[k].kind
		if ek == vec.KindFloat {
			return false
		}
	}

	return true
}

func encodeSortKeyGroup(dst, firstKey []byte, colPos []int, plan *aggPlan, strScratch *[]byte) ([]byte, bool, bool) {
	cs := plan.chart
	last := len(colPos) - 1
	drop := false
	for k, pos := range colPos {
		var ok, isNull bool
		dst, ok, isNull = appendSortKeyCol(dst, firstKey, pos, plan.keys[k].kind, k == last, strScratch)
		if !ok {
			return dst, false, false
		}
		if isNull && cs != nil && !cs.UseNull && k == cs.SeriesKey {
			drop = true
		}
	}

	return dst, true, drop
}

func encodeSortKeyAndTimeGroup(dst, firstKey []byte, colPos []int, keys []timeKey, start int64, plan *aggPlan, strScratch *[]byte) ([]byte, bool, bool) {
	cs := plan.chart
	last := len(keys) - 1
	drop := false
	for k, tk := range keys {
		if tk.op != 0 {
			dst = appendKeyInt(dst, timeKeyValue(tk, start))
			continue
		}
		var ok, isNull bool
		dst, ok, isNull = appendSortKeyCol(dst, firstKey, colPos[k], plan.keys[k].kind, k == last, strScratch)
		if !ok {
			return dst, false, false
		}
		if isNull && cs != nil && !cs.UseNull && k == cs.SeriesKey {
			drop = true
		}
	}

	return dst, true, drop
}

func appendSortKeyCol(dst, firstKey []byte, pos int, wantKind vec.Kind, last bool, strScratch *[]byte) ([]byte, bool, bool) {
	kind := part.KeyKind(firstKey, pos)
	if kind == vec.KindFloat {
		return dst, false, false
	}
	if kind == 0 || kind == vec.KindNull || (wantKind != KindAny && wantKind != kind) {
		return append(dst, tagNull), true, true
	}
	switch kind {
	case vec.KindString, vec.KindVariant:
		val, ok := part.KeyBytes((*strScratch)[:0], firstKey, pos, kind)
		if !ok {
			return dst, false, false
		}
		*strScratch = val

		return appendKeyBytes(dst, bytesTag(kind), val, last), true, false
	case vec.KindInt:
		v, ok := part.KeyInt(firstKey, pos)
		if !ok {
			return dst, false, false
		}

		return appendKeyInt(dst, v), true, false
	case vec.KindBool:
		v, ok := part.KeyBool(firstKey, pos)
		if !ok {
			return dst, false, false
		}

		return appendKeyBool(dst, v), true, false
	default:
		return dst, false, false
	}
}

func floorDiv64(a, b int64) int64 {
	q := a / b
	if a%b < 0 {
		q--
	}

	return q
}
