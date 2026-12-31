package exec

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
)

const (
	// parallelHitMergeBytes is the minimum combined cached payload size before
	// hit merging fans out across multiple worker goroutines; smaller payloads
	// merge faster on a single worker without goroutine wake overhead or
	// duplicate per-worker ByteTable/stateHeap allocations.
	parallelHitMergeBytes = 512 << 10
)

type resultHit struct {
	partID    uint64
	numBlocks int
	start     int
	end       int
	data      []byte
	blocks    int64
}

type resultUnit struct {
	h     *colstore.Handle
	start int
	end   int
	key   resultCacheKey
}

type reusePlan struct {
	hits                []resultHit
	missed              []resultUnit
	reusedBlocks        int64
	totalHitBytes       int64
	outOfRangeTimeSkips int64
	hasUncacheable      bool
}

func reuseChunkSize(numBlocks int) int {
	switch {
	case numBlocks <= 64:
		return 1
	case numBlocks <= 1024:
		return 16
	default:
		return 64
	}
}

func findScanNode(plan Node) *Scan {
	for n := plan; n != nil; {
		switch x := n.(type) {
		case *Scan:
			return x
		case *StreamStats:
			n = x.Input
		case *Aggregate:
			n = x.Input
		case *Filter:
			n = x.Input
		case *Project:
			n = x.Input
		case *Sort:
			n = x.Input
		default:
			return nil
		}
	}
	return nil
}

// planResultReuse classifies every part and aligned block chunk in snap into
// cache hits, cacheable misses, or uncacheable ranges (transient buffers or
// time-cut edge blocks).
func planResultReuse(snap *colstore.Snapshot, sig resultReuseSig, counted *countedParts, cache *ResultCache) *reusePlan {
	parts := snap.Parts()
	rp := &reusePlan{}
	var chunkKeys []resultCacheKey
	var chunkSpans [][2]int
	var chunkData [][]byte

	for _, h := range parts {
		numBlocks := h.MetaNumBlocks()
		if h.MetaRows() == 0 || numBlocks == 0 {
			continue
		}
		hMinT, hMaxT := h.MetaTimeBounds()
		if hMaxT < sig.minT || hMinT > sig.maxT {
			rp.outOfRangeTimeSkips += int64(numBlocks)
			continue
		}
		partID := h.MetaCacheID()
		if counted != nil && counted.hasBlocksID(partID) {
			if !counted.skipPartID(partID) {
				rp.hasUncacheable = true
			}
			continue
		}
		if h.Transient || partID == 0 {
			rp.hasUncacheable = true
			continue
		}

		// Whole immutable part lies strictly inside [minT, maxT].
		if hMinT >= sig.minT && hMaxT <= sig.maxT {
			key := resultCacheKey{
				sigLo:  sig.sigLo,
				sigHi:  sig.sigHi,
				partID: partID,
				start:  0,
				end:    uint32(numBlocks),
			}
			if data, ok := cache.get(key); ok {
				rp.hits = append(rp.hits, resultHit{partID: partID, numBlocks: numBlocks, start: 0, end: numBlocks, data: data, blocks: int64(numBlocks)})
				rp.reusedBlocks += int64(numBlocks)
				rp.totalHitBytes += int64(len(data))
			} else {
				rp.missed = append(rp.missed, resultUnit{h: h, start: 0, end: numBlocks, key: key})
			}
			continue
		}

		// Part straddles minT or maxT: reuse aligned interior chunks whose
		// blocks all lie strictly inside [minT, maxT], and scan edge blocks
		// fresh.
		p, lease, err := snap.PinPart(context.Background(), h)
		if err != nil {
			rp.hasUncacheable = true
			continue
		}
		chunkSize := reuseChunkSize(numBlocks)
		chunkKeys = chunkKeys[:0]
		chunkSpans = chunkSpans[:0]
		for start := 0; start < numBlocks; start += chunkSize {
			end := min(start+chunkSize, numBlocks)
			allUncut := true
			anyInRange := false
			for b := start; b < end; b++ {
				_, lo, hi := p.BlockStats(b)
				if hi < sig.minT || lo > sig.maxT {
					allUncut = false
					continue
				}
				anyInRange = true
				if lo < sig.minT || hi > sig.maxT {
					allUncut = false
				}
			}
			if !allUncut {
				if anyInRange {
					rp.hasUncacheable = true
				} else {
					rp.outOfRangeTimeSkips += int64(end - start)
				}
				continue
			}
			chunkKeys = append(chunkKeys, resultCacheKey{
				sigLo:  sig.sigLo,
				sigHi:  sig.sigHi,
				partID: partID,
				start:  uint32(start),
				end:    uint32(end),
			})
			chunkSpans = append(chunkSpans, [2]int{start, end})
		}
		lease.Release()

		if len(chunkKeys) == 0 {
			continue
		}
		if cap(chunkData) < len(chunkKeys) {
			chunkData = make([][]byte, len(chunkKeys))
		} else {
			chunkData = chunkData[:len(chunkKeys)]
			clear(chunkData)
		}
		cache.getBatch(partID, chunkKeys, chunkData)
		for i, sp := range chunkSpans {
			n := int64(sp[1] - sp[0])
			if chunkData[i] != nil {
				rp.hits = append(rp.hits, resultHit{partID: partID, numBlocks: numBlocks, start: sp[0], end: sp[1], data: chunkData[i], blocks: n})
				rp.reusedBlocks += n
				rp.totalHitBytes += int64(len(chunkData[i]))
			} else {
				rp.missed = append(rp.missed, resultUnit{h: h, start: sp[0], end: sp[1], key: chunkKeys[i]})
			}
		}
	}
	return rp
}

// buildSkip constructs the block skip predicate lazily only when uncacheable
// blocks need a snap.Scan pass, avoiding map allocations on cache-hit queries.
func (rp *reusePlan) buildSkip(counted *countedParts, sliced *timeSlicedParts) func(*part.Part, int) bool {
	if counted == nil && sliced == nil && len(rp.hits) == 0 && len(rp.missed) == 0 {
		return nil
	}
	var skippedParts map[uint64]struct{}
	var skippedRanges map[uint64][][2]int
	addSpan := func(partID uint64, numBlocks, start, end int) {
		if start == 0 && end == numBlocks {
			if skippedParts == nil {
				skippedParts = make(map[uint64]struct{}, len(rp.hits)+len(rp.missed))
			}
			skippedParts[partID] = struct{}{}
			return
		}
		if skippedRanges == nil {
			skippedRanges = make(map[uint64][][2]int, 4)
		}
		skippedRanges[partID] = append(skippedRanges[partID], [2]int{start, end})
	}
	for i := range rp.hits {
		addSpan(rp.hits[i].partID, rp.hits[i].numBlocks, rp.hits[i].start, rp.hits[i].end)
	}
	for i := range rp.missed {
		h := rp.missed[i].h
		addSpan(h.MetaCacheID(), h.MetaNumBlocks(), rp.missed[i].start, rp.missed[i].end)
	}
	return func(p *part.Part, block int) bool {
		if counted != nil && counted.skip(p, block) {
			return true
		}
		if sliced != nil && sliced.skip(p, block) {
			return true
		}
		id := p.CacheID()
		if _, ok := skippedParts[id]; ok {
			return true
		}
		for _, r := range skippedRanges[id] {
			if block >= r[0] && block < r[1] {
				return true
			}
		}
		return false
	}
}

// resetWorkerForUnit clears per-unit aggregation and counter state on w while
// preserving allocated arenas, tables, and scratch buffers for the next unit.
func resetWorkerForUnit(w *worker) {
	w.blocks = 0
	w.matched = 0
	w.undecoded = 0
	w.searched = 0
	w.unsearched = 0
	w.wordsByList = 0
	w.wordsByFilter = 0
	w.wordsByText = 0
	w.byDirectory = 0
	w.pagesRead = 0
	w.pagesSkipped = 0
	w.judgedColumns = 0
	w.ruledOut = 0
	clear(w.judged)
	w.releaseVerdictLUTs()
	w.byTime = 0
	w.byTimePartial = 0
	clear(w.timeMissed[:])
	w.partialCount = false
	w.agg.coded.blocks = 0

	a := &w.agg
	clear(a.floats)
	a.heap.reset()
	if a.table != nil {
		a.table.Clear()
	}
	a.staged = nil
	if len(a.plan.keys) == 0 {
		copy(a.words[:a.stride], a.plan.init)
		a.groups = 1
	} else {
		a.words = a.words[:0]
		a.global = a.global[:0]
		a.groups = 0
	}
}

func addWorkerStats(dst, src *worker) {
	dst.undecoded += src.undecoded
	dst.searched += src.searched
	dst.unsearched += src.unsearched
	dst.wordsByList += src.wordsByList
	dst.wordsByFilter += src.wordsByFilter
	dst.wordsByText += src.wordsByText
	dst.byDirectory += src.byDirectory
	dst.pagesRead += src.pagesRead
	dst.pagesSkipped += src.pagesSkipped
	dst.judgedColumns += src.judgedColumns
	dst.ruledOut += src.ruledOut
	dst.byTime += src.byTime
	dst.byTimePartial += src.byTimePartial
	dst.agg.coded.blocks += src.agg.coded.blocks
	for i := range dst.timeMissed {
		dst.timeMissed[i] += src.timeMissed[i]
	}
	dst.partialCount = dst.partialCount || src.partialCount
}

func addScanStats(dst *colstore.ScanStats, src colstore.ScanStats) {
	dst.Blocks += src.Blocks
	dst.SkippedByKey += src.SkippedByKey
	dst.SkippedByToken += src.SkippedByToken
	dst.SkippedByTime += src.SkippedByTime
	dst.SkippedAsEmpty += src.SkippedAsEmpty
	dst.Limited += src.Limited
}

// allocateUnitWorkers distributes up to budget cores across missed units
// proportionally to each unit's block count so no core idles when len(missed) < n.
func allocateUnitWorkers(missed []resultUnit, budget int) []int {
	alloc := make([]int, len(missed))
	used := 0
	for i := range missed {
		alloc[i] = 1
		used++
	}
	for used < budget {
		best := -1
		bestLoad := 0
		for i, u := range missed {
			blocks := u.end - u.start
			if alloc[i] >= blocks {
				continue
			}
			// Ceiling of blocks / alloc[i]: prioritize the unit with highest per-core load.
			load := (blocks + alloc[i] - 1) / alloc[i]
			if load > bestLoad {
				bestLoad = load
				best = i
			}
		}
		if best < 0 {
			break
		}
		alloc[best]++
		used++
	}
	return alloc
}

// runWithResultReuse executes an eligible aggregation using cached per-part
// and aligned-chunk partial aggregates, scanning only missed units and
// uncacheable blocks.
func (x *execution) runWithResultReuse(ctx context.Context, snap *colstore.Snapshot, scan colstore.ScanOptions, counted *countedParts, sliced *timeSlicedParts, rp *reusePlan, cache *ResultCache, n int) (colstore.ScanStats, error) {
	var totalStats colstore.ScanStats
	if sliced != nil {
		totalStats.SkippedByTime += sliced.skippedByTime
	}
	canBatch := scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap)
	if canBatch {
		scan.BatchFunc = x.execBatch
	}

	// When both uncacheable blocks and few multi-block missed units exist, run
	// them concurrently with proportional core allocation so cold misses match
	// full-snapshot scan parallelism without sequential barriers.
	if len(rp.missed) > 0 && len(rp.missed) < n && n > 1 {
		slices.SortFunc(rp.missed, func(a, b resultUnit) int {
			return cmp.Compare(b.end-b.start, a.end-a.start)
		})
		hasMultiBlock := rp.missed[0].end-rp.missed[0].start > 1
		if hasMultiBlock || rp.hasUncacheable {
			st, err := x.runConcurrentMissesAndUncacheable(ctx, snap, scan, counted, sliced, rp, cache, n)
			if err != nil {
				return st, err
			}
			addScanStats(&totalStats, st)
			if err := x.mergeHitBlobs(ctx, rp, cache, n); err != nil {
				return totalStats, err
			}
			return totalStats, nil
		}
	}

	// 1. Scan uncacheable blocks (edge-cut blocks and transient memory buffers).
	if rp.hasUncacheable {
		uncacheableScan := scan
		uncacheableScan.Skip = rp.buildSkip(counted, sliced)
		st, err := snap.Scan(ctx, uncacheableScan, x.block)
		if err != nil && err != errEnough {
			return totalStats, err
		}
		if err := x.budget.Err(); err != nil {
			return totalStats, err
		}
		addScanStats(&totalStats, st)
	} else {
		totalStats.SkippedByTime += rp.outOfRangeTimeSkips
	}

	// 2. Scan missed cacheable units in parallel across n workers.
	if len(rp.missed) > 0 {
		slices.SortFunc(rp.missed, func(a, b resultUnit) int {
			return cmp.Compare(b.end-b.start, a.end-a.start)
		})
		if err := x.runMissedUnitsParallel(ctx, snap, scan, rp.missed, cache, n, &totalStats); err != nil {
			return totalStats, err
		}
	}

	// 3. Merge cache hits directly into x.workers.
	if err := x.mergeHitBlobs(ctx, rp, cache, n); err != nil {
		return totalStats, err
	}
	return totalStats, nil
}

func (x *execution) mergeHitBlobs(ctx context.Context, rp *reusePlan, cache *ResultCache, n int) error {
	if len(rp.hits) == 0 {
		return nil
	}
	cache.reusedBlocks.Add(rp.reusedBlocks)
	if rp.totalHitBytes < parallelHitMergeBytes || len(rp.hits) < 4 || n <= 1 {
		w := x.workers[0]
		if w == nil {
			w = newWorker(x)
			x.workers[0] = w
		}
		for i := range rp.hits {
			if err := mergePartialBlob(w, rp.hits[i].data); err != nil {
				return err
			}
		}
		return nil
	}
	workers := min(n, len(rp.hits), max(2, int(rp.totalHitBytes/(256<<10))))
	chunk := (len(rp.hits) + workers - 1) / workers
	return forEachChecked(ctx, x.budget, workers, workers, func(slot, i int) error {
		lo := i * chunk
		hi := min(lo+chunk, len(rp.hits))
		if lo >= hi {
			return nil
		}
		w := x.workers[slot]
		if w == nil {
			w = newWorker(x)
			x.workers[slot] = w
		}
		for _, hit := range rp.hits[lo:hi] {
			if err := mergePartialBlob(w, hit.data); err != nil {
				return err
			}
		}
		return nil
	})
}

// runConcurrentMissesAndUncacheable runs uncacheable blocks on x concurrently
// with all missed units on isolated per-unit executions given proportional
// core budgets, then folds each unit into x.workers.
func (x *execution) runConcurrentMissesAndUncacheable(ctx context.Context, snap *colstore.Snapshot, baseScan colstore.ScanOptions, counted *countedParts, sliced *timeSlicedParts, rp *reusePlan, cache *ResultCache, n int) (colstore.ScanStats, error) {
	var totalStats colstore.ScanStats

	coreBudget := n
	uncacheableWorkers := 0
	if rp.hasUncacheable {
		// Keep at least 1 core for uncacheable and distribute remaining across missed.
		if coreBudget > len(rp.missed) {
			coreBudget--
			uncacheableWorkers = max(1, n-coreBudget)
		} else {
			uncacheableWorkers = 1
		}
	}
	unitWorkers := allocateUnitWorkers(rp.missed, coreBudget)

	type unitOutcome struct {
		ux      *execution
		active  []*worker
		merged  *worker
		stats   colstore.ScanStats
		spilled bool
		err     error
	}
	outcomes := make([]unitOutcome, len(rp.missed))
	defer func() {
		for i := range outcomes {
			if outcomes[i].ux != nil {
				outcomes[i].ux.release()
			}
		}
	}()

	var uncacheableStats colstore.ScanStats
	var uncacheableErr error
	var panics panicerr.Group
	var wg sync.WaitGroup

	// Run missed units concurrently in isolated executions.
	for i, u := range rp.missed {
		uwCount := unitWorkers[i]
		wg.Add(1)
		go func(idx int, u resultUnit, workers int) {
			defer wg.Done()
			defer panics.Recover(func(err error) { outcomes[idx].err = err })

			ux := &execution{
				limits:    x.limits,
				ctx:       ctx,
				budget:    x.budget,
				op:        x.op,
				scanText:  x.scanText,
				q:         x.q,
				workers:   make([]*worker, workers),
				partBits:  partitionBitsFor(workers, stageBudgetFor(x.budget)),
				condition: x.condition,
			}
			if len(x.q.agg.keys) > 1 {
				ux.others = newOtherGroups(x.budget, x.op)
			}
			outcomes[idx].ux = ux

			unitScan := baseScan
			unitScan.Workers = workers
			unitScan.Skip = nil
			if baseScan.BatchFunc != nil {
				unitScan.BatchFunc = ux.execBatch
			}
			unitScan.OnBatchDone = func() error {
				if ux.coded == nil {
					return nil
				}
				active := ux.workers[:0:0]
				for _, w := range ux.workers {
					if w != nil {
						active = append(active, w)
					}
				}
				return ux.finishCoded(active)
			}
			st, err := snap.ScanPartBlocks(ctx, u.h, u.start, u.end, unitScan, ux.block)
			if err != nil && err != errEnough {
				outcomes[idx].err = err
				return
			}
			if err := x.budget.Err(); err != nil {
				outcomes[idx].err = err
				return
			}
			outcomes[idx].stats = st

			active := ux.workers[:0:0]
			for _, w := range ux.workers {
				if w != nil {
					active = append(active, w)
				}
			}
			if err := ux.finishCoded(active); err != nil {
				outcomes[idx].err = err
				return
			}
			outcomes[idx].active = active
			if len(active) == 0 {
				if maxB := cache.maxEntryBytes(); maxB > 0 {
					if blob, ok := encodePartialAgg(x.q.agg, nil, nil, nil, 0, nil, 0, 0, maxB); ok {
						cache.put(u.key, blob)
					}
				}
				return
			}

			totalGroups := 0
			for _, w := range active {
				totalGroups += w.agg.groups
			}
			if ux.parts == nil && totalGroups <= resultCacheMaxEntryGroups {
				okCache := true
				totalAfterStaged := 0
				for _, w := range active {
					if w.agg.staged != nil {
						var err error
						okCache, err = absorbStagedIfSmall(w, w, resultCacheMaxEntryGroups)
						if err != nil {
							outcomes[idx].err = err
							return
						}
						if !okCache {
							break
						}
					}
					totalAfterStaged += w.agg.groups
					if totalAfterStaged > resultCacheMaxEntryGroups {
						okCache = false
						break
					}
				}
				if okCache {
					merged := active[0]
					for _, w := range active[1:] {
						if err := foldAggWorker(merged, w); err != nil {
							outcomes[idx].err = err
							return
						}
					}
					if merged.agg.staged == nil && merged.agg.groups <= resultCacheMaxEntryGroups {
						if maxB := cache.maxEntryBytes(); maxB > 0 {
							if blob, ok := encodePartialAgg(x.q.agg, merged.agg.table, merged.agg.words, &merged.agg.heap, merged.agg.groups, merged.agg.floats, merged.matched, merged.blocks, maxB); ok {
								cache.put(u.key, blob)
							}
						}
					}
					outcomes[idx].merged = merged
					return
				}
			}
			outcomes[idx].spilled = true
		}(i, u, uwCount)
	}

	// Run uncacheable blocks on x concurrently on the calling goroutine.
	if rp.hasUncacheable {
		uncacheableScan := baseScan
		uncacheableScan.Workers = uncacheableWorkers
		uncacheableScan.Skip = rp.buildSkip(counted, sliced)
		st, err := snap.Scan(ctx, uncacheableScan, x.block)
		if err != nil && err != errEnough {
			uncacheableErr = err
		} else {
			uncacheableStats = st
		}
	} else {
		totalStats.SkippedByTime += rp.outOfRangeTimeSkips
	}

	wg.Wait()
	if err := panics.Err(); err != nil {
		return totalStats, err
	}
	if uncacheableErr != nil {
		return totalStats, uncacheableErr
	}
	if err := x.budget.Err(); err != nil {
		return totalStats, err
	}
	addScanStats(&totalStats, uncacheableStats)

	// Collect stats and fold unit outcomes into x.workers.
	for i := range outcomes {
		o := &outcomes[i]
		if o.err != nil {
			return totalStats, o.err
		}
		addScanStats(&totalStats, o.stats)
		if len(o.active) == 0 {
			continue
		}
		dst := x.workers[0]
		if dst == nil {
			dst = newWorker(x)
			x.workers[0] = dst
		}
		for _, w := range o.active {
			addWorkerStats(dst, w)
		}
		if !o.spilled && o.merged != nil {
			if err := foldAggWorker(dst, o.merged); err != nil {
				return totalStats, err
			}
			continue
		}
		// High-cardinality unit spilled: fold losslessly into x.workers.
		for j, w := range o.active {
			w.agg.spill()
			w.agg.unstage()
			target := x.workers[j%n]
			if target == nil {
				target = newWorker(x)
				x.workers[j%n] = target
			}
			for a, f := range w.agg.floats {
				if f {
					target.agg.floats[a] = true
				}
			}
			target.blocks += w.blocks
			target.matched += w.matched
		}
		for p := range o.ux.parts {
			gp := &o.ux.parts[p]
			if gp.n > 0 {
				if err := foldGroupPartition(dst, gp); err != nil {
					return totalStats, err
				}
				gp.release()
			}
		}
	}

	return totalStats, nil
}

// runMissedUnitsParallel assigns whole missed units across n goroutines so
// each goroutine owns its unit exclusively with zero cross-worker contention.
func (x *execution) runMissedUnitsParallel(ctx context.Context, snap *colstore.Snapshot, baseScan colstore.ScanOptions, missed []resultUnit, cache *ResultCache, n int, totalStats *colstore.ScanStats) error {
	workers := min(n, len(missed))
	unitScan := baseScan
	unitScan.Workers = 1
	unitScan.Skip = nil

	type slotRunner struct {
		ux    *execution
		uw    *worker
		stats colstore.ScanStats
	}
	runners := make([]slotRunner, workers)
	defer func() {
		for i := range runners {
			if runners[i].ux != nil {
				runners[i].ux.release()
			}
		}
	}()

	err := forEachChecked(ctx, x.budget, len(missed), workers, func(slot, idx int) error {
		sr := &runners[slot]
		if sr.ux == nil {
			ux := &execution{
				limits:    x.limits,
				ctx:       ctx,
				budget:    x.budget,
				op:        x.op,
				scanText:  x.scanText,
				q:         x.q,
				workers:   make([]*worker, 1),
				partBits:  minPartitionBits,
				condition: x.condition,
			}
			if len(x.q.agg.keys) > 1 {
				ux.others = newOtherGroups(x.budget, x.op)
			}
			sr.ux = ux
			sr.uw = newWorker(ux)
			ux.workers[0] = sr.uw
		} else {
			resetWorkerForUnit(sr.uw)
		}

		u := missed[idx]
		uScan := unitScan
		if baseScan.BatchFunc != nil {
			uScan.BatchFunc = sr.ux.execBatch
		}
		uScan.OnBatchDone = func() error {
			if sr.ux.coded == nil {
				return nil
			}
			return sr.ux.finishCoded(sr.ux.workers[:1])
		}
		st, err := snap.ScanPartBlocks(ctx, u.h, u.start, u.end, uScan, sr.ux.block)
		if err != nil && err != errEnough {
			return err
		}
		if err := x.budget.Err(); err != nil {
			return err
		}
		addScanStats(&sr.stats, st)

		if err := sr.ux.finishCoded(sr.ux.workers[:1]); err != nil {
			return err
		}
		clear(sr.ux.coded)
		sr.ux.releaseVerdicts()

		dst := x.workers[slot]
		if dst == nil {
			dst = newWorker(x)
			x.workers[slot] = dst
		}
		addWorkerStats(dst, sr.uw)

		canCache := sr.ux.parts == nil && sr.uw.agg.groups <= resultCacheMaxEntryGroups
		if canCache && sr.uw.agg.staged != nil {
			var err error
			canCache, err = absorbStagedIfSmall(sr.uw, sr.uw, resultCacheMaxEntryGroups)
			if err != nil {
				return err
			}
		}
		if canCache && sr.uw.agg.staged == nil {
			if maxB := cache.maxEntryBytes(); maxB > 0 {
				if blob, ok := encodePartialAgg(x.q.agg, sr.uw.agg.table, sr.uw.agg.words, &sr.uw.agg.heap, sr.uw.agg.groups, sr.uw.agg.floats, sr.uw.matched, sr.uw.blocks, maxB); ok {
					cache.put(u.key, blob)
				}
			}
			return foldAggWorker(dst, sr.uw)
		}

		// High-cardinality unit spilled: skip caching and fold all staged
		// and partitioned groups losslessly into dst.
		sr.uw.agg.spill()
		sr.uw.agg.unstage()
		for i, f := range sr.uw.agg.floats {
			if f {
				dst.agg.floats[i] = true
			}
		}
		dst.blocks += sr.uw.blocks
		dst.matched += sr.uw.matched
		for p := range sr.ux.parts {
			gp := &sr.ux.parts[p]
			if gp.n > 0 {
				if err := foldGroupPartition(dst, gp); err != nil {
					return err
				}
				gp.release()
			}
		}
		return nil
	})

	for i := range runners {
		addScanStats(totalStats, runners[i].stats)
	}
	return err
}
