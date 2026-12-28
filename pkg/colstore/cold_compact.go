package colstore

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

const (
	// defaultColdRecompactRatio triggers range-scoped cold re-compaction when
	// delta rows exceed 1/8 of the cold base run's rows (preserving the 7/8
	// settled rule).
	defaultColdRecompactRatio = 0.125
	// defaultColdRecompactMaxDeltas triggers range-scoped cold re-compaction
	// once a cold partition accumulates more than 8 delta runs.
	defaultColdRecompactMaxDeltas = 8
	// defaultColdRecompactAfter coalesces late stragglers into a cold
	// partition after 24 hours of quiet time since the last arrival.
	defaultColdRecompactAfter = 24 * time.Hour
)

// ColdCompactionObserver optionally receives range-scoped cold compaction
// metrics when implemented by StoreOptions.WriteObserver.
type ColdCompactionObserver interface {
	ObserveColdCompaction(partsSkipped int, coldBytesRead int64)
}

// ColdCompactionStats reports cumulative range-scoped cold compaction totals
// recorded by a Store since open.
type ColdCompactionStats struct {
	Compactions   int64
	PartsSkipped  int64
	ColdBytesRead int64
}

type coldCompactJob struct {
	partition   int64
	baseRun     uint64
	baseTier    int
	baseLoc     manifest.Location
	baseParts   int
	baseRows    uint64
	coldInputs  []*Handle // strictly overlapping subset of baseRun (or nearest neighbor / empty for gap promotion)
	deltaRuns   []sortedRun
	deltaInputs []*Handle // all delta runs in partition
	targetLo    part.Bound
	targetHi    part.Bound
	promoteOnly bool
}

type coldPartitionState struct {
	partition   int64
	baseRun     sortedRun
	baseLoc     manifest.Location
	baseRows    uint64
	tier0Deltas []sortedRun
	tierNDeltas []sortedRun
	allDeltas   []sortedRun
	deltaRows   uint64
	hasColdBase bool
}

func isColdLocation(loc manifest.Location) bool {
	return loc == manifest.LocationS3 || loc == manifest.LocationLocalCold
}

// mayHaveColdParts is an O(1) fast-path check so Mode A (local-only without a
// cold local volume) bypasses all cold-compaction logic with zero overhead.
func (s *Store) mayHaveColdParts() bool {
	return s.dir.mode != StorageModeLocal || s.dir.coldPath != ""
}

func (s *Store) coldRecompactRatio() float64 {
	if s.opts.ColdRecompactRatio > 0 {
		return s.opts.ColdRecompactRatio
	}
	return defaultColdRecompactRatio
}

func (s *Store) coldRecompactMaxDeltas() int {
	if s.opts.ColdRecompactMaxDeltas > 0 {
		return s.opts.ColdRecompactMaxDeltas
	}
	return defaultColdRecompactMaxDeltas
}

func (s *Store) coldRecompactAfter() time.Duration {
	if s.opts.ColdRecompactAfter < 0 {
		return 0
	}
	if s.opts.ColdRecompactAfter > 0 {
		return s.opts.ColdRecompactAfter
	}
	return defaultColdRecompactAfter
}

// ColdCompactionStats returns cumulative range-scoped cold compaction counts
// recorded by this store since open.
func (s *Store) ColdCompactionStats() ColdCompactionStats {
	return ColdCompactionStats{
		Compactions:   s.coldCompactions.Load(),
		PartsSkipped:  s.coldPartsSkipped.Load(),
		ColdBytesRead: s.coldBytesRead.Load(),
	}
}

// comparePartBounds orders disjoint sorted parts canonically by
// (FirstKey, LastKey, MinTime, MaxTime) using only manifest/opened metadata
// with zero allocations and zero S3 GETs.
//
// For any two disjoint parts A before B in a sorted run,
// A.FirstKey <= A.LastKey <= B.FirstKey <= B.LastKey.
// If A.FirstKey == B.FirstKey, A is necessarily homogeneous on that key;
// either A.LastKey < B.LastKey or both are homogeneous on the same key and
// ordered by (MinTime, MaxTime).
func comparePartBounds(a, b *Handle) int {
	aFirst, aLast := a.MetaKeyBounds()
	bFirst, bLast := b.MetaKeyBounds()
	if c := cmp.Compare(aFirst, bFirst); c != 0 {
		return c
	}
	if c := cmp.Compare(aLast, bLast); c != 0 {
		return c
	}
	aMin, aMax := a.MetaTimeBounds()
	bMin, bMax := b.MetaTimeBounds()
	if c := cmp.Compare(aMin, bMin); c != 0 {
		return c
	}
	return cmp.Compare(aMax, bMax)
}

// selectOverlappingColdParts returns the minimal contiguous slice of disjoint
// baseParts whose [FirstBound, LastBound] intersects any part in deltaParts.
// BaseParts must be sorted by ascending FirstBound.
func selectOverlappingColdParts(baseParts, deltaParts []*Handle) []*Handle {
	loIdx, hiIdx, _, _, _, _, _ := findOverlappingColdRange(baseParts, deltaParts)
	if loIdx >= hiIdx {
		return nil
	}
	return baseParts[loIdx:hiIdx]
}

// findOverlappingColdRange finds the minimal contiguous half-open index range
// [loIdx, hiIdx) in sorted disjoint baseParts overlapping the overall
// (sort_key, _time) envelope of deltaParts. When loIdx == hiIdx (no overlap),
// loIdx is the exact sorted insertion point in baseParts.
//
// Runs with zero heap allocations and zero S3 GETs using only Handle metadata.
func findOverlappingColdRange(baseParts, deltaParts []*Handle) (
	loIdx, hiIdx int,
	deltaLoKey, deltaHiKey string,
	deltaLoTime, deltaHiTime int64,
	hasKeys bool,
) {
	m := len(baseParts)
	if m == 0 || len(deltaParts) == 0 {
		return 0, 0, "", "", 0, 0, false
	}

	if fk, _ := baseParts[0].MetaKeyBounds(); len(fk) > 0 {
		hasKeys = true
	}

	first := true
	for _, d := range deltaParts {
		fk, lk := d.MetaKeyBounds()
		minT, maxT := d.MetaTimeBounds()
		if len(fk) > 0 || len(lk) > 0 {
			hasKeys = true
		}
		if first {
			deltaLoKey, deltaLoTime = fk, minT
			deltaHiKey, deltaHiTime = lk, maxT
			first = false
			continue
		}
		if fk < deltaLoKey || (fk == deltaLoKey && minT < deltaLoTime) {
			deltaLoKey, deltaLoTime = fk, minT
		}
		if lk > deltaHiKey || (lk == deltaHiKey && maxT > deltaHiTime) {
			deltaHiKey, deltaHiTime = lk, maxT
		}
	}

	if !hasKeys {
		// Time-ordered: baseParts[i].MinTime and MaxTime are strictly monotonic.
		i, j := 0, m
		for i < j {
			h := int(uint(i+j) >> 1)
			_, maxT := baseParts[h].MetaTimeBounds()
			if maxT < deltaLoTime {
				i = h + 1
			} else {
				j = h
			}
		}
		loIdx = i

		i, j = loIdx, m
		for i < j {
			h := int(uint(i+j) >> 1)
			minT, _ := baseParts[h].MetaTimeBounds()
			if minT <= deltaHiTime {
				i = h + 1
			} else {
				j = h
			}
		}
		hiIdx = i
		return loIdx, hiIdx, deltaLoKey, deltaHiKey, deltaLoTime, deltaHiTime, false
	}

	// Key-ordered: FirstKey and LastKey are monotonically non-decreasing across
	// disjoint baseParts. Binary-search on keys first, then tighten boundary
	// parts whose key matches deltaLoKey or deltaHiKey using timestamps.
	i, j := 0, m
	for i < j {
		h := int(uint(i+j) >> 1)
		_, lk := baseParts[h].MetaKeyBounds()
		if lk < deltaLoKey {
			i = h + 1
		} else {
			j = h
		}
	}
	loIdx = i

	i, j = loIdx, m
	for i < j {
		h := int(uint(i+j) >> 1)
		fk, _ := baseParts[h].MetaKeyBounds()
		if fk <= deltaHiKey {
			i = h + 1
		} else {
			j = h
		}
	}
	hiIdx = i

	for loIdx < hiIdx {
		_, lk := baseParts[loIdx].MetaKeyBounds()
		if lk != deltaLoKey {
			break
		}
		_, maxT := baseParts[loIdx].MetaTimeBounds()
		if loIdx+1 < m {
			nfk, nlk := baseParts[loIdx+1].MetaKeyBounds()
			if nfk == lk && nlk == lk {
				nMinT, _ := baseParts[loIdx+1].MetaTimeBounds()
				if nMinT < maxT {
					maxT = nMinT
				}
			}
		}
		if maxT < deltaLoTime {
			loIdx++
			continue
		}
		break
	}

	for hiIdx > loIdx {
		fk, _ := baseParts[hiIdx-1].MetaKeyBounds()
		if fk != deltaHiKey {
			break
		}
		minT, _ := baseParts[hiIdx-1].MetaTimeBounds()
		if hiIdx-2 >= 0 {
			pfk, plk := baseParts[hiIdx-2].MetaKeyBounds()
			if pfk == fk && plk == fk {
				_, pMaxT := baseParts[hiIdx-2].MetaTimeBounds()
				if pMaxT > minT {
					minT = pMaxT
				}
			}
		}
		if minT > deltaHiTime {
			hiIdx--
			continue
		}
		break
	}

	return loIdx, hiIdx, deltaLoKey, deltaHiKey, deltaLoTime, deltaHiTime, true
}

func (s *Store) canWriteColdLocation(loc manifest.Location) bool {
	switch loc {
	case manifest.LocationS3:
		return s.dir.objStore != nil && s.dir.s3Manifest != nil
	case manifest.LocationLocalCold:
		return s.dir.ColdPath() != "" && !s.dir.ColdUnavailable()
	default:
		return false
	}
}

// classifyColdPartition splits a single partition's handles into its largest
// cold base run (LocationS3 or LocationLocalCold, Tier > 0) and all remaining
// delta runs. Returns hasColdBase=false when no eligible cold base run exists.
func (s *Store) classifyColdPartition(partition int64, parts []*Handle) coldPartitionState {
	st := coldPartitionState{partition: partition}
	if len(parts) == 0 {
		return st
	}

	byRun := make(map[uint64]int, 8)
	var runs []sortedRun
	var runRows []uint64
	for _, h := range parts {
		idx, ok := byRun[h.Run]
		if !ok {
			idx = len(runs)
			byRun[h.Run] = idx
			runs = append(runs, sortedRun{id: h.Run, tier: h.Tier, partition: partition})
			runRows = append(runRows, 0)
		}
		runs[idx].parts = append(runs[idx].parts, h)
		runRows[idx] += h.MetaRows()
	}

	bestIdx := -1
	var bestLoc manifest.Location
	for i := range runs {
		r := &runs[i]
		if r.tier <= 0 || len(r.parts) == 0 || deferredRun(*r) {
			continue
		}
		loc := r.parts[0].Entry.Location
		if !isColdLocation(loc) || !s.canWriteColdLocation(loc) {
			continue
		}
		uniform := true
		for _, h := range r.parts[1:] {
			if h.Entry.Location != loc {
				uniform = false
				break
			}
		}
		if !uniform {
			continue
		}
		if bestIdx < 0 ||
			runRows[i] > runRows[bestIdx] ||
			(runRows[i] == runRows[bestIdx] && (r.tier > runs[bestIdx].tier || (r.tier == runs[bestIdx].tier && r.id < runs[bestIdx].id))) {
			bestIdx = i
			bestLoc = loc
		}
	}
	if bestIdx < 0 {
		return st
	}

	st.hasColdBase = true
	st.baseRun = runs[bestIdx]
	st.baseLoc = bestLoc
	st.baseRows = runRows[bestIdx]
	slices.SortFunc(st.baseRun.parts, comparePartBounds)

	for i := range runs {
		if i == bestIdx {
			continue
		}
		r := runs[i]
		st.allDeltas = append(st.allDeltas, r)
		st.deltaRows += runRows[i]
		if r.tier == 0 {
			st.tier0Deltas = append(st.tier0Deltas, r)
		} else {
			st.tierNDeltas = append(st.tierNDeltas, r)
		}
	}
	sortRunByID := func(a, b sortedRun) int { return cmp.Compare(a.id, b.id) }
	slices.SortFunc(st.allDeltas, sortRunByID)
	slices.SortFunc(st.tier0Deltas, sortRunByID)
	slices.SortFunc(st.tierNDeltas, sortRunByID)
	return st
}

// closedColdBaseRuns returns the cold base run ID for each closed partition
// that currently has an eligible cold base run, so tier-based fan-in merges
// never pull a cold base run into a full-partition rewrite.
func (s *Store) closedColdBaseRuns(parts []*Handle, now int64) map[int64]uint64 {
	width := int64(s.opts.Partition)
	if width <= 0 || !s.mayHaveColdParts() {
		return nil
	}
	grace := min(width, int64(time.Hour))
	byPart := map[int64][]*Handle{}
	for _, h := range parts {
		if s.endsBy(h.Partition, now-grace) {
			byPart[h.Partition] = append(byPart[h.Partition], h)
		}
	}
	if len(byPart) == 0 {
		return nil
	}
	var out map[int64]uint64
	for p, ph := range byPart {
		st := s.classifyColdPartition(p, ph)
		if st.hasColdBase {
			if out == nil {
				out = make(map[int64]uint64, len(byPart))
			}
			out[p] = st.baseRun.id
		}
	}
	return out
}

// shouldRecompactCold reports whether a closed cold partition with deltas has
// met any cold re-compaction trigger (row ratio, delta run count, or quiet
// time). Caller must hold s.mu.
func (s *Store) shouldRecompactCold(st *coldPartitionState, now int64, initQuiet bool) bool {
	if len(st.allDeltas) == 0 {
		return false
	}
	if st.baseRows == 0 || float64(st.deltaRows) > float64(st.baseRows)*s.coldRecompactRatio() {
		return true
	}
	if len(st.allDeltas) > s.coldRecompactMaxDeltas() {
		return true
	}
	if after := s.coldRecompactAfter(); after > 0 {
		lastArr := s.arrived[st.partition]
		if lastArr == 0 {
			if s.coldQuietSince != nil {
				lastArr = s.coldQuietSince[st.partition]
			}
			if lastArr == 0 && initQuiet {
				if s.coldQuietSince == nil {
					s.coldQuietSince = make(map[int64]int64)
				}
				s.coldQuietSince[st.partition] = now
				lastArr = now
			}
		}
		if lastArr > 0 && now-lastArr >= int64(after) {
			return true
		}
	}
	return false
}

func hasComparableColdBounds(st *coldPartitionState, hasSortKey bool) bool {
	if !hasSortKey {
		return true
	}
	for _, h := range st.baseRun.parts {
		fk, lk := h.MetaKeyBounds()
		if len(fk) == 0 || len(lk) == 0 {
			return false
		}
	}
	for _, r := range st.allDeltas {
		for _, h := range r.parts {
			fk, lk := h.MetaKeyBounds()
			if len(fk) == 0 || len(lk) == 0 {
				return false
			}
		}
	}
	return true
}

// planColdCompact builds a range-scoped coldCompactJob for st when the
// overlapping subset covers at most 75% of baseRun's parts. Returns ok=false
// when the caller should fall back to standard full-run mergeRuns.
func (s *Store) planColdCompact(st *coldPartitionState) (coldCompactJob, bool) {
	if !st.hasColdBase || len(st.allDeltas) == 0 {
		return coldCompactJob{}, false
	}
	if !hasComparableColdBounds(st, len(s.opts.SortKey) > 0) {
		return coldCompactJob{}, false
	}

	var deltaInputs []*Handle
	for _, r := range st.allDeltas {
		deltaInputs = append(deltaInputs, r.parts...)
	}

	loIdx, hiIdx, dLoKey, dHiKey, dLoTime, dHiTime, hasKeys := findOverlappingColdRange(st.baseRun.parts, deltaInputs)
	totalBase := len(st.baseRun.parts)
	overlapCount := hiIdx - loIdx

	var (
		coldInputs  []*Handle
		promoteOnly bool
	)
	if overlapCount == 0 {
		// Boundary extension without overlap: promote/write delta directly into
		// baseRun if large enough, else merge with its single nearest neighbor.
		if st.deltaRows >= mergedPartRows {
			promoteOnly = true
		} else {
			var neighbor *Handle
			switch {
			case loIdx <= 0:
				neighbor = st.baseRun.parts[0]
			case loIdx >= totalBase:
				neighbor = st.baseRun.parts[totalBase-1]
			default:
				left, right := st.baseRun.parts[loIdx-1], st.baseRun.parts[loIdx]
				if left.MetaSize() < right.MetaSize() || (left.MetaSize() == right.MetaSize() && left.MetaRows() <= right.MetaRows()) {
					neighbor = left
				} else {
					neighbor = right
				}
			}
			coldInputs = []*Handle{neighbor}
		}
	} else {
		coldInputs = slices.Clone(st.baseRun.parts[loIdx:hiIdx])
	}

	// Fall back to standard full-run mergeRuns when overlapping subset exceeds
	// 75% of the cold base run so output cut boundaries stay balanced.
	if len(coldInputs)*4 > totalBase*3 {
		return coldCompactJob{}, false
	}

	var targetLo, targetHi part.Bound
	if hasKeys {
		targetLo = part.Bound{Key: []byte(dLoKey), Time: dLoTime, HasTime: true}
		targetHi = part.Bound{Key: []byte(dHiKey), Time: dHiTime, HasTime: true}
	} else {
		targetLo = part.Bound{Time: dLoTime, HasTime: true}
		targetHi = part.Bound{Time: dHiTime, HasTime: true}
	}

	return coldCompactJob{
		partition:   st.partition,
		baseRun:     st.baseRun.id,
		baseTier:    st.baseRun.tier,
		baseLoc:     st.baseLoc,
		baseParts:   totalBase,
		baseRows:    st.baseRows,
		coldInputs:  coldInputs,
		deltaRuns:   st.allDeltas,
		deltaInputs: deltaInputs,
		targetLo:    targetLo,
		targetHi:    targetHi,
		promoteOnly: promoteOnly,
	}, true
}

func (job *coldCompactJob) allInputs() []*Handle {
	out := make([]*Handle, 0, len(job.coldInputs)+len(job.deltaInputs))
	out = append(out, job.coldInputs...)
	out = append(out, job.deltaInputs...)
	return out
}

func canPromoteInPlace(job *coldCompactJob) bool {
	if !job.promoteOnly || len(job.coldInputs) != 0 || len(job.deltaRuns) != 1 {
		return false
	}
	if job.deltaRuns[0].tier <= 0 || deferredRun(job.deltaRuns[0]) {
		return false
	}
	for _, h := range job.deltaInputs {
		if h.Entry.Location != job.baseLoc {
			return false
		}
	}
	return true
}

// openHandlesForMerge opens and pins only the selected inputs concurrently when
// multiple unopened lazy or evicted handles must be loaded.
func openHandlesForMerge(ctx context.Context, inputs []*Handle) ([]*part.Part, []PartLease, error) {
	srcs := make([]*part.Part, len(inputs))
	leases := make([]PartLease, len(inputs))
	var needOpen []int
	for i, h := range inputs {
		if p, lease, ok := h.TryPin(); ok {
			srcs[i] = p
			leases[i] = lease
			continue
		}
		needOpen = append(needOpen, i)
	}
	if len(needOpen) == 0 {
		return srcs, leases, nil
	}
	if len(needOpen) == 1 {
		idx := needOpen[0]
		p, lease, err := inputs[idx].PinSoft(ctx)
		if err != nil {
			releaseLeases(leases)
			return nil, nil, err
		}
		srcs[idx] = p
		leases[idx] = lease
		return srcs, leases, nil
	}
	errs := make([]error, len(needOpen))
	workers := min(len(needOpen), max(4, runtime.GOMAXPROCS(0)))
	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := int(next.Add(1)) - 1; k < len(needOpen); k = int(next.Add(1)) - 1 {
				if err := ctx.Err(); err != nil {
					errs[k] = err
					continue
				}
				idx := needOpen[k]
				srcs[idx], leases[idx], errs[k] = inputs[idx].PinSoft(ctx)
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			releaseLeases(leases)
			return nil, nil, err
		}
	}
	return srcs, leases, nil
}

// mergeColdOverlap downloads and merges ONLY job.coldInputs + job.deltaInputs,
// writing replacement LXPT v1 parts tagged with job.baseRun and job.baseTier
// so untouched cold parts of baseRun stay intact on S3 / cold local storage
// and baseRun remains strictly disjoint and sorted.
func (s *Store) mergeColdOverlap(job coldCompactJob) (err error) {
	defer recoverWrite(&err)
	started := time.Now()
	partsSkipped := max(0, job.baseParts-len(job.coldInputs))

	// Zero-I/O boundary promotion fast path: delta is already a cold Tier>0
	// sorted run fitting cleanly into a non-overlapping gap past mergedPartRows.
	if canPromoteInPlace(&job) {
		if beforeMergeCommit != nil {
			beforeMergeCommit(PartMeta{Run: job.baseRun, Tier: job.baseTier, Partition: job.partition})
		}
		promoted, err := s.dir.CommitPromoteParts(job.deltaInputs, job.baseRun, job.baseTier)
		if err != nil {
			return err
		}
		elapsed := time.Since(started)
		s.recordColdCompaction(partsSkipped, 0, elapsed, 0, 0)
		s.emitPartHandles("cold_recompact", promoted, job.deltaInputs, elapsed, 0, nil)
		s.clearColdQuietSince(job.partition)
		s.opts.Admission.ObserveMergeDrain(elapsed, 0, len(job.deltaRuns))
		s.countRuns()
		return nil
	}

	inputs := job.allInputs()
	var coldBytesRead int64
	for _, h := range job.coldInputs {
		coldBytesRead += int64(h.MetaSize())
	}

	srcs, leases, err := openHandlesForMerge(s.mergeCtx, inputs)
	if err != nil {
		if s.closed.Load() {
			return errStopped
		}
		return err
	}
	defer releaseLeases(leases)

	var rows uint64
	for _, p := range srcs {
		rows += p.Rows
	}

	coresLimit := runtime.GOMAXPROCS(0)
	if s.workerPool != nil {
		coresLimit = max(1, s.workerPool.Limit())
	} else if s.opts.MergeWorkers != nil {
		coresLimit = max(1, cap(s.opts.MergeWorkers))
	}
	numRuns := len(job.deltaRuns)
	if len(job.coldInputs) > 0 {
		numRuns++
	}
	avgPartRows := max(uint64(mergedPartRows), min(uint64(maxMergedPartRows), job.baseRows/uint64(max(job.baseParts, 1))))
	wantParts := int((rows + avgPartRows/2) / avgPartRows)
	n := max(1, min(wantParts, mergeRangeCount(rows, coresLimit, numRuns, s.opts.BlockRows)))

	rm := &rangeMerges{
		s:          s,
		srcs:       srcs,
		runs:       numRuns,
		opts:       s.partOptions(),
		workerPool: s.workerPool,
		targetLoc:  job.baseLoc,
	}
	rm.opts.Intermediate = false
	if rm.opts.FilterGroupBlocks == 0 {
		rm.opts.FilterGroupBlocks = part.CompactFilterGroupBlocks
	}
	if rm.opts.FilterGroupBytes == 0 {
		rm.opts.FilterGroupBytes = part.CompactFilterGroupBytes
	}

	flushed := make(map[*part.Part]bool, len(inputs))
	for i, h := range inputs {
		flushed[srcs[i]] = h.Tier == 0 || h.MetaDeferredIndexes() || srcs[i].DeferredIndexes()
	}
	rm.opts.Stored = func(p *part.Part) bool { return !flushed[p] }

	if err := rm.plan(s.mergeCtx, n); err != nil {
		if errors.Is(err, ErrMergeMemory) && len(job.deltaRuns) > 2 {
			// Consolidate deltas first to shrink fan-in; the next kick retries
			// the cold range merge with a single consolidated delta run.
			return s.mergeRuns(job.deltaRuns, true, false)
		}
		if s.closed.Load() {
			return errStopped
		}
		var memory *MergeMemoryError
		if errors.As(err, &memory) {
			memory.run = job.baseRun
		}
		return err
	}

	rm.meta = PartMeta{Run: job.baseRun, Tier: job.baseTier, Partition: job.partition}
	defer func() {
		abortFiles(rm.files)
	}()
	err = rm.run(s.mergeCtx, s.cores)
	if err != nil || s.closed.Load() {
		if err == nil || errors.Is(err, context.Canceled) {
			return errStopped
		}
		return err
	}
	if beforeMergeCommit != nil {
		beforeMergeCommit(rm.meta)
	}
	files := rm.files
	rm.files = nil
	added, err := s.dir.Commit(files, inputs)
	if err != nil {
		s.emitPartHandles("cold_recompact", nil, inputs, time.Since(started), 0, err)
		return err
	}

	var readBytes, writtenBytes int64
	for _, h := range inputs {
		readBytes += int64(h.MetaSize())
	}
	for _, f := range files {
		writtenBytes += f.size
	}
	elapsed := time.Since(started)
	s.recordColdCompaction(partsSkipped, coldBytesRead, elapsed, readBytes, writtenBytes)
	s.emitPartHandles("cold_recompact", added, inputs, elapsed, 0, nil)
	s.clearColdQuietSince(job.partition)
	s.opts.Admission.ObserveMergeDrain(elapsed, max(0, len(inputs)-len(added)), len(job.deltaRuns))
	s.countRuns()

	return nil
}

func (s *Store) recordColdCompaction(partsSkipped int, coldBytesRead int64, elapsed time.Duration, totalRead, totalWritten int64) {
	s.coldCompactions.Add(1)
	if partsSkipped > 0 {
		s.coldPartsSkipped.Add(int64(partsSkipped))
	}
	if coldBytesRead > 0 {
		s.coldBytesRead.Add(coldBytesRead)
	}
	if s.opts.WriteObserver != nil {
		if totalRead > 0 || totalWritten > 0 {
			s.opts.WriteObserver.ObserveMerge(elapsed, totalRead, totalWritten)
		}
		if co, ok := s.opts.WriteObserver.(ColdCompactionObserver); ok {
			co.ObserveColdCompaction(partsSkipped, coldBytesRead)
		}
	}
}

func (s *Store) clearColdQuietSince(partition int64) {
	s.mu.Lock()
	delete(s.coldQuietSince, partition)
	s.mu.Unlock()
}

// coldClosedPlan produces delta consolidation runs and cold range-scoped
// compaction jobs (or full-run fallbacks) for closed cold partitions in free.
// Caller must hold s.mu.
func (s *Store) coldClosedPlan(free []*Handle, skip map[int64]bool, now int64) (
	normalSets [][]sortedRun,
	coldJobs []coldCompactJob,
) {
	width := int64(s.opts.Partition)
	if width <= 0 || s.mergePolicy().FanIn < 2 || !s.mayHaveColdParts() {
		return nil, nil
	}
	grace := min(width, int64(time.Hour))
	byPart := map[int64][]*Handle{}
	var partitions []int64
	for _, h := range free {
		if skip[h.Partition] || !s.endsBy(h.Partition, now-grace) || now-s.arrived[h.Partition] < int64(closedQuiet) {
			continue
		}
		if _, seen := byPart[h.Partition]; !seen {
			partitions = append(partitions, h.Partition)
		}
		byPart[h.Partition] = append(byPart[h.Partition], h)
	}
	slices.Sort(partitions)
	for _, p := range partitions {
		st := s.classifyColdPartition(p, byPart[p])
		if !st.hasColdBase || len(st.allDeltas) == 0 {
			continue
		}
		// Step 1: Consolidate multiple Tier-0 delta runs among themselves first
		// so a trickle of late flushes produces one delta merge with 0 cold reads.
		if len(st.tier0Deltas) > 1 {
			normalSets = append(normalSets, narrowed([][]sortedRun{st.tier0Deltas}, s.widest())...)
			continue
		}
		// Step 2: Check cold re-compaction trigger (ratio, max deltas, quiet time).
		if s.shouldRecompactCold(&st, now, true) {
			if job, ok := s.planColdCompact(&st); ok {
				coldJobs = append(coldJobs, job)
			} else {
				all := append([]sortedRun{st.baseRun}, st.allDeltas...)
				normalSets = append(normalSets, narrowed([][]sortedRun{all}, s.widest())...)
			}
			continue
		}
		// Step 3: Below cold trigger — still rewrite lone Tier-0 or deferred
		// Tier-N deltas to build their word lists while leaving cold parts untouched.
		if len(st.tier0Deltas) == 1 {
			normalSets = append(normalSets, st.tier0Deltas)
		} else {
			for _, r := range st.tierNDeltas {
				if deferredRun(r) {
					normalSets = append(normalSets, []sortedRun{r})
					break
				}
			}
		}
	}
	return normalSets, coldJobs
}

// coldWholeDue returns the due run counts for closed cold partitions. Caller
// must hold s.mu.
func (s *Store) coldWholeDue(parts []*Handle, now int64) (due map[int64]int, coldParts map[int64]bool) {
	width := int64(s.opts.Partition)
	if width <= 0 || s.mergePolicy().FanIn < 2 || !s.mayHaveColdParts() {
		return nil, nil
	}
	grace := min(width, int64(time.Hour))
	byPart := map[int64][]*Handle{}
	for _, h := range parts {
		if s.endsBy(h.Partition, now-grace) {
			byPart[h.Partition] = append(byPart[h.Partition], h)
		}
	}
	for p, ph := range byPart {
		st := s.classifyColdPartition(p, ph)
		if !st.hasColdBase {
			continue
		}
		if coldParts == nil {
			coldParts = make(map[int64]bool)
		}
		coldParts[p] = true
		if len(st.allDeltas) == 0 {
			continue
		}
		deferredCount := 0
		for _, r := range st.tierNDeltas {
			if deferredRun(r) {
				deferredCount++
			}
		}
		switch {
		case len(st.tier0Deltas) > 1:
			if due == nil {
				due = make(map[int64]int)
			}
			due[p] = len(st.tier0Deltas)
		case s.shouldRecompactCold(&st, now, false):
			if due == nil {
				due = make(map[int64]int)
			}
			due[p] = 1 + len(st.allDeltas)
		case len(st.tier0Deltas) == 1:
			if due == nil {
				due = make(map[int64]int)
			}
			due[p] = 1
		case deferredCount > 0:
			if due == nil {
				due = make(map[int64]int)
			}
			due[p] = deferredCount
		}
	}
	return due, coldParts
}
