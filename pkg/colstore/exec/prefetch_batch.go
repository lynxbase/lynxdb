package exec

import (
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// localIntraBlockCoalesceGap bridges adjacent column spans inside the same
	// matching block across intermediate columns up to 64 KiB (matching cloud
	// NVMe / GP3 1000 MB/s / 16K IOPS = 64 KiB/IO crossover) without bridging
	// across neighboring skipped blocks.
	localIntraBlockCoalesceGap = 64 << 10

	// localLikelyPostMaxBytes bounds speculative pre-filter read-ahead of
	// post-filter group/projection columns on blocks whose unlisted/unindexed
	// text predicate already passed the block token Bloom filter.
	localLikelyPostMaxBytes = 64 << 10

	// localSmallPagedDictMax is the chunk byte threshold (matching one 128 KiB
	// Linux readahead window) up to which a paged dictionary column matched by a
	// multi-word token predicate advises its whole chunk in one contiguous read
	// instead of splitting front, codes, and synchronous TextOf page faults.
	localSmallPagedDictMax = 128 << 10
)

func (x *execution) partNeedsLocalBatchPrefetch(w *worker, pb *part.Block, p *part.Part) bool {
	nb := p.NumBlocks()
	if nb == 0 {
		return false
	}
	first, end := 0, nb
	if kf := &x.q.opts.Key; p.Ordered() && len(kf.Paths) > 0 && len(kf.In) == 0 && !kf.InRange {
		sk := p.SortKey()
		if len(kf.Paths) <= len(sk) {
			match := true
			for i, kp := range kf.Paths {
				if sk[i] != kp {
					match = false

					break
				}
			}
			if match {
				var keyPrefix [128]byte
				prefix := keyPrefix[:0]
				for _, v := range kf.Values {
					prefix = part.AppendKeyString(prefix, v)
				}
				first, end = p.BlocksWithKeyPrefix(prefix)
				if first >= end {
					return false
				}
			}
		}
	}
	if x.blockNeedsLocalPrefetch(w, pb, p, first) {
		return true
	}
	if end-first > 2 && x.blockNeedsLocalPrefetch(w, pb, p, first+(end-first)/2) {
		return true
	}
	if end-first > 1 && x.blockNeedsLocalPrefetch(w, pb, p, end-1) {
		return true
	}

	return false
}

func (x *execution) snapNeedsLocalBatchPrefetch(snap *colstore.Snapshot) bool {
	if snap == nil {
		return false
	}
	needsPin := snap.NeedsPin()
	totalBlocks := 0
	hasUnopenLocal := false
	hasOpenAhead := false
	for _, h := range snap.Parts() {
		if h == nil || h.Entry.Location == manifest.LocationS3 {
			continue
		}
		if !h.IsOpen() {
			if nb := h.MetaNumBlocks(); nb > 0 {
				totalBlocks += nb
				hasUnopenLocal = true
			}
		} else if needsPin {
			if nb := h.MetaNumBlocks(); nb > 0 {
				totalBlocks += nb
				hasOpenAhead = true
			}
		} else if p, lease, ok := snap.TryPinPart(h); ok {
			nb := p.NumBlocks()
			ahead := nb > 0 && p.HasLocalReadAhead()
			lease.Release()
			totalBlocks += nb
			if ahead {
				hasOpenAhead = true
			}
		} else if nb := h.MetaNumBlocks(); nb > 0 {
			totalBlocks += nb
			hasUnopenLocal = true
		}
		if hasUnopenLocal && totalBlocks >= 2 {
			return true
		}
		if hasOpenAhead && !needsPin && totalBlocks >= 2 {
			break
		}
	}
	if totalBlocks < 2 {
		return false
	}
	if hasUnopenLocal {
		return true
	}
	if !hasOpenAhead {
		return false
	}
	w := x.workers[0]
	if w == nil {
		w = newWorker(x)
		x.workers[0] = w
	}
	pb := probeBlockPool.Get()
	pb.SetContext(x.ctx)
	defer probeBlockPool.Put(pb)

	checked := 0
	for _, h := range snap.Parts() {
		if h == nil || h.Entry.Location == manifest.LocationS3 {
			continue
		}
		p, lease, ok := snap.TryPinPart(h)
		if !ok {
			if !h.IsOpen() && h.MetaNumBlocks() > 0 {
				return true
			}

			continue
		}
		need := false
		if p != nil && p.HasLocalReadAhead() && p.NumBlocks() > 0 {
			need = x.partNeedsLocalBatchPrefetch(w, pb, p)
			checked++
		}
		lease.Release()
		if need {
			return true
		}
		if checked >= 4 {
			break
		}
	}

	return false
}

func (x *execution) execBatch(worker int, scratchBlk *part.Block, units []colstore.BatchUnit, fn colstore.BlockFunc) (int, int, error) {
	return x.runBlockBatch(worker, scratchBlk, units, fn, false)
}

func (x *execution) keyScanBatch(worker int, scratchBlk *part.Block, units []colstore.BatchUnit, fn colstore.BlockFunc) (int, int, error) {
	return x.runBlockBatch(worker, scratchBlk, units, fn, true)
}

func (x *execution) runBlockBatch(id int, scratchBlk *part.Block, units []colstore.BatchUnit, singleFn colstore.BlockFunc, isValueSet bool) (opened, errIdx int, err error) {
	if len(units) == 0 {
		return 0, 0, nil
	}
	p := units[0].Part
	if len(units) > 1 && p.HasLocalReadAhead() {
		w := x.workers[id]
		if w == nil {
			w = newWorker(x)
			x.workers[id] = w
		}
		if x.batchNeedsLocalPrefetch(w, scratchBlk, p, units) {
			x.prefetchLocalBatch(w, scratchBlk, p, units, isValueSet)
		}
	}
	for i, u := range units {
		if err := u.Part.OpenBlock(u.Block, scratchBlk); err != nil {
			return opened, i, err
		}
		opened++
		if err := x.ctx.Err(); err != nil {
			scratchBlk.ReleaseBlock()

			return opened, i, err
		}
		err := singleFn(id, u.Part, scratchBlk)
		scratchBlk.ReleaseBlock()
		if err != nil {
			return opened, i, err
		}
	}

	return opened, 0, nil
}

func (x *execution) blockNeedsLocalPrefetch(w *worker, scratchBlk *part.Block, p *part.Part, blk int) bool {
	if err := p.OpenBlock(blk, scratchBlk); err != nil {
		return false
	}
	w.open(p, scratchBlk)
	if len(w.wants) == 0 {
		return false
	}
	q := x.q
	if q.fusedDC != nil && x.skipFusedDCKeyBlock(w) {
		return false
	}
	isKeyScan := len(q.rowExprs) == 1 && q.agg == nil && len(q.order) == 0 && q.limit == 0 && !q.rest
	if isKeyScan && skipStringKeyBlock(w, q.rowExprs[0], true, x.skipEmptyKey) {
		return false
	}
	if w.early > 0 && !scratchBlk.HasLocalFilterAdvice(w.wants[:w.early]) {
		return true
	}
	if isKeyScan && w.early == 0 && w.filtered < len(w.wants) {
		if scratchBlk.HasLocalFilterAdvice(w.wants[w.filtered:]) {
			return false
		}
		if q.filter != nil && w.decide(q.filter) == none {
			w.fault = nil

			return false
		}

		return true
	}
	if q.fusedDC != nil && w.early == 0 && w.pathOK[q.fusedDC.path] {
		var kw [1]part.Want
		kw[0] = part.Want{ID: w.pathID[q.fusedDC.path], Use: part.UseValues}
		if scratchBlk.HasLocalFilterAdvice(kw[:]) {
			return false
		}
		if q.filter != nil && w.decide(q.filter) == none {
			w.fault = nil

			return false
		}

		return true
	}
	if w.filtered >= len(w.wants) || !scratchBlk.WantsNeedLocalReadAhead(w.wants[w.filtered:]) {
		return false
	}
	if len(q.timeKeys) > 0 && w.shared == nil {
		if _, constOK, _ := w.agg.constantGroup(); constOK {
			return false
		}
	}
	if q.filter != nil && w.decide(q.filter) == none {
		w.fault = nil

		return false
	}

	return true
}

func (x *execution) batchNeedsLocalPrefetch(w *worker, scratchBlk *part.Block, p *part.Part, units []colstore.BatchUnit) bool {
	if x.blockNeedsLocalPrefetch(w, scratchBlk, p, units[0].Block) {
		return true
	}
	if len(units) > 2 && x.blockNeedsLocalPrefetch(w, scratchBlk, p, units[len(units)/2].Block) {
		return true
	}
	if len(units) > 1 && x.blockNeedsLocalPrefetch(w, scratchBlk, p, units[len(units)-1].Block) {
		return true
	}

	return false
}

func (x *execution) prefetchLocalBatch(w *worker, scratchBlk *part.Block, p *part.Part, units []colstore.BatchUnit, isValueSet bool) {
	savedFilter := w.wordsByFilter
	savedList := w.wordsByList
	savedUnsearched := w.unsearched
	savedRuledOut := w.ruledOut
	defer func() {
		w.wordsByFilter = savedFilter
		w.wordsByList = savedList
		w.unsearched = savedUnsearched
		w.ruledOut = savedRuledOut
		w.fault = nil
		w.prefetchSpans = w.prefetchSpans[:0]
		w.prefetchBlockRuns = w.prefetchBlockRuns[:0]
		scratchBlk.ReleaseBlock()
	}()

	q := x.q
	w.prefetchSpans = w.prefetchSpans[:0]
	w.prefetchBlockRuns = w.prefetchBlockRuns[:0]

	// Ensure GroupWordDirs are advised across every filter group touched by the
	// batch before inspecting per-block word directories.
	if p.HasGroupWordIndex() {
		w.open(p, scratchBlk)
		if w.early > 0 {
			lastGroup := -1
			for _, u := range units {
				if gi := p.GroupOf(u.Block); gi >= 0 && gi != lastGroup {
					lastGroup = gi
					for k := range w.early {
						p.AheadWordDirs(gi, w.wants[k].ID)
					}
				}
			}
		}
	}

	crossBlockGap := uint64(p.IOPolicy().CoalesceGap)
	lastSpanBlk := -2

	for _, u := range units {
		if x.ctx.Err() != nil {
			return
		}
		if err := p.OpenBlock(u.Block, scratchBlk); err != nil {
			continue
		}
		w.open(p, scratchBlk)
		if isValueSet && len(q.rowExprs) == 1 && skipStringKeyBlock(w, q.rowExprs[0], true, x.skipEmptyKey) {
			w.markEarlyBatchInspected()

			continue
		}
		if !isValueSet && q.fusedDC != nil && x.skipFusedDCKeyBlock(w) {
			w.markEarlyBatchInspected()

			continue
		}
		if skip, err := x.skipByTopBound(w); err != nil || skip {
			w.markEarlyBatchInspected()

			continue
		}
		var constOK bool
		if !isValueSet && len(q.timeKeys) > 0 && w.shared == nil {
			_, constOK, _ = w.agg.constantGroup()
		}
		allowEarlyPost := w.filtered < len(w.wants) && !constOK &&
			(isValueSet ||
				(q.agg != nil && q.timeGranule == 0 && !x.cuts(p, scratchBlk) && q.dedup == nil && x.rowTop == nil && x.streamProject == nil && x.least == nil))

		blkSpanFrom := len(w.prefetchSpans)
		if q.filter == nil {
			if isValueSet && len(q.rowExprs) == 1 && q.rowExprs[0].op == OpColumn {
				w.appendKeyColumnSpans(scratchBlk, q.rowExprs[0].path, true, &w.prefetchSpans)
				w.appendPrefetchBlockSpans(scratchBlk, u.Block, blkSpanFrom, crossBlockGap, 0, 0, &lastSpanBlk)
			} else if allowEarlyPost {
				w.prefetchSpans = scratchBlk.AppendLocalAheadSpans(w.prefetchSpans, w.wants[w.filtered:])
				w.appendPrefetchBlockSpans(scratchBlk, u.Block, blkSpanFrom, crossBlockGap, 0, 0, &lastSpanBlk)
			}

			continue
		}

		v := w.decide(q.filter)
		if v == none {
			w.markEarlyBatchInspected()

			continue
		}

		if w.early > 0 {
			w.appendEarlyAheadSpans(constOK && !w.blockHasRest, &w.prefetchSpans)
		}

		singleGroup := !isValueSet && q.agg != nil && q.agg.rowsOnly && (len(q.agg.keys) == 0 || constOK) && !w.blockHasRest
		if singleGroup || v == all {
			w.markEarlyBatchInspected()
		}
		pfPath := -1
		guaranteesMatch, likelyMatch := w.appendPredWordListSpans(q.filter, singleGroup, &pfPath, &w.prefetchSpans)
		var noBridgeLo, noBridgeHi uint64
		if pfPath >= 0 && w.pathOK[pfPath] {
			if pfRef, ok := scratchBlk.Column(w.pathID[pfPath], vec.KindString); ok && pfRef.Paged() {
				noBridgeLo, noBridgeHi = scratchBlk.BlockNoBridgeSpan(pfRef)
			}
		}
		if !isValueSet && q.fusedDC != nil {
			headOnly := v == all || ((q.fusedDC.preFilter == nil || w.decide(q.fusedDC.preFilter) == all) && q.fusedDC.postFilter == nil)
			if headOnly || guaranteesMatch || likelyMatch {
				w.appendKeyColumnSpans(scratchBlk, q.fusedDC.path, headOnly, &w.prefetchSpans)
			}
		} else if isValueSet && len(q.rowExprs) == 1 && q.rowExprs[0].op == OpColumn {
			headOnly := v == all
			if headOnly || guaranteesMatch || likelyMatch {
				w.appendKeyColumnSpans(scratchBlk, q.rowExprs[0].path, headOnly, &w.prefetchSpans)
			}
		} else if allowEarlyPost && (v == all || (!singleGroup && (guaranteesMatch || (likelyMatch && scratchBlk.LocalWantsMaxBytes(w.wants[w.filtered:]) <= localLikelyPostMaxBytes)))) {
			w.prefetchSpans = scratchBlk.AppendLocalAheadSpans(w.prefetchSpans, w.wants[w.filtered:])
		}
		w.appendPrefetchBlockSpans(scratchBlk, u.Block, blkSpanFrom, crossBlockGap, noBridgeLo, noBridgeHi, &lastSpanBlk)
	}

	p.AdvisePartSpans(w.prefetchSpans)
	p.AdviseExactPartSpans(w.prefetchBlockRuns)
	w.prefetchSpans = w.prefetchSpans[:0]
	w.prefetchBlockRuns = w.prefetchBlockRuns[:0]
}

func (w *worker) appendPrefetchBlockSpans(scratchBlk *part.Block, blk, blkSpanFrom int, crossBlockGap, noBridgeLo, noBridgeHi uint64, lastSpanBlk *int) {
	filterEnd, outEnd := scratchBlk.SplitAndCoalesceBlockSpans(w.prefetchSpans, blkSpanFrom, localIntraBlockCoalesceGap, noBridgeLo, noBridgeHi)
	intra := w.prefetchSpans[filterEnd:outEnd]
	if len(intra) > 0 {
		runs := w.prefetchBlockRuns
		for j, s := range intra {
			if j == 0 && len(runs) > 0 && blk == *lastSpanBlk+1 && s[0] <= runs[len(runs)-1][1]+crossBlockGap {
				if s[1] > runs[len(runs)-1][1] {
					runs[len(runs)-1][1] = s[1]
				}
			} else {
				runs = append(runs, s)
			}
		}
		w.prefetchBlockRuns = runs
		*lastSpanBlk = blk
	}
	w.prefetchSpans = w.prefetchSpans[:filterEnd]
}

func (w *worker) appendKeyColumnSpans(scratchBlk *part.Block, keyPath int, headOnly bool, dst *[][2]uint64) {
	if keyPath < 0 || !w.pathOK[keyPath] {
		return
	}
	if onlyStringInBlock(w, keyPath, KindAny) {
		if ref, ok := scratchBlk.Column(w.pathID[keyPath], vec.KindString); ok && !ref.Const() && !ref.Paged() && !ref.Blob() && ref.Dict() {
			if headOnly {
				*dst = scratchBlk.AppendLocalDictHeadSpans(*dst, ref)
			} else {
				*dst = scratchBlk.AppendLocalDictHeadAndCodesSpans(*dst, ref)
			}

			return
		}
	}
	var kw [1]part.Want
	kw[0] = part.Want{ID: w.pathID[keyPath], Use: part.UseValues}
	*dst = scratchBlk.AppendLocalAheadSpans(*dst, kw[:])
}

func (w *worker) markEarlyBatchInspected() {
	for k := range w.early {
		if ref, ok := w.b.Column(w.wants[k].ID, vec.KindString); ok && ref.Indexed() {
			if wx, err := w.b.Words(ref); err == nil && wx != nil {
				wx.MarkBatchInspected()
			}
		}
	}
}

func (w *worker) appendEarlyAheadSpans(constGroup bool, dst *[][2]uint64) {
	if !w.q.countsWords {
		wordRows := w.aheadWordRows()
		deferPostValues := w.x.deferFilterValues || (w.q.fusedDC != nil && w.q.fusedDC.postFilter != nil)
		if !wordRows && !deferPostValues {
			*dst = w.b.AppendLocalAheadSpans(*dst, w.wants[:w.early])

			return
		}
		var stack [8]part.Want
		var buf []part.Want
		if w.early <= len(stack) {
			buf = stack[:w.early]
		} else {
			buf = make([]part.Want, w.early)
		}
		copy(buf, w.wants[:w.early])
		for i := range buf {
			if wordRows && (buf[i].Use == part.UseLists || buf[i].Use == part.UseBoth) {
				buf[i].Use = part.UseWordRows
			} else if deferPostValues && buf[i].Use == part.UseBoth {
				if w.q.ahead == nil || i >= len(w.wantAt) || w.q.ahead[w.wantAt[i]]&aheadPostValues == 0 {
					buf[i].Use = part.UseLists
				}
			}
		}
		*dst = w.b.AppendLocalAheadSpans(*dst, buf)

		return
	}
	mode := w.earlyWordMode(w.q.filter)
	if mode == earlyCounts && len(w.q.agg.keys) > 0 && !constGroup {
		mode = earlyLists
	}
	switch mode {
	case earlySkip:
		return
	case earlyCounts:
		anyWordRows := false
		for i := range w.early {
			if w.wantUseWordRows(w.wants[i]) {
				anyWordRows = true

				break
			}
		}
		if !anyWordRows {
			*dst = w.b.AppendLocalAheadSpans(*dst, w.wants[:w.early])

			return
		}
		var stack [8]part.Want
		var buf []part.Want
		if w.early <= len(stack) {
			buf = stack[:w.early]
		} else {
			buf = make([]part.Want, w.early)
		}
		copy(buf, w.wants[:w.early])
		for i := range buf {
			if w.wantUseWordRows(buf[i]) {
				buf[i].Use = part.UseWordRows
			}
		}
		*dst = w.b.AppendLocalAheadSpans(*dst, buf)
	default:
		var stack [8]part.Want
		var buf []part.Want
		if w.early <= len(stack) {
			buf = stack[:w.early]
		} else {
			buf = make([]part.Want, w.early)
		}
		copy(buf, w.wants[:w.early])
		for i := range buf {
			if w.wantUseWordRows(buf[i]) {
				buf[i].Use = part.UseWordRows
			} else if buf[i].Use == part.UseCounts {
				buf[i].Use = part.UseLists
			}
		}
		*dst = w.b.AppendLocalAheadSpans(*dst, buf)
	}
}

func (w *worker) appendUnlistedIndexedBodySpans(p *pred, ref *part.ColumnRef, pfPath *int, dst *[][2]uint64) {
	if ref.HasPageFilter() && len(p.tokens) > 0 {
		*dst = w.b.AppendLocalPageFilterFrontSpans(*dst, ref)
		if pfPath != nil && *pfPath < 0 {
			*pfPath = p.path
		}

		return
	}
	if ref.Dict() && !ref.Paged() && !ref.Blob() {
		*dst = w.b.AppendLocalDictHeadAndCodesSpans(*dst, ref)

		return
	}
	var want [1]part.Want
	want[0] = part.Want{ID: w.pathID[p.path], Use: part.UseValues}
	*dst = w.b.AppendLocalAheadSpans(*dst, want[:])
}

func (w *worker) appendPredWordListSpans(p *pred, singleGroup bool, pfPath *int, dst *[][2]uint64) (guarantees, likely bool) {
	if p == nil {
		return false, false
	}
	switch w.decide(p) {
	case none:
		return false, false
	case all:
		return !w.blockHasRest, true
	}
	switch p.kind {
	case predStr:
		if p.op == OpInSet && !p.not && p.vset != nil && p.vset.StringLen() > 0 {
			return false, true
		}
		ref := w.ref(p.path, vec.KindString)
		if ref == nil {
			return false, false
		}
		if ref.Indexed() && !w.x.scanText && w.shared == nil {
			wx, err := w.b.Words(ref)
			if err != nil || wx == nil {
				return false, false
			}
			var mask uint16
			exactDirHit := false
			settled := false
			switch {
			case p.exact:
				_, id, ok, _ := w.listedWord(p)
				if ok {
					settled = true
					if id >= 0 {
						exactDirHit = p.lowerFallback == nil
						likely = true
						if !singleGroup {
							mask = wx.WordNeedMask(id)
						}
					}
				}
			case p.prefixed:
				_, _, lo, hi, ok, _ := w.listedPrefix(p)
				if ok {
					settled = true
					if hi > lo {
						exactDirHit = p.lowerFallback == nil
						likely = true
						if !(singleGroup && hi-lo == 1) {
							mask = wx.RangeNeedMask(lo, hi)
						}
					}
				}
			case p.wordPat:
				_, _, ids, ok, _ := w.listedWordPat(p)
				if ok {
					settled = true
					if len(ids) > 0 {
						exactDirHit = p.lowerFallback == nil
						likely = true
						if !(singleGroup && len(ids) == 1) {
							mask = wx.IDsNeedMask(ids)
						}
					}
				}
			case len(p.tokenWords) > 0:
				settled = true
				var allMask uint16
				anyFound := false
				absent := false
				for _, tw := range p.tokenWords {
					if id, ok := wx.Find(tw); ok {
						anyFound = true
						allMask |= wx.WordNeedMask(id)
					} else if wx.CanSettlePrefix(tw) {
						absent = true

						break
					}
				}
				if !absent && anyFound {
					mask = allMask
					likely = true
					if ref.Paged() {
						if ref.Dict() && ref.DataSize() <= localSmallPagedDictMax {
							var want [1]part.Want
							want[0] = part.Want{ID: w.pathID[p.path], Use: part.UseValues}
							*dst = w.b.AppendLocalAheadSpans(*dst, want[:])
						} else {
							*dst = w.b.AppendLocalPageFilterFrontSpans(*dst, ref)
							if pfPath != nil && *pfPath < 0 {
								*pfPath = p.path
							}
						}
					}
				}
			}
			if !settled && p.op == OpMatch {
				likely = len(p.tokens) > 0 || len(p.ngrams) > 0 || len(p.prefixes) > 0
				w.appendUnlistedIndexedBodySpans(p, ref, pfPath, dst)
			}
			needCodes := mask != 0 && wx.HasCodesSection() && !(singleGroup && !wx.Entries())
			*dst = wx.AppendAdvisedSectionSpans(*dst, ref, mask, needCodes)

			return exactDirHit, likely
		}
		if !ref.Indexed() && !w.x.scanText && p.op == OpMatch {
			likely = len(p.tokens) > 0 || len(p.ngrams) > 0 || len(p.prefixes) > 0
			if (ref.HasPageFilter() || ref.HasWordRows()) && len(p.tokens) > 0 && pfPath != nil && *pfPath < 0 {
				*pfPath = p.path
			}

			return false, likely
		}

		return false, false

	case predOr:
		if singleGroup {
			var onlyOpen *pred
			multi := false
			for _, a := range p.args {
				if w.decide(a) == some {
					if onlyOpen != nil {
						multi = true

						break
					}
					onlyOpen = a
				}
			}
			if !multi && onlyOpen != nil {
				return w.appendPredWordListSpans(onlyOpen, true, pfPath, dst)
			}
		}
		for _, a := range p.args {
			g, lk := w.appendPredWordListSpans(a, false, pfPath, dst)
			if g {
				guarantees = true
			}
			if lk {
				likely = true
			}
		}

		return guarantees, likely

	case predAnd:
		someCount := 0
		for _, a := range p.args {
			switch w.decide(a) {
			case none:
				return false, false
			case some:
				someCount++
			}
		}
		allLikely := true
		for _, a := range p.args {
			g, lk := w.appendPredWordListSpans(a, singleGroup && someCount == 1, pfPath, dst)
			if someCount == 1 && g {
				guarantees = true
			}
			if !lk && w.decide(a) == some {
				allLikely = false
			}
		}

		return guarantees, allLikely

	case predNot:
		w.appendPredWordListSpans(p.args[0], singleGroup && !p.within, nil, dst)

		return false, false

	case predAtLeast:
		for _, a := range p.args {
			w.appendPredWordListSpans(a, false, pfPath, dst)
		}

		return false, false
	}

	return false, false
}
