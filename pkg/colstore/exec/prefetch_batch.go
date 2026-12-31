package exec

import (
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type pfBlockRef struct {
	block int
	path  int
}

func (x *execution) snapNeedsLocalBatchPrefetch(snap *colstore.Snapshot) bool {
	totalBlocks := 0
	hasAhead := false
	for _, h := range snap.Parts() {
		if h == nil || h.Part == nil {
			continue
		}
		nb := h.Part.NumBlocks()
		totalBlocks += nb
		if nb > 0 && h.Part.HasLocalReadAhead() {
			hasAhead = true
		}
		if hasAhead && totalBlocks >= 2 {
			break
		}
	}
	if !hasAhead || totalBlocks < 2 {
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
		if h == nil || h.Part == nil || !h.Part.HasLocalReadAhead() {
			continue
		}
		p := h.Part
		nb := p.NumBlocks()
		if nb == 0 {
			continue
		}
		if x.blockNeedsLocalPrefetch(w, pb, p, 0) {
			return true
		}
		if nb > 1 && x.blockNeedsLocalPrefetch(w, pb, p, nb-1) {
			return true
		}
		checked++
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
	if scratchBlk.WantsNeedLocalReadAhead(w.wants[:w.filtered]) {
		return true
	}
	if w.filtered >= len(w.wants) {
		return false
	}
	if w.early == 0 {
		return scratchBlk.WantsNeedLocalReadAhead(w.wants[w.filtered:])
	}

	return !scratchBlk.HasLocalFilterAdvice(w.wants[:w.early]) ||
		scratchBlk.WantsNeedLocalReadAhead(w.wants[w.filtered:])
}

func (x *execution) batchNeedsLocalPrefetch(w *worker, scratchBlk *part.Block, p *part.Part, units []colstore.BatchUnit) bool {
	if x.blockNeedsLocalPrefetch(w, scratchBlk, p, units[0].Block) {
		return true
	}
	if w.filtered >= len(w.wants) || w.early == 0 {
		return false
	}
	mid := units[len(units)/2]

	return x.blockNeedsLocalPrefetch(w, scratchBlk, p, mid.Block)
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
		scratchBlk.ReleaseBlock()
	}()

	q := x.q
	w.prefetchSpans = w.prefetchSpans[:0]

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

	var pfBlocks [16]pfBlockRef
	nPF := 0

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
		if skip, err := x.skipByTopBound(w); err != nil || skip {
			continue
		}
		var constOK bool
		if !isValueSet && len(q.timeKeys) > 0 && w.shared == nil {
			_, constOK, _ = w.agg.constantGroup()
		}
		allowEarlyPost := w.filtered < len(w.wants) && !constOK &&
			((isValueSet && q.filter == nil) ||
				(!isValueSet && q.agg != nil && q.timeKeys == nil && q.dedup == nil && x.rowTop == nil && x.streamProject == nil && x.least == nil))

		if q.filter == nil {
			if allowEarlyPost {
				w.prefetchSpans = scratchBlk.AppendLocalAheadSpans(w.prefetchSpans, w.wants[w.filtered:])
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
		guaranteesMatch, pfPath := w.appendPredWordListSpans(q.filter, singleGroup, &w.prefetchSpans)
		if pfPath >= 0 && nPF < len(pfBlocks) {
			pfBlocks[nPF] = pfBlockRef{block: u.Block, path: pfPath}
			nPF++
		}
		if allowEarlyPost && (v == all || (guaranteesMatch && !singleGroup)) {
			w.prefetchSpans = scratchBlk.AppendLocalAheadSpans(w.prefetchSpans, w.wants[w.filtered:])
		}
	}

	p.AdvisePartSpans(w.prefetchSpans)
	w.prefetchSpans = w.prefetchSpans[:0]

	if nPF == 0 || q.filter == nil {
		return
	}
	var hashBuf [16]uint64
	for i := range nPF {
		pfu := pfBlocks[i]
		hashes, anyHash, ok := collectPredPageFilterHashes(q.filter, pfu.path, hashBuf[:0])
		if !ok || len(hashes) == 0 {
			continue
		}
		if err := p.OpenBlock(pfu.block, scratchBlk); err != nil {
			continue
		}
		if !w.pathOK[pfu.path] {
			continue
		}
		if ref, ok := scratchBlk.Column(w.pathID[pfu.path], vec.KindString); ok && !ref.Indexed() && ref.HasPageFilter() {
			w.prefetchSpans = scratchBlk.AppendFilteredPageSpans(w.prefetchSpans, ref, hashes, anyHash)
		}
	}
	p.AdvisePartSpans(w.prefetchSpans)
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
		*dst = w.b.AppendLocalAheadSpans(*dst, w.wants[:w.early])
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
			if buf[i].Use == part.UseCounts {
				buf[i].Use = part.UseLists
			}
		}
		*dst = w.b.AppendLocalAheadSpans(*dst, buf)
	}
}

func (w *worker) appendPredWordListSpans(p *pred, singleGroup bool, dst *[][2]uint64) (guarantees bool, pfPath int) {
	pfPath = -1
	if p == nil {
		return false, -1
	}
	switch w.decide(p) {
	case none:
		return false, -1
	case all:
		return !w.blockHasRest, -1
	}
	switch p.kind {
	case predStr:
		ref := w.ref(p.path, vec.KindString)
		if ref == nil {
			return false, -1
		}
		if ref.Indexed() && !w.x.scanText && w.shared == nil {
			wx, err := w.b.Words(ref)
			if err != nil || wx == nil {
				return false, -1
			}
			var mask uint16
			exactDirHit := false
			switch {
			case p.exact:
				_, id, ok, _ := w.listedWord(p)
				if ok && id >= 0 {
					exactDirHit = p.lowerFallback == nil
					if !singleGroup {
						mask = wx.WordNeedMask(id)
					}
				}
			case p.prefixed:
				_, _, lo, hi, ok, _ := w.listedPrefix(p)
				if ok && hi > lo {
					exactDirHit = p.lowerFallback == nil
					if !(singleGroup && hi-lo == 1) {
						mask = wx.RangeNeedMask(lo, hi)
					}
				}
			case p.wordPat:
				_, _, ids, ok, _ := w.listedWordPat(p)
				if ok && len(ids) > 0 {
					exactDirHit = p.lowerFallback == nil
					if !(singleGroup && len(ids) == 1) {
						mask = wx.IDsNeedMask(ids)
					}
				}
			case len(p.tokenWords) > 0:
				for _, tw := range p.tokenWords {
					if id, ok := wx.Find(tw); ok {
						mask |= wx.WordNeedMask(id)
					}
				}
			}
			needCodes := mask != 0 && wx.HasCodesSection() && !(singleGroup && !wx.Entries())
			*dst = wx.AppendAdvisedSectionSpans(*dst, ref, mask, needCodes)

			return exactDirHit, -1
		}
		if !ref.Indexed() && ref.HasPageFilter() && !w.x.scanText && len(p.tokens) > 0 {
			return false, p.path
		}

		return false, -1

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
				return w.appendPredWordListSpans(onlyOpen, true, dst)
			}
		}
		for _, a := range p.args {
			g, pf := w.appendPredWordListSpans(a, false, dst)
			if g {
				guarantees = true
			}
			if pf >= 0 && pfPath < 0 {
				pfPath = pf
			}
		}

		return guarantees, pfPath

	case predAnd:
		someCount := 0
		for _, a := range p.args {
			switch w.decide(a) {
			case none:
				return false, -1
			case some:
				someCount++
			}
		}
		for _, a := range p.args {
			g, pf := w.appendPredWordListSpans(a, singleGroup && someCount == 1, dst)
			if someCount == 1 && g {
				guarantees = true
			}
			if pf >= 0 && pfPath < 0 {
				pfPath = pf
			}
		}

		return guarantees, pfPath

	case predNot:
		_, pf := w.appendPredWordListSpans(p.args[0], singleGroup && !p.within, dst)

		return false, pf

	case predAtLeast:
		for _, a := range p.args {
			_, pf := w.appendPredWordListSpans(a, false, dst)
			if pf >= 0 && pfPath < 0 {
				pfPath = pf
			}
		}

		return false, pfPath
	}

	return false, -1
}

func collectPredPageFilterHashes(p *pred, path int, dst []uint64) (hashes []uint64, anyHash, ok bool) {
	if p == nil {
		return dst, false, false
	}
	switch p.kind {
	case predStr:
		if p.path != path || len(p.tokens) == 0 {
			return dst, false, false
		}

		return append(dst, p.tokens...), false, true
	case predOr:
		for _, a := range p.args {
			if a.kind != predStr || a.path != path || len(a.tokens) == 0 {
				return dst[:0], false, false
			}
			dst = append(dst, a.tokens[0])
		}

		return dst, len(dst) > 0, len(dst) > 0
	case predAnd:
		for _, a := range p.args {
			if h, anyH, found := collectPredPageFilterHashes(a, path, dst); found {
				return h, anyH, true
			}
		}
	}

	return dst, false, false
}
