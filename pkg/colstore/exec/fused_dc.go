package exec

import (
	"cmp"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// fusedDCPlan fuses an ungrouped stats dc(X) aggregation with a positive
// X IN ValueSet top-level filter conjunct, replacing aggWorker distinct-count
// staging with an atomic 1-bit-per-entry bitmap over ValueSet's dense IDs.
type fusedDCPlan struct {
	path       int
	vset       *ValueSet
	inPred     *pred
	numPred    *pred
	preFilter  *pred
	postFilter *pred
}

type fusedNumKey struct {
	isFloat bool
	bits    uint64
}

type fusedDCState struct {
	matched []atomic.Uint64
	acct    mem.Account

	numMu   sync.Mutex
	numKeys map[fusedNumKey]struct{}
}

func newFusedDCState(vset *ValueSet, budget *mem.Budget, op string) (*fusedDCState, error) {
	words := (vset.StringLen() + 63) / 64
	acct := mem.NewAccount(budget, op)
	if words > 0 {
		if err := acct.ReserveNow(int64(words) * 8); err != nil {
			return nil, err
		}
	}

	return &fusedDCState{
		matched: make([]atomic.Uint64, words),
		acct:    acct,
	}, nil
}

func (f *fusedDCState) held() int {
	if f == nil {
		return 0
	}

	return 8*len(f.matched) + 32*len(f.numKeys)
}

func (f *fusedDCState) release() {
	if f == nil {
		return
	}
	f.matched = nil
	f.numKeys = nil
	f.acct.ReleaseAll()
}

func (f *fusedDCState) addInt(v int64) {
	f.numMu.Lock()
	if f.numKeys == nil {
		f.numKeys = map[fusedNumKey]struct{}{}
	}
	f.numKeys[fusedNumKey{bits: uint64(v)}] = struct{}{}
	f.numMu.Unlock()
}

func (f *fusedDCState) addFloat(v float64) {
	var k fusedNumKey
	if i, ok := whole(v); ok {
		k = fusedNumKey{bits: uint64(i)}
	} else {
		k = fusedNumKey{isFloat: true, bits: math.Float64bits(v)}
	}
	f.numMu.Lock()
	if f.numKeys == nil {
		f.numKeys = map[fusedNumKey]struct{}{}
	}
	f.numKeys[k] = struct{}{}
	f.numMu.Unlock()
}

// maxFusedLocalWords caps the per-worker non-atomic fusedDC bitset at 1 MiB
// (8,388,608 distinct keys), avoiding atomic cache-line bouncing across workers.
const maxFusedLocalWords = 1 << 17

func (f *fusedDCState) mergeLocal(ws []*worker) {
	if f == nil {
		return
	}
	for _, w := range ws {
		if w == nil || len(w.fusedLocal) == 0 {
			continue
		}
		for i, word := range w.fusedLocal {
			if word != 0 {
				f.matched[i].Or(word)
			}
		}
		w.releaseFusedLocal()
	}
}

func (f *fusedDCState) count() int64 {
	var total int64
	for i := range f.matched {
		if w := f.matched[i].Load(); w != 0 {
			total += int64(bits.OnesCount64(w))
		}
	}

	return total + int64(len(f.numKeys))
}

// matchFusedInSet checks whether p is a positive OpInSet on path, or a
// per-kind Or(OpInSet, OpInNum...) on path produced by StringInFilter.
func matchFusedInSet(p *pred, path int) (vs *ValueSet, numPred *pred, ok bool) {
	if p == nil {
		return nil, nil, false
	}
	if p.kind == predStr && p.op == OpInSet && !p.not && p.path == path && p.vset != nil && p.vset.StringLen() > 0 {
		return p.vset, nil, true
	}
	if p.kind != predOr || len(p.args) < 2 {
		return nil, nil, false
	}
	var numArgs []*pred
	for _, a := range p.args {
		switch {
		case a.kind == predStr && a.op == OpInSet && !a.not && a.path == path && a.vset != nil && a.vset.StringLen() > 0:
			if vs != nil {
				return nil, nil, false
			}
			vs = a.vset
		case a.kind == predNumIn && !a.not && a.path == path:
			numArgs = append(numArgs, a)
		default:
			return nil, nil, false
		}
	}
	if vs == nil {
		return nil, nil, false
	}
	switch len(numArgs) {
	case 0:
		return vs, nil, true
	case 1:
		return vs, numArgs[0], true
	default:
		return vs, &pred{kind: predOr, args: numArgs}, true
	}
}

// planFusedDC detects an ungrouped stats dc(X) query with a positive
// X IN ValueSet top-level filter conjunct and builds its fusedDCPlan.
func (q *query) planFusedDC() *fusedDCPlan {
	ap := q.agg
	if ap == nil || len(ap.keys) != 0 || len(ap.keyCols) != 0 || ap.chart != nil || ap.chartDrop ||
		q.least != nil || q.dedup != nil || q.filter == nil || len(ap.outs) == 0 {
		return nil
	}
	argIdx := -1
	for i := range ap.outs {
		o := &ap.outs[i]
		if o.fn != CountDistinct || o.arg < 0 {
			return nil
		}
		if argIdx < 0 {
			argIdx = o.arg
		} else if o.arg != argIdx {
			return nil
		}
	}
	col := ap.args[argIdx].expr
	if col == nil || col.op != OpColumn || (col.kind != vec.KindString && col.kind != KindAny) {
		return nil
	}
	if q.hasObject(q.paths[col.path]) {
		return nil
	}

	if vs, numPred, ok := matchFusedInSet(q.filter, col.path); ok {
		return &fusedDCPlan{
			path:    col.path,
			vset:    vs,
			inPred:  q.filter,
			numPred: numPred,
		}
	}
	if q.filter.kind != predAnd {
		return nil
	}
	bestIdx := -1
	var bestVS *ValueSet
	var bestNum *pred
	for i, a := range q.filter.args {
		vs, numPred, ok := matchFusedInSet(a, col.path)
		if !ok {
			continue
		}
		if bestIdx < 0 || vs.StringLen() < bestVS.StringLen() {
			bestIdx, bestVS, bestNum = i, vs, numPred
		}
	}
	if bestIdx < 0 {
		return nil
	}
	inPred := q.filter.args[bestIdx]
	var preArgs, postArgs []*pred
	for i, a := range q.filter.args {
		if i == bestIdx {
			continue
		}
		// Keep WordIndex-listable matches and predicates cheaper than or equal
		// to OpInSet ahead of probing ValueSet; defer costlier unindexed
		// predicates (e.g. multi-word match_phrase) until after ValueSet
		// narrows the block.
		if a.cost <= inPred.cost || (a.kind == predStr && a.op == OpMatch && (a.exact || a.prefixed)) {
			preArgs = append(preArgs, a)
		} else {
			postArgs = append(postArgs, a)
		}
	}
	var preFilter, postFilter *pred
	switch len(preArgs) {
	case 0:
	case 1:
		preFilter = preArgs[0]
	default:
		preFilter = &pred{kind: predAnd, args: preArgs}
	}
	if len(postArgs) > 0 {
		// Wrap even a single post-filter conjunct in predAnd so evalAnd runs
		// matchSelected / inSelected on the narrowed selection.
		postFilter = &pred{kind: predAnd, args: postArgs}
	}

	return &fusedDCPlan{
		path:       col.path,
		vset:       bestVS,
		inPred:     inPred,
		numPred:    bestNum,
		preFilter:  preFilter,
		postFilter: postFilter,
	}
}

// skipFusedDCKeyBlock reports whether a fusedDC block can be skipped before
// early filter read-ahead because its key column is absent or holds only empty
// strings absent from fd.vset.
func (x *execution) skipFusedDCKeyBlock(w *worker) bool {
	fd := x.q.fusedDC
	if fd == nil || fd.numPred != nil || w.shared != nil || w.blockHasRest {
		return false
	}
	if !onlyStringInBlock(w, fd.path, KindAny) {
		return false
	}
	ref := w.ref(fd.path, vec.KindString)
	if ref == nil {
		return true
	}
	if fd.vset.ContainsEmpty() {
		return false
	}

	return (ref.Const() && len(ref.ConstBytes()) == 0) ||
		(ref.HasStringBounds() && ref.MaxStrPrefix().Tag == 0)
}

// fusedDCBlock evaluates one block for a fused ungrouped dc(X) + X IN ValueSet
// query, marking matched dense ValueSet IDs directly in x.fusedDC.matched
// without staging distinct keys through aggWorker.
func (x *execution) fusedDCBlock(w *worker) error {
	fd := x.q.fusedDC
	if v := w.decide(x.q.filter); v == none {
		if err := w.faulted(nil); err != nil {
			return err
		}
		if !w.decoded {
			w.undecoded++
		}
		x.empty(w)

		return nil
	}
	if err := w.faulted(nil); err != nil {
		return err
	}

	havePre := false
	sel := &w.sels[0]
	if fd.preFilter != nil {
		w.aheadOpen(fd.preFilter)
		v, err := w.eval(fd.preFilter, 0)
		if err = w.faulted(err); err != nil {
			return err
		}
		switch v {
		case none:
			if !w.decoded {
				w.undecoded++
			}
			x.empty(w)

			return nil
		case some:
			if w.empty(sel) {
				x.empty(w)

				return nil
			}
			havePre = true
		}
	}

	if fd.postFilter == nil {
		if fd.numPred != nil && (w.has(fd.path, vec.KindInt) || w.has(fd.path, vec.KindFloat)) {
			var saved []uint32
			if havePre {
				saved = append([]uint32(nil), w.toIndexes(sel)...)
			}
			if err := w.fusedMarkStrings(fd.path, fd.vset, havePre, sel, x.fusedDC.matched); err != nil {
				return err
			}
			if err := w.fusedMarkNumsSaved(fd.path, fd.numPred, havePre, saved, x.fusedDC); err != nil {
				return err
			}
		} else if err := w.fusedMarkStrings(fd.path, fd.vset, havePre, sel, x.fusedDC.matched); err != nil {
			return err
		}
		w.blocks++

		return nil
	}

	// postFilter != nil (e.g. match_phrase): probe ValueSet first to narrow
	// rows and record (row, gid) pairs, then run postFilter on the narrowed
	// rows via evalAnd and mark only surviving gids.
	if fd.numPred != nil && (w.has(fd.path, vec.KindInt) || w.has(fd.path, vec.KindFloat)) {
		// Rare mixed-kind block with postFilter: save preFilter selection if
		// needed, handle numeric branch separately after string branch.
		var saved []uint32
		if havePre {
			saved = append([]uint32(nil), w.toIndexes(sel)...)
		}
		if err := w.fusedCollectAndPost(fd, havePre, sel, x.fusedDC.matched); err != nil {
			return err
		}
		if err := w.fusedPostNums(fd, havePre, saved, x.fusedDC); err != nil {
			return err
		}
		w.blocks++

		return nil
	}

	if err := w.fusedCollectAndPost(fd, havePre, sel, x.fusedDC.matched); err != nil {
		return err
	}
	w.blocks++

	return nil
}

func (w *worker) initFusedLocal(words int) bool {
	need := int64(words) * 8
	if !hasOptionalHeadroom(w.x.budget, need) {
		w.fusedLocalFailed = true

		return false
	}
	local := valueSetEntries64.Get(words)
	actualBytes := int64(cap(local)) * 8
	if !hasOptionalHeadroom(w.x.budget, actualBytes) {
		valueSetEntries64.Put(local)
		w.fusedLocalFailed = true

		return false
	}
	w.fusedLocalAcct.Init(w.x.budget, w.x.op)
	if err := w.fusedLocalAcct.ReserveNow(actualBytes); err != nil {
		valueSetEntries64.Put(local)
		w.fusedLocalFailed = true

		return false
	}
	clear(local)
	w.fusedLocal = local

	return true
}

func (w *worker) releaseFusedLocal() {
	if w.fusedLocal != nil {
		valueSetEntries64.Put(w.fusedLocal)
		w.fusedLocal = nil
	}
	w.fusedLocalAcct.ReleaseAll()
}

func (w *worker) markFusedBit(matched []atomic.Uint64, gid uint32) {
	if local := w.fusedLocal; len(local) > 0 {
		local[gid>>6] |= uint64(1) << (gid & 63)

		return
	}
	if len(matched) > 0 && len(matched) <= maxFusedLocalWords && !w.fusedLocalFailed {
		if w.initFusedLocal(len(matched)) {
			w.fusedLocal[gid>>6] |= uint64(1) << (gid & 63)

			return
		}
	}
	word := gid >> 6
	bit := uint64(1) << (gid & 63)
	if matched[word].Load()&bit == 0 {
		matched[word].Or(bit)
	}
}

func (w *worker) fusedMarkStrings(path int, vs *ValueSet, havePre bool, sel *selection, matched []atomic.Uint64) error {
	if w.shared != nil {
		c := w.sharedColumn(path, vec.KindString)
		if c == nil {
			return nil
		}
		w.fusedMarkDecoded(c, havePre, sel, vs, matched)

		return nil
	}
	ref := w.ref(path, vec.KindString)
	if ref == nil {
		return nil
	}
	if slot := path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		w.fusedMarkDecoded(&w.cols[slot], havePre, sel, vs, matched)

		return nil
	}
	if !havePre {
		if ref.Const() {
			if gid, ok := vs.LookupBytes(ref.ConstBytes()); ok {
				w.markFusedBit(matched, gid)
			}

			return nil
		}
		if !ref.Paged() && !ref.Blob() {
			vals, hasEmpty, ok, err := w.b.DecodePackedHex16Values(ref, w.hexVals)
			if err != nil {
				return err
			}
			if ok {
				w.hexVals = vals
				w.decoded = true
				if hasEmpty {
					if gid, ok := vs.LookupBytes(nil); ok {
						w.markFusedBit(matched, gid)
					}
				}
				if vs.HasHex() && len(vals) > 0 {
					var gidBuf [64]uint32
					for off := 0; off < len(vals); off += 64 {
						gids := vs.LookupHex16Batch(vals[off:min(off+64, len(vals))], gidBuf[:0])
						for _, gid := range gids {
							w.markFusedBit(matched, gid)
						}
					}
				}

				return nil
			}
			if ref.Dict() {
				ok, err := w.b.DecodeEntries(ref, &w.candText)
				if err != nil || !ok {
					return cmp.Or(err, part.ErrCorrupt)
				}
				w.decoded = true
				t := &w.candText
				for code := 0; code < t.Rows; code++ {
					if gid, ok := vs.LookupBytes(t.Bytes(code)); ok {
						w.markFusedBit(matched, gid)
					}
				}

				return nil
			}
		}
		if w.filtered < len(w.wants) {
			w.b.Ahead(w.wants[w.filtered:])
		}
		c, err := w.column(path, vec.KindString)
		if err != nil || c == nil {
			return err
		}
		w.fusedMarkDecoded(c, false, nil, vs, matched)

		return nil
	}

	// havePre == true: only mark rows surviving sel.
	if ref.Const() {
		if ref.Count < w.rows {
			valid, err := w.presence(path, vec.KindString)
			if err != nil {
				return err
			}
			if valid != nil {
				if sel.kind == selList {
					if len(vec.IndexesAndBitmap(sel.list, valid)) == 0 {
						return nil
					}
				} else {
					idx := w.toIndexes(sel)
					if len(vec.IndexesAndBitmap(idx, valid)) == 0 {
						return nil
					}
				}
			}
		}
		if gid, ok := vs.LookupBytes(ref.ConstBytes()); ok {
			w.markFusedBit(matched, gid)
		}

		return nil
	}

	if ref.Dict() && w.toSparseList(sel, (w.rows-1)/2) {
		return w.fusedMarkSparseDict(path, ref, sel, vs, matched)
	}
	if !ref.Dict() && w.toSparseList(sel, w.rows/4) {
		return w.fusedMarkSparseFlat(path, ref, sel, vs, matched)
	}

	// Dense selection: try DecodePackedHex16 before falling back to full column.
	if !ref.Paged() && !ref.Blob() {
		ok, err := w.b.DecodePackedHex16(ref, &w.hexCol)
		if err != nil {
			return err
		}
		if ok {
			w.decoded = true
			w.fusedMarkHex16Col(&w.hexCol, sel, vs, matched)

			return nil
		}
	}
	if w.filtered < len(w.wants) {
		w.b.Ahead(w.wants[w.filtered:])
	}
	c, err := w.column(path, vec.KindString)
	if err != nil || c == nil {
		return err
	}
	w.fusedMarkDecoded(c, true, sel, vs, matched)

	return nil
}

func (w *worker) fusedMarkSparseDict(path int, ref *part.ColumnRef, sel *selection, vs *ValueSet, matched []atomic.Uint64) error {
	if len(sel.list) == 0 {
		return nil
	}
	c, err := w.entryCodes(path)
	if err != nil {
		return err
	}
	if c.Valid != nil {
		sel.list = vec.IndexesAndBitmap(sel.list, c.Valid)
		if len(sel.list) == 0 {
			w.decoded = true

			return nil
		}
	}
	cands := w.collectDictCodes(c, sel.list)
	if ref.Paged() {
		read, pages, err := w.b.TextOf(ref, cands, &w.candText)
		if err != nil {
			return err
		}
		w.decoded = true
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		for k := range cands {
			if gid, ok := vs.LookupBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]); ok {
				w.markFusedBit(matched, gid)
			}
		}

		return nil
	}
	if ok, err := w.b.DecodePackedHex16Rows(ref, cands, &w.hexRows); err != nil {
		return err
	} else if ok {
		w.decoded = true
		hr := &w.hexRows
		vals := hr.Values
		if !hr.HasEmpty {
			if vs.HasHex() && len(vals) > 0 {
				var gidBuf [64]uint32
				for off := 0; off < len(vals); off += 64 {
					gids := vs.LookupHex16Batch(vals[off:min(off+64, len(vals))], gidBuf[:0])
					for _, gid := range gids {
						w.markFusedBit(matched, gid)
					}
				}
			}

			return nil
		}
		empty := hr.Empty
		for k, v := range vals {
			if empty[k] != 0 {
				if gid, ok := vs.LookupBytes(nil); ok {
					w.markFusedBit(matched, gid)
				}
			} else if vs.HasHex() {
				if gid, ok := vs.LookupHex16(v[0], v[1]); ok {
					w.markFusedBit(matched, gid)
				}
			}
		}

		return nil
	}
	if used, err := w.b.PackedTextOf(ref, cands, &w.candText); err != nil {
		return err
	} else if used {
		w.decoded = true
		t := &w.candText
		for k := range cands {
			if gid, ok := vs.LookupBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]); ok {
				w.markFusedBit(matched, gid)
			}
		}

		return nil
	}
	ok, err := w.b.DecodeEntries(ref, &w.candText)
	if err != nil || !ok {
		return cmp.Or(err, part.ErrCorrupt)
	}
	w.decoded = true
	t := &w.candText
	for _, code := range cands {
		if gid, ok := vs.LookupBytes(t.Bytes(int(code))); ok {
			w.markFusedBit(matched, gid)
		}
	}

	return nil
}

func (w *worker) fusedMarkSparseFlat(path int, ref *part.ColumnRef, sel *selection, vs *ValueSet, matched []atomic.Uint64) error {
	if len(sel.list) == 0 {
		return nil
	}
	if ref.Shared() || ref.SharedResidual() || ref.Timed() {
		if err := w.b.DecodeRows(ref, sel.list, &w.candText); err != nil {
			return err
		}
		w.decoded = true
		w.fusedMarkDecoded(&w.candText, true, sel, vs, matched)

		return nil
	}
	if ref.Count < w.rows {
		valid, err := w.presence(path, vec.KindString)
		if err != nil {
			return err
		}
		if valid != nil {
			sel.list = vec.IndexesAndBitmap(sel.list, valid)
			if len(sel.list) == 0 {
				return nil
			}
		}
	}
	if ref.Paged() || ref.Blob() {
		read, pages, err := w.b.TextOf(ref, sel.list, &w.candText)
		if err != nil {
			return err
		}
		w.decoded = true
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		for k := range sel.list {
			if gid, ok := vs.LookupBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]); ok {
				w.markFusedBit(matched, gid)
			}
		}

		return nil
	}
	if ok, err := w.b.DecodePackedHex16Rows(ref, sel.list, &w.hexRows); err != nil {
		return err
	} else if ok {
		w.decoded = true
		hr := &w.hexRows
		vals := hr.Values
		if !hr.HasEmpty {
			if vs.HasHex() {
				var prevLo, prevHi uint64
				hasPrev := false
				for _, v := range vals {
					if hasPrev && v[0] == prevLo && v[1] == prevHi {
						continue
					}
					prevLo, prevHi, hasPrev = v[0], v[1], true
					if gid, ok := vs.LookupHex16(v[0], v[1]); ok {
						w.markFusedBit(matched, gid)
					}
				}
			}

			return nil
		}
		empty := hr.Empty
		for k, v := range vals {
			if empty[k] != 0 {
				if gid, ok := vs.LookupBytes(nil); ok {
					w.markFusedBit(matched, gid)
				}
			} else if vs.HasHex() {
				if gid, ok := vs.LookupHex16(v[0], v[1]); ok {
					w.markFusedBit(matched, gid)
				}
			}
		}

		return nil
	}
	if used, err := w.b.PackedTextOf(ref, sel.list, &w.candText); err != nil {
		return err
	} else if used {
		w.decoded = true
		t := &w.candText
		for k := range sel.list {
			if gid, ok := vs.LookupBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]); ok {
				w.markFusedBit(matched, gid)
			}
		}

		return nil
	}
	if err := w.b.DecodeRows(ref, sel.list, &w.candText); err != nil {
		return err
	}
	w.decoded = true
	w.fusedMarkDecoded(&w.candText, true, sel, vs, matched)

	return nil
}

func (w *worker) fusedMarkHex16Col(hc *part.Hex16Column, sel *selection, vs *ValueSet, matched []atomic.Uint64) {
	idx := w.toIndexes(sel)
	switch hc.Layout {
	case vec.Const:
		for _, r := range idx {
			if hc.IsValid(int(r)) {
				if hc.HasEmpty {
					if gid, ok := vs.LookupBytes(nil); ok {
						w.markFusedBit(matched, gid)
					}
				} else if vs.HasHex() {
					if gid, ok := vs.LookupHex16(hc.Values[0][0], hc.Values[0][1]); ok {
						w.markFusedBit(matched, gid)
					}
				}

				return
			}
		}
	case vec.Dict:
		if hc.Valid != nil {
			idx = vec.IndexesAndBitmap(idx, hc.Valid)
			if len(idx) == 0 {
				return
			}
		}
		var dummy vec.Column
		dummy.Codes8, dummy.Codes16 = hc.Codes8, hc.Codes16
		cands := w.collectDictCodes(&dummy, idx)
		off := 0
		if hc.HasEmpty {
			off = 1
		}
		for _, code := range cands {
			if hc.HasEmpty && code == 0 {
				if gid, ok := vs.LookupBytes(nil); ok {
					w.markFusedBit(matched, gid)
				}

				continue
			}
			if vs.HasHex() {
				k := hc.Values[int(code)-off]
				if gid, ok := vs.LookupHex16(k[0], k[1]); ok {
					w.markFusedBit(matched, gid)
				}
			}
		}
	default:
		if hc.Valid != nil {
			idx = vec.IndexesAndBitmap(idx, hc.Valid)
		}
		if hc.Empty == nil {
			if !vs.HasHex() {
				return
			}
			vals := hc.Values
			var prevLo, prevHi uint64
			hasPrev := false
			for _, r := range idx {
				k := vals[r]
				if hasPrev && k[0] == prevLo && k[1] == prevHi {
					continue
				}
				prevLo, prevHi, hasPrev = k[0], k[1], true
				if gid, ok := vs.LookupHex16(k[0], k[1]); ok {
					w.markFusedBit(matched, gid)
				}
			}

			return
		}
		vals := hc.Values
		for _, r := range idx {
			ri := int(r)
			if hc.Empty.Get(ri) {
				if gid, ok := vs.LookupBytes(nil); ok {
					w.markFusedBit(matched, gid)
				}
			} else if vs.HasHex() {
				k := vals[ri]
				if gid, ok := vs.LookupHex16(k[0], k[1]); ok {
					w.markFusedBit(matched, gid)
				}
			}
		}
	}
}

func (w *worker) fusedMarkDecoded(c *vec.Column, havePre bool, sel *selection, vs *ValueSet, matched []atomic.Uint64) {
	switch c.Layout {
	case vec.Const:
		if !havePre {
			if c.Valid == nil || c.Valid.Count() > 0 {
				if gid, ok := vs.LookupBytes(c.DictValue(0)); ok {
					w.markFusedBit(matched, gid)
				}
			}

			return
		}
		idx := w.toIndexes(sel)
		for _, r := range idx {
			if c.IsValid(int(r)) {
				if gid, ok := vs.LookupBytes(c.DictValue(0)); ok {
					w.markFusedBit(matched, gid)
				}

				return
			}
		}
	case vec.Dict:
		if !havePre && w.shared == nil {
			dn := c.DictLen()
			for code := 0; code < dn; code++ {
				if gid, ok := vs.LookupBytes(c.DictValue(code)); ok {
					w.markFusedBit(matched, gid)
				}
			}

			return
		}
		var idx []uint32
		if havePre {
			idx = w.toIndexes(sel)
			if c.Valid != nil {
				idx = vec.IndexesAndBitmap(idx, c.Valid)
			}
		} else {
			if c.Valid != nil {
				idx = c.Valid.AppendSet(w.idx[:0])
			} else {
				idx = sized(w.idx, w.rows)
				for i := range idx {
					idx[i] = uint32(i)
				}
			}
			w.idx = idx
		}
		if len(idx) == 0 {
			return
		}
		cands := w.collectDictCodes(c, idx)
		for _, code := range cands {
			if gid, ok := vs.LookupBytes(c.DictValue(int(code))); ok {
				w.markFusedBit(matched, gid)
			}
		}
	default:
		data, offs := c.Data, c.Offsets
		if vs.HexOnly() {
			if !havePre {
				var prevLo, prevHi uint64
				hasPrev := false
				if c.Valid == nil {
					for r := 0; r < w.rows; r++ {
						start, end := offs[r], offs[r+1]
						if end-start != 32 {
							continue
						}
						lo, hi, ok := part.ParseHex32(data[start:end])
						if !ok || (hasPrev && lo == prevLo && hi == prevHi) {
							continue
						}
						prevLo, prevHi, hasPrev = lo, hi, true
						if gid, hit := vs.LookupHex16(lo, hi); hit {
							w.markFusedBit(matched, gid)
						}
					}

					return
				}
				for r := 0; r < w.rows; r++ {
					if !c.Valid.Get(r) {
						continue
					}
					start, end := offs[r], offs[r+1]
					if end-start != 32 {
						continue
					}
					lo, hi, ok := part.ParseHex32(data[start:end])
					if !ok || (hasPrev && lo == prevLo && hi == prevHi) {
						continue
					}
					prevLo, prevHi, hasPrev = lo, hi, true
					if gid, hit := vs.LookupHex16(lo, hi); hit {
						w.markFusedBit(matched, gid)
					}
				}

				return
			}
			idx := w.toIndexes(sel)
			if c.Valid != nil {
				idx = vec.IndexesAndBitmap(idx, c.Valid)
			}
			var prevLo, prevHi uint64
			hasPrev := false
			for _, r := range idx {
				start, end := offs[r], offs[r+1]
				if end-start != 32 {
					continue
				}
				lo, hi, ok := part.ParseHex32(data[start:end])
				if !ok || (hasPrev && lo == prevLo && hi == prevHi) {
					continue
				}
				prevLo, prevHi, hasPrev = lo, hi, true
				if gid, hit := vs.LookupHex16(lo, hi); hit {
					w.markFusedBit(matched, gid)
				}
			}

			return
		}
		if !havePre {
			for r := 0; r < w.rows; r++ {
				if c.IsValid(r) {
					if gid, ok := vs.LookupBytes(data[offs[r]:offs[r+1]]); ok {
						w.markFusedBit(matched, gid)
					}
				}
			}

			return
		}
		idx := w.toIndexes(sel)
		for _, r := range idx {
			ri := int(r)
			if c.IsValid(ri) {
				if gid, ok := vs.LookupBytes(data[offs[ri]:offs[ri+1]]); ok {
					w.markFusedBit(matched, gid)
				}
			}
		}
	}
}

// preNarrowFusedPost intersects multi-word WordIndex posting lists for
// fd.postFilter conjuncts before decoding or probing fd.path against vs,
// pruning blocks where no single row holds all required phrase tokens.
func (w *worker) preNarrowFusedPost(post *pred, havePre bool, sel *selection) (narrowHavePre, empty bool, err error) {
	if post == nil || w.shared != nil || w.x.scanText {
		return havePre, false, nil
	}
	args := post.args
	if post.kind != predAnd {
		args = []*pred{post}
	}
	for _, p := range args {
		if p.kind != predStr || p.op != OpMatch || len(p.tokenWords) < 2 {
			continue
		}
		if p.lowerFallback != nil && (!p.lowerASCIISafe || (p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil)) {
			continue
		}
		if d, _ := w.dictionary(p.path); d != nil {
			continue
		}
		x, ref, cerr := w.columnWords(p)
		if cerr != nil {
			return havePre, false, cerr
		}
		if x == nil {
			continue
		}
		ok, cerr := w.candidates(p, ref, x, 4)
		if cerr != nil {
			return havePre, false, cerr
		}
		if !ok {
			continue
		}
		if len(w.cands) == 0 {
			return false, true, nil
		}
		if !x.Entries() {
			if 2*len(w.cands) > ref.Count {
				continue
			}
			if !havePre {
				sel.list = append(sel.list[:0], w.cands...)
				sel.kind = selList
				havePre = true
			} else {
				idx := intersectLists(w.toIndexes(sel), w.cands)
				if len(idx) == 0 {
					return false, true, nil
				}
				sel.list = append(sel.list[:0], idx...)
				sel.kind = selList
			}

			continue
		}
		if 2*len(w.cands) > x.Universe() {
			continue
		}
		c, cerr := w.entryCodes(p.path)
		if cerr != nil {
			return havePre, false, cerr
		}
		v := w.entryRows(c, x.Universe(), w.cands, 1)
		switch v {
		case none:
			return false, true, nil
		case some:
			sub := &w.sels[1]
			if !havePre {
				if w.count(sub)*2 <= w.rows {
					sel.list = append(sel.list[:0], w.toIndexes(sub)...)
					sel.kind = selList
					havePre = true
				}
			} else {
				idx := intersectLists(w.toIndexes(sel), w.toIndexes(sub))
				if len(idx) == 0 {
					return false, true, nil
				}
				sel.list = append(sel.list[:0], idx...)
				sel.kind = selList
			}
		}
	}

	return havePre, false, nil
}

// canSkipSparsePostAhead reports whether every leaf of post will be evaluated
// sparsely by matchSelected (via TextOf / PackedTextOf) without needing a
// full-chunk Ahead advise on large paged text columns.
func (w *worker) canSkipSparsePostAhead(post *pred, sparseRows int) bool {
	if post == nil || w.shared != nil || w.x.scanText || sparseRows*8 > w.rows {
		return false
	}
	args := post.args
	if post.kind != predAnd {
		args = []*pred{post}
	}
	for _, p := range args {
		if p.kind != predStr || p.op != OpMatch {
			return false
		}
		if d, _ := w.dictionary(p.path); d != nil {
			return false
		}
		ref := w.ref(p.path, vec.KindString)
		if ref == nil || (!ref.Paged() && !ref.Blob()) {
			return false
		}
	}

	return true
}

// fusedCollectAndPost narrows candidate rows via multi-word WordIndex posting
// lists when available, probes X against vs (recording matching (row, gid)
// pairs in w.fusedRows/w.fusedGids), evaluates fd.postFilter via evalAnd on
// the surviving sparse rows, and marks matched bits without re-probing vs.
func (w *worker) fusedCollectAndPost(fd *fusedDCPlan, havePre bool, sel *selection, matched []atomic.Uint64) error {
	var empty bool
	var err error
	havePre, empty, err = w.preNarrowFusedPost(fd.postFilter, havePre, sel)
	if err != nil || empty {
		return err
	}
	w.fusedRows = w.fusedRows[:0]
	w.fusedGids = w.fusedGids[:0]
	if err := w.fusedCollectStringMatches(fd.path, fd.vset, havePre, sel); err != nil {
		return err
	}
	if len(w.fusedRows) == 0 {
		return nil
	}
	sel.list = append(sel.list[:0], w.fusedRows...)
	sel.kind = selList
	if !w.canSkipSparsePostAhead(fd.postFilter, len(w.fusedRows)) {
		w.aheadOpen(fd.postFilter)
	}
	v, err := w.evalAnd(fd.postFilter, 0, true)
	if err = w.faulted(err); err != nil || v == none {
		return err
	}
	if v == all {
		for _, gid := range w.fusedGids {
			w.markFusedBit(matched, gid)
		}

		return nil
	}
	surv := w.toIndexes(sel)
	rows, gids := w.fusedRows, w.fusedGids
	j := 0
	for _, r := range surv {
		for j < len(rows) && rows[j] < r {
			j++
		}
		if j < len(rows) && rows[j] == r {
			w.markFusedBit(matched, gids[j])
		}
	}

	return nil
}

func (w *worker) fusedCollectStringMatches(path int, vs *ValueSet, havePre bool, sel *selection) error {
	var idx []uint32
	if havePre {
		idx = w.toIndexes(sel)
		if len(idx) == 0 {
			return nil
		}
	}
	if w.shared == nil {
		ref := w.ref(path, vec.KindString)
		if ref == nil {
			return nil
		}
		if slot := path*kindSlots + int(vec.KindString) - 1; w.state[slot] != slotDecoded && !ref.Paged() && !ref.Blob() && !ref.Const() {
			if !havePre && ref.Dict() {
				vals, hasEmpty, ok, err := w.b.DecodePackedHex16Values(ref, w.hexVals)
				if err != nil {
					return err
				}
				if ok {
					w.hexVals = vals
					w.decoded = true
					const miss = ^uint32(0)
					off := 0
					if hasEmpty {
						off = 1
					}
					nCodes := len(vals) + off
					w.dictCounts = sized(w.dictCounts, nCodes)
					gids := w.dictCounts
					anyHit := false
					if hasEmpty {
						if gid, hit := vs.LookupBytes(nil); hit {
							gids[0] = gid
							anyHit = true
						} else {
							gids[0] = miss
						}
					}
					if vs.HasHex() {
						for i, v := range vals {
							if gid, hit := vs.LookupHex16(v[0], v[1]); hit {
								gids[i+off] = gid
								anyHit = true
							} else {
								gids[i+off] = miss
							}
						}
					} else {
						for i := range vals {
							gids[i+off] = miss
						}
					}
					if !anyHit {
						return nil
					}
					c, err := w.entryCodes(path)
					if err != nil {
						return err
					}
					if c.Valid == nil {
						for r := 0; r < w.rows; r++ {
							if gid := gids[c.Code(r)]; gid != miss {
								w.fusedRows = append(w.fusedRows, uint32(r))
								w.fusedGids = append(w.fusedGids, gid)
							}
						}
					} else {
						for r := 0; r < w.rows; r++ {
							if c.IsValid(r) {
								if gid := gids[c.Code(r)]; gid != miss {
									w.fusedRows = append(w.fusedRows, uint32(r))
									w.fusedGids = append(w.fusedGids, gid)
								}
							}
						}
					}

					return nil
				}
			}
			if havePre && ref.Dict() && len(idx) < w.rows/2 {
				c, err := w.entryCodes(path)
				if err != nil {
					return err
				}
				candIdx := idx
				if c.Valid != nil {
					candIdx = vec.IndexesAndBitmap(append(w.idx2[:0], idx...), c.Valid)
					w.idx2 = candIdx
					if len(candIdx) == 0 {
						return nil
					}
				}
				cands := w.collectDictCodes(c, candIdx)
				if ok, err := w.b.DecodePackedHex16Rows(ref, cands, &w.hexRows); err != nil {
					return err
				} else if ok {
					w.decoded = true
					hr := &w.hexRows
					vals := hr.Values
					const miss = ^uint32(0)
					maxCode := int(cands[len(cands)-1])
					w.dictCounts = sized(w.dictCounts, maxCode+1)
					gids := w.dictCounts
					anyHit := false
					hasHex := vs.HasHex()
					emptyGid, hasEmptyGid := uint32(0), false
					if hr.HasEmpty {
						emptyGid, hasEmptyGid = vs.LookupBytes(nil)
					}
					for k, code := range cands {
						gid := miss
						if hr.HasEmpty && hr.Empty[k] != 0 {
							if hasEmptyGid {
								gid = emptyGid
								anyHit = true
							}
						} else if hasHex {
							v := vals[k]
							if id, hit := vs.LookupHex16(v[0], v[1]); hit {
								gid = id
								anyHit = true
							}
						}
						gids[code] = gid
					}
					if !anyHit {
						return nil
					}
					for _, r := range candIdx {
						if gid := gids[c.Code(int(r))]; gid != miss {
							w.fusedRows = append(w.fusedRows, r)
							w.fusedGids = append(w.fusedGids, gid)
						}
					}

					return nil
				}
			}
			if havePre && !ref.Dict() && len(idx) <= w.rows/4 {
				if ref.Count < w.rows {
					valid, err := w.presence(path, vec.KindString)
					if err != nil {
						return err
					}
					if valid != nil {
						idx = vec.IndexesAndBitmap(idx, valid)
						if len(idx) == 0 {
							return nil
						}
					}
				}
				if ok, err := w.b.DecodePackedHex16Rows(ref, idx, &w.hexRows); err != nil {
					return err
				} else if ok {
					w.decoded = true
					hr := &w.hexRows
					vals := hr.Values
					if !hr.HasEmpty {
						if !vs.HasHex() {
							return nil
						}
						for k, r := range idx {
							v := vals[k]
							if gid, hit := vs.LookupHex16(v[0], v[1]); hit {
								w.fusedRows = append(w.fusedRows, r)
								w.fusedGids = append(w.fusedGids, gid)
							}
						}

						return nil
					}
					empty := hr.Empty
					emptyGid, hasEmptyGid := vs.LookupBytes(nil)
					for k, r := range idx {
						if empty[k] != 0 {
							if hasEmptyGid {
								w.fusedRows = append(w.fusedRows, r)
								w.fusedGids = append(w.fusedGids, emptyGid)
							}
						} else if vs.HasHex() {
							v := vals[k]
							if gid, hit := vs.LookupHex16(v[0], v[1]); hit {
								w.fusedRows = append(w.fusedRows, r)
								w.fusedGids = append(w.fusedGids, gid)
							}
						}
					}

					return nil
				}
			}
			if w.filtered < len(w.wants) {
				w.b.Ahead(w.wants[w.filtered:])
			}
			if ok, err := w.b.DecodePackedHex16(ref, &w.hexCol); err != nil {
				return err
			} else if ok {
				w.decoded = true
				w.fusedCollectHex16Col(&w.hexCol, havePre, idx, vs)

				return nil
			}
		}
	}

	if w.filtered < len(w.wants) {
		w.b.Ahead(w.wants[w.filtered:])
	}
	c, err := w.column(path, vec.KindString)
	if err != nil || c == nil {
		return err
	}
	w.fusedCollectDecoded(c, havePre, idx, vs)

	return nil
}

func (w *worker) fusedCollectHex16Col(hc *part.Hex16Column, havePre bool, idx []uint32, vs *ValueSet) {
	switch hc.Layout {
	case vec.Const:
		var gid uint32
		var hit bool
		if hc.HasEmpty {
			gid, hit = vs.LookupBytes(nil)
		} else if vs.HasHex() {
			gid, hit = vs.LookupHex16(hc.Values[0][0], hc.Values[0][1])
		}
		if !hit {
			return
		}
		if havePre {
			for _, r := range idx {
				if hc.IsValid(int(r)) {
					w.fusedRows = append(w.fusedRows, r)
					w.fusedGids = append(w.fusedGids, gid)
				}
			}

			return
		}
		for r := 0; r < w.rows; r++ {
			if hc.IsValid(r) {
				w.fusedRows = append(w.fusedRows, uint32(r))
				w.fusedGids = append(w.fusedGids, gid)
			}
		}
	case vec.Dict:
		off := 0
		if hc.HasEmpty {
			off = 1
		}
		n := len(hc.Values) + off
		w.dictCounts = sized(w.dictCounts, n)
		gids := w.dictCounts
		const miss = ^uint32(0)
		for i := range gids {
			gids[i] = miss
		}
		if hc.HasEmpty {
			if gid, hit := vs.LookupBytes(nil); hit {
				gids[0] = gid
			}
		}
		if vs.HasHex() {
			for j, k := range hc.Values {
				if gid, hit := vs.LookupHex16(k[0], k[1]); hit {
					gids[j+off] = gid
				}
			}
		}
		if havePre {
			for _, r := range idx {
				ri := int(r)
				if !hc.IsValid(ri) {
					continue
				}
				if gid := gids[hc.Code(ri)]; gid != miss {
					w.fusedRows = append(w.fusedRows, r)
					w.fusedGids = append(w.fusedGids, gid)
				}
			}

			return
		}
		for r := 0; r < w.rows; r++ {
			if !hc.IsValid(r) {
				continue
			}
			if gid := gids[hc.Code(r)]; gid != miss {
				w.fusedRows = append(w.fusedRows, uint32(r))
				w.fusedGids = append(w.fusedGids, gid)
			}
		}
	default:
		vals := hc.Values
		emptyGid, hasEmptyGid := uint32(0), false
		if hc.Empty != nil {
			emptyGid, hasEmptyGid = vs.LookupBytes(nil)
		}
		if havePre {
			for _, r := range idx {
				ri := int(r)
				if !hc.IsValid(ri) {
					continue
				}
				if hc.Empty != nil && hc.Empty.Get(ri) {
					if hasEmptyGid {
						w.fusedRows = append(w.fusedRows, r)
						w.fusedGids = append(w.fusedGids, emptyGid)
					}
				} else if vs.HasHex() {
					k := vals[ri]
					if gid, hit := vs.LookupHex16(k[0], k[1]); hit {
						w.fusedRows = append(w.fusedRows, r)
						w.fusedGids = append(w.fusedGids, gid)
					}
				}
			}

			return
		}
		if hc.Valid == nil && hc.Empty == nil {
			if !vs.HasHex() {
				return
			}
			for r := 0; r < w.rows; r++ {
				k := vals[r]
				if gid, hit := vs.LookupHex16(k[0], k[1]); hit {
					w.fusedRows = append(w.fusedRows, uint32(r))
					w.fusedGids = append(w.fusedGids, gid)
				}
			}

			return
		}
		for r := 0; r < w.rows; r++ {
			if !hc.IsValid(r) {
				continue
			}
			if hc.Empty != nil && hc.Empty.Get(r) {
				if hasEmptyGid {
					w.fusedRows = append(w.fusedRows, uint32(r))
					w.fusedGids = append(w.fusedGids, emptyGid)
				}
			} else if vs.HasHex() {
				k := vals[r]
				if gid, hit := vs.LookupHex16(k[0], k[1]); hit {
					w.fusedRows = append(w.fusedRows, uint32(r))
					w.fusedGids = append(w.fusedGids, gid)
				}
			}
		}
	}
}

func (w *worker) fusedCollectDecoded(c *vec.Column, havePre bool, idx []uint32, vs *ValueSet) {
	switch c.Layout {
	case vec.Const:
		gid, hit := vs.LookupBytes(c.DictValue(0))
		if !hit {
			return
		}
		if havePre {
			for _, r := range idx {
				if c.IsValid(int(r)) {
					w.fusedRows = append(w.fusedRows, r)
					w.fusedGids = append(w.fusedGids, gid)
				}
			}

			return
		}
		for r := 0; r < w.rows; r++ {
			if c.IsValid(r) {
				w.fusedRows = append(w.fusedRows, uint32(r))
				w.fusedGids = append(w.fusedGids, gid)
			}
		}
	case vec.Dict:
		n := c.DictLen()
		w.dictCounts = sized(w.dictCounts, n)
		gids := w.dictCounts
		const miss = ^uint32(0)
		for code := 0; code < n; code++ {
			if gid, hit := vs.LookupBytes(c.DictValue(code)); hit {
				gids[code] = gid
			} else {
				gids[code] = miss
			}
		}
		if havePre {
			for _, r := range idx {
				ri := int(r)
				if !c.IsValid(ri) {
					continue
				}
				if gid := gids[c.Code(ri)]; gid != miss {
					w.fusedRows = append(w.fusedRows, r)
					w.fusedGids = append(w.fusedGids, gid)
				}
			}

			return
		}
		for r := 0; r < w.rows; r++ {
			if !c.IsValid(r) {
				continue
			}
			if gid := gids[c.Code(r)]; gid != miss {
				w.fusedRows = append(w.fusedRows, uint32(r))
				w.fusedGids = append(w.fusedGids, gid)
			}
		}
	default:
		if havePre {
			for _, r := range idx {
				ri := int(r)
				if c.IsValid(ri) {
					if gid, hit := vs.LookupBytes(c.Data[c.Offsets[ri]:c.Offsets[ri+1]]); hit {
						w.fusedRows = append(w.fusedRows, r)
						w.fusedGids = append(w.fusedGids, gid)
					}
				}
			}

			return
		}
		for r := 0; r < w.rows; r++ {
			if c.IsValid(r) {
				if gid, hit := vs.LookupBytes(c.Data[c.Offsets[r]:c.Offsets[r+1]]); hit {
					w.fusedRows = append(w.fusedRows, uint32(r))
					w.fusedGids = append(w.fusedGids, gid)
				}
			}
		}
	}
}

func (w *worker) fusedMarkNumsSaved(path int, numPred *pred, havePre bool, preRows []uint32, st *fusedDCState) error {
	v, err := w.eval(numPred, 1)
	if err != nil || v == none {
		return err
	}
	var idx []uint32
	switch {
	case v == all && !havePre:
		return w.recordFusedNumRows(path, nil, true, st)
	case v == all && havePre:
		idx = preRows
	case !havePre:
		idx = w.toIndexes(&w.sels[1])
	default:
		other := &w.sels[0]
		other.list = append(other.list[:0], preRows...)
		other.kind = selList
		w.intersect(&w.sels[1], other)
		idx = w.toIndexes(&w.sels[1])
	}
	if len(idx) == 0 {
		return nil
	}

	return w.recordFusedNumRows(path, idx, false, st)
}

func (w *worker) fusedPostNums(fd *fusedDCPlan, havePre bool, preRows []uint32, st *fusedDCState) error {
	v, err := w.eval(fd.numPred, 0)
	if err != nil || v == none {
		return err
	}
	sel := &w.sels[0]
	if havePre {
		if v == all {
			sel.list = append(sel.list[:0], preRows...)
			sel.kind = selList
		} else {
			other := &w.sels[1]
			other.list = append(other.list[:0], preRows...)
			other.kind = selList
			w.intersect(sel, other)
		}
		if w.empty(sel) {
			return nil
		}
		v = some
	}
	w.aheadOpen(fd.postFilter)
	pv, err := w.evalAnd(fd.postFilter, 0, v == some)
	if err = w.faulted(err); err != nil || pv == none {
		return err
	}
	var idx []uint32
	if pv == some {
		idx = w.toIndexes(sel)
		if len(idx) == 0 {
			return nil
		}
	}

	return w.recordFusedNumRows(fd.path, idx, pv == all, st)
}

func (w *worker) recordFusedNumRows(path int, idx []uint32, allRows bool, st *fusedDCState) error {
	if w.has(path, vec.KindInt) {
		c, err := w.column(path, vec.KindInt)
		if err != nil {
			return err
		}
		if c != nil {
			if allRows {
				for r := 0; r < w.rows; r++ {
					if c.IsValid(r) {
						st.addInt(c.Int(r))
					}
				}
			} else {
				for _, r := range idx {
					if c.IsValid(int(r)) {
						st.addInt(c.Int(int(r)))
					}
				}
			}
		}
	}
	if w.has(path, vec.KindFloat) {
		c, err := w.column(path, vec.KindFloat)
		if err != nil {
			return err
		}
		if c != nil {
			if allRows {
				for r := 0; r < w.rows; r++ {
					if c.IsValid(r) {
						st.addFloat(c.Float(r))
					}
				}
			} else {
				for _, r := range idx {
					if c.IsValid(int(r)) {
						st.addFloat(c.Float(int(r)))
					}
				}
			}
		}
	}

	return nil
}
