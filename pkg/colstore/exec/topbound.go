package exec

import (
	"bytes"
	"context"
	"math"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// rowTopPlan describes a row-level top-N sort whose leading key is a stored
// column (or a numeric cast of one) eligible for dynamic N-th bound pruning.
type rowTopPlan struct {
	path     int
	wantKind vec.Kind
	// castKind is 0 for a direct column sort, or vec.KindFloat / vec.KindInt
	// for a numeric cast of a stored column (such as sort - num(x)).
	castKind vec.Kind
	order    orderSpec
	// placeCol is the column holding snapshot places when the order is
	// [leadCol, placeName ASC], or -1 when secondary sort keys exist.
	placeCol int
	// newestFirst scans blocks latest-first when the lead column's bounds
	// show a monotonic trend toward the newest blocks (such as sort - time_us).
	newestFirst bool
	// excludeEmpty marks that q.filter rejects empty strings at path.
	excludeEmpty bool
	// excludeNull marks that q.filter rejects null and missing values at path.
	excludeNull bool
	// onlyString marks that q.filter matches only vec.KindString rows at path.
	onlyString bool
}

// filterStringExclusions inspects top-level conjunctive predicates of f to
// detect whether rows with empty, null/missing, or non-string values at path
// are guaranteed to be rejected by the scan filter.
func filterStringExclusions(f *pred, path int) (excludeEmpty, excludeNull, onlyString bool) {
	if f == nil {
		return false, false, false
	}
	switch f.kind {
	case predAnd:
		for _, a := range f.args {
			ee, en, os := filterStringExclusions(a, path)
			excludeEmpty = excludeEmpty || ee
			excludeNull = excludeNull || en
			onlyString = onlyString || os
		}
	case predStr:
		if f.path == path && f.lowerFallback == nil && f.lit.Kind == vec.KindString {
			if (len(f.lit.Bytes) == 0 && (f.op == OpNe || f.op == OpGt)) ||
				(len(f.lit.Bytes) > 0 && (f.op == OpGt || f.op == OpGe)) {
				return true, true, true
			}
		}
	case predStrEq:
		if f.path == path && f.lowerFallback == nil && len(f.lit.Bytes) > 0 {
			return true, true, true
		}
	case predNot:
		if len(f.args) == 1 && f.args[0].kind == predStrEq && f.args[0].path == path &&
			f.args[0].lowerFallback == nil && len(f.args[0].lit.Bytes) == 0 {
			return true, false, false
		}
	}

	return excludeEmpty, excludeNull, onlyString
}

// planRowTop enables dynamic N-th bound pruning on row-level top-N plans
// whose leading sort key is a stored numeric/any column or numeric cast.
func (q *query) planRowTop() {
	if q.limit <= 0 || len(q.order) == 0 || q.byTime != 0 || q.dedup != nil {
		return
	}
	lead := q.rowExprs[q.order[0].col]
	var path int
	var wantKind, castKind vec.Kind
	switch {
	case lead.op == OpColumn:
		if lead.kind != KindAny && lead.kind != vec.KindInt && lead.kind != vec.KindFloat && lead.kind != vec.KindString {
			return
		}
		path, wantKind = lead.path, lead.kind
	case lead.op == OpFunc && len(lead.args) == 1 && lead.args[0].op == OpColumn:
		if strings.HasSuffix(lead.name, "(timestamp)") || strings.HasSuffix(lead.name, "(duration)") {
			return
		}
		switch {
		case strings.HasPrefix(lead.name, "cast to float("):
			castKind = vec.KindFloat
		case strings.HasPrefix(lead.name, "cast to int("):
			castKind = vec.KindInt
		default:
			return
		}
		arg := lead.args[0]
		path, wantKind = arg.path, arg.kind
	default:
		return
	}
	looksString, newestFirst := q.probeLeadColumn(path, wantKind, castKind, q.order[0])
	if looksString {
		return
	}
	placeCol := -1
	if len(q.order) == 2 && q.rowExprs[q.order[1].col].op == opPlace && !q.order[1].desc {
		placeCol = q.order[1].col
	}
	var excludeEmpty, excludeNull, onlyString bool
	if castKind == 0 && (wantKind == KindAny || wantKind == vec.KindString) {
		excludeEmpty, excludeNull, onlyString = filterStringExclusions(q.filter, path)
	}
	q.rowTop = &rowTopPlan{
		path:         path,
		wantKind:     wantKind,
		castKind:     castKind,
		order:        q.order[0],
		placeCol:     placeCol,
		newestFirst:  newestFirst,
		excludeEmpty: excludeEmpty,
		excludeNull:  excludeNull,
		onlyString:   onlyString,
	}
}

var probeBlockPool = mem.Pool[part.Block]{Reset: func(b *part.Block) bool {
	b.Release()
	b.SetContext(context.Background())

	return true
}}

// probeLeadColumn inspects at most the earliest and newest block directories
// for path to report:
//   - looksString: the lead column holds unbounded non-constant strings
//     (legacy parts without string bounds or blocks with numeric strings)
//     without numeric columns, avoiding scan ramping and bound state overhead;
//   - newestFirst: the newest block's numeric or non-numeric string range lies
//     strictly past the earliest block's range in sort order, so scanning
//     newest-first establishes a tight bound on the first block (e.g.
//     sort - time_us | head N or sort - commit.rkey | head N).
func (q *query) probeLeadColumn(path int, wantKind, castKind vec.Kind, o orderSpec) (looksString, newestFirst bool) {
	if q.snap == nil {
		return false, false
	}
	name := q.paths[path]
	minT, maxT := q.opts.MinTime, q.opts.MaxTime
	hasRange := minT != 0 || maxT != 0
	var earliest, newest *colstore.Handle
	var earlyMinT, newMaxT int64
	var earlyID, newID uint32
	for _, h := range q.snap.Parts() {
		hMinT, hMaxT := h.MetaTimeBounds()
		if hasRange && (hMaxT < minT || hMinT > maxT) {
			continue
		}
		id, ok := h.MetaPathID(name)
		if !ok || h.MetaNumBlocks() == 0 {
			continue
		}
		if earliest == nil || hMinT < earlyMinT {
			earliest, earlyMinT, earlyID = h, hMinT, id
		}
		if newest == nil || hMaxT >= newMaxT {
			newest, newMaxT, newID = h, hMaxT, id
		}
	}
	if earliest == nil {
		return false, false
	}

	blk := probeBlockPool.Get()
	defer func() {
		blk.Release()
		probeBlockPool.Put(blk)
	}()

	earlyPart, earlyLease, err := q.snap.PinPart(context.Background(), earliest)
	if err != nil {
		return false, false
	}
	if err := earlyPart.OpenBlock(0, blk); err != nil {
		earlyLease.Release()
		return false, false
	}
	earlyRefs := blk.Path(earlyID)
	if len(earlyRefs) == 0 && earlyPart.NumBlocks() > 2 && earliest != newest {
		if err := earlyPart.OpenBlock(earlyPart.NumBlocks()/2, blk); err != nil {
			blk.Release()
			earlyLease.Release()
			return false, false
		}
		earlyRefs = blk.Path(earlyID)
	}
	if castKind == 0 && (wantKind == KindAny || wantKind == vec.KindString) {
		hasUnboundedStr, hasBounded := false, false
		for i := range earlyRefs {
			switch earlyRefs[i].Kind {
			case vec.KindString:
				ref := &earlyRefs[i]
				bounded := ref.Const() || ref.NonNumeric() || ref.Dict() ||
					(o.lexical && ref.HasStringBounds()) ||
					(o.desc && ref.HasStringBounds())
				if !bounded {
					hasUnboundedStr = true
				} else {
					hasBounded = true
				}
			case vec.KindInt, vec.KindFloat:
				if wantKind == KindAny {
					hasBounded = true
				}
			}
		}
		if hasUnboundedStr && !hasBounded {
			blk.Release()
			earlyLease.Release()
			return true, false
		}
	}
	earlyRef, ok := singleBoundRef(earlyRefs, wantKind, castKind, o)
	earlyNumBlocks := earlyPart.NumBlocks()
	blk.Release()
	earlyLease.Release()
	if !ok || (newest == earliest && earlyNumBlocks <= 1) {
		return false, false
	}

	newPart, newLease, err := q.snap.PinPart(context.Background(), newest)
	if err != nil {
		return false, false
	}
	defer func() {
		blk.Release()
		newLease.Release()
	}()
	if err := newPart.OpenBlock(newPart.NumBlocks()-1, blk); err != nil {
		return false, false
	}
	newRefs := blk.Path(newID)
	if len(newRefs) == 0 && newPart.NumBlocks() > 2 && newest != earliest {
		if err := newPart.OpenBlock(newPart.NumBlocks()/2, blk); err != nil {
			return false, false
		}
		newRefs = blk.Path(newID)
	}
	newRef, ok := singleBoundRef(newRefs, wantKind, castKind, o)
	if !ok {
		return false, false
	}

	return false, disjointBetter(earlyRef, newRef, castKind, o.desc)
}

func singleBoundRef(refs []part.ColumnRef, wantKind, castKind vec.Kind, o orderSpec) (part.ColumnRef, bool) {
	var found part.ColumnRef
	seen := false
	for i := range refs {
		ref := refs[i]
		if ref.Count == 0 {
			return part.ColumnRef{}, false
		}
		if wantKind != KindAny && ref.Kind != wantKind {
			continue
		}
		if ref.Kind == vec.KindNull {
			continue
		}
		if seen {
			return part.ColumnRef{}, false
		}
		switch ref.Kind {
		case vec.KindInt:
		case vec.KindFloat:
			if castKind == vec.KindInt || math.IsNaN(ref.MinFloat) || math.IsNaN(ref.MaxFloat) || ref.MinFloat > ref.MaxFloat || (o.desc && !ref.NoNaN()) {
				return part.ColumnRef{}, false
			}
		case vec.KindString:
			if castKind != 0 || (!ref.NonNumeric() && !(o.lexical && ref.HasStringBounds())) {
				return part.ColumnRef{}, false
			}
		default:
			return part.ColumnRef{}, false
		}
		found, seen = ref, true
	}

	return found, seen
}

// disjointBetter reports whether every value in newer strictly beats every
// value in older in the sort direction desc.
func disjointBetter(older, newer part.ColumnRef, castKind vec.Kind, desc bool) bool {
	if older.Kind == vec.KindString || newer.Kind == vec.KindString {
		if older.Kind != vec.KindString || newer.Kind != vec.KindString {
			return false
		}
		if desc {
			c, _ := part.CompareStrPrefix(newer.MinStrPrefix(), older.MaxStrPrefix())

			return c > 0
		}
		c, _ := part.CompareStrPrefix(newer.MaxStrPrefix(), older.MinStrPrefix())

		return c < 0
	}
	if older.Kind == vec.KindInt && newer.Kind == vec.KindInt && castKind != vec.KindFloat {
		if desc {
			return newer.MinInt > older.MaxInt
		}

		return newer.MaxInt < older.MinInt
	}
	oMin, oMax := older.MinFloat, older.MaxFloat
	if older.Kind == vec.KindInt {
		oMin, oMax = float64(older.MinInt), float64(older.MaxInt)
	}
	nMin, nMax := newer.MinFloat, newer.MaxFloat
	if newer.Kind == vec.KindInt {
		nMin, nMax = float64(newer.MinInt), float64(newer.MaxInt)
	}
	if desc {
		return nMin > oMax
	}

	return nMax < oMin
}

type topBoundSnap struct {
	worst          Value
	worstPlace     int64
	worstStrNonNum bool
	worstPrefix    part.StrPrefix
}

func newTopBoundSnap(worst Value, worstPlace int64, lexical bool) *topBoundSnap {
	s := &topBoundSnap{worst: worst, worstPlace: worstPlace}
	if worst.Kind == vec.KindString {
		s.worstPrefix = part.MakeStrPrefix(worst.Bytes)
		s.worstStrNonNum = lexical || !part.IsNumericText(worst.Bytes)
	}

	return s
}

type topBoundEntry struct {
	val   Value
	place int64
}

// rowTopState tracks the global K-th best (lead sort value, snapshot place)
// bound across scan workers for a row-level numeric top-N sort.
type rowTopState struct {
	plan *rowTopPlan
	snap atomic.Pointer[topBoundSnap]
	// unbounded marks that a worker saw a non-constant string column before a
	// bound formed, telling scan ramping to move to full parallelism.
	unbounded atomic.Bool
	mu        sync.Mutex
	heap      []topBoundEntry
	limit     int
}

func newRowTopState(q *query) *rowTopState {
	if q.rowTop == nil {
		return nil
	}

	return &rowTopState{
		plan:  q.rowTop,
		heap:  make([]topBoundEntry, 0, min(q.limit, 1024)),
		limit: q.limit,
	}
}

func (rt *rowTopState) kept() int {
	rt.mu.Lock()
	n := len(rt.heap)
	rt.mu.Unlock()

	return n
}

// beatsTopSnap reports whether a row with lead value v and snapshot place can
// still enter the global top-K result given snap. Ties at snap.worst are kept
// unless exactTie is set and place is at or after snap.worstPlace.
func beatsTopSnap(v Value, place int64, snap *topBoundSnap, o orderSpec, exactTie bool) bool {
	if v.Kind == vec.KindInt && snap.worst.Kind == vec.KindInt {
		if v.Int != snap.worst.Int {
			if o.desc {
				return v.Int > snap.worst.Int
			}

			return v.Int < snap.worst.Int
		}

		return !exactTie || place < snap.worstPlace
	}
	if v.Kind == vec.KindFloat && snap.worst.Kind == vec.KindFloat {
		c := compareFloatsOrder(v.Float, snap.worst.Float)
		if c != 0 {
			if o.desc {
				return c > 0
			}

			return c < 0
		}

		return !exactTie || place < snap.worstPlace
	}
	c := compareOrdered(v, snap.worst, o)
	if c != 0 {
		return c < 0
	}

	return !exactTie || place < snap.worstPlace
}

// canImproveSnap reports whether (v, place) strictly improves the global
// heap's worst entry snap.
func canImproveSnap(v Value, place int64, snap *topBoundSnap, o orderSpec, exactTie bool) bool {
	if v.Kind == vec.KindInt && snap.worst.Kind == vec.KindInt {
		if v.Int != snap.worst.Int {
			if o.desc {
				return v.Int > snap.worst.Int
			}

			return v.Int < snap.worst.Int
		}

		return exactTie && place < snap.worstPlace
	}
	c := compareOrdered(v, snap.worst, o)
	if c != 0 {
		return c < 0
	}

	return exactTie && place < snap.worstPlace
}

// compareFloatsOrder matches compareNumbers for two float64 values: NaN orders
// after every other float, and -0.0 equals +0.0.
func compareFloatsOrder(x, y float64) int {
	if x != x || y != y {
		return order(btoi(x != x), btoi(y != y))
	}

	return order(x, y)
}

func (rt *rowTopState) compareEntries(a, b topBoundEntry) int {
	if c := compareOrdered(a.val, b.val, rt.plan.order); c != 0 {
		return c
	}
	if rt.plan.placeCol >= 0 {
		return order(a.place, b.place)
	}

	return 0
}

// publishEntries merges a batch of distinct rows accepted into a worker's
// local topK heap into the shared bound heap.
func (rt *rowTopState) publishEntries(entries []topBoundEntry) {
	if len(entries) == 0 {
		return
	}
	exactTie := rt.plan.placeCol >= 0
	if snap := rt.snap.Load(); snap != nil {
		improved := false
		for i := range entries {
			if canImproveSnap(entries[i].val, entries[i].place, snap, rt.plan.order, exactTie) {
				improved = true

				break
			}
		}
		if !improved {
			return
		}
	}

	rt.mu.Lock()
	defer rt.mu.Unlock()
	h := rt.heap
	changed := false
	for i := range entries {
		h, changed = rt.insertLocked(h, entries[i].val, entries[i].place, changed)
	}
	rt.finishPublishLocked(h, changed)
}

// publishFromHeap merges the slots of a worker's local topK heap that were
// updated in batch generation gen into the shared bound heap.
func (rt *rowTopState) publishFromHeap(rows [][]Value, slotGen []uint64, gen uint64) {
	leadCol := rt.plan.order.col
	placeCol := rt.plan.placeCol
	exactTie := placeCol >= 0
	if snap := rt.snap.Load(); snap != nil {
		improved := false
		for i, g := range slotGen {
			if g != gen {
				continue
			}
			var pl int64
			if exactTie {
				pl = rows[i][placeCol].Int
			}
			if canImproveSnap(rows[i][leadCol], pl, snap, rt.plan.order, exactTie) {
				improved = true

				break
			}
		}
		if !improved {
			return
		}
	}

	rt.mu.Lock()
	defer rt.mu.Unlock()
	h := rt.heap
	changed := false
	for i, g := range slotGen {
		if g != gen {
			continue
		}
		var pl int64
		if exactTie {
			pl = rows[i][placeCol].Int
		}
		h, changed = rt.insertLocked(h, rows[i][leadCol], pl, changed)
	}
	rt.finishPublishLocked(h, changed)
}

func (rt *rowTopState) insertLocked(h []topBoundEntry, v Value, pl int64, changed bool) ([]topBoundEntry, bool) {
	if len(h) < rt.limit {
		var ent topBoundEntry
		copyValue(&ent.val, v)
		ent.place = pl
		h = append(h, ent)
		rt.up(h, len(h)-1)
		if len(h) == rt.limit {
			changed = true
		}

		return h, changed
	}
	cand := topBoundEntry{val: v, place: pl}
	if rt.compareEntries(cand, h[0]) < 0 {
		copyValue(&h[0].val, v)
		h[0].place = pl
		rt.down(h, 0)
		changed = true
	}

	return h, changed
}

func (rt *rowTopState) finishPublishLocked(h []topBoundEntry, changed bool) {
	rt.heap = h
	if !changed || len(h) < rt.limit {
		return
	}
	root := h[0]
	pub := root.val
	if pub.Kind == vec.KindString || pub.Kind == vec.KindVariant {
		pub.Bytes = bytes.Clone(pub.Bytes)
		if pub.Bytes == nil {
			pub.Bytes = []byte{}
		}
	}
	rt.snap.Store(newTopBoundSnap(pub, root.place, rt.plan.order.lexical))
}

func (rt *rowTopState) up(h []topBoundEntry, i int) {
	for i > 0 {
		p := (i - 1) / 2
		if rt.compareEntries(h[i], h[p]) <= 0 {
			return
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
}

func (rt *rowTopState) down(h []topBoundEntry, i int) {
	for {
		c := 2*i + 1
		if c >= len(h) {
			return
		}
		if r := c + 1; r < len(h) && rt.compareEntries(h[r], h[c]) > 0 {
			c = r
		}
		if rt.compareEntries(h[c], h[i]) <= 0 {
			return
		}
		h[i], h[c] = h[c], h[i]
		i = c
	}
}

// skipByTopBound reports whether the open block's column statistics prove that
// no row of w can enter the global top-K result. Called right after w.open,
// before b.Ahead and w.evalBlock.
func (x *execution) skipByTopBound(w *worker) (bool, error) {
	rt := x.rowTop
	if rt == nil || w.shared != nil {
		return false, nil
	}
	snap := rt.snap.Load()
	if snap == nil {
		return false, nil
	}
	plan := rt.plan
	o := plan.order
	exactTie := plan.placeCol >= 0
	minPlace := w.place
	path, wantKind := plan.path, plan.wantKind
	if plan.onlyString && wantKind == KindAny {
		wantKind = vec.KindString
	}

	var refs []part.ColumnRef
	if w.pathOK[path] {
		refs = w.b.Path(w.pathID[path])
	}

	if plan.castKind != 0 {
		if !skipCastRefs(refs, w.rows, wantKind, plan.castKind, minPlace, snap, o, exactTie) {
			return false, nil
		}
		w.undecoded++
		w.partialCount = true

		return true, nil
	}

	if wantKind == vec.KindNull {
		if beatsTopSnap(Value{Kind: vec.KindNull}, minPlace, snap, o, exactTie) {
			return false, nil
		}
		w.undecoded++
		w.partialCount = true

		return true, nil
	}

	if len(refs) == 1 && refs[0].Kind == vec.KindInt && refs[0].Count == w.rows &&
		(wantKind == KindAny || wantKind == vec.KindInt) && snap.worst.Kind == vec.KindInt {
		v := refs[0].MinInt
		if o.desc {
			v = refs[0].MaxInt
		}
		if v != snap.worst.Int {
			if (v > snap.worst.Int) == o.desc {
				return false, nil
			}
		} else if !exactTie || minPlace < snap.worstPlace {
			return false, nil
		}
		w.undecoded++
		w.partialCount = true

		return true, nil
	}
	if len(refs) == 1 && refs[0].Kind == vec.KindString && (refs[0].Count == w.rows || (refs[0].Count > 0 && plan.excludeNull)) &&
		(wantKind == KindAny || wantKind == vec.KindString) && !snap.worst.IsNull() {
		beats, err := w.stringRefBeats(&refs[0], minPlace, snap, plan, exactTie)
		if err != nil || beats {
			return false, err
		}
		w.undecoded++
		w.partialCount = true

		return true, nil
	}

	hasFullNonNull := false
	hasExplicitNull := false
	for i := range refs {
		ref := &refs[i]
		if ref.Count == 0 {
			return false, nil
		}
		if wantKind != KindAny && ref.Kind != wantKind {
			continue
		}
		if ref.Kind == vec.KindNull {
			hasExplicitNull = true

			continue
		}
		if ref.Count == w.rows {
			hasFullNonNull = true
		}
	}
	mayNull := !plan.excludeNull && (!hasFullNonNull || (wantKind == KindAny && hasExplicitNull))
	if mayNull && beatsTopSnap(Value{}, minPlace, snap, o, exactTie) {
		return false, nil
	}

	for i := range refs {
		ref := &refs[i]
		if ref.Count == 0 || ref.Kind == vec.KindNull || (wantKind != KindAny && ref.Kind != wantKind) {
			continue
		}
		if snap.worst.IsNull() {
			if !o.nullsFirst {
				return false, nil
			}

			continue
		}
		switch ref.Kind {
		case vec.KindBool:
			if beatsTopSnap(Value{Kind: vec.KindBool, Bool: o.desc}, minPlace, snap, o, exactTie) {
				return false, nil
			}
		case vec.KindInt:
			v := ref.MinInt
			if o.desc {
				v = ref.MaxInt
			}
			if beatsTopSnap(Value{Kind: vec.KindInt, Int: v}, minPlace, snap, o, exactTie) {
				return false, nil
			}
		case vec.KindFloat:
			if floatRefBeats(ref, minPlace, snap, o, exactTie) {
				return false, nil
			}
		case vec.KindString:
			beats, err := w.stringRefBeats(ref, minPlace, snap, plan, exactTie)
			if err != nil || beats {
				return false, err
			}
		case vec.KindVariant:
			if ref.Const() {
				if beatsTopSnap(Value{Kind: vec.KindVariant, Bytes: ref.ConstBytes()}, minPlace, snap, o, exactTie) {
					return false, nil
				}

				continue
			}
			if !o.desc && snap.worst.Kind != vec.KindVariant {
				continue
			}

			return false, nil
		}
	}

	w.undecoded++
	w.partialCount = true

	return true, nil
}

// stringRefBeats reports whether any string in ref (excluding empty strings
// when plan.excludeEmpty is set) may beat snap.
func (w *worker) stringRefBeats(ref *part.ColumnRef, minPlace int64, snap *topBoundSnap, plan *rowTopPlan, exactTie bool) (bool, error) {
	o := plan.order
	if ref.Const() {
		if plan.excludeEmpty && len(ref.ConstBytes()) == 0 {
			return false, nil
		}

		return beatsTopSnap(Value{Kind: vec.KindString, Bytes: ref.ConstBytes()}, minPlace, snap, o, exactTie), nil
	}
	if o.lexical || ref.NonNumeric() {
		if snap.worstStrNonNum {
			if ref.HasStringBounds() && !strRefBeats(ref, minPlace, snap, o, exactTie) {
				return false, nil
			}
			if ref.Dict() && (!ref.HasStringBounds() || (plan.excludeEmpty && !o.desc && ref.MinStrPrefix().Tag == 0)) {
				return w.dictRefBeats(ref, minPlace, snap, o, exactTie, plan.excludeEmpty, true)
			}

			return true, nil
		}
		if snap.worst.Kind == vec.KindVariant {
			return !o.desc, nil
		}

		return o.desc, nil
	}
	// Non-lexical block that may hold numeric strings (rank 2) and text
	// strings (rank 3).
	if !o.desc && snap.worst.Kind == vec.KindBool {
		return false, nil
	}
	if o.desc && snap.worst.Kind == vec.KindVariant {
		return false, nil
	}
	if o.desc && snap.worstStrNonNum && ref.HasStringBounds() && !strRefBeats(ref, minPlace, snap, o, exactTie) {
		return false, nil
	}
	if ref.Dict() {
		return w.dictRefBeats(ref, minPlace, snap, o, exactTie, plan.excludeEmpty, false)
	}

	return true, nil
}

// dictRefBeats reads only the sorted dictionary entries of ref (without
// decoding row codes) and reports whether any non-excluded entry can beat snap.
func (w *worker) dictRefBeats(ref *part.ColumnRef, minPlace int64, snap *topBoundSnap, o orderSpec, exactTie, excludeEmpty, byteOrdered bool) (bool, error) {
	ok, err := w.b.DecodeEntries(ref, &w.topDict)
	if err != nil || !ok {
		return true, err
	}
	n := w.topDict.Rows
	start := 0
	if excludeEmpty && n > 0 && len(w.topDict.Bytes(0)) == 0 {
		start = 1
	}
	if start >= n {
		return false, nil
	}
	if byteOrdered {
		idx := start
		if o.desc {
			idx = n - 1
		}

		return beatsTopSnap(Value{Kind: vec.KindString, Bytes: w.topDict.Bytes(idx)}, minPlace, snap, o, exactTie), nil
	}
	if o.desc {
		if snap.worstStrNonNum {
			strict := exactTie && minPlace >= snap.worstPlace
			for i := n - 1; i >= start; i-- {
				s := w.topDict.Bytes(i)
				if !bytesBeatBound(s, snap.worst.Bytes, true, strict) {
					return false, nil
				}
				if !part.IsNumericText(s) {
					return true, nil
				}
			}

			return false, nil
		}
		for i := n - 1; i >= start; i-- {
			if beatsTopSnap(Value{Kind: vec.KindString, Bytes: w.topDict.Bytes(i)}, minPlace, snap, o, exactTie) {
				return true, nil
			}
		}

		return false, nil
	}
	for i := start; i < n; i++ {
		s := w.topDict.Bytes(i)
		if len(s) > 0 && s[0] > '9' {
			return beatsTopSnap(Value{Kind: vec.KindString, Bytes: s}, minPlace, snap, o, exactTie), nil
		}
		if beatsTopSnap(Value{Kind: vec.KindString, Bytes: s}, minPlace, snap, o, exactTie) {
			return true, nil
		}
	}

	return false, nil
}

// strRefBeats reports whether any string in a non-numeric ref may beat a
// non-numeric string snap.worst.
func strRefBeats(ref *part.ColumnRef, minPlace int64, snap *topBoundSnap, o orderSpec, exactTie bool) bool {
	if o.desc {
		c, exact := part.CompareStrPrefix(ref.MaxStrPrefix(), snap.worstPrefix)
		if c < 0 {
			return false
		}
		if c == 0 && exact {
			return !exactTie || minPlace < snap.worstPlace
		}

		return true
	}
	c, exact := part.CompareStrPrefix(ref.MinStrPrefix(), snap.worstPrefix)
	if c > 0 {
		return false
	}
	if c == 0 && exact {
		return !exactTie || minPlace < snap.worstPlace
	}

	return true
}

// floatRefBeats reports whether any float in ref may beat snap.
func floatRefBeats(ref *part.ColumnRef, minPlace int64, snap *topBoundSnap, o orderSpec, exactTie bool) bool {
	if math.IsNaN(ref.MinFloat) || math.IsNaN(ref.MaxFloat) {
		return true
	}
	if ref.MinFloat > ref.MaxFloat {
		// Every stored float is NaN.
		return beatsTopSnap(Value{Kind: vec.KindFloat, Float: math.NaN()}, minPlace, snap, o, exactTie)
	}
	if o.desc {
		// In descending order NaN sorts before every other number.
		if !ref.NoNaN() {
			return beatsTopSnap(Value{Kind: vec.KindFloat, Float: math.NaN()}, minPlace, snap, o, exactTie)
		}

		return beatsTopSnap(Value{Kind: vec.KindFloat, Float: ref.MaxFloat}, minPlace, snap, o, exactTie)
	}
	// In ascending order NaN sorts after every other number, so MinFloat is
	// always the best possible value in the block even when NaN is present.
	return beatsTopSnap(Value{Kind: vec.KindFloat, Float: ref.MinFloat}, minPlace, snap, o, exactTie)
}

// skipCastRefs reports whether casting refs to castKind (KindFloat or KindInt)
// cannot produce any value that beats snap.
func skipCastRefs(refs []part.ColumnRef, rows int, wantKind, castKind vec.Kind, minPlace int64, snap *topBoundSnap, o orderSpec, exactTie bool) bool {
	hasFull := false
	mayNull := false
	for i := range refs {
		ref := &refs[i]
		if ref.Count == 0 {
			return false
		}
		if wantKind != KindAny && ref.Kind != wantKind {
			continue
		}
		switch ref.Kind {
		case vec.KindNull, vec.KindVariant:
			mayNull = true
		case vec.KindString:
			// Strings may parse to arbitrary numbers or to null.
			return false
		case vec.KindBool, vec.KindInt:
			if ref.Count == rows {
				hasFull = true
			}
		case vec.KindFloat:
			if castKind == vec.KindFloat {
				if ref.Count == rows {
					hasFull = true
				}
			} else {
				// Cast to int turns NaN and +-Inf into null.
				if !ref.NoNaN() || math.IsInf(ref.MinFloat, 0) || math.IsInf(ref.MaxFloat, 0) {
					mayNull = true
				} else if ref.Count == rows {
					hasFull = true
				}
			}
		}
	}
	if !hasFull {
		mayNull = true
	}
	if mayNull && beatsTopSnap(Value{}, minPlace, snap, o, exactTie) {
		return false
	}

	for i := range refs {
		ref := &refs[i]
		if ref.Count == 0 || ref.Kind == vec.KindNull || ref.Kind == vec.KindVariant || (wantKind != KindAny && ref.Kind != wantKind) {
			continue
		}
		if snap.worst.IsNull() {
			if !o.nullsFirst {
				return false
			}

			continue
		}
		switch ref.Kind {
		case vec.KindBool:
			var best Value
			if castKind == vec.KindFloat {
				f := 0.0
				if o.desc {
					f = 1.0
				}
				best = Value{Kind: vec.KindFloat, Float: f}
			} else {
				v := int64(0)
				if o.desc {
					v = 1
				}
				best = Value{Kind: vec.KindInt, Int: v}
			}
			if beatsTopSnap(best, minPlace, snap, o, exactTie) {
				return false
			}
		case vec.KindInt:
			v := ref.MinInt
			if o.desc {
				v = ref.MaxInt
			}
			var best Value
			if castKind == vec.KindFloat {
				best = Value{Kind: vec.KindFloat, Float: float64(v)}
			} else {
				best = Value{Kind: vec.KindInt, Int: v}
			}
			if beatsTopSnap(best, minPlace, snap, o, exactTie) {
				return false
			}
		case vec.KindFloat:
			if castKind == vec.KindFloat {
				if floatRefBeats(ref, minPlace, snap, o, exactTie) {
					return false
				}

				continue
			}
			// castKind == vec.KindInt: NaN/Inf become null; finite floats truncate.
			if math.IsNaN(ref.MinFloat) || math.IsNaN(ref.MaxFloat) {
				return false
			}
			if ref.MinFloat > ref.MaxFloat {
				// All values are NaN -> all cast to null, already checked via mayNull.
				continue
			}
			if math.IsInf(ref.MinFloat, 0) || math.IsInf(ref.MaxFloat, 0) {
				return false
			}
			f := ref.MinFloat
			if o.desc {
				f = ref.MaxFloat
			}
			if beatsTopSnap(Value{Kind: vec.KindInt, Int: floatToInt(f)}, minPlace, snap, o, exactTie) {
				return false
			}
		}
	}

	return true
}

func floatToInt(f float64) int64 {
	switch {
	case f != f:
		return 0
	case f >= 1<<63:
		return math.MaxInt64
	case f < -(1 << 63):
		return math.MinInt64
	}

	return int64(f)
}

// leadUnboundedString reports whether the open block's lead sort column holds a
// non-constant string column that cannot be bounded by prefix stats or
// dictionary entries.
func (w *worker) leadUnboundedString() bool {
	plan := w.q.rowTop
	if plan == nil || plan.castKind != 0 {
		return false
	}
	ref := w.ref(plan.path, vec.KindString)
	if ref == nil || ref.Const() {
		return false
	}
	if plan.order.lexical {
		return !ref.HasStringBounds() && !ref.Dict()
	}
	if ref.NonNumeric() {
		return false
	}

	return !ref.Dict() && !(plan.order.desc && ref.HasStringBounds())
}

// leadNonNumericString reports whether the open block's lead sort column is a
// single string column that compares purely by byte order, allowing topK.offer
// to avoid calling numberText per row.
func (w *worker) leadNonNumericString() bool {
	if w.shared != nil || len(w.q.order) == 0 {
		return false
	}
	lead := w.q.rowExprs[w.q.order[0].col]
	if lead.op != OpColumn || (lead.kind != KindAny && lead.kind != vec.KindString) {
		return false
	}
	if !w.pathOK[lead.path] {
		return false
	}
	refs := w.b.Path(w.pathID[lead.path])
	only, kinds := singleKind(refs, lead.kind, true)
	if kinds != 1 || only != vec.KindString {
		return false
	}
	ref := w.ref(lead.path, vec.KindString)

	return ref != nil && (w.q.order[0].lexical || ref.NonNumeric())
}

// filterByTopBound masks the decoded lead column of a surviving block
// against the shared bound before worker.gather and topK.offer run.
func (w *worker) filterByTopBound(n int, idx []uint32) (int, []uint32, bool, error) {
	rt := w.x.rowTop
	if rt == nil || n == 0 || w.shared != nil {
		return n, idx, false, nil
	}
	snap := rt.snap.Load()
	if snap == nil || snap.worst.IsNull() {
		return n, idx, false, nil
	}
	plan := rt.plan
	o := plan.order
	exactTie := plan.placeCol >= 0
	if exactTie && (snap.worstPlace&^0xFFFF) == w.place {
		return n, idx, false, nil
	}
	strict := exactTie && w.place >= snap.worstPlace
	nullsFirst := o.nullsFirst && !plan.excludeNull
	path, wantKind := plan.path, plan.wantKind
	if plan.onlyString && wantKind == KindAny {
		wantKind = vec.KindString
	}

	if !w.pathOK[path] {
		if !nullsFirst {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}

	refs := w.b.Path(w.pathID[path])
	only, kinds := singleKind(refs, wantKind, !nullsFirst)
	switch {
	case kinds == 0:
		if !nullsFirst {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	case kinds != 1:
		return n, idx, false, nil
	case only == vec.KindInt && (snap.worst.Kind == vec.KindInt || snap.worst.Kind == vec.KindFloat):
		var lo, hi int64
		var ok bool
		if snap.worst.Kind == vec.KindInt {
			lo, hi, ok = intRangeForIntBound(snap.worst.Int, o.desc, strict)
		} else {
			lo, hi, ok = intRangeForFloatBound(snap.worst.Float, o.desc, strict)
		}
		if !ok {
			if !nullsFirst {
				return 0, nil, true, nil
			}
			// With nullsFirst, null rows in a sparse column can still beat snap.
			if ref := w.ref(path, vec.KindInt); ref != nil && ref.Count == w.rows {
				return 0, nil, true, nil
			}

			return n, idx, false, nil
		}

		return w.filterIntTopBound(path, n, idx, lo, hi, nullsFirst)
	case only == vec.KindFloat && plan.castKind != vec.KindInt && (snap.worst.Kind == vec.KindFloat || snap.worst.Kind == vec.KindInt):
		worst := snap.worst.Float
		if snap.worst.Kind == vec.KindInt {
			worst = float64(snap.worst.Int)
		}

		return w.filterFloatTopBound(path, n, idx, worst, o.desc, strict, nullsFirst)
	case only == vec.KindString && plan.castKind == 0:
		ref := w.ref(path, vec.KindString)
		if ref == nil {
			return n, idx, false, nil
		}
		if o.lexical || ref.NonNumeric() {
			if snap.worstStrNonNum {
				return w.filterStringTopBound(path, n, idx, snap.worst.Bytes, o.desc, strict, nullsFirst, plan.excludeEmpty)
			}
			// Rank-3 strings vs non-rank-3 snap.worst.
			loses := (snap.worst.Kind == vec.KindVariant && o.desc) || (snap.worst.Kind != vec.KindVariant && !o.desc)
			if loses && (!nullsFirst || ref.Count == w.rows) {
				return 0, nil, true, nil
			}

			return n, idx, false, nil
		}
		if ref.Dict() {
			return w.filterStringMixedDictTopBound(path, n, idx, snap, o, strict, nullsFirst, plan.excludeEmpty)
		}
	}

	return n, idx, false, nil
}

// singleKind returns the sole non-empty kind present in refs matching wantKind
// and the number of matching kinds (0, 1, or 2 for multiple).
func singleKind(refs []part.ColumnRef, wantKind vec.Kind, ignoreNull bool) (vec.Kind, int) {
	var found vec.Kind
	for i := range refs {
		ref := &refs[i]
		if ref.Count == 0 {
			return 0, 2
		}
		if wantKind != KindAny && ref.Kind != wantKind {
			continue
		}
		if ignoreNull && ref.Kind == vec.KindNull {
			continue
		}
		if found != 0 {
			return 0, 2
		}
		found = ref.Kind
	}
	if found == 0 {
		return 0, 0
	}

	return found, 1
}

// intRangeForIntBound returns the inclusive int64 range of values beating worst.
func intRangeForIntBound(worst int64, desc, strict bool) (lo, hi int64, ok bool) {
	if desc {
		if strict {
			if worst == math.MaxInt64 {
				return 0, 0, false
			}

			return worst + 1, math.MaxInt64, true
		}

		return worst, math.MaxInt64, true
	}
	if strict {
		if worst == math.MinInt64 {
			return 0, 0, false
		}

		return math.MinInt64, worst - 1, true
	}

	return math.MinInt64, worst, true
}

// intRangeForFloatBound returns the exact inclusive int64 range of integers v
// whose float64(v) beats worst under (desc, strict), matching compareNumbers.
func intRangeForFloatBound(worst float64, desc, strict bool) (lo, hi int64, ok bool) {
	if math.IsNaN(worst) {
		if desc {
			return 0, 0, false
		}

		return math.MinInt64, math.MaxInt64, true
	}
	const exactLimit = 1 << 53
	if worst > -exactLimit && worst < exactLimit {
		whole := worst == math.Floor(worst)
		if desc {
			var bound int64
			if strict && whole {
				bound = int64(worst) + 1
			} else {
				bound = int64(math.Ceil(worst))
			}

			return bound, math.MaxInt64, true
		}
		var bound int64
		if strict && whole {
			bound = int64(worst) - 1
		} else {
			bound = int64(math.Floor(worst))
		}

		return math.MinInt64, bound, true
	}
	// Outside +-2^53, float64(int64) rounds monotonically; binary search over
	// int64 finds the exact boundary including +-2^63 and +-Inf.
	if desc {
		matches := func(v int64) bool {
			if strict {
				return float64(v) > worst
			}

			return float64(v) >= worst
		}
		if !matches(math.MaxInt64) {
			return 0, 0, false
		}
		if matches(math.MinInt64) {
			return math.MinInt64, math.MaxInt64, true
		}
		l, r := int64(math.MinInt64), int64(math.MaxInt64)
		for l < r {
			mid := l + int64(uint64(r-l)>>1)
			if matches(mid) {
				r = mid
			} else {
				l = mid + 1
			}
		}

		return l, math.MaxInt64, true
	}
	matches := func(v int64) bool {
		if strict {
			return float64(v) < worst
		}

		return float64(v) <= worst
	}
	if !matches(math.MinInt64) {
		return 0, 0, false
	}
	if matches(math.MaxInt64) {
		return math.MinInt64, math.MaxInt64, true
	}
	l, r := int64(math.MinInt64), int64(math.MaxInt64)
	for l < r {
		mid := l + int64(uint64(r-l)>>1) + 1
		if matches(mid) {
			l = mid
		} else {
			r = mid - 1
		}
	}

	return math.MinInt64, l, true
}

func (w *worker) filterIntTopBound(path, n int, idx []uint32, lo, hi int64, nullsFirst bool) (int, []uint32, bool, error) {
	c, err := w.column(path, vec.KindInt)
	if err != nil {
		return 0, nil, true, err
	}
	if c == nil {
		if !nullsFirst {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}
	if nullsFirst && c.Valid != nil {
		return n, idx, false, nil
	}
	ulo, span := uint64(lo), uint64(hi)-uint64(lo)
	if c.Layout == vec.Const {
		if uint64(c.Ints[0])-ulo > span {
			return 0, nil, true, nil
		}
		if c.Valid == nil {
			return n, idx, false, nil
		}

		return w.keepValidRows(c.Valid, n, idx), w.row.topIdx, true, nil
	}
	if idx == nil {
		m := sized(w.row.topMask, n)
		w.row.topMask = m
		vec.MaskRangeInt64(m, c.Ints[:n], lo, hi)
		if c.Valid != nil {
			vec.MaskAndBitmap(m, c.Valid)
		}
		out := vec.MaskIndexes(w.row.topIdx[:0], m)
		w.row.topIdx = out

		return len(out), out, true, nil
	}
	out := w.row.topIdx[:0]
	vals := c.Ints
	if c.Valid == nil {
		for _, row := range idx[:n] {
			if uint64(vals[row])-ulo <= span {
				out = append(out, row)
			}
		}
	} else {
		for _, row := range idx[:n] {
			if c.IsValid(int(row)) && uint64(vals[row])-ulo <= span {
				out = append(out, row)
			}
		}
	}
	w.row.topIdx = out

	return len(out), out, true, nil
}

func (w *worker) filterFloatTopBound(path, n int, idx []uint32, worst float64, desc, strict, nullsFirst bool) (int, []uint32, bool, error) {
	c, err := w.column(path, vec.KindFloat)
	if err != nil {
		return 0, nil, true, err
	}
	if c == nil {
		if !nullsFirst {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}
	if nullsFirst && c.Valid != nil {
		return n, idx, false, nil
	}
	if math.IsNaN(worst) && desc && strict {
		return 0, nil, true, nil
	}
	if c.Layout == vec.Const {
		if !floatBeatsBound(c.Floats[0], worst, desc, strict) {
			return 0, nil, true, nil
		}
		if c.Valid == nil {
			return n, idx, false, nil
		}

		return w.keepValidRows(c.Valid, n, idx), w.row.topIdx, true, nil
	}
	if idx == nil {
		m := sized(w.row.topMask, n)
		w.row.topMask = m
		maskFloatBound(m, c.Floats[:n], worst, desc, strict)
		if c.Valid != nil {
			vec.MaskAndBitmap(m, c.Valid)
		}
		out := vec.MaskIndexes(w.row.topIdx[:0], m)
		w.row.topIdx = out

		return len(out), out, true, nil
	}
	out := w.row.topIdx[:0]
	vals := c.Floats
	if c.Valid == nil {
		for _, row := range idx[:n] {
			if floatBeatsBound(vals[row], worst, desc, strict) {
				out = append(out, row)
			}
		}
	} else {
		for _, row := range idx[:n] {
			if c.IsValid(int(row)) && floatBeatsBound(vals[row], worst, desc, strict) {
				out = append(out, row)
			}
		}
	}
	w.row.topIdx = out

	return len(out), out, true, nil
}

func (w *worker) filterStringTopBound(path, n int, idx []uint32, worst []byte, desc, strict, nullsFirst, excludeEmpty bool) (int, []uint32, bool, error) {
	c, err := w.column(path, vec.KindString)
	if err != nil {
		return 0, nil, true, err
	}
	if c == nil {
		if !nullsFirst {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}
	if nullsFirst && c.Valid != nil {
		return n, idx, false, nil
	}
	switch c.Layout {
	case vec.Const:
		if (excludeEmpty && len(c.DictValue(0)) == 0) || !bytesBeatBound(c.DictValue(0), worst, desc, strict) {
			return 0, nil, true, nil
		}
		if c.Valid == nil {
			return n, idx, false, nil
		}

		return w.keepValidRows(c.Valid, n, idx), w.row.topIdx, true, nil
	case vec.Dict:
		dictLen := c.DictLen()
		pos, exact := c.DictFind(worst)
		var loCode, hiCode int
		if desc {
			loCode = pos
			if exact && strict {
				loCode = pos + 1
			}
			hiCode = dictLen - 1
			if excludeEmpty && loCode == 0 && dictLen > 0 && len(c.DictValue(0)) == 0 {
				loCode = 1
			}
		} else {
			loCode = 0
			if excludeEmpty && dictLen > 0 && len(c.DictValue(0)) == 0 {
				loCode = 1
			}
			hiCode = pos - 1
			if exact && !strict {
				hiCode = pos
			}
		}
		if loCode > hiCode {
			return 0, nil, true, nil
		}
		if loCode == 0 && hiCode == dictLen-1 {
			if c.Valid == nil {
				return n, idx, false, nil
			}

			return w.keepValidRows(c.Valid, n, idx), w.row.topIdx, true, nil
		}
		out := w.row.topIdx[:0]
		if len(c.Codes8) != 0 {
			codes := c.Codes8
			lo8, span8 := uint8(loCode), uint8(hiCode-loCode)
			if idx == nil {
				if c.Valid == nil {
					for row := 0; row < n; row++ {
						if codes[row]-lo8 <= span8 {
							out = append(out, uint32(row))
						}
					}
				} else {
					for row := 0; row < n; row++ {
						if c.Valid.Get(row) && codes[row]-lo8 <= span8 {
							out = append(out, uint32(row))
						}
					}
				}
			} else if c.Valid == nil {
				for _, row := range idx[:n] {
					if codes[row]-lo8 <= span8 {
						out = append(out, row)
					}
				}
			} else {
				for _, row := range idx[:n] {
					if c.Valid.Get(int(row)) && codes[row]-lo8 <= span8 {
						out = append(out, row)
					}
				}
			}
		} else {
			codes := c.Codes16
			lo16, span16 := uint16(loCode), uint16(hiCode-loCode)
			if idx == nil {
				if c.Valid == nil {
					for row := 0; row < n; row++ {
						if codes[row]-lo16 <= span16 {
							out = append(out, uint32(row))
						}
					}
				} else {
					for row := 0; row < n; row++ {
						if c.Valid.Get(row) && codes[row]-lo16 <= span16 {
							out = append(out, uint32(row))
						}
					}
				}
			} else if c.Valid == nil {
				for _, row := range idx[:n] {
					if codes[row]-lo16 <= span16 {
						out = append(out, row)
					}
				}
			} else {
				for _, row := range idx[:n] {
					if c.Valid.Get(int(row)) && codes[row]-lo16 <= span16 {
						out = append(out, row)
					}
				}
			}
		}
		w.row.topIdx = out

		return len(out), out, true, nil
	}

	out := w.row.topIdx[:0]
	offs := c.Offsets
	data := c.Data
	if idx == nil {
		if c.Valid == nil {
			for row := 0; row < n; row++ {
				if bytesBeatBound(data[offs[row]:offs[row+1]], worst, desc, strict) {
					out = append(out, uint32(row))
				}
			}
		} else {
			for row := 0; row < n; row++ {
				if c.Valid.Get(row) && bytesBeatBound(data[offs[row]:offs[row+1]], worst, desc, strict) {
					out = append(out, uint32(row))
				}
			}
		}
	} else if c.Valid == nil {
		for _, row := range idx[:n] {
			if bytesBeatBound(data[offs[row]:offs[row+1]], worst, desc, strict) {
				out = append(out, row)
			}
		}
	} else {
		for _, row := range idx[:n] {
			if c.Valid.Get(int(row)) && bytesBeatBound(data[offs[row]:offs[row+1]], worst, desc, strict) {
				out = append(out, row)
			}
		}
	}
	w.row.topIdx = out

	return len(out), out, true, nil
}

func valueBeatsBound(v Value, snap *topBoundSnap, o orderSpec, strict bool) bool {
	c := compareOrdered(v, snap.worst, o)
	if c != 0 {
		return c < 0
	}

	return !strict
}

// filterStringMixedDictTopBound filters a non-lexical dictionary-encoded string
// column that may contain numeric strings by evaluating the bound once per
// distinct dictionary entry rather than per row.
func (w *worker) filterStringMixedDictTopBound(path, n int, idx []uint32, snap *topBoundSnap, o orderSpec, strict, nullsFirst, excludeEmpty bool) (int, []uint32, bool, error) {
	c, err := w.column(path, vec.KindString)
	if err != nil {
		return 0, nil, true, err
	}
	if c == nil {
		if !nullsFirst {
			return 0, nil, true, nil
		}

		return n, idx, false, nil
	}
	if nullsFirst && c.Valid != nil {
		return n, idx, false, nil
	}
	if c.Layout != vec.Dict {
		return n, idx, false, nil
	}
	dictLen := c.DictLen()
	start := 0
	if excludeEmpty && dictLen > 0 && len(c.DictValue(0)) == 0 {
		start = 1
	}
	if start >= dictLen {
		return 0, nil, true, nil
	}
	w.entryBits = sized(w.entryBits, vec.BitmapWords(dictLen))
	clear(w.entryBits)
	matched := 0
	for code := start; code < dictLen; code++ {
		s := c.DictValue(code)
		if !o.desc && len(s) > 0 && s[0] > '9' {
			// Every remaining entry is non-numeric (rank 3) in byte order.
			if snap.worstStrNonNum {
				pos, exact := c.DictFind(snap.worst.Bytes)
				hi := pos - 1
				if exact && !strict {
					hi = pos
				}
				for j := code; j <= hi && j < dictLen; j++ {
					w.entryBits.Set(j)
					matched++
				}
			} else if snap.worst.Kind == vec.KindVariant {
				for j := code; j < dictLen; j++ {
					w.entryBits.Set(j)
					matched++
				}
			}

			break
		}
		if valueBeatsBound(Value{Kind: vec.KindString, Bytes: s}, snap, o, strict) {
			w.entryBits.Set(code)
			matched++
		}
	}
	if matched == 0 {
		return 0, nil, true, nil
	}
	if matched == dictLen {
		if c.Valid == nil {
			return n, idx, false, nil
		}

		return w.keepValidRows(c.Valid, n, idx), w.row.topIdx, true, nil
	}
	out := w.row.topIdx[:0]
	if len(c.Codes8) != 0 {
		codes := c.Codes8
		if idx == nil {
			if c.Valid == nil {
				for row := 0; row < n; row++ {
					if w.entryBits.Get(int(codes[row])) {
						out = append(out, uint32(row))
					}
				}
			} else {
				for row := 0; row < n; row++ {
					if c.Valid.Get(row) && w.entryBits.Get(int(codes[row])) {
						out = append(out, uint32(row))
					}
				}
			}
		} else if c.Valid == nil {
			for _, row := range idx[:n] {
				if w.entryBits.Get(int(codes[row])) {
					out = append(out, row)
				}
			}
		} else {
			for _, row := range idx[:n] {
				if c.Valid.Get(int(row)) && w.entryBits.Get(int(codes[row])) {
					out = append(out, row)
				}
			}
		}
	} else {
		codes := c.Codes16
		if idx == nil {
			if c.Valid == nil {
				for row := 0; row < n; row++ {
					if w.entryBits.Get(int(codes[row])) {
						out = append(out, uint32(row))
					}
				}
			} else {
				for row := 0; row < n; row++ {
					if c.Valid.Get(row) && w.entryBits.Get(int(codes[row])) {
						out = append(out, uint32(row))
					}
				}
			}
		} else if c.Valid == nil {
			for _, row := range idx[:n] {
				if w.entryBits.Get(int(codes[row])) {
					out = append(out, row)
				}
			}
		} else {
			for _, row := range idx[:n] {
				if c.Valid.Get(int(row)) && w.entryBits.Get(int(codes[row])) {
					out = append(out, row)
				}
			}
		}
	}
	w.row.topIdx = out

	return len(out), out, true, nil
}

func bytesBeatBound(v, worst []byte, desc, strict bool) bool {
	if len(v) > 0 && len(worst) > 0 && v[0] != worst[0] {
		return (v[0] > worst[0]) == desc
	}
	c := bytes.Compare(v, worst)
	if desc {
		if strict {
			return c > 0
		}

		return c >= 0
	}
	if strict {
		return c < 0
	}

	return c <= 0
}

func (w *worker) keepValidRows(valid vec.Bitmap, n int, idx []uint32) int {
	out := w.row.topIdx[:0]
	if idx != nil {
		for _, row := range idx[:n] {
			if valid.Get(int(row)) {
				out = append(out, row)
			}
		}
	} else {
		m := sized(w.row.topMask, n)
		w.row.topMask = m
		vec.MaskFromBitmap(m, valid)
		out = vec.MaskIndexes(out, m)
	}
	w.row.topIdx = out

	return len(out)
}

func floatBeatsBound(v, worst float64, desc, strict bool) bool {
	if math.IsNaN(worst) {
		if desc {
			return !strict && v != v
		}

		return !strict || v == v
	}
	if desc {
		if strict {
			return !(v <= worst)
		}

		return !(v < worst)
	}
	if strict {
		return v < worst
	}

	return v <= worst
}

// maskFloatBound writes into dst which elements of src beat worst under
// (desc, strict), matching compareNumbers for NaN, +-Inf and -0/+0.
func maskFloatBound(dst []uint8, src []float64, worst float64, desc, strict bool) {
	dst = dst[:len(src)]
	if math.IsNaN(worst) {
		switch {
		case desc && strict:
			clear(dst)
		case desc:
			for i, v := range src {
				var m uint8
				if v != v {
					m = 0xFF
				}
				dst[i] = m
			}
		case strict:
			for i, v := range src {
				var m uint8
				if v == v {
					m = 0xFF
				}
				dst[i] = m
			}
		default:
			for i := range dst {
				dst[i] = 0xFF
			}
		}

		return
	}
	switch {
	case desc && strict:
		// !(v <= worst) is true for v > worst and for NaN.
		for i, v := range src {
			var m uint8
			if !(v <= worst) {
				m = 0xFF
			}
			dst[i] = m
		}
	case desc:
		// !(v < worst) is true for v >= worst and for NaN.
		for i, v := range src {
			var m uint8
			if !(v < worst) {
				m = 0xFF
			}
			dst[i] = m
		}
	case strict:
		for i, v := range src {
			var m uint8
			if v < worst {
				m = 0xFF
			}
			dst[i] = m
		}
	default:
		for i, v := range src {
			var m uint8
			if v <= worst {
				m = 0xFF
			}
			dst[i] = m
		}
	}
}
