package exec

import (
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/regex"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	slotUnknown uint8 = iota
	slotAbsent
	slotPresent
	slotDecoded
)

const (
	selMask uint8 = iota
	selList
	selBits
)

// selection is the rows of a block that a filter node selects, stored as a
// byte mask (selMask), ascending row indices (selList), or a compact uint64
// bitset (selBits, with bits >= w.rows clear).
type selection struct {
	kind uint8
	mask []uint8
	list []uint32
	bits vec.Bitmap
}

// prefixEntry caches the open block's WordIndex prefix lookup for one probe.
type prefixEntry struct {
	state uint8
	lo    int32
	hi    int32
}

const (
	prefixUnknown uint8 = iota
	prefixFallback
	prefixEmpty
	prefixRange
)

// patWordEntry caches the open block's WordIndex pattern match word IDs
// (sliced from scratch.patIDs[from:to]) for one probe.
type patWordEntry struct {
	state uint8
	from  int32
	to    int32
}

const (
	patUnknown uint8 = iota
	patFallback
	patEmpty
	patMatched
)

// sharedWordEntry caches the open block's shared small-column WordIndex lookup
// for one predAny probe.
type sharedWordEntry struct {
	state uint8
	lo    int32
	hi    int32
}

const (
	sharedUnknown uint8 = iota
	sharedFallback
	sharedAbsent
	sharedAll
	sharedRange
	sharedWords
)

// scratch is the memory a worker keeps between queries.
type scratch struct {
	pathID []uint32
	pathOK []bool
	// probed holds, per probe of the filter, what the open block's token
	// filters said of its tokens: probeNot when not asked yet. wordAt holds
	// what the index of words of the open block said of the probe's word:
	// 0 when not asked yet, -1 when it lists none, its number plus 1 else.
	// prefixAt caches the WordIndex prefix range for a prefixed probe.
	probed   []uint8
	decided  []uint8
	wordAt   []int32
	prefixAt []prefixEntry
	patAt    []patWordEntry
	patIDs   []int
	sharedAt []sharedWordEntry
	// entryCols holds, per path, the codes of the dictionary of the open
	// block's string column there, read without its entries when
	// entryColsOK marks them.
	entryCols   []vec.Column
	entryColsOK []bool
	// cands and other hold the values that the lists of a match leave to
	// it, and candText their text. topDict holds decoded dictionary entries
	// for top-N string bound and dictionary-head pruning without decoding row codes.
	cands, other []uint32
	candText     vec.Column
	topDict      vec.Column
	// wants says what the plan reads of the paths of the open part: first
	// of the filter's paths that a block asks for as it opens (query.use),
	// up to early; then of the filter's other paths, up to filtered; then
	// of the paths of the rest of the plan.
	wants                      []part.Want
	early, filtered, afterLead int
	// wantAt numbers the path of each of the filter's wants, up to
	// filtered, among the plan's, and unset
	// marks the paths that a leaf of the filter reads in the open block.
	wantAt []int
	unset  []bool
	refs   []*part.ColumnRef
	state  []uint8
	cols   []vec.Column
	// used marks the columns that the query decoded.
	used []bool
	// seen holds, per column slot, which rows of the open block hold a value
	// when that was decoded without the values, as seenOK marks.
	seen   []vec.Column
	seenOK []bool
	// lens holds, per path, the byte lengths of the open block's string column
	// when decoded without text via DecodeLengths, as lensOK marks; lensUsed
	// marks paths whose length buffer the current query used for held().
	lens     []vec.Column
	lensOK   []bool
	lensUsed []bool
	// codes holds, per path, the codes that the open block stores of the
	// string column at the path where it stores codes of the dictionary of
	// its part, one per row, as codesOK marks; packed holds the codes of a
	// column as the block has them, one per value.
	codes   [][]uint32
	codesOK []bool
	packed  []uint32
	// fresh holds the codes of a block whose strings a predicate has not
	// tested yet, odd those of them that their dictionary keeps as they
	// are, and spelled the strings that it tests.
	fresh   []uint32
	odd     []uint32
	spelled vec.Column
	// views show the rows of a window of a shared block, a view per column
	// slot that viewed marks as set for the open window.
	views  []vec.Window
	viewed []bool

	sels        []selection
	ints        [][]int64
	valids      [][]uint8
	table       []uint8
	idx         []uint32
	dictCounts  []uint32
	entryBits   vec.Bitmap
	entryStack  []vec.Bitmap
	entryCounts [][]uint8
	// anyCol and idx2 serve a match over every string column of a block;
	// anyProbe holds, per probe of the filter, the block's ProbeSearch result
	// when anyMayOK marks it (slot 0 is uncached scratch for unprobed
	// predicates), anyRefs holds the candidate columns passed to read-ahead
	// and decoded, anyRows holds the rows of the values of a column with gaps,
	// and partExcluded / excludedIDs cache w.q.excluded for the open part.
	anyCol            vec.Column
	anyCode           vec.Column
	hexCol            part.Hex16Column
	hexRows           part.Hex16Rows
	hexVals           [][2]uint64
	fusedRows         []uint32
	fusedGids         []uint32
	prefetchSpans     [][2]uint64
	prefetchBlockRuns [][2]uint64
	idx2              []uint32
	anyProbe          []part.SearchProbe
	anyMayOK          []bool
	anyRefs           []*part.ColumnRef
	anyRows           []uint32
	partExcluded      vec.Bitmap
	excludedIDs       []uint32
	// anyString tests one string inside a variant against anyMatcher and
	// notes a match in anyHit; it is made once, so a value costs no
	// closure.
	anyString  func(s []byte)
	anyMatcher tokenfilter.Matcher
	anyHit     bool

	// outs holds the buffers of the computed nodes of scalar expressions,
	// opers the operands of the nodes being computed and vals the values of
	// one row of them; dictRemap and dictHT deduplicate dictionary entries.
	// blockGen versions each opened block or shared window; selGen versions
	// the active row selection (with nextSelGen allocating unique ids).
	outs        []scalarOut
	opers       []operand
	vals        []Value
	dictRemap   []uint32
	dictHT      []uint32
	regexGroups []regexGroupState
	reState     regex.State
	jsonGroups  []jsonGroupState
	jsonScratch jsonScratch
	blockGen    uint64
	selGen      uint64
	nextSelGen  uint64

	agg              aggScratch
	row              rowScratch
	ord              orderedScratch
	dedup            *dedupWorkerScratch
	stream           *streamWorkerScratch
	streamCols       []operand
	anyMask          []uint8
	verdictWordCache *[1024]verdictWordSlot
	verdictCacheGen  uint64
	restCache        []restCacheEntry
}

// worker is the state one scan goroutine owns for one query.
type worker struct {
	// fns holds the functions of the query's OpFunc nodes, made for this
	// goroutine when it first computes them.
	fns []Func
	*scratch
	q     *query
	x     *execution
	arena *mem.Arena

	misses     *part.Misses
	pageMisses *part.Misses
	p          *part.Part
	b          *part.Block
	rows       int
	// shared, when set, is the block of a range scan that columns come from
	// instead of b: its rows from from on, or all of them when whole is set.
	shared *colstore.SharedBlock
	// ext holds external-scan state (batch, time wrapper, unsorted dict
	// verdicts, per-RG dense code agg); nil on local mmap scans so worker
	// stays in its original size class with zero GC scan overhead.
	ext *extWorkerState
	// lake holds lake-scan state for RunLake; nil on local mmap scans.
	lake  *lakeWorkerState
	from  int
	whole bool
	// decoded records that the block had a column decoded.
	decoded bool
	// fault holds an error that a probe of the token filters or a read of an
	// index of words met in the open block, which its evaluation returns.
	fault error
	// place is the place in the table of the first row that the worker sees
	// of the open block, for plans that locate rows.
	place int64
	// blockHasRest is set while the open block holds a _rest overflow column.
	// restHit is allocated lazily only when a worker resolves a field from _rest.
	blockHasRest bool
	restHit      *[]bool

	blocks, matched, undecoded int64
	partialCount               bool
	// searched and unsearched count the columns that matches over every
	// string column decoded and those that a token filter spared them.
	searched, unsearched int64
	// wordsByList, wordsByFilter and wordsByText count the words of the
	// filter that a block's lists, its token filters or its text settled,
	// and byDirectory the blocks whose rows a count took from a directory.
	wordsByList, wordsByFilter, wordsByText, byDirectory int64
	// pagesRead and pagesSkipped count the pages of text that a search of
	// some rows of a column decoded and those it left.
	pagesRead, pagesSkipped int64
	// judged holds what the predicates of the query give for the strings of
	// the part dictionaries that the worker met; verdictLUTs caches per-worker
	// 1-byte LUTs for unsettled small/medium dictionaries (charged to
	// verdictAcct); judgedColumns counts the columns of blocks that it filtered
	// by their codes, and ruledOut those that the layout of their dictionary
	// spared it.
	judged                  map[verdictKey]*verdicts
	verdictLUTs             map[verdictKey][]uint8
	verdictAcct             mem.Account
	judgedColumns, ruledOut int64
	// byTime counts the blocks whose rows were counted from their rows by
	// bucket of time without reading _time, byTimePartial those that read
	// _time on a cut boundary bucket, and timeMissed by reason those of a
	// count by buckets of time that were counted row by row.
	byTime        int64
	byTimePartial int64
	timeMissed    [timeMisses]int64

	agg  aggWorker
	sink sink

	// Per-worker non-atomic bitset for fusedDC, merged into x.fusedDC.matched
	// after workers complete.
	fusedLocal       []uint64
	fusedLocalAcct   mem.Account
	fusedLocalFailed bool
}

var scratchPool mem.Pool[scratch]

const poolScratchCap = 16 << 20

func newWorker(x *execution) *worker {
	q := x.q
	s := scratchPool.Get()
	slots := len(q.paths) * kindSlots
	s.pathID = fit(s.pathID, len(q.paths))
	s.pathOK = fit(s.pathOK, len(q.paths))
	s.probed = fit(s.probed, q.probes+1)
	s.decided = fit(s.decided, q.predCount+1)
	s.wordAt = fit(s.wordAt, q.probes+1)
	s.prefixAt = fit(s.prefixAt, q.probes+1)
	s.patAt = fit(s.patAt, q.probes+1)
	s.patIDs = s.patIDs[:0]
	s.sharedAt = fit(s.sharedAt, q.probes+1)
	s.anyProbe, s.anyMayOK = fit(s.anyProbe, q.probes+1), fit(s.anyMayOK, q.probes+1)
	clear(s.anyMayOK)
	for i := range s.anyProbe {
		clear(s.anyProbe[i].OwnRefs[:cap(s.anyProbe[i].OwnRefs)])
		s.anyProbe[i].OwnRefs = s.anyProbe[i].OwnRefs[:0]
		s.anyProbe[i].OwnMask = s.anyProbe[i].OwnMask[:0]
	}
	s.anyRefs = s.anyRefs[:0]
	s.partExcluded = s.partExcluded[:0]
	s.excludedIDs = s.excludedIDs[:0]
	s.entryCols, s.entryColsOK = fit(s.entryCols, len(q.paths)), fit(s.entryColsOK, len(q.paths))
	s.refs = fit(s.refs, slots)
	s.state = fit(s.state, slots)
	s.cols = fit(s.cols, slots)
	s.used = fit(s.used, slots)
	clear(s.used)
	s.seen, s.seenOK = fit(s.seen, slots), fit(s.seenOK, slots)
	clear(s.seenOK)
	s.lens, s.lensOK, s.lensUsed = fit(s.lens, len(q.paths)), fit(s.lensOK, len(q.paths)), fit(s.lensUsed, len(q.paths))
	clear(s.lensOK)
	clear(s.lensUsed)
	s.codes, s.codesOK, s.packed = fit(s.codes, len(q.paths)), fit(s.codesOK, len(q.paths)), s.packed[:0]
	clear(s.codesOK)
	for i := range s.codes {
		s.codes[i] = s.codes[i][:0]
	}
	s.outs, s.opers, s.vals = fit(s.outs, q.slots), s.opers[:0], s.vals[:0]
	s.dictRemap, s.dictHT = s.dictRemap[:0], s.dictHT[:0]
	s.reState.Empty()
	s.regexGroups = fit(s.regexGroups, len(q.regexGroups))
	for i := range s.regexGroups {
		s.regexGroups[i].blockGen = 0
		clear(s.regexGroups[i].outs)
	}
	s.jsonGroups = fit(s.jsonGroups, len(q.jsonGroups))
	for i := range s.jsonGroups {
		s.jsonGroups[i].blockGen = 0
		clear(s.jsonGroups[i].outs)
	}
	s.jsonScratch.empty()
	s.blockGen++
	s.nextSelGen++
	s.selGen = s.nextSelGen
	for i := range s.outs {
		s.outs[i].empty()
	}
	s.sels = fit(s.sels, q.depth+3)
	s.ints = fit(s.ints, q.depth+3)
	s.valids = fit(s.valids, q.depth+3)
	// Emptied buffers tell held which of them the query went on to use.
	for i := range s.sels {
		s.sels[i].mask, s.sels[i].list, s.sels[i].bits = s.sels[i].mask[:0], s.sels[i].list[:0], s.sels[i].bits[:0]
		s.ints[i], s.valids[i] = s.ints[i][:0], s.valids[i][:0]
	}
	s.table, s.idx, s.entryBits, s.anyMask = s.table[:0], s.idx[:0], s.entryBits[:0], s.anyMask[:0]
	for i := range s.entryStack {
		s.entryStack[i] = s.entryStack[i][:0]
	}
	for i := range s.entryCounts {
		s.entryCounts[i] = s.entryCounts[i][:0]
	}
	s.hexVals, s.fusedRows, s.fusedGids = s.hexVals[:0], s.fusedRows[:0], s.fusedGids[:0]
	s.prefetchSpans = s.prefetchSpans[:0]
	s.prefetchBlockRuns = s.prefetchBlockRuns[:0]
	s.agg.empty()
	if x.q.dedup != nil {
		s.dedup = dedupScratchPool.Get()
		s.dedup.empty()
	}
	if x.q.stream != nil {
		s.stream = streamScratchPool.Get()
		s.stream.empty()
		clear(s.streamCols)
		s.streamCols = s.streamCols[:0]
	}
	for i := range s.row.batch {
		s.row.batch[i].reset()
	}
	s.row.topIdx = s.row.topIdx[:0]
	s.row.topMask = s.row.topMask[:0]
	w := &worker{scratch: s, q: q, x: x, arena: mem.NewArenaWithBudget(x.budget, x.op)}
	w.verdictAcct.Init(x.budget, x.op)
	if s.anyString == nil {
		s.anyString = func(v []byte) { s.anyHit = s.anyHit || s.anyMatcher.Match(v) }
	}
	w.sink.init(q)
	w.sink.initBudget(x.budget, x.op)
	w.sink.initSpill(x.spill, x.queryID, x)
	if x.first != nil {
		w.sink.first, w.sink.top.bound = x.first, &x.first.bound
	}
	if x.rowTop != nil {
		w.sink.top.rowTop = x.rowTop
	}
	if q.agg != nil {
		w.agg.init(w)
	}

	return w
}

// release returns the worker's memory; nothing it produced may be used
// afterwards.
func (w *worker) release() {
	if w.agg.table != nil {
		w.agg.table.Release()
		wordPool.Put(w.agg.words)
	}
	if w.agg.twoIntTable != nil {
		w.agg.twoIntTable.Release()
		wordPool.Put(w.agg.twoIntWords)
	}
	if w.agg.oneIntTable != nil {
		w.agg.oneIntTable.Release()
		wordPool.Put(w.agg.oneIntWords)
	}
	w.agg.sp.releaseArenas()
	w.agg.coded.release()
	if w.ext != nil {
		w.ext.release()
		w.ext = nil
	}
	w.lake = nil
	w.agg.acct.ReleaseAll()
	w.sink.release()
	w.releaseVerdictLUTs()
	w.arena.Free()
	clear(w.refs)
	clear(w.anyRefs[:cap(w.anyRefs)])
	w.anyRefs = w.anyRefs[:0]
	for i := range w.anyProbe {
		clear(w.anyProbe[i].OwnRefs[:cap(w.anyProbe[i].OwnRefs)])
		w.anyProbe[i].OwnRefs = w.anyProbe[i].OwnRefs[:0]
	}
	for i := range w.views {
		w.views[i].Drop()
	}
	w.ord.drop()
	if w.dedup != nil {
		dedupScratchPool.Put(w.dedup)
		w.dedup = nil
	}
	if w.stream != nil {
		streamScratchPool.Put(w.stream)
		w.stream = nil
		clear(w.streamCols)
	}
	for i := range w.outs {
		w.outs[i].entries, w.outs[i].dict, w.outs[i].lit.Data = vec.Column{}, vec.Column{}, nil
		w.outs[i].memoOp = operand{}
		w.outs[i].memoIdx, w.outs[i].intIdx = nil, nil
	}
	for i := range w.regexGroups {
		w.regexGroups[i].idxPtr = nil
		clear(w.regexGroups[i].outs)
	}
	for i := range w.jsonGroups {
		w.jsonGroups[i].idxPtr = nil
		clear(w.jsonGroups[i].outs)
	}
	w.releaseFusedLocal()
	w.jsonScratch.release()
	clear(w.opers[:cap(w.opers)])
	clear(w.vals[:cap(w.vals)])
	scratchPool.Put(w.scratch)
	w.scratch = nil
}

// fit returns s with length n, keeping its elements and their buffers.
func fit[T any](s []T, n int) []T {
	if cap(s) < n {
		out := make([]T, n)
		copy(out, s[:cap(s)])

		return out
	}

	return s[:n]
}

// sized returns s with length n and unspecified contents.
func sized[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n, n+n/4)
	}

	return s[:n]
}

// used returns the capacity of a buffer that holds something, which a
// buffer emptied when the query began does only if the query filled it.
func used[T any](s []T) int {
	if len(s) == 0 {
		return 0
	}

	return cap(s)
}

// held returns the bytes of the buffers the query used.
func (w *worker) held() int {
	n := 0
	for i := range w.cols {
		if w.used[i] {
			n += w.cols[i].Retained()
		}
	}
	for i := range w.views {
		n += w.views[i].Retained()
	}
	for i := range w.seen {
		n += w.seen[i].Retained()
	}
	for i := range w.lens {
		if w.lensUsed[i] {
			n += w.lens[i].Retained()
		}
	}
	for i := range w.entryCols {
		n += w.entryCols[i].Retained()
	}
	for i := range w.codes {
		n += 4 * used(w.codes[i])
	}
	n += 4*used(w.packed) + 4*cap(w.fresh) + 4*cap(w.odd) + w.spelled.Retained() + used(w.anyMask)
	if w.verdictWordCache != nil {
		n += int(unsafe.Sizeof(*w.verdictWordCache))
	}
	for _, lut := range w.verdictLUTs {
		n += cap(lut)
	}
	for i := range w.outs {
		n += w.outs[i].held()
	}
	if len(w.restCache) > 0 {
		for i := range w.restCache {
			n += w.restCache[i].held()
		}
	}
	for i := range w.sels {
		n += used(w.sels[i].mask) + 4*used(w.sels[i].list) + 8*used(w.sels[i].bits)
	}
	for i := range w.ints {
		n += 8*used(w.ints[i]) + used(w.valids[i])
	}

	for i := range w.anyProbe {
		n += 8*used(w.anyProbe[i].OwnMask) + int(unsafe.Sizeof((*part.ColumnRef)(nil)))*used(w.anyProbe[i].OwnRefs)
	}
	n += 8*used(w.partExcluded) + 4*used(w.excludedIDs)
	n += 4*cap(w.cands) + 4*cap(w.other) + int(unsafe.Sizeof(int(0)))*used(w.patIDs) + w.candText.Retained() + 4*used(w.dictRemap) + 4*used(w.dictHT) +
		w.reState.HeldBytes() +
		int(unsafe.Sizeof((*part.ColumnRef)(nil)))*used(w.anyRefs)

	for i := range w.entryStack {
		n += 8 * used(w.entryStack[i])
	}
	for i := range w.entryCounts {
		n += used(w.entryCounts[i])
	}

	h := n + used(w.table) + 4*used(w.idx) + 8*used(w.entryBits) + 8*cap(w.fusedLocal) + w.anyCol.Retained() + w.anyCode.Retained() + w.hexCol.Retained() + w.hexRows.Retained() + 16*used(w.hexVals) + 4*(used(w.fusedRows)+used(w.fusedGids)) + 4*cap(w.idx2) + 4*cap(w.anyRows) + w.jsonScratch.held() + w.scratch.agg.held() + w.row.held()
	if w.dedup != nil {
		h += w.dedup.held()
	}
	if w.stream != nil {
		h += w.stream.held()
	}

	return h
}

// open points the worker at a block.
func (w *worker) open(p *part.Part, b *part.Block) {
	if p != w.p {
		w.p = p
		if p != nil && w.x.condition != "" {
			w.misses = p.Misses(w.x.condition)
		} else {
			w.misses = nil
		}
		if w.misses != nil && w.q.byTime < 0 && (len(w.q.opts.ColumnTokens) != 0 || len(w.q.opts.Either) != 0) {
			w.pageMisses = w.misses
		} else {
			w.pageMisses = nil
		}
		for i, name := range w.q.paths {
			w.pathID[i], w.pathOK[i] = p.PathID(name)
		}
		if len(w.q.excluded) > 0 {
			paths := p.Paths()
			w.excludedIDs = w.excludedIDs[:0]
			for id, name := range paths {
				if w.q.excluded.Hides(name) {
					w.excludedIDs = append(w.excludedIDs, uint32(id))
				}
			}
			if len(w.excludedIDs) > 0 {
				w.partExcluded = sized(w.partExcluded, vec.BitmapWords(len(paths)))
				clear(w.partExcluded)
				for _, id := range w.excludedIDs {
					w.partExcluded.Set(int(id))
				}
			} else {
				w.partExcluded = w.partExcluded[:0]
			}
		} else {
			w.excludedIDs = w.excludedIDs[:0]
			w.partExcluded = w.partExcluded[:0]
		}
		w.wants = w.wantedAhead(w.wants[:0])
	}
	if w.x.ords != nil {
		w.place = int64(w.x.ords[p.CacheID()])<<44 | int64(b.Index())<<16
	}
	w.b, w.shared, w.ext, w.rows, w.decoded, w.fault = b, nil, nil, b.Rows, false, nil
	w.blockGen++
	w.nextSelGen++
	w.selGen = w.nextSelGen
	clear(w.probed)
	clear(w.decided)
	clear(w.wordAt)
	clear(w.prefixAt)
	clear(w.patAt)
	w.patIDs = w.patIDs[:0]
	clear(w.sharedAt)
	clear(w.anyMayOK)
	clear(w.entryColsOK)
	clear(w.state)
	clear(w.seenOK)
	clear(w.lensOK)
	clear(w.codesOK)
	w.blockHasRest = w.q.restPath >= 0 && w.pathOK[w.q.restPath] && w.ref(w.q.restPath, vec.KindVariant) != nil
}

// dictionary returns the dictionary of the open part whose codes the open
// block stores in place of the strings at path, or nil when the block has
// the strings themselves or none.
func (w *worker) dictionary(path int) (*part.Dictionary, *part.ColumnRef) {
	if w.shared != nil || w.blockHasRest {
		return nil, nil
	}
	ref := w.ref(path, vec.KindString)
	if ref == nil || !ref.Shared() {
		return nil, nil
	}
	d, ok := w.p.Dictionary(ref.PathID)
	if !ok {
		return nil, nil
	}

	return d, ref
}

// rowCodes returns the code that every row of the open block has in d, the
// dictionary of the string column at path, and which rows hold a value, nil
// when all do. A row without one has the code d.Len(), which no string has.
// It reads no string.
func (w *worker) rowCodes(path int, ref *part.ColumnRef, d *part.Dictionary) ([]uint32, vec.Bitmap, error) {
	s := path*kindSlots + int(vec.KindString) - 1
	if w.codesOK[path] {
		return w.codes[path], w.seen[s].Valid, nil
	}
	var err error
	if w.packed, err = w.b.DecodeShared(ref, &w.seen[s], w.packed); err != nil {
		return nil, nil, err
	}
	w.seenOK[s], w.decoded = true, true
	valid := w.seen[s].Valid
	if valid == nil {
		w.codes[path], w.packed = w.packed, w.codes[path]
	} else {
		out := sized(w.codes[path], w.rows)
		w.codes[path] = out
		none := uint32(d.Len())
		for i := range out {
			out[i] = none
		}
		v := 0
		for i, word := range valid {
			for ; word != 0 && v < len(w.packed); word &= word - 1 {
				if r := i<<6 | bits.TrailingZeros64(word); r < len(out) {
					out[r] = w.packed[v]
				}
				v++
			}
		}
	}
	w.codesOK[path] = true

	return w.codes[path], valid, nil
}

// ref returns the block's column of kind at path, or nil when no row holds
// such a value.
func (w *worker) ref(path int, kind vec.Kind) *part.ColumnRef {
	s := path*kindSlots + int(kind) - 1
	if w.state[s] == slotUnknown {
		w.state[s] = slotAbsent
		if w.pathOK[path] {
			if ref, ok := w.b.Column(w.pathID[path], kind); ok && ref.Count > 0 {
				w.refs[s], w.state[s] = ref, slotPresent
			}
		}
	}
	if w.state[s] == slotAbsent {
		return nil
	}

	return w.refs[s]
}

// column decodes the block's column of kind at path once, and returns nil
// when no row holds such a value. When the open block carries _rest overflow,
// non-system columns transparently project matching _rest entries.
func (w *worker) column(path int, kind vec.Kind) (*vec.Column, error) {
	if w.blockHasRest && path != w.q.restPath && w.q.paths[path] != part.TimePath {
		return w.restColumn(path, kind)
	}

	return w.nativeColumn(path, kind)
}

func (w *worker) nativeColumn(path int, kind vec.Kind) (*vec.Column, error) {
	if w.shared != nil {
		return w.sharedColumn(path, kind), nil
	}
	ref := w.ref(path, kind)
	if ref == nil {
		return nil, nil
	}
	s := path*kindSlots + int(kind) - 1
	c := &w.cols[s]
	if w.state[s] != slotDecoded {
		if err := w.b.Decode(ref, c); err != nil {
			return nil, err
		}
		w.state[s], w.used[s], w.decoded = slotDecoded, true, true
	}

	return c, nil
}

// presence returns which rows of the open block hold a value of kind at
// path, some of which do and some do not, without decoding the values.
func (w *worker) presence(path int, kind vec.Kind) (vec.Bitmap, error) {
	if w.ext != nil {
		if c := w.extColumn(path, kind); c != nil {
			return c.Valid, nil
		}

		return nil, nil
	}
	s := path*kindSlots + int(kind) - 1
	if w.state[s] == slotDecoded {
		return w.cols[s].Valid, nil
	}
	if kind == vec.KindString && path < len(w.lensOK) && w.lensOK[path] {
		return w.lens[path].Valid, nil
	}
	if !w.seenOK[s] {
		if err := w.b.DecodePresence(w.refs[s], &w.seen[s]); err != nil {
			return nil, err
		}
		w.seenOK[s], w.decoded = true, true
	}

	return w.seen[s].Valid, nil
}

// useLengths reports whether path should use length-only decoding: either its
// lengths are already cached for this block or the query never reads full text
// values of path.
func (w *worker) useLengths(path int) bool {
	if path < len(w.lensOK) && w.lensOK[path] {
		return true
	}

	return path >= len(w.q.values) || !w.q.values[path]
}

// stringLengths decodes and caches the UTF-8 byte lengths of the open block's
// string column at path without decompressing its text. It returns (nil, nil)
// when the column is absent, already decoded, lives in a shared window, or uses
// an encoding DecodeLengths does not handle, so callers fall back cleanly.
func (w *worker) stringLengths(path int) (*vec.Column, error) {
	if w.shared != nil || w.b == nil || w.blockHasRest {
		return nil, nil
	}
	s := path*kindSlots + int(vec.KindString) - 1
	if w.state[s] == slotDecoded {
		return nil, nil
	}
	if w.lensOK[path] {
		return &w.lens[path], nil
	}
	ref := w.ref(path, vec.KindString)
	if ref == nil {
		return nil, nil
	}
	ok, err := w.b.DecodeLengths(ref, &w.lens[path])
	if err != nil || !ok {
		return nil, err
	}
	w.lensOK[path], w.lensUsed[path], w.decoded = true, true, true

	return &w.lens[path], nil
}

// wantedAhead appends to wants what the plan reads of the paths of the open
// part, in the order of worker.wants, and sets early and filtered.
func (w *worker) wantedAhead(wants []part.Want) []part.Want {
	q := w.q
	w.wantAt = w.wantAt[:0]
	for pass := range 2 {
		for i := range q.filtered {
			if q.ahead != nil && q.ahead[i]&aheadFilter == 0 {
				continue
			}
			if use, early := q.use(i, w.x.scanText); w.pathOK[i] && early == (pass == 0) {
				wants = append(wants, part.Want{ID: w.pathID[i], Use: use})
				w.wantAt = append(w.wantAt, i)
			}
		}
		if pass == 0 {
			w.early = len(wants)
		}
	}
	w.filtered = len(wants)
	start := q.filtered
	if q.ahead != nil {
		start = 0
	}
	appendPost := func(i int) bool {
		if !w.pathOK[i] || (q.ahead != nil && q.ahead[i]&aheadPost == 0) {
			return false
		}
		use := q.postUse(i)
		if i < q.filtered && (q.ahead == nil || q.ahead[i]&aheadFilter != 0) {
			if fUse, early := q.use(i, w.x.scanText); early && (fUse == part.UseBoth || fUse == use) {
				return false
			}
		}
		wants = append(wants, part.Want{ID: w.pathID[i], Use: use})

		return true
	}
	leadPath := -1
	if q.rowTop != nil && q.rowTop.path >= start {
		if appendPost(q.rowTop.path) {
			leadPath = q.rowTop.path
		}
	}
	w.afterLead = len(wants)
	for i := start; i < len(q.paths); i++ {
		if i == leadPath {
			continue
		}
		appendPost(i)
	}

	return wants
}

// aheadOpen asks for the paths of the filter that were not asked for as
// the block opened and that a leaf of p reads in it: those of the leaves
// that the block's statistics, constants, token filters and lists leave
// open.
func (w *worker) aheadOpen(p *pred) {
	if w.early == w.filtered {
		return
	}
	w.unset = sized(w.unset, len(w.q.paths))
	clear(w.unset)
	if !w.markOpen(p) {
		w.b.Ahead(w.wants[w.early:w.filtered])

		return
	}
	n := w.early
	for k := w.early; k < w.filtered; k++ {
		if w.unset[w.wantAt[k]] {
			w.wants[n], w.wants[k] = w.wants[k], w.wants[n]
			w.wantAt[n], w.wantAt[k] = w.wantAt[k], w.wantAt[n]
			n++
		}
	}
	w.b.Ahead(w.wants[w.early:n])
}

// markOpen marks in w.unset the paths that the leaves of p which decide
// leaves open read, and reports false for a node whose paths it cannot
// tell.
func (w *worker) markOpen(p *pred) bool {
	if w.decide(p) != some {
		return true
	}
	switch p.kind {
	case predAnd, predOr, predNot, predAtLeast:
		if p.within {
			w.unset[p.path] = true
		}
		for _, a := range p.args {
			if !w.markOpen(a) {
				return false
			}
		}

		return true
	case predStrEq, predStr, predNum, predNumIn, predBool:
		w.unset[p.path] = true

		return true
	case predHas:
		if w.decidePath(p.path, p.kinds) == some {
			w.unset[p.path] = true
		}
		for _, m := range p.members {
			if w.decidePath(m, allKinds|nullBit) == some {
				w.unset[m] = true
			}
		}

		return true
	}

	return false
}

// use returns what the plan reads of the path numbered i, one of the
// filter's, and whether a block asks for that as it opens: of a path that
// the filter looks up words in, before the filter reads its index. The
// other paths of the filter are asked for once decide leaves their leaf
// open.
func (q *query) use(i int, scanText bool) (part.Use, bool) {
	switch {
	case !q.words[i] && !q.values[i] && q.wantsLengths(i):
		return part.UseLengths, false
	case !q.words[i] && !q.values[i]:
		return part.UsePresence, false
	case !q.words[i] || scanText:
		return part.UseValues, false
	case q.values[i]:
		return part.UseBoth, true
	case q.countsWords:
		return part.UseCounts, true
	}

	return part.UseLists, true
}

// postUse returns what the post-filter scan reads of path i.
func (q *query) postUse(i int) part.Use {
	if q.ahead == nil {
		if q.values[i] {
			return part.UseValues
		}
		if q.wantsLengths(i) {
			return part.UseLengths
		}

		return part.UsePresence
	}
	f := q.ahead[i]
	if f&aheadPostValues != 0 || (f&aheadPostLengths != 0 && q.values[i]) {
		return part.UseValues
	}
	if f&aheadPostLengths != 0 {
		return part.UseLengths
	}

	return part.UsePresence
}

type earlyMode uint8

const (
	earlySkip earlyMode = iota
	earlyCounts
	earlyLists
)

// aheadWordRows reports whether a newest-first query's time bound already cuts
// the open block, so unindexed columns with sampled word rows should advise
// only their word-rows suffix rather than their full text.
func (w *worker) aheadWordRows() bool {
	p := w.q.filter

	return w.q.byTime < 0 && w.x.first != nil && p != nil &&
		(p.kind == predAnd || p.kind == predStr && p.op == OpMatch) &&
		w.x.first.bound.Load() > w.b.MinTime
}

// wantUseWordRows reports whether an unindexed column with sampled word rows
// should advise only its word-rows suffix before FilterTokenRows narrows rows,
// instead of falling through to advise 100% of compressed text pages.
func (w *worker) wantUseWordRows(want part.Want) bool {
	if w.x.scanText || w.shared != nil || w.q.filter == nil {
		return false
	}
	if want.Use != part.UseCounts && want.Use != part.UseLists {
		return false
	}
	ref, ok := w.b.Column(want.ID, vec.KindString)
	if !ok || ref.Indexed() || !ref.HasWordRows() {
		return false
	}

	return predHasTokensOnID(w.q.filter, w.pathID, want.ID)
}

func predHasTokensOnID(p *pred, pathID []uint32, id uint32) bool {
	if p == nil {
		return false
	}
	switch p.kind {
	case predStr:
		return p.path >= 0 && p.path < len(pathID) && pathID[p.path] == id && len(p.tokens) > 0
	case predNot:
		return len(p.args) == 1 && predHasTokensOnID(p.args[0], pathID, id)
	case predAnd, predOr, predAtLeast:
		for _, a := range p.args {
			if predHasTokensOnID(a, pathID, id) {
				return true
			}
		}
	}

	return false
}

// aheadEarly advises the filter's word-index paths when a block opens. For a
// newest-first query whose time bound already cuts the block, unindexed
// columns with sampled word rows ask only for those word rows rather than
// their whole text. For a row-count query that may settle from WordIndex
// directories (q.countsWords), it inspects block stats and token filters first
// so single-survivor blocks advise UseCounts (skipping dictionary codes) while
// multi-survivor or partially-filtered blocks upgrade to UseLists in one
// coalesced request.
func (w *worker) aheadEarly(constGroup bool) {
	if !w.q.countsWords {
		if w.q.filter != nil {
			if w.decideCheap(w.q.filter) == none {
				return
			}
			if w.p != nil && w.p.HasLocalReadAhead() && w.p.HasGroupWordIndex() {
				if gi := w.p.GroupOf(w.b.Index()); gi >= 0 {
					for k := range w.early {
						w.p.AheadWordDirs(gi, w.wants[k].ID)
					}
				}
				if w.decide(w.q.filter) == none {
					return
				}
			}
		}
		wordRows := w.aheadWordRows()
		deferPostValues := w.x.deferFilterValues || (w.q.fusedDC != nil && w.q.fusedDC.postFilter != nil)
		if !wordRows && !deferPostValues {
			w.b.Ahead(w.wants[:w.early])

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
		w.b.Ahead(buf)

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
			w.b.Ahead(w.wants[:w.early])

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
		w.b.Ahead(buf)
	default:
		if w.p != nil && w.p.HasLocalReadAhead() && w.p.HasGroupWordIndex() && w.q.filter != nil {
			if gi := w.p.GroupOf(w.b.Index()); gi >= 0 {
				for k := range w.early {
					w.p.AheadWordDirs(gi, w.wants[k].ID)
				}
			}
			if w.decide(w.q.filter) != some {
				return
			}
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
			} else if buf[i].Use == part.UseCounts {
				buf[i].Use = part.UseLists
			}
		}
		w.b.Ahead(buf)
	}
}

// decideCheap settles p from block statistics, constants, and token filters
// alone, without reading any block's WordIndex.
func (w *worker) decideCheap(p *pred) verdict {
	if w.shared != nil && p.kind >= predStrEq {
		return some
	}
	switch p.kind {
	case predAnd:
		v := all
		for _, a := range p.args {
			switch w.decideCheap(a) {
			case none:
				return none
			case some:
				v = some
			}
		}

		return v
	case predOr:
		v := none
		for _, a := range p.args {
			switch w.decideCheap(a) {
			case all:
				return all
			case some:
				v = some
			}
		}

		return v
	case predNot:
		if p.within {
			ref := w.ref(p.path, vec.KindString)
			if ref == nil {
				return none
			}
			switch w.decideCheap(p.args[0]) {
			case none:
				if ref.Count == w.rows {
					return all
				}
			case all:
				return none
			}

			return some
		}
		switch w.decideCheap(p.args[0]) {
		case none:
			return all
		case all:
			return none
		}

		return some
	case predStrEq, predStr:
		if p.lowerFallback != nil && (w.shared != nil || (p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil)) {
			return w.decideCheap(p.lowerFallback)
		}
		ref := w.ref(p.path, vec.KindString)
		switch {
		case ref == nil:
			return none
		case !ref.Const():
			if v := p.decideStrBounds(ref); v != some {
				if v == all && ref.Count != w.rows {
					return some
				}

				return v
			}
			if !w.x.scanText {
				switch {
				case p.kind == predStrEq:
					if !ref.MayEqualBytes(p.lit.Bytes) {
						return none
					}
				case p.op == OpNe && p.lit.Kind == vec.KindString:
					if !ref.MayEqualBytes(p.lit.Bytes) || w.filtersRuleOut(p) {
						if ref.Count == w.rows {
							return all
						}

						return some
					}

					return some
				case p.op == OpMatch && ref.SingleToken() && !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub):
					return none
				}
				if w.filtersRuleOut(p) {
					return none
				}
			}

			return some
		case p.lowerFallback != nil && !p.lowerASCIISafe && hasHighBit(ref.ConstBytes()):
			return some
		case !p.test(ref.ConstBytes()):
			return none
		case ref.Count == w.rows:
			return all
		}

		return some
	}

	return w.decide(p)
}

// earlyWordMode reports whether the open block can skip early word-index
// read-ahead, advise UseCounts (at most one surviving word branch), or upgrade
// to UseLists (two or more surviving branches or an open non-word conjunct).
func (w *worker) earlyWordMode(p *pred) earlyMode {
	for {
		switch p.kind {
		case predAnd:
			var open *pred
			for _, a := range p.args {
				switch w.decideCheap(a) {
				case none:
					return earlySkip
				case all:
					continue
				default:
					if open != nil {
						return earlyLists
					}
					open = a
				}
			}
			if open == nil {
				return earlySkip
			}
			p = open
		case predOr:
			var open *pred
			for _, a := range p.args {
				switch w.decideCheap(a) {
				case all:
					return earlySkip
				case none:
					continue
				default:
					if open != nil {
						return earlyLists
					}
					open = a
				}
			}
			if open == nil {
				return earlySkip
			}
			p = open
		case predNot:
			p = p.args[0]
		case predStr:
			switch w.decideCheap(p) {
			case none, all:
				return earlySkip
			}
			if p.exact || p.prefixed || p.wordPat {
				return earlyCounts
			}

			return earlyLists
		default:
			return earlyLists
		}
	}
}

// countsWords reports whether a count of rows of q may take its number from
// the directory of an index of words: whether it counts the rows of one
// whole word, single-token prefix, or disjunction of them, alone or with
// conditions that may hold for every row of a block.
func countsWords(q *query) bool {
	if q.agg == nil || !q.agg.rowsOnly || (len(q.agg.keys) != 0 && q.timeKeys == nil) || q.filter == nil {
		return false
	}

	return countsWordsPred(q.filter)
}

func countsWordsPred(p *pred) bool {
	switch p.kind {
	case predNot:
		return countsWordsPred(p.args[0])
	case predStr:
		return p.exact || p.prefixed || p.wordPat
	case predAnd:
		var word *pred
		for _, a := range p.args {
			if !looksUpWords(a) {
				continue
			}
			if word != nil {
				return false
			}
			word = a
		}

		return word != nil && countsWordsPred(word)
	case predOr:
		anyWord := false
		for _, a := range p.args {
			if !looksUpWords(a) {
				continue
			}
			if !countsWordsPred(a) {
				return false
			}
			anyWord = true
		}

		return anyWord
	}

	return false
}

// looksUpWords reports whether p or a node under it looks up a word, prefix, or
// single-token word pattern.
func looksUpWords(p *pred) bool {
	if p.kind == predStr && (p.exact || p.prefixed || p.wordPat) {
		return true
	}
	for _, a := range p.args {
		if looksUpWords(a) {
			return true
		}
	}

	return false
}

// has reports whether a row of the open block holds a value of kind at path.
func (w *worker) has(path int, kind vec.Kind) bool {
	if w.shared != nil {
		return w.sharedColumn(path, kind) != nil
	}

	return w.ref(path, kind) != nil
}

// mask returns the mask buffer of a filter depth, one byte per row.
func (w *worker) mask(depth int) []uint8 {
	s := &w.sels[depth]
	s.mask = sized(s.mask, w.rows)
	s.kind = selMask

	return s.mask
}

// bits returns the compact bitset buffer of a filter depth, one bit per row.
func (w *worker) bits(depth int) vec.Bitmap {
	s := &w.sels[depth]
	s.bits = sized(s.bits, vec.BitmapWords(w.rows))
	s.kind = selBits

	return s.bits
}

// toMask makes s mark its rows in its mask.
func (w *worker) toMask(s *selection) {
	switch s.kind {
	case selMask:
		return
	case selList:
		s.mask = sized(s.mask, w.rows)
		vec.MaskFromIndexes(s.mask, s.list)
	case selBits:
		s.mask = sized(s.mask, w.rows)
		vec.MaskFromBitmap(s.mask, s.bits)
	}
	s.kind = selMask
}

// toBits converts s to its compact uint64 bitset representation.
func (w *worker) toBits(s *selection) {
	if s.kind == selBits {
		return
	}
	s.bits = sized(s.bits, vec.BitmapWords(w.rows))
	clear(s.bits)
	switch s.kind {
	case selList:
		for _, r := range s.list {
			s.bits[r>>6] |= 1 << (r & 63)
		}
	case selMask:
		vec.BitmapFromMask(s.bits, s.mask)
	}
	s.kind = selBits
}

// toIndexes returns the selected row indices of s in ascending order, reusing
// w.idx when s is stored as a mask or bitset.
func (w *worker) toIndexes(s *selection) []uint32 {
	switch s.kind {
	case selList:
		return s.list
	case selBits:
		w.idx = s.bits.AppendSet(w.idx[:0])

		return w.idx
	default:
		w.idx = vec.MaskIndexes(w.idx[:0], s.mask)

		return w.idx
	}
}

// toSparseList converts s into selList in place when it selects at most
// maxRows rows, reporting whether s is sparse enough.
func (w *worker) toSparseList(s *selection, maxRows int) bool {
	switch s.kind {
	case selList:
		return len(s.list) <= maxRows
	case selBits:
		if s.bits.Count() > maxRows {
			return false
		}
		s.list = s.bits.AppendSet(s.list[:0])
		s.kind = selList

		return true
	default:
		if vec.MaskCount(s.mask) > maxRows {
			return false
		}
		s.list = vec.MaskIndexes(s.list[:0], s.mask)
		s.kind = selList

		return true
	}
}

const (
	secondNanos = 1_000_000_000
	minuteNanos = 60 * secondNanos
	hourNanos   = 3_600 * secondNanos
	dayNanos    = 86_400 * secondNanos
)

var (
	secondBinDiv = makeBinDiv(secondNanos)
	minuteBinDiv = makeBinDiv(minuteNanos)
	dayBinDiv    = makeBinDiv(dayNanos)
)

func hourOfDay(t int64) int64 {
	if t >= 0 {
		return t / hourNanos % 24
	}
	h := t / hourNanos
	if t%hourNanos != 0 {
		h--
	}

	return (h%24 + 24) % 24
}

func minuteOfHour(t int64) int64 {
	m := minuteBinDiv.floorDiv(t) % 60
	if m < 0 {
		m += 60
	}

	return m
}

func secondOfMinute(t int64) int64 {
	s := secondBinDiv.floorDiv(t) % 60
	if s < 0 {
		s += 60
	}

	return s
}

// civilFromUnixNanos returns the proleptic Gregorian UTC (year, month, day) of
// a Unix nanosecond timestamp, matching time.Unix(0, t).UTC().Date() for every
// int64 value including pre-1970 timestamps and math.MinInt64.
func civilFromUnixNanos(t int64) (year, month, day int64) {
	z := dayBinDiv.floorDiv(t) + 719468
	var era int64
	if z >= 0 {
		era = z / 146097
	} else {
		era = (z - 146096) / 146097
	}
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y := yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d := doy - (153*mp+2)/5 + 1
	var m int64
	if mp < 10 {
		m = mp + 3
	} else {
		m = mp - 9
	}
	if m <= 2 {
		y++
	}

	return y, m, d
}

func isTimePartOp(op Op) bool {
	return op >= OpHourOfDay && op <= OpYear
}

func evalTimePart(op Op, t int64) int64 {
	switch op {
	case OpHourOfDay:
		return hourOfDay(t)
	case OpMinuteOfHour:
		return minuteOfHour(t)
	case OpSecondOfMinute:
		return secondOfMinute(t)
	case OpDayOfMonth:
		_, _, d := civilFromUnixNanos(t)

		return d
	case OpMonthOfYear:
		_, m, _ := civilFromUnixNanos(t)

		return m
	case OpYear:
		y, _, _ := civilFromUnixNanos(t)

		return y
	}

	return 0
}

func evalTimePartSlice(op Op, out, a []int64) {
	switch op {
	case OpHourOfDay:
		for i, t := range a {
			out[i] = hourOfDay(t)
		}
	case OpMinuteOfHour:
		for i, t := range a {
			out[i] = minuteOfHour(t)
		}
	case OpSecondOfMinute:
		for i, t := range a {
			out[i] = secondOfMinute(t)
		}
	case OpDayOfMonth:
		for i, t := range a {
			_, _, out[i] = civilFromUnixNanos(t)
		}
	case OpMonthOfYear:
		for i, t := range a {
			_, out[i], _ = civilFromUnixNanos(t)
		}
	case OpYear:
		for i, t := range a {
			out[i], _, _ = civilFromUnixNanos(t)
		}
	}
}

// evalInt computes an integer expression for n selected rows, the rows
// listed in idx or the first n when idx is nil. It returns one value per
// selected row, which may alias a decoded column or a memoized slot buffer,
// and a mask of the rows that have a value, nil when all do.
func (w *worker) evalInt(e *sexpr, n int, idx []uint32, depth int) (vals []int64, valid []uint8, err error) {
	switch e.op {
	case OpLiteral:
		out := sized(w.ints[depth], n)
		w.ints[depth] = out
		for i := range out {
			out[i] = e.lit.Int
		}

		return out, nil, nil
	case OpColumn:
		return w.intColumn(e, n, idx, depth)
	case OpStreamCol:
		o := w.streamCols[e.streamCol]
		c := o.cols[vec.KindInt]
		if c == nil {
			out := sized(w.ints[depth], n)
			w.ints[depth] = out
			valid := sized(w.valids[depth], n)
			w.valids[depth] = valid
			clear(valid)

			return out, valid, nil
		}
		if idx == nil && c.Valid == nil {
			return c.Ints[:n], nil, nil
		}
		out := sized(w.ints[depth], n)
		w.ints[depth] = out
		var valid []uint8
		if c.Valid != nil {
			valid = sized(w.valids[depth], n)
			w.valids[depth] = valid
		}
		for i := 0; i < n; i++ {
			r := i
			if idx != nil {
				r = int(idx[i])
			}
			out[i] = c.Ints[r]
			if valid != nil {
				valid[i] = uint8(btoi(c.Valid.Get(r)))
			}
		}

		return out, valid, nil
	}
	if n == 0 {
		return nil, nil, nil
	}
	if e.memoize {
		if vals, valid, ok := w.lookupCachedInt(&w.outs[e.slot], n, idx, depth); ok {
			return vals, valid, nil
		}
	}
	if e.parentMemo != nil {
		if ps := &w.outs[e.parentMemo.slot]; ps.intGen == w.blockGen && ps.intFull {
			return w.readFullCachedInt(ps, n, idx, depth)
		}
	}
	var out []int64
	if isTimePartOp(e.op) {
		a, v, err := w.evalInt(e.args[0], n, idx, depth+1)
		if err != nil {
			return nil, nil, err
		}
		if e.memoize {
			s := &w.outs[e.slot]
			out = sized(s.ints[0], n)
			s.ints[0] = out
		} else {
			out = sized(w.ints[depth], n)
			w.ints[depth] = out
		}
		evalTimePartSlice(e.op, out, a[:n])
		valid = v
	} else if e.op == OpBin && e.bin.d > 0 {
		a, v, err := w.evalInt(e.args[0], n, idx, depth+1)
		if err != nil {
			return nil, nil, err
		}
		if e.memoize {
			s := &w.outs[e.slot]
			out = sized(s.ints[0], n)
			s.ints[0] = out
		} else {
			out = sized(w.ints[depth], n)
			w.ints[depth] = out
		}
		e.bin.floorSlice(out, a[:n])
		valid = v
	} else if e.op == OpLength || e.op == OpByteLength {
		if e.memoize {
			s := &w.outs[e.slot]
			out = sized(s.ints[0], n)
			s.ints[0] = out
		}
		out, valid, err = w.evalLengthInt(e, out, n, idx, depth)
		if err != nil {
			return nil, nil, err
		}
	} else if e.op == OpNeg {
		a, va, err := w.evalInt(e.args[0], n, idx, depth+1)
		if err != nil {
			return nil, nil, err
		}
		if e.memoize {
			s := &w.outs[e.slot]
			out = sized(s.ints[0], n)
			s.ints[0] = out
		} else {
			out = sized(w.ints[depth], n)
			w.ints[depth] = out
		}
		a = a[:n]
		for i := range out {
			out[i] = -a[i]
		}
		valid = va
	} else {
		a, va, err := w.evalInt(e.args[0], n, idx, depth+1)
		if err != nil {
			return nil, nil, err
		}
		// The second argument is computed in the buffers below the first one's,
		// which hold the mask the first got from an argument of its own.
		va = w.ownValid(va, depth+1)
		b, vb, err := w.evalInt(e.args[1], n, idx, depth+2)
		if err != nil {
			return nil, nil, err
		}
		if e.memoize {
			s := &w.outs[e.slot]
			out = sized(s.ints[0], n)
			s.ints[0] = out
		} else {
			out = sized(w.ints[depth], n)
			w.ints[depth] = out
		}
		a, b = a[:n], b[:n]
		switch {
		case va != nil && vb != nil:
			valid = sized(w.valids[depth], n)
			w.valids[depth] = valid
			vec.MaskAnd(valid, va, vb)
		case va != nil:
			valid = va
		default:
			valid = vb
		}
		switch e.op {
		case OpAdd:
			for i := range out {
				out[i] = a[i] + b[i]
			}
		case OpSub:
			for i := range out {
				out[i] = a[i] - b[i]
			}
		case OpMul:
			for i := range out {
				out[i] = a[i] * b[i]
			}
		case OpDiv:
			valid = w.divide(out, a, b, valid, depth, false)
		case OpMod:
			valid = w.divide(out, a, b, valid, depth, true)
		case OpBin:
			valid = w.binInts(out, a, b, valid, depth)
		}
	}
	if e.memoize {
		s := &w.outs[e.slot]
		if valid != nil {
			s.valid[0] = sized(s.valid[0], n)
			copy(s.valid[0], valid[:n])
			s.intValid = true
			valid = s.valid[0][:n]
		} else {
			s.intValid = false
		}
		s.intGen = w.blockGen
		s.intSelGen = w.selGen
		s.intFull = idx == nil && n == w.rows
		s.intN = n
		s.intIdx = unsafe.SliceData(idx)

		return out, valid, nil
	}

	return out, w.ownValid(valid, depth), nil
}

func (w *worker) lookupCachedInt(s *scalarOut, n int, idx []uint32, depth int) ([]int64, []uint8, bool) {
	if s.intGen != w.blockGen {
		return nil, nil, false
	}
	if s.intFull {
		vals, valid, _ := w.readFullCachedInt(s, n, idx, depth)

		return vals, valid, true
	}
	if s.intSelGen == w.selGen && s.intN == n && s.intIdx == unsafe.SliceData(idx) {
		var valid []uint8
		if s.intValid {
			valid = s.valid[0][:n]
		}

		return s.ints[0][:n], valid, true
	}

	return nil, nil, false
}

func (w *worker) readFullCachedInt(s *scalarOut, n int, idx []uint32, depth int) ([]int64, []uint8, error) {
	if idx == nil {
		var valid []uint8
		if s.intValid {
			valid = s.valid[0][:n]
		}

		return s.ints[0][:n], valid, nil
	}
	out := sized(w.ints[depth], n)
	w.ints[depth] = out
	src := s.ints[0]
	for j, r := range idx[:n] {
		out[j] = src[r]
	}
	if !s.intValid {
		return out, nil, nil
	}
	valid := sized(w.valids[depth], n)
	w.valids[depth] = valid
	sv := s.valid[0]
	for j, r := range idx[:n] {
		valid[j] = sv[r]
	}

	return out, valid, nil
}

// ownValid returns valid in the buffer of depth, which the expressions
// computed afterwards at the same or a greater depth of another branch
// leave alone.
func (w *worker) ownValid(valid []uint8, depth int) []uint8 {
	if len(valid) == 0 || unsafe.SliceData(valid) == unsafe.SliceData(w.valids[depth]) {
		return valid
	}
	own := sized(w.valids[depth], len(valid))
	w.valids[depth] = own
	copy(own, valid)

	return own
}

// divide stores a/b into out, or its remainder when mod is set, and returns
// valid without the rows that divide by zero.
func (w *worker) divide(out, a, b []int64, valid []uint8, depth int, mod bool) []uint8 {
	zero := false
	for i := range out {
		d := b[i]
		switch {
		case d == 0:
			zero = true
			out[i] = 0
		case d == -1 && mod:
			out[i] = 0
		case d == -1:
			// The quotient of the smallest integer and -1 does not fit.
			out[i] = -a[i]
		case mod:
			out[i] = a[i] % d
		default:
			out[i] = a[i] / d
		}
	}
	if !zero {
		return valid
	}
	n := len(out)
	own := sized(w.valids[depth], n)
	w.valids[depth] = own
	for i := range own {
		m := uint8(0xFF)
		if b[i] == 0 || (valid != nil && valid[i] == 0) {
			m = 0
		}
		own[i] = m
	}

	return own
}

// binInts stores floorTo(a[i], b[i]) into out and marks rows with b[i] <= 0
// invalid in the returned mask.
func (w *worker) binInts(out, a, b []int64, valid []uint8, depth int) []uint8 {
	bad := false
	for i := range out {
		if d := b[i]; d > 0 {
			out[i] = floorTo(a[i], d)
		} else {
			bad = true
			out[i] = 0
		}
	}
	if !bad {
		return valid
	}
	n := len(out)
	own := sized(w.valids[depth], n)
	w.valids[depth] = own
	for i := range own {
		m := uint8(0xFF)
		if b[i] <= 0 || (valid != nil && valid[i] == 0) {
			m = 0
		}
		own[i] = m
	}

	return own
}

func (w *worker) intColumn(e *sexpr, n int, idx []uint32, depth int) (vals []int64, valid []uint8, err error) {
	c, err := w.column(e.path, vec.KindInt)
	if err != nil {
		return nil, nil, err
	}
	if c == nil {
		out := sized(w.ints[depth], n)
		w.ints[depth] = out
		valid = sized(w.valids[depth], n)
		w.valids[depth] = valid
		clear(out)
		clear(valid)

		return out, valid, nil
	}
	if c.Valid != nil {
		valid = sized(w.valids[depth], n)
		w.valids[depth] = valid
		if idx == nil {
			vec.MaskFromBitmap(valid, c.Valid)
		} else {
			for i, r := range idx {
				valid[i] = uint8(0) - uint8(c.Valid[r>>6]>>(r&63)&1)
			}
		}
	}
	switch {
	case c.Layout == vec.Const:
		out := sized(w.ints[depth], n)
		w.ints[depth] = out
		for i := range out {
			out[i] = c.Ints[0]
		}

		return out, valid, nil
	case idx == nil:
		return c.Ints[:n], valid, nil
	}
	out := sized(w.ints[depth], n)
	w.ints[depth] = out
	src := c.Ints
	for i, r := range idx {
		out[i] = src[r]
	}

	return out, valid, nil
}
