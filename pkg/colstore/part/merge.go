package part

import (
	"bytes"
	"cmp"
	"errors"
	"math/bits"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ErrSortKey reports a merge whose sources are not ordered the way the
// destination is.
var ErrSortKey = errors.New("part: source is not ordered by the destination's sort key")

const defaultBlockRows = 16384

// Merge appends every row of srcs to w in the order of w's sort key, then
// timestamp, then source position, cutting blocks of blockRows rows.
func Merge(w *Writer, srcs []*Part, blockRows int) error {
	return MergeRange(w, srcs, blockRows, nil, nil)
}

// MergeRange is Merge restricted to the rows whose encoded sort key is at
// least lo and below hi; a nil bound is open.
func MergeRange(w *Writer, srcs []*Part, blockRows int, lo, hi []byte) error {
	return MergeRangeLimit(w, srcs, blockRows, lo, hi, nil)
}

// MergeBounds is Merge restricted to the rows at or above lo and below hi in
// (sort key, timestamp) order; an empty bound is open.
func MergeBounds(w *Writer, srcs []*Part, blockRows int, lo, hi Bound) error {
	return MergeBoundsLimit(w, srcs, blockRows, lo, hi, nil)
}

// RangeLimit lets another goroutine take the end of the range of a merge
// under way: Lower or LowerBound moves the merge's upper bound down to a
// position that it has not reached, and the caller merges the rest of the
// range itself.
type RangeLimit struct {
	rows     atomic.Int64
	pending  atomic.Bool
	mu       sync.Mutex
	offer    Bound
	hasOffer bool
	answer   chan bool
	ended    bool
}

// Rows returns the rows that the merge has written so far.
func (l *RangeLimit) Rows() int64 { return l.rows.Load() }

// Lower asks the merge to end below key and reports whether it will; it
// refuses once it has passed key or has ended.
func (l *RangeLimit) Lower(key []byte) bool {
	if key == nil {
		return false
	}

	return l.LowerBound(KeyBound(key))
}

// LowerBound asks the merge to end below bound and reports whether it will; it
// refuses once it has passed bound or has ended.
func (l *RangeLimit) LowerBound(bound Bound) bool {
	if bound.Empty() {
		return false
	}
	answer := make(chan bool, 1)
	l.mu.Lock()
	if l.ended || l.hasOffer {
		l.mu.Unlock()

		return false
	}
	l.offer, l.hasOffer, l.answer = bound, true, answer
	l.pending.Store(true)
	l.mu.Unlock()

	return <-answer
}

// take answers the offer with what lower makes of it.
func (l *RangeLimit) take(lower func(bound Bound) bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.hasOffer {
		l.answer <- lower(l.offer)
		l.offer, l.hasOffer, l.answer = Bound{}, false, nil
	}
	l.pending.Store(false)
}

// End refuses every offer from now on, for a merge that ends without
// running.
func (l *RangeLimit) End() { l.end() }

// end refuses every offer from now on.
func (l *RangeLimit) end() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ended = true
	if l.hasOffer {
		l.answer <- false
		l.offer, l.hasOffer, l.answer = Bound{}, false, nil
	}
	l.pending.Store(false)
}

// MergeRangeLimit is MergeRange whose upper bound limit, when not nil, can
// lower while it runs.
func MergeRangeLimit(w *Writer, srcs []*Part, blockRows int, lo, hi []byte, limit *RangeLimit) error {
	return MergeBoundsLimit(w, srcs, blockRows, KeyBound(lo), KeyBound(hi), limit)
}

// MergeBoundsLimit is MergeBounds whose upper bound limit, when not nil, can
// lower while it runs.
func MergeBoundsLimit(w *Writer, srcs []*Part, blockRows int, lo, hi Bound, limit *RangeLimit) error {
	if limit != nil {
		defer limit.end()
	}
	if blockRows <= 0 || blockRows > shred.MaxRows {
		blockRows = defaultBlockRows
	}
	if !w.opts.Ordered {
		return ErrSortKey
	}
	for _, p := range srcs {
		if !p.Ordered() || !slices.Equal(p.SortKey(), w.opts.SortKey) {
			return ErrSortKey
		}
	}
	if !lo.Empty() && !hi.Empty() && lo.Compare(hi) >= 0 {
		return nil
	}
	m := mergerPool.Get()
	// A failed merge never reaches Writer.Close. Release its dictionary
	// reservations even if a panic interrupts planning or writing.
	complete := false
	defer func() {
		if !complete {
			w.blobStage.close()
			w.dropPlans()
		}
	}()
	m.w, m.lo, m.hi, m.blockRows, m.limit = w, lo, hi, blockRows, limit
	m.minTail = blockRows / 4
	m.flushAt = blockRows
	m.outIdx = 0
	m.lastSrc = [2]int32{-1, -1}
	m.srcSwitches = [2]int{}
	m.outs[0] = m.getBatch()
	m.out = m.outs[0]
	m.mayCopy = false
	type cursorRange struct {
		src        int
		first, end int
	}
	var active []cursorRange
	for i, p := range srcs {
		first, end := p.BlocksInBounds(lo, hi)
		if first == end {
			continue
		}
		active = append(active, cursorRange{src: i, first: first, end: end})
	}
	// A run may have many parts but only the ones in this range share
	// its reservation. Keep their buffers when the other parts are disjoint.
	perCursor := w.opts.MergeBytes / int64(max(1, len(active)))
	for _, cr := range active {
		c := cursorPool.Get()
		c.src = cr.src
		m.cursors = append(m.cursors, c)
		p := srcs[cr.src]
		if w.opts.MergeBytes > 0 && c.retained > perCursor {
			*c = mergeCursor{src: cr.src}
		}
		c.part, c.firstBlock, c.endBlock, c.block, c.taken = p, cr.first, cr.end, cr.first-1, 0
		c.prefetched, c.prefetchedGroup, c.started = cr.first, -1, false
		c.blk.noAhead = p.readAhead != nil
		c.blk.share(&m.space)
		c.pathMap = grow(c.pathMap, len(p.paths))
		for j := range c.pathMap {
			c.pathMap[j] = noPath
		}
		c.slots[0] = grow(c.slots[0], len(p.paths)*kindSlots)
		clear(c.slots[0])
		c.slots[1] = c.slots[1][:0]
		c.plans = c.plans[:0]
		c.keyIDs = c.keyIDs[:0]
		for _, path := range w.opts.SortKey {
			id, ok := p.PathID(path)
			if !ok {
				id = noPath
			}
			c.keyIDs = append(c.keyIDs, id)
		}
		c.advance(m)
		if !c.done {
			if m.canCopy(p) {
				m.mayCopy = true
			}
			if len(active) <= 8 {
				c.prefetch(m, initCursorReadAhead, 2)
			} else {
				c.prefetch(m, 1, 1)
			}
		}
	}
	err := m.planShared()
	if err == nil && w.opts.ZstdDict && w.opts.Codec == CodecZstd && w.rows == 0 {
		err = m.planZstdDicts()
	}
	if err == nil && afterSharedPlan != nil {
		afterSharedPlan()
	}
	if err == nil {
		err = m.run()
	}
	if err == nil {
		err = w.flushCopiedTimeSlices()
	}
	complete = err == nil
	mergerPool.Put(m)

	return err
}

// afterSharedPlan, when set, runs between a merge's plan of the columns it
// shares and its first block.
var afterSharedPlan func()

// shortShare is how many blocks a merge writes for every block under half
// of its row limit that it writes before its last.
const shortShare = 4

// kindSlots is the number of value kinds a path can hold, rounded up.
const kindSlots = 8

const (
	mergeReadAheadTotal  = 32 << 20
	minCursorReadAhead   = 2 << 20
	maxCursorReadAhead   = 8 << 20
	initCursorReadAhead  = 2 << 20
	maxCursorAheadBlocks = 16
)

type gatherBlock struct {
	part        *Part
	block       int
	id          uint32
	off, length int
	residual    bool
}

// merger is the state of one merge, reused between merges.
type merger struct {
	w         *Writer
	lo, hi    Bound
	limit     *RangeLimit
	blockRows int
	minTail   int
	flushAt   int
	outs      [2]*shred.Batch
	out       *shred.Batch
	held      *shred.Batch
	outIdx    uint8
	// lastSrc and srcSwitches track cursor transitions per output batch slot
	// to detect interleaved multi-run blocks that a later merge will re-encode.
	lastSrc     [2]int32
	srcSwitches [2]int
	mayCopy     bool
	cursors     []*mergeCursor
	// activePlans lists the merged sharedPlans installed on w for fast
	// per-block hold/flush swaps without iterating w.plans.
	activePlans []*sharedPlan
	// tree is a tournament over the cursors: tree[0] is the cursor whose
	// row comes first and tree[n] the loser of the match played at node n,
	// with cursor i entering at node len(cursors)+i.
	tree    []int32
	winners []int32
	// blocks and short count the blocks written and those of them under
	// half of blockRows.
	blocks, short int
	// copied is the source of the last block written when it was copied as
	// stored, and nil otherwise; lastTime bounds the timestamp of the last
	// row written so far.
	copied      *Part
	copiedBlock int
	lastTime    int64
	keyBuf      []byte
	times       []int64
	last        Block
	lastCols    []vec.Column
	// space decodes the cursors' blocks, which decode one at a time.
	space anchorSpace
	// shares holds, by path, what the blocks of the range hold as strings,
	// shareIdx where each path is in it, and shareCol the strings of a
	// block read for a dictionary.
	shares     []pathShare
	shareIdx   map[string]int32
	shareCol   vec.Column
	shareCodes []uint32
	dictSeen   []uint8
	// shareSeen holds, after each block that gather reads first, the values
	// and the distinct strings it has read.
	shareSeen  [][2]uint64
	gatherWork []gatherBlock
}

var mergerPool = mem.Pool[merger]{Reset: func(m *merger) bool {
	for i, c := range m.cursors {
		if c != exhausted {
			cursorPool.Put(c)
		}
		m.cursors[i] = nil
	}
	m.last.Release()
	for i, b := range m.outs {
		if b != nil {
			shred.Put(b)
			m.outs[i] = nil
		}
	}
	m.out, m.held = nil, nil
	clear(m.activePlans)
	clear(m.gatherWork)
	*m = merger{
		cursors: m.cursors[:0], tree: m.tree[:0], winners: m.winners[:0],
		activePlans: m.activePlans[:0],
		keyBuf:      m.keyBuf[:0], times: m.times[:0], lastCols: m.lastCols,
		space:  m.space,
		shares: m.shares[:0], shareIdx: m.shareIdx, shareCol: m.shareCol, shareCodes: m.shareCodes,
		dictSeen: m.dictSeen[:0], shareSeen: m.shareSeen[:0], gatherWork: m.gatherWork[:0],
	}

	return true
}}

// How far the current block of a cursor is decoded.
const (
	cursorBound = iota // nothing: key and time bound the block from below
	cursorKeys         // the sort key and time columns
	cursorRows         // every column
)

// mergeCursor walks the rows of one source in order.
type mergeCursor struct {
	retained int64 // capacity in bytes on return to the pool
	src      int
	part     *Part
	block    int
	state    uint8
	done     bool
	// key and time order the cursor's row at pos; before the block is
	// decoded they are its first key and its lowest time, which no row of
	// the block comes before.
	key  []byte
	time int64
	pos  int
	end  int // rows of the block inside the merged range
	// taken counts the rows of the part written to the output.
	taken uint64

	blk       Block
	blockView SectionView
	refs      []ColumnRef
	// cols holds the decoded column of each column of the block, taken
	// from bufs, which keeps apart the columns of each group of kinds.
	cols    []*mergeColumn
	bufs    [kindGroups][]*mergeColumn
	times   *vec.Column
	keyIDs  []uint32
	isKey   []bool
	keyCols [][]int // for each key path, the block's columns holding it
	// buf holds the encoded key of the row at pos; its first constLen bytes
	// encode the key paths before varKey, which hold one value in the block.
	buf      []byte
	constLen int
	varKey   int

	// dense lists the columns with a value in every row, sparse the
	// physical column numbers of the others.
	dense  []densePlan
	sparse []int
	// Row base+i holds the column numbers in events[offsets[i]:offsets[i+1]].
	// Wide blocks use wideEvents instead. Offsets and row numbers stay native.
	base       int
	offsets    []int
	events     []uint16
	wideEvents []int
	// outs holds the output column of each column of the block, slots the
	// one of each path and kind of the part for each output batch slot.
	outs  []*shred.Column
	slots [2][]*shred.Column
	// next is the slot of the next value of each column decoded by value.
	next []uint32
	// lazy holds the reader of each column read lazily, nil for the others,
	// taken from lazyBufs.
	lazy     []*lazyColumn
	lazyBufs []*lazyColumn
	lazyUsed int
	// pathMap gives the destination's id of each path of the part.
	pathMap    []uint32
	decodeJobs []int
	// firstBlock and endBlock bound the blocks of the part that the merge
	// may read. By path of the part: shareOf is the place of the path among
	// those the merge looks at, sharedVals the values that those blocks hold
	// as codes, plans the plan of the column that the output shares and
	// planSrc the number of the part's dictionary among its sources.
	firstBlock, endBlock        int
	prefetched, prefetchedGroup int
	started                     bool
	shareOf                     []int32
	sharedVals                  []uint64
	plans                       []*sharedPlan
	planSrc                     []int32
	// need holds, by path of the part, the codes of its dictionary that the
	// blocks to be merged hold, nil when the merge reads no codes of it or
	// all blocks of the part; the bitmaps are the first needs of needBufs.
	need     []vec.Bitmap
	needBufs []vec.Bitmap
	needs    int
	// sbuf holds the codes of each column of the block that the output
	// shares, nil for the others, taken from sbufs.
	sbuf  []*sharedBuf
	sbufs []sharedBuf
}

// densePlan is how the rows of a column without gaps reach the output.
type densePlan struct {
	col    *vec.Column
	out    *shred.Column
	lazy   *lazyColumn
	shared *sharedBuf
	colIdx int32
	mode   uint8
}

const (
	denseValues = iota // one value at a time
	denseInts
	denseFloats
	denseBytes
	denseLazy
	denseShared
)

// exhausted stands in for a cursor that gave its buffers back.
var exhausted = &mergeCursor{done: true}

// maxCursorBytes bounds the decoded columns a pooled cursor keeps.
const maxCursorBytes = 64 << 20

var cursorPool = mem.Pool[mergeCursor]{Reset: func(c *mergeCursor) bool {
	// Only the common representation stays in the pool. Refill bounds
	// it to maxWindowEvents even on a block with every column sparse.
	c.wideEvents = nil
	retained := 2*cap(c.events) + (bits.UintSize/8)*(cap(c.sparse)+cap(c.offsets))
	for _, bufs := range c.bufs {
		for _, col := range bufs {
			col.release()
			retained += col.Retained()
		}
	}
	if retained > maxCursorBytes {
		return false
	}
	c.blockView.Release()
	c.blk.Release()
	c.part, c.key, c.times, c.refs, c.done, c.state = nil, nil, nil, nil, false, cursorBound
	c.prefetched, c.prefetchedGroup, c.started = 0, -1, false
	clear(c.cols)
	c.blk.part, c.blk.data, c.blk.dir, c.blk.stats = nil, nil, nil, nil
	c.blk.space, c.blk.d, c.blk.noAhead = nil, nil, false
	clear(c.outs)
	clear(c.slots[0])
	clear(c.slots[1])
	clear(c.lazy)
	clear(c.plans)
	clear(c.sbuf)
	clear(c.need)
	for _, need := range c.needBufs {
		retained += 8 * cap(need)
	}
	if retained > maxCursorBytes {
		return false
	}
	for i := range c.sbufs {
		c.sbufs[i].plan = nil
		c.sbufs[i].mixed = false
		c.sbufs[i].srcs = c.sbufs[i].srcs[:0]
		c.sbufs[i].resData = c.sbufs[i].resData[:0]
		c.sbufs[i].resOffs = c.sbufs[i].resOffs[:0]
		retained += 4*(cap(c.sbufs[i].codes)+cap(c.sbufs[i].locals)+cap(c.sbufs[i].srcs)+cap(c.sbufs[i].resOffs)) + cap(c.sbufs[i].resData)
	}
	c.retained = int64(retained)
	for i := range c.dense {
		c.dense[i] = densePlan{}
	}
	c.dense = c.dense[:0]

	return retained <= maxCursorBytes
}}

// upperKey returns an encoded sort key that no row of block i comes after.
func (p *Part) upperKey(i int) []byte {
	if i+1 < len(p.firstKeys) {
		return p.firstKeys[i+1]
	}

	return p.lastKey
}

// advance moves the cursor to its next block without decoding it.
func (c *mergeCursor) advance(m *merger) {
	c.blockView.Release()
	c.blk.Release()
	c.blk.data = nil
	c.block++
	p := c.part
	if c.block >= c.endBlock || blockAtLeast(p, c.block, m.hi) {
		c.done = true

		return
	}
	c.state = cursorBound
	c.key = p.firstKeys[c.block]
	_, c.time, _ = p.BlockStats(c.block)
	if c.started {
		c.prefetch(m, m.cursorAheadBytes(), maxCursorAheadBlocks)
	}
}

func (m *merger) cursorAheadBytes() int {
	return min(maxCursorReadAhead, max(minCursorReadAhead, mergeReadAheadTotal/max(len(m.cursors), 1)))
}

func (m *merger) canCopy(src *Part) bool {
	wordIndexMatch := m.w.opts.NoTokenFilter ||
		(m.w.opts.NoWordIndex && !src.hasGroupWordIndex()) ||
		(!m.w.opts.NoWordIndex && (!src.NoWordIndex() || !src.HasStringColumns()))
	return wordIndexMatch &&
		(!src.HasBlobTier() || m.w.opts.BlobTier || m.w.opts.ZstdDict) &&
		m.w.copyZstdCompatible(src) && m.w.opts.Codec == CodecZstd &&
		(m.w.opts.NoTokenFilter || len(src.groups) > 0) &&
		(m.w.opts.Stored == nil || m.w.opts.Stored(src))
}

// prefetch keeps upcoming blocks of c in flight ahead of decoding or copying.
func (c *mergeCursor) prefetch(m *merger, targetBytes, maxBlocks int) {
	p := c.part
	if c.done || p == nil || p.readAhead == nil {
		return
	}
	from := max(c.prefetched, c.block)
	bytesAhead := 0
	for b := c.block; b < from; b++ {
		bytesAhead += p.BlockBytes(b)
	}
	blocksAhead := from - c.block
	to := from
	minBlocks := min(2, maxBlocks)
	for to < c.endBlock && blocksAhead < maxBlocks && (blocksAhead < minBlocks || bytesAhead < targetBytes) {
		if blockAtLeast(p, to, m.hi) {
			break
		}
		bytesAhead += p.BlockBytes(to)
		blocksAhead++
		to++
	}
	if to > from {
		p.AdviseBlocks(from, to)
		if !m.w.opts.NoTokenFilter && m.canCopy(p) {
			c.prefetchedGroup = p.AdviseFilterGroups(from, to, c.prefetchedGroup)
		}
		c.prefetched = to
	}
}

// mergeColumn is a decoded column whose string data lives in a pooled
// buffer.
type mergeColumn struct {
	vec.Column
	data *byteBuf
}

// fit makes Data a pooled buffer with room for n bytes and not much more.
func (c *mergeColumn) fit(n int) {
	if c.data != nil {
		if class := bufClass(cap(c.data.b)); cap(c.data.b) >= n && class <= bufClass(n)+2 {
			c.Data = c.data.b[:0]

			return
		}
		putBuf(c.data)
	}
	c.data = getBuf(n)
	c.Data = c.data.b[:0]
}

// release gives the pooled buffer back.
func (c *mergeColumn) release() {
	if c.data != nil {
		putBuf(c.data)
		c.data, c.Data = nil, nil
	}
}

// kindGroups is the number of groups of value kinds whose decoded columns
// fill the same buffers.
const kindGroups = 4

func kindGroup(kind vec.Kind) int {
	switch kind {
	case vec.KindString, vec.KindVariant:
		return 0
	case vec.KindInt:
		return 1
	case vec.KindFloat:
		return 2
	}

	return 3
}

// assign gives every column of the block a column to decode into that last
// held one of the same group of kinds, so that its buffers fit.
func (c *mergeCursor) assign() {
	c.cols = grow(c.cols, len(c.refs))
	var used [kindGroups]int
	for j := range c.refs {
		group := kindGroup(c.refs[j].Kind)
		if used[group] == len(c.bufs[group]) {
			c.bufs[group] = append(c.bufs[group], new(mergeColumn))
		}
		c.cols[j] = c.bufs[group][used[group]]
		used[group]++
	}
	// Columns the block has no use for hold no pooled buffer.
	for group, n := range used {
		for _, col := range c.bufs[group][n:] {
			col.release()
		}
	}
}

// decode reads column j of the block.
func (c *mergeCursor) decode(j int) error {
	return c.decodeWith(&c.blk, j)
}

func (c *mergeCursor) decodeWith(blk *Block, j int) error {
	ref, col := &c.refs[j], c.cols[j]
	if n := blk.dataSize(ref); n > 0 {
		col.fit(int(n))
	}
	// Key columns are read by row; the others only in row order.
	var err error
	if c.isKey[j] {
		err = blk.Decode(ref, &col.Column)
	} else {
		err = blk.DecodeValues(ref, &col.Column)
	}
	if col.data != nil && cap(col.Data) != cap(col.data.b) {
		// Decode had to replace the buffer, which is kept for the pool's sake.
		col.Data = append(col.data.b[:0], col.Data...)
	}

	return err
}

const maxDecodeBlockBytes = 8 << 20

var decodeBlockPool = mem.Pool[Block]{Reset: func(b *Block) bool {
	b.Release()
	b.part, b.data, b.dir, b.stats, b.cols, b.parsed = nil, nil, nil, nil, nil, nil
	b.space, b.d, b.noAhead = nil, nil, false
	d := &b.ownD
	d.pages.body = nil
	retained := cap(d.zbuf) + cap(d.page) + d.valid.Retained() +
		4*(cap(b.pos)+cap(d.vals)+cap(d.codes32)+cap(d.valueOffsets)+cap(d.pageOffsets)+
			cap(d.pages.values)+cap(d.pages.sizes)+cap(d.pages.crcs)) +
		8*cap(d.ints) + cap(d.codes8) + 2*cap(d.codes16)

	return retained <= maxDecodeBlockBytes
}}

// decodeKeys reads the columns that order the rows of the block and places
// the cursor on its first row inside the merged range, if it has one.
func (c *mergeCursor) decodeKeys(m *merger) error {
	p := c.part
	c.blockView.Release()
	if err := p.OpenBlock(c.block, &c.blk); err != nil {
		return err
	}
	if p.blocks == nil && c.blk.length > 0 {
		view, err := p.source.PinRange(c.blk.context(), int64(c.blk.start), int64(c.blk.length))
		if err != nil {
			return err
		}
		if uint64(len(view.Data)) != uint64(c.blk.length) {
			view.Release()

			return ErrCorrupt
		}
		c.blockView = view
		c.blk.data = view.Data
	}
	c.refs = c.blk.Columns()
	n := len(c.refs)
	c.assign()
	c.isKey = grow(c.isKey, n)
	for len(c.keyCols) < len(c.keyIDs) {
		c.keyCols = append(c.keyCols, nil)
	}
	for k := range c.keyCols {
		c.keyCols[k] = c.keyCols[k][:0]
	}
	c.times = nil
	for j := range c.refs {
		ref := &c.refs[j]
		// The row times come first; a later integer member at the time path
		// holds the value that they were taken from, not their nanoseconds.
		c.isKey[j] = ref.PathID == 0 && ref.Kind == vec.KindInt && c.times == nil
		if c.isKey[j] {
			c.times = &c.cols[j].Column
		}
		for k, id := range c.keyIDs {
			if id == ref.PathID {
				c.keyCols[k] = append(c.keyCols[k], j)
				c.isKey[j] = true
			}
		}
		if c.isKey[j] {
			if err := c.decode(j); err != nil {
				return err
			}
		}
	}
	if c.times == nil {
		return ErrCorrupt
	}

	c.buf, c.varKey = c.buf[:0], 0
	for k := range c.keyIDs {
		cols := c.keyCols[k]
		if len(cols) == 0 {
			c.buf = append(c.buf, 0)
		} else if col := &c.cols[cols[0]].Column; len(cols) == 1 && col.Valid == nil && col.Layout == vec.Const {
			c.buf = appendDecodedKey(c.buf, col, 0)
		} else {
			break
		}
		c.varKey = k + 1
	}
	c.constLen = len(c.buf)

	c.state = cursorKeys
	c.pos, c.end = 0, c.blk.Rows
	if _, minT, _ := p.BlockStats(c.block); !RowAtLeast(p.firstKeys[c.block], minT, m.lo) {
		c.pos = c.search(m, m.lo)
	}
	if blockMayReach(p, c.block, m.hi) {
		c.end = c.search(m, m.hi)
	}
	if c.pos < c.end {
		c.place()
	}

	return nil
}

// place makes key and time those of the row at pos.
func (c *mergeCursor) place() {
	c.buf = c.appendRowKey(c.buf[:c.constLen], c.pos)
	c.key, c.time = c.buf, c.times.Int(c.pos)
}

// appendRowKey appends the encoding of the key paths from varKey on at row.
func (c *mergeCursor) appendRowKey(dst []byte, row int) []byte {
	for k := c.varKey; k < len(c.keyIDs); k++ {
		dst = appendDecodedKey(dst, c.keyColumn(k, row), row)
	}

	return dst
}

// rowKey returns the encoded sort key of row, held in m.keyBuf.
func (c *mergeCursor) rowKey(m *merger, row int) []byte {
	m.keyBuf = c.appendRowKey(append(m.keyBuf[:0], c.buf[:c.constLen]...), row)

	return m.keyBuf
}

// keyColumn returns the column holding key k at row, or nil when the row
// has no value there; columns of one path are ordered by kind.
func (c *mergeCursor) keyColumn(k, row int) *vec.Column {
	for _, j := range c.keyCols[k] {
		if col := &c.cols[j].Column; col.IsValid(row) {
			return col
		}
	}

	return nil
}

// search returns the first row of the block whose (sort key, timestamp) is not
// below bound.
func (c *mergeCursor) search(m *merger, bound Bound) int {
	return sort.Search(c.blk.Rows, func(row int) bool {
		return RowAtLeast(c.rowKey(m, row), c.times.Int(row), bound)
	})
}

// decodeRows reads the columns that decodeKeys left out and plans how their
// values inside the merged range reach out.
func (c *mergeCursor) decodeRows(m *merger) error {
	out := m.out
	n := len(c.refs)
	c.outs = grow(c.outs, n)
	clear(c.outs)
	c.next = grow(c.next, n)
	c.lazy = grow(c.lazy, n)
	clear(c.lazy)
	c.lazyUsed = 0
	c.sbuf = grow(c.sbuf, n)
	clear(c.sbuf)
	for i := range c.dense {
		c.dense[i] = densePlan{}
	}
	c.dense = c.dense[:0]
	c.sparse = c.sparse[:0]
	c.offsets = c.offsets[:0]
	c.decodeJobs = c.decodeJobs[:0]
	acquireCore := m.w.opts.AcquireCore
	decodeBytes := 0
	for j := range c.refs {
		ref := &c.refs[j]
		if ref.PathID == 0 || c.isKey[j] {
			continue
		}
		if ref.Kind == vec.KindString && len(c.plans) > 0 && c.plans[ref.PathID] != nil {
			var err error
			if c.sbuf[j], err = c.decodeShared(j, c.plans[ref.PathID]); err != nil {
				return err
			}

			continue
		}
		lazy, err := c.openLazy(j)
		if err != nil {
			return err
		}
		if lazy {
			continue
		}
		if acquireCore != nil && ref.enc != encTimed && ref.enc != encTime && ref.enc != encShared && ref.length >= 64<<10 {
			c.decodeJobs = append(c.decodeJobs, j)
			decodeBytes += int(ref.length)

			continue
		}
		if err := c.decode(j); err != nil {
			return err
		}
	}
	if len(c.decodeJobs) > 0 {
		if err := c.runDecodeJobs(acquireCore, decodeBytes); err != nil {
			return err
		}
	}
	slots := c.slotsFor(m.outIdx)
	for j := range c.refs {
		ref := &c.refs[j]
		if ref.PathID == 0 {
			continue
		}
		col := &c.cols[j].Column
		slot := int(ref.PathID)*kindSlots + int(ref.Kind)
		oc := slots[slot]
		if oc == nil {
			oc = out.Col(c.part.paths[ref.PathID], ref.Kind)
			slots[slot] = oc
		}
		c.outs[j] = oc
		if col.Valid == nil {
			plan := densePlan{col: col, out: oc, lazy: c.lazy[j], shared: c.sbuf[j], colIdx: int32(j)}
			switch {
			case plan.shared != nil:
				plan.mode = denseShared
			case plan.lazy != nil:
				plan.mode = denseLazy
			case col.Layout != vec.Flat:
			case col.Kind == vec.KindInt:
				plan.mode = denseInts
			case col.Kind == vec.KindFloat:
				plan.mode = denseFloats
			case col.Kind == vec.KindString || col.Kind == vec.KindVariant:
				plan.mode = denseBytes
			}
			c.dense = append(c.dense, plan)

			continue
		}
		c.sparse = append(c.sparse, j)
		if !c.isKey[j] {
			c.next[j] = uint32(col.Valid.Rank(c.pos))
		}
	}
	c.state = cursorRows

	return nil
}

func (c *mergeCursor) slotsFor(idx uint8) []*shred.Column {
	need := len(c.part.paths) * kindSlots
	if len(c.slots[idx]) < need {
		c.slots[idx] = grow(c.slots[idx], need)
		clear(c.slots[idx])
	}

	return c.slots[idx]
}

// bindOut repoints c's cached output column pointers to m.out after the
// merger switches output batch slots.
func (c *mergeCursor) bindOut(m *merger) {
	out := m.out
	slots := c.slotsFor(m.outIdx)
	for j := range c.refs {
		ref := &c.refs[j]
		if ref.PathID == 0 {
			continue
		}
		slot := int(ref.PathID)*kindSlots + int(ref.Kind)
		oc := slots[slot]
		if oc == nil {
			oc = out.Col(c.part.paths[ref.PathID], ref.Kind)
			slots[slot] = oc
		}
		c.outs[j] = oc
	}
	for i := range c.dense {
		c.dense[i].out = c.outs[c.dense[i].colIdx]
	}
}

func (c *mergeCursor) runDecodeJobs(acquireCore func() (func(), bool), decodeBytes int) error {
	jobs := c.decodeJobs
	var releases [7]func()
	acquired := 0
	if len(jobs) >= 2 && decodeBytes >= 256<<10 && acquireCore != nil {
		want := min(len(jobs)-1, max(1, decodeBytes/(256<<10)), len(releases))
		for acquired < want {
			rel, ok := acquireCore()
			if !ok {
				break
			}
			releases[acquired] = rel
			acquired++
		}
	}
	if acquired == 0 {
		for _, j := range jobs {
			if err := c.decode(j); err != nil {
				return err
			}
		}

		return nil
	}
	releaseAll := func() {
		for i := range acquired {
			if releases[i] != nil {
				releases[i]()
				releases[i] = nil
			}
		}
	}
	defer releaseAll()

	slices.SortFunc(jobs, func(a, b int) int {
		if d := cmp.Compare(c.refs[b].length, c.refs[a].length); d != 0 {
			return d
		}

		return cmp.Compare(a, b)
	})
	numWorkers := 1 + acquired
	var blks [16]*Block
	blks[0] = &c.blk
	for k := 1; k < numWorkers; k++ {
		wb := decodeBlockPool.Get()
		wb.Rows, wb.MinTime, wb.MaxTime = c.blk.Rows, c.blk.MinTime, c.blk.MaxTime
		wb.part, wb.index, wb.start, wb.length = c.blk.part, c.blk.index, c.blk.start, c.blk.length
		wb.data, wb.dir, wb.stats = c.blk.data, c.blk.dir, c.blk.stats
		wb.slot, wb.noAhead = c.blk.slot, true
		wb.d = &wb.ownD
		blks[k] = wb
	}
	defer func() {
		for k := 1; k < numWorkers; k++ {
			if blks[k] != nil {
				decodeBlockPool.Put(blks[k])
			}
		}
	}()

	var next atomic.Int32
	var firstErr atomic.Pointer[error]
	work := func(workerID int) {
		wb := blks[workerID]
		for {
			if firstErr.Load() != nil {
				return
			}
			pos := int(next.Add(1)) - 1
			if pos >= len(jobs) {
				return
			}
			if err := c.decodeWith(wb, jobs[pos]); err != nil {
				errCopy := err
				firstErr.CompareAndSwap(nil, &errCopy)

				return
			}
		}
	}
	var wg sync.WaitGroup
	var panics panicerr.Group
	for k := 1; k < numWorkers; k++ {
		id := k
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer panics.Recover(nil)
			work(id)
		}()
	}
	work(0)
	wg.Wait()
	releaseAll()
	if err := panics.Err(); err != nil {
		panic(err)
	}
	if p := firstErr.Load(); p != nil {
		return *p
	}

	return nil
}

// Bound the working set on both tall and wide blocks. At least one row
// has to fit, even on a block wider than the event budget.
const (
	eventWindowRows = 2048
	maxWindowEvents = 1 << 20
)

// refill counts values by row, then walks the same bits to place column
// numbers in row order. This avoids buffering an unsorted copy. A column's
// next value slot carries over from the previous window.
func (c *mergeCursor) refill(a int) {
	n := min(c.end-a, eventWindowRows, max(1, maxWindowEvents/len(c.sparse)))
	c.base = a
	c.offsets = grow(c.offsets, n+1)
	clear(c.offsets)
	at := c.offsets[1:]
	end := a + n
	for _, j := range c.sparse {
		valid := c.cols[j].Valid
		for word := a >> 6; word<<6 < end; word++ {
			for w := windowWord(valid, word, a, end); w != 0; w &= w - 1 {
				at[word<<6+bits.TrailingZeros64(w)-a]++
			}
		}
	}
	total := 0
	for i, count := range at {
		at[i], total = total, total+count
	}
	// The last sparse column has the highest physical ordinal. A block
	// can have many physical columns even if it has few sparse columns.
	if c.sparse[len(c.sparse)-1] < 1<<16 {
		c.events = scatterEvents(c, c.events, at, a, end, total)
		c.wideEvents = nil
	} else {
		c.wideEvents = scatterEvents(c, c.wideEvents, at, a, end, total)
	}
}

// scatterEvents advances each row's starting offset to its exclusive end.
func scatterEvents[T uint16 | int](c *mergeCursor, events []T, at []int, a, end, total int) []T {
	// Leave room for small changes in density between successive windows.
	if cap(events) < total {
		size := min(maxWindowEvents, cap(events)+cap(events)/4)
		events = make([]T, total, max(total, size))
	} else {
		events = events[:total]
	}
	for _, j := range c.sparse {
		valid := c.cols[j].Valid
		for word := a >> 6; word<<6 < end; word++ {
			for w := windowWord(valid, word, a, end); w != 0; w &= w - 1 {
				r := word<<6 + bits.TrailingZeros64(w) - a
				events[at[r]] = T(j)
				at[r]++
			}
		}
	}

	return events
}

func windowWord(valid vec.Bitmap, word, a, end int) uint64 {
	w := valid[word]
	if word<<6 < a {
		w &= ^uint64(0) << (uint(a) & 63)
	}
	if limit := (word + 1) << 6; limit > end {
		w &= ^uint64(0) >> (uint(limit-end) & 63)
	}

	return w
}

// raw returns the input size of the next n rows the cursor writes, the
// share of its part's that they are of its rows.
func (c *mergeCursor) raw(n int) int {
	p := c.part
	share := func(rows uint64) uint64 {
		hi, lo := bits.Mul64(p.RawBytes, min(rows, p.Rows))
		q, _ := bits.Div64(hi, lo, p.Rows)

		return q
	}
	before := share(c.taken)
	c.taken += uint64(n)

	return int(share(c.taken) - before)
}

// emit appends the next n rows of the cursor to the output block.
func (c *mergeCursor) emit(m *merger, n int) error {
	out := m.out
	if c.state != cursorRows {
		if err := c.decodeRows(m); err != nil {
			return err
		}
	}
	a, o := c.pos, out.Rows
	for i := range c.dense {
		p := &c.dense[i]
		col, oc := p.col, p.out
		switch p.mode {
		case denseInts:
			oc.AppendInts(o, col.Ints[a:a+n])
		case denseFloats:
			oc.AppendFloats(o, col.Floats[a:a+n])
		case denseBytes:
			oc.AppendByteRun(o, col.Data, col.Offsets[a:a+n+1])
		case denseLazy:
			p.lazy.put(oc, a, o, n)
		case denseShared:
			sb := p.shared
			sb.plan.putBuf(sb, a, n)
			oc.AppendPlaces(o, n)
		default:
			for i := 0; i < n; i++ {
				copyValue(oc, col, a+i, o+i)
			}
		}
	}
	if len(c.sparse) != 0 {
		for row := a; row < a+n; {
			if len(c.offsets) == 0 || row == c.base+len(c.offsets)-1 {
				c.refill(row)
			}
			end := min(a+n, c.base+len(c.offsets)-1)
			if c.wideEvents == nil {
				emitEvents(c, c.events, row, end, o-a)
			} else {
				emitEvents(c, c.wideEvents, row, end, o-a)
			}
			row = end
		}
	}
	if c.times.Layout == vec.Flat {
		out.AppendRows(c.times.Ints[a:a+n], c.raw(n))
	} else {
		m.times = m.times[:0]
		for i := 0; i < n; i++ {
			m.times = append(m.times, c.times.Ints[0])
		}
		out.AppendRows(m.times, c.raw(n))
	}

	return nil
}

func emitEvents[T uint16 | int](c *mergeCursor, events []T, start, end, shift int) {
	for row := start; row < end; row++ {
		i := row - c.base
		for _, id := range events[c.offsets[i]:c.offsets[i+1]] {
			j := int(id)
			at := row
			if !c.isKey[j] {
				at = int(c.next[j])
				c.next[j]++
			}
			if l := c.lazy[j]; l != nil {
				l.put(c.outs[j], at, row+shift, 1)

				continue
			}
			if sb := c.sbuf[j]; sb != nil {
				sb.plan.putBuf(sb, at, 1)
				c.outs[j].AppendNull(row + shift)

				continue
			}
			copyValue(c.outs[j], &c.cols[j].Column, at, row+shift)
		}
	}
}

func copyValue(oc *shred.Column, col *vec.Column, row, to int) {
	switch col.Kind {
	case vec.KindNull:
		oc.AppendNull(to)
	case vec.KindBool:
		oc.AppendBool(to, col.Bool(row))
	case vec.KindInt:
		oc.AppendInt(to, col.Int(row))
	case vec.KindFloat:
		oc.AppendFloat(to, col.Float(row))
	default:
		oc.AppendBytes(to, col.Bytes(row))
	}
}

// less orders the rows two cursors stand on by sort key, time and source,
// with exhausted cursors last; it matches the order shred.Batch.SortBy
// gives rows of one batch.
func (m *merger) less(a, b int32) bool {
	ca, cb := m.cursors[a], m.cursors[b]
	if ca.done || cb.done {
		return !ca.done
	}
	if d := bytes.Compare(ca.key, cb.key); d != 0 {
		return d < 0
	}
	if ca.time != cb.time {
		return ca.time < cb.time
	}

	return ca.src < cb.src
}

// build plays the whole tournament.
func (m *merger) build() {
	k := len(m.cursors)
	m.tree = grow(m.tree, max(k, 1))
	m.winners = grow(m.winners, 2*k)
	for i := 0; i < k; i++ {
		m.winners[k+i] = int32(i)
	}
	for n := k - 1; n >= 1; n-- {
		a, b := m.winners[2*n], m.winners[2*n+1]
		if m.less(b, a) {
			a, b = b, a
		}
		m.winners[n], m.tree[n] = a, b
	}
	m.tree[0] = 0
	if k > 1 {
		m.tree[0] = m.winners[1]
	}
}

// replay plays the matches of cursor i again after its row changed.
func (m *merger) replay(i int32) {
	winner := i
	for n := (int(i) + len(m.cursors)) / 2; n >= 1; n /= 2 {
		if m.less(m.tree[n], winner) {
			m.tree[n], winner = winner, m.tree[n]
		}
	}
	m.tree[0] = winner
}

// challenger returns the cursor that comes first among the others when
// cursor i holds the first row, or nil when the others are exhausted.
func (m *merger) challenger(i int32) *mergeCursor {
	best := int32(-1)
	for n := (int(i) + len(m.cursors)) / 2; n >= 1; n /= 2 {
		if l := m.tree[n]; !m.cursors[l].done && (best < 0 || m.less(l, best)) {
			best = l
		}
	}
	if best < 0 {
		return nil
	}

	return m.cursors[best]
}

// runBefore returns how many of the next limit rows of c come before the
// row other stands on, given that the first one does.
func (c *mergeCursor) runBefore(m *merger, other *mergeCursor, limit int) int {
	before := func(i int) bool {
		row := c.pos + i
		if d := bytes.Compare(c.rowKey(m, row), other.key); d != 0 {
			return d < 0
		}
		if t := c.times.Int(row); t != other.time {
			return t < other.time
		}

		return c.src < other.src
	}
	// Rows up to lo come before other; the row at hi, if it has one, does not.
	lo, hi := 0, 1
	for hi < limit && before(hi) {
		lo, hi = hi, 2*hi+1
	}
	hi = min(hi, limit)
	for lo+1 < hi {
		if mid := int(uint(lo+hi) >> 1); before(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}

	return hi
}

// advance moves cursor i to its next block and lets go of it after its last.
func (m *merger) advance(i int32, c *mergeCursor) {
	c.advance(m)
	if c.done {
		m.cursors[i] = exhausted
		cursorPool.Put(c)
	}
}

// finishCursor releases cursor i after it reaches m.hi inside a block.
func (m *merger) finishCursor(i int32, c *mergeCursor) {
	c.done = true
	m.cursors[i] = exhausted
	cursorPool.Put(c)
}

func (m *merger) run() error {
	m.build()
	streak := int32(-1)
	for len(m.cursors) > 0 {
		if m.limit != nil && m.limit.pending.Load() {
			m.limit.take(m.lower)
			streak = -1
		}
		wi := m.tree[0]
		c := m.cursors[wi]
		if c.done {
			break
		}
		if c.state == cursorBound {
			streak = -1
			c.started = true
			c.prefetch(m, m.cursorAheadBytes(), maxCursorAheadBlocks)
			copied, err := m.copyBlock(wi, c)
			if err != nil {
				return err
			}
			if !copied {
				if err := c.decodeKeys(m); err != nil {
					return err
				}
			}
			if copied {
				m.advance(wi, c)
			} else if c.pos == c.end {
				if c.end < c.blk.Rows {
					m.finishCursor(wi, c)
				} else {
					m.advance(wi, c)
				}
			}
			m.replay(wi)

			continue
		}
		n := 1
		// A cursor that comes first twice in a row is likely on a run.
		if limit := min(c.end-c.pos, m.blockRows-m.out.Rows); wi == streak && limit > 1 {
			if other := m.challenger(wi); other != nil {
				n = c.runBefore(m, other, limit)
			} else {
				n = limit
			}
		}
		streak = wi
		if m.lastSrc[m.outIdx] != wi {
			m.lastSrc[m.outIdx] = wi
			m.srcSwitches[m.outIdx]++
		}
		if err := c.emit(m, n); err != nil {
			return err
		}
		c.pos += n
		if c.pos == c.end {
			if c.end < c.blk.Rows {
				m.finishCursor(wi, c)
			} else {
				m.advance(wi, c)
			}
		} else {
			c.place()
		}
		m.replay(wi)
		if m.out.Rows >= m.flushAt {
			if err := m.onFlushThreshold(); err != nil {
				return err
			}
		}
	}
	if err := m.flushAll(); err != nil {
		return err
	}

	return m.settleLastKey()
}

func (m *merger) getBatch() *shred.Batch {
	b := shred.Get(shred.Options{})
	// The batch and cursor pools also serve much wider merges. Do not
	// carry their buffers into a smaller reservation.
	if m.w.opts.MergeBytes > 0 && int64(b.Retained()) > m.w.opts.MergeBytes/3 {
		b = shred.NewBatch(shred.Options{})
	}

	return b
}

func (m *merger) resetBatch(idx uint8) {
	m.lastSrc[idx] = -1
	m.srcSwitches[idx] = 0
	b := m.outs[idx]
	hadCols := len(b.Columns())
	b.Reset()
	if hadCols > 0 && len(b.Columns()) == 0 {
		for _, c := range m.cursors {
			if c == exhausted {
				continue
			}
			clear(c.slots[idx])
			if idx == m.outIdx && c.state == cursorRows {
				c.bindOut(m)
			}
		}
	}
}

// sameEdgeKeys reports whether the first and last row of b share the same
// encoded sort key, using buf as scratch.
func sameEdgeKeys(b *shred.Batch, sortKey []string, buf *[]byte) bool {
	if b.Rows <= 1 {
		return true
	}
	first := AppendRowKey((*buf)[:0], b, sortKey, 0)
	n := len(first)
	both := AppendRowKey(first, b, sortKey, b.Rows-1)
	*buf = both

	return bytes.Equal(both[:n], both[n:])
}

func (m *merger) writeBatch(b *shred.Batch, switches int) error {
	if b.Rows < m.blockRows/2 {
		m.short++
	}
	m.blocks++
	// The key statistics of the block compare its first row with the last
	// row written, which a copied block left as a bound.
	if err := m.settleLastKey(); err != nil {
		return err
	}
	m.copied = nil
	m.lastTime = b.Times[b.Rows-1]
	// A non-final merge block that interleaved rows from multiple runs across
	// distinct sort keys will fail copyBlock's key-range check in later merges.
	m.w.fastWordIndex = m.w.opts.Intermediate && switches > 2 && len(m.w.opts.SortKey) > 0 &&
		!sameEdgeKeys(b, m.w.opts.SortKey, &m.keyBuf)
	// Pooled output batches retain paths from unrelated merges. Their
	// discovery order must not decide path IDs or physical column order.
	b.SortColumns()
	err := m.w.WriteBatch(b)
	m.w.fastWordIndex = false
	if m.limit != nil {
		m.limit.rows.Add(int64(b.Rows))
	}

	return err
}

func (m *merger) onFlushThreshold() error {
	if m.held != nil {
		if err := m.flushHeld(); err != nil {
			return err
		}
	}
	if m.out.Rows < m.blockRows {
		return nil
	}
	if m.minTail >= 2 && !m.cursors[m.tree[0]].done && !m.safeToFlush() {
		m.holdOut()

		return nil
	}

	return m.flushOut()
}

// safeToFlush reports whether at least m.minTail decoded rows are guaranteed
// to be emitted before the merge ends or any cursor can copy a block verbatim.
// When true, m.out can be flushed immediately while hot in cache without
// holding a second output batch.
func (m *merger) safeToFlush() bool {
	need := m.minTail
	if !m.mayCopy {
		return m.guaranteedRows(need) >= need
	}
	// Find the smallest upperKey among all blocks that any cursor could reach
	// and copy before emitting need decoded rows of its own.
	var minUpper []byte
	var minUpperTime int64
	hasCopy := false
	minUpperHomog := false
	for _, c := range m.cursors {
		if c.done || !m.canCopy(c.part) {
			continue
		}
		var b int
		if c.state == cursorBound {
			b = c.block
		} else {
			if c.end-c.pos >= need {
				continue
			}
			b = c.block + 1
		}
		if b >= c.endBlock {
			continue
		}
		upper := c.part.upperKey(b)
		homog := bytes.Equal(c.part.firstKeys[b], upper)
		var maxT int64
		if homog {
			_, _, maxT = c.part.BlockStats(b)
		}
		if !hasCopy {
			hasCopy, minUpper, minUpperHomog, minUpperTime = true, upper, homog, maxT
			continue
		}
		d := bytes.Compare(upper, minUpper)
		if d < 0 {
			minUpper, minUpperHomog, minUpperTime = upper, homog, maxT
		} else if d == 0 {
			if !homog || !minUpperHomog {
				minUpperHomog = false
			} else if maxT < minUpperTime {
				minUpperTime = maxT
			}
		}
	}
	if !hasCopy {
		return m.guaranteedRows(need) >= need
	}
	// No block with upperKey >= minUpper can be copied while any cursor still
	// has a decoded row strictly below minUpper (or at minUpper with an earlier
	// time when every competing block at minUpper is homogeneous on minUpper).
	total := 0
	for _, c := range m.cursors {
		if c.done || c.state == cursorBound {
			continue
		}
		rem := c.end - c.pos
		if rem <= 0 {
			continue
		}
		d := bytes.Compare(c.key, minUpper)
		if d > 0 || (d == 0 && (!minUpperHomog || c.time >= minUpperTime)) {
			continue
		}
		want := need - total
		if u := bytes.Compare(c.part.upperKey(c.block), minUpper); u < 0 {
			total += rem
			if total >= need {
				return true
			}

			continue
		}
		if rem >= want {
			row := c.pos + want - 1
			if cmp := bytes.Compare(c.rowKey(m, row), minUpper); cmp < 0 || (cmp == 0 && minUpperHomog && c.times.Int(row) < minUpperTime) {
				return true
			}
		}
		lo, hi := 0, min(rem, want)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			row := c.pos + mid
			cmp := bytes.Compare(c.rowKey(m, row), minUpper)
			if cmp < 0 || (cmp == 0 && minUpperHomog && c.times.Int(row) < minUpperTime) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		total += lo
		if total >= need {
			return true
		}
	}

	return false
}

func (m *merger) guaranteedRows(need int) int {
	total := 0
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		b := c.block
		if c.state != cursorBound {
			total += c.end - c.pos
			if total >= need {
				return total
			}
			b++
		}
		p := c.part
		for ; b < c.endBlock; b++ {
			rows, minT, _ := p.BlockStats(b)
			if !RowAtLeast(p.firstKeys[b], minT, m.lo) || blockMayReach(p, b, m.hi) {
				continue
			}
			total += rows
			if total >= need {
				return total
			}
		}
	}

	return total
}

// holdOut keeps the full active output batch back while the next block fills
// so that a short tail (< blockRows/4) can be balanced with it into two
// nearly equal blocks.
func (m *merger) holdOut() {
	other := m.outIdx ^ 1
	if m.outs[other] == nil {
		m.outs[other] = m.getBatch()
	}
	m.held = m.out
	m.outIdx = other
	m.out = m.outs[other]
	m.flushAt = m.minTail
	for _, c := range m.cursors {
		if !c.done && c.state == cursorRows {
			c.bindOut(m)
		}
	}
	for _, sp := range m.activePlans {
		sp.sharedBlock, sp.held = sp.held, sp.sharedBlock
		if cap(sp.block) < m.blockRows {
			sp.block = grow(sp.block, m.blockRows)[:0]
			sp.local = grow(sp.local, m.blockRows)[:0]
			sp.from = grow(sp.from, m.blockRows)[:0]
		}
	}
}

// flushOut writes the active output batch as one block and resets it.
func (m *merger) flushOut() error {
	err := m.writeBatch(m.out, m.srcSwitches[m.outIdx])
	m.resetBatch(m.outIdx)

	return err
}

// flushHeld writes the held full block without disturbing any rows already
// gathered in m.out.
func (m *merger) flushHeld() error {
	for _, sp := range m.activePlans {
		sp.sharedBlock, sp.held = sp.held, sp.sharedBlock
	}
	err := m.writeBatch(m.held, m.srcSwitches[m.outIdx^1])
	for _, sp := range m.activePlans {
		sp.sharedBlock, sp.held = sp.held, sp.sharedBlock
	}
	m.resetBatch(m.outIdx ^ 1)
	m.held = nil
	m.flushAt = m.blockRows

	return err
}

type sharedSplit struct {
	sp       *sharedPlan
	pending  sharedBlock
	k1       int
	r1       int
	runIdx   int
	runRem   int32
	origRunN int32
}

// flushBalanced writes m.held (full block) and m.out (short tail < blockRows/4)
// as two blocks of about equal size: (H+R)/2 and H+R - (H+R)/2.
func (m *merger) flushBalanced() error {
	first := (m.held.Rows + m.out.Rows) / 2
	var splitsBuf [16]sharedSplit
	splits := splitsBuf[:0]
	for _, sp := range m.activePlans {
		k1 := 0
		if c := m.held.Lookup(sp.path, vec.KindString); c != nil && c.Count > 0 {
			if c.Sparse {
				k1 = sort.Search(len(c.RowIDs), func(i int) bool { return c.RowIDs[i] >= uint32(first) })
			} else {
				k1 = min(first, c.Count)
			}
		}
		if k1 > len(sp.held.block) {
			k1 = len(sp.held.block)
		}
		r1 := 0
		if len(sp.held.resOffs) > 1 {
			sentinel := uint32(sp.codes)
			for _, code := range sp.held.block[:k1] {
				if code == sentinel {
					r1++
				}
			}
		}
		runIdx, rem := 0, k1
		var runRem, origRunN int32
		var headFrom []fromRun
		if k1 > 0 {
			for runIdx < len(sp.held.from) && rem > int(sp.held.from[runIdx].n) {
				rem -= int(sp.held.from[runIdx].n)
				runIdx++
			}
			if runIdx < len(sp.held.from) {
				origRunN = sp.held.from[runIdx].n
				runRem = origRunN - int32(rem)
				sp.held.from[runIdx].n = int32(rem)
				headFrom = sp.held.from[:runIdx+1]
			}
		}
		splits = append(splits, sharedSplit{
			sp:       sp,
			pending:  sp.sharedBlock,
			k1:       k1,
			r1:       r1,
			runIdx:   runIdx,
			runRem:   runRem,
			origRunN: origRunN,
		})
		sp.block = sp.held.block[:k1]
		sp.local = sp.held.local[:k1]
		sp.from = headFrom
		if r1 > 0 {
			sp.resOffs = sp.held.resOffs[:r1+1]
			sp.resData = sp.held.resData[:sp.held.resOffs[r1]]
		} else {
			sp.resOffs = nil
			sp.resData = nil
		}
	}

	heldSwitches := m.srcSwitches[m.outIdx^1]
	tailSwitches := heldSwitches + m.srcSwitches[m.outIdx]
	err := m.held.SplitHead(first, func(head *shred.Batch) error {
		return m.writeBatch(head, heldSwitches)
	})
	if err != nil {
		for i := range splits {
			st := &splits[i]
			st.sp.sharedBlock.reset()
			st.sp.held.reset()
		}
		m.resetBatch(m.outIdx ^ 1)
		m.resetBatch(m.outIdx)
		m.held = nil
		m.flushAt = m.blockRows

		return err
	}

	m.out.CopyRows(m.held, 0, m.out.Rows)
	for i := range splits {
		st := &splits[i]
		sp := st.sp
		held := &sp.held
		pend := &st.pending
		if st.k1 > 0 && st.runIdx < len(held.from) {
			held.from[st.runIdx].n = st.origRunN
		}
		k2 := len(held.block) - st.k1
		copy(held.block[:k2], held.block[st.k1:])
		held.block = append(held.block[:k2], pend.block...)
		copy(held.local[:k2], held.local[st.k1:])
		held.local = append(held.local[:k2], pend.local...)

		outFrom := held.from[:0]
		if k2 > 0 {
			if st.k1 == 0 {
				outFrom = held.from
			} else if st.runRem > 0 {
				held.from[0] = fromRun{src: held.from[st.runIdx].src, n: st.runRem}
				copy(held.from[1:], held.from[st.runIdx+1:])
				outFrom = held.from[:len(held.from)-st.runIdx]
			} else {
				nRuns := len(held.from) - (st.runIdx + 1)
				copy(held.from[:nRuns], held.from[st.runIdx+1:])
				outFrom = held.from[:nRuns]
			}
		}
		for _, r := range pend.from {
			if k := len(outFrom) - 1; k >= 0 && outFrom[k].src == r.src {
				outFrom[k].n += r.n
			} else {
				outFrom = append(outFrom, r)
			}
		}
		held.from = outFrom

		rHeld := 0
		if len(held.resOffs) > 1 {
			rHeld = len(held.resOffs) - 1
		}
		r2 := rHeld - st.r1
		if r2 > 0 {
			off0 := held.resOffs[st.r1]
			endOff := held.resOffs[rHeld]
			dataLen := endOff - off0
			copy(held.resData[:dataLen], held.resData[off0:endOff])
			held.resData = held.resData[:dataLen]
			held.resOffs[0] = 0
			for j := 1; j <= r2; j++ {
				held.resOffs[j] = held.resOffs[st.r1+j] - off0
			}
			held.resOffs = held.resOffs[:r2+1]
		} else {
			held.resData = held.resData[:0]
			held.resOffs = held.resOffs[:0]
		}
		if len(pend.resOffs) > 1 {
			if len(held.resOffs) == 0 {
				held.resOffs = append(held.resOffs, 0)
			}
			shift := uint32(len(held.resData))
			held.resData = append(held.resData, pend.resData...)
			for j := 1; j < len(pend.resOffs); j++ {
				held.resOffs = append(held.resOffs, pend.resOffs[j]+shift)
			}
		}

		pend.reset()
		sp.sharedBlock = *held
		*held = *pend
	}

	err = m.writeBatch(m.held, tailSwitches)
	m.resetBatch(m.outIdx ^ 1)
	m.resetBatch(m.outIdx)
	m.held = nil
	m.flushAt = m.blockRows

	return err
}

func (m *merger) flushAll() error {
	if m.held != nil {
		if m.out.Rows > 0 && m.out.Rows < m.minTail {
			return m.flushBalanced()
		}
		if err := m.flushHeld(); err != nil {
			return err
		}
	}
	if m.out.Rows > 0 {
		return m.flushOut()
	}

	return nil
}

func (m *merger) lastBatch() *shred.Batch {
	if m.out.Rows > 0 {
		return m.out
	}
	if m.held != nil && m.held.Rows > 0 {
		return m.held
	}

	return nil
}

// lower makes bound the upper bound of the merge when no row at or above it
// has been taken yet, and reports whether it did.
func (m *merger) lower(bound Bound) bool {
	if bound.Empty() || (!m.hi.Empty() && bound.Compare(m.hi) >= 0) || (!m.lo.Empty() && bound.Compare(m.lo) <= 0) {
		return false
	}
	// A copied block leaves a bound on its last key and timestamp, which is as good.
	lastKey, lastTime := m.w.lastKey, m.lastTime
	hasRows := m.w.rows > 0
	if last := m.lastBatch(); last != nil {
		m.keyBuf = AppendRowKey(m.keyBuf[:0], last, m.w.opts.SortKey, last.Rows-1)
		lastKey, lastTime = m.keyBuf, last.Times[last.Rows-1]
		hasRows = true
	}
	if hasRows && RowAtLeast(lastKey, lastTime, bound) {
		return false
	}
	m.hi = bound
	for i, c := range m.cursors {
		if c.done {
			continue
		}
		_, end := c.part.BlocksInBounds(m.lo, bound)
		c.endBlock = min(c.endBlock, max(c.block, end))
		if c.state != cursorBound && blockMayReach(c.part, c.block, bound) {
			// Every row before pos is below bound, so the end stays at or
			// after it.
			c.end = max(c.pos, c.search(m, bound))
		}
		switch {
		case c.state == cursorBound && (c.block >= c.endBlock || blockAtLeast(c.part, c.block, bound)):
			m.finishCursor(int32(i), c)
		case c.state != cursorBound && c.pos == c.end:
			if c.end < c.blk.Rows {
				m.finishCursor(int32(i), c)
			} else {
				m.advance(int32(i), c)
			}
		}
	}
	m.build()

	return true
}

// copyBlock writes the block a cursor stands before as it is stored, when
// every row of it lies inside the merged range and before the rows of the
// other cursors, and reports whether it did.
func (m *merger) copyBlock(wi int32, c *mergeCursor) (bool, error) {
	p, b := c.part, c.block
	rows, minTime, maxTime := p.BlockStats(b)
	if rows > m.blockRows || !m.w.copies(p, b) {
		return false, nil
	}
	first, upper := p.firstKeys[b], p.upperKey(b)
	if !RowAtLeast(first, minTime, m.lo) || blockMayReach(p, b, m.hi) {
		return false, nil
	}
	if other := m.challenger(wi); other != nil {
		switch d := bytes.Compare(upper, other.key); {
		case d > 0:
			return false, nil
		case d == 0:
			// Rows that share the key of the other cursor's row precede it
			// only by time and source.
			if !bytes.Equal(first, upper) || maxTime > other.time || (maxTime == other.time && c.src > other.src) {
				return false, nil
			}
		}
	}
	// Short blocks stay under one in four, so that copying cannot cut a
	// part into slivers; the rows before the first copied block do not
	// count, since a range begins inside a block of most sources.
	half, short, written := m.blockRows/2, 0, 1
	if rows < half {
		short++
	}
	switch {
	case m.held != nil && m.out.Rows > 0 && m.out.Rows < m.minTail:
		written += 2
	default:
		if m.held != nil {
			written++
		}
		if m.out.Rows > 0 {
			written++
			if m.out.Rows < half && (m.blocks > 0 || m.held != nil) {
				short++
			}
		}
	}
	if short > 0 && shortShare*(m.short+short) > m.blocks+written {
		return false, nil
	}
	if err := m.flushAll(); err != nil {
		return false, err
	}
	follows := m.copied == p && m.copiedBlock == b-1
	if !follows {
		if err := m.settleLastKey(); err != nil {
			return false, err
		}
	}
	if err := m.w.copyBlock(p, b, c.pathMap, c.raw(rows), follows); err != nil {
		return false, err
	}
	m.blocks++
	if rows < half {
		m.short++
	}
	if m.limit != nil {
		m.limit.rows.Add(int64(rows))
	}
	m.copied, m.copiedBlock, m.lastTime = p, b, maxTime

	return true, nil
}

// settleLastKey gives the writer the sort key of its last row when the last
// block was copied without being decoded.
func (m *merger) settleLastKey() error {
	p, b := m.copied, m.copiedBlock
	if p == nil {
		return nil
	}
	if b == p.NumBlocks()-1 {
		m.w.lastKey = append(m.w.lastKey[:0], p.lastKey...)

		return nil
	}
	if err := p.OpenBlock(b, &m.last); err != nil {
		return err
	}
	key := m.w.lastKey[:0]
	row := m.last.Rows - 1
	for _, path := range m.w.opts.SortKey {
		var found *vec.Column
		if id, ok := p.PathID(path); ok {
			refs := m.last.Path(id)
			for len(m.lastCols) < len(refs) {
				m.lastCols = append(m.lastCols, vec.Column{})
			}
			for j := range refs {
				col := &m.lastCols[j]
				if err := m.last.Decode(&refs[j], col); err != nil {
					return err
				}
				if col.IsValid(row) {
					found = col

					break
				}
			}
		}
		key = appendDecodedKey(key, found, row)
	}
	m.w.lastKey = key

	return nil
}
