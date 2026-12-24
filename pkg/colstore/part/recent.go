package part

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A compacted keyed part can hold the fields of its most recent rows together.
// Their ordinary block and row numbers remain the identity used by the scan.
const (
	recentRows = 256

	// maxRecentRawBytes caps the uncompressed string and variant bytes retained
	// for the 256 newest rows.
	maxRecentRawBytes = 1 << 20

	// maxRecentShare caps the added recent-rows block and SEC_RECENT footer
	// bytes at 1/maxRecentShare (12.5%) of the base part size so tiny or
	// heavily skewed parts do not bloat on disk while 1-block remainder parts
	// still get a recent section.
	maxRecentShare = 8

	// maxRecentTrackerBytes bounds the payload bytes kept in memory by an
	// online Writer tracker. If an early burst of oversized rows exceeds this
	// bound and is later evicted by smaller newer rows, the writer marks
	// NeedsRecentFallback so the caller can compute SEC_RECENT via RecentSuffix.
	maxRecentTrackerBytes = 2 << 20
)

func recentFits(rows, partBytes, added uint64) bool {
	return rows > recentRows && added > 0 && added <= partBytes/maxRecentShare
}

func encodeRecentSection(recentOff, payloadLen uint64, places []uint64) []byte {
	sec := make([]byte, 0, 3*binary.MaxVarintLen64+len(places)*4)
	sec = binary.AppendUvarint(sec, recentOff)
	sec = binary.AppendUvarint(sec, payloadLen)
	sec = binary.AppendUvarint(sec, uint64(len(places)))
	for _, place := range places {
		sec = binary.AppendUvarint(sec, place)
	}

	return sec
}

type recentFields struct {
	off     int
	size    int
	advised atomic.Bool
	places  []uint64
	data    []byte
	once    sync.Once
	part    atomic.Pointer[Part]
	err     error
}

func (p *Part) readRecentSection(payload []byte, dirsEnd, footerOff, baseOff uint64, buf []byte) bool {
	r := reader{buf: payload}
	recentOff, size, count := r.uvarint(), r.uvarint(), r.uvarint()
	if r.bad || size == 0 || recentOff < dirsEnd || recentOff > footerOff || size > footerOff-recentOff || count == 0 || count > recentRows {
		return false
	}
	f := &recentFields{off: int(recentOff), size: int(size), places: make([]uint64, count)}
	if recentOff >= baseOff && recentOff-baseOff+size <= uint64(len(buf)) {
		f.data = buf[recentOff-baseOff : recentOff-baseOff+size]
	}
	for i := range f.places {
		loc := r.uvarint()
		if r.bad || loc>>16 >= uint64(p.NumBlocks()) || (i > 0 && loc <= f.places[i-1]) {
			return false
		}
		rows, _, _ := p.BlockStats(int(loc >> 16))
		if int(uint16(loc)) >= rows {
			return false
		}
		f.places[i] = loc
	}
	if r.bad || len(r.buf) != 0 {
		return false
	}
	p.recent = f

	return true
}

// RecentCount returns how many of the newest rows have their fields together.
func (p *Part) RecentCount() int {
	if p.recent == nil {
		return 0
	}
	return len(p.recent.places)
}

// RecentPosition returns a row's position in the recent block, if present.
// place is the primary block number followed by its 16 row bits.
func (p *Part) RecentPosition(place uint64) (int, bool) {
	if p.recent == nil {
		return 0, false
	}
	return slices.BinarySearch(p.recent.places, place)
}

// AheadRecent asks the kernel for the fields of a part before other parts'
// recent blocks are opened.
func (p *Part) AheadRecent() {
	if f := p.recent; f != nil && f.advised.CompareAndSwap(false, true) {
		if p.readAhead != nil {
			p.readAhead(f.off, f.size)
		} else if p.blocks == nil && p.source != nil && len(f.data) == 0 {
			p.source.PrefetchRanges(context.Background(), []ByteRange{{Off: int64(f.off), Len: int64(f.size)}})
		}
	}
}

// RecentBlock opens the block containing the fields at RecentPosition.
func (p *Part) RecentBlock() (*Part, error) {
	f := p.recent
	if f == nil {
		return nil, nil
	}
	f.once.Do(func() {
		if len(f.data) == 0 && p.source != nil {
			view, err := p.source.PinRange(context.Background(), int64(f.off), int64(f.size))
			if err != nil {
				f.err = err

				return
			}
			f.data = bytes.Clone(view.Data)
			view.Release()
		}
		if len(f.data) < headerSize+trailerSize ||
			binary.LittleEndian.Uint32(f.data[0:]) != fileMagic ||
			binary.LittleEndian.Uint32(f.data[4:]) != formatVersion {
			f.err = ErrCorrupt

			return
		}
		small, err := Open(f.data)
		if err == nil && (small.NumBlocks() != 1 || small.Rows != uint64(len(f.places)) || small.recent != nil) {
			err = ErrCorrupt
		}
		if err == nil {
			f.part.Store(small)
		}
		f.err = err
	})

	return f.part.Load(), f.err
}

type recentRow struct {
	time  int64
	place uint64
}

func (p *Part) recentRows() ([]recentRow, error) {
	blocks := make([]int, p.NumBlocks())
	for i := range blocks {
		blocks[i] = i
	}
	slices.SortFunc(blocks, func(a, b int) int {
		_, _, x := p.BlockStats(a)
		_, _, y := p.BlockStats(b)
		return cmp.Compare(y, x)
	})
	var rows []recentRow
	var b Block
	defer b.Release()
	var times vec.Column
	for _, block := range blocks {
		_, _, newest := p.BlockStats(block)
		if len(rows) == recentRows && newest < rows[len(rows)-1].time {
			break
		}
		if err := p.OpenBlock(block, &b); err != nil {
			return nil, err
		}
		ref, ok := b.Column(0, vec.KindInt)
		if !ok || ref.Count != b.Rows {
			return nil, ErrCorrupt
		}
		if err := b.Decode(ref, &times); err != nil {
			return nil, err
		}
		prev := len(rows)
		for i := 0; i < b.Rows; i++ {
			ts := times.Int(i)
			if prev == recentRows && ts < rows[prev-1].time {
				continue
			}
			rows = append(rows, recentRow{ts, uint64(block)<<16 | uint64(i)})
		}
		if len(rows) != prev {
			slices.SortFunc(rows, func(a, b recentRow) int {
				return cmp.Or(cmp.Compare(b.time, a.time), cmp.Compare(a.place, b.place))
			})
			rows = rows[:min(len(rows), recentRows)]
		}
	}
	slices.SortFunc(rows, func(a, b recentRow) int { return cmp.Compare(a.place, b.place) })
	return rows, nil
}

// RecentSuffix builds the replacement tail of an unpublished keyed part by
// appending the recent-rows block and rewriting the TLV footer with SEC_RECENT
// and updated trailer fields. A nil suffix leaves the part untouched.
func (p *Part) RecentSuffix() (int, []byte, error) {
	if len(p.sortKey) == 0 || p.recent != nil || p.NumBlocks() == 0 || p.Rows <= recentRows || len(p.data) < headerSize+trailerSize {
		return 0, nil, nil
	}
	rows, err := p.recentRows()
	if err != nil {
		return 0, nil, err
	}
	payload, err := p.recentPayload(rows)
	if err != nil || len(payload) == 0 {
		return 0, nil, err
	}
	tr, err := decodeTrailerV1(p.data[len(p.data)-trailerSize:], uint64(len(p.data)))
	if err != nil {
		return 0, nil, err
	}
	start := int(tr.footerOff)
	sz := len(payload)
	oldFooter := p.data[start : len(p.data)-trailerSize]

	places := make([]uint64, len(rows))
	for i, r := range rows {
		places[i] = r.place
	}
	recentSec := encodeRecentSection(uint64(start), uint64(sz), places)
	newFooter, err := appendRecentTLV(oldFooter, recentSec)
	if err != nil {
		return 0, nil, err
	}
	added := uint64(sz + len(newFooter) - len(oldFooter))
	if !recentFits(p.Rows, uint64(len(p.data)), added) {
		return 0, nil, nil
	}
	newFooterOff := uint64(start + sz)
	newFooterLen := uint64(len(newFooter))
	eof := newFooterOff + newFooterLen + trailerSize
	var newTrailer [trailerSize]byte
	encodeTrailerV1(newTrailer[:], trailerV1{
		footerOff:       newFooterOff,
		footerLen:       newFooterLen,
		hotTailOff:      computeHotTailOff(uint64(p.dirsOff), uint64(start), eof),
		compatFlags:     tr.compatFlags | CompatRecentBlock,
		incompatFlags:   tr.incompatFlags,
		footerCRC:       crc32.Checksum(newFooter, castagnoli),
		tokenUnicodeVer: tr.tokenUnicodeVer,
		dirsCRC:         tr.dirsCRC,
	})
	tail := make([]byte, 0, sz+len(newFooter)+trailerSize)
	tail = append(tail, payload...)
	tail = append(tail, newFooter...)
	tail = append(tail, newTrailer[:]...)

	return start, tail, nil
}

// recentPayload encodes the selected fields in physical row order. Bounding
// the uncompressed strings also bounds the scratch retained for large events.
func (p *Part) recentPayload(rows []recentRow) ([]byte, error) {
	batch := shred.Get(shred.Options{})
	defer shred.Put(batch)
	var block Block
	defer block.Release()
	var c vec.Column
	var selected []uint32
	totalBytes := 0
	for base := 0; base < len(rows); {
		num := rows[base].place >> 16
		end := base + sort.Search(len(rows)-base, func(i int) bool { return rows[base+i].place>>16 != num })
		if err := p.OpenBlock(int(num), &block); err != nil {
			return nil, err
		}
		selected = selected[:0]
		for _, r := range rows[base:end] {
			selected = append(selected, uint32(uint16(r.place)))
			batch.Times = append(batch.Times, r.time)
		}
		refs := block.Columns()
		timeRef, _ := block.Column(0, vec.KindInt)
		for j := range refs {
			ref := &refs[j]
			if ref == timeRef {
				continue
			}
			if err := block.DecodePresence(ref, &c); err != nil {
				return nil, err
			}
			if !slices.ContainsFunc(selected, func(r uint32) bool { return c.IsValid(int(r)) }) {
				continue
			}
			if err := block.DecodeRows(ref, selected, &c); err != nil {
				return nil, err
			}
			out := batch.Col(p.paths[ref.PathID], ref.Kind)
			for i, row := range selected {
				r := int(row)
				if !c.IsValid(r) {
					continue
				}
				if ref.Kind == vec.KindString || ref.Kind == vec.KindVariant {
					totalBytes += len(c.Bytes(r))
					if totalBytes > maxRecentRawBytes {
						return nil, nil
					}
				}
				copyValue(out, &c, r, base+i)
			}
		}
		base = end
	}
	batch.Rows, batch.Bytes = len(rows), totalBytes
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{NoTokenFilter: true, Level: LevelFastest, NoWords: p.noWordPaths()})
	w.noCounts = true
	if err := w.WriteBatch(batch); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// noWordPaths returns the paths without words, which the recent fields keep
// so that a search of them skips the same paths.
func (p *Part) noWordPaths() []string {
	var paths []string
	for id, no := range p.noWords {
		if no {
			paths = append(paths, p.paths[id])
		}
	}

	return paths
}

type recentField struct {
	// pathKind packs pathID<<3 | uint32(kind), which orders identically to
	// (pathID, kind) and keeps recentField pointer-free in 16 bytes.
	pathKind uint32
	next     int32
	// Scalar kinds store their bits directly; string and variant store
	// uint64(off) | uint64(length)<<32 into recentTracker.bytesArena.
	u64 uint64
}

type recentSlot struct {
	time      int64
	place     uint64
	rawBytes  int
	storedLen int
	head      int32
	nFields   uint32
	missing   bool
}

type recentCand struct {
	time int64
	row  uint32
}

type recentPick struct {
	row  uint32
	slot uint16
}

// recentTracker maintains the top recentRows rows by (time DESC, place ASC)
// as a Writer emits blocks, avoiding post-Close mmap and block decompression.
// All slot fields and byte payloads live in two flat pointer-free arenas so
// cold compaction allocates O(1) buffers per part instead of O(recentRows).
type recentTracker struct {
	heapLen       int
	heap          [recentRows]uint16
	slots         [recentRows]recentSlot
	heapRawBytes  int
	storedBytes   int
	liveFields    int
	fieldsArena   []recentField
	bytesArena    []byte
	fieldsScratch []recentField
	bytesScratch  []byte
	slotFields    []recentField
	candLen       int
	cand          [recentRows]recentCand
	pickLen       int
	pick          [recentRows]recentPick
	selected      [recentRows]uint32
	order         [recentRows]uint16
	places        [recentRows]uint64
	buf           bytes.Buffer
	tmp           []byte
	inner         *Writer
	blk           Block
	col           vec.Column
}

var recentTrackerPool = mem.Pool[recentTracker]{Reset: func(rt *recentTracker) bool {
	rt.reset()

	return rt.retained() <= maxRecentTrackerBytes
}}

func (rt *recentTracker) reset() {
	rt.blk.Release()
	rt.col = vec.Column{}
	rt.heapLen = 0
	rt.heapRawBytes, rt.storedBytes, rt.liveFields = 0, 0, 0
	rt.fieldsArena = rt.fieldsArena[:0]
	rt.bytesArena = rt.bytesArena[:0]
	rt.fieldsScratch = rt.fieldsScratch[:0]
	rt.bytesScratch = rt.bytesScratch[:0]
	rt.slotFields = rt.slotFields[:0]
	rt.candLen, rt.pickLen = 0, 0
	rt.buf.Reset()
	if cap(rt.tmp) > 4096 {
		rt.tmp = nil
	} else {
		rt.tmp = rt.tmp[:0]
	}
	for i := range rt.slots {
		rt.slots[i] = recentSlot{head: -1}
	}
}

func (rt *recentTracker) retained() int {
	return rt.buf.Cap() + cap(rt.tmp) +
		cap(rt.bytesArena) + cap(rt.bytesScratch) +
		(cap(rt.fieldsArena)+cap(rt.fieldsScratch)+cap(rt.slotFields))*16
}

func (rt *recentTracker) dropSlotPayload(s *recentSlot) {
	rt.storedBytes -= s.storedLen
	rt.liveFields -= int(s.nFields)
	s.storedLen = 0
	s.head = -1
	s.nFields = 0
}

func (rt *recentTracker) compactArenas() {
	fields := rt.fieldsScratch[:0]
	data := rt.bytesScratch[:0]
	for i := range rt.heapLen {
		s := &rt.slots[rt.heap[i]]
		if s.missing || s.head < 0 {
			s.head = -1
			s.nFields = 0
			s.storedLen = 0

			continue
		}
		var newHead int32 = -1
		for cur := s.head; cur >= 0; cur = rt.fieldsArena[cur].next {
			f := rt.fieldsArena[cur]
			kind := vec.Kind(f.pathKind & 7)
			if kind == vec.KindString || kind == vec.KindVariant {
				oldOff := uint32(f.u64)
				n := uint32(f.u64 >> 32)
				newOff := uint32(len(data))
				data = append(data, rt.bytesArena[oldOff:oldOff+n]...)
				f.u64 = uint64(newOff) | uint64(n)<<32
			}
			f.next = newHead
			newHead = int32(len(fields))
			fields = append(fields, f)
		}
		s.head = newHead
	}
	rt.fieldsScratch = rt.fieldsArena[:0]
	rt.fieldsArena = fields
	rt.bytesScratch = rt.bytesArena[:0]
	rt.bytesArena = data
}

func (rt *recentTracker) appendField(s *recentSlot, pathID uint32, kind vec.Kind, u64 uint64) {
	if cap(rt.fieldsArena) == 0 {
		rt.fieldsArena = make([]recentField, 0, 4096)
	}
	idx := int32(len(rt.fieldsArena))
	rt.fieldsArena = append(rt.fieldsArena, recentField{
		pathKind: pathID<<3 | uint32(kind),
		next:     s.head,
		u64:      u64,
	})
	s.head = idx
	s.nFields++
	rt.liveFields++
}

// worse reports whether slot a is closer to eviction than slot b: smaller
// timestamp first, then larger physical place so earlier ties stay.
func (rt *recentTracker) worse(a, b uint16) bool {
	sa, sb := &rt.slots[a], &rt.slots[b]
	return sa.time < sb.time || (sa.time == sb.time && sa.place > sb.place)
}

func (rt *recentTracker) siftUpHeap(i int) {
	h := rt.heap[:rt.heapLen]
	for i > 0 {
		p := (i - 1) >> 1
		if !rt.worse(h[i], h[p]) {
			break
		}
		h[i], h[p] = h[p], h[i]
		i = p
	}
}

func (rt *recentTracker) siftDownHeap(i int) {
	h := rt.heap[:rt.heapLen]
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		best := l
		if r := l + 1; r < n && rt.worse(h[r], h[l]) {
			best = r
		}
		if !rt.worse(h[best], h[i]) {
			break
		}
		h[i], h[best] = h[best], h[i]
		i = best
	}
}

func candWorse(a, b recentCand) bool {
	return a.time < b.time || (a.time == b.time && a.row > b.row)
}

func siftDownCand(c []recentCand, i int) {
	n := len(c)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		best := l
		if r := l + 1; r < n && candWorse(c[r], c[l]) {
			best = r
		}
		if !candWorse(c[best], c[i]) {
			break
		}
		c[i], c[best] = c[best], c[i]
		i = best
	}
}

func heapifyCand(c []recentCand) {
	for i := len(c)/2 - 1; i >= 0; i-- {
		siftDownCand(c, i)
	}
}

func (rt *recentTracker) selectTimes(times []int64, blockIdx int32) bool {
	cand := rt.cand[:0]
	if rt.heapLen == recentRows {
		floor := rt.slots[rt.heap[0]].time
		for i, ts := range times {
			if ts <= floor {
				continue
			}
			if len(cand) < recentRows {
				cand = append(cand, recentCand{time: ts, row: uint32(i)})
				if len(cand) == recentRows {
					heapifyCand(cand)
					if cand[0].time > floor {
						floor = cand[0].time
					}
				}
			} else {
				cand[0] = recentCand{time: ts, row: uint32(i)}
				siftDownCand(cand, 0)
				if cand[0].time > floor {
					floor = cand[0].time
				}
			}
		}
	} else {
		var floor int64
		for i, ts := range times {
			if len(cand) < recentRows {
				cand = append(cand, recentCand{time: ts, row: uint32(i)})
				if len(cand) == recentRows {
					heapifyCand(cand)
					floor = cand[0].time
				}
			} else if ts > floor {
				cand[0] = recentCand{time: ts, row: uint32(i)}
				siftDownCand(cand, 0)
				floor = cand[0].time
			}
		}
	}
	rt.candLen = len(cand)
	if len(cand) == 0 {
		return false
	}

	return rt.mergeCandidates(blockIdx)
}

func (rt *recentTracker) selectConstTime(ts int64, rows int, blockIdx int32) bool {
	if rt.heapLen == recentRows && ts <= rt.slots[rt.heap[0]].time {
		return false
	}
	n := min(rows, recentRows)
	for i := range n {
		rt.cand[i] = recentCand{time: ts, row: uint32(i)}
	}
	rt.candLen = n

	return rt.mergeCandidates(blockIdx)
}

func (rt *recentTracker) mergeCandidates(blockIdx int32) bool {
	cand := rt.cand[:rt.candLen]
	slices.SortFunc(cand, func(a, b recentCand) int {
		return cmp.Or(cmp.Compare(b.time, a.time), cmp.Compare(a.row, b.row))
	})
	pick := rt.pick[:0]
	blockHigh := uint64(blockIdx) << 16
	for _, c := range cand {
		var slotIdx uint16
		if rt.heapLen < recentRows {
			slotIdx = uint16(rt.heapLen)
			rt.slots[slotIdx] = recentSlot{
				time:  c.time,
				place: blockHigh | uint64(c.row),
				head:  -1,
			}
			rt.heap[rt.heapLen] = slotIdx
			rt.heapLen++
			rt.siftUpHeap(rt.heapLen - 1)
		} else {
			worst := rt.heap[0]
			if c.time <= rt.slots[worst].time {
				break
			}
			slotIdx = worst
			s := &rt.slots[slotIdx]
			rt.heapRawBytes -= s.rawBytes
			rt.dropSlotPayload(s)
			*s = recentSlot{
				time:  c.time,
				place: blockHigh | uint64(c.row),
				head:  -1,
			}
			rt.siftDownHeap(0)
		}
		pick = append(pick, recentPick{row: c.row, slot: slotIdx})
	}
	if len(rt.bytesArena) > 256<<10 && len(rt.bytesArena) > 2*rt.storedBytes ||
		len(rt.fieldsArena) > 8192 && len(rt.fieldsArena) > 2*rt.liveFields {
		rt.compactArenas()
	}
	slices.SortFunc(pick, func(a, b recentPick) int {
		return cmp.Compare(a.row, b.row)
	})
	rt.pickLen = len(pick)

	return len(pick) > 0
}

func (rt *recentTracker) appendBytes(s *recentSlot, pathID uint32, kind vec.Kind, val []byte) {
	n := len(val)
	s.rawBytes += n
	rt.heapRawBytes += n
	if s.missing {
		return
	}
	if s.rawBytes > maxRecentRawBytes || rt.storedBytes+n > maxRecentTrackerBytes {
		rt.dropSlotPayload(s)
		s.missing = true

		return
	}
	if cap(rt.bytesArena) == 0 {
		rt.bytesArena = make([]byte, 0, 128<<10)
	}
	if len(rt.bytesArena)+n > maxRecentTrackerBytes && len(rt.bytesArena) > rt.storedBytes {
		rt.compactArenas()
	}
	off := uint32(len(rt.bytesArena))
	rt.bytesArena = append(rt.bytesArena, val...)
	s.storedLen += n
	rt.storedBytes += n
	rt.appendField(s, pathID, kind, uint64(off)|uint64(n)<<32)
}

func (rt *recentTracker) copyShredValue(s *recentSlot, pathID uint32, c *shred.Column, idx int) {
	switch c.Kind {
	case vec.KindString, vec.KindVariant:
		rt.appendBytes(s, pathID, c.Kind, c.Bytes(idx))
	case vec.KindNull:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindNull, 0)
		}
	case vec.KindBool:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindBool, uint64(c.Bools[idx]))
		}
	case vec.KindInt:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindInt, uint64(c.Ints[idx]))
		}
	case vec.KindFloat:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindFloat, math.Float64bits(c.Floats[idx]))
		}
	}
}

func (rt *recentTracker) copyVecValue(s *recentSlot, pathID uint32, c *vec.Column, row int) {
	switch c.Kind {
	case vec.KindString, vec.KindVariant:
		rt.appendBytes(s, pathID, c.Kind, c.Bytes(row))
	case vec.KindNull:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindNull, 0)
		}
	case vec.KindBool:
		if !s.missing {
			var v uint64
			if c.Bool(row) {
				v = 1
			}
			rt.appendField(s, pathID, vec.KindBool, v)
		}
	case vec.KindInt:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindInt, uint64(c.Int(row)))
		}
	case vec.KindFloat:
		if !s.missing {
			rt.appendField(s, pathID, vec.KindFloat, math.Float64bits(c.Float(row)))
		}
	}
}

func (rt *recentTracker) observeBatch(w *Writer, b *shred.Batch, blockIdx int32, maxT int64) error {
	if rt.heapLen == recentRows && maxT <= rt.slots[rt.heap[0]].time {
		return nil
	}
	if !rt.selectTimes(b.Times[:b.Rows], blockIdx) {
		return nil
	}
	pick := rt.pick[:rt.pickLen]
	firstRow := pick[0].row
	lastRow := pick[len(pick)-1].row
	for _, c := range b.Columns() {
		if c.Count == 0 {
			continue
		}
		pathID := w.pathID(c.Path)
		var sp *sharedPlan
		if c.Kind == vec.KindString && !c.HasPayloads() {
			sp = w.sharedPlan(c.Path)
			if sp == nil || !sp.merged || len(sp.block) != c.Count {
				return errShared
			}
		}
		if !c.Sparse {
			if sp != nil {
				if err := rt.copyMergedSharedDense(sp, pathID, c.Count, pick); err != nil {
					return err
				}

				continue
			}
			for _, p := range pick {
				row := int(p.row)
				if row >= c.Count {
					break
				}
				rt.copyShredValue(&rt.slots[p.slot], pathID, c, row)
			}

			continue
		}
		rowIDs := c.RowIDs
		if len(rowIDs) == 0 || rowIDs[len(rowIDs)-1] < firstRow || rowIDs[0] > lastRow {
			continue
		}
		if sp != nil {
			if err := rt.copyMergedSharedSparse(sp, pathID, rowIDs, pick); err != nil {
				return err
			}

			continue
		}
		lo := 0
		for _, p := range pick {
			target := p.row
			if rowIDs[lo] < target {
				idx, found := slices.BinarySearch(rowIDs[lo:], target)
				lo += idx
				if lo >= len(rowIDs) {
					break
				}
				if !found {
					continue
				}
			} else if rowIDs[lo] > target {
				continue
			}
			rt.copyShredValue(&rt.slots[p.slot], pathID, c, lo)
			lo++
			if lo >= len(rowIDs) {
				break
			}
		}
	}

	return nil
}

// mergedSharedCursor resolves string values at ascending value indexes from a
// merged sharedPlan before encodeShared clears its per-block buffers.
type mergedSharedCursor struct {
	sp       *sharedPlan
	sentinel uint32
	resCount int
	allRes   bool
	runIdx   int
	runStart int
	resScan  int
	resIdx   int
}

func newMergedSharedCursor(sp *sharedPlan, count int) mergedSharedCursor {
	resCount := 0
	if len(sp.resOffs) > 1 {
		resCount = len(sp.resOffs) - 1
	}

	return mergedSharedCursor{
		sp:       sp,
		sentinel: uint32(sp.codes),
		resCount: resCount,
		allRes:   resCount == count,
	}
}

func (mc *mergedSharedCursor) valueAt(idx int, tmp []byte) ([]byte, []byte, error) {
	sp := mc.sp
	if mc.allRes {
		return sp.resData[sp.resOffs[idx]:sp.resOffs[idx+1]], tmp, nil
	}
	if mc.resCount > 0 {
		for mc.resScan < idx {
			if sp.block[mc.resScan] == mc.sentinel {
				mc.resIdx++
			}
			mc.resScan++
		}
		if sp.block[idx] == mc.sentinel {
			r := mc.resIdx
			mc.resIdx++
			mc.resScan++

			return sp.resData[sp.resOffs[r]:sp.resOffs[r+1]], tmp, nil
		}
	}
	for mc.runIdx < len(sp.from) && mc.runStart+int(sp.from[mc.runIdx].n) <= idx {
		mc.runStart += int(sp.from[mc.runIdx].n)
		mc.runIdx++
	}
	if mc.runIdx >= len(sp.from) || sp.from[mc.runIdx].src < 0 {
		return nil, tmp, errShared
	}
	src := int(sp.from[mc.runIdx].src)
	if src == len(sp.srcs) {
		return sp.set.numbered(sp.local[idx]), tmp, nil
	}
	var cur *excPageCursor
	if src < len(sp.walk) {
		cur = &sp.walk[src].excCur
	}
	val, err := sp.srcs[src].dict.entryCached(tmp[:0], int(sp.local[idx]), cur)
	if err != nil {
		return nil, tmp, err
	}

	return val, val, nil
}

func (rt *recentTracker) copyMergedSharedDense(sp *sharedPlan, pathID uint32, count int, pick []recentPick) error {
	mc := newMergedSharedCursor(sp, count)
	for _, p := range pick {
		row := int(p.row)
		if row >= count {
			break
		}
		val, tmp, err := mc.valueAt(row, rt.tmp)
		rt.tmp = tmp
		if err != nil {
			return err
		}
		rt.appendBytes(&rt.slots[p.slot], pathID, vec.KindString, val)
	}

	return nil
}

func (rt *recentTracker) copyMergedSharedSparse(sp *sharedPlan, pathID uint32, rowIDs []uint32, pick []recentPick) error {
	mc := newMergedSharedCursor(sp, len(rowIDs))
	lo := 0
	for _, p := range pick {
		target := p.row
		if rowIDs[lo] < target {
			idx, found := slices.BinarySearch(rowIDs[lo:], target)
			lo += idx
			if lo >= len(rowIDs) {
				break
			}
			if !found {
				continue
			}
		} else if rowIDs[lo] > target {
			continue
		}
		val, tmp, err := mc.valueAt(lo, rt.tmp)
		rt.tmp = tmp
		if err != nil {
			return err
		}
		rt.appendBytes(&rt.slots[p.slot], pathID, vec.KindString, val)
		lo++
		if lo >= len(rowIDs) {
			break
		}
	}

	return nil
}

func (rt *recentTracker) observeCopiedBlock(src *Part, srcBlock int, blockData []byte, dstBlockIdx int32, pathMap []uint32) error {
	rows, _, maxT := src.BlockStats(srcBlock)
	if rows == 0 || (rt.heapLen == recentRows && maxT <= rt.slots[rt.heap[0]].time) {
		return nil
	}
	if err := src.OpenBlock(srcBlock, &rt.blk); err != nil {
		return err
	}
	defer rt.blk.Release()
	if src.blocks == nil {
		rt.blk.data = blockData
	}
	timeRef, ok := rt.blk.Column(0, vec.KindInt)
	if !ok || timeRef.Count != rt.blk.Rows {
		return ErrCorrupt
	}
	if err := rt.blk.Decode(timeRef, &rt.col); err != nil {
		return err
	}
	var picked bool
	switch rt.col.Layout {
	case vec.Flat:
		picked = rt.selectTimes(rt.col.Ints[:rt.blk.Rows], dstBlockIdx)
	case vec.Const:
		picked = rt.selectConstTime(rt.col.Int(0), rt.blk.Rows, dstBlockIdx)
	default:
		ts := make([]int64, rt.blk.Rows)
		for i := range ts {
			ts[i] = rt.col.Int(i)
		}
		picked = rt.selectTimes(ts, dstBlockIdx)
	}
	if !picked {
		return nil
	}
	pick := rt.pick[:rt.pickLen]
	selected := rt.selected[:len(pick)]
	for i, p := range pick {
		selected[i] = p.row
	}
	refs := rt.blk.Columns()
	for j := range refs {
		ref := &refs[j]
		if ref == timeRef {
			continue
		}
		if err := rt.blk.DecodePresence(ref, &rt.col); err != nil {
			return err
		}
		if !slices.ContainsFunc(selected, func(r uint32) bool { return rt.col.IsValid(int(r)) }) {
			continue
		}
		if err := rt.blk.DecodeRows(ref, selected, &rt.col); err != nil {
			return err
		}
		dstPathID := pathMap[ref.PathID]
		for _, p := range pick {
			r := int(p.row)
			if !rt.col.IsValid(r) {
				continue
			}
			rt.copyVecValue(&rt.slots[p.slot], dstPathID, &rt.col, r)
		}
	}

	return nil
}

func (rt *recentTracker) encode(w *Writer) (payload []byte, places []uint64, fallback bool, err error) {
	if w.rows <= recentRows || rt.heapLen != recentRows || rt.heapRawBytes > maxRecentRawBytes {
		return nil, nil, false, nil
	}
	order := rt.order[:rt.heapLen]
	for i, idx := range rt.heap[:rt.heapLen] {
		if rt.slots[idx].missing {
			return nil, nil, true, nil
		}
		order[i] = idx
	}
	slices.SortFunc(order, func(a, b uint16) int {
		return cmp.Compare(rt.slots[a].place, rt.slots[b].place)
	})

	batch := shred.Get(shred.Options{})
	defer shred.Put(batch)
	places = rt.places[:len(order)]
	for rowIdx, slotIdx := range order {
		s := &rt.slots[slotIdx]
		places[rowIdx] = s.place
		batch.Times = append(batch.Times, s.time)
		sf := rt.slotFields[:0]
		for cur := s.head; cur >= 0; cur = rt.fieldsArena[cur].next {
			sf = append(sf, rt.fieldsArena[cur])
		}
		slices.SortFunc(sf, func(a, b recentField) int {
			return cmp.Compare(a.pathKind, b.pathKind)
		})
		rt.slotFields = sf
		for _, f := range sf {
			pathID := f.pathKind >> 3
			kind := vec.Kind(f.pathKind & 7)
			out := batch.Col(w.paths[pathID], kind)
			switch kind {
			case vec.KindNull:
				out.AppendNull(rowIdx)
			case vec.KindBool:
				out.AppendBool(rowIdx, f.u64 != 0)
			case vec.KindInt:
				out.AppendInt(rowIdx, int64(f.u64))
			case vec.KindFloat:
				out.AppendFloat(rowIdx, math.Float64frombits(f.u64))
			default:
				off := uint32(f.u64)
				n := uint32(f.u64 >> 32)
				out.AppendBytes(rowIdx, rt.bytesArena[off:off+n])
			}
		}
	}
	batch.Rows, batch.Bytes = len(order), rt.heapRawBytes
	rt.buf.Reset()
	innerOpts := Options{NoTokenFilter: true, Level: LevelFastest, NoWords: w.noWordPaths()}
	if rt.inner == nil {
		rt.inner = NewWriter(&rt.buf, innerOpts)
	} else {
		rt.inner.Reset(&rt.buf, innerOpts)
	}
	rt.inner.noCounts = true
	if err := rt.inner.WriteBatch(batch); err != nil {
		_ = rt.inner.Close()

		return nil, nil, false, err
	}
	if err := rt.inner.Close(); err != nil {
		return nil, nil, false, err
	}

	return rt.buf.Bytes(), places, false, nil
}
