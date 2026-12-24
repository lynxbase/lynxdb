package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/bits"
	"slices"
	"sync"
)

// excPageCursor caches one decoded compact exception page so sequential walks
// (merge, fill, Find binary search, remote resolve) decompress each 16 KiB
// exception page at most once.
type excPageCursor struct {
	pageIdx  int
	firstExc uint32
	count    uint32
	raw      []byte
	offs     []uint32
	zbuf     []byte
}

func (c *excPageCursor) reset() {
	c.pageIdx = -1
	c.firstExc = 0
	c.count = 0
	c.raw = nil
}

func (c *excPageCursor) holds(excIdx int) bool {
	return c.pageIdx >= 0 && uint32(excIdx) >= c.firstExc && uint32(excIdx) < c.firstExc+c.count
}

func (c *excPageCursor) value(excIdx int) []byte {
	k := uint32(excIdx) - c.firstExc

	return c.raw[c.offs[k]:c.offs[k+1]]
}

var excPageCursors = sync.Pool{New: func() any { return &excPageCursor{pageIdx: -1} }}

func putExcCursor(c *excPageCursor) {
	c.reset()
	if cap(c.zbuf) > 256<<10 {
		c.zbuf = nil
	}
	if cap(c.offs) > excPageMaxEntries+1 {
		c.offs = nil
	}
	excPageCursors.Put(c)
}

// decodeExcPage decodes a single compressed/raw exception page blob containing
// count uvarint lengths followed by the count concatenated exception strings.
// When copyStored is set (remote PartSource views that are released after
// decoding), an uncompressed blobStored payload is copied into cur.zbuf so
// cur.raw never aliases a released SectionView.
func decodeExcPage(pageBytes []byte, pageIdx int, firstExc, count uint32, cur *excPageCursor, copyStored bool) error {
	if count == 0 {
		return ErrCorrupt
	}
	payload, tail, stored, err := readBlob(pageBytes, &cur.zbuf)
	if err != nil || len(tail) != 0 {
		return ErrCorrupt
	}
	cur.offs = grow(cur.offs, int(count)+1)
	cur.offs[0] = 0
	src := payload
	var total uint64
	for i := uint32(0); i < count; i++ {
		l, n := binary.Uvarint(src)
		if n <= 0 || l > maxSectionSize {
			return ErrCorrupt
		}
		src = src[n:]
		total += l
		if total > maxSectionSize {
			return ErrCorrupt
		}
		cur.offs[i+1] = uint32(total)
	}
	if total != uint64(len(src)) {
		return ErrCorrupt
	}
	if copyStored && stored {
		cur.zbuf = append(cur.zbuf[:0], src...)
		src = cur.zbuf
	}
	cur.pageIdx = pageIdx
	cur.firstExc = firstExc
	cur.count = count
	cur.raw = src

	return nil
}

func (d *Dictionary) excWord(i uint64) (uint64, bool) {
	at := d.slotsLen + 8*i
	if !d.checked(at, 8) {
		return 0, false
	}

	return binary.LittleEndian.Uint64(d.data[at:]), true
}

func (d *Dictionary) excBefore(b uint64) (uint64, bool) {
	words := uint64((d.stored + 63) / 64)
	at := d.slotsLen + 8*words + 4*b
	if !d.checked(at, 4) {
		return 0, false
	}

	return uint64(binary.LittleEndian.Uint32(d.data[at:])), true
}

func (d *Dictionary) checkedExcBitmap() bool {
	return d.checked(d.slotsLen, d.excBitmapLen)
}

// excRank returns whether stored entry i is an exception and the count of
// exceptions strictly before i, checking page CRCs as needed.
func (d *Dictionary) excRank(i int) (isExc bool, rank int, ok bool) {
	if i < 0 || i >= d.stored {
		return false, 0, false
	}
	word := uint64(i) >> 6
	w, good := d.excWord(word)
	if !good {
		return false, 0, false
	}
	block := uint64(i) / liveBlock
	n, good := d.excBefore(block)
	if !good {
		return false, 0, false
	}
	for k := block * (liveBlock / 64); k < word; k++ {
		v, good := d.excWord(k)
		if !good {
			return false, 0, false
		}
		n += uint64(bits.OnesCount64(v))
	}
	r := int(n) + bits.OnesCount64(w&(1<<(uint(i)&63)-1))

	return w>>(uint(i)&63)&1 != 0, r, true
}

// excRankUnchecked is excRank when the caller has already verified
// d.checkedExcBitmap().
func (d *Dictionary) excRankUnchecked(i int) (isExc bool, rank int) {
	bm := d.data[d.slotsLen : d.slotsLen+d.excBitmapLen]
	return excRankFromBitmap(bm, d.stored, i)
}

// excRankFromBitmap returns (isExc, excBefore(i)) for stored entry i from a
// verified isException bitmap + excBefore prefix popcounts slice.
func excRankFromBitmap(bm []byte, stored, i int) (isExc bool, rank int) {
	words := uint64((stored + 63) / 64)
	word := uint64(i) >> 6
	w := binary.LittleEndian.Uint64(bm[8*word:])
	block := uint64(i) / liveBlock
	n := uint64(binary.LittleEndian.Uint32(bm[8*words+4*block:]))
	for k := block * (liveBlock / 64); k < word; k++ {
		n += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(bm[8*k:])))
	}
	r := int(n) + bits.OnesCount64(w&(1<<(uint(i)&63)-1))

	return w>>(uint(i)&63)&1 != 0, r
}

// excRankBefore returns the number of exceptions strictly before stored entry
// i (0 <= i <= d.stored), checking page CRCs.
func (d *Dictionary) excRankBefore(i int) (int, bool) {
	if i <= 0 {
		return 0, true
	}
	if i >= d.stored {
		return d.exceptions, true
	}
	_, r, ok := d.excRank(i)

	return r, ok
}

func excRankBeforeFromBitmap(bm []byte, stored, exceptions, i int) int {
	if i <= 0 {
		return 0
	}
	if i >= stored {
		return exceptions
	}
	_, r := excRankFromBitmap(bm, stored, i)

	return r
}

// excMetaLocal validates the compact exception page directory header and
// returns its offsets relative to d.data.
func (d *Dictionary) excMetaLocal() (numPages uint32, firstExcOff, pageEndsOff, payloadsOff, payloadsLen uint64, ok bool) {
	hdrOff := d.slotsLen + d.excBitmapLen
	if !d.checked(hdrOff, 8) {
		return 0, 0, 0, 0, 0, false
	}
	numPages = binary.LittleEndian.Uint32(d.data[hdrOff:])
	if numPages == 0 || uint64(numPages) > uint64(d.exceptions) {
		return 0, 0, 0, 0, 0, false
	}
	tableBytes := 8 * (uint64(numPages) + 1)
	if hdrOff+8+tableBytes > d.slotsLen+d.exceptLen {
		return 0, 0, 0, 0, 0, false
	}
	firstExcOff = hdrOff + 8
	pageEndsOff = firstExcOff + 4*(uint64(numPages)+1)
	payloadsOff = pageEndsOff + 4*(uint64(numPages)+1)
	payloadsLen = d.slotsLen + d.exceptLen - payloadsOff

	return numPages, firstExcOff, pageEndsOff, payloadsOff, payloadsLen, true
}

func (d *Dictionary) exceptionCompact(dst []byte, excIdx int, cur *excPageCursor) ([]byte, error) {
	if excIdx < 0 || excIdx >= d.exceptions {
		return dst, ErrCorrupt
	}
	if cur != nil && cur.holds(excIdx) {
		return append(dst, cur.value(excIdx)...), nil
	}
	ownCur := false
	if cur == nil {
		cur = excPageCursors.Get().(*excPageCursor)
		ownCur = true
		defer func() {
			if ownCur {
				putExcCursor(cur)
			}
		}()
	}
	numPages, firstExcOff, pageEndsOff, payloadsOff, payloadsLen, ok := d.excMetaLocal()
	if !ok {
		return dst, ErrCorrupt
	}
	// Binary search pageFirstExc[0..numPages] for the unique page containing excIdx.
	lo, hi := uint32(0), numPages
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if !d.checked(firstExcOff+4*uint64(mid), 4) {
			return dst, ErrCorrupt
		}
		if binary.LittleEndian.Uint32(d.data[firstExcOff+4*uint64(mid):]) <= uint32(excIdx) {
			lo = mid
		} else {
			hi = mid
		}
	}
	if !d.checked(firstExcOff+4*uint64(lo), 8) || !d.checked(pageEndsOff+4*uint64(lo), 8) {
		return dst, ErrCorrupt
	}
	firstExc := binary.LittleEndian.Uint32(d.data[firstExcOff+4*uint64(lo):])
	nextExc := binary.LittleEndian.Uint32(d.data[firstExcOff+4*uint64(lo)+4:])
	if uint32(excIdx) < firstExc || uint32(excIdx) >= nextExc || nextExc > uint32(d.exceptions) {
		return dst, ErrCorrupt
	}
	from := uint64(binary.LittleEndian.Uint32(d.data[pageEndsOff+4*uint64(lo):]))
	to := uint64(binary.LittleEndian.Uint32(d.data[pageEndsOff+4*uint64(lo)+4:]))
	if from > to || to > payloadsLen || !d.checked(payloadsOff+from, to-from) {
		return dst, ErrCorrupt
	}
	if err := decodeExcPage(d.data[payloadsOff+from:payloadsOff+to], int(lo), firstExc, nextExc-firstExc, cur, false); err != nil {
		return dst, err
	}

	return append(dst, cur.value(excIdx)...), nil
}

// entryCompact appends stored string i from a compact-exception dictionary.
func (d *Dictionary) entryCompact(dst []byte, i int, cur *excPageCursor) ([]byte, error) {
	isExc, rank, ok := d.excRank(i)
	if !ok {
		return dst, ErrCorrupt
	}
	if isExc {
		return d.exceptionCompact(dst, rank, cur)
	}
	packedIdx := i - rank
	r := &d.reader
	if packedIdx < 0 || packedIdx >= r.count {
		return dst, ErrCorrupt
	}
	if r.slot > 0 {
		bit := uint64(packedIdx) * uint64(r.slot)
		at := bit >> 3
		if !d.checked(at, min(uint64(r.slot+7)/8+8, d.slotsLen-at)) {
			return dst, ErrCorrupt
		}
	} else if !d.checked(0, d.slotsLen) {
		return dst, ErrCorrupt
	}
	n := len(dst)
	if cap(dst)-n < r.stride {
		dst = slices.Grow(dst, r.stride)
	}
	dst = dst[:n+r.stride]
	r.put(dst[n:], packedIdx, packedIdx+1)

	return dst, nil
}

// entryCached appends stored string i, reusing cur for compact exception pages.
func (d *Dictionary) entryCached(dst []byte, i int, cur *excPageCursor) ([]byte, error) {
	if d.compactExc {
		return d.entryCompact(dst, i, cur)
	}

	return d.entry(dst, i)
}

// excCompactRemote extracts exception excIdx over a remote PartSource, reusing
// cur across lookups within the same exception page.
func (d *Dictionary) excCompactRemote(ctx context.Context, dst []byte, excIdx int, cur *excPageCursor) ([]byte, error) {
	if excIdx < 0 || excIdx >= d.exceptions {
		return dst, ErrCorrupt
	}
	if cur != nil && cur.holds(excIdx) {
		return append(dst, cur.value(excIdx)...), nil
	}
	ownCur := false
	if cur == nil {
		cur = excPageCursors.Get().(*excPageCursor)
		ownCur = true
		defer func() {
			if ownCur {
				putExcCursor(cur)
			}
		}()
	}
	hdrOff := d.slotsLen + d.excBitmapLen
	hdr, hv, err := d.pinDictSlice(ctx, hdrOff, 8)
	if err != nil {
		return dst, err
	}
	numPages := binary.LittleEndian.Uint32(hdr[0:])
	hv.Release()
	if numPages == 0 || uint64(numPages) > uint64(d.exceptions) {
		return dst, ErrCorrupt
	}
	tableBytes := 8 * (uint64(numPages) + 1)
	if hdrOff+8+tableBytes > d.slotsLen+d.exceptLen {
		return dst, ErrCorrupt
	}
	table, tv, err := d.pinDictSlice(ctx, hdrOff+8, tableBytes)
	if err != nil {
		return dst, err
	}
	firstExcSlice := table[:4*(uint64(numPages)+1)]
	pageEndsSlice := table[4*(uint64(numPages)+1):]
	lo, hi := uint32(0), numPages
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if binary.LittleEndian.Uint32(firstExcSlice[4*uint64(mid):]) <= uint32(excIdx) {
			lo = mid
		} else {
			hi = mid
		}
	}
	firstExc := binary.LittleEndian.Uint32(firstExcSlice[4*uint64(lo):])
	nextExc := binary.LittleEndian.Uint32(firstExcSlice[4*uint64(lo)+4:])
	from := uint64(binary.LittleEndian.Uint32(pageEndsSlice[4*uint64(lo):]))
	to := uint64(binary.LittleEndian.Uint32(pageEndsSlice[4*uint64(lo)+4:]))
	tv.Release()

	payloadsOff := hdrOff + 8 + tableBytes
	payloadsLen := d.slotsLen + d.exceptLen - payloadsOff
	if uint32(excIdx) < firstExc || uint32(excIdx) >= nextExc || nextExc > uint32(d.exceptions) || from > to || to > payloadsLen {
		return dst, ErrCorrupt
	}
	pageBytes, pv, err := d.pinDictSlice(ctx, payloadsOff+from, to-from)
	if err != nil {
		return dst, err
	}
	err = decodeExcPage(pageBytes, int(lo), firstExc, nextExc-firstExc, cur, true)
	pv.Release()
	if err != nil {
		return dst, err
	}

	return append(dst, cur.value(excIdx)...), nil
}

// valueCompactRemoteMacro resolves stored entry i on a remote compact-exception
// dictionary without fetching the whole data zone.
func (d *Dictionary) valueCompactRemoteMacro(ctx context.Context, dst []byte, i int) ([]byte, error) {
	if i < 0 || i >= d.stored {
		return dst, ErrCorrupt
	}
	words := uint64((d.stored + 63) / 64)
	block := uint64(i) / liveBlock
	word := uint64(i) >> 6
	wStart := block * (liveBlock / 64)
	wordsBytes, wv, err := d.pinDictSlice(ctx, d.slotsLen+8*wStart, 8*(word-wStart+1))
	if err != nil {
		return dst, err
	}
	w := binary.LittleEndian.Uint64(wordsBytes[8*(word-wStart):])
	var n uint64
	for k := uint64(0); k < word-wStart; k++ {
		n += uint64(bits.OnesCount64(binary.LittleEndian.Uint64(wordsBytes[8*k:])))
	}
	wv.Release()
	beforeBytes, bv, err := d.pinDictSlice(ctx, d.slotsLen+8*words+4*block, 4)
	if err != nil {
		return dst, err
	}
	n += uint64(binary.LittleEndian.Uint32(beforeBytes))
	bv.Release()
	rank := int(n) + bits.OnesCount64(w&(1<<(uint(i)&63)-1))
	if w>>(uint(i)&63)&1 != 0 {
		return d.excCompactRemote(ctx, dst, rank, nil)
	}
	packedIdx := i - rank
	r := d.reader
	if packedIdx < 0 || packedIdx >= r.count {
		return dst, ErrCorrupt
	}
	if r.slot == 0 {
		_, sv, err := d.pinDictSlice(ctx, 0, d.slotsLen)
		if err != nil {
			return dst, err
		}
		sv.Release()
		out := slices.Grow(dst, r.stride)
		off := len(out)
		out = out[:off+r.stride]
		copy(out[off:], r.template)

		return out, nil
	}
	bit := uint64(packedIdx) * uint64(r.slot)
	at := bit >> 3
	span := min(uint64(r.slot+7)/8+8, d.slotsLen-at)
	slotBytes, sv, err := d.pinDictSlice(ctx, at, span)
	if err != nil {
		return dst, err
	}
	defer sv.Release()
	out := slices.Grow(dst, r.stride)
	off := len(out)
	out = out[:off+r.stride]
	r.codes = slotBytes
	r.putBit(out[off:], int(bit&7))

	return out, nil
}

// findCompactRemote binary-searches [loEntry, hiEntry) on a remote
// compact-exception dictionary.
func (d *Dictionary) searchCompactRemote(ctx context.Context, value []byte, loEntry, hiEntry int, needBound bool) (uint32, bool, error) {
	bm, bv, err := d.pinDictSlice(ctx, d.slotsLen, d.excBitmapLen)
	if err != nil {
		return 0, false, err
	}
	defer bv.Release()

	loPacked := loEntry - excRankBeforeFromBitmap(bm, d.stored, d.exceptions, loEntry)
	hiPacked := hiEntry - excRankBeforeFromBitmap(bm, d.stored, d.exceptions, hiEntry)

	buf := findBuffers.Get().(*[]byte)
	defer findBuffers.Put(buf)
	cur := excPageCursors.Get().(*excPageCursor)
	defer putExcCursor(cur)

	var slotPinStart, slotPinEnd uint64
	needSlots := hiPacked > loPacked && d.reader.slot > 0
	if needSlots {
		slotBits := uint64(d.reader.slot)
		slotSpan := uint64(d.reader.slot+7)/8 + 8
		firstByte := (uint64(loPacked) * slotBits) >> 3
		lastEnd := min(((uint64(hiPacked-1)*slotBits)>>3)+slotSpan, d.slotsLen)
		slotPinStart = (firstByte / dictPage) * dictPage
		slotPinEnd = min(((lastEnd+dictPage-1)/dictPage)*dictPage, d.dataLen)
	}

	for attempt := range 2 {
		var sv SectionView
		if needSlots {
			view, perr := d.source.PinRange(ctx, int64(d.off+slotPinStart), int64(slotPinEnd-slotPinStart))
			if perr != nil {
				return 0, false, perr
			}
			if uint64(len(view.Data)) != slotPinEnd-slotPinStart {
				view.Release()
				if attempt == 0 {
					if inv, hasInv := d.source.(RangeInvalidator); hasInv {
						inv.InvalidateRange(int64(d.off+slotPinStart), int64(slotPinEnd-slotPinStart))

						continue
					}
				}

				return 0, false, ErrCorrupt
			}
			sv = view
		}
		lo, hi := loEntry, hiEntry
		foundIdx := -1
		corruptSlot := false
		var searchErr error
		r := d.reader
		slotBits := uint64(r.slot)
		slotSpan := uint64(r.slot+7)/8 + 8
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			isExc, rank := excRankFromBitmap(bm, d.stored, mid)
			if isExc {
				*buf, searchErr = d.excCompactRemote(ctx, (*buf)[:0], rank, cur)
				if searchErr != nil {
					break
				}
			} else {
				packedIdx := mid - rank
				if packedIdx < 0 || packedIdx >= r.count {
					corruptSlot = true

					break
				}
				if r.slot == 0 {
					*buf = append((*buf)[:0], r.template...)
				} else {
					bit := uint64(packedIdx) * slotBits
					at := bit >> 3
					span := min(slotSpan, d.slotsLen-at)
					if !d.checkPinnedPages(sv.Data, slotPinStart, at, span) {
						corruptSlot = true

						break
					}
					out := slices.Grow((*buf)[:0], r.stride)[:r.stride]
					r.codes = sv.Data[at-slotPinStart:]
					r.putBit(out, int(bit&7))
					*buf = out
				}
			}
			switch c := bytes.Compare(*buf, value); {
			case c < 0:
				lo = mid + 1
			case c > 0:
				hi = mid
			default:
				foundIdx = mid
				lo = hi
			}
		}
		sv.Release()
		if corruptSlot {
			if attempt == 0 && needSlots {
				if inv, hasInv := d.source.(RangeInvalidator); hasInv {
					inv.InvalidateRange(int64(d.off+slotPinStart), int64(slotPinEnd-slotPinStart))

					continue
				}
			}

			return 0, false, ErrCorrupt
		}
		if searchErr != nil {
			return 0, false, searchErr
		}
		if foundIdx >= 0 {
			code, err := d.codeRemote(ctx, foundIdx)

			return code, err == nil, err
		}
		if !needBound {
			return 0, false, nil
		}
		if lo >= d.stored {
			return uint32(d.codes), false, nil
		}
		code, err := d.codeRemote(ctx, lo)

		return code, false, err
	}

	return 0, false, ErrCorrupt
}

// resolveCompactUniqueRemote resolves sorted unique stored indices uniqIdx on
// a remote compact-exception dictionary, coalescing packed-slot macro-page runs
// and decoding each touched exception page at most once.
func (d *Dictionary) resolveCompactUniqueRemote(ctx context.Context, uniqIdx []uint32) ([]byte, []uint32, error) {
	bm, bv, err := d.pinDictSlice(ctx, d.slotsLen, d.excBitmapLen)
	if err != nil {
		return nil, nil, err
	}
	defer bv.Release()

	type slotTask struct {
		packedIdx uint32
		u         uint32
	}
	type excTask struct {
		excIdx uint32
		u      uint32
	}
	var slots []slotTask
	var excs []excTask
	for u, idx := range uniqIdx {
		isExc, rank := excRankFromBitmap(bm, d.stored, int(idx))
		if isExc {
			excs = append(excs, excTask{excIdx: uint32(rank), u: uint32(u)})
		} else {
			packedIdx := int(idx) - rank
			if packedIdx < 0 || packedIdx >= d.reader.count {
				return nil, nil, ErrCorrupt
			}
			slots = append(slots, slotTask{packedIdx: uint32(packedIdx), u: uint32(u)})
		}
	}

	// Resolve all exception strings first into a compact buffer (monotonically
	// ordered by excIdx, so each exception page is pinned & decompressed once).
	var excData []byte
	excOffs := make([]uint32, len(excs)+1)
	if len(excs) > 0 {
		cur := excPageCursors.Get().(*excPageCursor)
		defer putExcCursor(cur)
		for k, et := range excs {
			excOffs[k] = uint32(len(excData))
			excData, err = d.excCompactRemote(ctx, excData, int(et.excIdx), cur)
			if err != nil {
				return nil, nil, err
			}
		}
		excOffs[len(excs)] = uint32(len(excData))
	}

	// Resolve all packed strings in coalesced macro-page runs (slots is sorted
	// by packedIdx because uniqIdx is strictly ascending).
	packedData := make([]byte, len(slots)*d.reader.stride)
	if len(slots) > 0 && d.reader.slot == 0 {
		if _, sv, perr := d.pinDictSlice(ctx, 0, d.slotsLen); perr != nil {
			return nil, nil, perr
		} else {
			sv.Release()
		}
		for k := range slots {
			copy(packedData[k*d.reader.stride:], d.reader.template)
		}
	} else if len(slots) > 0 {
		macro := max(d.macroPageSize(), dictPage)
		macro = ((macro + dictPage - 1) / dictPage) * dictPage
		gap := d.coalesceGap()
		maxRead := max(d.maxReadSize(), macro)
		slotBits := uint64(d.reader.slot)
		slotSpan := uint64(d.reader.slot+7)/8 + 8
		r := d.reader
		for s := 0; s < len(slots); {
			firstAt := (uint64(slots[s].packedIdx) * slotBits) >> 3
			runStart := (firstAt / macro) * macro
			firstEnd := min(firstAt+slotSpan, d.slotsLen)
			runEnd := min(((firstEnd+macro-1)/macro)*macro, d.dataLen)
			endS := s + 1
			for endS < len(slots) {
				nextAt := (uint64(slots[endS].packedIdx) * slotBits) >> 3
				nextStart := (nextAt / macro) * macro
				nextEnd := min(((min(nextAt+slotSpan, d.slotsLen)+macro-1)/macro)*macro, d.dataLen)
				if nextStart > runEnd+gap || nextEnd-runStart > maxRead {
					break
				}
				runEnd = max(runEnd, nextEnd)
				endS++
			}
			for attempt := range 2 {
				view, perr := d.source.PinRange(ctx, int64(d.off+runStart), int64(runEnd-runStart))
				if perr != nil {
					return nil, nil, perr
				}
				if uint64(len(view.Data)) != runEnd-runStart {
					view.Release()
					if attempt == 0 {
						if inv, hasInv := d.source.(RangeInvalidator); hasInv {
							inv.InvalidateRange(int64(d.off+runStart), int64(runEnd-runStart))

							continue
						}
					}

					return nil, nil, ErrCorrupt
				}
				corrupt := false
				for k := s; k < endS; k++ {
					bit := uint64(slots[k].packedIdx) * slotBits
					at := bit >> 3
					span := min(slotSpan, d.slotsLen-at)
					if !d.checkPinnedPages(view.Data, runStart, at, span) {
						corrupt = true

						break
					}
					r.codes = view.Data[at-runStart:]
					r.putBit(packedData[k*r.stride:(k+1)*r.stride], int(bit&7))
				}
				view.Release()
				if !corrupt {
					break
				}
				if attempt == 0 {
					if inv, hasInv := d.source.(RangeInvalidator); hasInv {
						inv.InvalidateRange(int64(d.off+runStart), int64(runEnd-runStart))

						continue
					}
				}

				return nil, nil, ErrCorrupt
			}
			s = endS
		}
	}

	// Merge packed and exception strings back in uniqIdx order.
	valData := make([]byte, 0, len(packedData)+len(excData))
	valOffs := make([]uint32, len(uniqIdx)+1)
	si, ei := 0, 0
	for u := range len(uniqIdx) {
		valOffs[u] = uint32(len(valData))
		if si < len(slots) && int(slots[si].u) == u {
			valData = append(valData, packedData[si*d.reader.stride:(si+1)*d.reader.stride]...)
			si++
		} else {
			valData = append(valData, excData[excOffs[ei]:excOffs[ei+1]]...)
			ei++
		}
	}
	valOffs[len(uniqIdx)] = uint32(len(valData))

	return valData, valOffs, nil
}
