package part

import (
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// The text of a large string or variant column, the values of a flat chunk
// or the entries of a dictionary, is kept in pages that decode apart from
// each other, so that a search reads only the pages that hold the rows its
// index or unlisted-token page-mask filter names and not the whole column.
// One rule cuts every column: a page closes once it holds at least the larger
// of pageValues and the column's values over maxPages, and at least the larger
// of pageBytes and the column's bytes over maxPages, or before a value that
// would take it past four times those bytes. A value longer than that is a
// page of its own. Pages beyond maxPages, which only such values make, join
// their neighbours.
const (
	pageValues = 256
	pageBytes  = 256 << 10
	// maxPages bounds the pages of a column, so that a set of them is one
	// word.
	maxPages = 64
	// pagedFrom is the raw size from which a column's text is paged.
	pagedFrom = 16 << 10
)

// pageCuts appends to dst the number of values of each page of values of
// the lengths lens, pages of at least so many bytes.
func pageCuts(dst []int, lens []int64, bytes int) []int {
	total := int64(0)
	for _, n := range lens {
		total += n
	}
	target := max(int64(bytes), (total+maxPages-1)/maxPages)
	least := max(pageValues, (len(lens)+maxPages-1)/maxPages)
	start := len(dst)
	values, raw := 0, int64(0)
	for _, n := range lens {
		if values > 0 && raw+n > 4*target {
			dst, values, raw = append(dst, values), 0, 0
		}
		values, raw = values+1, raw+n
		if values >= least && raw >= target || raw >= 4*target {
			dst, values, raw = append(dst, values), 0, 0
		}
	}
	if values > 0 || len(dst) == start {
		dst = append(dst, values)
	}
	for cuts := dst[start:]; len(cuts) > maxPages; cuts = dst[start:] {
		// Join the two neighbours with the fewest values.
		k := 0
		for i := 1; i+1 < len(cuts); i++ {
			if cuts[i]+cuts[i+1] < cuts[k]+cuts[k+1] {
				k = i
			}
		}
		cuts[k] += cuts[k+1]
		dst = append(dst[:start+k+1], dst[start+k+2:]...)
	}

	return dst
}

// A paged section is a stored section, so that what skips a section skips
// it, whose payload is
//
//	uvarint   raw bytes of all pages
//	uvarint   pages
//	uvarint   values of each page
//	uvarint   bytes of each page's section
//	u32       CRC32C of each page's section
//	u32       CRC32C of the table above
//	sections  one per page, as appendBlob writes them

type pageScratch struct {
	bc   blobCodec
	zbuf []byte
	out  []byte
}

var pageScratchPool = mem.Pool[pageScratch]{Reset: func(p *pageScratch) bool {
	p.out = p.out[:0]
	p.zbuf = p.zbuf[:0]

	return cap(p.out)+cap(p.zbuf)+cap(p.bc.again) <= 8<<20
}}

// appendPages appends the values laid end to end in data, of the lengths
// lens, as a paged section of the pages cuts gives.
func (bc *blobCodec) appendPages(dst, data []byte, lens []int64, cuts []int, s *encodeScratch) []byte {
	return bc.appendPagesParallel(dst, data, lens, cuts, s, nil)
}

func (bc *blobCodec) appendPagesParallel(dst, data []byte, lens []int64, cuts []int, s *encodeScratch, acquireCore func() (func(), bool)) []byte {
	pages := s.pages[:0]
	sizes := s.pageSizes[:0]
	if len(cuts) >= 2 && acquireCore != nil {
		var releases [15]func()
		want := min(len(cuts)-1, len(releases))
		acquired := 0
		for acquired < want {
			rel, ok := acquireCore()
			if !ok {
				break
			}
			releases[acquired] = rel
			acquired++
		}
		if acquired > 0 {
			defer func() {
				for i := range acquired {
					if releases[i] != nil {
						releases[i]()
						releases[i] = nil
					}
				}
			}()
			var spans [maxPages][2]int
			from, at := 0, 0
			for i, n := range cuts {
				end := from
				for _, l := range lens[at : at+n] {
					end += int(l)
				}
				spans[i] = [2]int{from, end}
				from, at = end, at+n
			}
			numWorkers := 1 + acquired
			var workers [16]*pageScratch
			for k := range numWorkers {
				ps := pageScratchPool.Get()
				ps.bc.codec, ps.bc.level = bc.codec, bc.level
				workers[k] = ps
			}
			defer func() {
				for k := range numWorkers {
					if workers[k] != nil {
						pageScratchPool.Put(workers[k])
					}
				}
			}()
			var pageWorker [maxPages]int
			var pageOff [maxPages][2]int
			var next atomic.Int32
			run := func(workerID int) {
				ps := workers[workerID]
				for {
					idx := int(next.Add(1)) - 1
					if idx >= len(cuts) {
						return
					}
					sp := spans[idx]
					fromOut := len(ps.out)
					ps.out = ps.bc.appendBlob(ps.out, data[sp[0]:sp[1]], &ps.zbuf)
					pageWorker[idx] = workerID
					pageOff[idx] = [2]int{fromOut, len(ps.out)}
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
					run(id)
				}()
			}
			run(0)
			wg.Wait()
			for i := range acquired {
				releases[i]()
				releases[i] = nil
			}
			if err := panics.Err(); err != nil {
				panic(err)
			}
			for i := range cuts {
				out := workers[pageWorker[i]].out[pageOff[i][0]:pageOff[i][1]]
				pages = append(pages, out...)
				sizes = append(sizes, len(out))
			}
			return finishPagedSection(dst, len(data), cuts, pages, sizes, s)
		}
	}
	from, at := 0, 0
	for _, n := range cuts {
		end := from
		for _, l := range lens[at : at+n] {
			end += int(l)
		}
		before := len(pages)
		pages = bc.appendBlob(pages, data[from:end], &s.zbuf)
		sizes = append(sizes, len(pages)-before)
		from, at = end, at+n
	}

	return finishPagedSection(dst, len(data), cuts, pages, sizes, s)
}

func finishPagedSection(dst []byte, rawLen int, cuts []int, pages []byte, sizes []int, s *encodeScratch) []byte {
	table := s.pageTable[:0]
	table = binary.AppendUvarint(table, uint64(rawLen))
	table = binary.AppendUvarint(table, uint64(len(cuts)))
	for _, n := range cuts {
		table = binary.AppendUvarint(table, uint64(n))
	}
	for _, n := range sizes {
		table = binary.AppendUvarint(table, uint64(n))
	}
	off := 0
	for _, n := range sizes {
		table = binary.LittleEndian.AppendUint32(table, crc32.Checksum(pages[off:off+n], castagnoli))
		off += n
	}
	table = binary.LittleEndian.AppendUint32(table, crc32.Checksum(table, castagnoli))
	dst = binary.AppendUvarint(dst, uint64(len(table)+len(pages))<<2|blobStored)
	dst = append(append(dst, table...), pages...)
	s.pages, s.pageSizes, s.pageTable = pages, sizes, table

	return dst
}

// pageTable is the parsed table of a paged section.
type pageTable struct {
	raw uint64
	// values, sizes and crcs hold per page its values, the bytes of its
	// section and their checksum; body holds the sections.
	values, sizes []uint32
	crcs          []uint32
	body          []byte
}

// parsePages parses the payload of a paged section into t, reusing its
// slices, and returns the byte offset of t.body within payload and whether
// the section is sound: the table's checksum holds and its sizes add up to
// the body.
func parsePages(payload []byte, t *pageTable) (bodyOff uint32, ok bool) {
	bodyOff, ok = parsePagesTable(payload, uint64(len(payload)), t)
	if !ok {
		return 0, false
	}
	t.body = payload[bodyOff:]

	return bodyOff, true
}

// parsePagesTable parses the page table from the start of src (which may be a
// prefix of a payload of payloadLen total bytes), verifies its checksum, and
// checks that bodyOff + sum(t.sizes) == payloadLen.
func parsePagesTable(src []byte, payloadLen uint64, t *pageTable) (bodyOff uint32, ok bool) {
	orig := src
	raw, n := binary.Uvarint(src)
	if n <= 0 || raw > maxSectionSize {
		return 0, false
	}
	src = src[n:]
	count, n := binary.Uvarint(src)
	if n <= 0 || count == 0 || count > maxPages {
		return 0, false
	}
	src = src[n:]
	t.raw = raw
	t.values, t.sizes, t.crcs = t.values[:0], t.sizes[:0], t.crcs[:0]
	for i := uint64(0); i < 2*count; i++ {
		v, n := binary.Uvarint(src)
		if n <= 0 || v > maxSectionSize {
			return 0, false
		}
		src = src[n:]
		if i < count {
			t.values = append(t.values, uint32(v))
		} else {
			t.sizes = append(t.sizes, uint32(v))
		}
	}
	if len(src) < 4*int(count)+4 {
		return 0, false
	}
	for i := uint64(0); i < count; i++ {
		t.crcs = append(t.crcs, binary.LittleEndian.Uint32(src[4*i:]))
	}
	tableLen := len(orig) - len(src) + 4*int(count)
	if crc32.Checksum(orig[:tableLen], castagnoli) != binary.LittleEndian.Uint32(src[4*count:]) {
		return 0, false
	}
	off := uint64(tableLen + 4)
	total := uint64(0)
	for _, sz := range t.sizes {
		total += uint64(sz)
	}
	if off+total != payloadLen {
		return 0, false
	}
	t.body = nil

	return uint32(off), true
}

// readPages decodes every page of the paged section at the start of src
// into buf, end to end, and returns them and what follows the section. The
// checksum of the chunk, which its reader takes, covers the pages read so.
func readPages(src []byte, buf *[]byte, t *pageTable) (data, rest []byte, err error) {
	payload, rest, stored, err := readBlob(src, buf)
	if err != nil || !stored {
		return nil, nil, ErrCorrupt
	}
	if _, ok := parsePages(payload, t); !ok {
		return nil, nil, ErrCorrupt
	}
	// The payload lies in src, so buf is free to take the pages.
	out := grow(*buf, int(t.raw))[:0]
	body := t.body
	for _, size := range t.sizes {
		section := body[:size]
		body = body[size:]
		if out, err = appendPage(out, section); err != nil {
			return nil, nil, err
		}
	}
	if uint64(len(out)) != t.raw {
		return nil, nil, ErrCorrupt
	}
	*buf = out

	return out, rest, nil
}

// appendPage appends the payload of the page section to out, decoding it in
// place when out has the room.
func appendPage(out, section []byte) ([]byte, error) {
	tail := out[len(out):]
	p, _, stored, err := readBlob(section, &tail)
	switch {
	case err != nil:
		return out, err
	case stored || len(p) == 0 || cap(out) == len(out) || &p[0] != &out[:len(out)+1][len(out)]:
		return append(out, p...), nil
	}

	return out[:len(out)+len(p)], nil
}

// pagedSize returns the raw bytes of the pages of the paged section at the
// start of src, or 0 when it does not parse.
func pagedSize(src []byte) uint32 {
	head, n := binary.Uvarint(src)
	if n <= 0 || head&3 != blobStored || head>>2 > uint64(len(src)-n) {
		return 0
	}
	raw, m := binary.Uvarint(src[n:])
	if m <= 0 || raw > maxSectionSize {
		return 0
	}

	return uint32(raw)
}

// pagesFront returns the bytes of a chunk of a paged column before its pages:
// its presence and the lengths of its values, or of a dictionary's entries
// after their number.
func pagesFront(chunk []byte, enc, flags uint8, count int) int {
	rest, ok := chunk, true
	if flags&flagSparse != 0 && flags&flagSharedPresence == 0 && len(rest) > 0 {
		rest, _, ok = skipBlob(rest[1:])
	}
	values := count
	if ok && enc == encDict {
		size, n := binary.Uvarint(rest)
		if ok = n > 0; ok {
			rest, values = rest[n:], int(size)
		}
	}
	if ok {
		rest, ok = skipInts(rest, values)
	}
	if ok && flags&flagPageFilter != 0 {
		rest, _, _ = skipPageFilter(rest)
	}

	return len(chunk) - len(rest)
}

func pagedFrontTailOK(rest []byte, hasPageFilter bool) bool {
	if !hasPageFilter {
		return len(rest) == 0
	}
	after, _, ok := skipPageFilter(rest)

	return ok && len(after) == 0
}

// soundBit returns the word of bits and the bit in it that stand for the
// column of slot.
func soundBit(bits []atomic.Uint64, slot uint32) (word *atomic.Uint64, bit uint64) {
	return &bits[slot>>6], uint64(1) << (slot & 63)
}

// checkedPresence reports whether the presence section of a sparse column
// matches its checksum, which it takes when it was not seen to since the
// last Recheck.
func (b *Block) checkedPresence(ref *ColumnRef, section []byte) bool {
	word, bit := soundBit(b.part.soundPresence, ref.slot)
	if word.Load()&bit != 0 {
		return true
	}
	if ref.flags&flagSharedPresence == 0 &&
		(b.part.sound[ref.slot>>6].Load()&bit != 0 || b.part.soundFront[ref.slot>>6].Load()&bit != 0 ||
			b.part.soundHead[ref.slot>>6].Load()&bit != 0) {
		return true
	}
	if crc32.Checksum(section, castagnoli) != ref.presenceCRC {
		return false
	}
	word.Or(bit)

	return true
}

// checkedFront reports whether the front of the chunk of a paged column
// matches its checksum, which it takes when it was not seen to since the
// last Recheck.
func (b *Block) checkedFront(ref *ColumnRef, chunk []byte) bool {
	word, bit := soundBit(b.part.soundFront, ref.slot)
	if word.Load()&bit != 0 || b.part.sound[ref.slot>>6].Load()&bit != 0 {
		return true
	}
	if crc32.Checksum(chunk[:ref.front], castagnoli) != ref.frontCRC {
		return false
	}
	word.Or(bit)

	return true
}

// checkedCodesSlice reports whether the codes slice of a dictionary column
// matches its checksum.
func (b *Block) checkedCodesSlice(ref *ColumnRef, codes []byte) bool {
	word, bit := soundBit(b.part.soundCodes, ref.slot)
	if word.Load()&bit != 0 || b.part.sound[ref.slot>>6].Load()&bit != 0 {
		return true
	}
	if crc32.Checksum(codes, castagnoli) != ref.crc {
		return false
	}
	word.Or(bit)

	return true
}

// TextOf fills dst with some values of the paged string column of ref and
// decodes only the pages that hold them: ids are ascending rows of a flat
// chunk that hold a value, or entries of a dictionary, as the lists of the
// column's index of words number them. dst gets the values in the order of
// ids in Data and Offsets. What it reads it checks against the checksums of
// the chunk's front and of each page. It returns the pages it decoded and
// the pages of the column.
func (b *Block) TextOf(ref *ColumnRef, ids []uint32, dst *vec.Column) (read, pages int, err error) {
	if ref.Blob() {
		return b.BlobTextOf(ref, ids, dst)
	}
	if ref.bad || ref.flags&flagPaged == 0 || ref.Kind != vec.KindString {
		return 0, 0, ErrCorrupt
	}
	if b.data != nil {
		if b.part.readAhead != nil {
			b.spans = b.frontSpans(b.spans[:0], ref)
			b.advise(b.spans)
		}
		chunk := b.data[ref.off : ref.off+ref.length]

		return b.textOfChunk(ref, chunk, ids, dst)
	}

	return b.textOfRemote(ref, ids, dst)
}

// textOfRemote implements TextOf over a remote PartSource, pinning only the
// column front, page table header, and the specific pages holding ids.
func (b *Block) textOfRemote(ref *ColumnRef, ids []uint32, dst *vec.Column) (read, pages int, err error) {
	// If the full chunk is already pinned (e.g. via Ahead), reuse it directly.
	if full, ok := b.findPinned(ref.off, ref.off+ref.length); ok {
		return b.textOfChunk(ref, full, ids, dst)
	}
	// Pin front plus up to 4 KiB of the paged section header/table (max 64
	// pages takes <= ~1.6 KiB).
	const tableProbe = 4096
	probeLen := min(ref.length, ref.front+tableProbe)
	if probeLen < ref.front {
		return 0, 0, ErrCorrupt
	}
	frontBuf, err := b.pinChecked(ref.off, probeLen, func(buf []byte) bool {
		return b.checkedFront(ref, buf)
	})
	if err != nil {
		return 0, 0, err
	}
	d := b.d
	rest, values := frontBuf[:ref.front], ref.Count
	var valid vec.Bitmap
	if ref.flags&flagSparse != 0 {
		if ref.enc == encDict {
			var ok bool
			if rest, ok = skipInlinePresence(ref, rest); !ok {
				return 0, 0, ErrCorrupt
			}
		} else {
			if rest, err = b.readColPresence(ref, rest, ref.Count, &d.valid); err != nil {
				return 0, 0, err
			}
			valid = d.valid.Valid
		}
	}
	if ref.enc == encDict {
		size, n := binary.Uvarint(rest)
		if n <= 0 || size < 2 || size > maxDictSize {
			return 0, 0, ErrCorrupt
		}
		rest, values, valid = rest[n:], int(size), nil
	}
	lens, rest, err := readInts(d.ints, rest, values, d)
	if err != nil || !pagedFrontTailOK(rest, ref.flags&flagPageFilter != 0) {
		return 0, 0, ErrCorrupt
	}
	d.ints = lens

	// Parse stored blob header and page table at ref.off + ref.front.
	afterFront := frontBuf[ref.front:]
	head, hn := binary.Uvarint(afterFront)
	if hn <= 0 || head&3 != blobStored {
		return 0, 0, ErrCorrupt
	}
	payloadLen := head >> 2
	if uint64(ref.front)+uint64(hn)+payloadLen > uint64(ref.length) {
		return 0, 0, ErrCorrupt
	}
	t := &d.pages
	bodyOff, ok := parsePagesTable(afterFront[hn:], payloadLen, t)
	if !ok {
		// Fall back to pinning the full chunk if the page table exceeded tableProbe
		// or failed CRC and needs RangeInvalidator retry.
		chunk, cerr := b.pinSpan(ref.off, ref.length)
		if cerr != nil {
			return 0, 0, cerr
		}

		return b.textOfChunk(ref, chunk, ids, dst)
	}
	bodyBase := ref.off + ref.front + uint32(hn) + bodyOff

	vals := d.vals[:0]
	v, row := 0, 0
	for k, id := range ids {
		if k > 0 && id <= ids[k-1] {
			return 0, len(t.values), ErrCorrupt
		}
		if valid != nil {
			v += bitsBetween(valid, row, int(id))
			row = int(id)
			vals = append(vals, uint32(v))
		} else {
			vals = append(vals, id)
		}
	}
	d.vals = vals

	// Coalesce only the uncached pages holding vals and pin them via b.advise.
	var cachedMask uint64
	if col := d.findCachedCol(b.part, b.index, ref.slot); col != nil {
		cachedMask = col.mask
	}
	spans, first, k := b.spans[:0], 0, 0
	at := bodyBase
	for pg, n := range t.values {
		end := first + int(n)
		if k < len(vals) && int(vals[k]) < end {
			if !(pg < maxPages && cachedMask&(uint64(1)<<pg) != 0) {
				spans = append(spans, [2]uint32{at, at + t.sizes[pg]})
			}
			for k < len(vals) && int(vals[k]) < end {
				k++
			}
		}
		first, at = end, at+t.sizes[pg]
	}
	b.spans = spans
	b.advise(spans)

	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, len(ids), vec.Flat, nil
	dst.Data, dst.Offsets = dst.Data[:0], append(dst.Offsets[:0], 0)
	word, sound := &b.part.soundPages[ref.slot], b.part.sound[ref.slot>>6].Load()&(1<<(ref.slot&63)) != 0
	first, k, at = 0, 0, bodyBase
	for pg, n := range t.values {
		pgSize := t.sizes[pg]
		end := first + int(n)
		if k == len(vals) || int(vals[k]) >= end {
			first = end
			at += pgSize

			continue
		}
		if int(vals[k]) < first || end > values {
			return read, len(t.values), ErrCorrupt
		}
		pageData := b.cachedTextPage(d, ref, pg)
		if pageData == nil {
			bit := uint64(1) << pg
			wantCRC := t.crcs[pg]
			section, perr := b.pinChecked(at, pgSize, func(sec []byte) bool {
				if sound || word.Load()&bit != 0 {
					return true
				}
				if crc32.Checksum(sec, castagnoli) != wantCRC {
					return false
				}
				word.Or(bit)

				return true
			})
			if perr != nil {
				return read, len(t.values), perr
			}
			if d.page, err = appendPage(d.page[:0], section); err != nil {
				return read, len(t.values), err
			}
			read++
			size := int64(0)
			for _, l := range lens[first:end] {
				size += l
			}
			if size != int64(len(d.page)) {
				return read, len(t.values), ErrCorrupt
			}
			pageData = d.page
			b.storeTextPage(d, ref, pg, pageData)
		}
		off, from := int64(0), first
		for ; k < len(vals) && int(vals[k]) < end; k++ {
			pos := int(vals[k])
			for ; from < pos; from++ {
				off += lens[from]
			}
			dst.Data = append(dst.Data, pageData[off:off+lens[pos]]...)
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
		first = end
		at += pgSize
	}
	if k != len(vals) {
		return read, len(t.values), ErrCorrupt
	}

	return read, len(t.values), nil
}

// maxBlockPageCacheBytes bounds the per-worker decompressed text-page cache
// retained while evaluating predicates on one open block.
const maxBlockPageCacheBytes = 4 << 20

// cachedTextPage returns the cached decompressed bytes of page pg for (b, ref),
// or nil on cache miss.
func (b *Block) cachedTextPage(d *decodeScratch, ref *ColumnRef, pg int) []byte {
	if pg >= maxPages {
		return nil
	}
	col := d.findCachedCol(b.part, b.index, ref.slot)
	if col != nil && col.mask&(uint64(1)<<pg) != 0 {
		if b.part.sound[ref.slot>>6].Load()&(1<<(ref.slot&63)) == 0 &&
			b.part.soundPages[ref.slot].Load()&(uint64(1)<<pg) == 0 {
			d.clearPageCache()
			return nil
		}
		return d.pageCacheBuf[col.off[pg]:col.end[pg]]
	}

	return nil
}

// storeTextPage caches the decompressed bytes of page pg for (b, ref) while
// staying within maxBlockPageCacheBytes across up to maxCachedBlockCols columns.
func (b *Block) storeTextPage(d *decodeScratch, ref *ColumnRef, pg int, page []byte) {
	if pg >= maxPages {
		return
	}
	if d.pageCachePart != b.part || d.pageCacheBlk != b.index {
		d.pageCachePart = b.part
		d.pageCacheBlk = b.index
		d.pageCacheColsLen = 0
		d.pageCacheBuf = d.pageCacheBuf[:0]
	}
	col := d.findCachedCol(b.part, b.index, ref.slot)
	if col == nil {
		if d.pageCacheColsLen >= maxCachedBlockCols {
			return
		}
		col = &d.pageCacheCols[d.pageCacheColsLen]
		col.slot = ref.slot
		col.mask = 0
		d.pageCacheColsLen++
	}
	if len(d.pageCacheBuf)+len(page) > maxBlockPageCacheBytes {
		return
	}
	off := uint32(len(d.pageCacheBuf))
	d.pageCacheBuf = append(d.pageCacheBuf, page...)
	col.off[pg] = off
	col.end[pg] = uint32(len(d.pageCacheBuf))
	col.mask |= uint64(1) << pg
}

func (b *Block) textOfChunk(ref *ColumnRef, chunk []byte, ids []uint32, dst *vec.Column) (read, pages int, err error) {
	if !b.checkedFront(ref, chunk) {
		return 0, 0, ErrCorrupt
	}
	d := b.d
	rest, values := chunk, ref.Count
	var valid vec.Bitmap
	if ref.flags&flagSparse != 0 {
		if ref.enc == encDict {
			var ok bool
			if rest, ok = skipInlinePresence(ref, chunk); !ok {
				return 0, 0, ErrCorrupt
			}
		} else {
			if rest, err = b.readColPresence(ref, chunk, ref.Count, &d.valid); err != nil {
				return 0, 0, err
			}
			valid = d.valid.Valid
		}
	}
	if ref.enc == encDict {
		size, n := binary.Uvarint(rest)
		if n <= 0 || size < 2 || size > maxDictSize {
			return 0, 0, ErrCorrupt
		}
		rest, values, valid = rest[n:], int(size), nil
	}
	lens, rest, err := readInts(d.ints, rest, values, d)
	if err != nil {
		return 0, 0, err
	}
	d.ints = lens
	if ref.flags&flagPageFilter != 0 {
		var ok bool
		if rest, _, ok = skipPageFilter(rest); !ok {
			return 0, 0, ErrCorrupt
		}
	}
	payload, afterBlob, stored, err := readBlob(rest, nil)
	t := &d.pages
	if err != nil || !stored {
		return 0, 0, ErrCorrupt
	}
	bodyOff, ok := parsePages(payload, t)
	if !ok {
		return 0, 0, ErrCorrupt
	}
	frontBodyOff := uint32(len(chunk)-len(rest)) + uint32(len(rest)-len(afterBlob)-len(payload)) + bodyOff
	// The value of each id: its row among the rows that hold one, for a
	// sparse flat chunk.
	vals := d.vals[:0]
	v, row := 0, 0
	for k, id := range ids {
		if k > 0 && id <= ids[k-1] {
			return 0, len(t.values), ErrCorrupt
		}
		if valid != nil {
			v += bitsBetween(valid, row, int(id))
			row = int(id)
			vals = append(vals, uint32(v))
		} else {
			vals = append(vals, id)
		}
	}
	d.vals = vals
	// The pages that hold them are asked for together before the first is
	// read, unless the whole chunk was.
	if b.part.readAhead != nil && b.part.advised[ref.slot>>6].Load()&(1<<(ref.slot&63)) == 0 {
		var cachedMask uint64
		if col := d.findCachedCol(b.part, b.index, ref.slot); col != nil {
			cachedMask = col.mask
		}
		spans, first, k := b.spans[:0], 0, 0
		at := ref.off + frontBodyOff
		for pg, n := range t.values {
			end := first + int(n)
			if k < len(vals) && int(vals[k]) < end {
				if !(pg < maxPages && cachedMask&(uint64(1)<<pg) != 0) {
					spans = append(spans, [2]uint32{at, at + t.sizes[pg]})
				}
				for k < len(vals) && int(vals[k]) < end {
					k++
				}
			}
			first, at = end, at+t.sizes[pg]
		}
		b.spans = spans
		b.advise(spans)
	}
	dst.Kind, dst.Rows, dst.Layout, dst.Valid = ref.Kind, len(ids), vec.Flat, nil
	dst.Data, dst.Offsets = dst.Data[:0], append(dst.Offsets[:0], 0)
	word, sound := &b.part.soundPages[ref.slot], b.part.sound[ref.slot>>6].Load()&(1<<(ref.slot&63)) != 0
	body, first, k := t.body, 0, 0
	for pg, n := range t.values {
		section := body[:t.sizes[pg]]
		body = body[t.sizes[pg]:]
		end := first + int(n)
		if k == len(vals) || int(vals[k]) >= end {
			first = end

			continue
		}
		if int(vals[k]) < first || end > values {
			return read, len(t.values), ErrCorrupt
		}
		pageData := b.cachedTextPage(d, ref, pg)
		if pageData == nil {
			if bit := uint64(1) << pg; !sound && word.Load()&bit == 0 {
				if crc32.Checksum(section, castagnoli) != t.crcs[pg] {
					return read, len(t.values), ErrCorrupt
				}
				word.Or(bit)
			}
			if d.page, err = appendPage(d.page[:0], section); err != nil {
				return read, len(t.values), err
			}
			read++
			size := int64(0)
			for _, l := range lens[first:end] {
				size += l
			}
			if size != int64(len(d.page)) {
				return read, len(t.values), ErrCorrupt
			}
			pageData = d.page
			b.storeTextPage(d, ref, pg, pageData)
		}
		off, from := int64(0), first
		for ; k < len(vals) && int(vals[k]) < end; k++ {
			at := int(vals[k])
			for ; from < at; from++ {
				off += lens[from]
			}
			dst.Data = append(dst.Data, pageData[off:off+lens[at]]...)
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
		first = end
	}
	if k != len(vals) {
		return read, len(t.values), ErrCorrupt
	}

	return read, len(t.values), nil
}

// ScanFilteredPages probes ref's unlisted-token page-mask filter with hashes
// (keeping only pages that match every hash), advises only the surviving
// pages, and streams each surviving page through a reusable single-page buffer
// into fn(firstVal, offsets, data).
//
// For encFlat columns, firstVal is the 0-based index among present values
// (0..ref.Count-1). For encDict columns, firstVal is the 0-based dictionary
// entry ID (0..dictSize-1).
//
// It returns read (pages decompressed), pages (total pages of ref), values
// (present values or dictionary entries when read > 0), and any error.
func (b *Block) ScanFilteredPages(ref *ColumnRef, hashes []uint64, fn func(firstVal int, offsets []uint32, data []byte)) (read, pages, values int, err error) {
	return b.scanFilteredPages(ref, hashes, false, fn)
}

// ScanFilteredPagesAny is ScanFilteredPages keeping pages that match at least
// one hash in hashes (for same-column OR word disjunctions).
func (b *Block) ScanFilteredPagesAny(ref *ColumnRef, hashes []uint64, fn func(firstVal int, offsets []uint32, data []byte)) (read, pages, values int, err error) {
	return b.scanFilteredPages(ref, hashes, true, fn)
}

func (b *Block) scanFilteredPages(ref *ColumnRef, hashes []uint64, anyHash bool, fn func(firstVal int, offsets []uint32, data []byte)) (read, pages, values int, err error) {
	if ref.bad || ref.flags&flagPaged == 0 || (ref.Kind != vec.KindString && ref.Kind != vec.KindVariant) {
		return 0, 0, 0, ErrCorrupt
	}
	if b.data != nil {
		if b.part.readAhead != nil {
			if ref.flags&flagPageFilter != 0 {
				b.spans = b.pageFilterFrontSpans(b.spans[:0], ref)
			} else {
				b.spans = b.frontSpans(b.spans[:0], ref)
			}
			b.advise(b.spans)
		}
		chunk := b.data[ref.off : ref.off+ref.length]

		return b.scanFilteredChunk(ref, chunk, hashes, anyHash, fn)
	}

	return b.scanFilteredRemote(ref, hashes, anyHash, fn)
}

func (b *Block) scanFilteredChunk(ref *ColumnRef, chunk []byte, hashes []uint64, anyHash bool, fn func(firstVal int, offsets []uint32, data []byte)) (read, pages, values int, err error) {
	if !b.checkedFront(ref, chunk) {
		return 0, 0, 0, ErrCorrupt
	}
	hasPF := ref.flags&flagPageFilter != 0
	var keep uint64
	var pfPages int
	if hasPF && len(hashes) > 0 {
		pf, ok := parsePageFilterTail(chunk[:ref.front])
		if !ok {
			return 0, 0, 0, ErrCorrupt
		}
		pfPages = int(pf.pages)
		keep = pf.probe(hashes, anyHash)
		if keep == 0 {
			return 0, pfPages, 0, nil
		}
	}
	d := b.d
	rest, ok := skipInlinePresence(ref, chunk[:ref.front])
	if !ok {
		return 0, 0, 0, ErrCorrupt
	}
	values = ref.Count
	if ref.enc == encDict {
		size, n := binary.Uvarint(rest)
		if n <= 0 || size < 2 || size > maxDictSize {
			return 0, 0, 0, ErrCorrupt
		}
		rest, values = rest[n:], int(size)
	}
	lens, rest, err := readInts(d.ints, rest, values, d)
	if err != nil || !pagedFrontTailOK(rest, hasPF) {
		return 0, 0, 0, ErrCorrupt
	}
	d.ints = lens
	payload, afterBlob, stored, err := readBlob(chunk[ref.front:], nil)
	t := &d.pages
	if err != nil || !stored {
		return 0, 0, 0, ErrCorrupt
	}
	bodyOff, ok := parsePages(payload, t)
	if !ok {
		return 0, 0, 0, ErrCorrupt
	}
	pages = len(t.values)
	if pfPages != 0 && pages != pfPages {
		return 0, 0, 0, ErrCorrupt
	}
	allPages := ^uint64(0) >> (64 - uint(pages))
	if pfPages == 0 {
		keep = allPages
	} else {
		keep &= allPages
	}
	if keep == 0 {
		return 0, pages, values, nil
	}
	frontBodyOff := ref.front + uint32(len(chunk[ref.front:])-len(afterBlob)-len(payload)) + bodyOff
	var cachedMask uint64
	if col := d.findCachedCol(b.part, b.index, ref.slot); col != nil {
		cachedMask = col.mask
	}
	if b.part.readAhead != nil && b.part.advised[ref.slot>>6].Load()&(1<<(ref.slot&63)) == 0 {
		var already uint64
		var advWord *atomic.Uint64
		if b.part.advisedPages != nil {
			advWord = &b.part.advisedPages[ref.slot]
			already = advWord.Load()
		}
		spans := b.spans[:0]
		var newly uint64
		at := ref.off + frontBodyOff
		for pg, sz := range t.sizes {
			bit := uint64(1) << uint(pg)
			if keep&bit != 0 && already&bit == 0 && !(pg < maxPages && cachedMask&bit != 0) {
				spans = append(spans, [2]uint32{at, at + sz})
				newly |= bit
			}
			at += sz
		}
		if advWord != nil && newly != 0 {
			advWord.Or(newly)
		}
		b.spans = spans
		b.advise(spans)
	}
	word, sound := &b.part.soundPages[ref.slot], b.part.sound[ref.slot>>6].Load()&(1<<(ref.slot&63)) != 0
	body, first := t.body, 0
	for pg, n := range t.values {
		pgSize := t.sizes[pg]
		section := body[:pgSize]
		body = body[pgSize:]
		end := first + int(n)
		bit := uint64(1) << uint(pg)
		if keep&bit == 0 {
			first = end

			continue
		}
		if end > values {
			return read, pages, values, ErrCorrupt
		}
		pageData := b.cachedTextPage(d, ref, pg)
		fromCache := pageData != nil
		if !fromCache {
			if !sound && word.Load()&bit == 0 {
				if crc32.Checksum(section, castagnoli) != t.crcs[pg] {
					return read, pages, values, ErrCorrupt
				}
				word.Or(bit)
			}
			if d.page, err = appendPage(d.page[:0], section); err != nil {
				return read, pages, values, err
			}
			read++
			pageData = d.page
		}
		offsets := grow(d.pageOffsets, int(n)+1)
		off := uint64(0)
		offsets[0] = 0
		for j, l := range lens[first:end] {
			if l < 0 {
				return read, pages, values, ErrCorrupt
			}
			off += uint64(l)
			offsets[j+1] = uint32(off)
		}
		d.pageOffsets = offsets
		if off != uint64(len(pageData)) {
			return read, pages, values, ErrCorrupt
		}
		if !fromCache {
			b.storeTextPage(d, ref, pg, pageData)
		}
		fn(first, offsets[:int(n)+1], pageData)
		first = end
	}

	return read, pages, values, nil
}

func (b *Block) scanFilteredRemote(ref *ColumnRef, hashes []uint64, anyHash bool, fn func(firstVal int, offsets []uint32, data []byte)) (read, pages, values int, err error) {
	if full, ok := b.findPinned(ref.off, ref.off+ref.length); ok {
		return b.scanFilteredChunk(ref, full, hashes, anyHash, fn)
	}
	const tableProbe = 4096
	probeLen := min(ref.length, ref.front+tableProbe)
	if probeLen < ref.front {
		return 0, 0, 0, ErrCorrupt
	}
	frontBuf, err := b.pinChecked(ref.off, probeLen, func(buf []byte) bool {
		return b.checkedFront(ref, buf)
	})
	if err != nil {
		return 0, 0, 0, err
	}
	hasPF := ref.flags&flagPageFilter != 0
	var keep uint64
	var pfPages int
	if hasPF && len(hashes) > 0 {
		pf, ok := parsePageFilterTail(frontBuf[:ref.front])
		if !ok {
			return 0, 0, 0, ErrCorrupt
		}
		pfPages = int(pf.pages)
		keep = pf.probe(hashes, anyHash)
		if keep == 0 {
			return 0, pfPages, 0, nil
		}
	}
	d := b.d
	rest, ok := skipInlinePresence(ref, frontBuf[:ref.front])
	if !ok {
		return 0, 0, 0, ErrCorrupt
	}
	values = ref.Count
	if ref.enc == encDict {
		size, n := binary.Uvarint(rest)
		if n <= 0 || size < 2 || size > maxDictSize {
			return 0, 0, 0, ErrCorrupt
		}
		rest, values = rest[n:], int(size)
	}
	lens, rest, err := readInts(d.ints, rest, values, d)
	if err != nil || !pagedFrontTailOK(rest, hasPF) {
		return 0, 0, 0, ErrCorrupt
	}
	d.ints = lens
	afterFront := frontBuf[ref.front:]
	head, hn := binary.Uvarint(afterFront)
	if hn <= 0 || head&3 != blobStored {
		return 0, 0, 0, ErrCorrupt
	}
	payloadLen := head >> 2
	if uint64(ref.front)+uint64(hn)+payloadLen > uint64(ref.length) {
		return 0, 0, 0, ErrCorrupt
	}
	t := &d.pages
	bodyOff, ok := parsePagesTable(afterFront[hn:], payloadLen, t)
	if !ok {
		chunk, cerr := b.pinSpan(ref.off, ref.length)
		if cerr != nil {
			return 0, 0, 0, cerr
		}

		return b.scanFilteredChunk(ref, chunk, hashes, anyHash, fn)
	}
	pages = len(t.values)
	if pfPages != 0 && pages != pfPages {
		return 0, 0, 0, ErrCorrupt
	}
	allPages := ^uint64(0) >> (64 - uint(pages))
	if pfPages == 0 {
		keep = allPages
	} else {
		keep &= allPages
	}
	if keep == 0 {
		return 0, pages, values, nil
	}
	bodyBase := ref.off + ref.front + uint32(hn) + bodyOff
	var cachedMask uint64
	if col := d.findCachedCol(b.part, b.index, ref.slot); col != nil {
		cachedMask = col.mask
	}
	spans := b.spans[:0]
	at := bodyBase
	for pg, sz := range t.sizes {
		if keep&(uint64(1)<<uint(pg)) != 0 && !(pg < maxPages && cachedMask&(uint64(1)<<pg) != 0) {
			spans = append(spans, [2]uint32{at, at + sz})
		}
		at += sz
	}
	b.spans = spans
	b.advise(spans)

	word, sound := &b.part.soundPages[ref.slot], b.part.sound[ref.slot>>6].Load()&(1<<(ref.slot&63)) != 0
	first := 0
	at = bodyBase
	for pg, n := range t.values {
		pgSize := t.sizes[pg]
		end := first + int(n)
		bit := uint64(1) << uint(pg)
		if keep&bit == 0 {
			first = end
			at += pgSize

			continue
		}
		if end > values {
			return read, pages, values, ErrCorrupt
		}
		pageData := b.cachedTextPage(d, ref, pg)
		fromCache := pageData != nil
		if !fromCache {
			wantCRC := t.crcs[pg]
			section, perr := b.pinChecked(at, pgSize, func(sec []byte) bool {
				if sound || word.Load()&bit != 0 {
					return true
				}
				if crc32.Checksum(sec, castagnoli) != wantCRC {
					return false
				}
				word.Or(bit)

				return true
			})
			if perr != nil {
				return read, pages, values, perr
			}
			if d.page, err = appendPage(d.page[:0], section); err != nil {
				return read, pages, values, err
			}
			read++
			pageData = d.page
		}
		offsets := grow(d.pageOffsets, int(n)+1)
		off := uint64(0)
		offsets[0] = 0
		for j, l := range lens[first:end] {
			if l < 0 {
				return read, pages, values, ErrCorrupt
			}
			off += uint64(l)
			offsets[j+1] = uint32(off)
		}
		d.pageOffsets = offsets
		if off != uint64(len(pageData)) {
			return read, pages, values, ErrCorrupt
		}
		if !fromCache {
			b.storeTextPage(d, ref, pg, pageData)
		}
		fn(first, offsets[:int(n)+1], pageData)
		first = end
		at += pgSize
	}

	return read, pages, values, nil
}

// decodePagedRows decodes only the pages of a paged flat string column that
// hold rows, laying the strings out at their original row positions in dst.
func (b *Block) decodePagedRows(ref *ColumnRef, rows []uint32, dst *vec.Column) error {
	if err := b.DecodePresence(ref, dst); err != nil {
		return err
	}
	b.pos = append(b.pos[:0], rows...)
	slices.Sort(b.pos)
	b.pos = slices.Compact(b.pos)
	n := 0
	for _, row := range b.pos {
		if int(row) < b.Rows && dst.IsValid(int(row)) {
			b.pos[n] = row
			n++
		}
	}
	b.pos = b.pos[:n]
	dst.Codes8, dst.Codes16 = dst.Codes8[:0], dst.Codes16[:0]
	dst.Offsets = grow(dst.Offsets, b.Rows+1)
	if len(b.pos) == 0 {
		dst.Data = dst.Data[:0]
		clear(dst.Offsets)

		return nil
	}
	if _, _, err := b.TextOf(ref, b.pos, &b.present); err != nil {
		return err
	}
	src := &b.present
	data := dst.Data[:0]
	at := 0
	for k, row := range b.pos {
		r := int(row)
		for ; at <= r; at++ {
			dst.Offsets[at] = uint32(len(data))
		}
		data = append(data, src.Data[src.Offsets[k]:src.Offsets[k+1]]...)
	}
	for ; at <= b.Rows; at++ {
		dst.Offsets[at] = uint32(len(data))
	}
	dst.Data = data

	return nil
}

// bitsBetween returns the set bits of b from lo up to hi.
func bitsBetween(b vec.Bitmap, lo, hi int) int {
	n := 0
	for lo < hi {
		span := min(64-lo&63, hi-lo)
		w := b[lo>>6] >> (uint(lo) & 63)
		if span < 64 {
			w &= 1<<uint(span) - 1
		}
		n += bits.OnesCount64(w)
		lo += span
	}

	return n
}

// indexSpans appends to spans, once until the pages of the part are let go
// of, the index of the words of the column of ref.
func (b *Block) indexSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if b.data != nil {
		word, bit := soundBit(b.part.advisedIndex, ref.slot)
		if word.Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}

	return append(spans, [2]uint32{ref.off + ref.length, ref.off + ref.length + ref.index})
}

// indexDirSpans appends to spans, once until the pages of the part are let go
// of, only the trailing directory region [indexDirOff, indexEnd) of the word
// index of ref (skipping the lists payload). Legacy parts without
// CompatIndexDirLen (ref.indexDir == 0) fall back to indexSpans.
func (b *Block) indexDirSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if ref.indexDir == 0 {
		return b.indexSpans(spans, ref)
	}
	if b.data != nil {
		p := b.part
		word, bit := soundBit(p.advisedIndexDir, ref.slot)
		if word.Load()&bit != 0 || p.advisedIndex[ref.slot>>6].Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}
	end := ref.off + ref.length + ref.index

	return append(spans, [2]uint32{end - ref.indexDir, end})
}

// indexReadSpans appends the directory span alone when a column's lists region
// is large enough to be partitioned into mini-sections, avoiding reading
// unused sections on cold disk or S3, and appends the full index span when
// lists are small (S == 1) or indexDir is absent on legacy parts.
func (b *Block) indexReadSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if ref.indexDir > 0 && ref.index-ref.indexDir > aheadFullIndexListsMax {
		return b.indexDirSpans(spans, ref)
	}

	return b.indexSpans(spans, ref)
}

// codesSpans appends to spans, once, what maps the entries of the
// dictionary column of ref to rows: its codes, which end where its index
// begins, and what before them DecodeCodes reads (the front of a paged chunk
// when sparse or unindexed, or the dictionary head of an unpaged chunk).
func (b *Block) codesSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if ref.enc != encDict {
		return spans
	}
	if ref.flags&flagPaged != 0 {
		if ref.flags&flagSparse != 0 || ref.index == 0 {
			spans = b.frontSpans(spans, ref)
		}
	} else if ref.flags&flagSparse != 0 || ref.index == 0 || (!b.hasWords(ref) && !b.hasGroupWordDirsReady(ref)) {
		spans = b.headSpans(spans, ref)
	}
	if ref.head >= ref.length {
		return spans
	}
	if b.data != nil {
		word, bit := soundBit(b.part.advisedCodes, ref.slot)
		if word.Load()&bit != 0 || b.part.advised[ref.slot>>6].Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}

	return append(spans, [2]uint32{ref.off + ref.head, ref.off + ref.length})
}

// headSpans appends to spans, once, the dictionary at the start of the
// chunk of the dictionary column of ref.
func (b *Block) headSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if ref.enc != encDict || ref.head == 0 {
		return spans
	}
	if b.data != nil {
		p := b.part
		word, bit := soundBit(p.advisedHead, ref.slot)
		if word.Load()&bit != 0 || p.advised[ref.slot>>6].Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}

	return append(spans, [2]uint32{ref.off, ref.off + ref.head})
}

// presenceSpans appends to spans, once, the presence bytes of the sparse
// column of ref.
func (b *Block) presenceSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if b.data != nil {
		p := b.part
		word, bit := soundBit(p.advisedPresence, ref.slot)
		if word.Load()&bit != 0 {
			return spans
		}
		if ref.flags&flagSharedPresence == 0 &&
			(p.advised[ref.slot>>6].Load()&bit != 0 || p.advisedFront[ref.slot>>6].Load()&bit != 0 ||
				p.advisedHead[ref.slot>>6].Load()&bit != 0) {
			return spans
		}
		word.Or(bit)
	}

	return append(spans, [2]uint32{ref.presenceOff, ref.presenceOff + ref.presence})
}

// frontSpans appends to spans, once, the front of the chunk of ref.
func (b *Block) frontSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if b.data != nil {
		p := b.part
		word, bit := soundBit(p.advisedFront, ref.slot)
		if word.Load()&bit != 0 || p.advised[ref.slot>>6].Load()&bit != 0 ||
			ref.front <= ref.head && p.advisedHead[ref.slot>>6].Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}

	return append(spans, [2]uint32{ref.off, ref.off + ref.front})
}

// pageFilterFrontSpans appends to spans, once, the front and pages-table prefix
// of a paged column carrying an unlisted-token page filter, leaving text pages
// to be advised selectively by ScanFilteredPages or AppendFilteredPageSpans.
func (b *Block) pageFilterFrontSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if b.data != nil {
		p := b.part
		word, bit := soundBit(p.advisedFront, ref.slot)
		if word.Load()&bit != 0 || p.advised[ref.slot>>6].Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}
	const tableProbe = 4096

	return append(spans, [2]uint32{ref.off, ref.off + min(ref.length, ref.front+tableProbe)})
}

// AppendLocalPageFilterFrontSpans appends to dst the part-absolute front and
// pages-table prefix (plus shared presence when separate) for a paged column
// carrying an unlisted-token page filter on a local part.
func (b *Block) AppendLocalPageFilterFrontSpans(dst [][2]uint64, ref *ColumnRef) [][2]uint64 {
	if b.noAhead || b.data == nil || b.part == nil || b.part.readAhead == nil || ref == nil || ref.bad {
		return dst
	}
	b.spans = b.spans[:0]
	if ref.flags&flagSharedPresence != 0 {
		b.spans = b.presenceSpans(b.spans, ref)
	}
	b.spans = b.pageFilterFrontSpans(b.spans, ref)
	base := uint64(b.start)
	for _, s := range b.spans {
		if s[1] > s[0] {
			dst = append(dst, [2]uint64{base + uint64(s[0]), base + uint64(s[1])})
		}
	}

	return dst
}

// AppendLocalDictHeadAndCodesSpans appends to dst the part-absolute dictionary
// head and codes spans (plus shared presence when separate) for an unpaged
// dictionary column on a local part.
func (b *Block) AppendLocalDictHeadAndCodesSpans(dst [][2]uint64, ref *ColumnRef) [][2]uint64 {
	if b.noAhead || b.data == nil || b.part == nil || b.part.readAhead == nil || ref == nil || ref.bad {
		return dst
	}
	b.spans = b.spans[:0]
	if ref.flags&flagSharedPresence != 0 {
		b.spans = b.presenceSpans(b.spans, ref)
	}
	b.spans = b.headSpans(b.spans, ref)
	b.spans = b.codesSpans(b.spans, ref)
	base := uint64(b.start)
	for _, s := range b.spans {
		if s[1] > s[0] {
			dst = append(dst, [2]uint64{base + uint64(s[0]), base + uint64(s[1])})
		}
	}

	return dst
}

// AppendFilteredPageSpans probes ref's unlisted-token page filter on a local
// part and appends any matching, not-yet-advised text page spans as
// part-absolute byte ranges into dst.
func (b *Block) AppendFilteredPageSpans(dst [][2]uint64, ref *ColumnRef, hashes []uint64, anyHash bool) [][2]uint64 {
	p := b.part
	if b.noAhead || b.data == nil || p == nil || p.readAhead == nil || ref == nil || ref.bad ||
		ref.flags&flagPageFilter == 0 || len(hashes) == 0 || ref.front > ref.length ||
		uint64(ref.off)+uint64(ref.length) > uint64(len(b.data)) {
		return dst
	}
	if p.advised[ref.slot>>6].Load()&(uint64(1)<<(ref.slot&63)) != 0 {
		return dst
	}
	chunk := b.data[ref.off : ref.off+ref.length]
	pf, ok := parsePageFilterTail(chunk[:ref.front])
	if !ok {
		return dst
	}
	keep := pf.probe(hashes, anyHash)
	if keep == 0 {
		return dst
	}
	afterFront := chunk[ref.front:]
	head, hn := binary.Uvarint(afterFront)
	if hn <= 0 || head&3 != blobStored {
		return dst
	}
	payloadLen := head >> 2
	if uint64(ref.front)+uint64(hn)+payloadLen > uint64(ref.length) {
		return dst
	}
	if b.d == nil {
		b.d = &b.ownD
	}
	t := &b.d.pages
	bodyOff, ok := parsePagesTable(afterFront[hn:], payloadLen, t)
	if !ok || len(t.values) != int(pf.pages) {
		return dst
	}
	allPages := ^uint64(0) >> (64 - uint(len(t.values)))
	keep &= allPages
	if keep == 0 {
		return dst
	}
	var cachedMask uint64
	if col := b.d.findCachedCol(p, b.index, ref.slot); col != nil {
		cachedMask = col.mask
	}
	var already uint64
	var advWord *atomic.Uint64
	if p.advisedPages != nil {
		advWord = &p.advisedPages[ref.slot]
		already = advWord.Load()
	}
	var newly uint64
	base := uint64(b.start)
	at := ref.off + ref.front + uint32(hn) + bodyOff
	for pg, sz := range t.sizes {
		bit := uint64(1) << uint(pg)
		if keep&bit != 0 && already&bit == 0 && !(pg < maxPages && cachedMask&bit != 0) && sz > 0 {
			dst = append(dst, [2]uint64{base + uint64(at), base + uint64(at+sz)})
			newly |= bit
		}
		at += sz
	}
	if advWord != nil && newly != 0 {
		advWord.Or(newly)
	}

	return dst
}

// AheadSearch asks for the bytes that searching the columns in refs reads
// first, in one request for each run of ranges that lie less than CoalesceGap
// apart, whatever their size: the index of words of an indexed column when its
// index will be consulted (string columns when indexStrings is set, and
// variant columns too when indexVariants is set), the dictionary at the start
// of a block-dictionary column, the presence of a sparse constant column, and
// the full chunk otherwise.
func (b *Block) AheadSearch(refs []*ColumnRef, indexStrings, indexVariants bool) {
	p := b.part
	remote := b.data == nil && p.source != nil
	if (p.readAhead == nil && !remote) || len(refs) == 0 {
		return
	}
	b.spans = b.spans[:0]
	for _, ref := range refs {
		if ref == nil || ref.bad {
			continue
		}
		if ref.index > 0 && (ref.Kind == vec.KindString && indexStrings || ref.Kind == vec.KindVariant && indexVariants) {
			if p.hasGroupWordIndex() {
				b.aheadGroupWordDirs(ref)
				if ref.wordListsLen <= aheadFullIndexListsMax {
					b.aheadGroupWordLists(ref)
				}
			} else {
				b.spans = b.indexReadSpans(b.spans, ref)
			}

			continue
		}
		if ref.flags&flagPageFilter != 0 && (ref.Kind == vec.KindString && indexStrings || ref.Kind == vec.KindVariant && indexVariants) {
			b.spans = b.frontSpans(b.spans, ref)

			continue
		}
		if ref.enc == encDict {
			b.spans = b.headSpans(b.spans, ref)

			continue
		}
		if ref.enc == encConst {
			if ref.flags&flagSparse == 0 {
				continue
			}
			b.spans = b.presenceSpans(b.spans, ref)

			continue
		}
		if ref.length == 0 {
			continue
		}
		if !remote {
			word, bit := soundBit(p.advised, ref.slot)
			if word.Load()&bit != 0 {
				continue
			}
			word.Or(bit)
		}
		b.spans = append(b.spans, [2]uint32{ref.off, ref.off + ref.length})
	}
	b.advise(b.spans)
}

// advise asks for the spans of the block, sorted and joined across small
// gaps, each as one read. On remote PartSource parts, coalesced runs are
// pinned into b.pins so subsequent chunk reads hit in-memory slices.
func (b *Block) advise(spans [][2]uint32) {
	p := b.part
	if b.noAhead || len(spans) == 0 {
		return
	}
	remote := b.data == nil && p.source != nil
	if p.readAhead == nil && !remote {
		return
	}
	gap := uint32(p.coalesceGap())
	if remote {
		// Drop spans already covered by a block pin so a later Ahead call
		// (for example, post-filter read-ahead after aheadOpen) never coalesces
		// a new span with an already-pinned column and re-fetches it.
		if b.nPins > 0 || len(b.extraPins) > 0 {
			kept := spans[:0]
			for _, s := range spans {
				if !b.hasPinned(s[0], s[1]) {
					kept = append(kept, s)
				}
			}
			spans = kept
			if len(spans) == 0 {
				return
			}
		}
		if len(spans) > 1 {
			slices.SortFunc(spans, func(x, y [2]uint32) int { return cmp.Compare(x[0], y[0]) })
		}
		maxSpan := uint32(p.maxReadSize())
		for i := 0; i < len(spans); {
			from, to := spans[i][0], spans[i][1]
			for i++; i < len(spans) && spans[i][0] <= to+gap; i++ {
				nextTo := max(to, spans[i][1])
				if maxSpan > 0 && nextTo-from > maxSpan {
					break
				}
				to = nextTo
			}
			if to > from {
				if _, err := b.pinSpan(from, to-from); err != nil {
					return
				}
			}
		}

		return
	}
	if len(spans) > 1 {
		slices.SortFunc(spans, func(x, y [2]uint32) int { return cmp.Compare(x[0], y[0]) })
	}
	for i := 0; i < len(spans); {
		from, to := spans[i][0], spans[i][1]
		for i++; i < len(spans) && spans[i][0] <= to+gap; i++ {
			to = max(to, spans[i][1])
		}
		p.readAhead(b.start+int(from), int(to-from))
	}
}

// aheadIndex asks for the index of the words of the column of ref, before
// it is first read.
func (b *Block) aheadIndex(ref *ColumnRef) {
	if b.part.readAhead != nil {
		b.spans = b.indexSpans(b.spans[:0], ref)
		b.advise(b.spans)
	}
}

// aheadIndexDir asks for only the directory region of the word index of ref
// before it is opened.
func (b *Block) aheadIndexDir(ref *ColumnRef) {
	if b.part.readAhead != nil {
		b.spans = b.indexDirSpans(b.spans[:0], ref)
		b.advise(b.spans)
	}
}

// aheadCodes asks for the codes of the dictionary column of ref, with the
// front of its chunk when that holds which rows have a value, before they
// are first read.
func (b *Block) aheadCodes(ref *ColumnRef) {
	if b.part.readAhead != nil {
		b.spans = b.codesSpans(b.spans[:0], ref)
		b.advise(b.spans)
	}
}

// AheadWordDirs advises the contiguous GroupWordDirs run for pathID in filter
// group group (local mmap: one readAhead per indexed kind of pathID in group;
// remote PartSource: PrefetchRanges). Safe to call on legacy parts (no-op).
func (p *Part) AheadWordDirs(group int, pathID uint32) {
	if !p.hasGroupWordIndex() || group < 0 || group >= len(p.groups) {
		return
	}
	g := &p.groups[group]
	if len(g.wordCols) == 0 {
		return
	}
	if p.readAhead != nil {
		for ci := range g.wordCols {
			col := &g.wordCols[ci]
			if col.pathID != pathID {
				continue
			}
			word, bit := &g.wordDirsAdvised[ci>>6], uint64(1)<<(uint(ci)&63)
			if word.Load()&bit != 0 {
				continue
			}
			word.Or(bit)
			p.readAhead(int(g.wordDirsOff+col.dirsOff), int(col.dirsLen))
		}

		return
	}
	if p.blocks == nil && p.source != nil {
		p.aheadWordDirsRemote(g, pathID)
	}
}

func (p *Part) aheadWordDirsRemote(g *filterGroup, pathID uint32) {
	var ranges [2]ByteRange
	nRanges := 0
	for ci := range g.wordCols {
		col := &g.wordCols[ci]
		if col.pathID != pathID {
			continue
		}
		word, bit := &g.wordDirsAdvised[ci>>6], uint64(1)<<(uint(ci)&63)
		if word.Load()&bit != 0 {
			continue
		}
		word.Or(bit)
		if nRanges < len(ranges) {
			ranges[nRanges] = ByteRange{Off: int64(g.wordDirsOff + col.dirsOff), Len: int64(col.dirsLen)}
			nRanges++
		}
	}
	if nRanges > 0 {
		p.source.PrefetchRanges(context.Background(), ranges[:nRanges])
	}
}

// hasGroupWordDirsReady reports whether ref's co-located GroupWordDirs entry is
// already in memory or advised/pinned, so DecodeCodes can take x.Universe()
// without reading an unpaged dictionary's head strings.
func (b *Block) hasGroupWordDirsReady(ref *ColumnRef) bool {
	p := b.part
	if !p.hasGroupWordIndex() {
		return false
	}
	g := &p.groups[p.groupOf(b.index)]
	if b.data != nil {
		ci, col := g.findWordCol(ref.PathID, ref.Kind)
		if col == nil {
			return false
		}

		return g.wordDirsAdvised[ci>>6].Load()&(uint64(1)<<(uint(ci)&63)) != 0
	}
	dirOff := g.wordDirsOff + uint64(ref.wordDirOff)
	_, ok := b.findGroupPinned(dirOff, dirOff+uint64(ref.indexDir))

	return ok
}

// aheadGroupWordDirs advises (local mmap) or pins (remote PartSource) the
// contiguous GroupWordDirs run for ref's (pathID, kind) in the block's filter
// group.
func (b *Block) aheadGroupWordDirs(ref *ColumnRef) {
	if b.noAhead {
		return
	}
	p := b.part
	if b.data != nil {
		if p.readAhead == nil {
			return
		}
		g := &p.groups[p.groupOf(b.index)]
		ci, col := g.findWordCol(ref.PathID, ref.Kind)
		if col == nil {
			return
		}
		word, bit := &g.wordDirsAdvised[ci>>6], uint64(1)<<(uint(ci)&63)
		if word.Load()&bit != 0 {
			return
		}
		word.Or(bit)
		p.readAhead(int(g.wordDirsOff+col.dirsOff), int(col.dirsLen))

		return
	}
	if p.source != nil {
		_, _ = b.pinGroupWordDirs(ref)
	}
}

// aheadGroupWordLists advises (local mmap) or pins (remote PartSource) the
// contiguous GroupWordLists run for a small single-section column in the
// block's filter group.
func (b *Block) aheadGroupWordLists(ref *ColumnRef) {
	if b.noAhead {
		return
	}
	p := b.part
	g := &p.groups[p.groupOf(b.index)]
	ci, col := g.findWordCol(ref.PathID, ref.Kind)
	if col == nil {
		return
	}
	if b.data != nil {
		if p.readAhead == nil {
			return
		}
		word, bit := &g.wordListsAdvised[ci>>6], uint64(1)<<(uint(ci)&63)
		if word.Load()&bit != 0 {
			return
		}
		word.Or(bit)
		p.readAhead(int(g.wordListsOff+col.listsOff), int(col.listsLen))

		return
	}
	if p.source != nil && col.listsLen <= uint64(p.maxReadSize()) {
		_, _ = b.pinPartSpan(g.wordListsOff+col.listsOff, col.listsLen)
	}
}

// advisePartSpans sorts and coalesces part-absolute byte ranges within
// CoalesceGap, advising them on local mmap or pinning them on remote PartSource.
func (b *Block) advisePartSpans(spans [][2]uint64) {
	p := b.part
	if b.noAhead || len(spans) == 0 {
		return
	}
	remote := b.data == nil && p.source != nil
	if p.readAhead == nil && !remote {
		return
	}
	gap := uint64(p.coalesceGap())
	slices.SortFunc(spans, func(x, y [2]uint64) int { return cmp.Compare(x[0], y[0]) })
	if remote {
		maxSpan := uint64(p.maxReadSize())
		for i := 0; i < len(spans); {
			from, to := spans[i][0], spans[i][1]
			for i++; i < len(spans) && spans[i][0] <= to+gap; i++ {
				nextTo := max(to, spans[i][1])
				if maxSpan > 0 && nextTo-from > maxSpan {
					break
				}
				to = nextTo
			}
			if to > from {
				if _, err := b.pinPartSpan(from, to-from); err != nil {
					return
				}
			}
		}

		return
	}
	for i := 0; i < len(spans); {
		from, to := spans[i][0], spans[i][1]
		for i++; i < len(spans) && spans[i][0] <= to+gap; i++ {
			to = max(to, spans[i][1])
		}
		p.readAhead(int(from), int(to-from))
	}
}
