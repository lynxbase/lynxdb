package part

import (
	"encoding/binary"
	"hash/crc32"
	"sync/atomic"
)

// The text of a large string or variant column, the values of a flat chunk
// or the entries of a dictionary, is kept in pages that decode apart from
// each other, so that a search reads the pages that hold the rows its index
// names and not the whole column. Pages are large, as the window of the
// compressor is: text cut into pages of 64 KiB took up to 9% more on the
// corpora measured, and pages of 1 MiB at most 1.6% more. One rule cuts every column: a page closes once it holds at
// least the larger of pageValues and the column's values over maxPages, and
// at least the larger of pageBytes and the column's bytes over maxPages, or
// before a value that would take it past four times those bytes. A value
// longer than that is a page of its own. Pages beyond maxPages, which only
// such values make, join their neighbours.
const (
	pageValues = 1024
	pageBytes  = 1 << 20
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

// appendPages appends the values laid end to end in data, of the lengths
// lens, as a paged section of the pages cuts gives.
func (bc *blobCodec) appendPages(dst, data []byte, lens []int64, cuts []int, s *encodeScratch) []byte {
	pages := s.pages[:0]
	sizes := s.pageSizes[:0]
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
	table := s.pageTable[:0]
	table = binary.AppendUvarint(table, uint64(len(data)))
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
// slices, and reports whether it is sound: the table's checksum holds and
// its sizes add up to the body.
func parsePages(payload []byte, t *pageTable) bool {
	src := payload
	raw, n := binary.Uvarint(src)
	if n <= 0 || raw > maxSectionSize {
		return false
	}
	src = src[n:]
	count, n := binary.Uvarint(src)
	if n <= 0 || count == 0 || count > maxPages+1 {
		return false
	}
	src = src[n:]
	t.raw = raw
	t.values, t.sizes, t.crcs = t.values[:0], t.sizes[:0], t.crcs[:0]
	for i := uint64(0); i < 2*count; i++ {
		v, n := binary.Uvarint(src)
		if n <= 0 || v > maxSectionSize {
			return false
		}
		src = src[n:]
		if i < count {
			t.values = append(t.values, uint32(v))
		} else {
			t.sizes = append(t.sizes, uint32(v))
		}
	}
	if len(src) < 4*int(count)+4 {
		return false
	}
	for i := uint64(0); i < count; i++ {
		t.crcs = append(t.crcs, binary.LittleEndian.Uint32(src[4*i:]))
	}
	tableLen := len(payload) - len(src) + 4*int(count)
	if crc32.Checksum(payload[:tableLen], castagnoli) != binary.LittleEndian.Uint32(src[4*count:]) {
		return false
	}
	t.body = src[4*count+4:]
	total := 0
	for _, n := range t.sizes {
		total += int(n)
	}

	return total == len(t.body)
}

// readPages decodes every page of the paged section at the start of src
// into buf, end to end, and returns them and what follows the section.
func readPages(src []byte, buf *[]byte, t *pageTable) (data, rest []byte, err error) {
	payload, rest, stored, err := readBlob(src, buf)
	if err != nil || !stored || !parsePages(payload, t) {
		return nil, nil, ErrCorrupt
	}
	// The payload lies in src, so buf is free to take the pages.
	out := grow(*buf, int(t.raw))[:0]
	body := t.body
	for i, size := range t.sizes {
		section := body[:size]
		body = body[size:]
		if crc32.Checksum(section, castagnoli) != t.crcs[i] {
			return nil, nil, ErrCorrupt
		}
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
	if flags&flagSparse != 0 && len(rest) > 0 {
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
		rest, _ = skipInts(rest, values)
	}

	return len(chunk) - len(rest)
}

// soundBit returns the word of bits and the bit in it that stand for the
// column of slot.
func soundBit(bits []atomic.Uint64, slot uint32) (word *atomic.Uint64, bit uint64) {
	return &bits[slot>>6], uint64(1) << (slot & 63)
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

// checkedCodes reports whether the codes of the chunk of a dictionary column
// match their checksum.
func (b *Block) checkedCodes(ref *ColumnRef, chunk []byte) bool {
	word, bit := soundBit(b.part.soundCodes, ref.slot)
	if word.Load()&bit != 0 || b.part.sound[ref.slot>>6].Load()&bit != 0 {
		return true
	}
	if crc32.Checksum(chunk[ref.head:], castagnoli) != ref.crc {
		return false
	}
	word.Or(bit)

	return true
}
