package part

import (
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

const (
	// wordRowsMinBytes is the minimum raw string bytes of a flat column in a
	// keyed part without word lists to build sampled word rows.
	wordRowsMinBytes = 256 << 10
	// wordRowsBudgetDiv caps the word-rows suffix at 1/24 of the preceding
	// encoded column bytes.
	wordRowsBudgetDiv = 24
	// wordRowsEntrySize is the fixed byte size of one directory entry:
	// uint16 token key + uint32 posting-list byte offset.
	wordRowsEntrySize = 6
	// wordRowsFooterSize is uint16 entry count + uint32 prefix CRC32C.
	wordRowsFooterSize = 6
	wordRowsMaxLists   = 128
)

// Large keyed blocks without word lists interleave old and recent text. For a
// selection of common tokens, the flat column records the rows in which they
// can occur. Hash collisions only add rows; every remaining row still needs
// its matcher.
type wordRowBuilder struct {
	used   int
	counts *[1 << 16]uint16
	slots  *[1 << 16]uint8
	keys   []uint16
	hashes []uint64
	lists  [wordRowsMaxLists]wordRows
}

type wordRows struct {
	key    uint16
	last   int
	deltas []byte
}

func (w *wordRowBuilder) reset() {
	if w.used == 0 {
		return
	}
	slots := w.slots
	for i := range w.used {
		slots[w.lists[i].key] = 0
	}
	w.used = 0
}

func (w *wordRowBuilder) retained() int {
	n := cap(w.keys)*2 + cap(w.hashes)*8
	if w.counts != nil {
		n += 1 << 17
	}
	if w.slots != nil {
		n += 1 << 16
	}
	for i := range w.lists {
		n += cap(w.lists[i].deltas)
	}

	return n
}

// sample chooses tokens common enough to occur in many blocks, but rare
// enough that ruling out a row usually avoids reading its text.
func (w *wordRowBuilder) sample(c *shred.Column) {
	w.reset()
	n := (c.Count + 7) / 8
	const minCount = 2
	maxCount := n / 16
	if maxCount < minCount {
		return
	}
	if w.counts == nil {
		w.counts = new([1 << 16]uint16)
	}
	if w.slots == nil {
		w.slots = new([1 << 16]uint8)
	}
	counts := w.counts
	capCount := uint16(maxCount)
	keys := w.keys[:0]
	for i := 0; i < c.Count; i += 8 {
		w.hashes = tokenfilter.AppendHashes(w.hashes[:0], c.Bytes(i))
		for _, hash := range w.hashes {
			k := uint16(hash)
			cnt := counts[k]
			if cnt == 0 {
				keys = append(keys, k)
			}
			if cnt <= capCount {
				counts[k] = cnt + 1
			}
		}
	}
	loCount := uint16(minCount)
	kept := 0
	for _, k := range keys {
		cnt := counts[k]
		if cnt < loCount || cnt > capCount {
			counts[k] = 0

			continue
		}
		keys[kept] = k
		kept++
	}
	keys = keys[:kept]
	slices.SortFunc(keys, func(a, b uint16) int {
		if d := cmp.Compare(counts[b], counts[a]); d != 0 {
			return d
		}

		return cmp.Compare(a, b)
	})
	slots := w.slots
	w.used = min(len(keys), len(w.lists))
	for i, k := range keys[:w.used] {
		v := &w.lists[i]
		v.key, v.last, v.deltas = k, -1, v.deltas[:0]
		slots[k] = uint8(i + 1)
	}
	// Restore counts to all-zero so the next sample avoids clearing 128 KiB.
	for _, k := range keys {
		counts[k] = 0
	}
	w.keys = keys
}

func (w *wordRowBuilder) add(row int, hashes []uint64) {
	slots := w.slots
	if slots == nil {
		return
	}
	for _, h := range hashes {
		if slot := slots[uint16(h)]; slot != 0 {
			v := &w.lists[(slot-1)&127]
			if row != v.last {
				d := uint64(row - v.last)
				switch {
				case d < 0x80:
					v.deltas = append(v.deltas, byte(d))
				case d < 0x4000:
					v.deltas = append(v.deltas, byte(d)|0x80, byte(d>>7))
				default:
					v.deltas = binary.AppendUvarint(v.deltas, d)
				}
				v.last = row
			}
		}
	}
}

// appendTo appends the posting lists, a sorted directory of six-byte
// entries, then the entry count and checksum of the preceding column bytes.
// It also computes ent.crc across the whole chunk through the suffix so
// finish does not re-hash the column bytes.
func (w *wordRowBuilder) appendTo(dst []byte, start int, ent *dirEntry) []byte {
	base := len(dst)
	budget := (base - start) / wordRowsBudgetDiv
	size, count := wordRowsFooterSize, 0
	for i := range w.used {
		v := &w.lists[i]
		if n := len(v.deltas) + wordRowsEntrySize; size+n <= budget {
			w.keys[count] = v.key
			count++
			size += n
		}
	}
	if count == 0 {
		return dst
	}
	keys := w.keys[:count]
	slices.Sort(keys)
	slots := w.slots
	for _, k := range keys {
		dst = append(dst, w.lists[(slots[k]-1)&127].deltas...)
	}
	at := 0
	for _, k := range keys {
		dst = binary.LittleEndian.AppendUint16(dst, k)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(at))
		at += len(w.lists[(slots[k]-1)&127].deltas)
	}
	prefixCRC := crc32.Checksum(dst[start:base], castagnoli)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(count))
	dst = binary.LittleEndian.AppendUint32(dst, prefixCRC)
	ent.extFlags |= flagWordRows
	ent.wordRows = uint32(size)
	ent.crc = crc32.Update(prefixCRC, castagnoli, dst[base:])

	return dst
}

// HasWordRows reports whether the unindexed flat string column carries
// sampled token postings at the end of its chunk.
func (c *ColumnRef) HasWordRows() bool {
	return !c.bad && c.extFlags&flagWordRows != 0
}

// wordRowsSpans appends to spans, once, the trailing sampled word-rows suffix
// of ref without advising the column's text.
func (b *Block) wordRowsSpans(spans [][2]uint32, ref *ColumnRef) [][2]uint32 {
	if ref.extFlags&flagWordRows == 0 || ref.wordRows == 0 || ref.wordRows > ref.length {
		return spans
	}
	if b.data != nil {
		p := b.part
		word, bit := soundBit(p.advisedIndex, ref.slot)
		if word.Load()&bit != 0 || p.advised[ref.slot>>6].Load()&bit != 0 {
			return spans
		}
		word.Or(bit)
	}

	return append(spans, [2]uint32{ref.off + ref.length - ref.wordRows, ref.off + ref.length})
}

// checkedWordRows verifies the trailing sampled word-rows suffix against the
// column checksum using the prefix CRC stored at the end of the suffix.
func (b *Block) checkedWordRows(ref *ColumnRef, suffix []byte) bool {
	word, bit := soundBit(b.part.soundIndex, ref.slot)
	if word.Load()&bit != 0 || b.part.sound[ref.slot>>6].Load()&bit != 0 {
		return true
	}
	if len(suffix) < wordRowsFooterSize {
		return false
	}
	prefixCRC := binary.LittleEndian.Uint32(suffix[len(suffix)-4:])
	if crc32.Update(prefixCRC, castagnoli, suffix) != ref.crc {
		return false
	}
	word.Or(bit)

	return true
}

func (b *Block) wordRowsSpan(ref *ColumnRef) ([]byte, error) {
	off := ref.off + ref.length - ref.wordRows
	if b.data != nil {
		if !b.noAhead && b.part.readAhead != nil && int64(ref.wordRows) >= b.part.minReadSize() {
			b.spans = b.wordRowsSpans(b.spans[:0], ref)
			b.advise(b.spans)
		}
		suffix := b.data[off : off+ref.wordRows]
		if !b.checkedWordRows(ref, suffix) {
			return nil, ErrCorrupt
		}

		return suffix, nil
	}

	return b.pinChecked(off, ref.wordRows, func(s []byte) bool {
		return b.checkedWordRows(ref, s)
	})
}

// FilterTokenRows narrows the sorted rows in place using any required token
// whose sampled postings are available. A column without postings keeps all
// rows.
func (b *Block) FilterTokenRows(ref *ColumnRef, tokens []uint64, rows []uint32) ([]uint32, error) {
	if ref.bad {
		return nil, ErrCorrupt
	}
	if ref.extFlags&flagWordRows == 0 || len(tokens) == 0 || len(rows) == 0 {
		return rows, nil
	}
	if ref.wordRows < wordRowsFooterSize || ref.wordRows > ref.length {
		return nil, ErrCorrupt
	}
	suffix, err := b.wordRowsSpan(ref)
	if err != nil {
		return nil, err
	}
	size := len(suffix)
	n := int(binary.LittleEndian.Uint16(suffix[size-wordRowsFooterSize:]))
	if n == 0 || size < wordRowsFooterSize+n*wordRowsEntrySize {
		return nil, ErrCorrupt
	}
	end := size - wordRowsFooterSize - n*wordRowsEntrySize
	dir := suffix[end : size-wordRowsFooterSize]
	_ = dir[n*wordRowsEntrySize-1]
	maxRow := b.Rows - 1
	for _, hash := range tokens {
		key := uint16(hash)
		loIdx, hiIdx := 0, n
		for loIdx < hiIdx {
			mid := int(uint(loIdx+hiIdx) >> 1)
			off := wordRowsEntrySize * mid
			if uint16(dir[off])|uint16(dir[off+1])<<8 < key {
				loIdx = mid + 1
			} else {
				hiIdx = mid
			}
		}
		if loIdx == n {
			continue
		}
		off := wordRowsEntrySize * loIdx
		if uint16(dir[off])|uint16(dir[off+1])<<8 != key {
			continue
		}
		lo := int(binary.LittleEndian.Uint32(dir[off+2:]))
		hi := end
		if loIdx+1 < n {
			hi = int(binary.LittleEndian.Uint32(dir[off+wordRowsEntrySize+2:]))
		}
		if lo < 0 || lo > hi || hi > end {
			return nil, ErrCorrupt
		}
		list := suffix[lo:hi]
		out, ri, i, last := 0, 0, 0, -1
		target := rows[0]
		nRows, nList := len(rows), len(list)
		for i < nList {
			var delta uint64
			b0 := list[i]
			if b0 < 0x80 {
				if b0 == 0 {
					return nil, ErrCorrupt
				}
				delta = uint64(b0)
				i++
			} else if i+1 < nList && list[i+1] < 0x80 {
				delta = uint64(b0&0x7f) | uint64(list[i+1])<<7
				if delta == 0 {
					return nil, ErrCorrupt
				}
				i += 2
			} else {
				var k int
				delta, k = binary.Uvarint(list[i:])
				if k <= 0 || delta == 0 {
					return nil, ErrCorrupt
				}
				i += k
			}
			if delta > uint64(maxRow-last) {
				return nil, ErrCorrupt
			}
			last += int(delta)
			u := uint32(last)
			if u < target {
				continue
			}
			for u > target {
				ri++
				if ri == nRows {
					goto doneToken
				}
				target = rows[ri]
			}
			if u == target {
				rows[out] = u
				out++
				ri++
				if ri == nRows {
					goto doneToken
				}
				target = rows[ri]
			}
		}
	doneToken:
		rows = rows[:out]
		if out == 0 {
			return rows, nil
		}
	}

	return rows, nil
}

func decodeWordRowDelta(list []byte, i int) (delta uint64, step int, ok bool) {
	b0 := list[i]
	if b0 < 0x80 {
		if b0 == 0 {
			return 0, 0, false
		}

		return uint64(b0), 1, true
	}
	if i+1 < len(list) && list[i+1] < 0x80 {
		d := uint64(b0&0x7f) | uint64(list[i+1])<<7
		if d == 0 {
			return 0, 0, false
		}

		return d, 2, true
	}
	d, k := binary.Uvarint(list[i:])
	if k <= 0 || d == 0 {
		return 0, 0, false
	}

	return d, k, true
}

// TokenRows decodes into dst[:0] the sorted candidate row IDs for tokens using
// any sampled postings stored in ref's word-rows suffix. It reports ok=false
// when ref has no word rows or none of tokens is sampled.
func (b *Block) TokenRows(ref *ColumnRef, tokens []uint64, dst []uint32) ([]uint32, bool, error) {
	if ref.bad {
		return dst[:0], false, ErrCorrupt
	}
	if ref.extFlags&flagWordRows == 0 || len(tokens) == 0 {
		return dst[:0], false, nil
	}
	if ref.wordRows < wordRowsFooterSize || ref.wordRows > ref.length {
		return dst[:0], false, ErrCorrupt
	}
	suffix, err := b.wordRowsSpan(ref)
	if err != nil {
		return dst[:0], false, err
	}
	size := len(suffix)
	n := int(binary.LittleEndian.Uint16(suffix[size-wordRowsFooterSize:]))
	if n == 0 || size < wordRowsFooterSize+n*wordRowsEntrySize {
		return dst[:0], false, ErrCorrupt
	}
	end := size - wordRowsFooterSize - n*wordRowsEntrySize
	dir := suffix[end : size-wordRowsFooterSize]
	_ = dir[n*wordRowsEntrySize-1]

	type span struct{ lo, hi int }
	var stack [8]span
	matched := stack[:0]
	for _, hash := range tokens {
		key := uint16(hash)
		loIdx, hiIdx := 0, n
		for loIdx < hiIdx {
			mid := int(uint(loIdx+hiIdx) >> 1)
			off := wordRowsEntrySize * mid
			if uint16(dir[off])|uint16(dir[off+1])<<8 < key {
				loIdx = mid + 1
			} else {
				hiIdx = mid
			}
		}
		if loIdx == n {
			continue
		}
		off := wordRowsEntrySize * loIdx
		if uint16(dir[off])|uint16(dir[off+1])<<8 != key {
			continue
		}
		lo := int(binary.LittleEndian.Uint32(dir[off+2:]))
		hi := end
		if loIdx+1 < n {
			hi = int(binary.LittleEndian.Uint32(dir[off+wordRowsEntrySize+2:]))
		}
		if lo < 0 || lo > hi || hi > end {
			return dst[:0], false, ErrCorrupt
		}
		matched = append(matched, span{lo: lo, hi: hi})
	}
	if len(matched) == 0 {
		return dst[:0], false, nil
	}
	best := 0
	for k := 1; k < len(matched); k++ {
		if matched[k].hi-matched[k].lo < matched[best].hi-matched[best].lo {
			best = k
		}
	}
	matched[0], matched[best] = matched[best], matched[0]

	maxRow := b.Rows - 1
	list := suffix[matched[0].lo:matched[0].hi]
	rows := dst[:0]
	last := -1
	for i := 0; i < len(list); {
		delta, step, ok := decodeWordRowDelta(list, i)
		if !ok || delta > uint64(maxRow-last) {
			return dst[:0], false, ErrCorrupt
		}
		i += step
		last += int(delta)
		rows = append(rows, uint32(last))
	}
	for k := 1; k < len(matched) && len(rows) > 0; k++ {
		list = suffix[matched[k].lo:matched[k].hi]
		out, ri, last, nRows := 0, 0, -1, len(rows)
		target := rows[0]
		for j := 0; j < len(list); {
			delta, step, ok := decodeWordRowDelta(list, j)
			if !ok || delta > uint64(maxRow-last) {
				return dst[:0], false, ErrCorrupt
			}
			j += step
			last += int(delta)
			u := uint32(last)
			if u < target {
				continue
			}
			for u > target {
				ri++
				if ri == nRows {
					goto doneSpan
				}
				target = rows[ri]
			}
			if u == target {
				rows[out] = u
				out++
				ri++
				if ri == nRows {
					goto doneSpan
				}
				target = rows[ri]
			}
		}
	doneSpan:
		rows = rows[:out]
	}

	return rows, true, nil
}
