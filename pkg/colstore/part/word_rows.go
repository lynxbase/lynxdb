package part

import (
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"sort"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// Large keyed blocks interleave old and recent text. For a selection of
// common tokens, the flat column records the rows in which they can occur.
// Hash collisions only add rows. Every remaining row still needs its matcher.
type wordRowBuilder struct {
	used   int
	counts []uint16
	slots  []uint8
	keys   []uint16
	hashes []uint64
	lists  [128]wordRows
}

type wordRows struct {
	key    uint16
	last   int
	deltas []byte
}

func (w *wordRowBuilder) retained() int {
	n := cap(w.counts)*2 + cap(w.slots) + cap(w.keys)*2 + cap(w.hashes)*8
	for i := range w.lists {
		n += cap(w.lists[i].deltas)
	}
	return n
}

// sample chooses tokens common enough to occur in many blocks, but rare
// enough that ruling out a row usually avoids reading its text.
func (w *wordRowBuilder) sample(c *shred.Column) {
	w.counts = grow(w.counts, 1<<16)
	w.slots = grow(w.slots, 1<<16)
	clear(w.counts)
	clear(w.slots)
	keys := w.keys[:0]
	n := (c.Count + 7) / 8
	for i := 0; i < c.Count; i += 8 {
		w.hashes = tokenfilter.AppendHashes(w.hashes[:0], c.Bytes(i))
		for _, hash := range w.hashes {
			k := uint16(hash)
			if w.counts[k] == 0 {
				keys = append(keys, k)
			}
			if int(w.counts[k]) <= n/16 {
				w.counts[k]++
			}
		}
	}
	keys = slices.DeleteFunc(keys, func(k uint16) bool { return int(w.counts[k]) < max(2, n/256) || int(w.counts[k]) > n/16 })
	slices.SortFunc(keys, func(a, b uint16) int {
		if d := cmp.Compare(w.counts[b], w.counts[a]); d != 0 {
			return d
		}
		return cmp.Compare(a, b)
	})
	w.keys = keys
	w.used = min(len(keys), len(w.lists))
	for i, k := range keys[:w.used] {
		v := &w.lists[i]
		v.key, v.last, v.deltas = k, -1, v.deltas[:0]
		w.slots[k] = uint8(i + 1)
	}
}

func (w *wordRowBuilder) add(row int, hashes []uint64) {
	for _, h := range hashes {
		if slot := w.slots[uint16(h)]; slot != 0 {
			v := &w.lists[slot-1]
			if row != v.last {
				v.deltas = binary.AppendUvarint(v.deltas, uint64(row-v.last))
				v.last = row
			}
		}
	}
}

// appendTo appends the posting lists, a sorted directory of six-byte
// entries, then the entry count, suffix size and checksum of the preceding
// column bytes. A reader can verify just this suffix against the column
// checksum before using it to skip text.
func (w *wordRowBuilder) appendTo(dst []byte, start int, ent *dirEntry) []byte {
	base := len(dst)
	budget := (base - start) / 24
	size, count := 10, 0
	for _, v := range w.lists[:w.used] {
		if n := len(v.deltas) + 6; size+n <= budget {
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
	for _, k := range keys {
		dst = append(dst, w.lists[w.slots[k]-1].deltas...)
	}
	at := 0
	for _, k := range keys {
		dst = binary.LittleEndian.AppendUint16(dst, k)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(at))
		at += len(w.lists[w.slots[k]-1].deltas)
	}
	dst = binary.LittleEndian.AppendUint16(dst, uint16(count))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(size))
	ent.flags |= flagWordRows
	return binary.LittleEndian.AppendUint32(dst, crc32.Checksum(dst[start:base], castagnoli))
}

// AheadWordRows requests the posting lists together before the worker
// decodes timestamps. Keyed mappings use random-access advice, so faulting
// the footer first would otherwise read the lists a page at a time.
func (b *Block) AheadWordRows(ref *ColumnRef) {
	if ref == nil || ref.flags&flagWordRows == 0 || b.part.readAhead == nil {
		return
	}
	bit := uint64(1) << (ref.slot & 63)
	p := b.part
	asked := &p.advisedHead[ref.slot>>6]
	if p.advised[ref.slot>>6].Load()&bit == 0 && asked.Load()&bit == 0 {
		asked.Or(bit)
		// A suffix of at most 1/24 of the preceding bytes occupies at
		// most 1/25 of the stored chunk, including the suffix itself.
		n := int(ref.length) / 25
		p.readAhead(b.start+int(ref.off)+int(ref.length)-n, n)
	}
}

// FilterTokenRows narrows the sorted rows in place using a required token
// whose postings are available. A column without postings keeps all rows.
func (b *Block) FilterTokenRows(ref *ColumnRef, tokens []uint64, rows []uint32) ([]uint32, error) {
	if ref.bad {
		return nil, ErrCorrupt
	}
	if ref.flags&flagWordRows == 0 {
		return rows, nil
	}
	chunk := b.data[ref.off : ref.off+ref.length]
	if len(chunk) < 10 {
		return nil, ErrCorrupt
	}
	footer := chunk[len(chunk)-10:]
	n := int(binary.LittleEndian.Uint16(footer))
	size := int(binary.LittleEndian.Uint32(footer[2:]))
	if n == 0 || size < 10+n*6 || size > len(chunk) {
		return nil, ErrCorrupt
	}
	suffix := chunk[len(chunk)-size:]
	prefixCRC := binary.LittleEndian.Uint32(footer[6:])
	word, bit := &b.part.soundHead[ref.slot>>6], uint64(1)<<(ref.slot&63)
	if word.Load()&bit == 0 {
		if crc32.Update(prefixCRC, castagnoli, suffix) != ref.crc {
			return nil, ErrCorrupt
		}
		word.Or(bit)
	}
	end := size - 10 - n*6
	dir := suffix[end:]
	for _, hash := range tokens {
		key := uint16(hash)
		i := sort.Search(n, func(i int) bool { return binary.LittleEndian.Uint16(dir[6*i:]) >= key })
		if i == n || binary.LittleEndian.Uint16(dir[6*i:]) != key {
			continue
		}
		lo := int(binary.LittleEndian.Uint32(dir[6*i+2:]))
		hi := end
		if i+1 < n {
			hi = int(binary.LittleEndian.Uint32(dir[6*i+8:]))
		}
		if lo < 0 || lo > hi || hi > end {
			return nil, ErrCorrupt
		}
		list := suffix[lo:hi]
		out := rows[:0]
		last := -1
		for len(list) > 0 && len(rows) > 0 {
			delta, k := binary.Uvarint(list)
			if k <= 0 || delta == 0 || delta > uint64(b.Rows-1-last) {
				return nil, ErrCorrupt
			}
			last += int(delta)
			list = list[k:]
			for len(rows) > 0 && rows[0] < uint32(last) {
				rows = rows[1:]
			}
			if len(rows) > 0 && rows[0] == uint32(last) {
				out = append(out, rows[0])
				rows = rows[1:]
			}
		}
		return out, nil
	}
	return rows, nil
}
