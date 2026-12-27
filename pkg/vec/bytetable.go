package vec

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

const (
	// tableChunkBits is the number of ids, as a power of two, whose hashes
	// and key places share a chunk; chunks never move, so a table grows
	// without copying what it holds.
	tableChunkBits = 12
	tableChunk     = 1 << tableChunkBits
	// tablePageBits is the size of a page of keys as a power of two.
	tablePageBits = 16
	tablePage     = 1 << tablePageBits
	tableMinSlots = 256
	// tableWideSlots is the number of slots from which a table grows by
	// doubling.
	tableWideSlots = 1 << 18
	// tableFingerprint and tablePartition carve out the middle hash bits that
	// KeyPartitions.PartitionOf reads; ByteTable probes with the low bits and
	// stores the top 7 bits as SwissTable H2 control tags.
	tableFingerprint = 16
	tablePartition   = 16
	// ctrlGroupSize is the 16-slot SIMD probe width and mirror-tail length.
	ctrlGroupSize = 16
	// tableMaxKeys is the number of keys a ByteTable holds at most.
	tableMaxKeys = 1 << 30
	// tableMaxPages is the number of pages that the place of a key can
	// name.
	tableMaxPages = 1 << (32 - tablePageBits)
)

// tableSlots holds the entry arrays of tables between their uses, tableCtrl
// holds their 16-byte-mirrored control-byte arrays, and tableRows holds the
// buffers of their lookups by batch.
var (
	tableSlots mem.Sized[uint64]
	tableCtrl  ctrlPool
	tableRows  mem.Sized[uint32]
)

// ctrlPool pools control-byte slices of exact length (1<<k)+ctrlGroupSize so
// power-of-two slot tables do not round up to 2x capacity for the 16-byte
// mirror tail.
type ctrlPool struct {
	classes [bits.UintSize]sync.Pool
}

func (p *ctrlPool) Get(slots int) []uint8 {
	class := bits.TrailingZeros(uint(slots))
	size := slots + ctrlGroupSize
	if v, ok := p.classes[class].Get().(*uint8); ok {
		return unsafe.Slice(v, size)
	}

	return make([]uint8, size)
}

func (p *ctrlPool) Put(s []uint8) {
	c := cap(s)
	if c <= ctrlGroupSize {
		return
	}
	slots := c - ctrlGroupSize
	if slots&(slots-1) != 0 {
		return
	}
	p.classes[bits.TrailingZeros(uint(slots))].Put(unsafe.SliceData(s[:c]))
}

// ctrlH2 returns the occupied-slot control byte for hash h: bit 7 is always
// set so occupied slots never collide with the 0x00 empty sentinel.
func ctrlH2(h uint64) uint8 { return uint8(0x80 | (h >> 57)) }

// ByteTable assigns dense ids, in insertion order, to distinct byte keys, so
// per-group state can live in caller-owned slices indexed by id. Keys,
// their hashes and their places come from an arena in chunks that stay
// where they are; the control bytes and entry slots come from pools that
// Release returns them to. Nothing in it holds a pointer.
type ByteTable struct {
	arena *mem.Arena
	// ctrl holds one SwissTable control byte per slot plus a 16-byte mirror
	// of ctrl[0:16] so unaligned 16-byte SIMD loads at any i & mask never
	// wrap out of bounds. 0x00 is empty; 0x80|h2(7b) is occupied.
	ctrl []uint8
	// entries holds, per occupied slot, the arena key location in the high
	// 32 bits and the full 32-bit (id + 1) in the low 32 bits.
	entries []uint64
	n       int
	// hashes and locs hold, per id, the hash of the key and its place: the
	// page in the bits above tablePageBits and the offset in it below.
	hashes [][]uint64
	locs   [][]uint32
	// pages hold the keys, each after its length as a varint; page is the
	// one being filled, at offset at.
	pages [][]byte
	page  int
	at    int
	// cand and pending are the buffers of a lookup by batch.
	cand    []uint64
	pending []uint32
	// touched takes the reads that only warm the cache, so that they are
	// not dropped.
	touched uint64
}

// NewByteTable returns a table that allocates from a.
func NewByteTable(a *mem.Arena) *ByteTable {
	t := &ByteTable{arena: a}
	t.setSlots(tableMinSlots)

	return t
}

func (t *ByteTable) setSlots(n int) {
	tableSlots.Put(t.entries)
	tableCtrl.Put(t.ctrl)
	t.entries = tableSlots.Get(n)
	t.ctrl = tableCtrl.Get(n)
	// Clearing only ctrl suffices because entries[slot] is never read unless
	// ctrl[slot] holds a non-zero H2 tag.
	clear(t.ctrl)
}

// setCtrl writes h2 at slot and mirrors it into the 16-byte tail when slot < 16.
func setCtrl(ctrl []uint8, numSlots, slot uint64, h2 uint8) {
	ctrl[slot] = h2
	if slot < ctrlGroupSize {
		ctrl[slot+numSlots] = h2
	}
}

// SetArena makes a the arena that the table allocates from, for a table
// that goroutines take turns to add keys to, each from an arena of its own.
// What the table holds stays where it is, so every arena it was given must
// outlive it.
func (t *ByteTable) SetArena(a *mem.Arena) { t.arena = a }

// Clear removes every key and keeps the table's memory.
func (t *ByteTable) Clear() {
	clear(t.ctrl)
	t.n, t.page, t.at = 0, 0, 0
}

// Release returns the memory that does not belong to the arena; the table
// must not be used afterwards.
func (t *ByteTable) Release() {
	tableSlots.Put(t.entries)
	tableCtrl.Put(t.ctrl)
	tableSlots.Put(t.cand)
	tableRows.Put(t.pending)
	t.entries, t.ctrl, t.cand, t.pending = nil, nil, nil, nil
}

// Retained returns the bytes the table holds outside its arena.
func (t *ByteTable) Retained() int {
	return 8*(cap(t.entries)+cap(t.cand)) + cap(t.ctrl) + 4*cap(t.pending)
}

// Len returns the number of distinct keys.
func (t *ByteTable) Len() int { return t.n }

// Full reports whether the keys take half of the pages or of the ids that a
// table has: a caller that can do without the keys it holds should then
// clear it.
func (t *ByteTable) Full() bool { return t.page >= tableMaxPages/2 || t.n >= tableMaxKeys/2 }

// Key returns the key with the given id.
func (t *ByteTable) Key(id int) []byte {
	return t.keyAt(t.locs[id>>tableChunkBits][id&(tableChunk-1)])
}

func (t *ByteTable) keyAt(loc uint32) []byte {
	p := t.pages[loc>>tablePageBits][loc&(tablePage-1):]
	if n := int(p[0]); n < 0x80 {
		return p[1 : 1+n]
	}

	return longKey(p)
}

// longKey returns the key at the start of p whose length takes more than a
// byte.
func longKey(p []byte) []byte {
	n, used := binary.Uvarint(p)

	return p[used : used+int(n)]
}

// KeyHash returns the hash of the key with the given id.
func (t *ByteTable) KeyHash(id int) uint64 { return t.hashes[id>>tableChunkBits][id&(tableChunk-1)] }

// ID returns the id of key, adding it when absent.
func (t *ByteTable) ID(key []byte) int { return t.IDHashed(key, Hash(key)) }

// LookupHashed returns the id of key if present, or (-1, false) without
// modifying the table. Uses SIMD SwissTable probing when enabled.
func (t *ByteTable) LookupHashed(key []byte, h uint64) (int, bool) {
	if t == nil || t.n == 0 {
		return -1, false
	}
	h2 := ctrlH2(h)
	entries := t.entries
	mask := uint64(len(entries) - 1)
	i := h & mask
	switch t.ctrl[i] {
	case h2:
		s := entries[i]
		kp := t.pages[s>>(32+tablePageBits)][s>>32&(tablePage-1):]
		switch n := int(kp[0]); {
		case n >= 0x80:
			if string(longKey(kp)) == string(key) {
				return int(uint32(s)) - 1, true
			}
		case n == len(key) && string(kp[1:1+n]) == string(key):
			return int(uint32(s)) - 1, true
		}
	case 0:
		return -1, false
	}
	ctrlBase := unsafe.Pointer(unsafe.SliceData(t.ctrl))
	stride := uint64(0)
	for {
		p := unsafe.Add(ctrlBase, i)
		var eqMask, emptyMask uint64
		if SIMD {
			eqMask = matchCtrlByte16SIMD(p, h2)
			emptyMask = matchCtrlEmpty16SIMD(p)
		} else {
			eqMask = matchCtrlByte16Scalar(p, h2)
			emptyMask = matchCtrlByte16Scalar(p, 0)
		}
		for eqMask != 0 {
			b := uint64(bits.TrailingZeros64(eqMask) >> ctrlBitShift)
			eqMask &= eqMask - 1
			s := entries[(i+b)&mask]
			kp := t.pages[s>>(32+tablePageBits)][s>>32&(tablePage-1):]
			switch n := int(kp[0]); {
			case n >= 0x80:
				if string(longKey(kp)) != string(key) {
					continue
				}
			case n != len(key) || string(kp[1:1+n]) != string(key):
				continue
			}
			return int(uint32(s)) - 1, true
		}
		if emptyMask != 0 {
			return -1, false
		}
		stride += ctrlGroupSize
		i = (i + stride) & mask
	}
}

// IDHashed is ID for a caller that already has Hash(key).
func (t *ByteTable) IDHashed(key []byte, h uint64) int {
	h2 := ctrlH2(h)
	entries := t.entries
	mask := uint64(len(entries) - 1)
	i := h & mask
	// Fast direct-slot check avoids SIMD domain-crossing overhead on uncollided
	// lookups and empty-slot inserts; ByteTable has no tombstones, so ctrl[i]==0
	// guarantees absence.
	switch t.ctrl[i] {
	case h2:
		s := entries[i]
		kp := t.pages[s>>(32+tablePageBits)][s>>32&(tablePage-1):]
		switch n := int(kp[0]); {
		case n >= 0x80:
			if string(longKey(kp)) == string(key) {
				return int(uint32(s)) - 1
			}
		case n == len(key) && string(kp[1:1+n]) == string(key):
			return int(uint32(s)) - 1
		}
	case 0:
		return t.add(i, h, h2, key)
	}
	if !SIMD {
		return t.idHashedScalar(key, h)
	}
	ctrlBase := unsafe.Pointer(unsafe.SliceData(t.ctrl))
	stride := uint64(0)
	for {
		p := unsafe.Add(ctrlBase, i)
		eqMask := matchCtrlByte16SIMD(p, h2)
		for eqMask != 0 {
			b := uint64(bits.TrailingZeros64(eqMask) >> ctrlBitShift)
			eqMask &= eqMask - 1
			s := entries[(i+b)&mask]
			kp := t.pages[s>>(32+tablePageBits)][s>>32&(tablePage-1):]
			switch n := int(kp[0]); {
			case n >= 0x80:
				if string(longKey(kp)) != string(key) {
					continue
				}
			case n != len(key) || string(kp[1:1+n]) != string(key):
				continue
			}

			return int(uint32(s)) - 1
		}
		if emptyMask := matchCtrlEmpty16SIMD(p); emptyMask != 0 {
			slot := (i + uint64(bits.TrailingZeros64(emptyMask)>>ctrlBitShift)) & mask

			return t.add(slot, h, h2, key)
		}
		stride += ctrlGroupSize
		i = (i + stride) & mask
	}
}

func (t *ByteTable) idHashedScalar(key []byte, h uint64) int {
	h2 := ctrlH2(h)
	ctrlBase := unsafe.Pointer(unsafe.SliceData(t.ctrl))
	entries := t.entries
	mask := uint64(len(entries) - 1)
	i := h & mask
	stride := uint64(0)
	for {
		p := unsafe.Add(ctrlBase, i)
		eqMask := matchCtrlByte16Scalar(p, h2)
		for eqMask != 0 {
			b := uint64(bits.TrailingZeros64(eqMask) >> ctrlBitShift)
			eqMask &= eqMask - 1
			s := entries[(i+b)&mask]
			kp := t.pages[s>>(32+tablePageBits)][s>>32&(tablePage-1):]
			switch n := int(kp[0]); {
			case n >= 0x80:
				if string(longKey(kp)) != string(key) {
					continue
				}
			case n != len(key) || string(kp[1:1+n]) != string(key):
				continue
			}

			return int(uint32(s)) - 1
		}
		if emptyMask := matchCtrlByte16Scalar(p, 0); emptyMask != 0 {
			slot := (i + uint64(bits.TrailingZeros64(emptyMask)>>ctrlBitShift)) & mask

			return t.add(slot, h, h2, key)
		}
		stride += ctrlGroupSize
		i = (i + stride) & mask
	}
}

// add stores a key that the table does not hold, whose probe ended at the
// empty slot, and returns its id.
func (t *ByteTable) add(slot, h uint64, h2 uint8, key []byte) int {
	size := len(key)
	need := size + 1
	if size >= 0x80 {
		need = size + binary.MaxVarintLen32
	}
	id := t.n
	if id >= tableMaxKeys {
		panic("vec: a byte table holds no more keys")
	}
	if t.page >= len(t.pages) || t.at+need > len(t.pages[t.page]) {
		t.nextPage(need)
	}
	p := t.pages[t.page]
	at := t.at
	loc := uint32(t.page)<<tablePageBits | uint32(at)
	if size < 0x80 {
		p[at] = byte(size)
		at++
	} else {
		at += binary.PutUvarint(p[at:], uint64(size))
	}
	t.at = at + copy(p[at:], key)
	chunk, in := id>>tableChunkBits, id&(tableChunk-1)
	if chunk == len(t.hashes) {
		t.hashes = append(t.hashes, mem.Raw[uint64](t.arena, tableChunk, tableChunk))
		t.locs = append(t.locs, mem.Raw[uint32](t.arena, tableChunk, tableChunk))
	}
	t.hashes[chunk][in], t.locs[chunk][in] = h, loc
	setCtrl(t.ctrl, uint64(len(t.entries)), slot, h2)
	t.entries[slot] = uint64(loc)<<32 | uint64(uint32(id)+1)
	t.n++
	if 4*t.n > 3*len(t.entries) {
		t.grow()
	}

	return id
}

// nextPage makes the page being filled one with room for need bytes: one
// that the table kept through a Clear, or a new one, which a key longer than
// a page has to itself.
func (t *ByteTable) nextPage(need int) {
	if len(t.pages) != 0 {
		t.page++
	}
	t.at = 0
	for i := t.page; i < len(t.pages); i++ {
		if len(t.pages[i]) >= need {
			t.pages[t.page], t.pages[i] = t.pages[i], t.pages[t.page]

			return
		}
	}
	if len(t.pages) >= tableMaxPages {
		panic("vec: a byte table holds no more pages of keys")
	}
	size := max(need, tablePage)
	t.pages = append(t.pages, mem.Raw[byte](t.arena, size, size))
	last := len(t.pages) - 1
	t.pages[t.page], t.pages[last] = t.pages[last], t.pages[t.page]
}

// grow gives the keys more slots once they exceed 75% load, and tells every
// key its new one: four times the slots while those are few, and twice as
// many once the slots are most of the table's memory.
func (t *ByteTable) grow() {
	if len(t.entries) < tableWideSlots {
		t.setSlots(4 * len(t.entries))
	} else {
		t.setSlots(2 * len(t.entries))
	}
	ctrl := t.ctrl
	ctrlBase := unsafe.Pointer(unsafe.SliceData(ctrl))
	entries := t.entries
	numSlots := uint64(len(entries))
	mask := numSlots - 1
	id := 0
	for c, chunk := range t.hashes {
		locs := t.locs[c]
		for in, h := range chunk[:min(tableChunk, t.n-id)] {
			i := h & mask
			stride := uint64(0)
			for {
				var emptyMask uint64
				if SIMD {
					emptyMask = matchCtrlEmpty16SIMD(unsafe.Add(ctrlBase, i))
				} else {
					emptyMask = matchCtrlByte16Scalar(unsafe.Add(ctrlBase, i), 0)
				}
				if emptyMask != 0 {
					slot := (i + uint64(bits.TrailingZeros64(emptyMask)>>ctrlBitShift)) & mask
					setCtrl(ctrl, numSlots, slot, ctrlH2(h))
					entries[slot] = uint64(locs[in])<<32 | uint64(uint32(id)+1)

					break
				}
				stride += ctrlGroupSize
				i = (i + stride) & mask
			}
			id++
		}
		if id == t.n {
			break
		}
	}
}

// Keys are the keys of a batch: key j is the bytes of Data from
// Offsets[r] to Offsets[r+1], where r is Rows[j], or j when Rows is nil.
type Keys struct {
	Data    []byte
	Offsets []uint32
	Rows    []uint32
}

func (k *Keys) at(j int) []byte {
	r := j
	if k.Rows != nil {
		r = int(k.Rows[j])
	}

	return k.Data[k.Offsets[r]:k.Offsets[r+1]]
}

// IDs sets ids[j] to the id of key j of keys, whose hash is hashes[j], and
// adds the keys the table does not hold in the order of the batch. It looks
// the keys up side by side, so that a table too large for the cache answers
// several at once; with warm set it also reads warm[id*stride] for every key
// that it finds, which leaves the caller's state of those keys in the cache.
func (t *ByteTable) IDs(ids []uint32, hashes []uint64, keys *Keys, warm []int64, stride int) {
	n := len(ids)
	if n == 0 {
		return
	}
	if cap(t.cand) < n {
		tableSlots.Put(t.cand)
		tableRows.Put(t.pending)
		t.cand, t.pending = tableSlots.Get(n), tableRows.Get(n)
	}
	cand := t.cand[:n]
	candSlots := t.pending[:n]
	hashes = hashes[:n]
	ctrl := t.ctrl
	ctrlBase := unsafe.Pointer(unsafe.SliceData(ctrl))
	entries := t.entries
	startCap := len(entries)
	mask := uint64(startCap - 1)
	// High bit marks an empty slot found on first probe (no matching H2 in the
	// probe sequence), allowing direct insertion in Pass 3 without re-probing.
	const slotEmptyBit = uint32(1) << 31
	// Pass 1A probes only the 16-slot control-byte groups (8x smaller than
	// entries) so ctrl stays cache-resident without eviction from entry reads.
	if SIMD {
		for j, h := range hashes {
			h2 := ctrlH2(h)
			i := h & mask
			if c := ctrl[i]; c == 0 {
				candSlots[j] = slotEmptyBit | uint32(i)

				continue
			} else if c == h2 {
				candSlots[j] = uint32(i)

				continue
			}
			probeStride := uint64(0)
			var sl uint32
			for {
				p := unsafe.Add(ctrlBase, i)
				if eqMask := matchCtrlByte16SIMD(p, h2); eqMask != 0 {
					b := uint64(bits.TrailingZeros64(eqMask) >> ctrlBitShift)
					sl = uint32((i + b) & mask)

					break
				}
				if emptyMask := matchCtrlEmpty16SIMD(p); emptyMask != 0 {
					b := uint64(bits.TrailingZeros64(emptyMask) >> ctrlBitShift)
					sl = slotEmptyBit | uint32((i+b)&mask)

					break
				}
				probeStride += ctrlGroupSize
				i = (i + probeStride) & mask
			}
			candSlots[j] = sl
		}
	} else {
		for j, h := range hashes {
			h2 := ctrlH2(h)
			i := h & mask
			if c := ctrl[i]; c == 0 {
				candSlots[j] = slotEmptyBit | uint32(i)

				continue
			} else if c == h2 {
				candSlots[j] = uint32(i)

				continue
			}
			probeStride := uint64(0)
			var sl uint32
			for {
				p := unsafe.Add(ctrlBase, i)
				if eqMask := matchCtrlByte16Scalar(p, h2); eqMask != 0 {
					b := uint64(bits.TrailingZeros64(eqMask) >> ctrlBitShift)
					sl = uint32((i + b) & mask)

					break
				}
				if emptyMask := matchCtrlByte16Scalar(p, 0); emptyMask != 0 {
					b := uint64(bits.TrailingZeros64(emptyMask) >> ctrlBitShift)
					sl = slotEmptyBit | uint32((i+b)&mask)

					break
				}
				probeStride += ctrlGroupSize
				i = (i + probeStride) & mask
			}
			candSlots[j] = sl
		}
	}
	// Pass 1B streams entry reads independently across the batch for full MLP.
	for j, sl := range candSlots {
		if sl&slotEmptyBit != 0 {
			cand[j] = 0

			continue
		}
		cand[j] = entries[sl]
	}
	// Pass 2 touches the key page and optional caller state for each matched
	// candidate before Pass 3 verifies key bytes.
	touched := t.touched
	for _, s := range cand {
		if s == 0 {
			continue
		}
		loc := uint32(s >> 32)
		touched ^= uint64(t.pages[loc>>tablePageBits][loc&(tablePage-1)])
		if stride > 0 && len(warm) > 0 {
			touched ^= uint64(warm[int(uint32(s)-1)*stride])
		}
	}
	t.touched = touched
	// Pass 3 verifies matched keys, directly inserts absent keys whose empty
	// slot is still free (no duplicate earlier in the batch and no resize),
	// and falls back to IDHashed only on H2 collisions, batch duplicates, or
	// post-grow slots.
	for j, s := range cand {
		if s != 0 && string(t.keyAt(uint32(s>>32))) == string(keys.at(j)) {
			ids[j] = uint32(s) - 1

			continue
		}
		if sl := candSlots[j]; sl&slotEmptyBit != 0 && len(t.entries) == startCap {
			slot := uint64(sl &^ slotEmptyBit)
			if t.ctrl[slot] == 0 {
				h := hashes[j]
				ids[j] = uint32(t.add(slot, h, ctrlH2(h), keys.at(j)))

				continue
			}
		}
		ids[j] = uint32(t.IDHashed(keys.at(j), hashes[j]))
	}
}
