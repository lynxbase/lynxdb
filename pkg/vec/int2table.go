package vec

import (
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

var (
	int2Slots mem.Sized[uint32]
	int2Keys  mem.Sized[int64]
)

// HashTwoInts hashes a pair of int64 values with two 128-bit wyhash-style
// multiplications. Its bit layout matches ByteTable and Int2Partitions: top 7
// bits hold the SwissTable H2 fingerprint, the middle bits pick the partition,
// and the low bits pick the slot.
func HashTwoInts(a, b int64) uint64 {
	hi1, lo1 := bits.Mul64(uint64(a)^hashP0, hashP1)
	hi2, lo2 := bits.Mul64((uint64(b)^hi1^lo1)^hashP2, hashP3)

	return hi2 ^ lo2
}

const (
	// Int2PageShift and Int2PageSize define the fixed group page size of
	// Int2Table so large high-cardinality tables grow in 64 KiB pooled pages
	// with zero slice copies and < 0.5% capacity overhead.
	Int2PageShift = 12
	Int2PageSize  = 1 << Int2PageShift // 4096 groups = 8192 int64s = 64 KiB
	Int2PageMask  = Int2PageSize - 1
)

// Int2Table assigns dense ids, in insertion order, to distinct (int64, int64)
// keys using a SIMD-accelerated SwissTable with paged contiguous key storage
// (2 int64s per id: page p holds keys for ids [p<<12, (p+1)<<12)).
type Int2Table struct {
	ctrl    []uint8
	entries []uint32
	pages   [][]int64
	n       int
	touched uint64
}

// NewInt2Table returns an empty Int2Table ready for inserts.
func NewInt2Table() *Int2Table {
	t := &Int2Table{}
	t.setSlots(tableMinSlots)

	return t
}

func (t *Int2Table) setSlots(n int) {
	int2Slots.Put(t.entries)
	tableCtrl.Put(t.ctrl)
	t.entries = int2Slots.Get(n)
	t.ctrl = tableCtrl.Get(n)
	clear(t.ctrl)
}

// Len returns the number of distinct keys stored in t.
func (t *Int2Table) Len() int { return t.n }

// NumPages returns the number of key pages currently populated in t.
func (t *Int2Table) NumPages() int { return len(t.pages) }

// PageKeys returns the flat interleaved (k0, k1) pairs of page p.
func (t *Int2Table) PageKeys(p int) []int64 { return t.pages[p] }

// Key returns the (k0, k1) pair stored at dense id.
func (t *Int2Table) Key(id int) (int64, int64) {
	pk := t.pages[id>>Int2PageShift]
	off := (id & Int2PageMask) * 2

	return pk[off], pk[off+1]
}

// Retained returns the bytes held by t's slot table and key pages.
func (t *Int2Table) Retained() int {
	n := cap(t.ctrl) + 4*cap(t.entries) + 24*cap(t.pages)
	for _, p := range t.pages {
		n += 8 * cap(p)
	}

	return n
}

// Clear removes every key while retaining backing slot buffers and page 0 for reuse.
func (t *Int2Table) Clear() {
	if t == nil {
		return
	}
	clear(t.ctrl)
	if len(t.pages) > 0 {
		for i := 1; i < len(t.pages); i++ {
			int2Keys.Put(t.pages[i])
			t.pages[i] = nil
		}
		t.pages[0] = t.pages[0][:0]
		t.pages = t.pages[:1]
	}
	t.n = 0
}

// Release returns t's backing buffers to their pools.
func (t *Int2Table) Release() {
	if t == nil {
		return
	}
	int2Slots.Put(t.entries)
	tableCtrl.Put(t.ctrl)
	for i := range t.pages {
		int2Keys.Put(t.pages[i])
		t.pages[i] = nil
	}
	t.entries, t.ctrl, t.pages, t.n = nil, nil, nil, 0
}

// ID returns the dense id for (k0, k1) and whether it was newly inserted.
func (t *Int2Table) ID(k0, k1 int64) (int, bool) {
	return t.IDHashed(k0, k1, HashTwoInts(k0, k1))
}

// IDHashed is ID for a caller that already computed h = HashTwoInts(k0, k1).
func (t *Int2Table) IDHashed(k0, k1 int64, h uint64) (int, bool) {
	h2 := ctrlH2(h)
	entries := t.entries
	mask := uint64(len(entries) - 1)
	i := h & mask
	switch t.ctrl[i] {
	case h2:
		id := entries[i] - 1
		pk := t.pages[id>>Int2PageShift]
		off := (id & Int2PageMask) * 2
		if pk[off] == k0 && pk[off+1] == k1 {
			return int(id), false
		}
	case 0:
		return t.add(i, h2, k0, k1), true
	}

	ctrlBase := unsafe.Pointer(unsafe.SliceData(t.ctrl))
	pages := t.pages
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
			id := entries[(i+b)&mask] - 1
			pk := pages[id>>Int2PageShift]
			off := (id & Int2PageMask) * 2
			if pk[off] == k0 && pk[off+1] == k1 {
				return int(id), false
			}
		}
		if emptyMask != 0 {
			b := uint64(bits.TrailingZeros64(emptyMask) >> ctrlBitShift)

			return t.add((i+b)&mask, h2, k0, k1), true
		}
		stride += ctrlGroupSize
		i = (i + stride) & mask
	}
}

// IDsHashed resolves or inserts up to 64 pre-hashed (k0, k1) keys in a batch
// using two-phase SwissTable probing so L3/DRAM misses on ctrl, entries, and
// key pages overlap in parallel, inserting absent keys directly into their
// probed empty slot without re-probing ctrl.
func (t *Int2Table) IDsHashed(ids []uint32, isNew []bool, k0s, k1s []int64, hs []uint64) {
	const maxBatch = 64
	const slotEmptyBit = uint32(1) << 31
	for off := 0; off < len(hs); off += maxBatch {
		end := min(off+maxBatch, len(hs))
		n := end - off
		bhs := hs[off:end]
		bk0 := k0s[off:end]
		bk1 := k1s[off:end]
		bids := ids[off:end]
		bnew := isNew[off:end]

		// When ctrl fits inside L1 cache (<= 8 KiB), direct probing avoids
		// two-pass bookkeeping overhead; above L1, batching overlaps DRAM misses.
		if len(t.entries) <= 8192 {
			for j := 0; j < n; j++ {
				id, added := t.IDHashed(bk0[j], bk1[j], bhs[j])
				bids[j] = uint32(id)
				bnew[j] = added
			}

			continue
		}

		var candSlots [maxBatch]uint32
		var candIDs [maxBatch]uint32

		ctrl := t.ctrl
		ctrlBase := unsafe.Pointer(unsafe.SliceData(ctrl))
		entries := t.entries
		startCap := len(entries)
		mask := uint64(startCap - 1)

		// Pass 1A: probe only ctrl bytes across the batch for maximum MLP.
		if SIMD {
			for j, h := range bhs {
				h2 := ctrlH2(h)
				i := h & mask
				if c := ctrl[i]; c == 0 {
					candSlots[j] = slotEmptyBit | uint32(i)

					continue
				} else if c == h2 {
					candSlots[j] = uint32(i)

					continue
				}
				stride := uint64(0)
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
					stride += ctrlGroupSize
					i = (i + stride) & mask
				}
				candSlots[j] = sl
			}
		} else {
			for j, h := range bhs {
				h2 := ctrlH2(h)
				i := h & mask
				if c := ctrl[i]; c == 0 {
					candSlots[j] = slotEmptyBit | uint32(i)

					continue
				} else if c == h2 {
					candSlots[j] = uint32(i)

					continue
				}
				stride := uint64(0)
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
					stride += ctrlGroupSize
					i = (i + stride) & mask
				}
				candSlots[j] = sl
			}
		}

		// Pass 1B: stream entry reads for candidate H2 hits.
		anyHit := false
		for j := 0; j < n; j++ {
			sl := candSlots[j]
			if sl&slotEmptyBit != 0 {
				candIDs[j] = 0

				continue
			}
			candIDs[j] = entries[sl]
			anyHit = true
		}

		// Pass 2: warm key pages for candidate H2 hits.
		if anyHit {
			pages := t.pages
			touched := t.touched
			for j := 0; j < n; j++ {
				if raw := candIDs[j]; raw != 0 {
					id := raw - 1
					touched ^= uint64(pages[id>>Int2PageShift][(id&Int2PageMask)*2])
				}
			}
			t.touched = touched
		}

		// Pass 3: verify hits, direct-insert absent keys when empty slot is
		// still free, or fall back to IDHashed on collisions/batch-dups/resize.
		for j := 0; j < n; j++ {
			k0, k1 := bk0[j], bk1[j]
			if raw := candIDs[j]; raw != 0 {
				id := raw - 1
				pk := t.pages[id>>Int2PageShift]
				po := (id & Int2PageMask) * 2
				if pk[po] == k0 && pk[po+1] == k1 {
					bids[j] = id
					bnew[j] = false

					continue
				}
			}
			if sl := candSlots[j]; sl&slotEmptyBit != 0 && len(t.entries) == startCap {
				slot := uint64(sl &^ slotEmptyBit)
				if t.ctrl[slot] == 0 {
					bids[j] = uint32(t.add(slot, ctrlH2(bhs[j]), k0, k1))
					bnew[j] = true

					continue
				}
			}
			id, added := t.IDHashed(k0, k1, bhs[j])
			bids[j] = uint32(id)
			bnew[j] = added
		}
	}
}

func (t *Int2Table) add(slot uint64, h2 uint8, k0, k1 int64) int {
	id := t.n
	t.n++
	p := id >> Int2PageShift
	if p >= len(t.pages) {
		var page []int64
		if p == 0 {
			page = int2Keys.Get(64)[:0]
		} else {
			page = int2Keys.Get(2 * Int2PageSize)[:0]
		}
		t.pages = append(t.pages, page)
	}
	pk := t.pages[p]
	if cap(pk)-len(pk) < 2 {
		next := min(2*Int2PageSize, max(len(pk)+2, 2*cap(pk)))
		out := int2Keys.Get(next)[:len(pk)]
		copy(out, pk)
		int2Keys.Put(pk)
		pk = out
	}
	t.pages[p] = append(pk, k0, k1)
	numSlots := uint64(len(t.entries))
	t.entries[slot] = uint32(id + 1)
	setCtrl(t.ctrl, numSlots, slot, h2)
	if t.n*8 >= int(numSlots)*7 {
		t.grow()
	}

	return id
}

func (t *Int2Table) grow() {
	next := len(t.entries) * 4
	if len(t.entries) >= tableWideSlots {
		next = len(t.entries) * 2
	}
	t.setSlots(next)
	entries := t.entries
	ctrl := t.ctrl
	numSlots := uint64(len(entries))
	mask := numSlots - 1
	ctrlBase := unsafe.Pointer(unsafe.SliceData(ctrl))
	id := uint32(0)
	for _, pk := range t.pages {
		for j := 0; j < len(pk); j += 2 {
			id++
			h := HashTwoInts(pk[j], pk[j+1])
			h2 := ctrlH2(h)
			i := h & mask
			if ctrl[i] == 0 {
				entries[i] = id
				setCtrl(ctrl, numSlots, i, h2)

				continue
			}
			stride := uint64(0)
			for {
				var emptyMask uint64
				if SIMD {
					emptyMask = matchCtrlEmpty16SIMD(unsafe.Add(ctrlBase, i))
				} else {
					emptyMask = matchCtrlByte16Scalar(unsafe.Add(ctrlBase, i), 0)
				}
				if emptyMask != 0 {
					b := uint64(bits.TrailingZeros64(emptyMask) >> ctrlBitShift)
					slot := (i + b) & mask
					entries[slot] = id
					setCtrl(ctrl, numSlots, slot, h2)

					break
				}
				stride += ctrlGroupSize
				i = (i + stride) & mask
			}
		}
	}
}
