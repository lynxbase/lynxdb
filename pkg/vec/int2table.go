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

// Int2Table assigns dense ids, in insertion order, to distinct (int64, int64)
// keys using a SIMD-accelerated SwissTable with contiguous key storage (2
// int64s per id: keys[2*id] = k0, keys[2*id+1] = k1).
type Int2Table struct {
	ctrl    []uint8
	entries []uint32
	keys    []int64
	n       int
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

// Keys returns the flat interleaved key pairs: pair g is (keys[2*g], keys[2*g+1]).
func (t *Int2Table) Keys() []int64 { return t.keys[:2*t.n] }

// Retained returns the bytes held by t's slot table and key slice.
func (t *Int2Table) Retained() int {
	return cap(t.ctrl) + 4*cap(t.entries) + 8*cap(t.keys)
}

// Clear removes every key while retaining backing buffers for reuse.
func (t *Int2Table) Clear() {
	if t == nil {
		return
	}
	clear(t.ctrl)
	t.keys = t.keys[:0]
	t.n = 0
}

// Release returns t's backing buffers to their pools.
func (t *Int2Table) Release() {
	if t == nil {
		return
	}
	int2Slots.Put(t.entries)
	tableCtrl.Put(t.ctrl)
	int2Keys.Put(t.keys)
	t.entries, t.ctrl, t.keys, t.n = nil, nil, nil, 0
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
		off := 2 * id
		if t.keys[off] == k0 && t.keys[off+1] == k1 {
			return int(id), false
		}
	case 0:
		return t.add(i, h2, k0, k1), true
	}

	ctrlBase := unsafe.Pointer(unsafe.SliceData(t.ctrl))
	keys := t.keys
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
			off := 2 * id
			if keys[off] == k0 && keys[off+1] == k1 {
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

func (t *Int2Table) add(slot uint64, h2 uint8, k0, k1 int64) int {
	id := t.n
	t.n++
	t.keys = int2Keys.Grow(t.keys, 2)
	t.keys = append(t.keys, k0, k1)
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
	keys := t.keys
	for id := 0; id < t.n; id++ {
		h := HashTwoInts(keys[2*id], keys[2*id+1])
		h2 := ctrlH2(h)
		i := h & mask
		if ctrl[i] == 0 {
			entries[i] = uint32(id + 1)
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
				entries[slot] = uint32(id + 1)
				setCtrl(ctrl, numSlots, slot, h2)

				break
			}
			stride += ctrlGroupSize
			i = (i + stride) & mask
		}
	}
}
