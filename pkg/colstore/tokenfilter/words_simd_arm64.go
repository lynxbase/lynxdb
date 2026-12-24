//go:build goexperiment.simd && arm64 && go1.27

package tokenfilter

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

var teddyHasNEON = initTeddyNEON()

func initTeddyNEON() bool {
	if maxBits, explicit := godebugSIMDMaxBits(); explicit && maxBits < 128 {
		return false
	}

	// NEON is mandatory on ARMv8-A.
	return true
}

// WordsSIMD reports whether hardware SIMD Teddy kernels are active on this build and CPU.
func WordsSIMD() bool { return teddyHasNEON }

func (ws *Words) scanRangeSIMD(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, skip []uint64) ([]uint32, bool) {
	if !teddyHasNEON {
		return dst, false
	}
	if live&(live-1) == 0 {
		if live == 0 {
			return dst, true
		}

		return ws.scanSingleWordNEON(dst, outBits, offsets, data, startEntry, endEntry, live, skip), true
	}

	return ws.scanTeddyGroups(dst, outBits, offsets, data, startEntry, endEntry, live, skip), true
}

func (ws *Words) scanTeddyGroupSIMD(
	dst []uint32,
	outBits []uint64,
	offsets []uint32,
	data []byte,
	startEntry, endEntry int,
	live uint64,
	skip []uint64,
	lo2, hi2 *[2][16]uint8,
	lo3, hi3 *[3][16]uint8,
) []uint32 {
	bmask := ws.activeBucketMask(live)
	if bmask == 0 {
		return dst
	}
	if live&ws.short2 == 0 {
		return ws.scanTeddy3NEON(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip, lo3, hi3)
	}

	return ws.scanTeddy2NEON(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip, lo2, hi2)
}

func (ws *Words) scanSingleWordNEON(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, skip []uint64) []uint32 {
	entry := startEntry
	if skip != nil {
		for entry < endEntry && skipBit(skip, entry) {
			entry++
		}
		if entry >= endEntry {
			return dst
		}
	}
	j := bits.TrailingZeros64(live)
	w := ws.words[j]
	off := ws.fp2Off[j]
	c0, c1 := w[off], w[off+1]
	m0, m1 := ws.masks[j][off], ws.masks[j][off+1]

	b0 := archsimd.BroadcastUint8x16(c0)
	b1 := archsimd.BroadcastUint8x16(c1)
	f0 := archsimd.BroadcastUint8x16(m0)
	f1 := archsimd.BroadcastUint8x16(m1)

	end := int(offsets[endEntry])
	pos := int(offsets[entry])

	for pos+1 < end && entry < endEntry {
		rel, scanned := findPairNEON(data[pos:end], b0, b1, f0, f1)
		if rel < 0 {
			pos += scanned
			found := false
			for pos+1 < end {
				if data[pos]|m0 == c0 && data[pos+1]|m1 == c1 {
					rel = 0
					found = true

					break
				}
				pos++
			}
			if !found {
				break
			}
		}
		at := pos + rel
		entry = advanceEntry(offsets, entry, endEntry, at)
		if skip != nil && skipBit(skip, entry) {
			entry++
			for entry < endEntry && skipBit(skip, entry) {
				entry++
			}
			if entry >= endEntry {
				break
			}
			pos = int(offsets[entry])

			continue
		}
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if ws.verifyAnyAt(data, lo, hi, at, live, ws.fp2Off) {
			if outBits != nil {
				outBits[entry>>6] |= 1 << (uint(entry) & 63)
			} else {
				dst = append(dst, uint32(entry))
			}
			entry++
			if skip != nil {
				for entry < endEntry && skipBit(skip, entry) {
					entry++
				}
			}
			if entry >= endEntry {
				break
			}
			pos = int(offsets[entry])

			continue
		}
		pos = at + 1
	}

	return dst
}

func findPairNEON(buf []byte, b0, b1, f0, f1 archsimd.Uint8x16) (rel, scanned int) {
	n := len(buf)
	if n < 17 {
		return -1, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	i := 0
	for ; i+65 <= n; i += 64 {
		v0a := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		v1a := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+1)))
		c0 := v0a.Or(f0).Equal(b0).And(v1a.Or(f1).Equal(b1)).ToInt8x16().ToBits()

		v0b := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+16)))
		v1b := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+17)))
		c1 := v0b.Or(f0).Equal(b0).And(v1b.Or(f1).Equal(b1)).ToInt8x16().ToBits()

		v0c := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+32)))
		v1c := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+33)))
		c2 := v0c.Or(f0).Equal(b0).And(v1c.Or(f1).Equal(b1)).ToInt8x16().ToBits()

		v0d := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+48)))
		v1d := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+49)))
		c3 := v0d.Or(f0).Equal(b0).And(v1d.Or(f1).Equal(b1)).ToInt8x16().ToBits()

		if c0.Or(c1).Or(c2.Or(c3)).ReduceMax() != 0 {
			if c0.ReduceMax() != 0 {
				lane, _ := firstHitNEON(c0)

				return i + lane, i
			}
			if c1.ReduceMax() != 0 {
				lane, _ := firstHitNEON(c1)

				return i + 16 + lane, i + 16
			}
			if c2.ReduceMax() != 0 {
				lane, _ := firstHitNEON(c2)

				return i + 32 + lane, i + 32
			}
			lane, _ := firstHitNEON(c3)

			return i + 48 + lane, i + 48
		}
	}
	for ; i+17 <= n; i += 16 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+1)))
		c := v0.Or(f0).Equal(b0).And(v1.Or(f1).Equal(b1)).ToInt8x16().ToBits()
		if c.ReduceMax() != 0 {
			lane, _ := firstHitNEON(c)

			return i + lane, i
		}
	}

	return -1, i
}

func (ws *Words) scanTeddy3NEON(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64, loT, hiT *[3][16]uint8) []uint32 {
	entry := startEntry
	if skip != nil {
		for entry < endEntry && skipBit(skip, entry) {
			entry++
		}
		if entry >= endEntry {
			return dst
		}
	}
	end := int(offsets[endEntry])
	pos := int(offsets[entry])

	ab := archsimd.BroadcastUint8x16(activeBuckets)
	lo0 := archsimd.LoadUint8x16Array(&loT[0]).And(ab)
	hi0 := archsimd.LoadUint8x16Array(&hiT[0])
	lo1 := archsimd.LoadUint8x16Array(&loT[1])
	hi1 := archsimd.LoadUint8x16Array(&hiT[1])
	lo2 := archsimd.LoadUint8x16Array(&loT[2])
	hi2 := archsimd.LoadUint8x16Array(&hiT[2])

	for pos+2 < end && entry < endEntry {
		rel, scanned, bm := findTeddy3NEON(data[pos:end], lo0, hi0, lo1, hi1, lo2, hi2)
		if rel < 0 {
			pos += scanned
			if pos+2 >= end {
				break
			}
			rel, bm = findTeddy3Tail(data[pos:end], loT, hiT, activeBuckets)
			if rel < 0 {
				break
			}
		}
		at := pos + rel
		entry = advanceEntry(offsets, entry, endEntry, at)
		if skip != nil && skipBit(skip, entry) {
			entry++
			for entry < endEntry && skipBit(skip, entry) {
				entry++
			}
			if entry >= endEntry {
				break
			}
			pos = int(offsets[entry])

			continue
		}
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if ws.verifyBuckets(data, lo, hi, at, live, bm, ws.fp3Off) {
			if outBits != nil {
				outBits[entry>>6] |= 1 << (uint(entry) & 63)
			} else {
				dst = append(dst, uint32(entry))
			}
			entry++
			if skip != nil {
				for entry < endEntry && skipBit(skip, entry) {
					entry++
				}
			}
			if entry >= endEntry {
				break
			}
			pos = int(offsets[entry])

			continue
		}
		pos = at + 1
	}

	return dst
}

func (ws *Words) scanTeddy2NEON(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64, loT, hiT *[2][16]uint8) []uint32 {
	entry := startEntry
	if skip != nil {
		for entry < endEntry && skipBit(skip, entry) {
			entry++
		}
		if entry >= endEntry {
			return dst
		}
	}
	end := int(offsets[endEntry])
	pos := int(offsets[entry])

	ab := archsimd.BroadcastUint8x16(activeBuckets)
	lo0 := archsimd.LoadUint8x16Array(&loT[0]).And(ab)
	hi0 := archsimd.LoadUint8x16Array(&hiT[0])
	lo1 := archsimd.LoadUint8x16Array(&loT[1])
	hi1 := archsimd.LoadUint8x16Array(&hiT[1])

	for pos+1 < end && entry < endEntry {
		rel, scanned, bm := findTeddy2NEON(data[pos:end], lo0, hi0, lo1, hi1)
		if rel < 0 {
			pos += scanned
			if pos+1 >= end {
				break
			}
			rel, bm = findTeddy2Tail(data[pos:end], loT, hiT, activeBuckets)
			if rel < 0 {
				break
			}
		}
		at := pos + rel
		entry = advanceEntry(offsets, entry, endEntry, at)
		if skip != nil && skipBit(skip, entry) {
			entry++
			for entry < endEntry && skipBit(skip, entry) {
				entry++
			}
			if entry >= endEntry {
				break
			}
			pos = int(offsets[entry])

			continue
		}
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if ws.verifyBuckets(data, lo, hi, at, live, bm, ws.fp2Off) {
			if outBits != nil {
				outBits[entry>>6] |= 1 << (uint(entry) & 63)
			} else {
				dst = append(dst, uint32(entry))
			}
			entry++
			if skip != nil {
				for entry < endEntry && skipBit(skip, entry) {
					entry++
				}
			}
			if entry >= endEntry {
				break
			}
			pos = int(offsets[entry])

			continue
		}
		pos = at + 1
	}

	return dst
}

func firstHitNEON(cand archsimd.Uint8x16) (lane int, bmask uint8) {
	v64 := cand.ReshapeToUint64s()
	if lo := v64.GetElem(0); lo != 0 {
		shift := bits.TrailingZeros64(lo) &^ 7

		return shift >> 3, uint8(lo >> shift)
	}
	hi := v64.GetElem(1)
	shift := bits.TrailingZeros64(hi) &^ 7

	return 8 + shift>>3, uint8(hi >> shift)
}

func findTeddy3NEON(buf []byte, lo0, hi0, lo1, hi1, lo2, hi2 archsimd.Uint8x16) (rel, scanned int, bmask uint8) {
	n := len(buf)
	if n < 16 {
		return -1, 0, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	var prev0, prev1 archsimd.Uint8x16
	i := 0
	for ; i+64 <= n; i += 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		loA := v0.And(mask0F)
		hiA := v0.ShiftAllRight(4)
		r0a := lo0.LookupOrZero(loA).And(hi0.LookupOrZero(hiA))
		r1a := lo1.LookupOrZero(loA).And(hi1.LookupOrZero(hiA))
		r2a := lo2.LookupOrZero(loA).And(hi2.LookupOrZero(hiA))
		// ConcatShiftBytesRight(y, shift) takes y as low half and receiver as high half.
		cand0 := r0a.ConcatShiftBytesRight(prev0, 14).And(r1a.ConcatShiftBytesRight(prev1, 15)).And(r2a)

		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+16)))
		loB := v1.And(mask0F)
		hiB := v1.ShiftAllRight(4)
		r0b := lo0.LookupOrZero(loB).And(hi0.LookupOrZero(hiB))
		r1b := lo1.LookupOrZero(loB).And(hi1.LookupOrZero(hiB))
		r2b := lo2.LookupOrZero(loB).And(hi2.LookupOrZero(hiB))
		cand1 := r0b.ConcatShiftBytesRight(r0a, 14).And(r1b.ConcatShiftBytesRight(r1a, 15)).And(r2b)

		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+32)))
		loC := v2.And(mask0F)
		hiC := v2.ShiftAllRight(4)
		r0c := lo0.LookupOrZero(loC).And(hi0.LookupOrZero(hiC))
		r1c := lo1.LookupOrZero(loC).And(hi1.LookupOrZero(hiC))
		r2c := lo2.LookupOrZero(loC).And(hi2.LookupOrZero(hiC))
		cand2 := r0c.ConcatShiftBytesRight(r0b, 14).And(r1c.ConcatShiftBytesRight(r1b, 15)).And(r2c)

		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+48)))
		loD := v3.And(mask0F)
		hiD := v3.ShiftAllRight(4)
		r0d := lo0.LookupOrZero(loD).And(hi0.LookupOrZero(hiD))
		r1d := lo1.LookupOrZero(loD).And(hi1.LookupOrZero(hiD))
		r2d := lo2.LookupOrZero(loD).And(hi2.LookupOrZero(hiD))
		cand3 := r0d.ConcatShiftBytesRight(r0c, 14).And(r1d.ConcatShiftBytesRight(r1c, 15)).And(r2d)

		prev0, prev1 = r0d, r1d
		if cand0.Or(cand1).Or(cand2.Or(cand3)).ReduceMax() != 0 {
			if cand0.ReduceMax() != 0 {
				lane, bm := firstHitNEON(cand0)

				return i + lane - 2, i, bm
			}
			if cand1.ReduceMax() != 0 {
				lane, bm := firstHitNEON(cand1)

				return i + 16 + lane - 2, i + 16, bm
			}
			if cand2.ReduceMax() != 0 {
				lane, bm := firstHitNEON(cand2)

				return i + 32 + lane - 2, i + 32, bm
			}
			lane, bm := firstHitNEON(cand3)

			return i + 48 + lane - 2, i + 48, bm
		}
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		lo := v.And(mask0F)
		hi := v.ShiftAllRight(4)

		r0 := lo0.LookupOrZero(lo).And(hi0.LookupOrZero(hi))
		r1 := lo1.LookupOrZero(lo).And(hi1.LookupOrZero(hi))
		r2 := lo2.LookupOrZero(lo).And(hi2.LookupOrZero(hi))

		s0 := r0.ConcatShiftBytesRight(prev0, 14)
		s1 := r1.ConcatShiftBytesRight(prev1, 15)

		cand := s0.And(s1).And(r2)
		prev0, prev1 = r0, r1
		if cand.ReduceMax() != 0 {
			lane, bm := firstHitNEON(cand)

			return i + lane - 2, i, bm
		}
	}

	return -1, i - 2, 0
}

func findTeddy2NEON(buf []byte, lo0, hi0, lo1, hi1 archsimd.Uint8x16) (rel, scanned int, bmask uint8) {
	n := len(buf)
	if n < 16 {
		return -1, 0, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	mask0F := archsimd.BroadcastUint8x16(0x0F)
	var prev0 archsimd.Uint8x16
	i := 0
	for ; i+64 <= n; i += 64 {
		v0 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		loA := v0.And(mask0F)
		hiA := v0.ShiftAllRight(4)
		r0a := lo0.LookupOrZero(loA).And(hi0.LookupOrZero(hiA))
		r1a := lo1.LookupOrZero(loA).And(hi1.LookupOrZero(hiA))
		cand0 := r0a.ConcatShiftBytesRight(prev0, 15).And(r1a)

		v1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+16)))
		loB := v1.And(mask0F)
		hiB := v1.ShiftAllRight(4)
		r0b := lo0.LookupOrZero(loB).And(hi0.LookupOrZero(hiB))
		r1b := lo1.LookupOrZero(loB).And(hi1.LookupOrZero(hiB))
		cand1 := r0b.ConcatShiftBytesRight(r0a, 15).And(r1b)

		v2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+32)))
		loC := v2.And(mask0F)
		hiC := v2.ShiftAllRight(4)
		r0c := lo0.LookupOrZero(loC).And(hi0.LookupOrZero(hiC))
		r1c := lo1.LookupOrZero(loC).And(hi1.LookupOrZero(hiC))
		cand2 := r0c.ConcatShiftBytesRight(r0b, 15).And(r1c)

		v3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i+48)))
		loD := v3.And(mask0F)
		hiD := v3.ShiftAllRight(4)
		r0d := lo0.LookupOrZero(loD).And(hi0.LookupOrZero(hiD))
		r1d := lo1.LookupOrZero(loD).And(hi1.LookupOrZero(hiD))
		cand3 := r0d.ConcatShiftBytesRight(r0c, 15).And(r1d)

		prev0 = r0d
		if cand0.Or(cand1).Or(cand2.Or(cand3)).ReduceMax() != 0 {
			if cand0.ReduceMax() != 0 {
				lane, bm := firstHitNEON(cand0)

				return i + lane - 1, i, bm
			}
			if cand1.ReduceMax() != 0 {
				lane, bm := firstHitNEON(cand1)

				return i + 16 + lane - 1, i + 16, bm
			}
			if cand2.ReduceMax() != 0 {
				lane, bm := firstHitNEON(cand2)

				return i + 32 + lane - 1, i + 32, bm
			}
			lane, bm := firstHitNEON(cand3)

			return i + 48 + lane - 1, i + 48, bm
		}
	}
	for ; i+16 <= n; i += 16 {
		v := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i)))
		lo := v.And(mask0F)
		hi := v.ShiftAllRight(4)

		r0 := lo0.LookupOrZero(lo).And(hi0.LookupOrZero(hi))
		r1 := lo1.LookupOrZero(lo).And(hi1.LookupOrZero(hi))

		s0 := r0.ConcatShiftBytesRight(prev0, 15)

		cand := s0.And(r1)
		prev0 = r0
		if cand.ReduceMax() != 0 {
			lane, bm := firstHitNEON(cand)

			return i + lane - 1, i, bm
		}
	}

	return -1, i - 1, 0
}
