//go:build goexperiment.simd && amd64 && go1.27

package tokenfilter

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

var (
	teddyHasAVX512 = archsimd.X86.AVX512()
	teddyHasAVX2   = archsimd.X86.AVX2()
)

// WordsSIMD reports whether hardware SIMD Teddy kernels are active on this build and CPU.
func WordsSIMD() bool { return teddyHasAVX512 || teddyHasAVX2 }

func broadcast16x2(src [16]uint8) archsimd.Uint8x32 {
	var a [32]uint8
	copy(a[0:16], src[:])
	copy(a[16:32], src[:])

	return archsimd.LoadUint8x32Array(&a)
}

func broadcast16x4(src [16]uint8) archsimd.Uint8x64 {
	var a [64]uint8
	copy(a[0:16], src[:])
	copy(a[16:32], src[:])
	copy(a[32:48], src[:])
	copy(a[48:64], src[:])

	return archsimd.LoadUint8x64Array(&a)
}

func (ws *Words) activeBucketMask(live uint64) uint8 {
	var mask uint8
	for b := 0; b < 8; b++ {
		if ws.bucketWords[b]&live != 0 {
			mask |= 1 << b
		}
	}

	return mask
}

func (ws *Words) scanRangeSIMD(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, skip []uint64) ([]uint32, bool) {
	if !teddyHasAVX512 && !teddyHasAVX2 {
		return dst, false
	}
	bmask := ws.activeBucketMask(live)
	if bmask == 0 {
		return dst, true
	}
	if live&ws.short2 == 0 {
		if teddyHasAVX512 {
			return ws.scanTeddy3AVX512(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip), true
		}

		return ws.scanTeddy3AVX2(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip), true
	}
	if teddyHasAVX512 {
		return ws.scanTeddy2AVX512(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip), true
	}

	return ws.scanTeddy2AVX2(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip), true
}

func (ws *Words) verifyBuckets(data []byte, lo, hi, at int, live uint64, bmask uint8, fpOff []int) bool {
	for bm := bmask; bm != 0; bm &= bm - 1 {
		b := bits.TrailingZeros8(bm)
		if cand := ws.bucketWords[b] & live; cand != 0 && ws.verifyAnyAt(data, lo, hi, at, cand, fpOff) {
			return true
		}
	}

	return false
}

func (ws *Words) scanTeddy3AVX2(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64) []uint32 {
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

	ab := archsimd.BroadcastUint8x32(activeBuckets)
	lo0 := broadcast16x2(ws.teddy3Lo[0]).And(ab)
	hi0 := broadcast16x2(ws.teddy3Hi[0])
	lo1 := broadcast16x2(ws.teddy3Lo[1])
	hi1 := broadcast16x2(ws.teddy3Hi[1])
	lo2 := broadcast16x2(ws.teddy3Lo[2])
	hi2 := broadcast16x2(ws.teddy3Hi[2])

	for pos+2 < end && entry < endEntry {
		rel, scanned, bm := findTeddy3AVX2(data[pos:end], lo0, hi0, lo1, hi1, lo2, hi2)
		if rel < 0 {
			pos += scanned
			if pos+2 >= end {
				break
			}
			rel, bm = ws.findTeddy3Tail(data[pos:end], activeBuckets)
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

func (ws *Words) scanTeddy3AVX512(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64) []uint32 {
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

	ab := archsimd.BroadcastUint8x64(activeBuckets)
	lo0 := broadcast16x4(ws.teddy3Lo[0]).And(ab)
	hi0 := broadcast16x4(ws.teddy3Hi[0])
	lo1 := broadcast16x4(ws.teddy3Lo[1])
	hi1 := broadcast16x4(ws.teddy3Hi[1])
	lo2 := broadcast16x4(ws.teddy3Lo[2])
	hi2 := broadcast16x4(ws.teddy3Hi[2])

	for pos+2 < end && entry < endEntry {
		rel, scanned, bm := findTeddy3AVX512(data[pos:end], lo0, hi0, lo1, hi1, lo2, hi2)
		if rel < 0 {
			pos += scanned
			if pos+2 >= end {
				break
			}
			rel, bm = ws.findTeddy3Tail(data[pos:end], activeBuckets)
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

func (ws *Words) findTeddy3Tail(buf []byte, activeBuckets uint8) (int, uint8) {
	for i := 0; i+2 < len(buf); i++ {
		c0, c1, c2 := buf[i], buf[i+1], buf[i+2]
		m0 := ws.teddy3Lo[0][c0&0x0F] & ws.teddy3Hi[0][c0>>4] & activeBuckets
		if m0 == 0 {
			continue
		}
		m1 := m0 & ws.teddy3Lo[1][c1&0x0F] & ws.teddy3Hi[1][c1>>4]
		if m1 == 0 {
			continue
		}
		if m2 := m1 & ws.teddy3Lo[2][c2&0x0F] & ws.teddy3Hi[2][c2>>4]; m2 != 0 {
			return i, m2
		}
	}

	return -1, 0
}

func findTeddy3AVX2(buf []byte, lo0, hi0, lo1, hi1, lo2, hi2 archsimd.Uint8x32) (rel, scanned int, bmask uint8) {
	n := len(buf)
	if n < 32 {
		return -1, 0, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	mask0F := archsimd.BroadcastUint8x32(0x0F)
	var zero, prev0, prev1 archsimd.Uint8x32
	i := 0
	for ; i+32 <= n; i += 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(base, i)))
		lo := v.And(mask0F).AsInt8x32()
		hi := v.AsUint16x16().ShiftAllRight(4).AsUint8x32().And(mask0F).AsInt8x32()

		r0 := lo0.PermuteOrZeroGrouped(lo).And(hi0.PermuteOrZeroGrouped(hi))
		r1 := lo1.PermuteOrZeroGrouped(lo).And(hi1.PermuteOrZeroGrouped(hi))
		r2 := lo2.PermuteOrZeroGrouped(lo).And(hi2.PermuteOrZeroGrouped(hi))

		y0 := r0.ConcatPermute128Scalars(3, 0, prev0)
		s0 := r0.ConcatShiftBytesRightGrouped(y0, 14)
		y1 := r1.ConcatPermute128Scalars(3, 0, prev1)
		s1 := r1.ConcatShiftBytesRightGrouped(y1, 15)

		cand := s0.And(s1).And(r2)
		prev0, prev1 = r0, r1
		if !cand.IsZero() {
			var out [32]uint8
			cand.StoreArray(&out)
			lane := bits.TrailingZeros32(cand.NotEqual(zero).ToBits())

			return i + lane - 2, i, out[lane]
		}
	}

	return -1, i - 2, 0
}

var avx512ShiftLaneIdx = [8]uint64{6, 7, 8, 9, 10, 11, 12, 13}

func findTeddy3AVX512(buf []byte, lo0, hi0, lo1, hi1, lo2, hi2 archsimd.Uint8x64) (rel, scanned int, bmask uint8) {
	n := len(buf)
	if n < 64 {
		return -1, 0, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	mask0F := archsimd.BroadcastUint8x64(0x0F)
	shiftIdx := archsimd.LoadUint64x8Array(&avx512ShiftLaneIdx)
	var zero, prev0, prev1 archsimd.Uint8x64
	i := 0
	for ; i+64 <= n; i += 64 {
		v := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(base, i)))
		lo := v.And(mask0F).AsInt8x64()
		hi := v.AsUint16x32().ShiftAllRight(4).AsUint8x64().And(mask0F).AsInt8x64()

		r0 := lo0.PermuteOrZeroGrouped(lo).And(hi0.PermuteOrZeroGrouped(hi))
		r1 := lo1.PermuteOrZeroGrouped(lo).And(hi1.PermuteOrZeroGrouped(hi))
		r2 := lo2.PermuteOrZeroGrouped(lo).And(hi2.PermuteOrZeroGrouped(hi))

		y0 := prev0.AsUint64x8().ConcatPermute(r0.AsUint64x8(), shiftIdx).AsUint8x64()
		s0 := r0.ConcatShiftBytesRightGrouped(y0, 14)
		y1 := prev1.AsUint64x8().ConcatPermute(r1.AsUint64x8(), shiftIdx).AsUint8x64()
		s1 := r1.ConcatShiftBytesRightGrouped(y1, 15)

		cand := s0.And(s1).And(r2)
		prev0, prev1 = r0, r1
		if hitBits := cand.NotEqual(zero).ToBits(); hitBits != 0 {
			var out [64]uint8
			cand.StoreArray(&out)
			lane := bits.TrailingZeros64(hitBits)

			return i + lane - 2, i, out[lane]
		}
	}

	return -1, i - 2, 0
}

func (ws *Words) scanTeddy2AVX2(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64) []uint32 {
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

	ab := archsimd.BroadcastUint8x32(activeBuckets)
	lo0 := broadcast16x2(ws.teddy2Lo[0]).And(ab)
	hi0 := broadcast16x2(ws.teddy2Hi[0])
	lo1 := broadcast16x2(ws.teddy2Lo[1])
	hi1 := broadcast16x2(ws.teddy2Hi[1])

	for pos+1 < end && entry < endEntry {
		rel, scanned, bm := findTeddy2AVX2(data[pos:end], lo0, hi0, lo1, hi1)
		if rel < 0 {
			pos += scanned
			if pos+1 >= end {
				break
			}
			rel, bm = ws.findTeddy2Tail(data[pos:end], activeBuckets)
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

func (ws *Words) scanTeddy2AVX512(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64) []uint32 {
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

	ab := archsimd.BroadcastUint8x64(activeBuckets)
	lo0 := broadcast16x4(ws.teddy2Lo[0]).And(ab)
	hi0 := broadcast16x4(ws.teddy2Hi[0])
	lo1 := broadcast16x4(ws.teddy2Lo[1])
	hi1 := broadcast16x4(ws.teddy2Hi[1])

	for pos+1 < end && entry < endEntry {
		rel, scanned, bm := findTeddy2AVX512(data[pos:end], lo0, hi0, lo1, hi1)
		if rel < 0 {
			pos += scanned
			if pos+1 >= end {
				break
			}
			rel, bm = ws.findTeddy2Tail(data[pos:end], activeBuckets)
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

func (ws *Words) findTeddy2Tail(buf []byte, activeBuckets uint8) (int, uint8) {
	for i := 0; i+1 < len(buf); i++ {
		c0, c1 := buf[i], buf[i+1]
		m0 := ws.teddy2Lo[0][c0&0x0F] & ws.teddy2Hi[0][c0>>4] & activeBuckets
		if m0 == 0 {
			continue
		}
		if m1 := m0 & ws.teddy2Lo[1][c1&0x0F] & ws.teddy2Hi[1][c1>>4]; m1 != 0 {
			return i, m1
		}
	}

	return -1, 0
}

func findTeddy2AVX2(buf []byte, lo0, hi0, lo1, hi1 archsimd.Uint8x32) (rel, scanned int, bmask uint8) {
	n := len(buf)
	if n < 32 {
		return -1, 0, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	mask0F := archsimd.BroadcastUint8x32(0x0F)
	var zero, prev0 archsimd.Uint8x32
	i := 0
	for ; i+32 <= n; i += 32 {
		v := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(base, i)))
		lo := v.And(mask0F).AsInt8x32()
		hi := v.AsUint16x16().ShiftAllRight(4).AsUint8x32().And(mask0F).AsInt8x32()

		r0 := lo0.PermuteOrZeroGrouped(lo).And(hi0.PermuteOrZeroGrouped(hi))
		r1 := lo1.PermuteOrZeroGrouped(lo).And(hi1.PermuteOrZeroGrouped(hi))

		y0 := r0.ConcatPermute128Scalars(3, 0, prev0)
		s0 := r0.ConcatShiftBytesRightGrouped(y0, 15)

		cand := s0.And(r1)
		prev0 = r0
		if !cand.IsZero() {
			var out [32]uint8
			cand.StoreArray(&out)
			lane := bits.TrailingZeros32(cand.NotEqual(zero).ToBits())

			return i + lane - 1, i, out[lane]
		}
	}

	return -1, i - 1, 0
}

func findTeddy2AVX512(buf []byte, lo0, hi0, lo1, hi1 archsimd.Uint8x64) (rel, scanned int, bmask uint8) {
	n := len(buf)
	if n < 64 {
		return -1, 0, 0
	}
	base := unsafe.Pointer(unsafe.SliceData(buf))
	mask0F := archsimd.BroadcastUint8x64(0x0F)
	shiftIdx := archsimd.LoadUint64x8Array(&avx512ShiftLaneIdx)
	var zero, prev0 archsimd.Uint8x64
	i := 0
	for ; i+64 <= n; i += 64 {
		v := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(base, i)))
		lo := v.And(mask0F).AsInt8x64()
		hi := v.AsUint16x32().ShiftAllRight(4).AsUint8x64().And(mask0F).AsInt8x64()

		r0 := lo0.PermuteOrZeroGrouped(lo).And(hi0.PermuteOrZeroGrouped(hi))
		r1 := lo1.PermuteOrZeroGrouped(lo).And(hi1.PermuteOrZeroGrouped(hi))

		y0 := prev0.AsUint64x8().ConcatPermute(r0.AsUint64x8(), shiftIdx).AsUint8x64()
		s0 := r0.ConcatShiftBytesRightGrouped(y0, 15)

		cand := s0.And(r1)
		prev0 = r0
		if hitBits := cand.NotEqual(zero).ToBits(); hitBits != 0 {
			var out [64]uint8
			cand.StoreArray(&out)
			lane := bits.TrailingZeros64(hitBits)

			return i + lane - 1, i, out[lane]
		}
	}

	return -1, i - 1, 0
}
