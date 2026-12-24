//go:build goexperiment.simd && amd64 && go1.27

package tokenfilter

import (
	"math/bits"
	"simd/archsimd"
	"unsafe"
)

var teddyHasAVX512, teddyHasAVX2 = initTeddyX86()

func initTeddyX86() (hasAVX512, hasAVX2 bool) {
	hasAVX512 = archsimd.X86.AVX512()
	hasAVX2 = archsimd.X86.AVX2()
	if maxBits, explicit := godebugSIMDMaxBits(); explicit {
		if maxBits < 512 {
			hasAVX512 = false
		}
		if maxBits < 256 {
			hasAVX2 = false
		}
	}

	return hasAVX512, hasAVX2
}

// WordsSIMD reports whether hardware SIMD Teddy kernels are active on this build and CPU.
func WordsSIMD() bool { return teddyHasAVX512 || teddyHasAVX2 }

func dup16x2(src [16]uint8) [32]uint8 {
	var a [32]uint8
	copy(a[0:16], src[:])
	copy(a[16:32], src[:])

	return a
}

func dup16x4(src [16]uint8) [64]uint8 {
	var a [64]uint8
	copy(a[0:16], src[:])
	copy(a[16:32], src[:])
	copy(a[32:48], src[:])
	copy(a[48:64], src[:])

	return a
}

func (ws *Words) scanRangeSIMD(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, skip []uint64) ([]uint32, bool) {
	if !teddyHasAVX512 && !teddyHasAVX2 {
		return dst, false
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
		if teddyHasAVX512 {
			return ws.scanTeddy3AVX512(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip, lo3, hi3)
		}

		return ws.scanTeddy3AVX2(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip, lo3, hi3)
	}
	if teddyHasAVX512 {
		return ws.scanTeddy2AVX512(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip, lo2, hi2)
	}

	return ws.scanTeddy2AVX2(dst, outBits, offsets, data, startEntry, endEntry, live, bmask, skip, lo2, hi2)
}

func (ws *Words) scanTeddy3AVX2(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64, loT, hiT *[3][16]uint8) []uint32 {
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

	// Materialize all byte-replicated tables before loading YMM registers so
	// scalar SSE stack copies do not interleave with 256-bit AVX instructions.
	tLo0 := dup16x2(loT[0])
	tHi0 := dup16x2(hiT[0])
	tLo1 := dup16x2(loT[1])
	tHi1 := dup16x2(hiT[1])
	tLo2 := dup16x2(loT[2])
	tHi2 := dup16x2(hiT[2])

	ab := archsimd.BroadcastUint8x32(activeBuckets)
	lo0 := archsimd.LoadUint8x32Array(&tLo0).And(ab)
	hi0 := archsimd.LoadUint8x32Array(&tHi0)
	lo1 := archsimd.LoadUint8x32Array(&tLo1)
	hi1 := archsimd.LoadUint8x32Array(&tHi1)
	lo2 := archsimd.LoadUint8x32Array(&tLo2)
	hi2 := archsimd.LoadUint8x32Array(&tHi2)

	for pos+2 < end && entry < endEntry {
		rel, scanned, bm := findTeddy3AVX2(data[pos:end], lo0, hi0, lo1, hi1, lo2, hi2)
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

	archsimd.ClearAVXUpperBits()

	return dst
}

func (ws *Words) scanTeddy3AVX512(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64, loT, hiT *[3][16]uint8) []uint32 {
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

	tLo0 := dup16x4(loT[0])
	tHi0 := dup16x4(hiT[0])
	tLo1 := dup16x4(loT[1])
	tHi1 := dup16x4(hiT[1])
	tLo2 := dup16x4(loT[2])
	tHi2 := dup16x4(hiT[2])

	ab := archsimd.BroadcastUint8x64(activeBuckets)
	lo0 := archsimd.LoadUint8x64Array(&tLo0).And(ab)
	hi0 := archsimd.LoadUint8x64Array(&tHi0)
	lo1 := archsimd.LoadUint8x64Array(&tLo1)
	hi1 := archsimd.LoadUint8x64Array(&tHi1)
	lo2 := archsimd.LoadUint8x64Array(&tLo2)
	hi2 := archsimd.LoadUint8x64Array(&tHi2)

	for pos+2 < end && entry < endEntry {
		rel, scanned, bm := findTeddy3AVX512(data[pos:end], lo0, hi0, lo1, hi1, lo2, hi2)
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

	archsimd.ClearAVXUpperBits()

	return dst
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
		lo := v.And(mask0F).BitsToInt8()
		hi := v.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F).BitsToInt8()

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
		lo := v.And(mask0F).BitsToInt8()
		hi := v.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F).BitsToInt8()

		r0 := lo0.PermuteOrZeroGrouped(lo).And(hi0.PermuteOrZeroGrouped(hi))
		r1 := lo1.PermuteOrZeroGrouped(lo).And(hi1.PermuteOrZeroGrouped(hi))
		r2 := lo2.PermuteOrZeroGrouped(lo).And(hi2.PermuteOrZeroGrouped(hi))

		y0 := prev0.ReshapeToUint64s().ConcatPermute(r0.ReshapeToUint64s(), shiftIdx).ReshapeToUint8s()
		s0 := r0.ConcatShiftBytesRightGrouped(y0, 14)
		y1 := prev1.ReshapeToUint64s().ConcatPermute(r1.ReshapeToUint64s(), shiftIdx).ReshapeToUint8s()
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

func (ws *Words) scanTeddy2AVX2(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64, loT, hiT *[2][16]uint8) []uint32 {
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

	tLo0 := dup16x2(loT[0])
	tHi0 := dup16x2(hiT[0])
	tLo1 := dup16x2(loT[1])
	tHi1 := dup16x2(hiT[1])

	ab := archsimd.BroadcastUint8x32(activeBuckets)
	lo0 := archsimd.LoadUint8x32Array(&tLo0).And(ab)
	hi0 := archsimd.LoadUint8x32Array(&tHi0)
	lo1 := archsimd.LoadUint8x32Array(&tLo1)
	hi1 := archsimd.LoadUint8x32Array(&tHi1)

	for pos+1 < end && entry < endEntry {
		rel, scanned, bm := findTeddy2AVX2(data[pos:end], lo0, hi0, lo1, hi1)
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

	archsimd.ClearAVXUpperBits()

	return dst
}

func (ws *Words) scanTeddy2AVX512(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, activeBuckets uint8, skip []uint64, loT, hiT *[2][16]uint8) []uint32 {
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

	tLo0 := dup16x4(loT[0])
	tHi0 := dup16x4(hiT[0])
	tLo1 := dup16x4(loT[1])
	tHi1 := dup16x4(hiT[1])

	ab := archsimd.BroadcastUint8x64(activeBuckets)
	lo0 := archsimd.LoadUint8x64Array(&tLo0).And(ab)
	hi0 := archsimd.LoadUint8x64Array(&tHi0)
	lo1 := archsimd.LoadUint8x64Array(&tLo1)
	hi1 := archsimd.LoadUint8x64Array(&tHi1)

	for pos+1 < end && entry < endEntry {
		rel, scanned, bm := findTeddy2AVX512(data[pos:end], lo0, hi0, lo1, hi1)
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

	archsimd.ClearAVXUpperBits()

	return dst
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
		lo := v.And(mask0F).BitsToInt8()
		hi := v.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F).BitsToInt8()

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
		lo := v.And(mask0F).BitsToInt8()
		hi := v.ReshapeToUint16s().ShiftAllRight(4).ReshapeToUint8s().And(mask0F).BitsToInt8()

		r0 := lo0.PermuteOrZeroGrouped(lo).And(hi0.PermuteOrZeroGrouped(hi))
		r1 := lo1.PermuteOrZeroGrouped(lo).And(hi1.PermuteOrZeroGrouped(hi))

		y0 := prev0.ReshapeToUint64s().ConcatPermute(r0.ReshapeToUint64s(), shiftIdx).ReshapeToUint8s()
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
