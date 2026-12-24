//go:build goexperiment.simd && amd64 && go1.27

package tokenfilter

import (
	"math/bits"
	"simd"
	"simd/archsimd"
	"unsafe"
)

var patternHasAVX512, patternHasAVX2, patternHasAVX = initPatternX86()

func initPatternX86() (hasAVX512, hasAVX2, hasAVX bool) {
	if simd.Emulated() || !archsimd.X86.AVX() {
		return false, false, false
	}
	hasAVX512 = archsimd.X86.AVX512()
	hasAVX2 = archsimd.X86.AVX2()
	hasAVX = true
	if maxBits, explicit := godebugSIMDMaxBits(); explicit {
		if maxBits < 512 {
			hasAVX512 = false
		}
		if maxBits < 256 {
			hasAVX2 = false
		}
		if maxBits < 128 {
			hasAVX = false
		}
	}

	return hasAVX512, hasAVX2, hasAVX
}

func indexFold1Wide(text []byte, c byte) (int, bool) {
	if !patternHasAVX || len(text) < 16 {
		return -1, false
	}
	n := len(text)
	if patternHasAVX512 && n >= 64 {
		return indexFold1AVX512(text, c), true
	}
	if patternHasAVX2 && n >= 32 {
		return indexFold1AVX2(text, c), true
	}

	return indexFold1AVX128(text, c), true
}

func indexFold1AVX512(text []byte, c byte) int {
	n := len(text)
	vc := archsimd.BroadcastUint8x64(c)
	v20 := archsimd.BroadcastUint8x64(0x20)
	base := unsafe.Pointer(unsafe.SliceData(text))
	i := 0
	for ; i+128 <= n; i += 128 {
		p := unsafe.Add(base, i)
		m0 := archsimd.LoadUint8x64Array((*[64]uint8)(p)).Or(v20).Equal(vc).ToBits()
		m1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(p, 64))).Or(v20).Equal(vc).ToBits()
		if m0|m1 != 0 {
			archsimd.ClearAVXUpperBits()
			if m0 != 0 {
				return i + bits.TrailingZeros64(m0)
			}

			return i + 64 + bits.TrailingZeros64(m1)
		}
	}
	for ; i+64 <= n; i += 64 {
		if m := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(base, i))).Or(v20).Equal(vc).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()

			return i + bits.TrailingZeros64(m)
		}
	}
	if i < n {
		last := n - 64
		if m := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(base, last))).Or(v20).Equal(vc).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()

			return last + bits.TrailingZeros64(m)
		}
	}
	archsimd.ClearAVXUpperBits()

	return -1
}

func indexFold1AVX2(text []byte, c byte) int {
	n := len(text)
	vc := archsimd.BroadcastUint8x32(c)
	v20 := archsimd.BroadcastUint8x32(0x20)
	base := unsafe.Pointer(unsafe.SliceData(text))
	i := 0
	for ; i+64 <= n; i += 64 {
		p := unsafe.Add(base, i)
		m0 := archsimd.LoadUint8x32Array((*[32]uint8)(p)).Or(v20).Equal(vc).ToBits()
		m1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(p, 32))).Or(v20).Equal(vc).ToBits()
		if m := uint64(m0) | uint64(m1)<<32; m != 0 {
			archsimd.ClearAVXUpperBits()

			return i + bits.TrailingZeros64(m)
		}
	}
	for ; i+32 <= n; i += 32 {
		if m := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(base, i))).Or(v20).Equal(vc).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()

			return i + bits.TrailingZeros32(m)
		}
	}
	if i < n {
		last := n - 32
		if m := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(base, last))).Or(v20).Equal(vc).ToBits(); m != 0 {
			archsimd.ClearAVXUpperBits()

			return last + bits.TrailingZeros32(m)
		}
	}
	archsimd.ClearAVXUpperBits()

	return -1
}

func indexFold1AVX128(text []byte, c byte) int {
	n := len(text)
	vc := archsimd.BroadcastUint8x16(c)
	v20 := archsimd.BroadcastUint8x16(0x20)
	base := unsafe.Pointer(unsafe.SliceData(text))
	i := 0
	for ; i+32 <= n; i += 32 {
		p := unsafe.Add(base, i)
		m0 := archsimd.LoadUint8x16Array((*[16]uint8)(p)).Or(v20).Equal(vc).ToBits()
		m1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 16))).Or(v20).Equal(vc).ToBits()
		if m := uint32(m0) | uint32(m1)<<16; m != 0 {
			return i + bits.TrailingZeros32(m)
		}
	}
	for ; i+16 <= n; i += 16 {
		if m := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i))).Or(v20).Equal(vc).ToBits(); m != 0 {
			return i + bits.TrailingZeros16(m)
		}
	}
	if i < n {
		last := n - 16
		if m := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, last))).Or(v20).Equal(vc).ToBits(); m != 0 {
			return last + bits.TrailingZeros16(m)
		}
	}

	return -1
}

// findFoldPairAVX512 is a frameless leaf scanner over limit >= 64 candidate
// positions, returning the offset of the first matching 64-byte chunk and its
// 64-bit candidate lane mask, or (-1, 0) if none match.
func findFoldPairAVX512(baseA, baseB unsafe.Pointer, limit int, na, ma, nb, mb archsimd.Uint8x64) (int, uint64) {
	i := 0
	for ; i+128 <= limit; i += 128 {
		pA := unsafe.Add(baseA, i)
		pB := unsafe.Add(baseB, i)

		m0 := archsimd.LoadUint8x64Array((*[64]uint8)(pA)).Or(ma).Equal(na).
			And(archsimd.LoadUint8x64Array((*[64]uint8)(pB)).Or(mb).Equal(nb)).ToBits()
		m1 := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(pA, 64))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(pB, 64))).Or(mb).Equal(nb)).ToBits()

		if m0|m1 != 0 {
			if m0 != 0 {
				return i, m0
			}

			return i + 64, m1
		}
	}
	for ; i+64 <= limit; i += 64 {
		m := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(baseA, i))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(baseB, i))).Or(mb).Equal(nb)).ToBits()
		if m != 0 {
			return i, m
		}
	}
	if i < limit {
		last := limit - 64
		m := archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(baseA, last))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x64Array((*[64]uint8)(unsafe.Add(baseB, last))).Or(mb).Equal(nb)).ToBits()
		if m != 0 {
			return last, m
		}
	}

	return -1, 0
}

// findFoldPairAVX2 is a frameless leaf scanner over limit >= 32 candidate
// positions, returning the offset of the first matching 32-byte chunk and its
// 32-bit candidate lane mask, or (-1, 0) if none match.
func findFoldPairAVX2(baseA, baseB unsafe.Pointer, limit int, na, ma, nb, mb archsimd.Uint8x32) (int, uint32) {
	i := 0
	for ; i+64 <= limit; i += 64 {
		pA := unsafe.Add(baseA, i)
		pB := unsafe.Add(baseB, i)

		m0 := archsimd.LoadUint8x32Array((*[32]uint8)(pA)).Or(ma).Equal(na).
			And(archsimd.LoadUint8x32Array((*[32]uint8)(pB)).Or(mb).Equal(nb)).ToBits()
		m1 := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(pA, 32))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(pB, 32))).Or(mb).Equal(nb)).ToBits()

		if m0|m1 != 0 {
			if m0 != 0 {
				return i, m0
			}

			return i + 32, m1
		}
	}
	for ; i+32 <= limit; i += 32 {
		m := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(baseA, i))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(baseB, i))).Or(mb).Equal(nb)).ToBits()
		if m != 0 {
			return i, m
		}
	}
	if i < limit {
		last := limit - 32
		m := archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(baseA, last))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x32Array((*[32]uint8)(unsafe.Add(baseB, last))).Or(mb).Equal(nb)).ToBits()
		if m != 0 {
			return last, m
		}
	}

	return -1, 0
}

// findFoldPairAVX128 is a frameless leaf scanner over limit >= 16 candidate
// positions, returning the offset of the first matching 16-byte chunk and its
// 16-bit candidate lane mask, or (-1, 0) if none match.
func findFoldPairAVX128(baseA, baseB unsafe.Pointer, limit int, na, ma, nb, mb archsimd.Uint8x16) (int, uint16) {
	i := 0
	for ; i+32 <= limit; i += 32 {
		pA := unsafe.Add(baseA, i)
		pB := unsafe.Add(baseB, i)

		m0 := archsimd.LoadUint8x16Array((*[16]uint8)(pA)).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(pB)).Or(mb).Equal(nb)).ToBits()
		m1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pA, 16))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pB, 16))).Or(mb).Equal(nb)).ToBits()

		if m0|m1 != 0 {
			if m0 != 0 {
				return i, m0
			}

			return i + 16, m1
		}
	}
	for ; i+16 <= limit; i += 16 {
		m := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseA, i))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseB, i))).Or(mb).Equal(nb)).ToBits()
		if m != 0 {
			return i, m
		}
	}
	if i < limit {
		last := limit - 16
		m := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseA, last))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseB, last))).Or(mb).Equal(nb)).ToBits()
		if m != 0 {
			return last, m
		}
	}

	return -1, 0
}

func indexFoldWide(text, needle, mask []byte, foldA, foldB uint8) (int, bool) {
	if !patternHasAVX {
		return -1, false
	}
	limit := len(text) - len(needle) + 1
	if limit < 16 {
		return -1, false
	}
	if patternHasAVX512 && limit >= 64 {
		return indexFoldAVX512(text, needle, mask, foldA, foldB, limit), true
	}
	if patternHasAVX2 && limit >= 32 {
		return indexFoldAVX2(text, needle, mask, foldA, foldB, limit), true
	}

	return indexFoldAVX128(text, needle, mask, foldA, foldB, limit), true
}

func indexFoldAVX512(text, needle, mask []byte, foldA, foldB uint8, limit int) int {
	n := len(needle)
	na := archsimd.BroadcastUint8x64(needle[foldA])
	ma := archsimd.BroadcastUint8x64(mask[foldA])
	nb := archsimd.BroadcastUint8x64(needle[foldB])
	mb := archsimd.BroadcastUint8x64(mask[foldB])

	base := unsafe.Pointer(unsafe.SliceData(text))
	baseA := unsafe.Add(base, foldA)
	baseB := unsafe.Add(base, foldB)

	pos := 0
	for pos+64 <= limit {
		rel, m := findFoldPairAVX512(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit-pos, na, ma, nb, mb)
		if rel < 0 {
			archsimd.ClearAVXUpperBits()

			return -1
		}
		for ; m != 0; m &= m - 1 {
			at := pos + rel + bits.TrailingZeros64(m)
			if n == 2 || equalFold(text[at:at+n], needle, mask) {
				archsimd.ClearAVXUpperBits()

				return at
			}
		}
		pos += rel + 64
	}
	archsimd.ClearAVXUpperBits()
	if pos < limit {
		if rel := indexFold2SWAR(text[pos:], needle, mask, foldA, foldB); rel >= 0 {
			return pos + rel
		}
	}

	return -1
}

func indexFoldAVX2(text, needle, mask []byte, foldA, foldB uint8, limit int) int {
	n := len(needle)
	na := archsimd.BroadcastUint8x32(needle[foldA])
	ma := archsimd.BroadcastUint8x32(mask[foldA])
	nb := archsimd.BroadcastUint8x32(needle[foldB])
	mb := archsimd.BroadcastUint8x32(mask[foldB])

	base := unsafe.Pointer(unsafe.SliceData(text))
	baseA := unsafe.Add(base, foldA)
	baseB := unsafe.Add(base, foldB)

	pos := 0
	for pos+32 <= limit {
		rel, m := findFoldPairAVX2(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit-pos, na, ma, nb, mb)
		if rel < 0 {
			archsimd.ClearAVXUpperBits()

			return -1
		}
		for ; m != 0; m &= m - 1 {
			at := pos + rel + bits.TrailingZeros32(m)
			if n == 2 || equalFold(text[at:at+n], needle, mask) {
				archsimd.ClearAVXUpperBits()

				return at
			}
		}
		pos += rel + 32
	}
	archsimd.ClearAVXUpperBits()
	if pos < limit {
		if rel := indexFold2SWAR(text[pos:], needle, mask, foldA, foldB); rel >= 0 {
			return pos + rel
		}
	}

	return -1
}

func indexFoldAVX128(text, needle, mask []byte, foldA, foldB uint8, limit int) int {
	n := len(needle)
	na := archsimd.BroadcastUint8x16(needle[foldA])
	ma := archsimd.BroadcastUint8x16(mask[foldA])
	nb := archsimd.BroadcastUint8x16(needle[foldB])
	mb := archsimd.BroadcastUint8x16(mask[foldB])

	base := unsafe.Pointer(unsafe.SliceData(text))
	baseA := unsafe.Add(base, foldA)
	baseB := unsafe.Add(base, foldB)

	pos := 0
	for pos+16 <= limit {
		rel, m := findFoldPairAVX128(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit-pos, na, ma, nb, mb)
		if rel < 0 {
			return -1
		}
		for ; m != 0; m &= m - 1 {
			at := pos + rel + bits.TrailingZeros16(m)
			if n == 2 || equalFold(text[at:at+n], needle, mask) {
				return at
			}
		}
		pos += rel + 16
	}
	if pos < limit {
		if rel := indexFold2SWAR(text[pos:], needle, mask, foldA, foldB); rel >= 0 {
			return pos + rel
		}
	}

	return -1
}

func (p *Pattern) appendMatchesFoldWide(dst, offsets []uint32, data []byte, n int, checkBounds bool) ([]uint32, bool) {
	if !patternHasAVX {
		return dst, false
	}
	nlen := len(p.needle)
	end := int(offsets[n])
	start := int(offsets[0])
	if end-start-nlen+1 < 16 {
		return dst, false
	}
	if patternHasAVX512 && end-start-nlen+1 >= 64 {
		return p.appendMatchesFoldAVX512(dst, offsets, data[:end], start, end, n, checkBounds), true
	}
	if patternHasAVX2 && end-start-nlen+1 >= 32 {
		return p.appendMatchesFoldAVX2(dst, offsets, data[:end], start, end, n, checkBounds), true
	}

	return p.appendMatchesFoldAVX128(dst, offsets, data[:end], start, end, n, checkBounds), true
}

func (p *Pattern) appendMatchesFoldAVX512(dst, offsets []uint32, buf []byte, start, end, n int, checkBounds bool) []uint32 {
	needle, mask := p.needle, p.foldMask
	nlen := len(needle)
	a, b := p.foldA, p.foldB
	na := archsimd.BroadcastUint8x64(needle[a])
	ma := archsimd.BroadcastUint8x64(mask[a])
	nb := archsimd.BroadcastUint8x64(needle[b])
	mb := archsimd.BroadcastUint8x64(mask[b])
	base := unsafe.Pointer(unsafe.SliceData(buf))
	baseA := unsafe.Add(base, a)
	baseB := unsafe.Add(base, b)

	pos, entry := start, 0
	for entry < n {
		limit := end - pos - nlen + 1
		if limit <= 0 {
			break
		}
		var at int
		if limit >= 64 {
			rel, m := findFoldPairAVX512(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit, na, ma, nb, mb)
			if rel < 0 {
				break
			}
			at = -1
			for ; m != 0; m &= m - 1 {
				cand := pos + rel + bits.TrailingZeros64(m)
				if nlen == 2 || equalFold(buf[cand:cand+nlen], needle, mask) {
					at = cand

					break
				}
			}
			if at < 0 {
				pos += rel + 64

				continue
			}
		} else {
			archsimd.ClearAVXUpperBits()
			rel := indexFold2SWAR(buf[pos:], needle, mask, a, b)
			if rel < 0 {
				return dst
			}
			at = pos + rel
		}
		entry = advanceEntry(offsets, entry, n, at)
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if at+nlen <= hi && (!checkBounds || p.bounded(buf[lo:hi], at-lo)) {
			if cap(dst) == len(dst) {
				archsimd.ClearAVXUpperBits()
			}
			dst = append(dst, uint32(entry))
			pos = hi
			entry++

			continue
		}
		pos = at + 1
	}
	archsimd.ClearAVXUpperBits()

	return dst
}

func (p *Pattern) appendMatchesFoldAVX2(dst, offsets []uint32, buf []byte, start, end, n int, checkBounds bool) []uint32 {
	needle, mask := p.needle, p.foldMask
	nlen := len(needle)
	a, b := p.foldA, p.foldB
	na := archsimd.BroadcastUint8x32(needle[a])
	ma := archsimd.BroadcastUint8x32(mask[a])
	nb := archsimd.BroadcastUint8x32(needle[b])
	mb := archsimd.BroadcastUint8x32(mask[b])
	base := unsafe.Pointer(unsafe.SliceData(buf))
	baseA := unsafe.Add(base, a)
	baseB := unsafe.Add(base, b)

	pos, entry := start, 0
	for entry < n {
		limit := end - pos - nlen + 1
		if limit <= 0 {
			break
		}
		var at int
		if limit >= 32 {
			rel, m := findFoldPairAVX2(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit, na, ma, nb, mb)
			if rel < 0 {
				break
			}
			at = -1
			for ; m != 0; m &= m - 1 {
				cand := pos + rel + bits.TrailingZeros32(m)
				if nlen == 2 || equalFold(buf[cand:cand+nlen], needle, mask) {
					at = cand

					break
				}
			}
			if at < 0 {
				pos += rel + 32

				continue
			}
		} else {
			archsimd.ClearAVXUpperBits()
			rel := indexFold2SWAR(buf[pos:], needle, mask, a, b)
			if rel < 0 {
				return dst
			}
			at = pos + rel
		}
		entry = advanceEntry(offsets, entry, n, at)
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if at+nlen <= hi && (!checkBounds || p.bounded(buf[lo:hi], at-lo)) {
			if cap(dst) == len(dst) {
				archsimd.ClearAVXUpperBits()
			}
			dst = append(dst, uint32(entry))
			pos = hi
			entry++

			continue
		}
		pos = at + 1
	}
	archsimd.ClearAVXUpperBits()

	return dst
}

func (p *Pattern) appendMatchesFoldAVX128(dst, offsets []uint32, buf []byte, start, end, n int, checkBounds bool) []uint32 {
	needle, mask := p.needle, p.foldMask
	nlen := len(needle)
	a, b := p.foldA, p.foldB
	na := archsimd.BroadcastUint8x16(needle[a])
	ma := archsimd.BroadcastUint8x16(mask[a])
	nb := archsimd.BroadcastUint8x16(needle[b])
	mb := archsimd.BroadcastUint8x16(mask[b])
	base := unsafe.Pointer(unsafe.SliceData(buf))
	baseA := unsafe.Add(base, a)
	baseB := unsafe.Add(base, b)

	pos, entry := start, 0
	for entry < n {
		limit := end - pos - nlen + 1
		if limit <= 0 {
			break
		}
		var at int
		if limit >= 16 {
			rel, m := findFoldPairAVX128(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit, na, ma, nb, mb)
			if rel < 0 {
				break
			}
			at = -1
			for ; m != 0; m &= m - 1 {
				cand := pos + rel + bits.TrailingZeros16(m)
				if nlen == 2 || equalFold(buf[cand:cand+nlen], needle, mask) {
					at = cand

					break
				}
			}
			if at < 0 {
				pos += rel + 16

				continue
			}
		} else {
			rel := indexFold2SWAR(buf[pos:], needle, mask, a, b)
			if rel < 0 {
				return dst
			}
			at = pos + rel
		}
		entry = advanceEntry(offsets, entry, n, at)
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if at+nlen <= hi && (!checkBounds || p.bounded(buf[lo:hi], at-lo)) {
			dst = append(dst, uint32(entry))
			pos = hi
			entry++

			continue
		}
		pos = at + 1
	}

	return dst
}
