//go:build goexperiment.simd && arm64 && go1.27

package tokenfilter

import (
	"math/bits"
	"simd"
	"simd/archsimd"
	"unsafe"
)

var patternHasNEON = initPatternNEON()

func initPatternNEON() bool {
	if simd.Emulated() {
		return false
	}
	if maxBits, explicit := godebugSIMDMaxBits(); explicit && maxBits < 128 {
		return false
	}

	return true
}

func firstLaneNEON(c archsimd.Uint8x16) int {
	v64 := c.ReshapeToUint64s()
	if lo := v64.GetElem(0); lo != 0 {
		return bits.TrailingZeros64(lo) >> 3
	}

	return 8 + bits.TrailingZeros64(v64.GetElem(1))>>3
}

func indexFold1Wide(text []byte, c byte) (int, bool) {
	if !patternHasNEON || len(text) < 16 {
		return -1, false
	}
	n := len(text)
	vc := archsimd.BroadcastUint8x16(c)
	v20 := archsimd.BroadcastUint8x16(0x20)
	base := unsafe.Pointer(unsafe.SliceData(text))

	i := 0
	for ; i+64 <= n; i += 64 {
		p := unsafe.Add(base, i)
		c0 := archsimd.LoadUint8x16Array((*[16]uint8)(p)).Or(v20).Equal(vc).ToInt8x16().ToBits()
		c1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 16))).Or(v20).Equal(vc).ToInt8x16().ToBits()
		c2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 32))).Or(v20).Equal(vc).ToInt8x16().ToBits()
		c3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(p, 48))).Or(v20).Equal(vc).ToInt8x16().ToBits()
		if c0.Or(c1).Or(c2.Or(c3)).ReduceMax() != 0 {
			if c0.ReduceMax() != 0 {
				return i + firstLaneNEON(c0), true
			}
			if c1.ReduceMax() != 0 {
				return i + 16 + firstLaneNEON(c1), true
			}
			if c2.ReduceMax() != 0 {
				return i + 32 + firstLaneNEON(c2), true
			}

			return i + 48 + firstLaneNEON(c3), true
		}
	}
	for ; i+16 <= n; i += 16 {
		m := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, i))).Or(v20).Equal(vc).ToInt8x16().ToBits()
		if m.ReduceMax() != 0 {
			return i + firstLaneNEON(m), true
		}
	}
	if i < n {
		last := n - 16
		m := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(base, last))).Or(v20).Equal(vc).ToInt8x16().ToBits()
		if m.ReduceMax() != 0 {
			return last + firstLaneNEON(m), true
		}
	}

	return -1, true
}

// findFoldPairNEON is a frameless leaf scanner over limit >= 16 candidate
// positions, returning the offset of the first matching 16-byte chunk and its
// lane hit mask (0xFF per candidate lane), or (-1, zero) if none match.
func findFoldPairNEON(baseA, baseB unsafe.Pointer, limit int, na, ma, nb, mb archsimd.Uint8x16) (int, archsimd.Uint8x16) {
	i := 0
	for ; i+64 <= limit; i += 64 {
		pA := unsafe.Add(baseA, i)
		pB := unsafe.Add(baseB, i)

		c0 := archsimd.LoadUint8x16Array((*[16]uint8)(pA)).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(pB)).Or(mb).Equal(nb)).ToInt8x16().ToBits()
		c1 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pA, 16))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pB, 16))).Or(mb).Equal(nb)).ToInt8x16().ToBits()
		c2 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pA, 32))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pB, 32))).Or(mb).Equal(nb)).ToInt8x16().ToBits()
		c3 := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pA, 48))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(pB, 48))).Or(mb).Equal(nb)).ToInt8x16().ToBits()

		if c0.Or(c1).Or(c2.Or(c3)).ReduceMax() != 0 {
			if c0.ReduceMax() != 0 {
				return i, c0
			}
			if c1.ReduceMax() != 0 {
				return i + 16, c1
			}
			if c2.ReduceMax() != 0 {
				return i + 32, c2
			}

			return i + 48, c3
		}
	}
	for ; i+16 <= limit; i += 16 {
		c := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseA, i))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseB, i))).Or(mb).Equal(nb)).ToInt8x16().ToBits()
		if c.ReduceMax() != 0 {
			return i, c
		}
	}
	if i < limit {
		last := limit - 16
		c := archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseA, last))).Or(ma).Equal(na).
			And(archsimd.LoadUint8x16Array((*[16]uint8)(unsafe.Add(baseB, last))).Or(mb).Equal(nb)).ToInt8x16().ToBits()
		if c.ReduceMax() != 0 {
			return last, c
		}
	}

	var zero archsimd.Uint8x16

	return -1, zero
}

func verifyNEON16(text, needle, mask []byte, baseOff int, c archsimd.Uint8x16) int {
	n := len(needle)
	v64 := c.ReshapeToUint64s()
	if lo := v64.GetElem(0) & lowBits; lo != 0 {
		for ; lo != 0; lo &= lo - 1 {
			at := baseOff + bits.TrailingZeros64(lo)>>3
			if n == 2 || equalFold(text[at:at+n], needle, mask) {
				return at
			}
		}
	}
	if hi := v64.GetElem(1) & lowBits; hi != 0 {
		for ; hi != 0; hi &= hi - 1 {
			at := baseOff + 8 + bits.TrailingZeros64(hi)>>3
			if n == 2 || equalFold(text[at:at+n], needle, mask) {
				return at
			}
		}
	}

	return -1
}

func indexFoldWide(text, needle, mask []byte, foldA, foldB uint8) (int, bool) {
	if !patternHasNEON {
		return -1, false
	}
	n := len(needle)
	limit := len(text) - n + 1
	if limit < 16 {
		return -1, false
	}
	na := archsimd.BroadcastUint8x16(needle[foldA])
	ma := archsimd.BroadcastUint8x16(mask[foldA])
	nb := archsimd.BroadcastUint8x16(needle[foldB])
	mb := archsimd.BroadcastUint8x16(mask[foldB])

	base := unsafe.Pointer(unsafe.SliceData(text))
	baseA := unsafe.Add(base, foldA)
	baseB := unsafe.Add(base, foldB)

	pos := 0
	for pos+16 <= limit {
		rel, hit := findFoldPairNEON(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit-pos, na, ma, nb, mb)
		if rel < 0 {
			return -1, true
		}
		if at := verifyNEON16(text, needle, mask, pos+rel, hit); at >= 0 {
			return at, true
		}
		pos += rel + 16
	}
	a, b := int(foldA), int(foldB)
	ca, cb := needle[a], needle[b]
	fa, fb := mask[a], mask[b]
	for ; pos < limit; pos++ {
		if text[pos+a]|fa == ca && text[pos+b]|fb == cb && (n == 2 || equalFold(text[pos:pos+n], needle, mask)) {
			return pos, true
		}
	}

	return -1, true
}

// appendMatchesFoldWide scans an entire column data buffer for a case-folded
// ASCII pattern with len(needle) >= 2 and !foldSkip, hoisting NEON anchor
// broadcasts once across all entries instead of once per match.
func (p *Pattern) appendMatchesFoldWide(dst, offsets []uint32, data []byte, n int, checkBounds bool) ([]uint32, bool) {
	if !patternHasNEON {
		return dst, false
	}
	needle, mask := p.needle, p.foldMask
	nlen := len(needle)
	end := int(offsets[n])
	start := int(offsets[0])
	if end-start-nlen+1 < 16 {
		return dst, false
	}
	a, b := int(p.foldA), int(p.foldB)
	ca, cb := needle[a], needle[b]
	fa, fb := mask[a], mask[b]
	na := archsimd.BroadcastUint8x16(ca)
	ma := archsimd.BroadcastUint8x16(fa)
	nb := archsimd.BroadcastUint8x16(cb)
	mb := archsimd.BroadcastUint8x16(fb)

	buf := data[:end]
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
			rel, hit := findFoldPairNEON(unsafe.Add(baseA, pos), unsafe.Add(baseB, pos), limit, na, ma, nb, mb)
			if rel < 0 {
				break
			}
			at = verifyNEON16(buf, needle, mask, pos+rel, hit)
			if at < 0 {
				pos += rel + 16

				continue
			}
		} else {
			at = -1
			for cur := pos; cur < pos+limit; cur++ {
				if buf[cur+a]|fa == ca && buf[cur+b]|fb == cb && (nlen == 2 || equalFold(buf[cur:cur+nlen], needle, mask)) {
					at = cur

					break
				}
			}
			if at < 0 {
				break
			}
		}
		entry = advanceEntry(offsets, entry, n, at)
		lo, hi := int(offsets[entry]), int(offsets[entry+1])
		if at+nlen <= hi && (!checkBounds || p.bounded(data[lo:hi], at-lo)) {
			dst = append(dst, uint32(entry))
			pos = hi
			entry++

			continue
		}
		pos = at + 1
	}

	return dst, true
}
