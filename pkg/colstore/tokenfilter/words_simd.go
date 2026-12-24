//go:build goexperiment.simd && (amd64 || arm64) && go1.27

package tokenfilter

import (
	"math/bits"
	"os"
	"strconv"
	"strings"
)

// godebugSIMDMaxBits parses the optional "simd=" setting from GODEBUG.
// It returns (bits, true) when GODEBUG explicitly sets simd=N (or simd=+N),
// matching stdlib simd's handling of GODEBUG=simd=0,128,256,512.
func godebugSIMDMaxBits() (int, bool) {
	godebug := os.Getenv("GODEBUG")
	if godebug == "" {
		return 0, false
	}
	maxBits := 0
	found := false
	for godebug != "" {
		var entry string
		if i := strings.IndexByte(godebug, ','); i >= 0 {
			entry, godebug = godebug[:i], godebug[i+1:]
		} else {
			entry, godebug = godebug, ""
		}
		val, ok := strings.CutPrefix(entry, "simd=")
		if !ok {
			continue
		}
		val = strings.TrimPrefix(val, "+")
		if val == "" {
			continue
		}
		n, err := strconv.Atoi(val)
		if err != nil || n < 0 {
			continue
		}
		maxBits = n
		found = true
	}

	return maxBits, found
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

func (ws *Words) verifyBuckets(data []byte, lo, hi, at int, live uint64, bmask uint8, fpOff []int) bool {
	for bm := bmask; bm != 0; bm &= bm - 1 {
		b := bits.TrailingZeros8(bm)
		if cand := ws.bucketWords[b] & live; cand != 0 && ws.verifyAnyAt(data, lo, hi, at, cand, fpOff) {
			return true
		}
	}

	return false
}

func findTeddy3Tail(buf []byte, loT, hiT *[3][16]uint8, activeBuckets uint8) (int, uint8) {
	for i := 0; i+2 < len(buf); i++ {
		c0, c1, c2 := buf[i], buf[i+1], buf[i+2]
		m0 := loT[0][c0&0x0F] & hiT[0][c0>>4] & activeBuckets
		if m0 == 0 {
			continue
		}
		m1 := m0 & loT[1][c1&0x0F] & hiT[1][c1>>4]
		if m1 == 0 {
			continue
		}
		if m2 := m1 & loT[2][c2&0x0F] & hiT[2][c2>>4]; m2 != 0 {
			return i, m2
		}
	}

	return -1, 0
}

func findTeddy2Tail(buf []byte, loT, hiT *[2][16]uint8, activeBuckets uint8) (int, uint8) {
	for i := 0; i+1 < len(buf); i++ {
		c0, c1 := buf[i], buf[i+1]
		m0 := loT[0][c0&0x0F] & hiT[0][c0>>4] & activeBuckets
		if m0 == 0 {
			continue
		}
		if m1 := m0 & loT[1][c1&0x0F] & hiT[1][c1>>4]; m1 != 0 {
			return i, m1
		}
	}

	return -1, 0
}

// appendNewBits appends every entry index in [startEntry, endEntry) that is
// set in bitsBuf and not set in skip, in strictly ascending order.
func appendNewBits(dst []uint32, bitsBuf, skip []uint64, startEntry, endEntry int) []uint32 {
	if startEntry >= endEntry {
		return dst
	}
	firstWord := startEntry >> 6
	lastWord := (endEntry - 1) >> 6
	for w := firstWord; w <= lastWord; w++ {
		word := bitsBuf[w]
		if skip != nil {
			word &^= skip[w]
		}
		if w == firstWord {
			word &= ^uint64(0) << (uint(startEntry) & 63)
		}
		if w == lastWord {
			if rem := uint(endEntry) & 63; rem != 0 {
				word &= (uint64(1) << rem) - 1
			}
		}
		base := uint32(w << 6)
		for word != 0 {
			dst = append(dst, base+uint32(bits.TrailingZeros64(word)))
			word &= word - 1
		}
	}

	return dst
}

// scanTeddyGroups runs scanTeddyGroupSIMD across every 8-word Teddy group that
// intersects live. When multiple groups are active and outBits is nil, hits
// are collected in a stack bitset so entries are emitted once in strictly
// ascending order while later groups skip entries already matched.
func (ws *Words) scanTeddyGroups(
	dst []uint32,
	outBits []uint64,
	offsets []uint32,
	data []byte,
	startEntry, endEntry int,
	live uint64,
	skip []uint64,
) []uint32 {
	if len(ws.teddyGroups) == 0 {
		return ws.scanTeddyGroupSIMD(dst, outBits, offsets, data, startEntry, endEntry, live, skip, &ws.teddy2Lo, &ws.teddy2Hi, &ws.teddy3Lo, &ws.teddy3Hi)
	}
	activeCount := 0
	lastIdx := -1
	for g := range ws.teddyGroups {
		if live&ws.teddyGroups[g].liveMask != 0 {
			activeCount++
			lastIdx = g
		}
	}
	if activeCount == 0 {
		return dst
	}
	if activeCount == 1 {
		grp := &ws.teddyGroups[lastIdx]

		return ws.scanTeddyGroupSIMD(dst, outBits, offsets, data, startEntry, endEntry, live&grp.liveMask, skip, &grp.teddy2Lo, &grp.teddy2Hi, &grp.teddy3Lo, &grp.teddy3Hi)
	}
	if outBits != nil {
		for g := range ws.teddyGroups {
			grp := &ws.teddyGroups[g]
			gl := live & grp.liveMask
			if gl == 0 {
				continue
			}
			ws.scanTeddyGroupSIMD(nil, outBits, offsets, data, startEntry, endEntry, gl, outBits, &grp.teddy2Lo, &grp.teddy2Hi, &grp.teddy3Lo, &grp.teddy3Hi)
		}

		return dst
	}
	wordsNeeded := (endEntry + 63) >> 6
	var stackBits [256]uint64
	var bitsBuf []uint64
	if wordsNeeded <= len(stackBits) {
		bitsBuf = stackBits[:wordsNeeded]
	} else {
		bitsBuf = make([]uint64, wordsNeeded)
	}
	if skip != nil {
		copy(bitsBuf, skip[:wordsNeeded])
	}
	for g := range ws.teddyGroups {
		grp := &ws.teddyGroups[g]
		gl := live & grp.liveMask
		if gl == 0 {
			continue
		}
		ws.scanTeddyGroupSIMD(nil, bitsBuf, offsets, data, startEntry, endEntry, gl, bitsBuf, &grp.teddy2Lo, &grp.teddy2Hi, &grp.teddy3Lo, &grp.teddy3Hi)
	}

	return appendNewBits(dst, bitsBuf, skip, startEntry, endEntry)
}
