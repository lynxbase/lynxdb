package part

import (
	"encoding/binary"
	"math/bits"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A page-mask filter sits at the end of a paged column's front section (after
// lengths, immediately before the paged section blob) when flagPageFilter is
// set, covered by frontCRC. It maps each unlisted token hash to the set of
// pages (0..pages-1) that may hold that token, using 2 independent hashes
// (or 1 hash when bucket budget is below 2 bits per token per page).
//
// Wire layout (uncompressed for O(1) zero-allocation probing):
//
//	[0]        flags|maskBytes: low 4 bits = maskBytes (1, 2, 4, or 8);
//	           bit 4 (pageFilterOneHash) = 1 when using a single hash
//	[1]        pages: 2..64
//	[2..4)     buckets: uint16 LE in [pageFilterMinBuckets..pageFilterMaxBuckets]
//	[4..4+N)   buckets * maskBytes little-endian page bitmasks
//	[4+N..8+N) exact 4-byte copy of [0..4) so readers can parse from the tail
//	           of front[0:ref.front] without decoding lengths
const (
	pageFilterFrameBytes = 8 // 4-byte leading header + 4-byte trailing copy
	pageFilterMinBuckets = 16
	pageFilterMaxBuckets = 65535
	pageFilterWidthMask  = 0x0f
	pageFilterOneHash    = 0x10
)

// pageFilterMaskBytes returns the byte width of one page-mask bucket for pages
// pages (2..64), or 0 when out of range.
func pageFilterMaskBytes(pages int) uint8 {
	switch {
	case pages < 2 || pages > maxPages:
		return 0
	case pages <= 8:
		return 1
	case pages <= 16:
		return 2
	case pages <= 32:
		return 4
	default:
		return 8
	}
}

// pageFilterBuckets returns two independent bucket indices in [0, buckets)
// using fast-range multiplication (no division, no power-of-two constraint).
func pageFilterBuckets(h uint64, buckets uint32) (uint32, uint32) {
	if h == 0 {
		h = 1
	}
	b := uint64(buckets)
	h1 := uint32((uint64(uint32(h)) * b) >> 32)
	h2 := uint32((uint64(uint32((h*0x9e3779b97f4a7c15)>>32)) * b) >> 32)

	return h1, h2
}

// pageFilterView is a zero-copy view over an encoded page-mask filter payload.
type pageFilterView struct {
	data      []byte
	maskBytes uint8
	pages     uint8
	oneHash   bool
	buckets   uint32
}

func validPageFilterHeader(hdr []byte) (maskBytes, pages uint8, oneHash bool, buckets int, ok bool) {
	meta := hdr[0]
	if meta&^(pageFilterWidthMask|pageFilterOneHash) != 0 {
		return 0, 0, false, 0, false
	}
	maskBytes = meta & pageFilterWidthMask
	oneHash = meta&pageFilterOneHash != 0
	pages = hdr[1]
	b := binary.LittleEndian.Uint16(hdr[2:4])
	if maskBytes == 0 || maskBytes != pageFilterMaskBytes(int(pages)) {
		return 0, 0, false, 0, false
	}
	if int(b) < pageFilterMinBuckets {
		return 0, 0, false, 0, false
	}

	return maskBytes, pages, oneHash, int(b), true
}

// skipPageFilter validates and skips an encoded page-mask filter at the start
// of src, returning the remaining slice, bytes consumed, and validity.
func skipPageFilter(src []byte) (rest []byte, n int, ok bool) {
	if len(src) < pageFilterFrameBytes {
		return nil, 0, false
	}
	maskBytes, _, _, buckets, ok := validPageFilterHeader(src[:4])
	if !ok {
		return nil, 0, false
	}
	total := pageFilterFrameBytes + buckets*int(maskBytes)
	if len(src) < total {
		return nil, 0, false
	}
	if binary.LittleEndian.Uint32(src[:4]) != binary.LittleEndian.Uint32(src[total-4:total]) {
		return nil, 0, false
	}

	return src[total:], total, true
}

// parsePageFilterTail parses an encoded page-mask filter anchored at the end
// of front (chunk[:ref.front]) without reading or decompressing lengths.
func parsePageFilterTail(front []byte) (pageFilterView, bool) {
	if len(front) < pageFilterFrameBytes {
		return pageFilterView{}, false
	}
	tr := front[len(front)-4:]
	maskBytes, pages, oneHash, buckets, ok := validPageFilterHeader(tr)
	if !ok {
		return pageFilterView{}, false
	}
	total := pageFilterFrameBytes + buckets*int(maskBytes)
	if len(front) < total {
		return pageFilterView{}, false
	}
	start := len(front) - total
	if binary.LittleEndian.Uint32(front[start:start+4]) != binary.LittleEndian.Uint32(tr) {
		return pageFilterView{}, false
	}

	return pageFilterView{
		data:      front[start+4 : len(front)-4],
		maskBytes: maskBytes,
		pages:     pages,
		oneHash:   oneHash,
		buckets:   uint32(buckets),
	}, true
}

func (pf pageFilterView) load(idx uint32) uint64 {
	switch pf.maskBytes {
	case 1:
		return uint64(pf.data[idx])
	case 2:
		return uint64(binary.LittleEndian.Uint16(pf.data[idx*2:]))
	case 4:
		return uint64(binary.LittleEndian.Uint32(pf.data[idx*4:]))
	default:
		return binary.LittleEndian.Uint64(pf.data[idx*8:])
	}
}

func (pf pageFilterView) probeOne(h uint64) uint64 {
	h1, h2 := pageFilterBuckets(h, pf.buckets)
	m := pf.load(h1)
	if !pf.oneHash {
		m &= pf.load(h2)
	}

	return m
}

// probe returns the bitmask of pages that may hold all hashes (when anyHash is
// false) or at least one hash (when anyHash is true).
func (pf pageFilterView) probe(hashes []uint64, anyHash bool) uint64 {
	validBits := ^uint64(0) >> (64 - uint(pf.pages))
	if len(hashes) == 0 {
		return validBits
	}
	if anyHash {
		var keep uint64
		for _, h := range hashes {
			keep |= pf.probeOne(h)
		}

		return keep & validBits
	}
	keep := validBits
	for _, h := range hashes {
		keep &= pf.probeOne(h)
		if keep == 0 {
			return 0
		}
	}

	return keep
}

// buildPageFilter writes an unlisted-token page-mask filter for column c into
// dst and returns the encoded slice, or nil when no useful filter can be built
// (fewer than 2 pages, no unlisted tokens, or bucket budget too saturated).
//
// listed, when non-nil, marks token indices (0 .. keysTo-keysFrom-1) already
// listed in c's WordIndex, which are excluded from the filter.
func (w *Writer) buildPageFilter(c *indexColumn, listed vec.Bitmap, dst []byte) []byte {
	ix := &w.ix
	cuts := ix.pageCuts[c.cutsFrom:c.cutsTo]
	pages := len(cuts)
	if pages < 2 || pages > maxPages || c.rawBytes < w.pagedFrom {
		return nil
	}
	maskBytes := pageFilterMaskBytes(pages)
	if maskBytes == 0 {
		return nil
	}
	toks := ix.pairTokens[c.from:c.to]
	ids := ix.pairIDs[c.from:c.to]
	if len(toks) == 0 {
		return nil
	}
	nKeys := c.keysTo - c.keysFrom
	if nKeys <= 0 {
		return nil
	}
	var pageEnd [maxPages]uint32
	sum := uint32(0)
	for p, cnt := range cuts {
		sum += uint32(cnt)
		pageEnd[p] = sum
	}
	if int(sum) != c.values {
		return nil
	}

	// Pass 1: accumulate per-token page bitmasks and count distinct (unlisted
	// token, page) pairs in O(pairs). Pre-marking listed tokens with all bits
	// set turns the per-pair listed check into the same bit test as same-page
	// deduplication; Pass 2 then walks only the nKeys distinct tokens.
	// Columns with <= 32 pages reuse ix.last (dead after buildIndexes search)
	// to avoid allocating a separate 64-bit mask buffer.
	unlistedPairs := 0
	var pageMasks32 []uint32
	var pageMasks64 []uint64
	if pages <= 32 {
		const listedMask32 = ^uint32(0)
		pageMasks32 = grow(ix.last, nKeys)
		clear(pageMasks32)
		ix.last = pageMasks32
		for wi, word := range listed {
			base := wi << 6
			for word != 0 {
				t := base + bits.TrailingZeros64(word)
				if t < nKeys {
					pageMasks32[t] = listedMask32
				}
				word &= word - 1
			}
		}
		p := 0
		curEnd := pageEnd[0]
		bit := uint32(1)
		_ = ids[len(toks)-1]
		for k, t := range toks {
			id := ids[k]
			if id >= curEnd {
				for p+1 < pages && id >= pageEnd[p] {
					p++
				}
				curEnd = pageEnd[p]
				bit = uint32(1) << uint(p)
			}
			if pm := pageMasks32[t]; pm&bit == 0 {
				pageMasks32[t] = pm | bit
				unlistedPairs++
			}
		}
	} else {
		const listedMask64 = ^uint64(0)
		pageMasks64 = grow(ix.pageMasks, nKeys)
		clear(pageMasks64)
		ix.pageMasks = pageMasks64
		for wi, word := range listed {
			base := wi << 6
			for word != 0 {
				t := base + bits.TrailingZeros64(word)
				if t < nKeys {
					pageMasks64[t] = listedMask64
				}
				word &= word - 1
			}
		}
		p := 0
		curEnd := pageEnd[0]
		bit := uint64(1)
		_ = ids[len(toks)-1]
		for k, t := range toks {
			id := ids[k]
			if id >= curEnd {
				for p+1 < pages && id >= pageEnd[p] {
					p++
				}
				curEnd = pageEnd[p]
				bit = uint64(1) << uint(p)
			}
			if pm := pageMasks64[t]; pm&bit == 0 {
				pageMasks64[t] = pm | bit
				unlistedPairs++
			}
		}
	}
	if unlistedPairs == 0 {
		return nil
	}

	// Size buckets at 2.5 bits per distinct unlisted token per page (~30% FP
	// per page with 2 hashes, skipping ~70% of non-matching pages), capped at
	// min(rawBytes/64, pagesStored/32) so total disk growth stays <= ~1.5%.
	// Below the mathematical crossover of 1/ln(phi) ~= 2.08 bits/token/page,
	// 1 hash achieves a strictly lower false positive rate than 2 hashes.
	avgPerPage := (unlistedPairs + pages - 1) / pages
	maxBytes := c.rawBytes / 64
	if c.pagesStored > 0 {
		maxBytes = min(maxBytes, max(c.pagesStored/32, pageFilterMinBuckets*int(maskBytes)+pageFilterFrameBytes))
	}
	maxPayload := maxBytes - pageFilterFrameBytes
	if maxPayload < pageFilterMinBuckets*int(maskBytes) {
		return nil
	}
	maxBuckets := min(maxPayload/int(maskBytes), pageFilterMaxBuckets)
	if maxBuckets < pageFilterMinBuckets {
		return nil
	}

	buckets := min(max((5*avgPerPage+1)/2, pageFilterMinBuckets), maxBuckets)
	// Skip emitting a filter that would be too saturated to prune effectively.
	if buckets < avgPerPage {
		return nil
	}
	oneHash := buckets*100 <= avgPerPage*208

	totalLen := pageFilterFrameBytes + buckets*int(maskBytes)
	out := grow(dst, totalLen)
	clear(out)
	meta := maskBytes
	if oneHash {
		meta |= pageFilterOneHash
	}
	out[0] = meta
	out[1] = uint8(pages)
	binary.LittleEndian.PutUint16(out[2:4], uint16(buckets))
	copy(out[totalLen-4:totalLen], out[:4])
	payload := out[4 : totalLen-4]
	uBuckets := uint32(buckets)
	hashes := ix.keyHashes[c.keysFrom:c.keysTo]

	// Pass 2: OR each distinct unlisted token's page mask into its bucket(s).
	switch maskBytes {
	case 1:
		const listedMask32 = ^uint32(0)
		for t := range nKeys {
			pm := pageMasks32[t]
			if pm == 0 || pm == listedMask32 {
				continue
			}
			h1, h2 := pageFilterBuckets(hashes[t], uBuckets)
			b := uint8(pm)
			payload[h1] |= b
			if !oneHash {
				payload[h2] |= b
			}
		}
	case 2:
		const listedMask32 = ^uint32(0)
		for t := range nKeys {
			pm := pageMasks32[t]
			if pm == 0 || pm == listedMask32 {
				continue
			}
			h1, h2 := pageFilterBuckets(hashes[t], uBuckets)
			b := uint16(pm)
			binary.LittleEndian.PutUint16(payload[h1*2:], binary.LittleEndian.Uint16(payload[h1*2:])|b)
			if !oneHash {
				binary.LittleEndian.PutUint16(payload[h2*2:], binary.LittleEndian.Uint16(payload[h2*2:])|b)
			}
		}
	case 4:
		const listedMask32 = ^uint32(0)
		for t := range nKeys {
			pm := pageMasks32[t]
			if pm == 0 || (pm == listedMask32 && listed != nil && listed.Get(t)) {
				continue
			}
			h1, h2 := pageFilterBuckets(hashes[t], uBuckets)
			binary.LittleEndian.PutUint32(payload[h1*4:], binary.LittleEndian.Uint32(payload[h1*4:])|pm)
			if !oneHash {
				binary.LittleEndian.PutUint32(payload[h2*4:], binary.LittleEndian.Uint32(payload[h2*4:])|pm)
			}
		}
	default:
		const listedMask64 = ^uint64(0)
		for t := range nKeys {
			pm := pageMasks64[t]
			if pm == 0 || (pm == listedMask64 && listed != nil && listed.Get(t)) {
				continue
			}
			h1, h2 := pageFilterBuckets(hashes[t], uBuckets)
			binary.LittleEndian.PutUint64(payload[h1*8:], binary.LittleEndian.Uint64(payload[h1*8:])|pm)
			if !oneHash {
				binary.LittleEndian.PutUint64(payload[h2*8:], binary.LittleEndian.Uint64(payload[h2*8:])|pm)
			}
		}
	}

	// Guard against extreme per-page skew saturating >85% of active page bits.
	setBits := 0
	for _, b := range payload {
		setBits += bits.OnesCount8(b)
	}
	if setBits*20 > buckets*pages*17 {
		return nil
	}

	return out
}
