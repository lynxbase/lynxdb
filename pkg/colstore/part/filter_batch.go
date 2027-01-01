package part

import (
	"cmp"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type blockFilterDesc struct {
	before    uint32
	perStripe uint32
	size      uint32
	cellsLog2 uint8
	flags     uint8
}

type stripeHash struct {
	stripe uint32
	hash   uint64
}

// GroupFilterBatch evaluates single-column token, prefix, and n-gram filter
// probes stripe-first across up to 64 contiguous blocks of one filter group.
// Reusing one value per worker avoids per-block filter lookups, repeated
// read-ahead checks, and heap allocations.
type GroupFilterBatch struct {
	fc       *FilterCursor
	p        *Part
	g        *filterGroup
	groupIdx int
	pathID   uint32
	kind     vec.Kind
	baseBlk  int
	count    int

	wordSpanKnown bool
	wordColFrom   uint64
	wordColTo     uint64
	ngSpanKnown   bool
	ngColFrom     uint64
	ngColTo       uint64

	wordResolved uint64
	wordPresent  uint64
	wordDescs    [64]blockFilterDesc

	ngResolved uint64
	ngPresent  uint64
	ngDescs    [64]blockFilterDesc
}

// Reset binds b to the contiguous chunk [baseBlk, baseBlk+count) (count <= 64)
// within filter group groupIdx of fc's Part for column (pathID, kind).
// Passing fc == nil releases references held by b.
func (b *GroupFilterBatch) Reset(fc *FilterCursor, groupIdx int, pathID uint32, kind vec.Kind, baseBlk, count int) {
	if fc == nil || fc.p == nil {
		b.fc = nil
		b.p = nil
		b.g = nil
		b.groupIdx = -1
		b.wordSpanKnown = false
		b.ngSpanKnown = false
		b.wordResolved = 0
		b.wordPresent = 0
		b.ngResolved = 0
		b.ngPresent = 0

		return
	}
	p := fc.p
	if b.p != p || b.groupIdx != groupIdx || b.pathID != pathID || b.kind != kind {
		b.p = p
		b.groupIdx = groupIdx
		b.pathID = pathID
		b.kind = kind
		b.wordSpanKnown = false
		b.ngSpanKnown = false
	}
	b.fc = fc
	b.baseBlk = baseBlk
	b.count = count
	b.wordResolved = 0
	b.wordPresent = 0
	b.ngResolved = 0
	b.ngPresent = 0
	if groupIdx >= 0 && groupIdx < len(p.groups) {
		b.g = &p.groups[groupIdx]
	} else {
		b.g = nil
	}
}

func (b *GroupFilterBatch) ensureWordDescs(mask uint64) uint64 {
	missing := mask &^ b.wordResolved
	if missing != 0 {
		p := b.p
		stripes := b.g.stripes
		stripesLog2 := uint8(bits.TrailingZeros64(stripes))
		for m := missing; m != 0; m &= m - 1 {
			i := bits.TrailingZeros64(m)
			_, first, end := p.blockFilters(b.baseBlk + i)
			f, _ := p.columnFilter(first, end, b.pathID, b.kind)
			if f >= 0 {
				e := p.filters[f*filterEntrySize:]
				cellsLog2 := e[5]
				pieces := binary.LittleEndian.Uint32(e[8:])
				perStripeLog2 := cellsLog2 - stripesLog2
				b.wordDescs[i] = blockFilterDesc{
					before:    binary.LittleEndian.Uint32(e[12:]),
					perStripe: uint32(1) << perStripeLog2,
					size:      pieces >> perStripeLog2,
					cellsLog2: cellsLog2,
					flags:     e[6],
				}
				b.wordPresent |= uint64(1) << i
			}
		}
		b.wordResolved |= missing
	}

	return mask & b.wordPresent
}

func (b *GroupFilterBatch) ensureNgramDescs(mask uint64) uint64 {
	missing := mask &^ b.ngResolved
	if missing != 0 {
		p := b.p
		stripes := b.g.stripes
		stripesLog2 := uint8(bits.TrailingZeros64(stripes))
		for m := missing; m != 0; m &= m - 1 {
			i := bits.TrailingZeros64(m)
			_, first, end := p.blockFilters(b.baseBlk + i)
			f, _ := p.columnNgramFilter(first, end, b.pathID, b.kind)
			if f >= 0 {
				e := p.filters[f*filterEntrySize:]
				cellsLog2 := e[5]
				pieces := binary.LittleEndian.Uint32(e[8:])
				perStripeLog2 := cellsLog2 - stripesLog2
				b.ngDescs[i] = blockFilterDesc{
					before:    binary.LittleEndian.Uint32(e[12:]),
					perStripe: uint32(1) << perStripeLog2,
					size:      pieces >> perStripeLog2,
					cellsLog2: cellsLog2,
					flags:     e[6],
				}
				b.ngPresent |= uint64(1) << i
			}
		}
		b.ngResolved |= missing
	}

	return mask & b.ngPresent
}

func (b *GroupFilterBatch) colSpan(ngram bool) (from, to uint64) {
	if !ngram {
		if !b.wordSpanKnown {
			key := uint64(b.pathID)<<9 | uint64(b.kind)<<1
			b.wordColFrom, b.wordColTo = b.p.columnSpan(b.g, key, b.pathID, b.kind, false)
			b.wordSpanKnown = true
		}

		return b.wordColFrom, b.wordColTo
	}
	if !b.ngSpanKnown {
		key := uint64(b.pathID)<<9 | uint64(b.kind)<<1 | 1
		b.ngColFrom, b.ngColTo = b.p.columnSpan(b.g, key, b.pathID, b.kind, true)
		b.ngSpanKnown = true
	}

	return b.ngColFrom, b.ngColTo
}

func sortHashesByStripe(buf *[16]stripeHash, hashes []uint64, stripes int) []stripeHash {
	var sh []stripeHash
	if len(hashes) <= len(buf) {
		sh = buf[:len(hashes)]
	} else {
		sh = make([]stripeHash, len(hashes))
	}
	for i, h := range hashes {
		sh[i] = stripeHash{
			stripe: uint32(tokenfilter.Block(h, stripes)),
			hash:   h,
		}
	}
	if len(sh) <= 16 {
		for i := 1; i < len(sh); i++ {
			v := sh[i]
			j := i - 1
			for j >= 0 && sh[j].stripe > v.stripe {
				sh[j+1] = sh[j]
				j--
			}
			sh[j+1] = v
		}
	} else {
		slices.SortFunc(sh, func(a, b stripeHash) int { return cmp.Compare(a.stripe, b.stripe) })
	}

	return sh
}

func (b *GroupFilterBatch) evalStripe(mask uint64, descs *[64]blockFilterDesc, stripe, h uint64, ngram bool) (uint64, error) {
	if b.p.blocks != nil {
		return b.evalStripeLocal(mask, descs, stripe, h)
	}

	return b.evalStripeRemote(mask, descs, stripe, h, ngram)
}

func (b *GroupFilterBatch) evalStripeLocal(mask uint64, descs *[64]blockFilterDesc, stripe, h uint64) (uint64, error) {
	p := b.p
	g := b.g
	blocks := p.blocks
	stripeOff := stripe * g.stripe
	var verifiedPg uint64 = math.MaxUint64
	var hit uint64

	for m := mask; m != 0; m &= m - 1 {
		i := bits.TrailingZeros64(m)
		d := &descs[i]
		cells := 1 << d.cellsLog2
		size := uint64(d.size)
		cell := uint64(tokenfilter.Block(h, cells))
		n := stripeOff + uint64(d.before) + (cell-stripe*uint64(d.perStripe))*size
		pg := n / pageBlocks
		at := n - pg*pageBlocks
		var may bool
		if at+size <= pageBlocks {
			if pg != verifiedPg {
				if g.sound[pg>>6].Load()>>(pg&63)&1 == 0 {
					if err := p.checkPages(g, n, size); err != nil {
						return 0, err
					}
				}
				verifiedPg = pg
			}
			from := g.off + pg*filterPage + (1+at)*tokenfilter.BlockBytes
			may = tokenfilter.CellMayContain(blocks[from:from+size*tokenfilter.BlockBytes], h, cells)
		} else {
			if err := p.checkPages(g, n, size); err != nil {
				return 0, err
			}
			verifiedPg = (n + size - 1) / pageBlocks
			may = p.splitCellMayContain(g, n, size, h, cells)
		}
		if may {
			hit |= uint64(1) << i
		}
	}

	return hit, nil
}

func (b *GroupFilterBatch) evalStripeRemote(mask uint64, descs *[64]blockFilterDesc, stripe, h uint64, ngram bool) (uint64, error) {
	p := b.p
	if p.source == nil {
		return 0, ErrCorrupt
	}
	g := b.g
	colFrom, colTo := b.colSpan(ngram)
	slot, err := b.fc.pinStripeSpan(b.groupIdx, g, stripe, colFrom, colTo)
	if err != nil {
		return 0, err
	}
	stripeOff := stripe * g.stripe
	var verifiedPg uint64 = math.MaxUint64
	var hit uint64

	for m := mask; m != 0; m &= m - 1 {
		i := bits.TrailingZeros64(m)
		d := &descs[i]
		cells := 1 << d.cellsLog2
		size := uint64(d.size)
		cell := uint64(tokenfilter.Block(h, cells))
		n := stripeOff + uint64(d.before) + (cell-stripe*uint64(d.perStripe))*size
		pg := n / pageBlocks
		at := n - pg*pageBlocks
		var may bool
		if at+size <= pageBlocks {
			if pg != verifiedPg {
				slot, err = b.fc.checkStripePages(slot, g, n, size)
				if err != nil {
					return 0, err
				}
				verifiedPg = pg
			}
			pin := &b.fc.pins[slot]
			from := g.off + pg*filterPage + (1+at)*tokenfilter.BlockBytes
			rel := from - pin.baseOff
			may = tokenfilter.CellMayContain(pin.view.Data[rel:rel+size*tokenfilter.BlockBytes], h, cells)
		} else {
			slot, err = b.fc.checkStripePages(slot, g, n, size)
			if err != nil {
				return 0, err
			}
			verifiedPg = (n + size - 1) / pageBlocks
			pin := &b.fc.pins[slot]
			may = splitCellMayContainFrom(pin.view.Data, pin.baseOff, g.off, n, size, h, cells)
		}
		if may {
			hit |= uint64(1) << i
		}
	}

	return hit, nil
}

func (b *GroupFilterBatch) evalAllMask(rem uint64, descs *[64]blockFilterDesc, hashes []uint64, ngram bool, adviseFirst bool) (uint64, error) {
	if rem == 0 || len(hashes) == 0 {
		return rem, nil
	}
	stripes := int(b.g.stripes)
	if len(hashes) == 1 {
		h := hashes[0]
		if adviseFirst && b.p.blocks != nil && b.p.readAhead != nil {
			b.p.aheadColumnFilter(b.groupIdx, b.pathID, b.kind, ngram, h)
		}
		stripe := uint64(tokenfilter.Block(h, stripes))

		return b.evalStripe(rem, descs, stripe, h, ngram)
	}
	var buf [16]stripeHash
	sh := sortHashesByStripe(&buf, hashes, stripes)
	if adviseFirst && b.p.blocks != nil && b.p.readAhead != nil {
		b.p.aheadColumnFilter(b.groupIdx, b.pathID, b.kind, ngram, sh[0].hash)
	}
	for i := range sh {
		var err error
		rem, err = b.evalStripe(rem, descs, uint64(sh[i].stripe), sh[i].hash, ngram)
		if err != nil || rem == 0 {
			return rem, err
		}
	}

	return rem, nil
}

func (b *GroupFilterBatch) evalAnyMask(need uint64, descs *[64]blockFilterDesc, hashes []uint64, ngram bool) (uint64, error) {
	if need == 0 || len(hashes) == 0 {
		return need, nil
	}
	stripes := int(b.g.stripes)
	if len(hashes) == 1 {
		h := hashes[0]
		stripe := uint64(tokenfilter.Block(h, stripes))

		return b.evalStripe(need, descs, stripe, h, ngram)
	}
	var buf [16]stripeHash
	sh := sortHashesByStripe(&buf, hashes, stripes)
	var hit uint64
	for i := range sh {
		matched, err := b.evalStripe(need, descs, uint64(sh[i].stripe), sh[i].hash, ngram)
		if err != nil {
			return 0, err
		}
		hit |= matched
		need &^= matched
		if need == 0 {
			break
		}
	}

	return hit, nil
}

// FilterAnyMask filters activeMask, returning the subset of bits whose blocks
// may contain at least one hash in hashes for (b.pathID, b.kind).
func (b *GroupFilterBatch) FilterAnyMask(activeMask uint64, hashes []uint64) (uint64, error) {
	if activeMask == 0 || len(hashes) == 0 || b.p == nil || b.g == nil || b.p.NoWords(b.pathID) {
		return activeMask, nil
	}
	rem := b.ensureWordDescs(activeMask)
	if rem == 0 {
		return 0, nil
	}
	if b.p.blocks != nil && b.p.readAhead != nil {
		b.p.aheadColumnHashes(b.groupIdx, b.pathID, b.kind, hashes)
	}

	return b.evalAnyMask(rem, &b.wordDescs, hashes, false)
}

// FilterProbeMask filters activeMask, returning the subset of bits whose blocks
// may satisfy fp for (b.pathID, b.kind).
func (b *GroupFilterBatch) FilterProbeMask(activeMask uint64, fp FilterProbe) (uint64, error) {
	if activeMask == 0 || fp.Empty() || b.p == nil || b.g == nil || b.p.NoWords(b.pathID) {
		return activeMask, nil
	}
	rem := b.ensureWordDescs(activeMask)
	if rem == 0 {
		return 0, nil
	}

	// Token hashes (ALL).
	if len(fp.Hashes) > 0 {
		var err error
		rem, err = b.evalAllMask(rem, &b.wordDescs, fp.Hashes, false, true)
		if err != nil || rem == 0 {
			return rem, err
		}
	}

	// 4-byte prefix hashes (ALL), applied only to blocks with filterPrefix4.
	if len(fp.Prefixes) > 0 {
		var pfxMask uint64
		for m := rem; m != 0; m &= m - 1 {
			i := bits.TrailingZeros64(m)
			if b.wordDescs[i].flags&filterPrefix4 != 0 {
				pfxMask |= uint64(1) << i
			}
		}
		if pfxMask != 0 {
			kept, err := b.evalAllMask(pfxMask, &b.wordDescs, fp.Prefixes, false, len(fp.Hashes) == 0)
			if err != nil {
				return 0, err
			}
			rem = (rem &^ pfxMask) | kept
			if rem == 0 {
				return 0, nil
			}
		}
	}

	// N-gram / char-overflow hashes (ALL).
	if b.p.hasNgrams && len(fp.Ngrams) > 0 {
		rem = b.ensureNgramDescs(rem)
		if rem == 0 {
			return 0, nil
		}
		var normalMask, charsMask uint64
		for m := rem; m != 0; m &= m - 1 {
			i := bits.TrailingZeros64(m)
			if b.ngDescs[i].flags&filterCharsOnly != 0 {
				charsMask |= uint64(1) << i
			} else {
				normalMask |= uint64(1) << i
			}
		}
		if normalMask != 0 {
			var err error
			normalMask, err = b.evalAllMask(normalMask, &b.ngDescs, fp.Ngrams, true, true)
			if err != nil {
				return 0, err
			}
		}
		if charsMask != 0 && len(fp.Chars) > 0 {
			var err error
			charsMask, err = b.evalAllMask(charsMask, &b.ngDescs, fp.Chars, true, true)
			if err != nil {
				return 0, err
			}
		}
		rem = normalMask | charsMask
	}

	return rem, nil
}
