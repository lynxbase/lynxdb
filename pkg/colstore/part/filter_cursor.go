package part

import (
	"context"
	"encoding/binary"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const filterCursorSlots = 4

type filterStripePin struct {
	valid     bool
	stripeIdx uint64
	baseOff   uint64
	endOff    uint64
	view      SectionView
}

// FilterCursor caches pinned filter stripes for one Part across blocks in the
// same filter group, turning 128-512 block filter lookups into one PinRange
// per (group, stripe) on remote PartSource parts. Local mmap parts take the
// direct p.blocks fast path with zero pins and zero allocations.
//
// A FilterCursor serves one goroutine at a time and must be closed with Close
// to release pinned ranges.
type FilterCursor struct {
	p        *Part
	ctx      context.Context
	groupIdx int
	nextSlot int
	pins     [filterCursorSlots]filterStripePin
}

// NewFilterCursor returns a FilterCursor bound to p and ctx.
func (p *Part) NewFilterCursor(ctx context.Context) *FilterCursor {
	if ctx == nil {
		ctx = context.Background()
	}

	return &FilterCursor{p: p, ctx: ctx, groupIdx: -1}
}

// Reset rebinds fc to p and ctx, releasing any pinned stripes if p changed.
func (fc *FilterCursor) Reset(p *Part, ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fc.p != p {
		fc.releasePins()
		fc.p = p
	}
	fc.ctx = ctx
}

// Close releases all pinned filter stripes held by fc.
func (fc *FilterCursor) Close() {
	fc.releasePins()
	fc.p = nil
	fc.ctx = nil
}

func (fc *FilterCursor) releasePins() {
	for i := range fc.pins {
		if fc.pins[i].valid {
			fc.pins[i].view.Release()
			fc.pins[i] = filterStripePin{}
		}
	}
	fc.groupIdx = -1
	fc.nextSlot = 0
}

func (fc *FilterCursor) context() context.Context {
	if fc.ctx != nil {
		return fc.ctx
	}

	return context.Background()
}

func stripeByteRange(g *filterGroup, stripe uint64) (from, to uint64) {
	firstPage := (stripe * g.stripe) / pageBlocks
	lastBlock := (stripe+1)*g.stripe - 1
	endPage := lastBlock/pageBlocks + 1
	from = g.off + firstPage*filterPage
	to = g.off + min(endPage*filterPage, g.size)

	return from, to
}

func columnStripeByteRange(g *filterGroup, stripe, colFrom, colTo uint64) (from, to uint64) {
	if colTo <= colFrom {
		return stripeByteRange(g, stripe)
	}
	at := stripe * g.stripe
	firstPage := (at + colFrom) / pageBlocks
	endPage := (at+colTo-1)/pageBlocks + 1
	from = g.off + firstPage*filterPage
	to = g.off + min(endPage*filterPage, g.size)

	return from, to
}

func (fc *FilterCursor) pinRange(gi int, g *filterGroup, stripe, from, to uint64) (int, error) {
	if fc.groupIdx != gi {
		fc.releasePins()
		fc.groupIdx = gi
	}
	for i := range fc.pins {
		if fc.pins[i].valid && fc.pins[i].baseOff <= from && fc.pins[i].endOff >= to {
			return i, nil
		}
	}
	view, err := fc.p.source.PinRange(fc.context(), int64(from), int64(to-from))
	if err != nil {
		return -1, err
	}
	if uint64(len(view.Data)) != to-from {
		view.Release()

		return -1, ErrCorrupt
	}
	slot := fc.nextSlot
	fc.nextSlot = (slot + 1) % filterCursorSlots
	if fc.pins[slot].valid {
		fc.pins[slot].view.Release()
	}
	fc.pins[slot] = filterStripePin{
		valid:     true,
		stripeIdx: stripe,
		baseOff:   from,
		endOff:    to,
		view:      view,
	}

	return slot, nil
}

func (fc *FilterCursor) pinStripeSpan(gi int, g *filterGroup, stripe, colFrom, colTo uint64) (int, error) {
	from, to := columnStripeByteRange(g, stripe, colFrom, colTo)

	return fc.pinRange(gi, g, stripe, from, to)
}

func (fc *FilterCursor) checkStripePages(slot int, g *filterGroup, n, size uint64) (int, error) {
	p := fc.p
	for attempt := range 2 {
		pin := &fc.pins[slot]
		corrupt := false
		for pg := n / pageBlocks; pg <= (n+size-1)/pageBlocks; pg++ {
			if g.sound[pg>>6].Load()>>(pg&63)&1 != 0 {
				continue
			}
			pgOff := g.off + pg*filterPage
			pgEnd := g.off + min((pg+1)*filterPage, g.size)
			if pgOff < pin.baseOff || pgEnd > pin.baseOff+uint64(len(pin.view.Data)) {
				return slot, ErrCorrupt
			}
			page := pin.view.Data[pgOff-pin.baseOff : pgEnd-pin.baseOff]
			if !verifyFilterPageCRC(page) {
				corrupt = true

				break
			}
			g.sound[pg>>6].Or(1 << (pg & 63))
		}
		if !corrupt {
			return slot, nil
		}
		if attempt == 0 {
			if inv, ok := p.source.(RangeInvalidator); ok {
				baseOff := pin.baseOff
				endOff := pin.endOff
				stripe := pin.stripeIdx
				pin.view.Release()
				fc.pins[slot] = filterStripePin{}
				inv.InvalidateRange(int64(baseOff), int64(endOff-baseOff))
				newSlot, err := fc.pinRange(fc.groupIdx, g, stripe, baseOff, endOff)
				if err != nil {
					return -1, err
				}
				slot = newSlot

				continue
			}
		}

		return slot, ErrCorrupt
	}

	return slot, ErrCorrupt
}

func (fc *FilterCursor) cellMayContain(slot int, g *filterGroup, n, size, h uint64, cells int) (bool, error) {
	slot, err := fc.checkStripePages(slot, g, n, size)
	if err != nil {
		return false, err
	}
	pin := &fc.pins[slot]
	pg := n / pageBlocks
	at := n - pg*pageBlocks
	if at+size <= pageBlocks {
		from := g.off + pg*filterPage + (1+at)*tokenfilter.BlockBytes
		rel := from - pin.baseOff

		return tokenfilter.CellMayContain(pin.view.Data[rel:rel+size*tokenfilter.BlockBytes], h, cells), nil
	}
	return splitCellMayContainFrom(pin.view.Data, pin.baseOff, g.off, n, size, h, cells), nil
}

func (fc *FilterCursor) holdsSpan(gi int, g *filterGroup, f int, hashes []uint64, colFrom, colTo uint64) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.holds(g, f, hashes)
	}
	e := p.filters[f*filterEntrySize:]
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	cells := p.filterCells(f)
	stripes := int(g.stripes)
	perStripe := uint64(cells) / g.stripes
	size := pieces / perStripe
	for _, h := range hashes {
		stripe := uint64(tokenfilter.Block(h, stripes))
		slot, err := fc.pinStripeSpan(gi, g, stripe, colFrom, colTo)
		if err != nil {
			return false, err
		}
		cell := uint64(tokenfilter.Block(h, cells))
		n := stripe*g.stripe + before + (cell-stripe*perStripe)*size
		may, err := fc.cellMayContain(slot, g, n, size, h, cells)
		if err != nil || !may {
			return false, err
		}
	}

	return true, nil
}

func (fc *FilterCursor) holds(gi int, g *filterGroup, f int, hashes []uint64) (bool, error) {
	return fc.holdsSpan(gi, g, f, hashes, 0, 0)
}

func (fc *FilterCursor) holdsAnySpan(gi int, g *filterGroup, f int, hashes []uint64, colFrom, colTo uint64) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.holdsAny(g, f, hashes)
	}
	e := p.filters[f*filterEntrySize:]
	pieces, before := uint64(binary.LittleEndian.Uint32(e[8:])), uint64(binary.LittleEndian.Uint32(e[12:]))
	cells := p.filterCells(f)
	stripes := int(g.stripes)
	perStripe := uint64(cells) / g.stripes
	size := pieces / perStripe
	for _, h := range hashes {
		stripe := uint64(tokenfilter.Block(h, stripes))
		slot, err := fc.pinStripeSpan(gi, g, stripe, colFrom, colTo)
		if err != nil {
			return false, err
		}
		cell := uint64(tokenfilter.Block(h, cells))
		n := stripe*g.stripe + before + (cell-stripe*perStripe)*size
		may, err := fc.cellMayContain(slot, g, n, size, h, cells)
		if err != nil || may {
			return may, err
		}
	}

	return false, nil
}

func (fc *FilterCursor) holdsAny(gi int, g *filterGroup, f int, hashes []uint64) (bool, error) {
	return fc.holdsAnySpan(gi, g, f, hashes, 0, 0)
}

func (fc *FilterCursor) holdsWithPrefixesSpan(gi int, g *filterGroup, f int, hashes, prefixes []uint64, colFrom, colTo uint64) (bool, error) {
	if len(hashes) > 0 {
		if may, err := fc.holdsSpan(gi, g, f, hashes, colFrom, colTo); !may || err != nil {
			return may, err
		}
	}
	if len(prefixes) > 0 && fc.p.filters[f*filterEntrySize+6]&filterPrefix4 != 0 {
		return fc.holdsSpan(gi, g, f, prefixes, colFrom, colTo)
	}

	return true, nil
}

func (fc *FilterCursor) holdsWithPrefixes(gi int, g *filterGroup, f int, hashes, prefixes []uint64) (bool, error) {
	return fc.holdsWithPrefixesSpan(gi, g, f, hashes, prefixes, 0, 0)
}

func (fc *FilterCursor) holdsNgramsSpan(gi int, g *filterGroup, f int, ngrams, chars []uint64, colFrom, colTo uint64) (bool, error) {
	if len(ngrams) == 0 {
		return true, nil
	}
	if fc.p.filters[f*filterEntrySize+6]&filterCharsOnly != 0 {
		if len(chars) == 0 {
			return true, nil
		}

		return fc.holdsSpan(gi, g, f, chars, colFrom, colTo)
	}

	return fc.holdsSpan(gi, g, f, ngrams, colFrom, colTo)
}

func (fc *FilterCursor) holdsNgrams(gi int, g *filterGroup, f int, ngrams, chars []uint64) (bool, error) {
	return fc.holdsNgramsSpan(gi, g, f, ngrams, chars, 0, 0)
}

// MayContainToken reports whether any string of block i may contain hash.
func (fc *FilterCursor) MayContainToken(i int, hash uint64) (bool, error) {
	hashes := [1]uint64{hash}

	return fc.MayContainTokens(i, hashes[:])
}

// MayContainTokens reports whether one column of block i may contain all hashes.
func (fc *FilterCursor) MayContainTokens(i int, hashes []uint64) (bool, error) {
	return fc.MayContainWithPrefixes(i, hashes, nil)
}

// MayContainWithPrefixes reports whether one column of block i may contain all
// hashes and prefixes.
func (fc *FilterCursor) MayContainWithPrefixes(i int, hashes, prefixes []uint64) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.MayContainWithPrefixes(i, hashes, prefixes)
	}
	if len(p.groups) == 0 || (len(hashes) == 0 && len(prefixes) == 0) {
		return true, nil
	}
	gi := p.groupOf(i)
	g, f, end := p.blockFilters(i)
	for ; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || (binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt) {
			continue
		}
		if may, err := fc.holdsWithPrefixes(gi, g, f, hashes, prefixes); may || err != nil {
			return may, err
		}
	}

	return false, nil
}

// MayContainProbe reports whether any column of block i may satisfy fp.
func (fc *FilterCursor) MayContainProbe(i int, fp FilterProbe) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.MayContainProbe(i, fp)
	}
	wantWords := len(fp.Hashes) > 0 || len(fp.Prefixes) > 0
	wantNgrams := p.hasNgrams && len(fp.Ngrams) > 0
	if len(p.groups) == 0 || (!wantWords && !wantNgrams) {
		return true, nil
	}
	if !wantNgrams {
		return fc.MayContainWithPrefixes(i, fp.Hashes, fp.Prefixes)
	}
	gi := p.groupOf(i)
	g, first, end := p.blockFilters(i)
	if !wantWords {
		for f := first; f < end; f++ {
			if p.filters[f*filterEntrySize+6]&filterNgram == 0 {
				continue
			}
			if may, err := fc.holdsNgrams(gi, g, f, fp.Ngrams, fp.Chars); may || err != nil {
				return may, err
			}
		}

		return false, nil
	}
	for f := first; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || (binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt) {
			continue
		}
		may, err := fc.holdsWithPrefixes(gi, g, f, fp.Hashes, fp.Prefixes)
		if err != nil {
			return false, err
		}
		if !may {
			continue
		}
		path, kind := binary.LittleEndian.Uint32(e), vec.Kind(e[4])
		if fn, _ := p.columnNgramFilter(first, end, path, kind); fn >= 0 {
			may, err = fc.holdsNgrams(gi, g, fn, fp.Ngrams, fp.Chars)
			if err != nil {
				return false, err
			}
			if may {
				return true, nil
			}
		}
	}

	return false, nil
}

// MayContainAnyToken reports whether any column of block i may contain at
// least one hash in hashes.
func (fc *FilterCursor) MayContainAnyToken(i int, hashes []uint64) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.MayContainAnyToken(i, hashes)
	}
	if len(hashes) == 0 || len(p.groups) == 0 {
		return true, nil
	}
	gi := p.groupOf(i)
	g, f, end := p.blockFilters(i)
	for ; f < end; f++ {
		e := p.filters[f*filterEntrySize:]
		if e[6]&filterNgram != 0 || (binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt) {
			continue
		}
		if may, err := fc.holdsAny(gi, g, f, hashes); may || err != nil {
			return may, err
		}
	}

	return false, nil
}

// MayContainTokenIn reports whether (pathID, kind) of block i may contain hash.
func (fc *FilterCursor) MayContainTokenIn(i int, pathID uint32, kind vec.Kind, hash uint64) (bool, error) {
	hashes := [1]uint64{hash}

	return fc.MayContainTokensIn(i, pathID, kind, hashes[:])
}

// MayContainTokensIn reports whether (pathID, kind) of block i may contain all hashes.
func (fc *FilterCursor) MayContainTokensIn(i int, pathID uint32, kind vec.Kind, hashes []uint64) (bool, error) {
	return fc.MayContainIn(i, pathID, kind, hashes, nil)
}

// MayContainIn reports whether (pathID, kind) of block i may contain all hashes and prefixes.
func (fc *FilterCursor) MayContainIn(i int, pathID uint32, kind vec.Kind, hashes, prefixes []uint64) (bool, error) {
	return fc.MayContainProbeIn(i, pathID, kind, FilterProbe{Hashes: hashes, Prefixes: prefixes})
}

// MayContainProbeIn reports whether (pathID, kind) of block i may satisfy fp.
func (fc *FilterCursor) MayContainProbeIn(i int, pathID uint32, kind vec.Kind, fp FilterProbe) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.MayContainProbeIn(i, pathID, kind, fp)
	}
	if len(p.groups) == 0 || p.NoWords(pathID) {
		return true, nil
	}
	gi := p.groupOf(i)
	g, first, end := p.blockFilters(i)
	f, _ := p.columnFilter(first, end, pathID, kind)
	if f < 0 {
		return false, nil
	}
	wantWords := len(fp.Hashes) > 0 || (len(fp.Prefixes) > 0 && p.filters[f*filterEntrySize+6]&filterPrefix4 != 0)
	if wantWords {
		key := uint64(pathID)<<9 | uint64(kind)<<1
		colFrom, colTo := p.columnSpan(g, key, pathID, kind, false)
		may, err := fc.holdsWithPrefixesSpan(gi, g, f, fp.Hashes, fp.Prefixes, colFrom, colTo)
		if !may || err != nil {
			return may, err
		}
	}
	if p.hasNgrams && len(fp.Ngrams) > 0 {
		fn, _ := p.columnNgramFilter(first, end, pathID, kind)
		if fn < 0 {
			return false, nil
		}
		key := uint64(pathID)<<9 | uint64(kind)<<1 | 1
		colFrom, colTo := p.columnSpan(g, key, pathID, kind, true)

		return fc.holdsNgramsSpan(gi, g, fn, fp.Ngrams, fp.Chars, colFrom, colTo)
	}

	return true, nil
}

// MayContainProbesIn probes each entry in probes against (pathID, kind) of
// block i in a single filter-entry lookup, writing per-probe results into out
// (len(out) == len(probes)).
func (fc *FilterCursor) MayContainProbesIn(i int, pathID uint32, kind vec.Kind, probes []FilterProbe, out []bool) error {
	if len(probes) == 0 {
		return nil
	}
	p := fc.p
	if p.blocks != nil {
		return p.MayContainProbesIn(i, pathID, kind, probes, out)
	}
	if len(p.groups) == 0 || p.NoWords(pathID) {
		for k := range probes {
			out[k] = true
		}

		return nil
	}
	gi := p.groupOf(i)
	g, first, end := p.blockFilters(i)
	f, _ := p.columnFilter(first, end, pathID, kind)
	if f < 0 {
		clear(out[:len(probes)])

		return nil
	}
	hasPrefix4 := p.filters[f*filterEntrySize+6]&filterPrefix4 != 0
	var wordFrom, wordTo uint64
	wordSpanOK := false
	fn := -2
	var ngFrom, ngTo uint64
	for k := range probes {
		fp := &probes[k]
		may := true
		wantWords := len(fp.Hashes) > 0 || (len(fp.Prefixes) > 0 && hasPrefix4)
		if wantWords {
			if !wordSpanOK {
				key := uint64(pathID)<<9 | uint64(kind)<<1
				wordFrom, wordTo = p.columnSpan(g, key, pathID, kind, false)
				wordSpanOK = true
			}
			var err error
			may, err = fc.holdsWithPrefixesSpan(gi, g, f, fp.Hashes, fp.Prefixes, wordFrom, wordTo)
			if err != nil {
				return err
			}
		}
		if may && p.hasNgrams && len(fp.Ngrams) > 0 {
			if fn == -2 {
				fn, _ = p.columnNgramFilter(first, end, pathID, kind)
				if fn >= 0 {
					key := uint64(pathID)<<9 | uint64(kind)<<1 | 1
					ngFrom, ngTo = p.columnSpan(g, key, pathID, kind, true)
				}
			}
			if fn < 0 {
				may = false
			} else {
				var err error
				may, err = fc.holdsNgramsSpan(gi, g, fn, fp.Ngrams, fp.Chars, ngFrom, ngTo)
				if err != nil {
					return err
				}
			}
		}
		out[k] = may
	}

	return nil
}

// MayContainAnyTokenIn reports whether (pathID, kind) of block i may contain
// at least one hash in hashes.
func (fc *FilterCursor) MayContainAnyTokenIn(i int, pathID uint32, kind vec.Kind, hashes []uint64) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.MayContainAnyTokenIn(i, pathID, kind, hashes)
	}
	if len(hashes) == 0 || len(p.groups) == 0 || p.NoWords(pathID) {
		return true, nil
	}
	gi := p.groupOf(i)
	g, first, end := p.blockFilters(i)
	f, _ := p.columnFilter(first, end, pathID, kind)
	if f < 0 {
		return false, nil
	}
	key := uint64(pathID)<<9 | uint64(kind)<<1
	colFrom, colTo := p.columnSpan(g, key, pathID, kind, false)

	return fc.holdsAnySpan(gi, g, f, hashes, colFrom, colTo)
}

// MayContainNumber reports whether any non-NoWords numeric column of block i
// may hold +-n.
func (fc *FilterCursor) MayContainNumber(i int, n int64) (bool, error) {
	p := fc.p
	if p.blocks != nil {
		return p.MayContainNumber(i, n)
	}
	if len(p.groups) == 0 {
		return true, nil
	}
	u := absInt64(n)
	if u > maxSearchNumber {
		return false, nil
	}
	nf := uint64(float64(u))
	if mayContainNumRangeAbs(p.blockNumRanges(i), u, nf) {
		return true, nil
	}
	gi := p.groupOf(i)
	g, first, end := p.blockFilters(i)
	f := p.numberFilter(first, end)
	if f < 0 {
		return false, nil
	}
	var hashes [2]uint64
	hashes[0] = tokenfilter.NumberHash(u)
	k := 1
	if nf != u {
		hashes[1] = tokenfilter.NumberHash(nf)
		k = 2
	}
	key := uint64(noPath)<<9 | uint64(vec.KindInt)<<1
	colFrom, colTo := p.columnSpan(g, key, noPath, vec.KindInt, false)

	return fc.holdsAnySpan(gi, g, f, hashes[:k], colFrom, colTo)
}
