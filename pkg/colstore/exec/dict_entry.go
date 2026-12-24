package exec

import (
	"bytes"
	"cmp"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// dictEntryTarget reports whether every open predicate of p in the open block
// targets a single block-local encDict string column, returning its plan path,
// column ref, and open leaf count.
func (w *worker) dictEntryTarget(p *pred) (path int, ref *part.ColumnRef, leaves int, ok bool) {
	if w.shared != nil || w.ext != nil || w.b == nil || w.blockHasRest || w.x.scanText || p == nil {
		return -1, nil, 0, false
	}
	path = -1
	if !w.dictEntryPath(p, &path, &leaves) || path < 0 || leaves == 0 {
		return -1, nil, 0, false
	}
	ref = w.ref(path, vec.KindString)
	if ref == nil || !ref.Dict() {
		return -1, nil, 0, false
	}

	return path, ref, leaves, true
}

func (w *worker) dictEntryPath(p *pred, path, leaves *int) bool {
	if v := w.decide(p); v != some {
		return true
	}
	switch p.kind {
	case predAnd, predOr, predAtLeast:
		for _, a := range p.args {
			if !w.dictEntryPath(a, path, leaves) {
				return false
			}
		}

		return true
	case predNot:
		if p.within {
			if *path >= 0 && *path != p.path {
				return false
			}
			*path = p.path
		}

		return w.dictEntryPath(p.args[0], path, leaves)
	case predStrEq:
		if *path >= 0 && *path != p.path {
			return false
		}
		*path = p.path
		*leaves++

		return true
	case predStr:
		if p.lowerFallback != nil {
			if !p.lowerASCIISafe {
				return false
			}
			if p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil {
				return false
			}
		}
		if *path >= 0 && *path != p.path {
			return false
		}
		*path = p.path
		*leaves++

		return true
	default:
		return false
	}
}

// dictEntryCtx holds per-block dictionary state while evaluating a boolean
// predicate tree in dictionary entry space (0 .. n-1) before expanding codes.
type dictEntryCtx struct {
	w          *worker
	path       int
	ref        *part.ColumnRef
	x          *part.WordIndex
	n          int
	words      int
	entriesCol *vec.Column
	counts     []uint32
	countOnly  bool
}

func (c *dictEntryCtx) init(w *worker, path int, ref *part.ColumnRef, countOnly bool) error {
	c.w, c.path, c.ref, c.countOnly = w, path, ref, countOnly
	slot := path*kindSlots + int(vec.KindString) - 1
	if w.state[slot] == slotDecoded && w.cols[slot].Layout == vec.Dict {
		c.entriesCol = &w.cols[slot]
		c.n = c.entriesCol.DictLen()
		c.words = vec.BitmapWords(c.n)
	}
	x, err := w.b.Words(ref)
	if err != nil {
		return err
	}
	if x != nil && x.Entries() {
		c.x = x
		if c.n == 0 {
			c.n = x.Universe()
			c.words = vec.BitmapWords(c.n)
		} else if c.n != x.Universe() {
			return part.ErrCorrupt
		}

		return nil
	}
	if c.entriesCol != nil {
		return nil
	}
	if countOnly && ref.Counted() {
		counts, err := w.b.DecodeCounts(ref, &w.candText, w.dictCounts[:0])
		if err != nil {
			return err
		}
		w.dictCounts = counts
		w.decoded = true
		c.counts = counts
		c.entriesCol = &w.candText
		c.n = len(counts)
		c.words = vec.BitmapWords(c.n)

		return nil
	}
	ok, err := w.b.DecodeEntries(ref, &w.candText)
	if err != nil || !ok {
		return cmp.Or(err, part.ErrCorrupt)
	}
	w.decoded = true
	c.entriesCol = &w.candText
	c.n = w.candText.Rows
	c.words = vec.BitmapWords(c.n)

	return nil
}

func (c *dictEntryCtx) ensureEntries() (*vec.Column, error) {
	if c.entriesCol != nil {
		return c.entriesCol, nil
	}
	w := c.w
	if c.countOnly && c.ref.Counted() {
		counts, err := w.b.DecodeCounts(c.ref, &w.candText, w.dictCounts[:0])
		if err != nil {
			return nil, err
		}
		w.dictCounts = counts
		w.decoded = true
		if len(counts) != c.n {
			return nil, part.ErrCorrupt
		}
		c.counts = counts
		c.entriesCol = &w.candText

		return c.entriesCol, nil
	}
	ok, err := w.b.DecodeEntries(c.ref, &w.candText)
	if err != nil || !ok {
		return nil, cmp.Or(err, part.ErrCorrupt)
	}
	w.decoded = true
	if w.candText.Rows != c.n {
		return nil, part.ErrCorrupt
	}
	c.entriesCol = &w.candText

	return c.entriesCol, nil
}

func (w *worker) entryBitBuf(edepth, words int) vec.Bitmap {
	if edepth >= len(w.entryStack) {
		w.entryStack = fit(w.entryStack, edepth+1)
	}
	b := sized(w.entryStack[edepth], words)
	w.entryStack[edepth] = b

	return b
}

func (w *worker) entryCountBuf(edepth, n int) []uint8 {
	if edepth >= len(w.entryCounts) {
		w.entryCounts = fit(w.entryCounts, edepth+1)
	}
	b := sized(w.entryCounts[edepth], n)
	w.entryCounts[edepth] = b

	return b
}

func setAllEntries(dst vec.Bitmap, n int) {
	dst.SetAll(n)
}

func invertEntries(dst vec.Bitmap, n int) {
	for i := range dst {
		dst[i] = ^dst[i]
	}
	if rem := uint(n & 63); rem != 0 && len(dst) > 0 {
		dst[len(dst)-1] &= (uint64(1) << rem) - 1
	}
}

func entryBitmapEmpty(b vec.Bitmap) bool {
	for _, w := range b {
		if w != 0 {
			return false
		}
	}

	return true
}

// dictEntryCount evaluates p in dictionary entry space for a single-group
// count-only query, avoiding DecodeCodes when zero or all entries survive or
// when the column carries per-entry counts, and using fused CountLookup8/16
// without materializing a row mask otherwise.
func (w *worker) dictEntryCount(p *pred) (int, bool, error) {
	if w.shared != nil || p == nil || w.x.scanText || w.blockHasRest {
		return 0, false, nil
	}
	if w.decide(p) != some {
		return 0, false, nil
	}
	path, ref, leaves, ok := w.dictEntryTarget(p)
	if !ok {
		return 0, false, nil
	}
	if leaves < 2 && p.kind != predNot && !ref.Counted() {
		// Single non-counted, non-negated leaf: listed words already settled in
		// directoryCount, while unlisted single OpMatch still benefits from
		// DecodeEntries + CountLookup without writing a 16 KiB row mask.
		if p.kind != predStr || p.op != OpMatch {
			return 0, false, nil
		}
	}
	var ctx dictEntryCtx
	if err := ctx.init(w, path, ref, true); err != nil {
		return 0, true, err
	}
	if ctx.n == 0 {
		return 0, true, nil
	}

	// Fast path for top-level predAtLeast: accumulate counts directly into a
	// byte slice without intermediate bitmap packing and unpacking.
	if p.kind == predAtLeast {
		need, open := w.settled(p)
		if need > 1 && need < open {
			counts, nullCount, err := ctx.evalAtLeastCounts(p, need, open, 0)
			if err != nil {
				return 0, true, err
			}
			nullTrue := nullCount >= need
			n, err := ctx.countFromEntryCounts(counts, uint8(need), nullTrue)

			return n, true, err
		}
	}

	dst := w.entryBitBuf(0, ctx.words)
	nullTrue, err := ctx.evalNode(p, dst, 0)
	if err != nil {
		return 0, true, err
	}
	n, err := ctx.countFromBitmap(dst, nullTrue)

	return n, true, err
}

func (c *dictEntryCtx) countFromEntryCounts(counts []uint8, need uint8, nullTrue bool) (int, error) {
	w := c.w
	matched := 0
	if c.ref.Counted() {
		if c.counts == nil {
			dc, err := w.b.DecodeCounts(c.ref, &w.candText, w.dictCounts[:0])
			if err != nil {
				return 0, err
			}
			w.dictCounts = dc
			w.decoded = true
			if len(dc) != c.n {
				return 0, part.ErrCorrupt
			}
			c.counts = dc
		}
		sum := 0
		dc := c.counts
		for e, cnt := range counts[:c.n] {
			if cnt >= need {
				sum += int(dc[e])
			}
		}
		if nullTrue {
			sum += w.rows - c.ref.Count
		}

		return sum, nil
	}
	w.table = sized(w.table, max(c.n, 256))
	table := w.table
	clear(table[c.n:])
	for e, cnt := range counts[:c.n] {
		if cnt >= need {
			table[e] = 1
			matched++
		} else {
			table[e] = 0
		}
	}

	return c.countFromTable(table, matched, nullTrue)
}

func (c *dictEntryCtx) countFromBitmap(bm vec.Bitmap, nullTrue bool) (int, error) {
	w := c.w
	matched := bm.Count()
	if matched == 0 {
		if nullTrue {
			return w.rows - c.ref.Count, nil
		}

		return 0, nil
	}
	if matched == c.n {
		if nullTrue {
			return w.rows, nil
		}

		return c.ref.Count, nil
	}
	if c.ref.Counted() {
		if c.counts == nil {
			dc, err := w.b.DecodeCounts(c.ref, &w.candText, w.dictCounts[:0])
			if err != nil {
				return 0, err
			}
			w.dictCounts = dc
			w.decoded = true
			if len(dc) != c.n {
				return 0, part.ErrCorrupt
			}
			c.counts = dc
		}
		sum := 0
		dc := c.counts
		for wi, word := range bm {
			base := wi << 6
			for word != 0 {
				sum += int(dc[base+bits.TrailingZeros64(word)])
				word &= word - 1
			}
		}
		if nullTrue {
			sum += w.rows - c.ref.Count
		}

		return sum, nil
	}
	w.table = sized(w.table, max(c.n, 256))
	table := w.table
	clear(table)
	for wi, word := range bm {
		base := wi << 6
		for word != 0 {
			table[base+bits.TrailingZeros64(word)] = 1
			word &= word - 1
		}
	}

	return c.countFromTable(table, matched, nullTrue)
}

func (c *dictEntryCtx) countFromTable(table []uint8, matched int, nullTrue bool) (int, error) {
	w := c.w
	if matched == 0 {
		if nullTrue {
			return w.rows - c.ref.Count, nil
		}

		return 0, nil
	}
	if matched == c.n {
		if nullTrue {
			return w.rows, nil
		}

		return c.ref.Count, nil
	}
	// If the column or its codes are already decoded, count directly over
	// Codes8/Codes16; otherwise stream-count packed codes without materializing
	// a 16 KiB-32 KiB codes buffer or reading column presence.
	slot := c.path*kindSlots + int(vec.KindString) - 1
	var col *vec.Column
	switch {
	case w.state[slot] == slotDecoded && w.cols[slot].Layout == vec.Dict:
		col = &w.cols[slot]
	case w.entryColsOK[c.path]:
		col = &w.entryCols[c.path]
	}
	if col == nil {
		validMatched, err := w.b.CountDictCodes(c.ref, table[:c.n])
		if err != nil {
			return 0, err
		}
		w.decoded = true
		if nullTrue {
			return validMatched + (w.rows - c.ref.Count), nil
		}

		return validMatched, nil
	}
	w.decoded = true
	var raw int
	if len(col.Codes8) != 0 {
		tbl := table
		if c.n <= 64 {
			tbl = table[:c.n]
		}
		raw = vec.CountLookup8(col.Codes8, tbl)
	} else {
		raw = vec.CountLookup16(col.Codes16, table)
	}
	// Rows without a value are decoded as code 0.
	if col.Valid != nil {
		invalid := w.rows - c.ref.Count
		if !nullTrue {
			if table[0] != 0 {
				raw -= invalid
			}
		} else if table[0] == 0 {
			raw += invalid
		}
	}

	return raw, nil
}

// evalDictEntry evaluates p in dictionary entry space and writes the resulting
// row selection into depth. It reports ok == false when p does not target a
// single block-local encDict string column.
func (w *worker) evalDictEntry(p *pred, depth int) (verdict, bool, error) {
	path, ref, leaves, ok := w.dictEntryTarget(p)
	if !ok || (leaves < 2 && p.kind != predNot) {
		return none, false, nil
	}
	var ctx dictEntryCtx
	if err := ctx.init(w, path, ref, false); err != nil {
		return none, true, err
	}
	if ctx.n == 0 {
		return none, true, nil
	}

	if p.kind == predAtLeast {
		need, open := w.settled(p)
		if need > 1 && need < open {
			counts, nullCount, err := ctx.evalAtLeastCounts(p, need, open, 0)
			if err != nil {
				return none, true, err
			}
			v, err := ctx.expandFromEntryCounts(counts, uint8(need), nullCount >= need, depth)

			return v, true, err
		}
	}

	dst := w.entryBitBuf(0, ctx.words)
	nullTrue, err := ctx.evalNode(p, dst, 0)
	if err != nil {
		return none, true, err
	}
	v, err := ctx.expandFromBitmap(dst, nullTrue, depth)

	return v, true, err
}

func (c *dictEntryCtx) expandFromEntryCounts(counts []uint8, need uint8, nullTrue bool, depth int) (verdict, error) {
	w := c.w
	matched := 0
	for _, cnt := range counts[:c.n] {
		if cnt >= need {
			matched++
		}
	}
	if matched == 0 || matched == c.n {
		return c.expandExtreme(matched, nullTrue, depth)
	}
	col, err := w.entryCodes(c.path)
	if err != nil {
		return none, err
	}
	w.decoded = true
	w.table = sized(w.table, max(c.n, 256))
	table := w.table
	clear(table[c.n:])
	invert := nullTrue && col.Valid != nil
	if !invert {
		for e, cnt := range counts[:c.n] {
			if cnt >= need {
				table[e] = 0xFF
			} else {
				table[e] = 0
			}
		}
	} else {
		for e, cnt := range counts[:c.n] {
			if cnt >= need {
				table[e] = 0
			} else {
				table[e] = 0xFF
			}
		}
	}

	return c.lookupToMask(col, table, invert, depth), nil
}

func (c *dictEntryCtx) expandFromBitmap(bm vec.Bitmap, nullTrue bool, depth int) (verdict, error) {
	w := c.w
	matched := bm.Count()
	if matched == 0 || matched == c.n {
		return c.expandExtreme(matched, nullTrue, depth)
	}
	col, err := w.entryCodes(c.path)
	if err != nil {
		return none, err
	}
	w.decoded = true
	w.table = sized(w.table, max(c.n, 256))
	table := w.table
	invert := nullTrue && col.Valid != nil
	if !invert {
		clear(table)
		for wi, word := range bm {
			base := wi << 6
			for word != 0 {
				table[base+bits.TrailingZeros64(word)] = 0xFF
				word &= word - 1
			}
		}
	} else {
		for i := range c.n {
			table[i] = 0xFF
		}
		clear(table[c.n:])
		for wi, word := range bm {
			base := wi << 6
			for word != 0 {
				table[base+bits.TrailingZeros64(word)] = 0
				word &= word - 1
			}
		}
	}

	return c.lookupToMask(col, table, invert, depth), nil
}

func (c *dictEntryCtx) expandExtreme(matched int, nullTrue bool, depth int) (verdict, error) {
	w := c.w
	if matched == 0 {
		if !nullTrue || c.ref.Count == w.rows {
			return none, nil
		}
		valid, err := w.presence(c.path, vec.KindString)
		if err != nil || valid == nil {
			return none, err
		}
		m := w.mask(depth)
		vec.MaskFromBitmap(m, valid)
		vec.MaskNot(m, m)

		return some, nil
	}
	if nullTrue || c.ref.Count == w.rows {
		return all, nil
	}
	valid, err := w.presence(c.path, vec.KindString)
	if err != nil {
		return none, err
	}
	if valid == nil {
		return all, nil
	}
	vec.MaskFromBitmap(w.mask(depth), valid)

	return some, nil
}

func (c *dictEntryCtx) lookupToMask(col *vec.Column, table []uint8, invert bool, depth int) verdict {
	m := c.w.mask(depth)
	if len(col.Codes8) != 0 {
		tbl := table
		if c.n <= 64 {
			tbl = table[:c.n]
		}
		vec.MaskLookup8(m, col.Codes8, tbl)
	} else {
		vec.MaskLookup16(m, col.Codes16, table)
	}
	// Rows without a value are decoded as code 0.
	if col.Valid != nil && table[0] != 0 {
		vec.MaskAndBitmap(m, col.Valid)
	}
	if invert {
		vec.MaskNot(m, m)
	}

	return some
}

func (c *dictEntryCtx) evalNode(p *pred, dst vec.Bitmap, edepth int) (nullTrue bool, err error) {
	w := c.w
	switch w.decide(p) {
	case none:
		clear(dst)

		return false, nil
	case all:
		setAllEntries(dst, c.n)

		return true, nil
	}
	switch p.kind {
	case predNot:
		childNull, err := c.evalNode(p.args[0], dst, edepth)
		if err != nil {
			return false, err
		}
		invertEntries(dst, c.n)
		if p.within {
			return false, nil
		}

		return !childNull, nil
	case predAtLeast:
		return c.evalAtLeast(p, dst, edepth)
	case predAnd:
		return c.evalAnd(p, dst, edepth)
	case predOr:
		return c.evalOr(p, dst, edepth)
	case predStrEq, predStr:
		clear(dst)
		err := c.orLeaf(p, dst)

		return false, err
	default:
		return false, part.ErrCorrupt
	}
}

func (c *dictEntryCtx) evalAtLeast(p *pred, dst vec.Bitmap, edepth int) (bool, error) {
	need, open := c.w.settled(p)
	switch {
	case need <= 0:
		setAllEntries(dst, c.n)

		return true, nil
	case open < need:
		clear(dst)

		return false, nil
	case need == 1:
		return c.evalOr(p, dst, edepth)
	case need == open:
		return c.evalAnd(p, dst, edepth)
	}
	counts, nullCount, err := c.evalAtLeastCounts(p, need, open, edepth)
	if err != nil {
		return false, err
	}
	clear(dst)
	needB := uint8(need)
	for e, cnt := range counts[:c.n] {
		if cnt >= needB {
			dst[e>>6] |= 1 << (uint(e) & 63)
		}
	}

	return nullCount >= need, nil
}

func (c *dictEntryCtx) evalAtLeastCounts(p *pred, need, open, edepth int) ([]uint8, int, error) {
	w := c.w
	counts := w.entryCountBuf(edepth, c.n)
	clear(counts)
	nullCount := 0
	var listedBuf, unlistedBuf, otherBuf [16]*pred
	listed := listedBuf[:0]
	unlisted := unlistedBuf[:0]
	other := otherBuf[:0]
	for _, a := range p.args {
		if w.decide(a) != some {
			continue
		}
		if a.kind == predStr {
			if ok, err := w.isListed(a); err != nil {
				return nil, 0, err
			} else if ok {
				listed = append(listed, a)

				continue
			}
			if a.op == OpMatch {
				unlisted = append(unlisted, a)

				continue
			}
		}
		other = append(other, a)
	}
	rem := open
	for _, a := range listed {
		if err := w.x.check(); err != nil {
			return nil, 0, err
		}
		if err := c.addListedCounts(a, counts); err != nil {
			return nil, 0, err
		}
		rem--
	}
	// If no entries can possibly change outcome in remaining unlisted/other
	// leaves, stop before reading or scanning entry text.
	if len(unlisted) > 0 || len(other) > 0 {
		for _, a := range unlisted {
			if err := w.x.check(); err != nil {
				return nil, 0, err
			}
			minNeed := need - rem
			undecided := 0
			for _, cnt := range counts[:c.n] {
				if int(cnt) < need && int(cnt) >= minNeed {
					undecided++
				}
			}
			if undecided == 0 {
				rem--

				continue
			}
			if err := c.addUnlistedMatchCounts(a, counts, need, minNeed, undecided); err != nil {
				return nil, 0, err
			}
			rem--
		}
		for _, a := range other {
			if err := w.x.check(); err != nil {
				return nil, 0, err
			}
			child := w.entryBitBuf(edepth+1, c.words)
			childNull, err := c.evalNode(a, child, edepth+1)
			if err != nil {
				return nil, 0, err
			}
			if childNull {
				nullCount++
			}
			for wi, word := range child {
				base := wi << 6
				for word != 0 {
					counts[base+bits.TrailingZeros64(word)]++
					word &= word - 1
				}
			}
			rem--
		}
	}

	return counts, nullCount, nil
}

func (c *dictEntryCtx) addListedCounts(p *pred, counts []uint8) error {
	w := c.w
	switch {
	case p.prefixed:
		x, _, lo, hi, ok, err := w.listedPrefix(p)
		if !ok || err != nil {
			return err
		}
		if lo == hi {
			return nil
		}
		w.wordsByList++
		w.decoded = true
		if w.idx, err = x.AppendRange(lo, hi, w.idx[:0]); err != nil {
			return err
		}
	case p.wordPat:
		x, _, ids, ok, err := w.listedWordPat(p)
		if !ok || err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		w.wordsByList++
		w.decoded = true
		if w.idx, err = x.AppendWords(ids, w.idx[:0]); err != nil {
			return err
		}
	default:
		x, id, ok, err := w.listedWord(p)
		if !ok || err != nil {
			return err
		}
		w.wordsByList++
		if id < 0 {
			return nil
		}
		w.decoded = true
		if w.idx, err = x.AppendList(id, w.idx[:0]); err != nil {
			return err
		}
	}
	for _, e := range w.idx {
		counts[e]++
	}

	return nil
}

func (c *dictEntryCtx) addUnlistedMatchCounts(p *pred, counts []uint8, need, minNeed, undecided int) error {
	w := c.w
	if p.exact && c.ref.SingleTokenLower() {
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		if code, ok := col.DictFind(p.word); ok {
			counts[code]++
		}

		return nil
	}
	// If entries are not yet decoded and the column is paged with few
	// undecided entries, read only the pages holding those entries.
	if c.entriesCol == nil && c.ref.Paged() && undecided*4 <= c.n {
		cands := w.cands[:0]
		for e, cnt := range counts[:c.n] {
			if int(cnt) < need && int(cnt) >= minNeed {
				cands = append(cands, uint32(e))
			}
		}
		w.cands = cands
		read, pages, err := w.b.TextOf(c.ref, cands, &w.candText)
		if err != nil {
			return err
		}
		w.decoded = true
		w.wordsByText++
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		m := p.pat.Matcher()
		defer m.Close()
		for k, e := range cands {
			if m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				counts[e]++
			}
		}

		return nil
	}
	if c.entriesCol == nil && c.ref.HasPageFilter() && len(p.tokens) > 0 {
		var hashBuf [8]uint64
		hashes, absent, err := w.unlistedTokenHashes(p, c.ref, hashBuf[:0])
		if err != nil {
			return err
		}
		if absent {
			w.wordsByList++

			return nil
		}
		if len(hashes) > 0 {
			w.idx2 = w.idx2[:0]
			read, pages, _, err := w.b.ScanFilteredPages(c.ref, hashes, func(firstVal int, offsets []uint32, data []byte) {
				w.idx = p.pat.AppendMatches(w.idx[:0], offsets, data)
				for _, local := range w.idx {
					w.idx2 = append(w.idx2, uint32(firstVal)+local)
				}
			})
			if err != nil {
				return err
			}
			w.wordsByText++
			w.pagesRead += int64(read)
			w.pagesSkipped += int64(pages - read)
			if read > 0 {
				w.decoded = true
			}
			for _, e := range w.idx2 {
				counts[e]++
			}

			return nil
		}
	}
	col, err := c.ensureEntries()
	if err != nil {
		return err
	}
	w.wordsByText++
	if undecided*2 <= c.n {
		m := p.pat.Matcher()
		defer m.Close()
		for e, cnt := range counts[:c.n] {
			if int(cnt) < need && int(cnt) >= minNeed && m.Match(col.DictValue(e)) {
				counts[e]++
			}
		}

		return nil
	}
	w.idx = p.pat.AppendMatches(w.idx[:0], col.Offsets[:c.n+1], col.Data)
	for _, e := range w.idx {
		counts[e]++
	}

	return nil
}

func (c *dictEntryCtx) evalAnd(p *pred, dst vec.Bitmap, edepth int) (bool, error) {
	w := c.w
	type listedItem struct {
		p      *pred
		neg    bool
		within bool
		cost   int
	}
	var listedBuf [16]listedItem
	listed := listedBuf[:0]
	var posRestBuf, negRestBuf, compBuf [16]*pred
	posRest := posRestBuf[:0]
	negRest := negRestBuf[:0]
	comp := compBuf[:0]

	for _, raw := range p.args {
		a := w.unwrapSingleOpenOr(raw)
		if w.decide(a) != some {
			continue
		}
		switch a.kind {
		case predStr:
			ok, err := w.isListed(a)
			if err != nil {
				return false, err
			}
			if ok {
				listed = append(listed, listedItem{p: a, cost: w.listedEstRows(a)})

				continue
			}
			posRest = append(posRest, a)
		case predStrEq:
			posRest = append(posRest, a)
		case predNot:
			inner := w.unwrapSingleOpenOr(a.args[0])
			if inner.kind == predStr {
				ok, err := w.isListed(inner)
				if err != nil {
					return false, err
				}
				if ok {
					listed = append(listed, listedItem{p: inner, neg: true, within: a.within, cost: w.listedEstRows(inner)})

					continue
				}
				negRest = append(negRest, a)

				continue
			}
			comp = append(comp, a)
		default:
			comp = append(comp, a)
		}
	}

	// Order listed terms: positive rarest-first, then negated.
	for i := 1; i < len(listed); i++ {
		cur := listed[i]
		j := i
		for ; j > 0 && (listed[j-1].neg && !cur.neg || (listed[j-1].neg == cur.neg && listed[j-1].cost > cur.cost)); j-- {
			listed[j] = listed[j-1]
		}
		listed[j] = cur
	}

	have := false
	nullTrue := true
	tmp := w.entryBitBuf(edepth+1, c.words)

	for _, item := range listed {
		if err := w.x.check(); err != nil {
			return false, err
		}
		if !item.neg {
			nullTrue = false
			if !have {
				clear(dst)
				if err := c.orListed(item.p, dst); err != nil {
					return false, err
				}
				have = true
			} else {
				clear(tmp)
				if err := c.orListed(item.p, tmp); err != nil {
					return false, err
				}
				for i := range dst {
					dst[i] &= tmp[i]
				}
			}
			if entryBitmapEmpty(dst) {
				return false, nil
			}
		} else {
			if item.within {
				nullTrue = false
			}
			if !have {
				clear(dst)
				if err := c.orListed(item.p, dst); err != nil {
					return false, err
				}
				invertEntries(dst, c.n)
				have = true
			} else {
				clear(tmp)
				if err := c.orListed(item.p, tmp); err != nil {
					return false, err
				}
				for i := range dst {
					dst[i] &^= tmp[i]
				}
			}
			if !nullTrue && entryBitmapEmpty(dst) {
				return false, nil
			}
		}
	}

	// Positive unlisted leaves before negated unlisted leaves so positive
	// selectivity narrows candidate entries before negation scans text.
	for _, a := range posRest {
		if err := w.x.check(); err != nil {
			return false, err
		}
		nullTrue = false
		if !have {
			clear(dst)
			if err := c.orLeaf(a, dst); err != nil {
				return false, err
			}
			have = true
		} else {
			if err := c.narrowLeaf(a, false, dst); err != nil {
				return false, err
			}
		}
		if entryBitmapEmpty(dst) {
			return false, nil
		}
	}

	for _, a := range negRest {
		if err := w.x.check(); err != nil {
			return false, err
		}
		if a.within {
			nullTrue = false
		}
		inner := w.unwrapSingleOpenOr(a.args[0])
		if !have {
			clear(dst)
			if err := c.orLeaf(inner, dst); err != nil {
				return false, err
			}
			invertEntries(dst, c.n)
			have = true
		} else {
			if err := c.narrowLeaf(inner, true, dst); err != nil {
				return false, err
			}
		}
		if !nullTrue && entryBitmapEmpty(dst) {
			return false, nil
		}
	}

	for _, a := range comp {
		if err := w.x.check(); err != nil {
			return false, err
		}
		if !have {
			cn, err := c.evalNode(a, dst, edepth)
			if err != nil {
				return false, err
			}
			nullTrue = cn
			have = true
		} else {
			cn, err := c.evalNode(a, tmp, edepth+1)
			if err != nil {
				return false, err
			}
			nullTrue = nullTrue && cn
			for i := range dst {
				dst[i] &= tmp[i]
			}
		}
		if !nullTrue && entryBitmapEmpty(dst) {
			return false, nil
		}
	}

	if !have {
		setAllEntries(dst, c.n)
	}

	return nullTrue, nil
}

func (c *dictEntryCtx) evalOr(p *pred, dst vec.Bitmap, edepth int) (bool, error) {
	w := c.w
	clear(dst)
	nullTrue := false

	// First evaluate any wordPass groups targeting c.path to preserve single-pass
	// tokenfilter.Words scanning for multi-word ASCII ORs.
	var done uint64
	for g := range p.words {
		wp := &p.words[g]
		if wp.path != c.path {
			continue
		}
		if err := c.orWordGroup(p, wp, dst); err != nil {
			return false, err
		}
		for _, i := range wp.args {
			done |= 1 << i
		}
	}

	// Collect remaining open exact listed words so OrWords coalesces sections.
	var listedIDsBuf [16]int
	listedIDs := listedIDsBuf[:0]
	listedArgs := 0
	var restBuf [16]*pred
	rest := restBuf[:0]
	for i, a := range p.args {
		if done&(1<<i) != 0 || w.decide(a) != some {
			continue
		}
		if a.kind == predStr && a.exact {
			x, id, ok, err := w.listedWord(a)
			if err != nil {
				return false, err
			}
			if ok {
				listedArgs++
				if id >= 0 && !slices.Contains(listedIDs, id) {
					listedIDs = append(listedIDs, id)
				}
				_ = x

				continue
			}
		}
		rest = append(rest, a)
	}
	if listedArgs > 0 {
		w.wordsByList += int64(listedArgs)
		if len(listedIDs) > 0 && c.x != nil {
			w.decoded = true
			if err := c.x.OrWords(listedIDs, dst); err != nil {
				return false, err
			}
		}
	}

	canNullTrue := false
	for _, a := range rest {
		if predCanNullTrue(a) {
			canNullTrue = true

			break
		}
	}

	tmp := w.entryBitBuf(edepth+1, c.words)
	for _, a := range rest {
		if err := w.x.check(); err != nil {
			return false, err
		}
		if !canNullTrue && dst.Count() == c.n {
			break
		}
		switch a.kind {
		case predStr, predStrEq:
			if err := c.orLeaf(a, dst); err != nil {
				return false, err
			}
		default:
			cn, err := c.evalNode(a, tmp, edepth+1)
			if err != nil {
				return false, err
			}
			nullTrue = nullTrue || cn
			for i := range dst {
				dst[i] |= tmp[i]
			}
		}
	}

	return nullTrue, nil
}

func predCanNullTrue(p *pred) bool {
	switch p.kind {
	case predNot:
		return !p.within
	case predAnd, predOr, predAtLeast:
		for _, a := range p.args {
			if predCanNullTrue(a) {
				return true
			}
		}
	}

	return false
}

func (c *dictEntryCtx) orWordGroup(p *pred, g *wordPass, dst vec.Bitmap) error {
	w := c.w
	var listedBuf [16]int
	listedIDs := listedBuf[:0]
	var liveMask uint64
	listedArgs, liveCount := 0, 0
	for k, i := range g.args {
		a := p.args[i]
		if w.decide(a) == none {
			continue
		}
		if !g.substrings && c.x != nil {
			_, id, ok, err := w.listedWord(a)
			if err != nil {
				return err
			}
			if ok {
				listedArgs++
				if id >= 0 && !slices.Contains(listedIDs, id) {
					listedIDs = append(listedIDs, id)
				}

				continue
			}
		}
		liveMask |= uint64(1) << k
		liveCount++
	}
	if listedArgs > 0 {
		w.wordsByList += int64(listedArgs)
		if len(listedIDs) > 0 {
			w.decoded = true
			if err := c.x.OrWords(listedIDs, dst); err != nil {
				return err
			}
		}
	}
	if liveCount == 0 || dst.Count() == c.n {
		return nil
	}
	if !g.substrings && c.entriesCol == nil && c.ref.HasPageFilter() {
		if _, _, _, err := w.scanWordGroupPages(p, g, c.ref, liveMask); err != nil {
			return err
		}
		w.wordsByText += int64(liveCount)
		for _, e := range w.idx2 {
			dst.Set(int(e))
		}

		return nil
	}
	col, err := c.ensureEntries()
	if err != nil {
		return err
	}
	w.wordsByText += int64(liveCount)
	g.words.OrHoldersMask(dst, col.Offsets[:c.n+1], col.Data, liveMask)

	return nil
}

func (c *dictEntryCtx) orListed(p *pred, dst vec.Bitmap) error {
	w := c.w
	switch {
	case p.prefixed:
		x, _, lo, hi, ok, err := w.listedPrefix(p)
		if !ok || err != nil {
			return err
		}
		if lo == hi {
			return nil
		}
		w.wordsByList++
		w.decoded = true

		return x.OrRange(lo, hi, dst)
	case p.wordPat:
		x, _, ids, ok, err := w.listedWordPat(p)
		if !ok || err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		w.wordsByList++
		w.decoded = true

		return x.OrWords(ids, dst)
	default:
		x, id, ok, err := w.listedWord(p)
		if !ok || err != nil {
			return err
		}
		w.wordsByList++
		if id < 0 {
			return nil
		}
		w.decoded = true
		var one [1]int
		one[0] = id

		return x.OrWords(one[:], dst)
	}
}

func (c *dictEntryCtx) orLeaf(p *pred, dst vec.Bitmap) error {
	w := c.w
	if p.kind == predStr {
		if ok, err := w.isListed(p); err != nil {
			return err
		} else if ok {
			return c.orListed(p, dst)
		}
	}
	if p.kind == predStrEq {
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		if code, ok := col.DictFind(p.lit.Bytes); ok {
			dst.Set(code)
		}

		return nil
	}
	switch p.op {
	case OpMatch:
		if p.exact && c.ref.SingleTokenLower() {
			col, err := c.ensureEntries()
			if err != nil {
				return err
			}
			if code, ok := col.DictFind(p.word); ok {
				dst.Set(code)
			}

			return nil
		}
		// Narrow multi-word patterns (e.g. phrases) by listed tokens before
		// reading pages when entries are not yet decoded.
		if c.entriesCol == nil && c.x != nil && len(p.tokenWords) > 0 {
			if ok, err := w.candidates(p, c.ref, c.x, 2); err != nil {
				return err
			} else if ok && 2*len(w.cands) <= c.n {
				w.decoded = true
				w.wordsByText++
				if len(w.cands) == 0 {
					return nil
				}
				if err := w.testCandidates(p, c.ref, true); err != nil {
					return err
				}
				for _, e := range w.cands {
					dst.Set(int(e))
				}

				return nil
			}
		}
		if c.entriesCol == nil && c.ref.HasPageFilter() && len(p.tokens) > 0 {
			var hashBuf [8]uint64
			hashes, absent, err := w.unlistedTokenHashes(p, c.ref, hashBuf[:0])
			if err != nil {
				return err
			}
			if absent {
				w.wordsByList++

				return nil
			}
			if len(hashes) > 0 {
				w.idx2 = w.idx2[:0]
				read, pages, _, err := w.b.ScanFilteredPages(c.ref, hashes, func(firstVal int, offsets []uint32, data []byte) {
					w.idx = p.pat.AppendMatches(w.idx[:0], offsets, data)
					for _, local := range w.idx {
						w.idx2 = append(w.idx2, uint32(firstVal)+local)
					}
				})
				if err != nil {
					return err
				}
				w.wordsByText++
				w.pagesRead += int64(read)
				w.pagesSkipped += int64(pages - read)
				if read > 0 {
					w.decoded = true
				}
				for _, e := range w.idx2 {
					dst.Set(int(e))
				}

				return nil
			}
		}
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		w.wordsByText++
		w.idx = p.pat.AppendMatches(w.idx[:0], col.Offsets[:c.n+1], col.Data)
		for _, e := range w.idx {
			dst.Set(int(e))
		}

		return nil
	case OpInSet:
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		vs, neg := p.vset, p.not
		minKey, maxKey := vs.MinKey(), vs.MaxKey()
		for code := 0; code < c.n; code++ {
			v := col.DictValue(code)
			var hit bool
			if bytes.Compare(v, minKey) >= 0 {
				if bytes.Compare(v, maxKey) > 0 {
					if neg {
						for k := code; k < c.n; k++ {
							dst.Set(k)
						}
					}

					break
				}
				hit = vs.ContainsBytes(v)
			}
			if hit != neg {
				dst.Set(code)
			}
		}

		return nil
	default:
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		if p.isBinarySearchStr() {
			if p.op == OpNe {
				code, ok := col.DictFind(p.lit.Bytes)
				setAllEntries(dst, c.n)
				if ok {
					dst[code>>6] &^= 1 << (uint(code) & 63)
				}

				return nil
			}
			idx, eq := col.DictFind(p.lit.Bytes)
			var lo, hi int
			switch p.op {
			case OpLt:
				lo, hi = 0, idx
			case OpLe:
				lo, hi = 0, idx
				if eq {
					hi++
				}
			case OpGt:
				lo, hi = idx, c.n
				if eq {
					lo++
				}
			default: // OpGe
				lo, hi = idx, c.n
			}
			for code := lo; code < hi; code++ {
				dst.Set(code)
			}

			return nil
		}
		for code := 0; code < c.n; code++ {
			if p.test(col.DictValue(code)) {
				dst.Set(code)
			}
		}

		return nil
	}
}

// narrowLeaf refines dst in place by keeping entries matching p (or not
// matching p when neg is true), reading only surviving candidate entries when
// few entries remain.
func (c *dictEntryCtx) narrowLeaf(p *pred, neg bool, dst vec.Bitmap) error {
	w := c.w
	if p.kind == predStrEq {
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		code, ok := col.DictFind(p.lit.Bytes)
		if !neg {
			keep := ok && dst.Get(code)
			clear(dst)
			if keep {
				dst.Set(code)
			}
		} else if ok {
			dst[code>>6] &^= 1 << (uint(code) & 63)
		}

		return nil
	}
	if p.op == OpMatch {
		if p.exact && c.ref.SingleTokenLower() {
			col, err := c.ensureEntries()
			if err != nil {
				return err
			}
			code, ok := col.DictFind(p.word)
			if !neg {
				keep := ok && dst.Get(code)
				clear(dst)
				if keep {
					dst.Set(code)
				}
			} else if ok {
				dst[code>>6] &^= 1 << (uint(code) & 63)
			}

			return nil
		}
		surv := dst.Count()
		// When entries are not yet decoded and few candidates survive on a
		// paged column, read only the pages holding the surviving entries.
		if c.entriesCol == nil && c.ref.Paged() && surv*4 <= c.n {
			w.cands = dst.AppendSet(w.cands[:0])
			read, pages, err := w.b.TextOf(c.ref, w.cands, &w.candText)
			if err != nil {
				return err
			}
			w.decoded = true
			w.wordsByText++
			w.pagesRead += int64(read)
			w.pagesSkipped += int64(pages - read)
			t := &w.candText
			m := p.pat.Matcher()
			defer m.Close()
			for k, e := range w.cands {
				if m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) == neg {
					dst[e>>6] &^= 1 << (uint(e) & 63)
				}
			}

			return nil
		}
		col, err := c.ensureEntries()
		if err != nil {
			return err
		}
		w.wordsByText++
		if surv*2 <= c.n {
			m := p.pat.Matcher()
			defer m.Close()
			for wi, word := range dst {
				base := wi << 6
				for rem := word; rem != 0; rem &= rem - 1 {
					bit := uint(bits.TrailingZeros64(rem))
					if m.Match(col.DictValue(base+int(bit))) == neg {
						word &^= uint64(1) << bit
					}
				}
				dst[wi] = word
			}

			return nil
		}
		w.idx = p.pat.AppendMatches(w.idx[:0], col.Offsets[:c.n+1], col.Data)
		if !neg {
			var keep vec.Bitmap
			keep = sized(w.entryBits, c.words)
			w.entryBits = keep
			clear(keep)
			for _, e := range w.idx {
				keep[e>>6] |= 1 << (uint(e) & 63)
			}
			for i := range dst {
				dst[i] &= keep[i]
			}
		} else {
			for _, e := range w.idx {
				dst[e>>6] &^= 1 << (uint(e) & 63)
			}
		}

		return nil
	}
	col, err := c.ensureEntries()
	if err != nil {
		return err
	}
	for wi, word := range dst {
		base := wi << 6
		for rem := word; rem != 0; rem &= rem - 1 {
			bit := uint(bits.TrailingZeros64(rem))
			if p.test(col.DictValue(base+int(bit))) == neg {
				word &^= uint64(1) << bit
			}
		}
		dst[wi] = word
	}

	return nil
}

// unwrapSingleOpenOr peels predOr nodes whose other branches decide none in
// the open block, exposing the lone surviving child (common in multi_match
// cross_fields queries when secondary columns are absent or ruled out).
func (w *worker) unwrapSingleOpenOr(p *pred) *pred {
	for p != nil && p.kind == predOr {
		var open *pred
		for _, a := range p.args {
			switch w.decide(a) {
			case none:
				continue
			case all:
				return p
			default:
				if open != nil {
					return p
				}
				open = a
			}
		}
		if open == nil {
			return p
		}
		p = open
	}

	return p
}

func (w *worker) listedEstRows(p *pred) int {
	if p.exact {
		if x, id, ok, _ := w.listedWord(p); ok && id >= 0 {
			return x.Rows(id)
		}
	}

	return w.rows
}

// andDictEntries consumes groups of >= 2 listed open conjuncts of p that
// target the same encDict string column, combining them in entry space before
// expanding once. It returns updated done bits, whether acc now holds a
// selection, and whether the intersection is empty.
func (w *worker) andDictEntries(p *pred, depth int, have bool, done uint64) (uint64, bool, bool, error) {
	if w.shared != nil || w.ext != nil || w.b == nil || w.x.scanText || len(p.args) > 64 {
		return done, have, false, nil
	}
	type term struct {
		argIdx int
		path   int
		p      *pred
		neg    bool
		within bool
		cost   int
	}
	var buf [16]term
	terms := buf[:0]
	for i, raw := range p.args {
		if done&(1<<i) != 0 {
			continue
		}
		a := w.unwrapSingleOpenOr(raw)
		if w.decide(a) != some {
			continue
		}
		neg, within := false, false
		if a.kind == predNot {
			neg, within = true, a.within
			a = w.unwrapSingleOpenOr(a.args[0])
		}
		if a.kind != predStr {
			continue
		}
		ok, err := w.isListed(a)
		if err != nil {
			return done, have, false, err
		}
		if !ok {
			continue
		}
		ref := w.ref(a.path, vec.KindString)
		if ref == nil || !ref.Dict() {
			continue
		}
		x, err := w.b.Words(ref)
		if err != nil {
			return done, have, false, err
		}
		if x == nil || !x.Entries() {
			continue
		}
		terms = append(terms, term{
			argIdx: i,
			path:   a.path,
			p:      a,
			neg:    neg,
			within: within,
			cost:   w.listedEstRows(a),
		})
	}
	if len(terms) < 2 {
		return done, have, false, nil
	}
	acc, next := &w.sels[depth], &w.sels[depth+1]
	for i := range terms {
		if done&(1<<terms[i].argIdx) != 0 {
			continue
		}
		path := terms[i].path
		var group [16]term
		g := group[:0]
		for j := i; j < len(terms); j++ {
			if terms[j].path == path {
				g = append(g, terms[j])
			}
		}
		if len(g) < 2 {
			continue
		}
		// Sort positive rarest-first, then negated.
		for a := 1; a < len(g); a++ {
			cur := g[a]
			b := a
			for ; b > 0 && (g[b-1].neg && !cur.neg || (g[b-1].neg == cur.neg && g[b-1].cost > cur.cost)); b-- {
				g[b] = g[b-1]
			}
			g[b] = cur
		}
		ref := w.ref(path, vec.KindString)
		var ctx dictEntryCtx
		if err := ctx.init(w, path, ref, false); err != nil {
			return done, have, false, err
		}
		dst := w.entryBitBuf(0, ctx.words)
		tmp := w.entryBitBuf(1, ctx.words)
		groupHave := false
		nullTrue := true
		for _, t := range g {
			if err := w.x.check(); err != nil {
				return done, have, false, err
			}
			done |= 1 << t.argIdx
			if !t.neg {
				nullTrue = false
				if !groupHave {
					clear(dst)
					if err := ctx.orListed(t.p, dst); err != nil {
						return done, have, false, err
					}
					groupHave = true
				} else {
					clear(tmp)
					if err := ctx.orListed(t.p, tmp); err != nil {
						return done, have, false, err
					}
					for k := range dst {
						dst[k] &= tmp[k]
					}
				}
				if entryBitmapEmpty(dst) {
					return done, have, true, nil
				}
			} else {
				if t.within {
					nullTrue = false
				}
				if !groupHave {
					clear(dst)
					if err := ctx.orListed(t.p, dst); err != nil {
						return done, have, false, err
					}
					invertEntries(dst, ctx.n)
					groupHave = true
				} else {
					clear(tmp)
					if err := ctx.orListed(t.p, tmp); err != nil {
						return done, have, false, err
					}
					for k := range dst {
						dst[k] &^= tmp[k]
					}
				}
				if !nullTrue && entryBitmapEmpty(dst) {
					return done, have, true, nil
				}
			}
		}
		target := depth
		if have {
			target = depth + 1
		}
		v, err := ctx.expandFromBitmap(dst, nullTrue, target)
		if err != nil {
			return done, have, false, err
		}
		switch v {
		case none:
			return done, have, true, nil
		case all:
			continue
		default:
			if !have {
				have = true
			} else {
				w.intersect(acc, next)
				if w.empty(acc) {
					return done, have, true, nil
				}
			}
		}
	}

	return done, have, false, nil
}
