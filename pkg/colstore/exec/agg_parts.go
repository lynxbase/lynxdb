package exec

import (
	"math"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// countedParts are the parts (and optionally individual blocks) that an
// aggregate settled directly from footer metadata without opening blocks.
type countedParts struct {
	parts         map[*part.Part]struct{}
	blockBitmaps  map[*part.Part][]uint64
	blocks        int64
	skippedByTime int64
	allDone       bool
}

func (c *countedParts) skip(p *part.Part, blk int) bool {
	if _, ok := c.parts[p]; ok {
		return true
	}
	if c.blockBitmaps != nil {
		if bm := c.blockBitmaps[p]; bm != nil {
			word := blk >> 6

			return word < len(bm) && bm[word]&(uint64(1)<<(uint(blk)&63)) != 0
		}
	}

	return false
}

func (c *countedParts) skipPart(p *part.Part) bool {
	_, ok := c.parts[p]

	return ok
}

func (c *countedParts) hasBlocks(p *part.Part) bool {
	if _, ok := c.parts[p]; ok {
		return true
	}

	return c.blockBitmaps != nil && c.blockBitmaps[p] != nil
}

func (c *countedParts) markBlock(p *part.Part, blk, numBlocks int) {
	if c.blockBitmaps == nil {
		c.blockBitmaps = make(map[*part.Part][]uint64, 4)
	}
	bm := c.blockBitmaps[p]
	if bm == nil {
		bm = make([]uint64, (numBlocks+63)/64)
		c.blockBitmaps[p] = bm
	}
	bm[blk>>6] |= uint64(1) << (uint(blk) & 63)
}

// countParts answers a count of rows by one stored column from the parts
// that count its values, and returns them for the scan to leave out.
func (x *execution) countParts(snap *colstore.Snapshot) *countedParts {
	q := x.q
	ap := q.agg
	if ap == nil || !ap.rowsOnly || len(ap.keys) != 1 || !q.timed || x.shared != nil {
		return nil
	}
	e := ap.keys[0]
	var lt *LookupTable
	lookupCol := 0
	keyCol := e
	if e.op == OpLookup && len(e.args) == 1 && e.lookup != nil && !e.lookup.matchNull && ap.chart == nil {
		lt = e.lookup
		lookupCol = int(e.lookupCol)
		keyCol = e.args[0]
	}
	if keyCol.op != OpColumn || (keyCol.kind != KindAny && keyCol.kind != vec.KindString) {
		return nil
	}
	var c *countedParts
	var a *aggWorker
	for _, h := range snap.Parts() {
		if x.check() != nil {
			return nil
		}
		if h.Rows == 0 || h.MinTime < q.minT || h.MaxTime > q.maxT {
			continue
		}
		if h.HasRest() {
			continue
		}
		var counts *part.Counts
		if id, ok := h.PathID(q.paths[keyCol.path]); ok {
			if counts, ok = h.Counts(id); !ok {
				continue
			}
		}
		if c == nil {
			c = &countedParts{parts: map[*part.Part]struct{}{}}
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
		c.parts[h.Part] = struct{}{}
		c.blocks += int64(h.NumBlocks())
		a.w.blocks += int64(h.NumBlocks())
		a.w.matched += int64(h.Rows)
		// The rows that a counted path does not hold have the null key.
		missing := h.Rows
		if counts != nil {
			missing -= counts.Held
			for i, v := range counts.Values {
				if i&1023 == 0 && x.check() != nil {
					return nil
				}
				if lt != nil {
					outVal := lt.LookupString(lookupCol, v)
					if outVal.IsNull() {
						missing += counts.Rows[i]

						continue
					}
					a.s.key = appendSingleKey(a.s.key[:0], outVal)
					a.addRows(a.s.key, counts.Rows[i])

					continue
				}
				a.s.key = appendKeyBytes(a.s.key[:0], tagString, v, true)
				a.addRows(a.s.key, counts.Rows[i])
			}
		}
		if missing != 0 && (ap.chart == nil || ap.chart.UseNull) {
			a.s.key = append(a.s.key[:0], tagNull)
			a.addRows(a.s.key, missing)
		}
	}

	return c
}

func appendSingleKey(dst []byte, v Value) []byte {
	switch v.Kind {
	case vec.KindBool:
		return appendKeyBool(dst, v.Bool)
	case vec.KindInt:
		return appendKeyInt(dst, v.Int)
	case vec.KindFloat:
		return appendKeyFloat(dst, v.Float)
	case vec.KindString, vec.KindVariant:
		return appendKeyBytes(dst, bytesTag(v.Kind), v.Bytes, true)
	}

	return append(dst, tagNull)
}

// addRows adds rows to the group of key.
func (a *aggWorker) addRows(key []byte, rows uint64) {
	g := a.group(key, keyHash(key))
	if a.plan.rows >= 0 {
		a.words[g*a.stride+a.plan.rows] += int64(rows)
	}
}

// countPartWords answers ungrouped COUNT(*) queries whose filter (after
// stripping whole-part-satisfied time bounds) reduces to a single word,
// prefix, or single-token pattern (optionally negated) directly from each
// part's SEC_PART_WORD_COUNTS without opening blocks.
func (x *execution) countPartWords(snap *colstore.Snapshot) (*countedParts, error) {
	q := x.q
	ap := q.agg
	if ap == nil || !ap.rowsOnly || len(ap.keys) != 0 || x.shared != nil || x.scanText || snap.HasKeyFilter() {
		return nil, nil
	}
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	filter := q.filter
	if q.cut != nil {
		lo, hi = q.cut.lo, q.cut.hi
		filter = q.cut.untimed
	}
	if filter == nil {
		return nil, nil
	}
	var leaf *pred
	negated, within := false, false
	switch filter.kind {
	case predStr:
		leaf = filter
	case predNot:
		if len(filter.args) == 1 && filter.args[0].kind == predStr {
			leaf = filter.args[0]
			negated = true
			within = filter.within
			if within && filter.path != leaf.path {
				return nil, nil
			}
		}
	}
	if leaf == nil || (!leaf.exact && !leaf.prefixed && !leaf.wordPat) {
		return nil, nil
	}

	pathName := q.paths[leaf.path]
	var c *countedParts
	var a *aggWorker
	allDone := true
	var skippedByTime int64

	for _, h := range snap.Parts() {
		if err := x.check(); err != nil {
			return nil, err
		}
		if h.Rows == 0 {
			continue
		}
		if lo > hi || h.MaxTime < lo || h.MinTime > hi {
			skippedByTime += int64(h.NumBlocks())

			continue
		}
		if h.MinTime < lo || h.MaxTime > hi {
			allDone = false

			continue
		}
		if h.HasRest() {
			allDone = false

			continue
		}

		var rows uint64
		pathID, hasPath := h.PathID(pathName)
		if !hasPath {
			// Only bypass tiny parts when they carry SEC_PART_WORD_COUNTS so
			// small single-part tests observe block-level skip stats as before.
			if !h.HasPartWordCounts() {
				allDone = false

				continue
			}
			if negated && !within {
				rows = h.Rows
			}
		} else {
			if h.NoWords(pathID) || !h.HasPartWordCounts() {
				allDone = false

				continue
			}
			if leaf.lowerFallback != nil && leaf.lowerAnyKind {
				kinds, known := h.CachedKinds(pathID)
				if !known || kinds&kindBit(vec.KindVariant) != 0 {
					allDone = false

					continue
				}
			}
			pwc, err := h.PartWordCounts(pathID)
			if err != nil {
				return nil, err
			}
			if pwc == nil {
				allDone = false

				continue
			}
			if leaf.lowerFallback != nil && !leaf.lowerASCIISafe && !pwc.AllASCII() {
				allDone = false

				continue
			}
			var matched uint64
			var settled bool
			switch {
			case leaf.exact:
				matched, settled = pwc.Find(leaf.word)
			case leaf.prefixed:
				matched, settled = pwc.SettlePrefix(leaf.prefix, leaf.prefixIK)
			case leaf.wordPat:
				matched, settled = pwc.SettlePattern(&leaf.pat, leaf.wordPatIK)
			}
			if !settled {
				allDone = false

				continue
			}
			if negated {
				base := h.Rows
				if within {
					base = pwc.ColRows()
				}
				if matched > base {
					return nil, part.ErrCorrupt
				}
				rows = base - matched
			} else {
				rows = matched
			}
		}

		if c == nil {
			c = &countedParts{parts: make(map[*part.Part]struct{}, len(snap.Parts()))}
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
		c.parts[h.Part] = struct{}{}
		c.blocks += int64(h.NumBlocks())
		a.w.byDirectory += int64(h.NumBlocks())
		if rows > 0 {
			a.words[a.plan.rows] += int64(rows)
			a.w.blocks += int64(h.NumBlocks())
			a.w.matched += int64(rows)
		}
	}

	if c != nil {
		c.allDone = allDone
		c.skippedByTime = skippedByTime
	}

	return c, nil
}

// sumPartInts answers ungrouped SUM, AVG, and COUNT queries over plain KindInt
// columns (unfiltered or bounded solely by a timestamp window) directly from
// SEC_PART_INT_SUMS without opening blocks: O(parts) for parts contained in the
// time window, and O(blocks) for interior blocks of straddling parts.
func (x *execution) sumPartInts(snap *colstore.Snapshot) (*countedParts, error) {
	q := x.q
	ap := q.agg
	if ap == nil || len(ap.keys) != 0 || len(ap.args) == 0 || x.shared != nil || x.scanText || len(q.scores) != 0 || snap.HasKeyFilter() {
		return nil, nil
	}
	if ap.distinct != 0 || len(ap.states) != 0 || ap.picks || ap.chart != nil || ap.hasList || q.extPaths != nil {
		return nil, nil
	}
	if !q.timed {
		return nil, nil
	}
	lo, hi := q.minT, q.maxT
	for _, ws := range ap.words {
		switch ws.op {
		case wordRows, wordCount, wordCountInt, wordSumInt, wordSumIntHi, wordCountFloat, wordSumFloat:
		default:
			return nil, nil
		}
	}
	for i := range ap.args {
		e := ap.args[i].expr
		if e.op != OpColumn || (e.kind != KindAny && e.kind != vec.KindInt) {
			return nil, nil
		}
		if e.kind == KindAny && q.hasObject(q.paths[e.path]) {
			return nil, nil
		}
	}

	argSums := make([]*part.PartIntSums, len(ap.args))
	var c *countedParts
	var a *aggWorker
	ensureWorker := func() {
		if c == nil {
			c = &countedParts{parts: make(map[*part.Part]struct{}, len(snap.Parts()))}
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
	}

	allDone := true
	var skippedByTime int64

	for _, h := range snap.Parts() {
		if err := x.check(); err != nil {
			return nil, err
		}
		if h.MetaRows() == 0 {
			continue
		}
		hMinT, hMaxT := h.MetaTimeBounds()
		if lo > hi || hMaxT < lo || hMinT > hi {
			if p, lease, ok := h.TryPin(); ok {
				skippedByTime += int64(p.NumBlocks())
				lease.Release()
			} else {
				skippedByTime++
			}

			continue
		}
		p, lease, err := h.Pin(x.ctx)
		if err != nil {
			allDone = false

			continue
		}
		if p.HasRest() || !p.HasPartIntSums() {
			lease.Release()
			allDone = false

			continue
		}

		partOK := true
		for ai := range ap.args {
			e := ap.args[ai].expr
			pid, hasPath := p.PathID(q.paths[e.path])
			if !hasPath {
				argSums[ai] = nil

				continue
			}
			stored, known := p.CachedKinds(pid)
			if e.kind == KindAny {
				if !known || stored&^(kindBit(vec.KindInt)|kindBit(vec.KindNull)) != 0 {
					partOK = false

					break
				}
				if stored&kindBit(vec.KindInt) == 0 {
					argSums[ai] = nil

					continue
				}
			} else if known && stored&kindBit(vec.KindInt) == 0 {
				argSums[ai] = nil

				continue
			}
			pis, err := p.PartIntSums(pid)
			if err != nil {
				lease.Release()
				return nil, err
			}
			if pis == nil {
				partOK = false

				break
			}
			argSums[ai] = pis
		}
		if !partOK {
			lease.Release()
			allDone = false

			continue
		}

		numBlocks := p.NumBlocks()
		if p.MinTime >= lo && p.MaxTime <= hi {
			ensureWorker()
			for wi, ws := range ap.words {
				switch ws.op {
				case wordRows:
					a.words[wi] += int64(p.Rows)
				case wordCount, wordCountInt:
					if pis := argSums[ws.arg]; pis != nil {
						a.words[wi] += int64(pis.TotalCount)
					}
				case wordSumInt:
					if pis := argSums[ws.arg]; pis != nil {
						addInt128Words(a.words[wi:wi+2], int64(pis.TotalSum.Lo), pis.TotalSum.Hi)
					}
				}
			}
			c.parts[p] = struct{}{}
			nBlocks := int64(numBlocks)
			c.blocks += nBlocks
			a.w.byDirectory += nBlocks
			a.w.blocks += nBlocks
			a.w.matched += int64(p.Rows)
			lease.Release()

			continue
		}

		// Part straddles [lo, hi]: settle interior blocks in O(blocks) and leave
		// only boundary-straddling blocks for snap.Scan.
		for blk := range numBlocks {
			bRows, bMinT, bMaxT := p.BlockStats(blk)
			if bMaxT < lo || bMinT > hi {
				skippedByTime++

				continue
			}
			if bMinT < lo || bMaxT > hi {
				allDone = false

				continue
			}
			ensureWorker()
			for wi, ws := range ap.words {
				switch ws.op {
				case wordRows:
					a.words[wi] += int64(bRows)
				case wordCount, wordCountInt:
					if pis := argSums[ws.arg]; pis != nil {
						a.words[wi] += int64(pis.BlockCounts[blk])
					}
				case wordSumInt:
					if pis := argSums[ws.arg]; pis != nil {
						s := pis.BlockSums[blk]
						addInt128Words(a.words[wi:wi+2], int64(s.Lo), s.Hi)
					}
				}
			}
			c.markBlock(p, blk, numBlocks)
			c.blocks++
			a.w.byDirectory++
			a.w.blocks++
			a.w.matched += int64(bRows)
		}
		lease.Release()
	}

	if c != nil {
		c.allDone = allDone
		c.skippedByTime = skippedByTime
	}

	return c, nil
}
