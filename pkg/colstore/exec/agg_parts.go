package exec

import (
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// countedParts are the parts (and optionally individual blocks) that an
// aggregate settled directly from footer metadata without opening blocks.
// Keyed by stable part CacheID so pooled parts evicted and remapped between
// phases are still recognized.
type countedParts struct {
	parts         map[uint64]struct{}
	blockBitmaps  map[uint64][]uint64
	narrowed      map[uint64]*partWordNarrow
	blocks        int64
	skippedByTime int64
	allDone       bool
}

func (c *countedParts) narrowedFor(id uint64) *partWordNarrow {
	if c == nil || c.narrowed == nil {
		return nil
	}

	return c.narrowed[id]
}

func (c *countedParts) skip(p *part.Part, blk int) bool {
	return c.skipID(p.CacheID(), blk)
}

func (c *countedParts) skipID(id uint64, blk int) bool {
	if _, ok := c.parts[id]; ok {
		return true
	}
	if c.blockBitmaps != nil {
		if bm := c.blockBitmaps[id]; bm != nil {
			word := blk >> 6

			return word < len(bm) && bm[word]&(uint64(1)<<(uint(blk)&63)) != 0
		}
	}

	return false
}

func (c *countedParts) skipPartID(id uint64) bool {
	_, ok := c.parts[id]

	return ok
}

func (c *countedParts) hasBlocksID(id uint64) bool {
	if _, ok := c.parts[id]; ok {
		return true
	}

	return c.blockBitmaps != nil && c.blockBitmaps[id] != nil
}

func (c *countedParts) markBlock(id uint64, blk, numBlocks int) {
	if c.blockBitmaps == nil {
		c.blockBitmaps = make(map[uint64][]uint64, 4)
	}
	bm := c.blockBitmaps[id]
	if bm == nil {
		bm = make([]uint64, (numBlocks+63)/64)
		c.blockBitmaps[id] = bm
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
		hMinT, hMaxT := h.MetaTimeBounds()
		if h.MetaRows() == 0 || hMinT < q.minT || hMaxT > q.maxT {
			continue
		}
		if h.MetaHasRest() {
			continue
		}
		p, lease, err := snap.PinPart(x.ctx, h)
		if err != nil {
			continue
		}
		if p.HasRest() {
			lease.Release()
			continue
		}
		var counts *part.Counts
		if id, ok := p.PathID(q.paths[keyCol.path]); ok {
			if counts, ok = p.Counts(id); !ok {
				lease.Release()
				continue
			}
		}
		if c == nil {
			c = &countedParts{parts: map[uint64]struct{}{}}
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
		c.parts[p.CacheID()] = struct{}{}
		c.blocks += int64(p.NumBlocks())
		a.w.blocks += int64(p.NumBlocks())
		a.w.matched += int64(p.Rows)
		// The rows that a counted path does not hold have the null key.
		missing := p.Rows
		if counts != nil {
			missing -= counts.Held
			for i, v := range counts.Values {
				if i&1023 == 0 && x.check() != nil {
					lease.Release()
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
		lease.Release()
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
// stripping whole-part-satisfied time bounds) is a single-path boolean word
// tree directly from each part's SEC_PART_WORD_COUNTS without opening blocks.
// Parts that cannot be settled in O(1) but have dead branches pruned receive
// per-part narrowed plans and token pushdowns in countedParts.narrowed for
// countGroupWords.
func (x *execution) countPartWords(snap *colstore.Snapshot) (*countedParts, error) {
	q := x.q
	if x.shared != nil || x.scanText || snap.HasKeyFilter() {
		return nil, nil
	}
	plan, ok := planGroupWordCount(q)
	if !ok {
		return nil, nil
	}
	lo, hi := plan.lo, plan.hi
	pathName := plan.pathName

	var c *countedParts
	var a *aggWorker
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
			skippedByTime += int64(max(h.MetaNumBlocks(), 1))

			continue
		}
		if hMinT < lo || hMaxT > hi {
			allDone = false

			continue
		}
		if h.MetaHasRest() {
			allDone = false

			continue
		}
		p, lease, err := snap.PinPart(x.ctx, h)
		if err != nil {
			allDone = false

			continue
		}
		if p.HasRest() {
			lease.Release()
			allDone = false

			continue
		}

		var rows uint64
		settled := false
		var narrowedRes pwcRes
		pathID, hasPath := p.PathID(pathName)
		if !hasPath {
			// Only bypass tiny parts when they carry SEC_PART_WORD_COUNTS so
			// small single-part tests observe block-level skip stats as before.
			if !p.HasPartWordCounts() {
				lease.Release()
				allDone = false

				continue
			}
			if evalNodeAbsent(plan.root) {
				rows = p.Rows
			}
			settled = true
		} else {
			if p.NoWords(pathID) || !p.HasPartWordCounts() {
				lease.Release()
				allDone = false

				continue
			}
			if plan.hasAnyKind {
				kinds, known := p.CachedKinds(pathID)
				if !known || kinds&kindBit(vec.KindVariant) != 0 {
					lease.Release()
					allDone = false

					continue
				}
			}
			pwc, err := p.PartWordCounts(pathID)
			if err != nil {
				lease.Release()
				return nil, err
			}
			if pwc == nil {
				lease.Release()
				allDone = false

				continue
			}
			res, err := evalPwcTree(plan.root, pwc, p.Rows)
			if err != nil {
				lease.Release()
				return nil, err
			}
			switch res.kind {
			case pwcNone:
				rows = 0
				settled = true
			case pwcAll:
				rows = p.Rows
				settled = true
			case pwcExact:
				rows = res.rows
				settled = true
			default:
				narrowedRes = res
			}
		}

		if !settled {
			allDone = false
			if narrowedRes.narrowed && !plan.hasNonASCII {
				if c == nil {
					c = &countedParts{}
				}
				if c.narrowed == nil {
					c.narrowed = make(map[uint64]*partWordNarrow, len(snap.Parts()))
				}
				np := &groupWordPlan{
					root:        narrowedRes.node,
					pathIdx:     plan.pathIdx,
					pathName:    plan.pathName,
					lo:          plan.lo,
					hi:          plan.hi,
					hasAnyKind:  plan.hasAnyKind,
					hasNonASCII: plan.hasNonASCII,
				}
				c.narrowed[p.CacheID()] = &partWordNarrow{
					plan: np,
					opts: narrowedScanOptions(narrowedRes.node, pathName),
				}
			}
			lease.Release()

			continue
		}

		if c == nil {
			c = &countedParts{}
		}
		if c.parts == nil {
			c.parts = make(map[uint64]struct{}, len(snap.Parts()))
		}
		if a == nil {
			w := x.workers[0]
			if w == nil {
				w = newWorker(x)
				x.workers[0] = w
			}
			a = &w.agg
		}
		nBlocks := int64(p.NumBlocks())
		c.parts[p.CacheID()] = struct{}{}
		c.blocks += nBlocks
		a.w.byDirectory += nBlocks
		if rows > 0 {
			a.words[a.plan.rows] += int64(rows)
			a.w.blocks += nBlocks
			a.w.matched += int64(rows)
		}
		lease.Release()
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
			c = &countedParts{parts: make(map[uint64]struct{}, len(snap.Parts()))}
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
			skippedByTime += int64(max(h.MetaNumBlocks(), 1))

			continue
		}
		if h.MetaHasRest() {
			allDone = false

			continue
		}
		p, lease, err := snap.PinPart(x.ctx, h)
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
			c.parts[p.CacheID()] = struct{}{}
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
			c.markBlock(p.CacheID(), blk, numBlocks)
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
