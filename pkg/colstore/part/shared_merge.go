package part

import (
	"encoding/binary"
	"math"
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// pathShare is what the blocks that a merge reads hold as strings at one
// path: the chunks and values of the blocks that store the strings
// themselves, and the values of those that store codes.
type pathShare struct {
	path                                  string
	ownBytes, ownValues, sharedValues     uint64
	ownDictHead, ownDictMax, ownDictIndex uint64
	ownFlatGain                           uint64
	ownBlocks, residualBlocks             int
	maxCount                              int
	starved                               bool
}

// worthTrying reports whether a column that no source part shares yet holds
// enough values and potentially reclaimable bytes to justify sampling it.
// Chunks averaging at least minFlatValue bytes per value pass as before;
// columns stored in block dictionaries also pass when their repeated
// dictionary payloads (plus any eliminated word indexes and flat chunks) can
// cover at least one part in sharedGain of their stored size.
func (sh *pathShare) worthTrying() bool {
	if sh.ownValues < minSharedValues {
		return false
	}
	if sh.ownBytes >= minFlatBytes && sh.ownBytes >= minFlatValue*sh.ownValues {
		return true
	}
	if sh.ownDictHead == 0 {
		return false
	}
	saved := sh.ownDictHead - sh.ownDictMax + sh.ownDictIndex + sh.ownFlatGain

	return saved >= minFlatBytes/sharedGain && saved*sharedGain >= sh.ownBytes
}

// sharedBuf holds a column of a merge cursor's block that the output
// shares: for every value, the code that the plan gives it and the number
// of its string in source src of the plan, among the stored strings of a
// dictionary or as the set numbered it. When mixed is set (heavy-hitter
// residual plans), srcs gives the per-value source (-1 for residuals) and
// resData/resOffs hold the unpromoted residual strings of this block.
type sharedBuf struct {
	plan          *sharedPlan
	src           int32
	mixed         bool
	codes, locals []uint32
	srcs          []int32
	resData       []byte
	resOffs       []uint32
}

// share returns what the merge knows of the path with number id in the
// part of c.
func (m *merger) share(c *mergeCursor, id uint32) *pathShare {
	if at := c.shareOf[id]; at >= 0 {
		return &m.shares[at]
	}
	path := c.part.paths[id]
	at, ok := m.shareIdx[path]
	if !ok {
		if m.shareIdx == nil {
			m.shareIdx = map[string]int32{}
		}
		at = int32(len(m.shares))
		m.shareIdx[path] = at
		m.shares = append(m.shares, pathShare{path: path})
	}
	c.shareOf[id] = at

	return &m.shares[at]
}

// planShared decides, before the merge writes a block, which string columns
// its part shares, and readies their dictionary: the strings of the
// dictionaries of the parts it reads, merged in order without a look at the
// rows, and with them the strings of the blocks that store their own, which
// it reads for that. A column that no part shares yet is shared when its
// values repeat enough across the blocks of the range for the dictionary and
// the codes to take one part in sharedGain less than its chunks do; one
// that every part shares stays shared for as long as that takes no more.
// A writer whose options leave Dictionary unset shares none, and the merge
// does not look at the blocks for it.
func (m *merger) planShared() error {
	if !m.w.opts.Dictionary || !m.w.packs(vec.KindString) {
		for _, c := range m.cursors {
			if !c.done {
				for _, d := range c.part.dicts {
					if d != nil {
						d.advise()
					}
				}
			}
		}

		return nil
	}
	m.w.needMemory.budget = m.w.opts.DictionaryBudget
	if m.w.needMemory.budget == nil {
		m.w.needMemory.budget = &defaultDictionaryLimit
	}
	m.shares = m.shares[:0]
	clear(m.shareIdx)
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		p := c.part
		p.AdviseDirs(c.firstBlock, c.endBlock)
		c.shareOf, c.sharedVals = grow(c.shareOf, len(p.paths)), grow(c.sharedVals, len(p.paths))
		c.plans, c.planSrc = grow(c.plans, len(p.paths)), grow(c.planSrc, len(p.paths))
		clear(c.sharedVals)
		clear(c.plans)
		for i := range c.shareOf {
			c.shareOf[i] = -1
		}
		c.need = grow(c.need, len(p.paths))
		clear(c.need)
		c.needs = 0
		// A merge of some of the blocks of a part needs the strings of the
		// codes that those hold, which it reads for that.
		whole := c.firstBlock == 0 && c.endBlock == p.NumBlocks()
		for b := c.firstBlock; b < c.endBlock; b++ {
			if err := p.OpenBlock(b, &m.last); err != nil {
				return err
			}
			refs := m.last.Columns()
			for j := range refs {
				ref := &refs[j]
				if ref.Kind != vec.KindString || ref.bad || ref.Count == 0 {
					continue
				}
				sh := m.share(c, ref.PathID)
				if ref.enc == encShared || ref.enc == encSharedResidual {
					sh.sharedValues += uint64(ref.Count)
					c.sharedVals[ref.PathID] += uint64(ref.Count)
					if ref.enc == encSharedResidual {
						sh.residualBlocks++
						sh.maxCount = max(sh.maxCount, ref.Count)
					}
					if !whole && !sh.starved {
						if err := c.markNeeded(m, sh, ref); err != nil {
							return err
						}
					}
				} else {
					size := uint64(ref.length) + uint64(ref.index)
					sh.ownBytes += size
					sh.ownValues += uint64(ref.Count)
					sh.ownBlocks++
					sh.maxCount = max(sh.maxCount, ref.Count)
					inlinePres := uint64(0)
					if ref.hasInlinePresence() {
						inlinePres = uint64(ref.presence)
					}
					switch ref.enc {
					case encDict:
						head := uint64(ref.head) - inlinePres
						sh.ownDictHead += head
						sh.ownDictMax = max(sh.ownDictMax, head)
						sh.ownDictIndex += uint64(ref.index)
					case encFlat:
						if body := size - inlinePres; body > uint64(ref.Count) {
							sh.ownFlatGain += body - uint64(ref.Count)
						}
					}
				}
			}
		}
	}
	for i := range m.shares {
		sh := &m.shares[i]
		if sh.starved || sh.path == TimePath || m.w.isKey(sh.path) {
			continue
		}
		if sh.sharedValues == 0 && !sh.worthTrying() {
			continue
		}
		// A column that a merge found not worth sharing is looked at again
		// once there is twice as much of it.
		if tried := m.tried(sh.path); sh.sharedValues == 0 && sh.ownValues < 2*tried {
			m.w.noteTried(sh.path, tried)

			continue
		}
		if err := m.planPath(sh); err != nil {
			return err
		}
	}
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		for id, vals := range c.sharedVals {
			if vals > 0 && c.plans[id] == nil {
				if d, ok := c.part.Dictionary(uint32(id)); ok {
					d.advise()
				}
			}
		}
	}

	return nil
}

// tried returns the most values that the column at path had when a merge
// that wrote one of the parts being merged found it not worth sharing.
func (m *merger) tried(path string) uint64 {
	most := uint64(0)
	for _, c := range m.cursors {
		if c.done || c.part.tried == nil {
			continue
		}
		if id, ok := c.part.PathID(path); ok {
			most = max(most, c.part.tried[id])
		}
	}

	return most
}

// planPath plans the column at the path of sh, unless sharing it is not
// worth it.
func (m *merger) planPath(sh *pathShare) error {
	sp := sharedPlans.Get()
	installed := false
	defer func() {
		if !installed {
			sp.release()
		}
	}()
	sp.path, sp.merged, sp.fold = sh.path, true, 0
	sp.memory.budget = m.w.needMemory.budget
	if !sp.memory.take(int64(sp.pooled) + int64(unsafe.Sizeof(*sp))) {
		return nil
	}
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		id, ok := c.part.PathID(sh.path)
		if !ok {
			continue
		}
		// Merged shared columns carry codes instead of string payloads.
		// Keep the source summaries alongside the code translations.
		sp.fold = sp.fold.Intersect(c.part.TimeFold(id))
		if c.sharedVals[id] > 0 {
			d, ok := c.part.Dictionary(id)
			if !ok {
				return ErrCorrupt
			}
			// The plan keeps a copy of the needed codes after this cursor
			// returns to its pool. The dictionary walk and the last
			// distinct string may each hold an exception.
			walk := int64(unsafe.Sizeof(planSource{})+unsafe.Sizeof(planWalk{})) + int64(d.exceptLen) + maxDictStride
			if !sp.memory.take(8*int64(len(c.need[id])) + 2*walk) {
				return nil
			}
			d.advise()
			sp.addSource(c.part, d, c.sharedVals[id], c.need[id])
		}
	}
	ok := true
	var err error
	if sh.residualBlocks > 0 {
		sp.residual = true
		ok, err = m.gatherResidual(sp, sh)
		if ok && err == nil {
			if !sp.prepareCodes() {
				sp.starved = true

				return nil
			}
			ok, err = sp.number()
		}
		if err != nil || !ok || !sp.worthResidual(sh) {
			if err == nil && !sp.starved {
				m.w.noteTried(sh.path, sh.ownValues+sh.sharedValues)
			}

			return err
		}
	} else {
		dilution := false
		if sh.ownValues > 0 {
			ok, dilution, err = m.gather(sp, sh)
		}
		if ok && err == nil {
			if !sp.prepareCodes() {
				return nil
			}
			ok, err = sp.number()
		}
		if err != nil {
			return err
		}
		worthFull := ok && sp.worth(sh)
		if !worthFull && !sp.starved && sh.ownValues > 0 {
			// Full sharing failed (either during Pass 0 promising, >75% distinct,
			// packing, or worth). Try heavy-hitter (count >= 2) sharing with
			// per-block residuals when singleton dilution was the cause.
			if ok || (sp.set != nil && !dilution && sp.set.multiCount >= 2) {
				if sp.promoteMultiFromSet() && sp.prepareCodes() {
					if ok2, nerr := sp.number(); nerr != nil {
						return nerr
					} else if ok2 && sp.worthResidual(sh) {
						worthFull = true
					}
				}
			} else if dilution {
				// Release Pass 0's partial set & numbers before running the
				// bounded 2-bit Count-Min sketch gather.
				sp.resetGatherBuffers()
				sp.residual = true
				if rok, rerr := m.gatherResidual(sp, sh); rerr != nil {
					return rerr
				} else if rok && sp.prepareCodes() {
					if ok2, nerr := sp.number(); nerr != nil {
						return nerr
					} else if ok2 && sp.worthResidual(sh) {
						worthFull = true
					}
				}
			}
		}
		if !worthFull {
			if !sp.starved {
				m.w.noteTried(sh.path, sh.ownValues+sh.sharedValues)
			}

			return nil
		}
	}
	// Each output value has a code, a local number and at most
	// one source run. Don't allocate these until the plan pays.
	perBlock := 16 * int64(m.blockRows)
	blocks := int64(1)
	if m.minTail >= 2 {
		blocks = 2
	}
	if !sp.memory.take(blocks * perBlock) {
		return nil
	}
	sp.block = grow(sp.block, m.blockRows)[:0]
	sp.local = grow(sp.local, m.blockRows)[:0]
	sp.from = grow(sp.from, m.blockRows)[:0]
	m.w.setPlan(sp)
	installed = true
	m.activePlans = append(m.activePlans, sp)
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		if id, ok := c.part.PathID(sh.path); ok {
			c.plans[id], c.planSrc[id] = sp, sp.source(c.part)
		}
	}

	return nil
}

// markNeeded marks the codes that the block open in m.last holds in the
// column of ref as ones whose strings the merge needs.
func (c *mergeCursor) markNeeded(m *merger, sh *pathShare, ref *ColumnRef) error {
	d, ok := c.part.Dictionary(ref.PathID)
	if !ok {
		return ErrCorrupt
	}
	need := c.need[ref.PathID]
	if need == nil {
		if c.needs == len(c.needBufs) {
			c.needBufs = append(c.needBufs, nil)
		}
		words := vec.BitmapWords(d.codes)
		if !m.w.needMemory.take(8 * int64(max(words, cap(c.needBufs[c.needs])))) {
			sh.starved = true

			return nil
		}
		need = grow(c.needBufs[c.needs], words)
		clear(need)
		c.needBufs[c.needs], c.need[ref.PathID] = need, need
		c.needs++
	}
	var err error
	if c.part.readAhead != nil && ref.length >= minReadAhead {
		c.part.readAhead(m.last.start+int(ref.off), int(ref.length))
	}
	m.last.noAhead = c.part.readAhead != nil
	if ref.enc == encSharedResidual {
		var chunk []byte
		chunk, err = m.last.chunk(ref)
		m.last.noAhead = false
		if err != nil {
			return err
		}
		if ref.flags&flagSparse != 0 {
			if chunk, err = m.last.readColPresence(ref, chunk, ref.Count, &m.shareCol); err != nil {
				return err
			}
		}
		sentinel := uint32(d.codes)
		var ok bool
		m.shareCodes, _, ok = parseSharedResidualCodes(m.shareCodes, chunk, ref.Count, uint64(sentinel)+1)
		if !ok {
			return ErrCorrupt
		}
		for _, code := range m.shareCodes {
			if code < sentinel {
				need.Set(int(code))
			}
		}

		return nil
	}
	m.shareCodes, err = m.last.DecodeShared(ref, &m.shareCol, m.shareCodes)
	m.last.noAhead = false
	if err != nil {
		return err
	}
	for _, code := range m.shareCodes {
		need.Set(int(code))
	}

	return nil
}

// gather reads the strings that the blocks of the range store themselves at
// the path of sh into the set of sp, and reports whether it did: not when
// the first of them hardly repeat in a column that no part shares yet, nor
// when the merges under way hold all the memory they may for such sets.
// dilution is set when Pass 0 packed and saw repeats but failed promising
// because singletons diluted the full dictionary.
func (m *merger) gather(sp *sharedPlan, sh *pathShare) (ok, dilution bool, err error) {
	// take appends the entries of a block dictionary before replacing
	// them with the numbers of its rows. Count both at the peak.
	if sh.ownValues > uint64(math.MaxInt/4-sh.maxCount) {
		sp.starved = true

		return false, false, nil
	}
	n := int(sh.ownValues) + sh.maxCount
	// Allow for the blockKey -> offset map and sample statistics.
	need := 64 * int64(sh.ownBlocks)
	if n > cap(sp.numbers) {
		need += 4 * int64(n)
	}
	set := valueSets.Get()
	sp.set = set
	if !sp.memory.take(need + int64(set.retained()) + int64(unsafe.Sizeof(*set))) {
		sp.starved = true

		return false, false, nil
	}
	sp.numbers = grow(sp.numbers, n)[:0]
	sp.numbersAt = make(map[blockKey]int, sh.ownBlocks)
	introduce := len(sp.srcs) == 0
	col := &m.shareCol
	m.shareSeen = m.shareSeen[:0]
	const gatherAhead = 8
	for pass := 0; pass < 2; pass++ {
		m.gatherWork = m.gatherWork[:0]
		seq := 0
		for _, c := range m.cursors {
			if c.done {
				continue
			}
			id, ok := c.part.PathID(sh.path)
			if !ok {
				continue
			}
			for b := c.firstBlock; b < c.endBlock; b++ {
				if err := c.part.OpenBlock(b, &m.last); err != nil {
					return false, false, err
				}
				ref, ok := m.last.Column(id, vec.KindString)
				if !ok || ref.enc == encShared || ref.enc == encSharedResidual || ref.Count == 0 {
					continue
				}
				// One block in shareSample first, from all over the range.
				if seq++; ((seq-1)%shareSample == 0) != (pass == 0) {
					continue
				}
				m.gatherWork = append(m.gatherWork, gatherBlock{
					part: c.part, block: b, id: id,
					off: m.last.start + int(ref.off), length: int(ref.length),
				})
			}
		}
		for k := 0; k < min(gatherAhead, len(m.gatherWork)); k++ {
			gw := &m.gatherWork[k]
			if gw.part.readAhead != nil && gw.length >= minReadAhead {
				gw.part.readAhead(gw.off, gw.length)
			}
		}
		for k := range m.gatherWork {
			if next := k + gatherAhead; next < len(m.gatherWork) {
				gw := &m.gatherWork[next]
				if gw.part.readAhead != nil && gw.length >= minReadAhead {
					gw.part.readAhead(gw.off, gw.length)
				}
			}
			gw := &m.gatherWork[k]
			if err := gw.part.OpenBlock(gw.block, &m.last); err != nil {
				return false, false, err
			}
			ref, ok := m.last.Column(gw.id, vec.KindString)
			if !ok {
				return false, false, ErrCorrupt
			}
			m.last.noAhead = gw.part.readAhead != nil
			err := m.last.DecodeValues(ref, col)
			m.last.noAhead = false
			if err != nil {
				return false, false, err
			}
			if col.Layout != vec.Flat && col.DictLen() > ref.Count {
				return false, false, ErrCorrupt
			}
			if !sp.prepareValues(col, ref.Count) {
				sp.starved = true

				return false, false, nil
			}
			if !sp.take(gw.part, gw.block, col, ref.Count, &m.dictSeen) {
				return false, false, nil
			}
			if pass == 0 {
				m.shareSeen = append(m.shareSeen, [2]uint64{set.added, uint64(set.len())})
			}
		}
		if pass == 0 && introduce && set.added >= sharedTrialValues &&
			((set.added-uint64(set.len()))*shareRepeats < set.added || set.len() <= maxCounted) {
			return false, false, nil
		}
		if pass == 0 && introduce && set.len() > 0 {
			// Strings of many lengths, or of more symbols than pack, are not
			// worth reading the rest of.
			length, _ := set.stride()
			sp.stats.reset(length)
			for number := 0; number < set.len(); number++ {
				sp.stats.add(set.numbered(uint32(number)))
			}
			if !sp.layout.set(&sp.stats) {
				return false, false, nil
			}
			if !sp.promising(sh, m.shareSeen) {
				return false, true, nil
			}
		}
	}
	if introduce && (set.len() <= maxCounted || uint64(set.len())*sharedGain > sh.ownValues*(sharedGain-1)) {
		return false, false, nil
	}
	// seal builds order and rank (two uint32s) and radix sorts two
	// arrays of dictKey. It discards the largest keys before returning.
	old := int64(set.retained())
	n = set.len()
	var sortBytes int64
	if cap(set.order) < n {
		sortBytes += 4 * int64(n)
	}
	if cap(set.rank) < n {
		sortBytes += 4 * int64(n)
	}
	if cap(set.keys) < n {
		sortBytes += 16 * int64(n)
	}
	if cap(set.spare) < n {
		sortBytes += 16 * int64(n)
	}
	if !sp.memory.take(sortBytes) {
		sp.starved = true

		return false, false, nil
	}
	set.seal()
	sp.memory.release(old + sortBytes - int64(set.retained()))

	return true, false, nil
}

func (sp *sharedPlan) resetGatherBuffers() {
	if sp.set != nil {
		valueSets.Put(sp.set)
		sp.set = nil
	}
	sp.numbers = sp.numbers[:0]
	sp.numbersAt = nil
}

// promoteMultiFromSet converts a full-gather valueSet that failed worth due to
// singleton dilution into a heavy-hitter (count >= 2) residual plan in place.
func (sp *sharedPlan) promoteMultiFromSet() bool {
	if sp.set == nil || sp.set.multiCount < 2 {
		return false
	}
	set := sp.set
	var heavyVals, resVals, resBytes uint64
	for _, num := range sp.numbers {
		if int(num>>6) < len(set.multi) && set.multi.Get(int(num)) {
			heavyVals++
		} else {
			resVals++
			resBytes += uint64(len(set.numbered(num)))
		}
	}
	sp.numbers = sp.numbers[:0]
	sp.numbersAt = nil
	if heavyVals == 0 {
		return false
	}
	old := int64(set.retained())
	set.compactMulti()
	n := set.len()
	var sortBytes int64
	if cap(set.order) < n {
		sortBytes += 4 * int64(n)
	}
	if cap(set.rank) < n {
		sortBytes += 4 * int64(n)
	}
	if cap(set.keys) < n {
		sortBytes += 16 * int64(n)
	}
	if cap(set.spare) < n {
		sortBytes += 16 * int64(n)
	}
	if !sp.memory.take(sortBytes) {
		sp.starved = true

		return false
	}
	set.seal()
	sp.memory.release(old + sortBytes - int64(set.retained()))
	sp.residual = true
	sp.estHeavyVals, sp.estResVals, sp.estResBytes = heavyVals, resVals, resBytes

	return true
}

// gatherResidual scans all non-dictionary string values (own blocks and
// residual sub-chunks of encSharedResidual blocks) with a bounded 2-bit
// Count-Min sketch (<= 4 MiB) and admits exact count >= 2 heavy hitters into
// sp.set while counting remaining singletons for worthResidual.
func (m *merger) gatherResidual(sp *sharedPlan, sh *pathShare) (bool, error) {
	m.gatherWork = m.gatherWork[:0]
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		id, ok := c.part.PathID(sh.path)
		if !ok {
			continue
		}
		for b := c.firstBlock; b < c.endBlock; b++ {
			if err := c.part.OpenBlock(b, &m.last); err != nil {
				return false, err
			}
			ref, ok := m.last.Column(id, vec.KindString)
			if !ok || ref.enc == encShared || ref.Count == 0 {
				continue
			}
			m.gatherWork = append(m.gatherWork, gatherBlock{
				part: c.part, block: b, id: id,
				off: m.last.start + int(ref.off), length: int(ref.length),
				residual: ref.enc == encSharedResidual,
			})
		}
	}
	if len(m.gatherWork) == 0 {
		return len(sp.srcs) > 0, nil
	}

	estVals := sh.ownValues + uint64(sh.residualBlocks)*uint64(max(sh.maxCount/2, 1))
	skBytes := sketchBytesFor(estVals)
	if !sp.memory.take(int64(skBytes)) {
		sp.starved = true

		return false, nil
	}
	var sk heavySketch
	sk.reset(estVals)
	skHeld := true
	releaseSketch := func() {
		if skHeld {
			sk.words = nil
			sp.memory.release(int64(skBytes))
			skHeld = false
		}
	}
	defer releaseSketch()

	set := valueSets.Get()
	sp.set = set
	if !sp.memory.take(int64(set.retained()) + int64(unsafe.Sizeof(*set))) {
		sp.starved = true

		return false, nil
	}

	col := &m.shareCol
	var dictCounts []uint32
	const gatherAhead = 8
	var heavyVals, resVals, resBytes uint64

	for pass := 0; pass < 2; pass++ {
		for k := 0; k < min(gatherAhead, len(m.gatherWork)); k++ {
			gw := &m.gatherWork[k]
			if gw.part.readAhead != nil && gw.length >= minReadAhead {
				gw.part.readAhead(gw.off, gw.length)
			}
		}
		for k := range m.gatherWork {
			if next := k + gatherAhead; next < len(m.gatherWork) {
				gw := &m.gatherWork[next]
				if gw.part.readAhead != nil && gw.length >= minReadAhead {
					gw.part.readAhead(gw.off, gw.length)
				}
			}
			gw := &m.gatherWork[k]
			if err := gw.part.OpenBlock(gw.block, &m.last); err != nil {
				return false, err
			}
			ref, ok := m.last.Column(gw.id, vec.KindString)
			if !ok {
				return false, ErrCorrupt
			}
			m.last.noAhead = gw.part.readAhead != nil
			if gw.residual {
				chunk, err := m.last.chunk(ref)
				m.last.noAhead = false
				if err != nil {
					return false, err
				}
				if ref.flags&flagSparse != 0 {
					if chunk, err = m.last.readColPresence(ref, chunk, ref.Count, col); err != nil {
						return false, err
					}
				}
				codesLen, n := binary.Uvarint(chunk)
				if n <= 0 || codesLen > uint64(len(chunk)-n) {
					return false, ErrCorrupt
				}
				resCount, resLens, resData, err := decodeResidualSubChunk(chunk[n+int(codesLen):], ref.Count, m.last.d)
				if err != nil {
					return false, err
				}
				off := uint64(0)
				if pass == 0 {
					for r := 0; r < resCount; r++ {
						l := uint64(resLens[r])
						sk.add(resData[off : off+l])
						off += l
					}
				} else {
					for r := 0; r < resCount; r++ {
						l := uint64(resLens[r])
						val := resData[off : off+l]
						off += l
						if !sk.atLeast2(val) {
							resVals++
							resBytes += l

							continue
						}
						if !sp.reserveSetFor(1, int(l)) {
							sp.starved = true

							return false, nil
						}
						if _, ok := set.number(val); !ok {
							return false, nil
						}
						heavyVals++
					}
				}

				continue
			}

			err := m.last.DecodeValues(ref, col)
			m.last.noAhead = false
			if err != nil {
				return false, err
			}
			switch col.Layout {
			case vec.Flat:
				if pass == 0 {
					for i := 0; i < ref.Count; i++ {
						sk.add(col.Data[col.Offsets[i]:col.Offsets[i+1]])
					}
				} else {
					for i := 0; i < ref.Count; i++ {
						val := col.Data[col.Offsets[i]:col.Offsets[i+1]]
						if !sk.atLeast2(val) {
							resVals++
							resBytes += uint64(len(val))

							continue
						}
						if !sp.reserveSetFor(1, len(val)) {
							sp.starved = true

							return false, nil
						}
						if _, ok := set.number(val); !ok {
							return false, nil
						}
						heavyVals++
					}
				}
			case vec.Const:
				val := col.DictValue(0)
				if pass == 0 {
					if ref.Count >= 2 {
						sk.addAtLeast2(val)
					} else {
						sk.add(val)
					}
				} else if sk.atLeast2(val) {
					if !sp.reserveSetFor(1, len(val)) {
						sp.starved = true

						return false, nil
					}
					idx, ok := set.number(val)
					if !ok {
						return false, nil
					}
					if ref.Count >= 2 {
						set.markMulti(idx)
					}
					heavyVals += uint64(ref.Count)
				} else {
					resVals += uint64(ref.Count)
					resBytes += uint64(ref.Count) * uint64(len(val))
				}
			case vec.Dict:
				entries := col.DictLen()
				if entries > ref.Count {
					return false, ErrCorrupt
				}
				dictCounts = grow(dictCounts, entries)
				clear(dictCounts)
				for i := 0; i < ref.Count; i++ {
					dictCounts[col.Code(i)]++
				}
				if pass == 0 {
					for e := 0; e < entries; e++ {
						cnt := dictCounts[e]
						if cnt == 0 {
							continue
						}
						val := col.DictValue(e)
						if cnt >= 2 {
							sk.addAtLeast2(val)
						} else {
							sk.add(val)
						}
					}
				} else {
					for e := 0; e < entries; e++ {
						cnt := dictCounts[e]
						if cnt == 0 {
							continue
						}
						val := col.DictValue(e)
						if !sk.atLeast2(val) {
							resVals += uint64(cnt)
							resBytes += uint64(cnt) * uint64(len(val))

							continue
						}
						if !sp.reserveSetFor(1, len(val)) {
							sp.starved = true

							return false, nil
						}
						idx, ok := set.number(val)
						if !ok {
							return false, nil
						}
						if cnt >= 2 {
							set.markMulti(idx)
						}
						heavyVals += uint64(cnt)
					}
				}
			}
		}
	}
	releaseSketch()

	// Prune sketch false positives (entries that appeared only once).
	if set.multiCount < set.len() {
		for i := 0; i < set.len(); i++ {
			if i>>6 >= len(set.multi) || !set.multi.Get(i) {
				if heavyVals > 0 {
					heavyVals--
				}
				resVals++
				resBytes += uint64(len(set.numbered(uint32(i))))
			}
		}
		set.compactMulti()
	}
	sp.estHeavyVals, sp.estResVals, sp.estResBytes = heavyVals, resVals, resBytes

	if set.len() == 0 {
		valueSets.Put(set)
		sp.set = nil

		return len(sp.srcs) > 0, nil
	}
	old := int64(set.retained())
	n := set.len()
	var sortBytes int64
	if cap(set.order) < n {
		sortBytes += 4 * int64(n)
	}
	if cap(set.rank) < n {
		sortBytes += 4 * int64(n)
	}
	if cap(set.keys) < n {
		sortBytes += 16 * int64(n)
	}
	if cap(set.spare) < n {
		sortBytes += 16 * int64(n)
	}
	if !sp.memory.take(sortBytes) {
		sp.starved = true

		return false, nil
	}
	set.seal()
	sp.memory.release(old + sortBytes - int64(set.retained()))

	return true, nil
}

func (sp *sharedPlan) reserveSetFor(addEntries, addBytes int) bool {
	set := sp.set
	n, size := set.len()+addEntries, len(set.data)+addBytes
	if cap(set.ends) >= n && cap(set.data) >= size && 2*n <= len(set.slots) {
		return true
	}
	if cap(set.ends) < n {
		n = max(n, cap(set.ends)+cap(set.ends)/2, 1024)
	}
	if cap(set.data) < size {
		size = max(size, cap(set.data)+cap(set.data)/2, 32<<10)
	}

	return set.reserve(n, size, &sp.memory)
}

// prepareValues reserves for one block assuming every entry is new. Check
// growth once here so that looking up a string needs no budget operations.
func (sp *sharedPlan) prepareValues(col *vec.Column, count int) bool {
	if col.Layout != vec.Flat {
		count = col.DictLen()
	}
	set := sp.set
	n, size := set.len()+count, len(set.data)+len(col.Data)
	if cap(set.ends) < n {
		n = max(n, cap(set.ends)+cap(set.ends)/2)
	}
	if cap(set.data) < size {
		size = max(size, cap(set.data)+cap(set.data)/2)
	}

	return set.reserve(n, size, &sp.memory)
}

// prepareCodes reserves the used-code bitmap and any code maps in number.
// A set without other sources uses its sorted positions as codes.
func (sp *sharedPlan) prepareCodes() bool {
	var entries, maps int64
	for i := 0; i < sp.sources(); i++ {
		n := int64(sp.entries(i))
		entries += n
		if len(sp.srcs) != 0 {
			// Dense codes take four bytes. A monotone map needs at
			// most 31 low bits, three high bits and a mark per 64
			// codes, plus the partial words of its three vectors.
			maps += 5*n + 40
		}
	}

	return sp.memory.take(maps + 8*((entries+63)/64))
}

// promising reports whether the strings read first, whose numbers of values
// and of distinct strings after each block seen holds, leave it likely that
// sharing the column is worth it: whether, with the repeats growing over all
// the values as they grew from the first half of those read to all of them,
// and no slower than the values where that cannot be told, the dictionary
// and the codes come to within a quarter of what they must be.
func (sp *sharedPlan) promising(sh *pathShare, seen [][2]uint64) bool {
	if len(seen) == 0 {
		return true
	}
	last := seen[len(seen)-1]
	values, distinct := float64(last[0]), float64(last[1])
	if values < sharedTrialValues {
		return true
	}
	repeats, growth := 1-distinct/values, 1.0
	for _, at := range seen {
		// The first block read by which half of the values were.
		if 2*at[0] >= last[0] {
			if early := 1 - float64(at[1])/float64(at[0]); at[0] < last[0] && early > 0 && repeats > 0 {
				growth = min(max(math.Log(repeats/early)/math.Log(values/float64(at[0])), 0), 1)
			}

			break
		}
	}
	all := float64(sh.ownValues)
	strings := max(all*(1-min(1, repeats*math.Pow(all/values, growth))), distinct)
	entry := float64(sp.layout.bits) / 8
	if sp.layout.lead == dictLeadCompact {
		entry += 0.25
	}
	codeBits := bits.Len64(max(uint64(math.Ceil(strings)), 2) - 1)
	room := float64(sh.ownBytes)*(sharedGain-1)/sharedGain - all*float64(codeBits)/8

	return strings*entry <= room*1.25
}

// worth reports whether the dictionary of the plan and the codes of the
// values that sh counts take less than the chunks that the blocks would
// hold on their own, by one part in sharedGain when some of the blocks do
// hold such chunks. What the values that are codes already would take in
// chunks of their own is what the writers of their parts took them to take,
// by the share of the values of each part that the merge reads.
func (sp *sharedPlan) worth(sh *pathShare) bool {
	flat := float64(sh.ownBytes)
	for i := range sp.srcs {
		s := &sp.srcs[i]
		flat += float64(s.dict.flat) * min(1, float64(s.values)/float64(max(s.dict.values, 1)))
	}
	values, codes := sh.ownValues+sh.sharedValues, uint64(sp.codes)
	shared := float64(sp.layout.size(codes, sp.stats.others, sp.stats.otherBytes, codes) +
		values*uint64(bits.Len(uint(sp.codes-1)))/8 + 4*(values/defaultBlockRows+1))
	sp.planned, sp.flat = values, uint64(flat)
	if sh.ownValues == 0 {
		return shared <= flat
	}

	return shared*sharedGain <= flat*(sharedGain-1)
}

// worthResidual reports whether a heavy-hitter part dictionary plus per-block
// residual sub-chunks beats storing the column in single-block forms.
func (sp *sharedPlan) worthResidual(sh *pathShare) bool {
	flat := float64(sh.ownBytes)
	for i := range sp.srcs {
		s := &sp.srcs[i]
		flat += float64(s.dict.flat) * min(1, float64(s.values)/float64(max(s.dict.values, 1)))
	}
	values, codes := sh.ownValues+sh.sharedValues, uint64(sp.codes)
	dictBytes := sp.layout.size(codes, sp.stats.others, sp.stats.otherBytes, codes)
	codeBits := uint64(bits.Len(uint(sp.codes)))
	codesBytes := values*codeBits/8 + 8*(values/defaultBlockRows+1)
	resEst := uint64(0)
	if sp.estResVals > 0 {
		if sp.estResBytes < minCompressSize {
			resEst = sp.estResBytes
		} else {
			ratio := 0.5
			if sp.layout.stride > 0 && sp.layout.bits > 0 {
				ratio = max(float64(sp.layout.bits)/float64(sp.layout.stride*8), 0.35)
			}
			resEst = uint64(float64(sp.estResBytes) * ratio)
		}
		resEst += sp.estResVals / 8
	}
	shared := float64(dictBytes + codesBytes + resEst)
	sp.planned, sp.flat = values, uint64(flat)
	if sh.ownValues == 0 {
		return shared <= flat
	}

	return shared*sharedGain <= flat*(sharedGain-1)
}

// decodeShared reads column j of the cursor's block, which the output
// shares with plan sp, as the codes of that plan: from the codes of the
// block where it stores codes, without reading a string, and otherwise from
// its strings. The column then holds only the presence of its values.
func (c *mergeCursor) decodeShared(j int, sp *sharedPlan) (*sharedBuf, error) {
	ref, col := &c.refs[j], c.cols[j]
	for len(c.sbufs) <= j {
		c.sbufs = append(c.sbufs, sharedBuf{})
	}
	sb := &c.sbufs[j]
	sb.plan = sp
	sb.mixed = false
	sb.resData = sb.resData[:0]
	sb.resOffs = sb.resOffs[:0]
	if ref.enc == encShared {
		col.release()
		var err error
		if sb.codes, err = c.blk.DecodeShared(ref, &col.Column, sb.codes); err != nil {
			return nil, err
		}
		sb.locals = grow(sb.locals, ref.Count)
		if sb.src = c.planSrc[ref.PathID]; sb.src < 0 {
			return nil, ErrCorrupt
		}

		return sb, sp.fromDict(sb.src, sb.codes, sb.locals)
	}
	if ref.enc == encSharedResidual {
		col.release()
		d, ok := c.part.Dictionary(ref.PathID)
		if !ok {
			return nil, ErrCorrupt
		}
		srcIdx := c.planSrc[ref.PathID]
		if srcIdx < 0 {
			return nil, ErrCorrupt
		}
		chunk, err := c.blk.chunk(ref)
		if err != nil {
			return nil, err
		}
		col.Kind, col.Rows, col.Layout, col.Valid = ref.Kind, c.blk.Rows, vec.Flat, nil
		if ref.flags&flagSparse != 0 {
			if chunk, err = c.blk.readColPresence(ref, chunk, ref.Count, &col.Column); err != nil {
				return nil, err
			}
		}
		srcSent := uint32(d.codes)
		var resBytes []byte
		if sb.codes, resBytes, ok = parseSharedResidualCodes(sb.codes, chunk, ref.Count, uint64(srcSent)+1); !ok {
			return nil, ErrCorrupt
		}
		resCount, resLens, resData, err := decodeResidualSubChunk(resBytes, ref.Count, c.blk.d)
		if err != nil {
			return nil, err
		}
		sb.locals = grow(sb.locals, ref.Count)
		sb.srcs = grow(sb.srcs, ref.Count)
		sb.mixed = true
		s := &sp.srcs[srcIdx]
		holes := d.liveLen != 0
		if holes && !d.checkedLive() {
			return nil, ErrCorrupt
		}
		sentinel := uint32(sp.codes)
		sb.resOffs = append(sb.resOffs[:0], 0)
		resOrd, resOff := 0, uint64(0)
		for k, code := range sb.codes {
			if code != srcSent {
				at, good := int(code), int(code) < d.stored
				if holes {
					at, good = int(code), int(code) < d.codes
					if good {
						at, good = d.rank(code)
					}
				}
				if !good {
					return nil, ErrCorrupt
				}
				sb.codes[k], sb.locals[k], sb.srcs[k] = s.codes.get(at), uint32(at), srcIdx

				continue
			}
			if resOrd >= resCount {
				return nil, ErrCorrupt
			}
			l := uint64(resLens[resOrd])
			val := resData[resOff : resOff+l]
			resOff += l
			resOrd++
			mc, msrc, mloc, promoted, lerr := sp.lookupResidual(val, srcIdx)
			if lerr != nil {
				return nil, lerr
			}
			if promoted {
				sb.codes[k], sb.locals[k], sb.srcs[k] = mc, mloc, msrc
			} else {
				rIdx := uint32(len(sb.resOffs) - 1)
				sb.resData = append(sb.resData, val...)
				sb.resOffs = append(sb.resOffs, uint32(len(sb.resData)))
				sb.codes[k], sb.locals[k], sb.srcs[k] = sentinel, rIdx, -1
			}
		}
		if resOrd != resCount {
			return nil, ErrCorrupt
		}

		return sb, nil
	}
	if !sp.residual {
		// The strings of the block were read into the set of the plan, which
		// kept the number of each.
		at, ok := sp.numbersAt[blockKey{c.part, c.block}]
		if !ok || at+ref.Count > len(sp.numbers) {
			return nil, errShared
		}
		col.release()
		if err := c.blk.DecodePresence(ref, &col.Column); err != nil {
			return nil, err
		}
		sb.codes, sb.locals, sb.src = grow(sb.codes, ref.Count), grow(sb.locals, ref.Count), int32(len(sp.srcs))
		sp.fromNumbers(sp.numbers[at:at+ref.Count], sb.codes, sb.locals)

		return sb, nil
	}
	// Heavy-hitter plan decoding an encFlat/encDict/encConst/encTimed block.
	if err := c.blk.DecodeValues(ref, &col.Column); err != nil {
		return nil, err
	}
	sb.codes = grow(sb.codes, ref.Count)
	sb.locals = grow(sb.locals, ref.Count)
	sb.srcs = grow(sb.srcs, ref.Count)
	sb.mixed = true
	sb.resOffs = append(sb.resOffs[:0], 0)
	sentinel := uint32(sp.codes)
	if col.Layout == vec.Flat {
		for k := 0; k < ref.Count; k++ {
			val := col.Data[col.Offsets[k]:col.Offsets[k+1]]
			mc, msrc, mloc, promoted, lerr := sp.lookupResidual(val, -1)
			if lerr != nil {
				return nil, lerr
			}
			if promoted {
				sb.codes[k], sb.locals[k], sb.srcs[k] = mc, mloc, msrc
			} else {
				rIdx := uint32(len(sb.resOffs) - 1)
				sb.resData = append(sb.resData, val...)
				sb.resOffs = append(sb.resOffs, uint32(len(sb.resData)))
				sb.codes[k], sb.locals[k], sb.srcs[k] = sentinel, rIdx, -1
			}
		}
	} else {
		entries := col.DictLen()
		type entryMap struct {
			code  uint32
			local uint32
			src   int32
			ok    bool
		}
		mapped := make([]entryMap, entries)
		for e := 0; e < entries; e++ {
			mc, msrc, mloc, promoted, lerr := sp.lookupResidual(col.DictValue(e), -1)
			if lerr != nil {
				return nil, lerr
			}
			mapped[e] = entryMap{code: mc, local: mloc, src: msrc, ok: promoted}
		}
		for k := 0; k < ref.Count; k++ {
			e := 0
			if col.Layout == vec.Dict {
				e = col.Code(k)
			}
			em := mapped[e]
			if em.ok {
				sb.codes[k], sb.locals[k], sb.srcs[k] = em.code, em.local, em.src
			} else {
				val := col.DictValue(e)
				rIdx := uint32(len(sb.resOffs) - 1)
				sb.resData = append(sb.resData, val...)
				sb.resOffs = append(sb.resOffs, uint32(len(sb.resData)))
				sb.codes[k], sb.locals[k], sb.srcs[k] = sentinel, rIdx, -1
			}
		}
	}

	return sb, nil
}

// take adds the count values of col, the strings of block b of the part
// src, decoded by value, to the set of the plan and notes the number of
// each; it reports whether the set had room.
func (sp *sharedPlan) take(src *Part, b int, col *vec.Column, count int, seenBuf *[]uint8) bool {
	sp.numbersAt[blockKey{src, b}] = len(sp.numbers)
	set := sp.set
	if col.Layout == vec.Flat {
		for i := 0; i < count; i++ {
			number, ok := set.number(col.Data[col.Offsets[i]:col.Offsets[i+1]])
			if !ok {
				return false
			}
			sp.numbers = append(sp.numbers, number)
		}

		return true
	}
	// The entries of a dictionary are all the strings there are: each is
	// looked up once, and the values take the numbers of their entries.
	entries := col.DictLen()
	at := len(sp.numbers)
	for e := 0; e < entries; e++ {
		number, ok := set.number(col.DictValue(e))
		if !ok {
			return false
		}
		sp.numbers = append(sp.numbers, number)
	}
	if col.Layout == vec.Const {
		if count >= 2 {
			set.markMulti(sp.numbers[at])
		}
		num := sp.numbers[at]
		for i := 0; i < count; i++ {
			sp.numbers = append(sp.numbers, num)
		}
	} else {
		seen := grow(*seenBuf, entries)
		clear(seen)
		*seenBuf = seen
		for i := 0; i < count; i++ {
			code := col.Code(i)
			num := sp.numbers[at+code]
			if seen[code] == 1 {
				set.markMulti(num)
				seen[code] = 2
			} else if seen[code] == 0 {
				seen[code] = 1
			}
			sp.numbers = append(sp.numbers, num)
		}
	}
	sp.numbers = sp.numbers[:at+copy(sp.numbers[at:], sp.numbers[at+entries:])]
	set.added += uint64(count - entries)

	return true
}
