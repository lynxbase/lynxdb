package part

import (
	"math"
	"math/bits"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// pathShare is what the blocks that a merge reads hold as strings at one
// path: the chunks and values of the blocks that store the strings
// themselves, and the values of those that store codes.
type pathShare struct {
	path                              string
	ownBytes, ownValues, sharedValues uint64
	ownBlocks, maxCount               int
	starved                           bool
}

// sharedBuf holds a column of a merge cursor's block that the output
// shares: for every value, the code that the plan gives it and the number
// of its string in source src of the plan, among the stored strings of a
// dictionary or as the set numbered it.
type sharedBuf struct {
	plan          *sharedPlan
	src           int32
	codes, locals []uint32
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
				if ref.enc == encShared {
					sh.sharedValues += uint64(ref.Count)
					c.sharedVals[ref.PathID] += uint64(ref.Count)
					if !whole && !sh.starved {
						if err := c.markNeeded(m, sh, ref); err != nil {
							return err
						}
					}
				} else {
					sh.ownBytes += uint64(ref.length)
					sh.ownValues += uint64(ref.Count)
					sh.ownBlocks++
					sh.maxCount = max(sh.maxCount, ref.Count)
				}
			}
		}
	}
	for i := range m.shares {
		sh := &m.shares[i]
		if sh.starved || sh.path == TimePath || m.w.isKey(sh.path) {
			continue
		}
		// Chunks of a few bytes a value are timed or of few values, which
		// codes do not beat.
		if sh.sharedValues == 0 && (sh.ownValues < minSharedValues || sh.ownBytes < minFlatBytes || sh.ownBytes < minFlatValue*sh.ownValues) {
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
	sp.path, sp.merged = sh.path, true
	sp.memory.budget = m.w.needMemory.budget
	if !sp.memory.take(int64(sp.pooled) + int64(unsafe.Sizeof(*sp))) {
		return nil
	}
	for _, c := range m.cursors {
		if c.done {
			continue
		}
		if id, ok := c.part.PathID(sh.path); ok && c.sharedVals[id] > 0 {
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
	if sh.ownValues > 0 {
		ok, err = m.gather(sp, sh)
	}
	if ok && err == nil {
		if !sp.prepareCodes() {
			return nil
		}
		ok, err = sp.number()
	}
	if err != nil || !ok || !sp.worth(sh) {
		if err == nil && !sp.starved {
			m.w.noteTried(sh.path, sh.ownValues+sh.sharedValues)
		}
		return err
	}
	// Each output value has a code, a local number and at most
	// one source run. Don't allocate these until the plan pays.
	if !sp.memory.take(16 * int64(m.blockRows)) {
		return nil
	}
	sp.block = grow(sp.block, m.blockRows)[:0]
	sp.local = grow(sp.local, m.blockRows)[:0]
	sp.from = grow(sp.from, m.blockRows)[:0]
	m.w.setPlan(sp)
	installed = true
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
func (m *merger) gather(sp *sharedPlan, sh *pathShare) (bool, error) {
	// take appends the entries of a block dictionary before replacing
	// them with the numbers of its rows. Count both at the peak.
	if sh.ownValues > uint64(math.MaxInt/4-sh.maxCount) {
		sp.starved = true

		return false, nil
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

		return false, nil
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
					return false, err
				}
				ref, ok := m.last.Column(id, vec.KindString)
				if !ok || ref.enc == encShared || ref.Count == 0 {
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
				return false, err
			}
			ref, ok := m.last.Column(gw.id, vec.KindString)
			if !ok {
				return false, ErrCorrupt
			}
			m.last.noAhead = gw.part.readAhead != nil
			err := m.last.DecodeValues(ref, col)
			m.last.noAhead = false
			if err != nil {
				return false, err
			}
			if col.Layout != vec.Flat && col.DictLen() > ref.Count {
				return false, ErrCorrupt
			}
			if !sp.prepareValues(col, ref.Count) {
				sp.starved = true

				return false, nil
			}
			if !sp.take(gw.part, gw.block, col, ref.Count) {
				return false, nil
			}
			if pass == 0 {
				m.shareSeen = append(m.shareSeen, [2]uint64{set.added, uint64(set.len())})
			}
		}
		if pass == 0 && introduce && set.added >= sharedTrialValues &&
			((set.added-uint64(set.len()))*shareRepeats < set.added || set.len() <= maxCounted) {
			return false, nil
		}
		if pass == 0 && introduce && set.len() > 0 {
			// Strings of many lengths, or of more symbols than pack, are not
			// worth reading the rest of.
			length, _ := set.stride()
			sp.stats.reset(length)
			for number := 0; number < set.len(); number++ {
				sp.stats.add(set.numbered(uint32(number)))
			}
			if !sp.layout.set(&sp.stats) || !sp.promising(sh, m.shareSeen) {
				return false, nil
			}
		}
	}
	if introduce && uint64(set.len())*sharedGain > sh.ownValues*(sharedGain-1) {
		return false, nil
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

		return false, nil
	}
	set.seal()
	sp.memory.release(old + sortBytes - int64(set.retained()))

	return true, nil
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
	entry := float64(sp.layout.bits+sp.layout.lead) / 8
	room := float64(sh.ownBytes)*(sharedGain-1)/sharedGain - all*float64(bits.Len64(sh.ownValues))/8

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

// take adds the count values of col, the strings of block b of the part
// src, decoded by value, to the set of the plan and notes the number of
// each; it reports whether the set had room.
func (sp *sharedPlan) take(src *Part, b int, col *vec.Column, count int) bool {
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
	for i := 0; i < count; i++ {
		code := 0
		if col.Layout == vec.Dict {
			code = col.Code(i)
		}
		sp.numbers = append(sp.numbers, sp.numbers[at+code])
	}
	sp.numbers = sp.numbers[:at+copy(sp.numbers[at:], sp.numbers[at+entries:])]
	set.added += uint64(count - entries)

	return true
}
