package part

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// partWordCountsVersion is the format version byte of SEC_PART_WORD_COUNTS.
	partWordCountsVersion = 1
	// minPartWordCountBlocks skips emitting SEC_PART_WORD_COUNTS for tiny parts
	// where per-block directory scans already touch at most a few blocks.
	minPartWordCountBlocks = 4
	// maxPwcTracked bounds per-column in-memory distinct words accumulated while
	// writing a part, keeping writer RAM bounded on high-cardinality log corpora.
	maxPwcTracked = 16384
	// maxPartWordCountWords caps exact words serialized per column in
	// SEC_PART_WORD_COUNTS. Excess words fold into the column's UnlistedSummary.
	maxPartWordCountWords = 8192
	// footerWordCountsZstdMin is the raw byte threshold for Zstd-compressing
	// SEC_PART_WORD_COUNTS in the TLV footer.
	footerWordCountsZstdMin = 1024
	// pwcMaxFloorBytes is the minimum compressed byte budget for
	// SEC_PART_WORD_COUNTS so small parts keep the section while large parts
	// (>= 128 MiB) cap it at 0.1% (1/1024) of part bytes.
	pwcMaxFloorBytes = 128 << 10

	pwcFlagComplete  byte = 1 << 0
	pwcFlagAllASCII  byte = 1 << 1
	pwcFlagSummaryV2 byte = 1 << 2
)

// Merge folds all unlisted words summarized by other into s.
func (s *UnlistedSummary) Merge(other *UnlistedSummary) {
	s.orFrom(other)
}

// MayMatchExact reports whether any unlisted word summarized by s may equal
// the folded bytes of word. It has zero false negatives, including on legacy
// 80-byte summaries whose lastChar and trigram3 fields default to all-ones.
func (s *UnlistedSummary) MayMatchExact(word []byte) bool {
	n := len(word)
	if n == 0 {
		return false
	}
	if s.saturated {
		return true
	}
	if s.lenMask&(uint64(1)<<uint(min(n-1, 63))) == 0 {
		return false
	}
	if s.pos0&summaryCharMask[word[0]] == 0 || s.lastChar&summaryCharMask[word[n-1]] == 0 {
		return false
	}
	if n >= 2 {
		if s.pos1&summaryCharMask[word[1]] == 0 || s.prefix2&(uint64(1)<<summaryPrefix2Bit(word)) == 0 {
			return false
		}
	}
	if n >= 3 {
		if s.pos2&summaryCharMask[word[2]] == 0 {
			return false
		}
		b := summaryPrefix3Bit(word)
		if s.prefix3[b>>6]&(uint64(1)<<(b&63)) == 0 {
			return false
		}
	}
	if n >= 4 {
		b := summaryPrefix4Bit(word)
		if s.prefix4[b>>6]&(uint64(1)<<(b&63)) == 0 {
			return false
		}
	}
	if !s.hasAllChars(word) || !s.hasAllTrigrams(word) {
		return false
	}
	if s.hasV2 && bytesRequireNonHex(word) {
		if s.nhLenMask&(uint64(1)<<uint(min(n-1, 63))) == 0 {
			return false
		}
		if !s.nhMayMatchPrefix(word) || !s.nhMayMatchSuffix(word) {
			return false
		}
	}

	return true
}

type pwcEntry struct {
	word     string
	rows     uint64
	lastSeen uint32
	exact    bool
}

type pwcColBuilder struct {
	idx            map[string]uint32
	entries        []pwcEntry
	unlisted       UnlistedSummary
	priorUncertain UnlistedSummary
	hasUnlisted    bool
	hasPrior       bool
	allASCII       bool
	sawWordIndex   bool
	colRows        uint64
	copiedEpoch    uint32
	disqualified   bool
	initialized    bool
}

type pwcSnapEntry struct {
	off  uint32
	n    uint8
	rows uint32
}

type pwcSnapCol struct {
	pathID      uint32
	colRows     uint64
	from        int
	to          int
	overflow    UnlistedSummary
	hasOverflow bool
}

type pwcBuffers struct {
	cols        []pwcColBuilder
	coveredGen  []uint32
	snapWords   []byte
	snapEntries []pwcSnapEntry
	snapCols    []pwcSnapCol
	smallFold   []byte
	smallHashes []uint64
	smallSpans  []uint32
	smallSeen   map[string]struct{}
	valCounts   map[string]uint32
	valOrder    []int
}

func (b *pwcBuffers) reset() {
	for i := range b.cols {
		c := &b.cols[i]
		if c.idx != nil {
			clear(c.idx)
		}
		clear(c.entries)
		c.entries = c.entries[:0]
		c.unlisted = UnlistedSummary{}
		c.priorUncertain = UnlistedSummary{}
		c.hasUnlisted = false
		c.hasPrior = false
		c.allASCII = false
		c.sawWordIndex = false
		c.colRows = 0
		c.copiedEpoch = 0
		c.disqualified = false
		c.initialized = false
	}
	b.cols = b.cols[:0]
	clear(b.coveredGen)
	b.coveredGen = b.coveredGen[:0]
	b.resetSnap()
	b.smallFold = b.smallFold[:0]
	b.smallHashes = b.smallHashes[:0]
	b.smallSpans = b.smallSpans[:0]
	if b.smallSeen != nil {
		clear(b.smallSeen)
	}
	if b.valCounts != nil {
		clear(b.valCounts)
	}
	b.valOrder = b.valOrder[:0]
}

func (b *pwcBuffers) resetSnap() {
	b.snapWords = b.snapWords[:0]
	b.snapEntries = b.snapEntries[:0]
	b.snapCols = b.snapCols[:0]
}

func (b *pwcBuffers) held() int {
	n := cap(b.snapWords) + 12*cap(b.snapEntries) + 160*cap(b.snapCols) + 4*cap(b.coveredGen) +
		cap(b.smallFold) + 8*cap(b.smallHashes) + 4*cap(b.smallSpans) + 8*cap(b.valOrder)
	for i := range b.cols {
		n += 32 * cap(b.cols[i].entries)
	}

	return n
}

func (w *Writer) pwcCol(pathID uint32) *pwcColBuilder {
	for len(w.pwc.cols) <= int(pathID) {
		w.pwc.cols = append(w.pwc.cols, pwcColBuilder{})
	}

	return &w.pwc.cols[pathID]
}

func (w *Writer) pwcMarkCovered(pathID uint32, gen uint32) {
	for len(w.pwc.coveredGen) <= int(pathID) {
		w.pwc.coveredGen = append(w.pwc.coveredGen, 0)
	}
	w.pwc.coveredGen[pathID] = gen
}

func (w *Writer) pwcIsCovered(pathID uint32, gen uint32) bool {
	return int(pathID) < len(w.pwc.coveredGen) && w.pwc.coveredGen[pathID] == gen
}

func (w *Writer) pwcDisqualify(pathID uint32) {
	c := w.pwcCol(pathID)
	if c.disqualified {
		return
	}
	c.disqualified = true
	if c.idx != nil {
		clear(c.idx)
	}
	clear(c.entries)
	c.entries = c.entries[:0]
}

func (c *pwcColBuilder) initIfNeeded() {
	if c.initialized {
		return
	}
	c.initialized = true
	c.allASCII = true
	if c.idx == nil {
		c.idx = make(map[string]uint32, 256)
	}
}

func (c *pwcColBuilder) addWord(word []byte, rows uint64, ep uint32) {
	if len(word) == 0 || rows == 0 {
		return
	}
	if c.allASCII && hasNonASCII(word) {
		c.allASCII = false
	}
	if pos, ok := c.idx[string(word)]; ok {
		e := &c.entries[pos]
		if e.exact {
			e.rows += rows
			e.lastSeen = ep
		}

		return
	}
	if c.hasPrior && c.priorUncertain.MayMatchExact(word) {
		c.unlisted.Add(word)
		c.hasUnlisted = true

		return
	}
	if len(c.entries) >= maxPwcTracked/2 && rows == 1 && wordHasDigit(word) {
		c.unlisted.Add(word)
		c.hasUnlisted = true
		c.priorUncertain.Add(word)
		c.hasPrior = true

		return
	}
	if len(c.entries) >= maxPwcTracked {
		c.evictHalf()
		if c.hasPrior && c.priorUncertain.MayMatchExact(word) {
			c.unlisted.Add(word)
			c.hasUnlisted = true

			return
		}
	}
	s := string(word)
	c.idx[s] = uint32(len(c.entries))
	c.entries = append(c.entries, pwcEntry{
		word:     s,
		rows:     rows,
		lastSeen: ep,
		exact:    true,
	})
}

func (c *pwcColBuilder) evictHalf() {
	// Keep non-digit words and higher-frequency entries; fold evicted and
	// non-exact entries into both unlisted and priorUncertain so future
	// re-appearances of evicted words never re-enter as exact.
	order := make([]int, 0, len(c.entries))
	for i := range c.entries {
		if !c.entries[i].exact {
			w := []byte(c.entries[i].word)
			c.unlisted.Add(w)
			c.hasUnlisted = true
			c.priorUncertain.Add(w)
			c.hasPrior = true

			continue
		}
		order = append(order, i)
	}
	slices.SortFunc(order, func(a, b int) int {
		ea, eb := &c.entries[a], &c.entries[b]
		da, db := wordHasDigit([]byte(ea.word)), wordHasDigit([]byte(eb.word))
		if da != db {
			if !da {
				return -1
			}

			return 1
		}
		if ea.rows != eb.rows {
			return cmp.Compare(eb.rows, ea.rows)
		}

		return cmp.Compare(ea.word, eb.word)
	})
	keep := min(len(order), maxPwcTracked/2)
	for _, i := range order[keep:] {
		w := []byte(c.entries[i].word)
		c.unlisted.Add(w)
		c.hasUnlisted = true
		c.priorUncertain.Add(w)
		c.hasPrior = true
	}
	kept := make([]pwcEntry, keep)
	clear(c.idx)
	for j, i := range order[:keep] {
		kept[j] = c.entries[i]
		c.idx[kept[j].word] = uint32(j)
	}
	clear(c.entries)
	c.entries = append(c.entries[:0], kept...)
}

// observeFreshWordCounts records exact pre-budgeted word row counts from
// columnIndex right after countTokens(c).
func (w *Writer) observeFreshWordCounts(pathID uint32, c *indexColumn) {
	if w.opts.NoWordIndex || w.opts.NoTokenFilter || w.noWords[pathID] {
		return
	}
	ix := &w.ix
	if w.parallelCol {
		from := len(w.pwc.snapEntries)
		n := c.keysTo - c.keysFrom
		for i := range n {
			r := &ix.reps[c.keysFrom+i]
			if r.unlisted || ix.tokens[i].rows == 0 {
				continue
			}
			off := uint32(len(w.pwc.snapWords))
			w.pwc.snapWords = append(w.pwc.snapWords, ix.words[r.at:r.at+uint32(r.n)]...)
			w.pwc.snapEntries = append(w.pwc.snapEntries, pwcSnapEntry{
				off:  off,
				n:    r.n,
				rows: ix.tokens[i].rows,
			})
		}
		w.pwc.snapCols = append(w.pwc.snapCols, pwcSnapCol{
			pathID:      pathID,
			colRows:     uint64(c.col.Count),
			from:        from,
			to:          len(w.pwc.snapEntries),
			overflow:    c.overflow,
			hasOverflow: c.hasOverflow,
		})

		return
	}

	gen := uint32(len(w.index)/indexEntrySize) + 1
	w.pwcMarkCovered(pathID, gen)
	col := w.pwcCol(pathID)
	if col.disqualified {
		return
	}
	col.initIfNeeded()
	col.sawWordIndex = true
	col.colRows += uint64(c.col.Count)
	if c.hasOverflow {
		col.unlisted.Merge(&c.overflow)
		col.hasUnlisted = true
		col.priorUncertain.Merge(&c.overflow)
		col.hasPrior = true
		if !c.overflow.AllASCII() {
			col.allASCII = false
		}
	}
	n := c.keysTo - c.keysFrom
	for i := range n {
		r := &ix.reps[c.keysFrom+i]
		if r.unlisted || ix.tokens[i].rows == 0 {
			continue
		}
		col.addWord(ix.words[r.at:r.at+uint32(r.n)], uint64(ix.tokens[i].rows), col.copiedEpoch)
	}
}

func (w *Writer) mergeWordCountSnap(src *pwcBuffers, snapIdx int, gen uint32) {
	sc := &src.snapCols[snapIdx]
	w.pwcMarkCovered(sc.pathID, gen)
	col := w.pwcCol(sc.pathID)
	if col.disqualified {
		return
	}
	col.initIfNeeded()
	col.sawWordIndex = true
	col.colRows += sc.colRows
	if sc.hasOverflow {
		col.unlisted.Merge(&sc.overflow)
		col.hasUnlisted = true
		col.priorUncertain.Merge(&sc.overflow)
		col.hasPrior = true
		if !sc.overflow.AllASCII() {
			col.allASCII = false
		}
	}
	for i := sc.from; i < sc.to; i++ {
		e := src.snapEntries[i]
		col.addWord(src.snapWords[e.off:e.off+uint32(e.n)], uint64(e.rows), col.copiedEpoch)
	}
}

// reconcileBatchWordCounts keeps KindString columns covered across constant,
// dictionary, or small unindexed blocks in WriteBatch so early or tail
// unindexed blocks never disqualify an indexed text column.
func (w *Writer) reconcileBatchWordCounts(cols []*shred.Column) {
	if w.opts.NoWordIndex || w.opts.NoTokenFilter {
		return
	}
	gen := uint32(len(w.index)/indexEntrySize) + 1
	for _, c := range cols {
		if c.Kind != vec.KindString || c.Count == 0 {
			continue
		}
		id, ok := w.ids[c.Path]
		if !ok || w.noWords[id] || w.pwcIsCovered(id, gen) {
			continue
		}
		col := w.pwcCol(id)
		if col.disqualified {
			continue
		}
		var ent *dirEntry
		for i := range w.ents {
			if w.ents[i].pathID == id && w.ents[i].kind == vec.KindString {
				ent = &w.ents[i]

				break
			}
		}
		if ent == nil || ent.extFlags&flagBlob != 0 || ent.enc == encShared || ent.enc == encSharedResidual {
			w.pwcDisqualify(id)

			continue
		}
		if ent.enc == encConst {
			col.initIfNeeded()
			w.observeConstString(col, ent.constVal, c.Count)

			continue
		}
		if len(c.Ends) < c.Count && len(c.Ends64) < c.Count {
			w.pwcDisqualify(id)

			continue
		}
		if !col.sawWordIndex && c.Count > 256 && ent.enc != encDict && ent.extFlags&flagSingleToken != 0 {
			w.pwcDisqualify(id)

			continue
		}
		col.initIfNeeded()
		if ent.enc == encDict {
			w.observeDictShredColumn(col, c)
		} else {
			w.observeSmallStringColumn(col, c)
		}
	}
}

func (w *Writer) observeDictShredColumn(col *pwcColBuilder, c *shred.Column) {
	if w.pwc.valCounts == nil {
		w.pwc.valCounts = make(map[string]uint32, 64)
	}
	counts := w.pwc.valCounts
	clear(counts)
	order := w.pwc.valOrder[:0]
	for i := 0; i < c.Count; {
		v := c.Bytes(i)
		run := uint32(1)
		for i+int(run) < c.Count && bytes.Equal(c.Bytes(i+int(run)), v) {
			run++
		}
		if prev, ok := counts[string(v)]; ok {
			counts[string(v)] = prev + run
		} else {
			counts[string(v)] = run
			order = append(order, i)
		}
		i += int(run)
	}
	w.pwc.valOrder = order
	for _, row := range order {
		v := c.Bytes(row)
		w.observeConstString(col, v, int(counts[string(v)]))
	}
}

func (w *Writer) observeSmallStringColumn(col *pwcColBuilder, c *shred.Column) {
	for i := 0; i < c.Count; {
		v := c.Bytes(i)
		run := 1
		for i+run < c.Count && bytes.Equal(c.Bytes(i+run), v) {
			run++
		}
		w.observeConstString(col, v, run)
		i += run
	}
}

func (w *Writer) observeDecodedStringColumn(col *pwcColBuilder, c *vec.Column) {
	if c.Valid == nil {
		for row := 0; row < c.Rows; {
			v := c.Bytes(row)
			run := 1
			for row+run < c.Rows && bytes.Equal(c.Bytes(row+run), v) {
				run++
			}
			w.observeConstString(col, v, run)
			row += run
		}

		return
	}
	for row := 0; row < c.Rows; row++ {
		if !c.Valid.Get(row) {
			continue
		}
		w.observeConstString(col, c.Bytes(row), 1)
	}
}

func (w *Writer) observeConstString(col *pwcColBuilder, val []byte, count int) {
	col.colRows += uint64(count)
	if len(val) == 0 || count == 0 {
		return
	}
	if w.pwc.smallSeen == nil {
		w.pwc.smallSeen = make(map[string]struct{}, 32)
	}
	clear(w.pwc.smallSeen)
	w.pwc.smallHashes, w.pwc.smallSpans = tokenfilter.AppendHashesSpans(w.pwc.smallHashes[:0], w.pwc.smallSpans[:0], val)
	spans := w.pwc.smallSpans
	for k := 0; k < len(spans); k += 2 {
		tok := val[spans[k]:spans[k+1]]
		folded := tokenfilter.AppendFolded(w.pwc.smallFold[:0], tok)
		w.pwc.smallFold = folded
		if len(folded) == 0 {
			continue
		}
		if len(folded) > maxWordBytes {
			col.unlisted.Add(folded)
			col.hasUnlisted = true
			col.priorUncertain.Add(folded)
			col.hasPrior = true
			if col.allASCII && hasNonASCII(folded) {
				col.allASCII = false
			}

			continue
		}
		if _, dup := w.pwc.smallSeen[string(folded)]; dup {
			continue
		}
		w.pwc.smallSeen[string(folded)] = struct{}{}
		col.addWord(folded, uint64(count), col.copiedEpoch)
	}
}

// observeCopiedWordDir folds one copied block's verified WordIndex directory
// into pathID's part-wide exact word counts.
func (w *Writer) observeCopiedWordDir(pathID uint32, dirBytes []byte, colRows int, gen uint32) {
	if w.opts.NoWordIndex || w.opts.NoTokenFilter || w.noWords[pathID] {
		return
	}
	w.pwcMarkCovered(pathID, gen)
	col := w.pwcCol(pathID)
	if col.disqualified {
		return
	}
	if len(dirBytes) < indexTrailer {
		w.pwcDisqualify(pathID)

		return
	}
	tr := dirBytes[len(dirBytes)-indexTrailer:]
	numWords := int(binary.LittleEndian.Uint32(tr[0:]))
	wordBytes := int(binary.LittleEndian.Uint32(tr[8:]))
	rawGroups := binary.LittleEndian.Uint32(tr[16:])
	flags := rawGroups &^ indexGroupsMask
	complete := flags&flagIndexComplete != 0
	hasSummary := flags&flagIndexSummary != 0
	if wordBytes+numWords*wordEntry > len(dirBytes)-indexTrailer {
		w.pwcDisqualify(pathID)

		return
	}

	col.initIfNeeded()
	col.sawWordIndex = true
	col.colRows += uint64(colRows)
	col.copiedEpoch++
	ep := col.copiedEpoch

	var blockSummary UnlistedSummary
	if !complete {
		if hasSummary {
			sumSize := summaryBytesForFlags(flags)
			sumAt := len(dirBytes) - indexTrailer - sumSize
			if sumAt < wordBytes+numWords*wordEntry {
				w.pwcDisqualify(pathID)

				return
			}
			blockSummary.readFrom(dirBytes[sumAt : len(dirBytes)-indexTrailer])
		} else {
			blockSummary.AddAll()
		}
	}

	words := dirBytes[:wordBytes]
	meta := dirBytes[wordBytes : wordBytes+numWords*wordEntry]
	var curBuf [maxWordBytes]byte
	curLen := 0
	at := 0
	for j := range numWords {
		if j%wordBucket == 0 {
			if at >= len(words) {
				w.pwcDisqualify(pathID)

				return
			}
			n := int(words[at])
			at++
			if at+n > len(words) {
				w.pwcDisqualify(pathID)

				return
			}
			copy(curBuf[:n], words[at:at+n])
			curLen = n
			at += n
		} else {
			if at+2 > len(words) {
				w.pwcDisqualify(pathID)

				return
			}
			shared, more := int(words[at]), int(words[at+1])
			at += 2
			if shared > curLen || shared+more > maxWordBytes || at+more > len(words) {
				w.pwcDisqualify(pathID)

				return
			}
			copy(curBuf[shared:shared+more], words[at:at+more])
			curLen = shared + more
			at += more
		}
		rows := uint64(binary.LittleEndian.Uint16(meta[j*wordEntry:])) + 1
		col.addWord(curBuf[:curLen], rows, ep)
	}

	if !complete {
		for i := range col.entries {
			e := &col.entries[i]
			if !e.exact || e.lastSeen == ep {
				continue
			}
			wb := []byte(e.word)
			if blockSummary.MayMatchExact(wb) {
				e.exact = false
				col.unlisted.Add(wb)
				col.hasUnlisted = true
				col.priorUncertain.Add(wb)
				col.hasPrior = true
			}
		}
		col.unlisted.Merge(&blockSummary)
		col.hasUnlisted = true
		col.priorUncertain.Merge(&blockSummary)
		col.hasPrior = true
		if !blockSummary.AllASCII() {
			col.allASCII = false
		}
	}
}

// observeCopiedWordDirs folds staged WordIndex directories of a copied block
// into part-wide exact word counts. Unindexed KindString columns in the same
// block are reconciled in sumCopied via observeCopiedUnindexedRef.
func (w *Writer) observeCopiedWordDirs(ents []byte) {
	if w.opts.NoWordIndex || w.opts.NoTokenFilter {
		return
	}
	gen := uint32(len(w.index)/indexEntrySize) + 1
	for k := range w.blockWordEntries {
		e := &w.blockWordEntries[k]
		if e.pathID == noPath || e.kind != vec.KindString || w.noWords[e.pathID] {
			continue
		}
		colRows := 0
		for at := 0; at < len(ents); at += dirEntrySize {
			if binary.LittleEndian.Uint32(ents[at:]) == e.pathID && vec.Kind(ents[at+4]) == vec.KindString {
				colRows = int(binary.LittleEndian.Uint32(ents[at+8:]))

				break
			}
		}
		w.observeCopiedWordDir(e.pathID, w.blockWordDirBuf[e.dirFrom:e.dirTo], colRows, gen)
	}
}

// observeCopiedUnindexedRef reconciles one unindexed KindString column of a
// copied block into part-wide word counts without disqualifying the column.
// When decodedCounts or decodedCol is true, w.copiedDict (and w.copiedRows for
// decodedCounts) already holds the decoded data from sumCopied.
func (w *Writer) observeCopiedUnindexedRef(b *Block, ref *ColumnRef, id uint32, decodedCounts, decodedCol bool) {
	col := w.pwcCol(id)
	if col.disqualified {
		return
	}
	if ref.bad || ref.Blob() {
		w.pwcDisqualify(id)

		return
	}
	switch ref.enc {
	case encConst:
		col.initIfNeeded()
		w.observeConstString(col, ref.ConstBytes(), ref.Count)

		return
	case encDict:
		if ref.Counted() {
			if !decodedCounts {
				rows, err := b.DecodeCounts(ref, &w.copiedDict, w.copiedRows[:0])
				if err != nil {
					w.pwcDisqualify(id)

					return
				}
				w.copiedRows = rows
			}
			col.initIfNeeded()
			for entry, n := range w.copiedRows {
				if n == 0 {
					continue
				}
				w.observeConstString(col, w.copiedDict.DictValue(entry), int(n))
			}

			return
		}
		if !decodedCol {
			if err := b.Decode(ref, &w.copiedDict); err != nil {
				w.pwcDisqualify(id)

				return
			}
		}
		dictLen := w.copiedDict.DictLen()
		counts := grow(w.copiedRows, dictLen)
		clear(counts)
		if w.copiedDict.Valid == nil {
			if len(w.copiedDict.Codes8) != 0 {
				for _, code := range w.copiedDict.Codes8[:w.copiedDict.Rows] {
					counts[code]++
				}
			} else {
				for _, code := range w.copiedDict.Codes16[:w.copiedDict.Rows] {
					counts[code]++
				}
			}
		} else {
			for row := range w.copiedDict.Rows {
				if w.copiedDict.Valid.Get(row) {
					counts[w.copiedDict.Code(row)]++
				}
			}
		}
		w.copiedRows = counts
		col.initIfNeeded()
		for entry, n := range counts {
			if n == 0 {
				continue
			}
			w.observeConstString(col, w.copiedDict.DictValue(entry), int(n))
		}

		return
	case encFlat, encTimed, encShared, encSharedResidual:
		if !col.sawWordIndex && ref.Count > 256 &&
			(ref.SingleToken() || ref.enc == encShared || ref.enc == encSharedResidual) {
			w.pwcDisqualify(id)

			return
		}
		if !decodedCol {
			if err := b.Decode(ref, &w.copiedDict); err != nil {
				w.pwcDisqualify(id)

				return
			}
		}
		col.initIfNeeded()
		w.observeDecodedStringColumn(col, &w.copiedDict)

		return
	default:
		w.pwcDisqualify(id)
	}
}

// partWordCountsFooter encodes SEC_PART_WORD_COUNTS for every covered
// KindString column that had at least one WordIndex block, or returns nil when
// no eligible column exists.
func (w *Writer) partWordCountsFooter() []byte {
	if w.opts.NoWordIndex || w.opts.NoTokenFilter || len(w.index)/indexEntrySize < minPartWordCountBlocks {
		return nil
	}
	colCount := 0
	for id := range w.pwc.cols {
		c := &w.pwc.cols[id]
		if c.initialized && !c.disqualified && c.sawWordIndex && c.colRows > 0 && !w.noWords[id] {
			colCount++
		}
	}
	if colCount == 0 {
		return nil
	}
	dst := make([]byte, 0, 256*colCount)
	dst = append(dst, partWordCountsVersion)
	dst = binary.AppendUvarint(dst, uint64(colCount))
	var exactIdx []int
	var wordsBuf []byte
	for id := range w.pwc.cols {
		c := &w.pwc.cols[id]
		if !c.initialized || c.disqualified || !c.sawWordIndex || c.colRows == 0 || w.noWords[id] {
			continue
		}
		unlisted := c.unlisted
		hasUnlisted := c.hasUnlisted
		exactIdx = exactIdx[:0]
		for i := range c.entries {
			if c.entries[i].exact {
				exactIdx = append(exactIdx, i)
			}
		}
		if len(exactIdx) > maxPartWordCountWords {
			slices.SortFunc(exactIdx, func(a, b int) int {
				ea, eb := &c.entries[a], &c.entries[b]
				da, db := wordHasDigit([]byte(ea.word)), wordHasDigit([]byte(eb.word))
				if da != db {
					if !da {
						return -1
					}

					return 1
				}
				if ea.rows != eb.rows {
					return cmp.Compare(eb.rows, ea.rows)
				}

				return cmp.Compare(ea.word, eb.word)
			})
			for _, i := range exactIdx[maxPartWordCountWords:] {
				unlisted.Add([]byte(c.entries[i].word))
				hasUnlisted = true
			}
			exactIdx = exactIdx[:maxPartWordCountWords]
		}
		slices.SortFunc(exactIdx, func(a, b int) int {
			return cmp.Compare(c.entries[a].word, c.entries[b].word)
		})

		wordsBuf = wordsBuf[:0]
		var prev []byte
		for j, i := range exactIdx {
			wb := []byte(c.entries[i].word)
			wordsBuf = appendFrontCodedWord(wordsBuf, prev, wb, j%wordBucket == 0)
			prev = wb
		}

		var flags byte
		if !hasUnlisted {
			flags |= pwcFlagComplete
		} else if unlisted.hasNonHex() {
			flags |= pwcFlagSummaryV2
		}
		if c.allASCII {
			flags |= pwcFlagAllASCII
		}
		dst = binary.AppendUvarint(dst, uint64(id))
		dst = append(dst, flags)
		dst = binary.AppendUvarint(dst, c.colRows)
		if hasUnlisted {
			if flags&pwcFlagSummaryV2 != 0 {
				var sumBuf [unlistedSummaryV2Total]byte
				unlisted.put(sumBuf[:])
				dst = append(dst, sumBuf[:]...)
			} else {
				var sumBuf [unlistedSummaryFullSize]byte
				unlisted.put(sumBuf[:])
				dst = append(dst, sumBuf[:]...)
			}
		}
		dst = binary.AppendUvarint(dst, uint64(len(exactIdx)))
		dst = binary.AppendUvarint(dst, uint64(len(wordsBuf)))
		dst = append(dst, wordsBuf...)
		for _, i := range exactIdx {
			dst = binary.AppendUvarint(dst, c.entries[i].rows)
		}
	}

	return dst
}

// PartWordCounts holds part-wide exact document frequencies for one KindString
// column, lazily decoded from SEC_PART_WORD_COUNTS. All read methods are safe
// for concurrent use.
type PartWordCounts struct {
	words    []byte
	buckets  []byte
	rows     []uint64
	colRows  uint64
	summary  UnlistedSummary
	complete bool
	allASCII bool
}

// ColRows returns the total number of non-null string rows in this part for
// the column.
func (c *PartWordCounts) ColRows() uint64 { return c.colRows }

// AllASCII reports whether every token (both listed and unlisted) in this part
// for the column consists purely of ASCII bytes.
func (c *PartWordCounts) AllASCII() bool { return c.allASCII }

// Complete reports whether every distinct token of the column in this part is
// present in the exact word table.
func (c *PartWordCounts) Complete() bool { return c.complete }

// NumWords returns the number of exact words stored in the table.
func (c *PartWordCounts) NumWords() int { return len(c.rows) }

func (c *PartWordCounts) view(curBuf *[maxWordBytes]byte) WordIndex {
	return WordIndex{
		words:         c.words,
		buckets:       c.buckets,
		n:             len(c.rows),
		complete:      c.complete,
		hasSummary:    !c.complete,
		summaryParsed: true,
		summary:       c.summary,
		cur:           curBuf[:0],
	}
}

// Find returns the exact part-wide row count for folded word when settled:
// either word is listed, or complete / UnlistedSummary proves word is absent.
func (c *PartWordCounts) Find(word []byte) (rows uint64, settled bool) {
	if id, ok := c.findID(word); ok {
		return c.rows[id], true
	}
	if c.complete || !c.summary.MayMatchExact(word) {
		return 0, true
	}

	return 0, false
}

func (c *PartWordCounts) bucket(k int) (at, end int) {
	at = int(binary.LittleEndian.Uint32(c.buckets[4*k:]))
	end = len(c.words)
	if 4*k+4 < len(c.buckets) {
		end = int(binary.LittleEndian.Uint32(c.buckets[4*k+4:]))
	}

	return at, end
}

func (c *PartWordCounts) findID(word []byte) (int, bool) {
	nBuckets := len(c.buckets) / 4
	lo, hi := 0, nBuckets
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		at, end := c.bucket(mid)
		n := int(c.words[at])
		if at+1+n <= end && bytes.Compare(c.words[at+1:at+1+n], word) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0, false
	}
	k := lo - 1
	at, end := c.bucket(k)
	n := int(c.words[at])
	if at+1+n > end {
		return 0, false
	}
	var curBuf [maxWordBytes]byte
	if n > len(curBuf) {
		return 0, false
	}
	copy(curBuf[:n], c.words[at+1:at+1+n])
	curLen := n
	at += 1 + n
	limit := min((k+1)*wordBucket, len(c.rows))
	for i := k * wordBucket; i < limit; i++ {
		if i > k*wordBucket {
			if at+2 > end {
				return 0, false
			}
			shared, more := int(c.words[at]), int(c.words[at+1])
			if shared > curLen || shared+more > len(curBuf) || at+2+more > end {
				return 0, false
			}
			copy(curBuf[shared:shared+more], c.words[at+2:at+2+more])
			curLen = shared + more
			at += 2 + more
		}
		switch cmp := bytes.Compare(curBuf[:curLen], word); {
		case cmp == 0:
			return i, true
		case cmp > 0:
			return 0, false
		}
	}

	return 0, false
}

// SettlePrefix returns the exact part-wide row count for folded prefix when
// settled (0 matching words, 1 matching word, or a matching word covering all
// non-null rows). When hasIK is true, non-ASCII columns decline settlement.
func (c *PartWordCounts) SettlePrefix(prefix []byte, hasIK bool) (rows uint64, settled bool) {
	if hasIK && !c.allASCII {
		return 0, false
	}
	var curBuf [maxWordBytes]byte
	x := c.view(&curBuf)
	if !x.CanSettlePrefix(prefix) {
		return 0, false
	}
	lo, hi := x.FindPrefix(prefix)
	if lo == hi {
		return 0, true
	}
	if hi-lo == 1 {
		return c.rows[lo], true
	}
	for i := lo; i < hi; i++ {
		if c.rows[i] == c.colRows {
			return c.colRows, true
		}
	}

	return 0, false
}

// SettlePattern returns the exact part-wide row count for single-token pattern
// pat when settled (0 matching words, 1 matching word, or a matching word
// covering all non-null rows). When hasIK is true, non-ASCII columns decline
// settlement.
func (c *PartWordCounts) SettlePattern(pat *tokenfilter.Pattern, hasIK bool) (rows uint64, settled bool) {
	if hasIK && !c.allASCII {
		return 0, false
	}
	var curBuf [maxWordBytes]byte
	x := c.view(&curBuf)
	if !x.CanSettlePattern(pat) {
		return 0, false
	}
	var idBuf [16]int
	ids, sawNonASCII := x.AppendMatchingWordsChecked(idBuf[:0], pat)
	if hasIK && sawNonASCII {
		return 0, false
	}
	if len(ids) == 0 {
		return 0, true
	}
	if len(ids) == 1 {
		return c.rows[ids[0]], true
	}
	for _, id := range ids {
		if c.rows[id] == c.colRows {
			return c.colRows, true
		}
	}

	return 0, false
}

// HasPartWordCounts reports whether the part carries SEC_PART_WORD_COUNTS.
func (p *Part) HasPartWordCounts() bool {
	return p.wordCountsRaw != nil
}

// PartWordCounts returns the part-wide exact word counts for pathID, lazily
// decoding SEC_PART_WORD_COUNTS on first call. Returns (nil, nil) when the part
// has no SEC_PART_WORD_COUNTS or pathID is not covered.
func (p *Part) PartWordCounts(pathID uint32) (*PartWordCounts, error) {
	if p.wordCountsRaw == nil {
		return nil, nil
	}
	if err := p.ensureWordCounts(); err != nil {
		return nil, err
	}

	return p.wordCounts[pathID], nil
}

func (p *Part) ensureWordCounts() error {
	p.wordCountsOnce.Do(func() {
		raw := p.wordCountsRaw
		var reserved int64
		if p.wordCountsZstd {
			if uint64(p.wordCountsRawLen) > maxFooterSectionBytes {
				p.wordCountsErr = ErrCorrupt

				return
			}
			if p.memBudget != nil {
				if err := p.memBudget.Reserve(int64(p.wordCountsRawLen), "part.word_counts"); err != nil {
					p.wordCountsErr = err

					return
				}
				reserved = int64(p.wordCountsRawLen)
			}
			codecs()
			dec, err := decoder.DecodeAll(raw, make([]byte, 0, p.wordCountsRawLen))
			if err != nil || uint32(len(dec)) != p.wordCountsRawLen {
				if reserved > 0 {
					p.memBudget.Release(reserved)
				}
				p.wordCountsErr = ErrCorrupt

				return
			}
			raw = dec
		}
		m, ok := p.decodePartWordCounts(raw)
		if reserved > 0 {
			p.memBudget.Release(reserved)
		}
		if !ok {
			p.wordCountsErr = ErrCorrupt

			return
		}
		p.wordCounts = m
	})

	return p.wordCountsErr
}

func (p *Part) decodePartWordCounts(payload []byte) (map[uint32]*PartWordCounts, bool) {
	r := reader{buf: payload}
	ver := r.bytes(1)
	if r.bad || ver[0] != partWordCountsVersion {
		return nil, false
	}
	colCount := r.uvarint()
	if r.bad || colCount > uint64(len(p.paths)) {
		return nil, false
	}
	out := make(map[uint32]*PartWordCounts, colCount)
	for range colCount {
		pid := r.uvarint()
		fb := r.bytes(1)
		colRows := r.uvarint()
		if r.bad || pid >= uint64(len(p.paths)) || colRows > p.Rows {
			return nil, false
		}
		flags := fb[0]
		if flags&^(pwcFlagComplete|pwcFlagAllASCII|pwcFlagSummaryV2) != 0 {
			return nil, false
		}
		complete := flags&pwcFlagComplete != 0
		if complete && flags&pwcFlagSummaryV2 != 0 {
			return nil, false
		}
		allASCII := flags&pwcFlagAllASCII != 0
		var summary UnlistedSummary
		if !complete {
			sumLen := uint64(unlistedSummaryFullSize)
			if flags&pwcFlagSummaryV2 != 0 {
				sumLen = unlistedSummaryV2Total
			}
			sb := r.bytes(sumLen)
			if r.bad {
				return nil, false
			}
			summary.readFrom(sb)
		}
		numWords := r.uvarint()
		wordsBytes := r.uvarint()
		if r.bad || numWords > maxPartWordCountWords || wordsBytes > uint64(len(r.buf)) {
			return nil, false
		}
		words := r.bytes(wordsBytes)
		if r.bad {
			return nil, false
		}
		// Clone words so the decoded section buffer (or raw footer) is not pinned.
		words = bytes.Clone(words)
		buckets, ok := buildWordBuckets(words, int(numWords))
		if !ok {
			return nil, false
		}
		rows := make([]uint64, numWords)
		for i := range rows {
			cnt := r.uvarint()
			if r.bad || cnt == 0 || cnt > colRows {
				return nil, false
			}
			rows[i] = cnt
		}
		if _, dup := out[uint32(pid)]; dup {
			return nil, false
		}
		out[uint32(pid)] = &PartWordCounts{
			words:    words,
			buckets:  buckets,
			rows:     rows,
			colRows:  colRows,
			summary:  summary,
			complete: complete,
			allASCII: allASCII,
		}
	}
	if len(r.buf) != 0 {
		return nil, false
	}

	return out, true
}

// buildWordBuckets validates front-coded words and constructs the little-endian
// 4-byte bucket offset table expected by WordIndex.
func buildWordBuckets(words []byte, numWords int) ([]byte, bool) {
	if numWords == 0 {
		return nil, len(words) == 0
	}
	numBuckets := (numWords + wordBucket - 1) / wordBucket
	buckets := make([]byte, numBuckets*4)
	at := 0
	curLen := 0
	for j := range numWords {
		if j%wordBucket == 0 {
			binary.LittleEndian.PutUint32(buckets[(j/wordBucket)*4:], uint32(at))
			if at >= len(words) {
				return nil, false
			}
			n := int(words[at])
			at++
			if n == 0 || at+n > len(words) {
				return nil, false
			}
			curLen = n
			at += n
		} else {
			if at+2 > len(words) {
				return nil, false
			}
			shared, more := int(words[at]), int(words[at+1])
			at += 2
			if shared > curLen || shared+more == 0 || shared+more > maxWordBytes || at+more > len(words) {
				return nil, false
			}
			curLen = shared + more
			at += more
		}
	}
	if at != len(words) {
		return nil, false
	}

	return buckets, true
}
