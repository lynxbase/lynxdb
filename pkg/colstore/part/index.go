package part

import (
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"math/bits"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A large text column of a block, one whose text is paged and that gets a
// token filter of its own, ends in an index of its words: an exact list of
// the values that hold each word in at least T rows, and the number of
// those rows. Lists range over rows in a flat chunk and over entries in a
// dictionary chunk. The index follows the chunk's sections, and the column's
// statistics hold its bytes:
//
//	lists      one section, as appendBlob writes it, of every list end to end
//	           in the order of the directory
//	directory  per word: u64 token hash, ascending; u16 rows - 1; u16 the
//	           list's form << 14 | its bytes
//	trailer    u32 words, u32 bytes of the lists section, u32 values the
//	           lists range over, u32 groups of rows that they range over in
//	           their place, or 0 (groups.go), u32 CRC32C of the lists
//	           section, u32 CRC32C of the directory and the first 20 bytes of
//	           the trailer
//
// The chunk's checksum covers what comes before the index, which keeps two:
// a count of a word's rows reads the directory alone.
const (
	indexTrailer = 24
	indexWord    = 12
	// The forms of a list of n values among u.
	listBitmap = 0 // a bit for each of the u values
	listRuns   = 1 // uvarint runs, then per run the gap before it and its length - 1
	listEF     = 2 // uvarint n, then Elias-Fano: low bits, then high bits in unary
	// indexShare is the part of a block's encoded bytes that the lists and
	// directories of its indexed columns take at most, one in this many. A
	// word without a list costs a whole chunk of text, so even one of one
	// row is worth its bytes: T falls as low as the share lets it. At one
	// in 16 the ten stores measured took from 0.5% less to 7.7% more than
	// without indexes; one in 8 took 3.5 to 13.8% more, made searches of
	// frequent words on six of them 1.5 to 3.9 times faster again and AND
	// searches on one 11% slower.
	indexShare = 16
	// indexTries bounds the encodings of the lists of a column that the
	// search for the most words within its budget makes.
	indexTries = 6
	// maxListBytes bounds the bytes of one list, which the directory holds
	// in 14 bits: a bitmap of 65,536 values takes 8,192.
	maxListBytes = 1<<14 - 1
)

// indexColumn is a column of the block being written that gets an index.
type indexColumn struct {
	// ent numbers its directory entry among the block's; from and to bound
	// its tokens among the writer's pairs, keysFrom and keysTo its distinct
	// tokens among keyHashes.
	ent              int
	from, to         int
	keysFrom, keysTo int
	col              *shred.Column
	dict             bool
	// values is the number of values or entries; entryRows holds the rows
	// of each entry of a dictionary.
	values    int
	entryRows []uint32
	// cutsAt bounds the values of its pages among the writer's cuts.
	cutsFrom, cutsTo int
}

// indexToken is one word of an indexed column while its index is built.
type indexToken struct {
	hash       uint64
	at, n      uint32
	rows       uint32
	form, size uint16
	// enc is one more than where its list lies in the encoded lists of the
	// column, 0 before its list is encoded.
	enc uint32
}

// indexBuffers holds what building the indexes of a block reuses.
type indexBuffers struct {
	// pairTokens and pairIDs hold each token of a value of the columns
	// being collected, by its place among the tokens of its column, with
	// the number of its value or entry; keyHashes holds the tokens of the
	// collected columns.
	pairTokens, pairIDs []uint32
	keyHashes           []uint64
	cols                []indexColumn
	cuts                []int
	entryRows           []uint32
	tokens              []indexToken
	order               []int32
	byHash              []int32
	postings            []uint32
	rowIDs              []uint32
	lists               []byte
	// scales holds, by path, the ratio of the stored bytes of the lists of
	// its last block to their prices, lists over rows then over groups,
	// where a budget search of the next block starts.
	scales [][2]float32
	// last, values and rowsOf hold per token of a column the last value
	// that holds it, the values that do and, for a dictionary, their rows.
	last, values, rowsOf []uint32
	// encoded holds the lists of the words of a column, each encoded once
	// as a try of the budget first takes it.
	encoded []byte
	// rowCounts counts the words of a column by their rows, and sorted
	// takes them most rows first.
	rowCounts []uint32
	sorted    []int32
	section   []byte
	index     []byte
	tail      []byte
	groups    groupBuffers
	// collecting is set while the tokens of a column are kept, as id
	// numbers the value or entry being tokenized; kind is 1 when ids
	// number values and 2 when they number entries.
	collecting bool
	id         uint32
	idKind     uint8
}

// held returns the bytes that the buffers hold.
func (ix *indexBuffers) held() int {
	n := 4*(cap(ix.pairTokens)+cap(ix.pairIDs)+cap(ix.entryRows)+cap(ix.order)+cap(ix.byHash)+cap(ix.postings)+
		cap(ix.rowIDs)+cap(ix.last)+cap(ix.values)+cap(ix.rowsOf)+cap(ix.rowCounts)+cap(ix.sorted)) +
		8*(cap(ix.keyHashes)+cap(ix.cuts)+cap(ix.scales)) + int(unsafe.Sizeof(indexToken{}))*cap(ix.tokens) +
		cap(ix.lists) + cap(ix.encoded) + cap(ix.section) + cap(ix.index) + cap(ix.tail) + int(unsafe.Sizeof(indexColumn{}))*cap(ix.cols)
	for _, c := range ix.cols[:cap(ix.cols)] {
		n += 4 * cap(c.entryRows)
	}
	g := &ix.groups
	n += 4*(cap(g.valAt)+cap(g.valWords)+cap(g.fill)+cap(g.slots)+cap(g.rep)+cap(g.valGroup)+cap(g.listAt)+cap(g.lists)) +
		2*(cap(g.forms)+cap(g.sizes)) + cap(g.tail)

	return n
}

// collects reports whether the writer keeps the tokens of column c with the
// values that hold them, for an index: a large string or variant column
// whose tokens a filter holds.
func (w *Writer) collects(c *shred.Column) bool {
	return (c.Kind == vec.KindString || c.Kind == vec.KindVariant) && len(c.Data) >= w.pagedFrom &&
		!w.opts.NoTokenFilter && !w.opts.NoWordIndex && !w.wordless && !w.dry
}

// addTokens adds the tokens in w.hashes to the column's set and, while the
// column is collected, keeps each with the value it is of.
func (w *Writer) addTokens() {
	ix := &w.ix
	if !ix.collecting {
		w.column.Add(w.hashes)

		return
	}
	n := len(ix.pairTokens)
	ix.pairTokens = w.column.AddIDs(w.hashes, ix.pairTokens)
	for range len(ix.pairTokens) - n {
		ix.pairIDs = append(ix.pairIDs, ix.id)
	}
}

// indexed records ent, just finished, as a column of the block that gets an
// index when its text went to pages and it gets a filter of its own, and
// drops its pairs otherwise.
func (w *Writer) indexed(c *shred.Column, from, encoded int) {
	ix := &w.ix
	ent := &w.ents[len(w.ents)-1]
	dict := ent.enc == encDict
	ok := ent.flags&flagPaged != 0 && encoded >= w.columnBytes &&
		(dict && ix.idKind == 2 || ent.enc == encFlat && ix.idKind == 1)
	if !ok {
		ix.pairTokens, ix.pairIDs = ix.pairTokens[:from], ix.pairIDs[:from]

		return
	}
	col := indexColumn{ent: len(w.ents) - 1, from: from, to: len(ix.pairTokens), col: c, dict: dict, values: c.Count,
		keysFrom: len(ix.keyHashes)}
	ix.keyHashes = append(ix.keyHashes, w.column.Keys()...)
	col.keysTo = len(ix.keyHashes)
	cuts := w.valueCuts
	if dict {
		col.values = len(w.dict.order)
		cuts = w.entryCuts
		at := len(ix.entryRows)
		for range col.values {
			ix.entryRows = append(ix.entryRows, 0)
		}
		rows := ix.entryRows[at:]
		for _, code := range w.dict.codes {
			rows[w.dict.rank[code]]++
		}
		col.entryRows = rows
	}
	col.cutsFrom = len(ix.cuts)
	ix.cuts = append(ix.cuts, cuts...)
	col.cutsTo = len(ix.cuts)
	ix.cols = append(ix.cols, col)
}

// buildIndexes appends the index of each column of the block that gets one
// to its chunk, within the budget of the block's bytes.
func (w *Writer) buildIndexes() {
	ix := &w.ix
	if len(ix.cols) == 0 {
		return
	}
	text := 0
	for _, c := range ix.cols {
		text += int(w.ents[c.ent].length)
	}
	block, indexed := len(w.block), false
	// The chunks lie in the order of their entries; indexes go in from the
	// last, so that the offsets of those before stay.
	for k := len(ix.cols) - 1; k >= 0; k-- {
		c := &ix.cols[k]
		ent := &w.ents[c.ent]
		budget := block / indexShare * int(ent.length) / max(text, 1)
		index := w.columnIndex(c, budget)
		if len(index) == 0 {
			continue
		}
		end := int(ent.off + ent.length)
		w.block = slices.Insert(w.block, end, index...)
		ent.length += uint32(len(index))
		ent.index = uint32(len(index))
		ent.flags |= flagIndexed
		indexed = true
		for j := c.ent + 1; j < len(w.ents); j++ {
			w.ents[j].off += uint32(len(index))
		}
	}
	if indexed {
		w.listed++
	}
}

// resetIndexes empties what the indexes of a block were built from.
func (w *Writer) resetIndexes() {
	ix := &w.ix
	ix.pairTokens, ix.pairIDs, ix.keyHashes = ix.pairTokens[:0], ix.pairIDs[:0], ix.keyHashes[:0]
	ix.cols, ix.cuts, ix.entryRows = ix.cols[:0], ix.cuts[:0], ix.entryRows[:0]
	ix.collecting, ix.idKind = false, 0
}

// columnIndex returns the index of column c whose lists and directory take
// at most budget bytes, or nil when no word gets a list.
func (w *Writer) columnIndex(c *indexColumn, budget int) []byte {
	ix := &w.ix
	w.countTokens(c)
	universe := c.values
	if !c.dict {
		universe = w.blockRows
	}
	// The words, most rows first, priced: those that can fit, as a word
	// takes at least its entry in the directory.
	least := w.leastRows(budget / indexWord)
	w.gatherPostings(c, least)
	order := ix.order[:0]
	ix.encoded = ix.encoded[:0]
	for i := range ix.tokens {
		t := &ix.tokens[i]
		if t.rows < least {
			continue
		}
		t.form, t.size = listForm(w.listIDs(c, t), universe)
		if int(t.size) > maxListBytes {
			continue
		}
		order = append(order, int32(i))
	}
	ix.order = w.mostRowsFirst(order)
	// The lists compress together, which the prices do not know. The words
	// that fit at their own size are encoded first, then those that fit at
	// the ratio the last encoding measured; between the most words that
	// fit and the fewest that do not, groups of equal rows are tried by
	// halves.
	path := int(w.ents[c.ent].pathID)
	for len(ix.scales) <= path {
		ix.scales = append(ix.scales, [2]float32{1, 1})
	}
	kept, scale := w.searchLists(budget, 0, float64(ix.scales[path][0]), &ix.tail, func(keep int) ([]byte, int, bool) {
		index, lists, _ := w.encodeIndex(c, ix.order[:keep], universe)

		return index, lists, true
	})
	if kept > 0 {
		ix.scales[path][0] = float32(scale)
	}
	out := ix.tail[:0]
	if kept > 0 {
		out = ix.tail
	}
	// Lists over groups of rows take the place of lists over rows where
	// they list more words in the budget, or as many in fewer bytes; with
	// more groups than a quarter of the values they never measured to.
	if c.dict || kept == 0 {
		return out
	}
	most := c.values/4 + 1
	index, lists, ok := w.encodeGroups(c, ix.order[:kept], most)
	if !ok || len(index) > len(out) {
		return out
	}
	g := &ix.groups
	g.tail = append(g.tail[:0], index...)
	more, scale := w.searchLists(budget, kept, float64(lists)/float64(w.priced(kept)), &g.tail, func(keep int) ([]byte, int, bool) {
		return w.encodeGroups(c, ix.order[:keep], most)
	})
	if more > 0 {
		ix.scales[path][1] = float32(scale)
	}
	if more == 0 {
		more = kept
	}
	if more > kept || len(g.tail) < len(out) {
		return g.tail
	}

	return out
}

// searchLists returns the most of the priced words, more than lo, whose
// index that encode makes fits budget, and keeps that index in out; it
// returns 0 and keeps out when no more fit. scale is the ratio of the bytes
// of their lists to their prices that it starts from. encode reports false
// for an index that cannot fit. It returns too the ratio that the index it
// kept measured.
func (w *Writer) searchLists(budget, lo int, scale float64, out *[]byte, encode func(keep int) ([]byte, int, bool)) (int, float64) {
	hi, kept, keptScale := len(w.ix.order)+1, 0, scale
	for range indexTries {
		keep := w.fitting(budget, scale)
		if keep <= lo || keep >= hi {
			keep = w.between(lo, hi)
		}
		if keep <= lo {
			break
		}
		index, lists, ok := encode(keep)
		if priced := w.priced(keep); priced > 0 && ok {
			scale = float64(lists) / float64(priced)
		}
		if !ok || len(index) > budget {
			hi = keep

			continue
		}
		lo, kept, keptScale, *out = keep, keep, scale, append((*out)[:0], index...)
		// A try within a thirty-second of the budget is as good as any.
		if budget-len(index) < budget/32 {
			break
		}
	}

	return kept, keptScale
}

// leastRows returns the fewest rows of a word among the most words of a
// column with the most rows, ties included, 0 when it has no more words.
func (w *Writer) leastRows(most int) uint32 {
	ix := &w.ix
	if len(ix.tokens) <= most {
		return 0
	}
	counts := grow(ix.rowCounts, w.blockRows+1)
	clear(counts)
	for i := range ix.tokens {
		counts[min(int(ix.tokens[i].rows), w.blockRows)]++
	}
	ix.rowCounts = counts
	n := 0
	for r := len(counts) - 1; r > 0; r-- {
		if n += int(counts[r]); n >= most {
			return uint32(r)
		}
	}

	return 0
}

// mostRowsFirst returns the words of order, most rows first, sorted by
// counting; the order among words of equal rows is theirs, as the budget
// keeps or leaves such words together.
func (w *Writer) mostRowsFirst(order []int32) []int32 {
	ix := &w.ix
	top := w.blockRows
	counts := grow(ix.rowCounts, top+2)
	clear(counts)
	for _, i := range order {
		counts[top-min(int(ix.tokens[i].rows), top)+1]++
	}
	for k := 1; k < len(counts); k++ {
		counts[k] += counts[k-1]
	}
	sorted := grow(ix.sorted, len(order))
	for _, i := range order {
		k := top - min(int(ix.tokens[i].rows), top)
		sorted[counts[k]] = i
		counts[k]++
	}
	ix.rowCounts, ix.sorted, ix.order = counts, order, sorted

	return sorted
}

// priced returns the prices of the first keep of the priced words.
func (w *Writer) priced(keep int) int {
	n := 0
	for _, i := range w.ix.order[:keep] {
		n += int(w.ix.tokens[i].size)
	}

	return n
}

// between returns a number of the priced words that ends a group of equal
// rows, more than lo and fewer than hi and near their middle, or lo when no
// group ends between them.
func (w *Writer) between(lo, hi int) int {
	ix := &w.ix
	ends := func(k int) bool {
		return k == len(ix.order) || ix.tokens[ix.order[k-1]].rows != ix.tokens[ix.order[k]].rows
	}
	mid := lo + (hi-lo)/2
	for k := max(mid, lo+1); k < hi && k <= len(ix.order); k++ {
		if ends(k) {
			return k
		}
	}
	for k := mid - 1; k > lo; k-- {
		if ends(k) {
			return k
		}
	}

	return lo
}

// fitting returns how many of the priced words, most rows first and whole
// groups of equal rows, fit budget with their lists at scale of their size.
func (w *Writer) fitting(budget int, scale float64) int {
	ix := &w.ix
	cost, keep := float64(indexTrailer+binaryMaxVarint), 0
	for i := 0; i < len(ix.order); {
		j, group := i, 0.0
		for ; j < len(ix.order) && ix.tokens[ix.order[j]].rows == ix.tokens[ix.order[i]].rows; j++ {
			group += scale*float64(ix.tokens[ix.order[j]].size) + indexWord
		}
		if cost+group > float64(budget) {
			break
		}
		cost, keep, i = cost+group, j, j
	}

	return keep
}

// binaryMaxVarint is the head of the lists section at most.
const binaryMaxVarint = 2 * 10

// encodeIndex returns the index of the words of order and the stored and raw
// bytes of its lists.
func (w *Writer) encodeIndex(c *indexColumn, order []int32, universe int) (index []byte, lists, raw int) {
	ix := &w.ix
	byHash := append(ix.byHash[:0], order...)
	slices.SortFunc(byHash, func(a, b int32) int { return cmp.Compare(ix.tokens[a].hash, ix.tokens[b].hash) })
	ix.byHash = byHash
	data := ix.lists[:0]
	for _, i := range byHash {
		t := &ix.tokens[i]
		if t.enc == 0 {
			t.enc = uint32(len(ix.encoded)) + 1
			ix.encoded = appendList(ix.encoded, w.listIDs(c, t), universe, t.form)
		}
		data = append(data, ix.encoded[t.enc-1:t.enc-1+uint32(t.size)]...)
	}
	ix.lists = data
	section := w.blobs.appendBlob(ix.section[:0], data, &w.e.zbuf)
	ix.section = section

	return w.appendWordDirectory(section, byHash, nil, nil, universe, 0), len(section), len(data)
}

// countTokens sets ix.tokens to the distinct tokens of column c, each with
// the rows that hold it, and ix.values to the values or entries of each.
func (w *Writer) countTokens(c *indexColumn) {
	ix := &w.ix
	toks, ids := ix.pairTokens[c.from:c.to], ix.pairIDs[c.from:c.to]
	keys := ix.keyHashes[c.keysFrom:c.keysTo]
	last, values := grow(ix.last, len(keys)), grow(ix.values, len(keys))
	clear(last)
	clear(values)
	rows := values
	if c.dict {
		rows = grow(ix.rowsOf, len(keys))
		clear(rows)
		ix.rowsOf = rows
	}
	// The pairs of a value come together, in the order of the values: a
	// token twice in one value repeats its last one.
	for k, t := range toks {
		if last[t] == ids[k]+1 {
			continue
		}
		last[t] = ids[k] + 1
		values[t]++
		if c.dict {
			rows[t] += c.entryRows[ids[k]]
		}
	}
	tokens := grow(ix.tokens, len(keys))
	for i, h := range keys {
		tokens[i] = indexToken{hash: h, rows: rows[i]}
	}
	ix.tokens, ix.last, ix.values = tokens, last, values
}

// gatherPostings sets ix.postings to the values or entries of each token of
// column c that at least least rows hold, ascending, from the token's at on.
func (w *Writer) gatherPostings(c *indexColumn, least uint32) {
	ix := &w.ix
	toks, ids := ix.pairTokens[c.from:c.to], ix.pairIDs[c.from:c.to]
	tokens, last, next := ix.tokens, ix.last, ix.values
	const skip = ^uint32(0)
	at := uint32(0)
	for i := range tokens {
		t := &tokens[i]
		if t.rows < least {
			next[i] = skip

			continue
		}
		t.at, t.n = at, next[i]
		at, next[i] = at+next[i], at
	}
	clear(last)
	postings := grow(ix.postings, int(at))
	for k, t := range toks {
		if next[t] == skip || last[t] == ids[k]+1 {
			continue
		}
		last[t] = ids[k] + 1
		postings[next[t]] = ids[k]
		next[t]++
	}
	ix.postings = postings
}

// listIDs returns the values that the list of t holds: its entries in a
// dictionary chunk, the rows of its values in a flat one.
func (w *Writer) listIDs(c *indexColumn, t *indexToken) []uint32 {
	ids := w.ix.postings[t.at : t.at+t.n]
	if c.dict || !c.col.Sparse {
		return ids
	}
	rows := w.ix.rowIDs[:0]
	for _, v := range ids {
		rows = append(rows, uint32(c.col.Row(int(v))))
	}
	w.ix.rowIDs = rows

	return rows
}

// listForm returns the smallest form of a list of the ascending ids among
// universe values, and its bytes.
func listForm(ids []uint32, universe int) (form, size uint16) {
	best, n := listBitmap, (universe+7)/8
	if r := runsSize(ids); r < n {
		best, n = listRuns, r
	}
	if e := efSize(len(ids), universe); e < n {
		best, n = listEF, e
	}

	return uint16(best), uint16(min(n, maxListBytes+1))
}

func runsSize(ids []uint32) int {
	runs, size, end := 0, 0, uint32(0)
	for i := 0; i < len(ids); {
		j := i + 1
		for j < len(ids) && ids[j] == ids[j-1]+1 {
			j++
		}
		size += uvarintLen(uint64(ids[i]-end)) + uvarintLen(uint64(j-i-1))
		end, runs, i = ids[j-1]+1, runs+1, j
	}

	return size + uvarintLen(uint64(runs))
}

// efLow returns the low bits of an Elias-Fano list of n values among u.
func efLow(n, u int) uint {
	if n == 0 || u <= n {
		return 0
	}

	return uint(bits.Len(uint(u/n)) - 1)
}

func efSize(n, u int) int {
	low := efLow(n, u)

	return uvarintLen(uint64(n)) + (n*int(low)+n+u>>low+1+7)/8
}

// appendList appends the list of the ascending ids among universe values in
// form.
func appendList(dst []byte, ids []uint32, universe int, form uint16) []byte {
	switch form {
	case listBitmap:
		start := len(dst)
		dst = append(dst, make([]byte, (universe+7)/8)...)
		for _, v := range ids {
			dst[start+int(v>>3)] |= 1 << (v & 7)
		}
	case listRuns:
		runs := 0
		for i := 0; i < len(ids); i++ {
			if i == 0 || ids[i] != ids[i-1]+1 {
				runs++
			}
		}
		dst = binary.AppendUvarint(dst, uint64(runs))
		end := uint32(0)
		for i := 0; i < len(ids); {
			j := i + 1
			for j < len(ids) && ids[j] == ids[j-1]+1 {
				j++
			}
			dst = binary.AppendUvarint(dst, uint64(ids[i]-end))
			dst = binary.AppendUvarint(dst, uint64(j-i-1))
			end, i = ids[j-1]+1, j
		}
	case listEF:
		n := len(ids)
		dst = binary.AppendUvarint(dst, uint64(n))
		low := efLow(n, universe)
		bitsLen := n*int(low) + n + universe>>low + 1
		start := len(dst)
		dst = append(dst, make([]byte, (bitsLen+7)/8)...)
		buf := dst[start:]
		for i, v := range ids {
			if low > 0 {
				setBits(buf, i*int(low), uint64(v)&(1<<low-1), low)
			}
			at := n*int(low) + int(v>>low) + i
			buf[at>>3] |= 1 << (at & 7)
		}
	}

	return dst
}

// setBits ors the width low bits of v into buf from bit at on.
func setBits(buf []byte, at int, v uint64, width uint) {
	if i := at >> 3; i+8 <= len(buf) && width <= 56 {
		binary.LittleEndian.PutUint64(buf[i:], binary.LittleEndian.Uint64(buf[i:])|v<<(at&7))

		return
	}
	for k := uint(0); k < width; k++ {
		if v>>k&1 != 0 {
			b := at + int(k)
			buf[b>>3] |= 1 << (b & 7)
		}
	}
}

// splitIndex leaves to c.length the chunk before the index, of c.index
// bytes, and reports whether the index fits the chunk.
func (c *ColumnRef) splitIndex() bool {
	if c.index < indexTrailer || c.index > c.length || c.head > c.length-c.index || c.front > c.length-c.index ||
		c.flags&flagPaged == 0 {
		return false
	}
	c.length -= c.index

	return true
}

// indexShape returns the words and the bytes of the lists of the index of
// c.index bytes that ends chunk, and whether its trailer agrees with its size.
func (c *ColumnRef) indexShape(chunk []byte) (words, lists int, ok bool) {
	if int(c.index) > len(chunk) || c.index < indexTrailer {
		return 0, 0, false
	}
	tr := chunk[len(chunk)-indexTrailer:]
	w, l := uint64(binary.LittleEndian.Uint32(tr)), uint64(binary.LittleEndian.Uint32(tr[4:]))

	return int(w), int(l), l+w*indexWord+indexTrailer == uint64(c.index)
}

// WordIndex is the index of the words of one column of a block.
type WordIndex struct {
	b        *Block
	slot     uint32
	listsCRC uint32
	entries  bool
	// groups, when not 0, is the number of groups of rows that the lists
	// range over; codes holds the group of each row once read, and member
	// marks the groups of a list.
	groups   int
	codes    []uint32
	member   []uint64
	glist    []uint32
	dir      []byte
	lists    []byte
	universe int
	// decoded holds the lists once read, and offs where each begins.
	decoded []byte
	offs    []uint32
	read    bool
}

// WordIndex points x at the index of the words of the column of ref, and
// reports false for a column without one. It checks the directory against
// its checksum, and the lists when they are first read.
func (b *Block) WordIndex(ref *ColumnRef, x *WordIndex) (bool, error) {
	if ref.bad {
		return false, ErrCorrupt
	}
	if ref.index == 0 {
		return false, nil
	}
	b.aheadIndex(ref)
	ixb := b.data[ref.off+ref.length : ref.off+ref.length+ref.index]
	words, lists, ok := ref.indexShape(ixb)
	if !ok {
		return false, ErrCorrupt
	}
	tr := ixb[len(ixb)-indexTrailer:]
	if word, bit := soundBit(b.part.soundIndex, ref.slot); word.Load()&bit == 0 {
		if crc32.Checksum(ixb[lists:len(ixb)-4], castagnoli) != binary.LittleEndian.Uint32(tr[20:]) {
			return false, ErrCorrupt
		}
		word.Or(bit)
	}
	x.b, x.slot, x.listsCRC, x.entries = b, ref.slot, binary.LittleEndian.Uint32(tr[16:]), ref.enc == encDict
	x.lists, x.dir = ixb[:lists], ixb[lists:lists+words*indexWord]
	x.universe, x.groups = int(binary.LittleEndian.Uint32(tr[8:])), int(binary.LittleEndian.Uint32(tr[12:]))
	// The lists range over the rows of the block, or over the entries of a
	// dictionary, which are no more than its values.
	if x.entries && (x.universe < 1 || x.universe > ref.Count) || !x.entries && x.universe != b.Rows {
		return false, ErrCorrupt
	}
	if x.groups != 0 && (x.entries || x.groups > x.universe+1) {
		return false, ErrCorrupt
	}
	x.read, x.offs = false, x.offs[:0]

	return true, nil
}

// Words returns the index of the words of the column of ref, read once
// while the block is open, or nil for a column without one.
func (b *Block) Words(ref *ColumnRef) (*WordIndex, error) {
	if ref.index == 0 || ref.bad {
		return nil, nil
	}
	col := int32(ref.slot - b.slot)
	for k, c := range b.wordCols {
		if c == col {
			return &b.words[k], nil
		}
	}
	k := len(b.wordCols)
	if k == len(b.words) {
		b.words = append(b.words, WordIndex{})
	}
	if _, err := b.WordIndex(ref, &b.words[k]); err != nil {
		return nil, err
	}
	b.wordCols = append(b.wordCols, col)

	return &b.words[k], nil
}

// Entries reports whether the lists range over the entries of a dictionary
// rather than over rows.
func (x *WordIndex) Entries() bool { return x.entries }

// Words returns the number of words that have a list.
func (x *WordIndex) Words() int { return len(x.dir) / indexWord }

// Universe returns the number of values the lists range over: the rows of
// the block for a flat chunk, the entries of a dictionary.
func (x *WordIndex) Universe() int { return x.universe }

// Find returns the number of the word of token hash h, if it has a list.
func (x *WordIndex) Find(h uint64) (int, bool) {
	lo, hi := 0, x.Words()
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if binary.LittleEndian.Uint64(x.dir[mid*indexWord:]) < h {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo, lo < x.Words() && binary.LittleEndian.Uint64(x.dir[lo*indexWord:]) == h
}

// Hash returns the token hash of word i.
func (x *WordIndex) Hash(i int) uint64 { return binary.LittleEndian.Uint64(x.dir[i*indexWord:]) }

// Rows returns the number of rows that hold word i.
func (x *WordIndex) Rows(i int) int {
	return int(binary.LittleEndian.Uint16(x.dir[i*indexWord+8:])) + 1
}

// AppendList appends the values that hold word i, ascending: rows of the
// block for a flat chunk, entries of a dictionary.
func (x *WordIndex) AppendList(i int, dst []uint32) ([]uint32, error) {
	if !x.read {
		if word, bit := soundBit(x.b.part.soundLists, x.slot); word.Load()&bit == 0 {
			if crc32.Checksum(x.lists, castagnoli) != x.listsCRC {
				return dst, ErrCorrupt
			}
			word.Or(bit)
		}
		payload, _, stored, err := readBlob(x.lists, &x.decoded)
		if err != nil {
			return dst, err
		}
		if stored {
			x.decoded = append(x.decoded[:0], payload...)
		}
		x.offs = x.offs[:0]
		at := uint32(0)
		for w := 0; w < x.Words(); w++ {
			x.offs = append(x.offs, at)
			at += uint32(binary.LittleEndian.Uint16(x.dir[w*indexWord+10:]) & maxListBytes)
		}
		if x.groups == 0 && int(at) != len(x.decoded) || x.groups != 0 && int(at) > len(x.decoded) {
			return dst, ErrCorrupt
		}
		if x.groups != 0 {
			if err := x.readCodes(int(at)); err != nil {
				return dst, err
			}
		}
		x.read = true
	}
	meta := binary.LittleEndian.Uint16(x.dir[i*indexWord+10:])
	list := x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
	if x.groups == 0 {
		return readList(dst, list, uint16(meta>>14), x.universe)
	}
	var err error
	if x.glist, err = readList(x.glist[:0], list, uint16(meta>>14), x.groups); err != nil {
		return dst, err
	}

	return x.groupRows(dst, x.glist), nil
}

// readList appends the values of a list in form among universe values.
func readList(dst []uint32, list []byte, form uint16, universe int) ([]uint32, error) {
	switch form {
	case listBitmap:
		// The bits past the universe pad its last byte.
		if len(list) != (universe+7)/8 || universe%8 != 0 && list[len(list)-1]>>(universe%8) != 0 {
			return dst, ErrCorrupt
		}
		for b := 0; b+8 <= len(list); b += 8 {
			for w := binary.LittleEndian.Uint64(list[b:]); w != 0; w &= w - 1 {
				dst = append(dst, uint32(8*b+bits.TrailingZeros64(w)))
			}
		}
		for b := len(list) &^ 7; b < len(list); b++ {
			for w := list[b]; w != 0; w &= w - 1 {
				dst = append(dst, uint32(8*b+bits.TrailingZeros8(w)))
			}
		}
	case listRuns:
		runs, n := binary.Uvarint(list)
		if n <= 0 {
			return dst, ErrCorrupt
		}
		list = list[n:]
		end := uint64(0)
		for ; runs > 0; runs-- {
			gap, n := binary.Uvarint(list)
			if n <= 0 {
				return dst, ErrCorrupt
			}
			// Each below the universe, so that their sum cannot wrap.
			length, m := binary.Uvarint(list[n:])
			if m <= 0 || gap >= uint64(universe) || length >= uint64(universe) || end+gap+length >= uint64(universe) {
				return dst, ErrCorrupt
			}
			list = list[n+m:]
			for v := end + gap; v <= end+gap+length; v++ {
				dst = append(dst, uint32(v))
			}
			end += gap + length + 1
		}
	case listEF:
		count, n := binary.Uvarint(list)
		if n <= 0 || count > uint64(universe) {
			return dst, ErrCorrupt
		}
		list = list[n:]
		low := efLow(int(count), universe)
		high := int(count) * int(low)
		if len(list)*8 < high+int(count)+universe>>low+1 {
			return dst, ErrCorrupt
		}
		i, bucket, last := 0, 0, int64(-1)
		for at := high; i < int(count) && at < len(list)*8; at++ {
			if list[at>>3]>>(at&7)&1 == 0 {
				bucket++

				continue
			}
			v := uint32(bucket) << low
			for k := uint(0); k < low; k++ {
				b := i*int(low) + int(k)
				v |= uint32(list[b>>3]>>(b&7)&1) << k
			}
			// The values ascend: low bits that do not order a bucket are corrupt.
			if int(v) >= universe || int64(v) <= last {
				return dst, ErrCorrupt
			}
			dst, last = append(dst, v), int64(v)
			i++
		}
		if i != int(count) {
			return dst, ErrCorrupt
		}
	default:
		return dst, ErrCorrupt
	}

	return dst, nil
}
