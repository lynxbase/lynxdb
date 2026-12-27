package part

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"
)

// The rows of a flat chunk of templated lines hold few distinct sets of the
// words that the block lists. Its index can then group the rows by that set:
// lists range over the groups, and a code per row names its group, which
// costs less than lists over the rows when the groups are few. Group 0 is
// the rows that hold no listed word, those without a value among them. The
// codes follow the lists in the lists section, each of the bits that the
// number of groups less one takes, row after row.

// groupBuffers holds what grouping the rows of a block reuses.
type groupBuffers struct {
	// valAt bounds, per value, its listed words in valWords, in the order
	// of the directory; fill is the next place of each.
	valAt, valWords, fill []uint32
	// slots finds a group by its words, rep holds a value of each group,
	// valGroup the group of each value.
	slots         []int32
	rep, valGroup []uint32
	// listAt bounds the groups of each word in lists.
	listAt, lists []uint32
	groupCounts   []uint32
	forms, sizes  []uint16
	codesBuf      []byte
	tail          []byte
}

// minGroupedCodesSectionBytes is the minimum raw group-codes size for which a
// factorized WordIndex splits its posting lists into multi-section layout so
// group codes occupy an isolated trailing section and stay unloaded on
// group-count or empty-intersection queries.
const minGroupedCodesSectionBytes = 4096

// partitionGroupedListSections partitions frequency-ordered tokens of a grouped
// WordIndex into 2..maxListSections mini-sections when either the posting lists
// exceed listSectionMinRaw or the trailing group codes warrant isolation.
func partitionGroupedListSections(order []int32, secOf *[]uint8, numTokens, codesBytes int, secRaw *[maxListSections]uint32, sizeOf func(tok int32) uint16) int {
	if secCount := partitionListSectionsCore(order, secOf, numTokens, secRaw, sizeOf); secCount >= 2 {
		return secCount
	}
	if codesBytes < minGroupedCodesSectionBytes || len(order) < 2 {
		return 1
	}
	totalRaw, nonEmpty := 0, 0
	for _, tok := range order {
		if sz := int(sizeOf(tok)); sz > 0 {
			totalRaw += sz
			nonEmpty++
		}
	}
	if totalRaw < 2 || nonEmpty < 2 {
		return 1
	}
	so := grow(*secOf, numTokens)
	*secRaw = [maxListSections]uint32{}
	half := totalRaw / 2
	k, curRaw := 0, 0
	remNonEmpty := nonEmpty
	for _, tok := range order {
		sz := int(sizeOf(tok))
		if k == 0 && sz > 0 && curRaw > 0 && (curRaw >= half || remNonEmpty == 1) {
			k = 1
			curRaw = 0
		}
		so[tok] = uint8(k)
		if sz > 0 {
			curRaw += sz
			secRaw[k] += uint32(sz)
			remNonEmpty--
		}
	}
	*secOf = so
	if secRaw[0] == 0 || secRaw[1] == 0 {
		return 1
	}

	return 2
}

// encodeGroups returns the index of the words of order, of the flat column
// c, with lists over the groups of its rows, and the stored bytes of its
// lists section; it reports false, early, for more than most groups.
func (w *Writer) encodeGroups(c *indexColumn, order []int32, most int) (index []byte, lists int, ok bool) {
	ix, g := &w.ix, &w.ix.groups
	byWord := w.sortWords(c, order)
	values := c.values
	at := grow(g.valAt, values+1)
	clear(at)
	hasAllRows := false
	for _, i := range byWord {
		t := &ix.tokens[i]
		if t.rows == uint32(values) {
			hasAllRows = true

			continue
		}
		for _, v := range w.groupPostings(t) {
			at[v+1]++
		}
	}
	for v := range values {
		at[v+1] += at[v]
	}
	words, fill := grow(g.valWords, int(at[values])), grow(g.fill, values)
	copy(fill, at[:values])
	for j, i := range byWord {
		t := &ix.tokens[i]
		if t.rows == uint32(values) {
			continue
		}
		for _, v := range w.groupPostings(t) {
			words[fill[v]] = uint32(j)
			fill[v]++
		}
	}
	// Values with the same words share a group, found by a hash of them
	// and an equal list. Words present in every value (t.rows == values)
	// cannot split two values and are omitted from valWords/hashing; rows
	// holding only those words share emptyGroup instead of group 0.
	size := 1 << bits.Len(uint(2*values+1))
	slots := grow(g.slots, size)
	for i := range slots {
		slots[i] = -1
	}
	mask := uint64(size - 1)
	rep, groupOf := append(g.rep[:0], 0), grow(g.valGroup, values)
	var emptyGroup uint32
	for v := range values {
		ws := words[at[v]:at[v+1]]
		if len(ws) == 0 {
			if !hasAllRows {
				groupOf[v] = 0

				continue
			}
			if emptyGroup == 0 {
				if len(rep) == most {
					g.valAt, g.valWords, g.fill, g.slots, g.rep, g.valGroup = at, words, fill, slots, rep, groupOf

					return nil, 0, false
				}
				emptyGroup = uint32(len(rep))
				rep = append(rep, uint32(v))
			}
			groupOf[v] = emptyGroup

			continue
		}
		h := uint64(len(ws))
		for _, x := range ws {
			h = (h ^ uint64(x)) * 0x9e3779b97f4a7c15
			h ^= h >> 29
		}
		s := h & mask
		for {
			k := slots[s]
			if k < 0 {
				if len(rep) == most {
					g.valAt, g.valWords, g.fill, g.slots, g.rep, g.valGroup = at, words, fill, slots, rep, groupOf

					return nil, 0, false
				}
				slots[s] = int32(len(rep))
				groupOf[v] = uint32(len(rep))
				rep = append(rep, uint32(v))

				break
			}
			if r := rep[k]; slices.Equal(words[at[r]:at[r+1]], ws) {
				groupOf[v] = uint32(k)

				break
			}
			s = (s + 1) & mask
		}
	}
	groups := len(rep)
	// The groups of each word, ascending.
	listAt := grow(g.listAt, len(byWord)+1)
	clear(listAt)
	for k := 1; k < groups; k++ {
		r := rep[k]
		for _, j := range words[at[r]:at[r+1]] {
			listAt[j+1]++
		}
	}
	if hasAllRows {
		for j, i := range byWord {
			if ix.tokens[i].rows == uint32(values) {
				listAt[j+1] = uint32(groups - 1)
			}
		}
	}
	for j := range byWord {
		listAt[j+1] += listAt[j]
	}
	glists := grow(g.lists, int(listAt[len(byWord)]))
	fill = grow(fill, len(byWord))
	copy(fill, listAt[:len(byWord)])
	for k := 1; k < groups; k++ {
		r := rep[k]
		for _, j := range words[at[r]:at[r+1]] {
			glists[fill[j]] = uint32(k)
			fill[j]++
		}
	}
	if hasAllRows {
		for j, i := range byWord {
			if ix.tokens[i].rows == uint32(values) {
				dst := glists[fill[j] : fill[j]+uint32(groups-1)]
				for k := range dst {
					dst[k] = uint32(k + 1)
				}
				fill[j] += uint32(groups - 1)
			}
		}
	}
	forms, sizes := g.forms[:0], g.sizes[:0]
	totalListsRaw := 0
	for j := range byWord {
		ids := glists[listAt[j]:listAt[j+1]]
		form, n := listForm(ids, groups)
		forms, sizes = append(forms, form), append(sizes, n)
		totalListsRaw += int(n)
	}
	width := groupWidth(groups)
	codesBytes := (w.blockRows*int(width) + 7) / 8
	groupCounts := grow(g.groupCounts, groups)
	clear(groupCounts)
	groupCounts[0] = uint32(w.blockRows - values)
	for _, grp := range groupOf[:values] {
		groupCounts[grp]++
	}
	g.valAt, g.valWords, g.fill, g.slots, g.rep, g.valGroup = at, words, fill, slots, rep, groupOf
	g.listAt, g.lists, g.groupCounts, g.forms, g.sizes = listAt, glists, groupCounts, forms, sizes

	if (totalListsRaw > listSectionMinRaw || (codesBytes >= minGroupedCodesSectionBytes && totalListsRaw >= 2)) && len(byWord) >= 2 {
		// Map token ID -> lexicographic index j in byWord so partitionGroupedListSections
		// can look up each token's grouped list size while walking order (freq desc).
		tokPos := grow(ix.last, len(ix.tokens))
		for j, tok := range byWord {
			tokPos[tok] = uint32(j)
		}
		ix.last = tokPos
		var secRaw [maxListSections]uint32
		secCount := partitionGroupedListSections(order, &ix.secOf, len(ix.tokens), codesBytes, &secRaw, func(tok int32) uint16 {
			return sizes[tokPos[tok]]
		})
		if secCount >= 2 {
			var secStart [maxListSections + 1]uint32
			for k := range secCount {
				secStart[k+1] = secStart[k] + secRaw[k]
			}
			secCursor := secStart
			data := grow(ix.lists, totalListsRaw)
			wordSec := grow(ix.wordSec, (len(byWord)+1)/2)
			clear(wordSec)
			for j, tok := range byWord {
				k := ix.secOf[tok]
				pos := secCursor[k]
				end := pos + uint32(sizes[j])
				ids := glists[listAt[j]:listAt[j+1]]
				appendList(data[pos:pos:end], ids, groups, forms[j])
				secCursor[k] = end
				wordSec[j>>1] |= k << ((uint(j) & 1) * 4)
			}
			ix.lists, ix.wordSec = data, wordSec
			var secDescs [maxListSections + 1]listSectionDesc
			section := ix.section[:0]
			for k := range secCount {
				before := len(section)
				section = w.blobs.appendBlob(section, data[secStart[k]:secStart[k+1]], &w.e.zbuf)
				blob := section[before:]
				secDescs[k] = listSectionDesc{
					storedLen: uint32(len(blob)),
					crc:       crc32.Checksum(blob, castagnoli),
				}
			}
			codesRaw := grow(g.codesBuf, codesBytes)
			clear(codesRaw)
			for v := range values {
				row := v
				if c.col != nil && c.col.Sparse {
					row = c.col.Row(v)
				}
				setBits(codesRaw, row*int(width), uint64(groupOf[v]), width)
			}
			g.codesBuf = codesRaw
			before := len(section)
			section = w.blobs.appendBlob(section, codesRaw, &w.e.zbuf)
			codesBlob := section[before:]
			secDescs[secCount] = listSectionDesc{
				storedLen: uint32(len(codesBlob)),
				crc:       crc32.Checksum(codesBlob, castagnoli),
			}
			ix.section = section

			return w.appendWordDirectory(c, section, byWord, forms, sizes, w.blockRows, groups, groupCounts, wordSec, secDescs[:secCount+1], secCount), len(section), true
		}
	}

	data := ix.lists[:0]
	for j := range byWord {
		ids := glists[listAt[j]:listAt[j+1]]
		data = appendList(data, ids, groups, forms[j])
	}
	codes := len(data)
	data = append(data, make([]byte, codesBytes)...)
	for v := range values {
		row := v
		if c.col != nil && c.col.Sparse {
			row = c.col.Row(v)
		}
		setBits(data[codes:], row*int(width), uint64(groupOf[v]), width)
	}
	ix.lists = data
	section := w.blobs.appendBlob(ix.section[:0], data, &w.e.zbuf)
	ix.section = section

	return w.appendWordDirectory(c, section, byWord, forms, sizes, w.blockRows, groups, groupCounts, nil, nil, 0), len(section), true
}

// groupWidth returns the bits of the code of a group among groups.
func groupWidth(groups int) uint { return uint(max(bits.Len(uint(groups-1)), 1)) }

// appendFrontCodedWord appends one front-coded word to dst.
func appendFrontCodedWord(dst, prev, word []byte, bucketStart bool) []byte {
	if bucketStart {
		dst = append(dst, byte(len(word)))

		return append(dst, word...)
	}
	shared := commonPrefix(prev, word)
	dst = append(dst, byte(shared), byte(len(word)-shared))

	return append(dst, word[shared:]...)
}

// appendWordDirTail appends wordSec, bucket offsets, optional secTable,
// optional groupCounts, optional UnlistedSummary, and the 28-byte CRC-sealed
// trailer to out starting from directory base dirBase.
func appendWordDirTail(out []byte, dirBase int, listsSection []byte, wordsBytes, numWords, universe, groups int, groupCounts []uint32, complete bool, summary *UnlistedSummary, wordSec []byte, buckets []uint32, secDescs []listSectionDesc, numListSecs int) []byte {
	if numListSecs >= 2 {
		out = append(out, wordSec...)
	}
	for _, at := range buckets {
		out = binary.LittleEndian.AppendUint32(out, at)
	}
	var listsOrTableCRC uint32
	groupsWord := uint32(groups)
	if numListSecs >= 2 {
		secTableStart := len(out)
		out = append(out, byte(numListSecs))
		for _, sd := range secDescs {
			out = binary.LittleEndian.AppendUint32(out, sd.off)
			out = binary.LittleEndian.AppendUint32(out, sd.storedLen)
			out = binary.LittleEndian.AppendUint32(out, sd.crc)
		}
		listsOrTableCRC = crc32.Checksum(out[secTableStart:], castagnoli)
		groupsWord |= flagIndexSections
	} else {
		listsOrTableCRC = crc32.Checksum(listsSection, castagnoli)
	}
	if groups > 0 && len(groupCounts) == groups {
		if universe <= math.MaxUint16 {
			for _, cnt := range groupCounts {
				out = binary.LittleEndian.AppendUint16(out, uint16(cnt))
			}
		} else {
			for _, cnt := range groupCounts {
				out = binary.LittleEndian.AppendUint32(out, cnt)
			}
		}
		groupsWord |= flagIndexGroupCounts
	}
	if complete {
		groupsWord |= flagIndexComplete
	} else if summary != nil && summary.hasNonHex() {
		var sumBuf [unlistedSummaryV2Total]byte
		summary.put(sumBuf[:])
		out = append(out, sumBuf[:]...)
		groupsWord |= flagIndexSummary | flagIndexSummaryExt | flagIndexSummaryV2
	} else {
		var sumBuf [unlistedSummaryFullSize]byte
		if summary != nil {
			summary.put(sumBuf[:])
		}
		out = append(out, sumBuf[:]...)
		groupsWord |= flagIndexSummary | flagIndexSummaryExt
	}
	out = binary.LittleEndian.AppendUint32(out, uint32(numWords))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(listsSection)))
	out = binary.LittleEndian.AppendUint32(out, uint32(wordsBytes))
	out = binary.LittleEndian.AppendUint32(out, uint32(universe))
	out = binary.LittleEndian.AppendUint32(out, groupsWord)
	out = binary.LittleEndian.AppendUint32(out, listsOrTableCRC)
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(out[dirBase:], castagnoli))

	return out
}

// appendWordDirectory returns the index of the lists section and the words of
// byWord, of column c, whose lists have the forms and sizes given, nil for
// those of their tokens: lists over universe values, or over groups of them.
// When numListSecs >= 2, wordSec holds packed 4-bit section indices per word
// and secDescs holds numListSecs (or numListSecs+1 when groups > 0) section
// descriptors written as secTable after buckets.
func (w *Writer) appendWordDirectory(c *indexColumn, section []byte, byWord []int32, forms, sizes []uint16, universe, groups int, groupCounts []uint32, wordSec []byte, secDescs []listSectionDesc, numListSecs int) []byte {
	ix := &w.ix
	out := append(ix.index[:0], section...)
	from := len(out)
	buckets := ix.buckets[:0]
	var prev []byte
	for j, i := range byWord {
		word := w.word(c, i)
		bucketStart := j%wordBucket == 0
		if bucketStart {
			buckets = append(buckets, uint32(len(out)-from))
		}
		out = appendFrontCodedWord(out, prev, word, bucketStart)
		prev = word
	}
	words := len(out) - from
	for j, i := range byWord {
		t := &ix.tokens[i]
		form, metaVal := t.form, t.size
		if forms != nil {
			form, metaVal = forms[j], sizes[j]
			if form == listSingle {
				metaVal = uint16(ix.groups.lists[ix.groups.listAt[j]])
			}
		} else if form == listSingle {
			metaVal = uint16(w.listIDs(c, t)[0])
		}
		out = binary.LittleEndian.AppendUint16(out, uint16(t.rows-1))
		out = binary.LittleEndian.AppendUint16(out, form<<14|metaVal)
	}
	ix.buckets = buckets
	complete := !c.hasOverflow && len(byWord) == c.keysTo-c.keysFrom
	// When !complete, passing nil summary reserves 120 zero bytes that
	// fillUnlistedSummary populates once the winning index is chosen.
	out = appendWordDirTail(out, from, section, words, len(byWord), universe, groups, groupCounts, complete, nil, wordSec, buckets, secDescs, numListSecs)
	ix.index = out

	return out
}

// commonPrefix returns the bytes that a and b start with alike, eight at a
// time while there are eight.
func commonPrefix(a, b []byte) int {
	n, i := min(len(a), len(b)), 0
	for ; i+8 <= n; i += 8 {
		if x := binary.LittleEndian.Uint64(a[i:]) ^ binary.LittleEndian.Uint64(b[i:]); x != 0 {
			return i + bits.TrailingZeros64(x)/8
		}
	}
	for ; i < n; i++ {
		if a[i] != b[i] {
			return i
		}
	}

	return n
}

// groupRows appends to dst the rows whose group is among the ascending
// groups, of the codes of rows rows in codes.
func (x *WordIndex) groupRows(dst []uint32, groups []uint32) []uint32 {
	member := grow(x.member, (x.groups+63)/64)
	clear(member)
	for _, k := range groups {
		member[k>>6] |= 1 << (k & 63)
	}
	x.member = member
	for r, k := range x.codes {
		if member[k>>6]&(1<<(k&63)) != 0 {
			dst = append(dst, uint32(r))
		}
	}

	return dst
}

// readCodes unpacks the codes of the rows, which follow the lists in the
// decoded lists section from at on.
func (x *WordIndex) readCodes(at int) error {
	return x.readCodesSlice(x.decoded[at:])
}

// readCodesSlice unpacks the group codes of every row from packed.
func (x *WordIndex) readCodesSlice(packed []byte) error {
	width := groupWidth(x.groups)
	if len(packed) != (x.universe*int(width)+7)/8 {
		return ErrCorrupt
	}
	codes, mask := grow(x.codes, x.universe), uint64(1)<<width-1
	for r := range codes {
		b := r * int(width)
		var v uint64
		if b>>3+8 <= len(packed) {
			v = binary.LittleEndian.Uint64(packed[b>>3:]) >> (b & 7) & mask
		} else {
			for k := range int(width) {
				v |= uint64(packed[(b+k)>>3]>>((b+k)&7)&1) << k
			}
		}
		if v >= uint64(x.groups) {
			return ErrCorrupt
		}
		codes[r] = uint32(v)
	}
	x.codes = codes

	return nil
}
