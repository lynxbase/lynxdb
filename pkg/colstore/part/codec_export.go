package part

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// Exported format constants shared between LXPT v1 (.part) and LXIX v1 (.lxidx).
const (
	FilterEntrySize          = filterEntrySize
	FilterPageSize           = filterPage
	FilterPageBlocks         = pageBlocks
	FilterColumnBytes        = filterColumnBytes
	DefaultFilterStripes     = filterStripes
	MaxFilterStripes         = maxFilterStripes
	DefaultFilterGroupBlocks = filterGroupBlocks
	MaxColumnNgrams          = maxColumnNgrams
	MaxNumFilterTokens       = maxNumFilterTokens
	MaxNumRanges             = maxNumRanges
	MaxCounted               = maxCounted
	MaxCountedBytes          = maxCountedBytes
	MaxWordBytes             = maxWordBytes
	MaxSearchNumber          = maxSearchNumber
	MaxFloatSearchNumber     = maxFloatSearchNumber
	DenseRangeMin            = denseRangeMin
)

// FilterEntry is one decoded 16-byte entry from FilterGroupMeta.Entries.
type FilterEntry struct {
	ColumnID     uint32
	Kind         uint8
	CellsLog     uint8
	Flags        uint8
	Pieces       uint32
	BeforeBlocks uint32
}

// DecodeFilterEntry decodes entry idx from flat 16-byte FilterGroupMeta.Entries.
func DecodeFilterEntry(entries []byte, idx int) (FilterEntry, bool) {
	if idx < 0 || len(entries)%filterEntrySize != 0 || (idx+1)*filterEntrySize > len(entries) {
		return FilterEntry{}, false
	}
	e := entries[idx*filterEntrySize : (idx+1)*filterEntrySize]
	if e[5] > 31 || e[7] != 0 {
		return FilterEntry{}, false
	}

	return FilterEntry{
		ColumnID:     binary.LittleEndian.Uint32(e[0:]),
		Kind:         e[4],
		CellsLog:     e[5],
		Flags:        e[6],
		Pieces:       binary.LittleEndian.Uint32(e[8:]),
		BeforeBlocks: binary.LittleEndian.Uint32(e[12:]),
	}, true
}

// FilterGroupEncodedSize returns the exact byte length of a 4 KiB CRC32C-framed
// striped filter group with stripeBlocks blocks per stripe and stripes stripes.
func FilterGroupEncodedSize(stripeBlocks, stripes uint64) (uint64, bool) {
	return filterGroupEncodedSize(stripeBlocks, stripes)
}

// FilterStripeSpan returns the 4 KiB-aligned [off, end) byte span inside an
// encoded filter group covering stripe [0..meta.Stripes).
func FilterStripeSpan(meta FilterGroupMeta, groupSize uint64, stripe uint64) (off, end uint64, ok bool) {
	stripes := uint64(meta.Stripes)
	stripeBlocks := uint64(meta.StripeBlocks)
	expectedSize, valid := filterGroupEncodedSize(stripeBlocks, stripes)
	if !valid || groupSize != expectedSize || stripe >= stripes {
		return 0, 0, false
	}
	firstPage := (stripe * stripeBlocks) / pageBlocks
	lastBlock := (stripe+1)*stripeBlocks - 1
	endPage := lastBlock/pageBlocks + 1
	off = firstPage * filterPage
	end = min(endPage*filterPage, groupSize)

	return off, end, true
}

// FilterSpec describes one block/row-group filter inside a striped filter group.
type FilterSpec struct {
	ColumnID uint32 // pathID or NoPath
	Kind     uint8  // vec.Kind (0 for shared string, KindInt for numeric)
	CellsLog uint8  // log2(cell count)
	Flags    uint8  // FilterPrefix4, FilterNgram, FilterCharsOnly
	Data     []byte // raw unstriped cell bytes (multiple of tokenfilter.BlockBytes)
}

// FilterGroupMeta describes an encoded striped filter group and its entry table.
type FilterGroupMeta struct {
	Stripes      uint32
	StripeBlocks uint32
	Entries      []byte // flat 16-byte filterEntry records (same layout as SEC_FILTERS)
}

// FilterGroupScratch holds reusable buffers for EncodeFilterGroup.
type FilterGroupScratch struct {
	entries []byte
	order   []int32
}

func filterGroupEncodedSize(stripeBlocks, stripes uint64) (uint64, bool) {
	if stripes == 0 || stripeBlocks == 0 || stripes&(stripes-1) != 0 {
		return 0, false
	}
	if stripeBlocks > (maxFilterBlocks-1)/stripes {
		return 0, false
	}
	blocks := stripeBlocks * stripes
	pages := (blocks + pageBlocks - 1) / pageBlocks

	return (blocks + pages) * tokenfilter.BlockBytes, true
}

func parseFilterGroupEntry(meta FilterGroupMeta, groupSize uint64, filterIdx int) (stripes, stripeBlocks, cells, perStripe, before, size uint64, ok bool) {
	stripes = uint64(meta.Stripes)
	stripeBlocks = uint64(meta.StripeBlocks)
	expectedSize, valid := filterGroupEncodedSize(stripeBlocks, stripes)
	if !valid || groupSize != expectedSize {
		return 0, 0, 0, 0, 0, 0, false
	}
	if len(meta.Entries)%filterEntrySize != 0 || filterIdx < 0 || (filterIdx+1)*filterEntrySize > len(meta.Entries) {
		return 0, 0, 0, 0, 0, 0, false
	}
	e := meta.Entries[filterIdx*filterEntrySize : (filterIdx+1)*filterEntrySize]
	if e[5] > 31 || e[7] != 0 {
		return 0, 0, 0, 0, 0, 0, false
	}
	cells = uint64(1) << e[5]
	pieces := uint64(binary.LittleEndian.Uint32(e[8:]))
	before = uint64(binary.LittleEndian.Uint32(e[12:]))
	if cells%stripes != 0 || pieces == 0 || pieces > stripeBlocks || before > stripeBlocks-pieces {
		return 0, 0, 0, 0, 0, 0, false
	}
	perStripe = cells / stripes
	if pieces%perStripe != 0 {
		return 0, 0, 0, 0, 0, 0, false
	}
	size = pieces / perStripe

	return stripes, stripeBlocks, cells, perStripe, before, size, true
}

// EncodeFilterGroup stripes specs into 4 KiB CRC32C-framed pages appended to dst.
// Returns the appended page slice and FilterGroupMeta for direct storage in .part or .lxidx.
// When scratch is non-nil, meta.Entries aliases memory inside scratch and is
// overwritten on the next call using the same scratch.
func EncodeFilterGroup(dst []byte, specs []FilterSpec, stripes int, scratch *FilterGroupScratch) ([]byte, FilterGroupMeta, error) {
	if len(specs) == 0 || stripes <= 0 || stripes&(stripes-1) != 0 || uint64(stripes) > math.MaxUint32 {
		return dst, FilterGroupMeta{}, ErrCorrupt
	}
	if scratch == nil {
		scratch = &FilterGroupScratch{}
	}
	entries := scratch.entries[:0]
	entries = slices.Grow(entries, len(specs)*filterEntrySize)
	uStripes := uint64(stripes)
	var stripeBlocks uint64
	for i := range specs {
		sp := &specs[i]
		if sp.CellsLog > 31 || sp.Flags&^(FilterPrefix4|FilterNgram|FilterCharsOnly) != 0 {
			return dst, FilterGroupMeta{}, ErrCorrupt
		}
		cells := uint64(1) << sp.CellsLog
		if cells%uStripes != 0 || len(sp.Data) == 0 || len(sp.Data)%tokenfilter.BlockBytes != 0 {
			return dst, FilterGroupMeta{}, ErrCorrupt
		}
		totalBlocks := uint64(len(sp.Data) / tokenfilter.BlockBytes)
		if totalBlocks%cells != 0 {
			return dst, FilterGroupMeta{}, ErrCorrupt
		}
		pieces := totalBlocks / uStripes
		if pieces == 0 || pieces > math.MaxUint32 || stripeBlocks > math.MaxUint32-pieces {
			return dst, FilterGroupMeta{}, ErrCorrupt
		}
		stripeBlocks += pieces
		entries = binary.LittleEndian.AppendUint32(entries, sp.ColumnID)
		entries = append(entries, sp.Kind, sp.CellsLog, sp.Flags, 0)
		entries = binary.LittleEndian.AppendUint32(entries, uint32(pieces))
		entries = binary.LittleEndian.AppendUint32(entries, 0)
	}
	encodedSize, ok := filterGroupEncodedSize(stripeBlocks, uStripes)
	if !ok || encodedSize > math.MaxInt {
		return dst, FilterGroupMeta{}, ErrCorrupt
	}
	order, orderedStripeBlocks := orderFilterEntries(entries, scratch.order)
	scratch.entries, scratch.order = entries, order

	origLen := len(dst)
	dst = slices.Grow(dst, int(encodedSize))
	placed := 0
	for k := range stripes {
		for _, idx := range order {
			piece := int(binary.LittleEndian.Uint32(entries[int(idx)*filterEntrySize+8:])) * tokenfilter.BlockBytes
			src := specs[idx].Data[k*piece : (k+1)*piece]
			dst, placed, _ = appendFilterPiece(dst, src, placed, 0)
		}
	}
	sealFilterPages(dst[origLen:])

	return dst, FilterGroupMeta{
		Stripes:      uint32(stripes),
		StripeBlocks: orderedStripeBlocks,
		Entries:      entries,
	}, nil
}

// FilterStripeRange returns the exact [off, end) byte span inside an encoded
// filter group needed to probe hash h against filter entry filterIdx (for
// single-range S3 GETs).
func FilterStripeRange(meta FilterGroupMeta, groupSize uint64, filterIdx int, h uint64) (off, end uint64, ok bool) {
	stripes, stripeBlocks, cells, perStripe, before, size, valid := parseFilterGroupEntry(meta, groupSize, filterIdx)
	if !valid {
		return 0, 0, false
	}
	stripe := uint64(tokenfilter.Block(h, int(stripes)))
	cell := uint64(tokenfilter.Block(h, int(cells)))
	n := stripe*stripeBlocks + before + (cell-stripe*perStripe)*size
	firstPage := n / pageBlocks
	lastPage := (n + size - 1) / pageBlocks
	off = firstPage * filterPage
	end = min((lastPage+1)*filterPage, groupSize)

	return off, end, true
}

// ProbeFilterGroupSlice probes hashes (all-of when matchAll is true, any-of when false)
// against an already-fetched filter group or stripe slice starting at sliceBaseOff,
// verifying 4 KiB page CRC32Cs on demand via verified bitmap (may be nil for stateless
// one-shot; otherwise one bit per 4 KiB page in [0, (groupSize+4095)/4096)).
func ProbeFilterGroupSlice(meta FilterGroupMeta, groupSize uint64, sliceBaseOff uint64, slice []byte, filterIdx int, hashes []uint64, matchAll bool, verified []uint64) (bool, error) {
	stripes, stripeBlocks, cells, perStripe, before, size, valid := parseFilterGroupEntry(meta, groupSize, filterIdx)
	if !valid {
		return false, ErrCorrupt
	}
	if len(hashes) == 0 {
		return matchAll, nil
	}
	sliceLen := uint64(len(slice))
	for _, h := range hashes {
		stripe := uint64(tokenfilter.Block(h, int(stripes)))
		cell := uint64(tokenfilter.Block(h, int(cells)))
		n := stripe*stripeBlocks + before + (cell-stripe*perStripe)*size
		firstPage := n / pageBlocks
		lastPage := (n + size - 1) / pageBlocks
		for pg := firstPage; pg <= lastPage; pg++ {
			pgOff := pg * filterPage
			pgEnd := min((pg+1)*filterPage, groupSize)
			if pgOff < sliceBaseOff || pgEnd < pgOff || pgEnd-sliceBaseOff > sliceLen {
				return false, ErrCorrupt
			}
			wordIdx := pg >> 6
			bit := uint64(1) << (pg & 63)
			if wordIdx < uint64(len(verified)) && verified[wordIdx]&bit != 0 {
				continue
			}
			page := slice[pgOff-sliceBaseOff : pgEnd-sliceBaseOff]
			if !verifyFilterPageCRC(page) {
				return false, ErrCorrupt
			}
			if wordIdx < uint64(len(verified)) {
				verified[wordIdx] |= bit
			}
		}
		at := n - firstPage*pageBlocks
		var may bool
		if at+size <= pageBlocks {
			from := firstPage*filterPage + (1+at)*tokenfilter.BlockBytes - sliceBaseOff
			may = tokenfilter.CellMayContain(slice[from:from+size*tokenfilter.BlockBytes], h, int(cells))
		} else {
			may = splitCellMayContainFrom(slice, sliceBaseOff, 0, n, size, h, int(cells))
		}
		if matchAll {
			if !may {
				return false, nil
			}
		} else if may {
			return true, nil
		}
	}

	return matchAll, nil
}

// WordPosting pairs a folded token word with its sorted posting IDs (row or dict entry IDs).
type WordPosting struct {
	Word []byte
	IDs  []uint32
	Rows uint32 // exact matching row count (equals len(IDs) for flat row postings)
}

// WordIndexSplitInput configures EncodeWordIndexSplit for one column of a block or Parquet row group.
type WordIndexSplitInput struct {
	Universe int
	Postings []WordPosting // sorted or unsorted (sorted internally if needed)
	Complete bool          // true if Postings covers every distinct token
	Summary  UnlistedSummary
	Groups   int      // optional row-group compression (0 if unused)
	Codes    []uint32 // optional row->group codes when Groups > 0
}

// WordIndexScratch holds reusable buffers for EncodeWordIndexSplit and EncodeWordIndexBudgeted.
type WordIndexScratch struct {
	blobs    blobCodec
	zbuf     []byte
	byWord   []int32
	byFreq   []int32
	forms    []uint16
	sizes    []uint16
	secOf    []uint8
	wordSec  []byte
	lists    []byte
	codesBuf []byte
	buckets  []uint32

	// Reusable scratch for EncodeWordIndexBudgeted / factorWordGroupsScratch.
	ranked     []WordPosting
	tryLists   []byte
	tryDir     []byte
	bestLists  []byte
	bestDir    []byte
	gLists     []byte
	gDir       []byte
	grpAt      []uint32
	grpWords   []uint32
	grpFill    []uint32
	grpSlots   []int32
	grpRep     []uint32
	grpCodes   []uint32
	grpListAt  []uint32
	grpLists   []uint32
	grpCounts  []uint32
	grpGrouped []WordPosting
}

// EncodeWordIndexSplit encodes a WordIndex into separate lists and directory byte slices
// (identical to LXPT v1 WordIndex mini-section format) using caller scratch.
func EncodeWordIndexSplit(listsDst, dirDst []byte, in WordIndexSplitInput, scratch *WordIndexScratch) (lists, dir []byte, err error) {
	if in.Universe <= 0 || uint64(in.Universe) > math.MaxUint32 {
		return listsDst, dirDst, ErrCorrupt
	}
	if in.Groups < 0 || uint64(in.Groups) > uint64(indexGroupsMask) {
		return listsDst, dirDst, ErrCorrupt
	}
	listUniverse := in.Universe
	if in.Groups > 0 {
		if in.Groups > in.Universe+1 || len(in.Codes) != in.Universe {
			return listsDst, dirDst, ErrCorrupt
		}
		for _, c := range in.Codes {
			if c >= uint32(in.Groups) {
				return listsDst, dirDst, ErrCorrupt
			}
		}
		listUniverse = in.Groups
	}
	if scratch == nil {
		scratch = &WordIndexScratch{}
	}
	n := len(in.Postings)
	forms := grow(scratch.forms, n)
	sizes := grow(scratch.sizes, n)
	byWord := grow(scratch.byWord, n)
	totalRaw := 0
	sortedWords := true
	for i := range n {
		p := &in.Postings[i]
		if len(p.Word) == 0 || len(p.Word) > maxWordBytes || p.Rows == 0 || p.Rows > 1<<16 || len(p.IDs) == 0 {
			return listsDst, dirDst, ErrCorrupt
		}
		prevID := uint32(0)
		for k, id := range p.IDs {
			if uint64(id) >= uint64(listUniverse) || (k > 0 && id <= prevID) {
				return listsDst, dirDst, ErrCorrupt
			}
			prevID = id
		}
		form, sz := listForm(p.IDs, listUniverse)
		if int(sz) > maxListBytes {
			return listsDst, dirDst, ErrCorrupt
		}
		forms[i], sizes[i] = form, sz
		totalRaw += int(sz)
		byWord[i] = int32(i)
		if i > 0 && sortedWords {
			c := bytes.Compare(in.Postings[i-1].Word, p.Word)
			if c == 0 {
				return listsDst, dirDst, ErrCorrupt
			}
			if c > 0 {
				sortedWords = false
			}
		}
	}
	if !sortedWords {
		slices.SortFunc(byWord, func(a, b int32) int {
			return bytes.Compare(in.Postings[a].Word, in.Postings[b].Word)
		})
		for i := 1; i < n; i++ {
			if bytes.Equal(in.Postings[byWord[i-1]].Word, in.Postings[byWord[i]].Word) {
				return listsDst, dirDst, ErrCorrupt
			}
		}
	}
	scratch.forms, scratch.sizes, scratch.byWord = forms, sizes, byWord

	var secRaw [maxListSections]uint32
	secCount := 1
	codesBytes := 0
	if in.Groups > 0 {
		codesBytes = (in.Universe*int(groupWidth(in.Groups)) + 7) / 8
	}
	if (totalRaw > listSectionMinRaw || (in.Groups > 0 && codesBytes >= minGroupedCodesSectionBytes && totalRaw >= 2)) && n >= 2 {
		byFreq := grow(scratch.byFreq, n)
		freqSorted := true
		for i := range n {
			byFreq[i] = int32(i)
			if i > 0 && freqSorted {
				prev, cur := &in.Postings[i-1], &in.Postings[i]
				if prev.Rows < cur.Rows || (prev.Rows == cur.Rows && wordHasDigit(prev.Word) && !wordHasDigit(cur.Word)) {
					freqSorted = false
				}
			}
		}
		if !freqSorted {
			slices.SortStableFunc(byFreq, func(a, b int32) int {
				if r := cmp.Compare(in.Postings[b].Rows, in.Postings[a].Rows); r != 0 {
					return r
				}
				da, db := wordHasDigit(in.Postings[a].Word), wordHasDigit(in.Postings[b].Word)
				if da != db {
					if !da {
						return -1
					}

					return 1
				}

				return 0
			})
		}
		scratch.byFreq = byFreq
		if in.Groups > 0 {
			secCount = partitionGroupedListSections(byFreq, &scratch.secOf, n, codesBytes, &secRaw, func(tok int32) uint16 {
				return sizes[tok]
			})
		} else {
			secCount = partitionListSectionsCore(byFreq, &scratch.secOf, n, &secRaw, func(tok int32) uint16 {
				return sizes[tok]
			})
		}
	}

	listsBase := len(listsDst)
	var wordSec []byte
	var secDescsBuf [maxListSections + 1]listSectionDesc
	var secDescs []listSectionDesc
	if secCount >= 2 {
		var secStart [maxListSections + 1]uint32
		for k := range secCount {
			secStart[k+1] = secStart[k] + secRaw[k]
		}
		secCursor := secStart
		data := grow(scratch.lists, int(secStart[secCount]))
		wordSec = grow(scratch.wordSec, (n+1)/2)
		clear(wordSec)
		for j, idx := range byWord {
			k := scratch.secOf[idx]
			pos := secCursor[k]
			end := pos + uint32(sizes[idx])
			appendList(data[pos:pos:end], in.Postings[idx].IDs, listUniverse, forms[idx])
			secCursor[k] = end
			wordSec[j>>1] |= k << ((uint(j) & 1) * 4)
		}
		scratch.lists, scratch.wordSec = data, wordSec
		for k := range secCount {
			before := len(listsDst)
			listsDst = scratch.blobs.appendBlob(listsDst, data[secStart[k]:secStart[k+1]], &scratch.zbuf)
			blob := listsDst[before:]
			secDescsBuf[k] = listSectionDesc{
				off:       uint32(before - listsBase),
				storedLen: uint32(len(blob)),
				crc:       crc32.Checksum(blob, castagnoli),
			}
		}
		totalSecs := secCount
		if in.Groups > 0 {
			width := groupWidth(in.Groups)
			codesBytes := (in.Universe*int(width) + 7) / 8
			codesRaw := grow(scratch.codesBuf, codesBytes)
			clear(codesRaw)
			for r, code := range in.Codes {
				setBits(codesRaw, r*int(width), uint64(code), width)
			}
			scratch.codesBuf = codesRaw
			before := len(listsDst)
			listsDst = scratch.blobs.appendBlob(listsDst, codesRaw, &scratch.zbuf)
			codesBlob := listsDst[before:]
			secDescsBuf[secCount] = listSectionDesc{
				off:       uint32(before - listsBase),
				storedLen: uint32(len(codesBlob)),
				crc:       crc32.Checksum(codesBlob, castagnoli),
			}
			totalSecs++
		}
		secDescs = secDescsBuf[:totalSecs]
	} else {
		data := scratch.lists[:0]
		for _, idx := range byWord {
			data = appendList(data, in.Postings[idx].IDs, listUniverse, forms[idx])
		}
		if in.Groups > 0 {
			width := groupWidth(in.Groups)
			codesBytes := (in.Universe*int(width) + 7) / 8
			codesAt := len(data)
			data = append(data, make([]byte, codesBytes)...)
			for r, code := range in.Codes {
				setBits(data[codesAt:], r*int(width), uint64(code), width)
			}
		}
		scratch.lists = data
		listsDst = scratch.blobs.appendBlob(listsDst, data, &scratch.zbuf)
		secCount = 0
	}

	dirBase := len(dirDst)
	buckets := scratch.buckets[:0]
	var prev []byte
	for j, idx := range byWord {
		word := in.Postings[idx].Word
		bucketStart := j%wordBucket == 0
		if bucketStart {
			buckets = append(buckets, uint32(len(dirDst)-dirBase))
		}
		dirDst = appendFrontCodedWord(dirDst, prev, word, bucketStart)
		prev = word
	}
	wordsBytes := len(dirDst) - dirBase
	for _, idx := range byWord {
		metaVal := sizes[idx]
		if forms[idx] == listSingle {
			metaVal = uint16(in.Postings[idx].IDs[0])
		}
		dirDst = binary.LittleEndian.AppendUint16(dirDst, uint16(in.Postings[idx].Rows-1))
		dirDst = binary.LittleEndian.AppendUint16(dirDst, forms[idx]<<14|metaVal)
	}
	var groupCounts []uint32
	if in.Groups > 0 {
		groupCounts = grow(scratch.grpCounts, in.Groups)
		clear(groupCounts)
		for _, c := range in.Codes {
			groupCounts[c]++
		}
		scratch.grpCounts = groupCounts
	}
	scratch.buckets = buckets
	dirDst = appendWordDirTail(dirDst, dirBase, listsDst[listsBase:], wordsBytes, n, in.Universe, in.Groups, groupCounts, in.Complete, &in.Summary, wordSec, buckets, secDescs, secCount)

	return listsDst, dirDst, nil
}

// DecodeWordDir validates dir's CRC32C and trailer and binds x for zero-alloc
// Find / FindPrefix / Rows / CanSettlePrefix queries without touching lists bytes.
func DecodeWordDir(dir []byte, universe int, entries bool, x *WordIndex) error {
	if x == nil || universe < 1 {
		return ErrCorrupt
	}
	words, lists, wordBytes, stride, ok := parseWordDirShape(dir, wordDirSecAny, 0)
	if !ok {
		return ErrCorrupt
	}
	if crc32.Checksum(dir[:len(dir)-4], castagnoli) != binary.LittleEndian.Uint32(dir[len(dir)-4:]) {
		return ErrCorrupt
	}
	x.releaseMem()
	x.b, x.slot = nil, 0
	x.groupLists, x.groupListsOff = false, 0
	x.lists, x.listsOff = nil, 0
	if err := bindWordDir(dir, words, lists, wordBytes, stride, universe, entries, x); err != nil {
		x.words, x.meta, x.wordSec, x.buckets, x.groupCounts = nil, nil, nil, nil, nil
		x.n, x.listsLen, x.secCount = 0, 0, 0

		return err
	}

	return nil
}

// DecodeWordLists binds an already-fetched lists slice (or single mini-section slice)
// to x so AppendList / AppendRange / OrWords decode postings with CRC32C verification.
func DecodeWordLists(x *WordIndex, lists []byte) error {
	if x == nil || x.b != nil || x.listsLen == 0 || len(lists) == 0 {
		return ErrCorrupt
	}
	if x.secCount == 0 {
		if uint64(len(lists)) != uint64(x.listsLen) || crc32.Checksum(lists, castagnoli) != x.listsCRC {
			return ErrCorrupt
		}
		x.lists = lists
		x.listsVerified = true
		x.read = false
		x.codesLoaded = false

		return nil
	}
	totalSecs := int(x.secCount)
	if x.hasCodesSec {
		totalSecs++
	}
	allFit := true
	for k := range totalSecs {
		d := &x.secDescs[k]
		if uint64(d.off) > uint64(len(lists)) || uint64(d.storedLen) > uint64(len(lists))-uint64(d.off) {
			allFit = false

			break
		}
	}
	if allFit {
		x.lists = lists
		x.secRaw = [maxListSections + 1][]byte{}
		x.secLoaded = 0
		x.codesLoaded = false
		x.offsReady = false

		return nil
	}
	crc := crc32.Checksum(lists, castagnoli)
	matched := false
	for k := range totalSecs {
		d := &x.secDescs[k]
		if d.storedLen == uint32(len(lists)) && d.crc == crc {
			x.secRaw[k] = lists
			if k < int(x.secCount) {
				x.secLoaded &^= uint16(1) << uint(k)
			} else {
				x.codesLoaded = false
			}
			matched = true
		}
	}
	if !matched {
		return ErrCorrupt
	}

	return nil
}

// MergeNumRanges sorts, coalesces, and bounds fallback numeric intervals to <= 4 disjoint ranges.
func MergeNumRanges(ranges [][2]uint64) [][2]uint64 {
	return mergeNumRanges(ranges)
}

// EncodeNumRanges delta-varint encodes one block/row-group's numeric fallback ranges into dst.
// ranges must be sorted, disjoint, and have at most 4 elements (as returned by MergeNumRanges).
func EncodeNumRanges(dst []byte, ranges [][2]uint64) []byte {
	return encodeNumRanges(dst, ranges)
}

// DecodeNumRanges decodes one block/row-group's numeric fallback ranges and returns the remaining slice.
func DecodeNumRanges(src []byte, dst [][2]uint64) (ranges [][2]uint64, rest []byte, err error) {
	return decodeNumRanges(src, dst)
}

// MayContainNumRange reports whether n (or float64 truncation of |n|) intersects ranges.
func MayContainNumRange(ranges [][2]uint64, n int64) bool {
	u := absInt64(n)
	if u > maxSearchNumber {
		return false
	}

	return mayContainNumRangeAbs(ranges, u, uint64(float64(u)))
}

// TimeCountScratch holds reusable buffers for EncodeTimeCounts.
type TimeCountScratch struct {
	buckets bucketScratch
}

// EncodeTimeCounts appends hierarchical UTC bucket histograms (day/hour/minute) for times into dst.
// minT and maxT must bound every timestamp in times (minT <= t <= maxT).
func EncodeTimeCounts(dst []byte, times []int64, minT, maxT int64, scratch *TimeCountScratch) []byte {
	if scratch == nil {
		scratch = &TimeCountScratch{}
	}

	return appendTimeCounts(dst, times, minT, maxT, &scratch.buckets)
}

// DecodeTimeCounts decodes the widest bucket record dividing granule ns (or narrowest when granule == 0).
func DecodeTimeCounts(blockRecords []byte, granule int64, dst []TimeCount) ([]TimeCount, int64, error) {
	return decodeTimeCounts(blockRecords, granule, dst)
}

// TimeCountsNoneWithin reports whether blockRecords proves zero rows exist inside [minT, maxT].
func TimeCountsNoneWithin(blockRecords []byte, minT, maxT int64) bool {
	return timeCountsNoneWithin(blockRecords, minT, maxT)
}

// AbsInt64 returns |v| as uint64 without overflowing on math.MinInt64.
func AbsInt64(v int64) uint64 { return absInt64(v) }

// IntAbsSpan returns the clamped [lo, hi] range of |v| <= MaxSearchNumber for
// an integer column in [minI, maxI], or ok=false if no value can match.
func IntAbsSpan(minI, maxI int64) (lo, hi uint64, ok bool) { return intAbsSpan(minI, maxI) }

// FloatAbsSpan returns a conservative [lo, hi] range of trunc(|v|) <=
// MaxFloatSearchNumber for a float column in [minF, maxF].
func FloatAbsSpan(minF, maxF float64) (lo, hi uint64, ok bool) { return floatAbsSpan(minF, maxF) }

// Groups returns the number of row groups used by x, or 0 when ungrouped.
func (x *WordIndex) Groups() int { return x.groups }

// WordSection returns the mini-section index [0..Sections()) holding word i.
func (x *WordIndex) WordSection(i int) int {
	if x.secCount == 0 {
		return 0
	}

	return x.wordSection(i)
}

// IsInlineSingle reports whether word i stores its sole posting ID inline in
// the directory and requires zero bytes from the lists region.
func (x *WordIndex) IsInlineSingle(i int) bool {
	if i < 0 || i >= x.n || x.groups != 0 {
		return false
	}

	return binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 == listSingle
}

// HasListsLoaded reports whether the posting list section (and optional group
// codes) required to decode word i is already decompressed in x.
func (x *WordIndex) HasListsLoaded(i int) bool {
	if i < 0 || i >= x.n {
		return false
	}
	if x.secCount == 0 {
		return x.read
	}
	if !x.offsReady {
		return false
	}
	k := x.wordSection(i)
	if x.secLoaded&(uint16(1)<<uint(k)) == 0 {
		return false
	}

	return x.groups == 0 || x.codesLoaded
}

// ListSectionRange returns the [off, off+length) byte span relative to the
// lists region for mini-section k (or the whole lists blob when single-section).
func (x *WordIndex) ListSectionRange(k int) (off, length uint32, ok bool) {
	if x.secCount == 0 {
		if k != 0 || x.listsLen == 0 {
			return 0, 0, false
		}

		return 0, x.listsLen, true
	}
	if k < 0 || k >= int(x.secCount) {
		return 0, 0, false
	}
	d := &x.secDescs[k]

	return d.off, d.storedLen, true
}

// CodesSectionRange returns the [off, off+length) byte span relative to the
// lists region for the separate group-codes section when x is multi-section
// and row-group factored.
func (x *WordIndex) CodesSectionRange() (off, length uint32, ok bool) {
	if !x.hasCodesSec {
		return 0, 0, false
	}
	d := &x.secDescs[x.secCount]

	return d.off, d.storedLen, true
}

// AppendListU16 appends the ascending posting IDs for word i directly into dst
// as uint16 values (requiring x.Universe() <= 65536) with zero intermediate
// uint32 allocations on the steady-state hot path.
func (x *WordIndex) AppendListU16(i int, dst []uint16) ([]uint16, error) {
	if i < 0 || i >= x.n || x.universe > 1<<16 {
		return dst, ErrCorrupt
	}
	meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
	if meta>>14 == listSingle {
		if x.secCount > 0 && x.wordSection(i) >= int(x.secCount) {
			return dst, ErrCorrupt
		}
		id := uint32(meta & maxListBytes)
		if x.groups == 0 {
			if int(id) >= x.universe {
				return dst, ErrCorrupt
			}

			return append(dst, uint16(id)), nil
		}
		if int(id) >= x.groups {
			return dst, ErrCorrupt
		}
		if err := x.ensureGroupCodes(); err != nil {
			return dst, err
		}
		for r, k := range x.codes {
			if k == id {
				dst = append(dst, uint16(r))
			}
		}

		return dst, nil
	}
	var list []byte
	if x.secCount == 0 {
		if err := x.loadLists(); err != nil {
			return dst, err
		}
		list = x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
	} else {
		if err := x.buildSectionOffs(); err != nil {
			return dst, err
		}
		k := x.wordSection(i)
		if err := x.loadListSection(k); err != nil {
			return dst, err
		}
		if x.groups != 0 && !x.codesLoaded {
			if err := x.loadGroupCodes(); err != nil {
				return dst, err
			}
		}
		list = x.secDecoded[k][x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
	}
	if x.groups == 0 {
		return readListU16(dst, list, uint16(meta>>14), x.universe)
	}
	if err := x.ensureGroupCodes(); err != nil {
		return dst, err
	}
	var err error
	if x.glist, err = readList(x.glist[:0], list, uint16(meta>>14), x.groups); err != nil {
		return dst, err
	}
	member := grow(x.member, (x.groups+63)/64)
	clear(member)
	for _, k := range x.glist {
		member[k>>6] |= 1 << (k & 63)
	}
	x.member = member
	for r, k := range x.codes {
		if member[k>>6]&(1<<(k&63)) != 0 {
			dst = append(dst, uint16(r))
		}
	}

	return dst, nil
}

func readListU16(dst []uint16, list []byte, form uint16, universe int) ([]uint16, error) {
	switch form {
	case listBitmap:
		if len(list) != (universe+7)/8 || universe%8 != 0 && list[len(list)-1]>>(universe%8) != 0 {
			return dst, ErrCorrupt
		}
		for b := 0; b+8 <= len(list); b += 8 {
			for w := binary.LittleEndian.Uint64(list[b:]); w != 0; w &= w - 1 {
				dst = append(dst, uint16(8*b+bits.TrailingZeros64(w)))
			}
		}
		for b := len(list) &^ 7; b < len(list); b++ {
			for w := list[b]; w != 0; w &= w - 1 {
				dst = append(dst, uint16(8*b+bits.TrailingZeros8(w)))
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
			length, m := binary.Uvarint(list[n:])
			if m <= 0 || gap >= uint64(universe) || length >= uint64(universe) || end+gap+length >= uint64(universe) {
				return dst, ErrCorrupt
			}
			list = list[n+m:]
			for v := end + gap; v <= end+gap+length; v++ {
				dst = append(dst, uint16(v))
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
			if int(v) >= universe || int64(v) <= last {
				return dst, ErrCorrupt
			}
			dst, last = append(dst, uint16(v)), int64(v)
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

// FactorWordGroups attempts to factor flat row postings over [0..universe)
// into at most maxGroups distinct word-set row groups (identical to
// part/groups.go). Returns ok=false if the distinct row groups exceed
// maxGroups or if universe/postings are empty.
func FactorWordGroups(universe int, postings []WordPosting, maxGroups int) (grouped []WordPosting, groups int, codes []uint32, ok bool) {
	return factorWordGroupsScratch(universe, postings, maxGroups, &WordIndexScratch{})
}

func factorWordGroupsScratch(universe int, postings []WordPosting, maxGroups int, sc *WordIndexScratch) (grouped []WordPosting, groups int, codes []uint32, ok bool) {
	if universe <= 0 || len(postings) == 0 || maxGroups < 2 {
		return nil, 0, nil, false
	}
	at := grow(sc.grpAt, universe+1)
	clear(at)
	hasAllRows := false
	for i := range postings {
		ids := postings[i].IDs
		if len(ids) == universe {
			hasAllRows = true

			continue
		}
		for _, r := range ids {
			if int(r) >= universe {
				sc.grpAt = at

				return nil, 0, nil, false
			}
			at[r+1]++
		}
	}
	for r := range universe {
		at[r+1] += at[r]
	}
	words := grow(sc.grpWords, int(at[universe]))
	fill := grow(sc.grpFill, universe)
	copy(fill, at[:universe])
	for j := range postings {
		ids := postings[j].IDs
		if len(ids) == universe {
			continue
		}
		for _, r := range ids {
			words[fill[r]] = uint32(j)
			fill[r]++
		}
	}

	size := 1 << bits.Len(uint(2*universe+1))
	slots := grow(sc.grpSlots, size)
	for i := range slots {
		slots[i] = -1
	}
	mask := uint64(size - 1)
	rep := append(sc.grpRep[:0], 0)
	codes = grow(sc.grpCodes, universe)
	var emptyGroup uint32
	for r := range universe {
		ws := words[at[r]:at[r+1]]
		if len(ws) == 0 {
			if !hasAllRows {
				codes[r] = 0

				continue
			}
			if emptyGroup == 0 {
				if len(rep) == maxGroups {
					sc.grpAt, sc.grpWords, sc.grpFill, sc.grpSlots, sc.grpRep, sc.grpCodes = at, words, fill, slots, rep, codes

					return nil, 0, nil, false
				}
				emptyGroup = uint32(len(rep))
				rep = append(rep, uint32(r))
			}
			codes[r] = emptyGroup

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
				if len(rep) == maxGroups {
					sc.grpAt, sc.grpWords, sc.grpFill, sc.grpSlots, sc.grpRep, sc.grpCodes = at, words, fill, slots, rep, codes

					return nil, 0, nil, false
				}
				slots[s] = int32(len(rep))
				codes[r] = uint32(len(rep))
				rep = append(rep, uint32(r))

				break
			}
			if pr := rep[k]; slices.Equal(words[at[pr]:at[pr+1]], ws) {
				codes[r] = uint32(k)

				break
			}
			s = (s + 1) & mask
		}
	}
	sc.grpAt, sc.grpWords, sc.grpFill, sc.grpSlots, sc.grpRep, sc.grpCodes = at, words, fill, slots, rep, codes
	groups = len(rep)
	if groups <= 1 {
		return nil, 0, nil, false
	}

	listAt := grow(sc.grpListAt, len(postings)+1)
	clear(listAt)
	for k := 1; k < groups; k++ {
		r := rep[k]
		for _, j := range words[at[r]:at[r+1]] {
			listAt[j+1]++
		}
	}
	if hasAllRows {
		for j := range postings {
			if len(postings[j].IDs) == universe {
				listAt[j+1] = uint32(groups - 1)
			}
		}
	}
	for j := range postings {
		listAt[j+1] += listAt[j]
	}
	glists := grow(sc.grpLists, int(listAt[len(postings)]))
	gfill := grow(sc.grpFill, len(postings))
	copy(gfill, listAt[:len(postings)])
	for k := 1; k < groups; k++ {
		r := rep[k]
		for _, j := range words[at[r]:at[r+1]] {
			glists[gfill[j]] = uint32(k)
			gfill[j]++
		}
	}
	if hasAllRows {
		for j := range postings {
			if len(postings[j].IDs) == universe {
				dst := glists[gfill[j] : gfill[j]+uint32(groups-1)]
				for k := range dst {
					dst[k] = uint32(k + 1)
				}
				gfill[j] += uint32(groups - 1)
			}
		}
	}
	grouped = grow(sc.grpGrouped, len(postings))
	for j := range postings {
		grouped[j] = WordPosting{
			Word: postings[j].Word,
			IDs:  glists[listAt[j]:listAt[j+1]],
			Rows: postings[j].Rows,
		}
	}
	sc.grpListAt, sc.grpLists, sc.grpFill, sc.grpGrouped = listAt, glists, gfill, grouped

	return grouped, groups, codes, true
}

// WordIndexBudgetInput configures EncodeWordIndexBudgeted for one column.
type WordIndexBudgetInput struct {
	Universe    int
	Postings    []WordPosting   // distinct folded words (<= 255B) with sorted IDs
	Overflow    UnlistedSummary // pre-excluded words (e.g. > 255B folded)
	HasOverflow bool
	Budget      int  // maximum combined len(lists) + len(dir) bytes
	TryGroups   bool // attempt row-group factoring when smaller
}

// EncodeWordIndexBudgeted selects the largest frequency-ranked subset of
// in.Postings whose split lists + directory bytes fit within in.Budget,
// populates UnlistedSummary for omitted words, and optionally applies
// row-group factoring when it reduces total bytes.
func EncodeWordIndexBudgeted(listsDst, dirDst []byte, in WordIndexBudgetInput, scratch *WordIndexScratch) (lists, dir []byte, kept int, complete bool, err error) {
	if in.Universe <= 0 || len(in.Postings) == 0 || in.Budget <= 0 {
		return listsDst, dirDst, 0, false, nil
	}
	if scratch == nil {
		scratch = &WordIndexScratch{}
	}
	// Rank by frequency descending, no-digit before digit, then word ascending.
	ranked := grow(scratch.ranked, len(in.Postings))
	copy(ranked, in.Postings)
	scratch.ranked = ranked
	slices.SortFunc(ranked, func(a, b WordPosting) int {
		if r := cmp.Compare(b.Rows, a.Rows); r != 0 {
			return r
		}
		da, db := wordHasDigit(a.Word), wordHasDigit(b.Word)
		if da != db {
			if !da {
				return -1
			}

			return 1
		}

		return bytes.Compare(a.Word, b.Word)
	})

	bestKeep := 0
	bestLists := scratch.bestLists[:0]
	bestDir := scratch.bestDir[:0]

	encodeKeep := func(k int, tryGroup bool) (int, bool, error) {
		sum := in.Overflow
		for i := k; i < len(ranked); i++ {
			sum.Add(ranked[i].Word)
		}
		if !sum.v1Crowded() || in.Universe < 4096 || in.Budget < unlistedSummaryV2Size*2 {
			sum.hasV2 = false
		}
		comp := !in.HasOverflow && k == len(ranked)
		sub := ranked[:k]
		var eerr error
		scratch.tryLists, scratch.tryDir, eerr = EncodeWordIndexSplit(scratch.tryLists[:0], scratch.tryDir[:0], WordIndexSplitInput{
			Universe: in.Universe,
			Postings: sub,
			Complete: comp,
			Summary:  sum,
		}, scratch)
		if eerr != nil {
			return 0, false, eerr
		}
		curLists, curDir := scratch.tryLists, scratch.tryDir
		total := len(curLists) + len(curDir)
		// Only attempt row-group factoring when requested and plausible (not on
		// wildly oversized binary-search probes).
		if tryGroup && in.TryGroups && in.Universe <= 1<<16 && total <= in.Budget*4 {
			maxG := min(in.Universe/4, 4096)
			if grouped, groups, codes, ok := factorWordGroupsScratch(in.Universe, sub, maxG, scratch); ok {
				gLists, gDir, gerr := EncodeWordIndexSplit(scratch.gLists[:0], scratch.gDir[:0], WordIndexSplitInput{
					Universe: in.Universe,
					Postings: grouped,
					Complete: comp,
					Summary:  sum,
					Groups:   groups,
					Codes:    codes,
				}, scratch)
				scratch.gLists, scratch.gDir = gLists, gDir
				if gerr == nil && len(gLists)+len(gDir) < total {
					curLists, curDir = gLists, gDir
					total = len(gLists) + len(gDir)
				}
			}
		}
		if total <= in.Budget {
			bestKeep = k
			bestLists = append(bestLists[:0], curLists...)
			bestDir = append(bestDir[:0], curDir...)

			return total, true, nil
		}

		return total, false, nil
	}

	// Fast path: try keeping all words first if rough upper estimate is plausible.
	lo, hi := 0, len(ranked)
	if len(ranked)*leastWordBytes <= in.Budget*2 {
		total, ok, eerr := encodeKeep(len(ranked), true)
		if eerr != nil {
			scratch.bestLists, scratch.bestDir = bestLists, bestDir

			return listsDst, dirDst, 0, false, eerr
		}
		if ok {
			scratch.bestLists, scratch.bestDir = bestLists, bestDir

			return append(listsDst, bestLists...), append(dirDst, bestDir...), bestKeep, !in.HasOverflow, nil
		}
		hi = len(ranked) - 1
		if total > 0 {
			est := int(int64(len(ranked)) * int64(in.Budget) / int64(total))
			if est >= 1 && est <= hi {
				_, ok2, eerr2 := encodeKeep(est, false)
				if eerr2 != nil {
					scratch.bestLists, scratch.bestDir = bestLists, bestDir

					return listsDst, dirDst, 0, false, eerr2
				}
				if ok2 {
					lo = est
				} else {
					hi = est - 1
				}
			}
		}
	}

	// Binary search the largest keep in [lo, hi] within indexTries probes
	// (deferring group-factoring until the winning keep is found).
	for tries := 0; tries < indexTries && lo < hi; tries++ {
		mid := lo + (hi-lo+1)/2
		_, ok, eerr := encodeKeep(mid, false)
		if eerr != nil {
			scratch.bestLists, scratch.bestDir = bestLists, bestDir

			return listsDst, dirDst, 0, false, eerr
		}
		if ok {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	if bestKeep == 0 && lo == 0 && hi >= 1 {
		_, _, eerr := encodeKeep(1, true)
		if eerr != nil {
			scratch.bestLists, scratch.bestDir = bestLists, bestDir

			return listsDst, dirDst, 0, false, eerr
		}
	} else if bestKeep > 0 && in.TryGroups && bestKeep < len(ranked) {
		// One final check with row-group factoring on the winning keep to shrink
		// emitted bytes further without paying FactorWordGroups per probe.
		_, _, _ = encodeKeep(bestKeep, true)
	}
	scratch.bestLists, scratch.bestDir = bestLists, bestDir
	if bestKeep == 0 {
		return listsDst, dirDst, 0, false, nil
	}

	return append(listsDst, bestLists...), append(dirDst, bestDir...), bestKeep, !in.HasOverflow && bestKeep == len(ranked), nil
}
