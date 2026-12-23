package part

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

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

// WordIndexScratch holds reusable buffers for EncodeWordIndexSplit.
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
	if totalRaw > listSectionMinRaw && n >= 2 {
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
		secCount = partitionListSectionsCore(byFreq, &scratch.secOf, n, &secRaw, func(tok int32) uint16 {
			return sizes[tok]
		})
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
	scratch.buckets = buckets
	dirDst = appendWordDirTail(dirDst, dirBase, listsDst[listsBase:], wordsBytes, n, in.Universe, in.Groups, in.Complete, &in.Summary, wordSec, buckets, secDescs, secCount)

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
		x.words, x.meta, x.wordSec, x.buckets = nil, nil, nil, nil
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
