package lxidx

import (
	"cmp"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// PageLocation locates one Parquet DataPage within a column chunk.
// Fields are ordered largest-alignment-first to keep each element at 24 bytes.
type PageLocation struct {
	ByteOffset     uint64 // file-absolute byte offset of Thrift PageHeader
	FirstRowInRG   uint32 // 0-based row offset within the RowGroup
	TotalPageBytes uint32 // Thrift PageHeader + compressed payload length
	NumRows        uint32 // number of rows starting in this page
	Flags          uint8  // bit 0 = FlagRowSpanPrev
}

// PageSpan describes the dictionary page and DataPage locations required to
// materialize matched rows for one Parquet (RowGroupIdx, LeafColIdx) column.
type PageSpan struct {
	DictOff     uint64
	RowGroupIdx uint32
	LeafColIdx  uint32
	DictLen     uint32
	Codec       uint8
	PageVersion uint8
	Pages       []PageLocation
}

// PageDirEntry configures one (RowGroupIdx, LeafColIdx) column's synthesized
// Parquet page directory.
type PageDirEntry struct {
	RowGroupIdx      uint32
	LeafColIdx       uint32
	DictPageOff      uint64
	DictPageLen      uint32
	CompressionCodec uint8
	PageVersion      uint8
	ColFlags         uint8
	Pages            []PageLocation
}

// PageDirCol is the decoded immutable header for one (RowGroupIdx, LeafColIdx).
type PageDirCol struct {
	DictPageOff      uint64
	RowGroupIdx      uint32
	LeafColIdx       uint32
	DictPageLen      uint32
	PageStart        uint32 // index into PageDir.pages
	PageCount        uint32
	CompressionCodec uint8
	PageVersion      uint8
	ColFlags         uint8
}

// PageDir holds the synthesized Parquet page locations for every indexed
// (RowGroupIdx, LeafColIdx) in a flat, pointer-free layout suitable for
// zero-allocation concurrent ResolvePagesInto queries.
type PageDir struct {
	rgOffsets []uint32 // length = numRowGroups + 1; slices cols per RowGroup
	cols      []PageDirCol
	pages     []PageLocation
}

// EncodePageDir delta-varint encodes entries (sorted by RowGroupIdx, LeafColIdx)
// and appends the raw binary payload to dst.
func EncodePageDir(dst []byte, entries []PageDirEntry) ([]byte, error) {
	sorted := make([]PageDirEntry, len(entries))
	copy(sorted, entries)
	slices.SortFunc(sorted, func(a, b PageDirEntry) int {
		return cmp.Or(
			cmp.Compare(a.RowGroupIdx, b.RowGroupIdx),
			cmp.Compare(a.LeafColIdx, b.LeafColIdx),
		)
	})
	for i := 1; i < len(sorted); i++ {
		if sorted[i].RowGroupIdx == sorted[i-1].RowGroupIdx &&
			sorted[i].LeafColIdx == sorted[i-1].LeafColIdx {
			return dst, ErrInvalidConfig
		}
	}

	dst = binary.AppendUvarint(dst, uint64(len(sorted)))
	for i := range sorted {
		e := &sorted[i]
		if e.PageVersion != 1 && e.PageVersion != 2 {
			return dst, ErrInvalidConfig
		}
		dst = binary.AppendUvarint(dst, uint64(e.RowGroupIdx))
		dst = binary.AppendUvarint(dst, uint64(e.LeafColIdx))
		dst = binary.AppendUvarint(dst, e.DictPageOff)
		dst = binary.AppendUvarint(dst, uint64(e.DictPageLen))
		dst = append(dst, e.CompressionCodec, e.PageVersion, e.ColFlags)
		dst = binary.AppendUvarint(dst, uint64(len(e.Pages)))

		var prevFirstRow uint32
		var prevEndOff uint64
		for k, p := range e.Pages {
			if p.TotalPageBytes == 0 {
				return dst, ErrInvalidConfig
			}
			var rowDelta uint64
			var offDelta uint64
			if k == 0 {
				rowDelta = uint64(p.FirstRowInRG)
				offDelta = p.ByteOffset
			} else {
				if p.FirstRowInRG < prevFirstRow || p.ByteOffset < prevEndOff {
					return dst, ErrInvalidConfig
				}
				rowDelta = uint64(p.FirstRowInRG - prevFirstRow)
				offDelta = p.ByteOffset - prevEndOff
			}
			dst = binary.AppendUvarint(dst, rowDelta)
			dst = binary.AppendUvarint(dst, offDelta)
			dst = binary.AppendUvarint(dst, uint64(p.TotalPageBytes))
			dst = binary.AppendUvarint(dst, uint64(p.NumRows))
			dst = append(dst, p.Flags)

			prevFirstRow = p.FirstRowInRG
			if p.ByteOffset > math.MaxUint64-uint64(p.TotalPageBytes) {
				return dst, ErrInvalidConfig
			}
			prevEndOff = p.ByteOffset + uint64(p.TotalPageBytes)
		}
	}

	return dst, nil
}

// DecodePageDir validates and decodes a raw PageDir payload, charging memory
// allocations to acct (if non-nil).
func DecodePageDir(src []byte, numRowGroups uint32, acct *mem.Account) (*PageDir, error) {
	if len(src) == 0 {
		return &PageDir{}, nil
	}
	r := binReader{buf: src}
	numEntries := r.uvarint()
	if r.bad || numEntries > uint64(len(src)) {
		return nil, ErrSidecarInvalid
	}

	const colSize = 40
	const locSize = 24
	if acct != nil {
		need := int64(numEntries)*colSize + int64(numRowGroups+1)*4
		if err := acct.ReserveNow(need); err != nil {
			return nil, err
		}
	}

	cols := make([]PageDirCol, 0, numEntries)
	var pages []PageLocation
	var prevRG, prevLeaf uint32
	for i := range numEntries {
		rg := r.uvarint()
		leaf := r.uvarint()
		dictOff := r.uvarint()
		dictLen := r.uvarint()
		codec := r.u8()
		pageVer := r.u8()
		colFlags := r.u8()
		numPages := r.uvarint()
		if r.bad || rg > math.MaxUint32 || leaf > math.MaxUint32 || dictLen > math.MaxUint32 {
			return nil, ErrSidecarInvalid
		}
		if pageVer != 1 && pageVer != 2 {
			return nil, ErrSidecarInvalid
		}
		if numRowGroups > 0 && rg >= uint64(numRowGroups) {
			return nil, ErrSidecarInvalid
		}
		if i > 0 {
			if uint32(rg) < prevRG || (uint32(rg) == prevRG && uint32(leaf) <= prevLeaf) {
				return nil, ErrSidecarInvalid
			}
		}
		if numPages > uint64(len(r.buf)) {
			return nil, ErrSidecarInvalid
		}
		if acct != nil && numPages > 0 {
			if err := acct.Add(int64(numPages) * locSize); err != nil {
				return nil, err
			}
		}
		pageStart := uint32(len(pages))
		if uint64(len(pages))+numPages > math.MaxUint32 {
			return nil, ErrSidecarInvalid
		}
		pages = slices.Grow(pages, int(numPages))

		var curRow uint64
		var curEndOff uint64
		for k := range numPages {
			rowDelta := r.uvarint()
			offDelta := r.uvarint()
			totalBytes := r.uvarint()
			numRows := r.uvarint()
			flags := r.u8()
			if r.bad || totalBytes == 0 || totalBytes > math.MaxUint32 || numRows > math.MaxUint32 {
				return nil, ErrSidecarInvalid
			}
			var firstRow uint64
			var byteOff uint64
			if k == 0 {
				firstRow = rowDelta
				byteOff = offDelta
			} else {
				if rowDelta > math.MaxUint32-curRow || offDelta > math.MaxUint64-curEndOff {
					return nil, ErrSidecarInvalid
				}
				firstRow = curRow + rowDelta
				byteOff = curEndOff + offDelta
			}
			if firstRow > math.MaxUint32 || byteOff > math.MaxUint64-totalBytes {
				return nil, ErrSidecarInvalid
			}
			pages = append(pages, PageLocation{
				ByteOffset:     byteOff,
				FirstRowInRG:   uint32(firstRow),
				TotalPageBytes: uint32(totalBytes),
				NumRows:        uint32(numRows),
				Flags:          flags,
			})
			curRow = firstRow
			curEndOff = byteOff + totalBytes
		}

		cols = append(cols, PageDirCol{
			DictPageOff:      dictOff,
			RowGroupIdx:      uint32(rg),
			LeafColIdx:       uint32(leaf),
			DictPageLen:      uint32(dictLen),
			PageStart:        pageStart,
			PageCount:        uint32(numPages),
			CompressionCodec: codec,
			PageVersion:      pageVer,
			ColFlags:         colFlags,
		})
		prevRG, prevLeaf = uint32(rg), uint32(leaf)
	}
	if r.bad || len(r.buf) != 0 {
		return nil, ErrSidecarInvalid
	}

	rgCount := numRowGroups
	if len(cols) > 0 && cols[len(cols)-1].RowGroupIdx+1 > rgCount {
		rgCount = cols[len(cols)-1].RowGroupIdx + 1
	}
	rgOffsets := make([]uint32, rgCount+1)
	colIdx := uint32(0)
	for rg := range rgCount {
		rgOffsets[rg] = colIdx
		for int(colIdx) < len(cols) && cols[colIdx].RowGroupIdx == rg {
			colIdx++
		}
	}
	rgOffsets[rgCount] = colIdx

	return &PageDir{
		rgOffsets: rgOffsets,
		cols:      cols,
		pages:     pages,
	}, nil
}

// NumCols returns the number of (RowGroupIdx, LeafColIdx) column entries.
func (pd *PageDir) NumCols() int {
	if pd == nil {
		return 0
	}

	return len(pd.cols)
}

// Lookup finds the PageDirCol entry for (rgIdx, leafColIdx) in O(1) for dense
// leaf indices or O(log C) for sparse leaf indices.
func (pd *PageDir) Lookup(rgIdx, leafColIdx uint32) (*PageDirCol, bool) {
	if pd == nil || int(rgIdx)+1 >= len(pd.rgOffsets) {
		return nil, false
	}
	lo := pd.rgOffsets[rgIdx]
	hi := pd.rgOffsets[rgIdx+1]
	if lo == hi {
		return nil, false
	}
	rgCols := pd.cols[lo:hi]
	// Fast O(1) direct index when leaf columns are densely indexed 0..C-1.
	if leafColIdx < uint32(len(rgCols)) && rgCols[leafColIdx].LeafColIdx == leafColIdx {
		return &rgCols[leafColIdx], true
	}
	// Binary search for sparse leaf column indices.
	l, r := 0, len(rgCols)
	for l < r {
		m := int(uint(l+r) >> 1)
		if rgCols[m].LeafColIdx < leafColIdx {
			l = m + 1
		} else {
			r = m
		}
	}
	if l < len(rgCols) && rgCols[l].LeafColIdx == leafColIdx {
		return &rgCols[l], true
	}

	return nil, false
}

// PagesOf returns the read-only slice of PageLocations for col.
func (pd *PageDir) PagesOf(col *PageDirCol) []PageLocation {
	return pd.pages[col.PageStart : col.PageStart+col.PageCount]
}

// ResolveRowsInto maps vblock-local row IDs (at RowGroup offset rgRowOff) for
// each leaf column in leafCols into minimal deduplicated PageSpans, expanding
// FlagRowSpanPrev multi-page rows in both directions.
//
// Steady-state calls with caller-supplied dstSpans and dstPages of sufficient
// capacity perform 0 heap allocations.
func (pd *PageDir) ResolveRowsInto(
	rgIdx uint32,
	rgRowOff uint32,
	localRows []uint16,
	leafCols []uint32,
	dstSpans []PageSpan,
	dstPages []PageLocation,
) ([]PageSpan, []PageLocation, error) {
	spans := dstSpans[:0]
	outPages := dstPages[:0]
	if pd == nil || len(localRows) == 0 || len(leafCols) == 0 {
		return spans, outPages, nil
	}

	// Track per-span [start, end) ranges in outPages so slice headers remain
	// valid even if outPages reallocates during a cold call.
	var stackBounds [64][2]int
	var bounds [][2]int
	if len(leafCols) <= len(stackBounds) {
		bounds = stackBounds[:0]
	} else {
		bounds = make([][2]int, 0, len(leafCols))
	}

	// Check once whether localRows is ascending (always true for WordIndex output).
	sorted := true
	for i := 1; i < len(localRows); i++ {
		if localRows[i] < localRows[i-1] {
			sorted = false

			break
		}
	}

	for _, leafCol := range leafCols {
		col, ok := pd.Lookup(rgIdx, leafCol)
		if !ok || col.PageCount == 0 {
			continue
		}
		colPages := pd.pages[col.PageStart : col.PageStart+col.PageCount]
		pageBase := len(outPages)
		if sorted {
			outPages = resolveSortedRows(colPages, rgRowOff, localRows, outPages)
		} else {
			outPages = resolveUnsortedRows(colPages, rgRowOff, localRows, outPages)
		}
		pageEnd := len(outPages)
		if pageEnd == pageBase {
			continue
		}
		spans = append(spans, PageSpan{
			DictOff:     col.DictPageOff,
			RowGroupIdx: rgIdx,
			LeafColIdx:  leafCol,
			DictLen:     col.DictPageLen,
			Codec:       col.CompressionCodec,
			PageVersion: col.PageVersion,
		})
		bounds = append(bounds, [2]int{pageBase, pageEnd})
	}
	for i := range spans {
		b := bounds[i]
		spans[i].Pages = outPages[b[0]:b[1]:b[1]]
	}

	return spans, outPages, nil
}

// upperBoundPage returns the last page index in pages[start:] with
// FirstRowInRG <= targetRow, or start if pages[start].FirstRowInRG > targetRow.
func upperBoundPage(pages []PageLocation, start int, targetRow uint32) int {
	lo, hi := start, len(pages)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if pages[mid].FirstRowInRG <= targetRow {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo > start {
		return lo - 1
	}

	return start
}

// expandRowSpan expands page index p to the closed interval [lo, hi] covering
// every page touched by targetRow, handling both Parquet OffsetIndex conventions
// for FlagRowSpanPrev repeated LIST/MAP rows spanning multiple pages.
func expandRowSpan(pages []PageLocation, p int, targetRow uint32) (lo, hi int) {
	lo, hi = p, p
	for lo > 0 && pages[lo].Flags&FlagRowSpanPrev != 0 {
		prev := &pages[lo-1]
		if pages[lo].NumRows == 0 ||
			(pages[lo].FirstRowInRG == targetRow && (prev.NumRows == 0 || prev.FirstRowInRG+prev.NumRows > targetRow)) {
			lo--
		} else {
			break
		}
	}
	for hi+1 < len(pages) && pages[hi+1].Flags&FlagRowSpanPrev != 0 {
		cur := &pages[hi]
		next := &pages[hi+1]
		if next.FirstRowInRG > targetRow+1 {
			break
		}
		if cur.NumRows == 0 || targetRow+1 >= cur.FirstRowInRG+cur.NumRows {
			hi++
		} else {
			break
		}
	}

	return lo, hi
}

func resolveSortedRows(pages []PageLocation, rgRowOff uint32, localRows []uint16, dst []PageLocation) []PageLocation {
	cursor := 0
	lastEmitted := -1
	nPages := len(pages)
	for _, lr := range localRows {
		target := rgRowOff + uint32(lr)
		// Fast galloping check: most consecutive rows in a block hit the same
		// page or the immediately following page.
		var p int
		if cursor+1 < nPages && pages[cursor+1].FirstRowInRG > target {
			p = cursor
		} else if cursor+1 == nPages {
			p = cursor
		} else {
			p = upperBoundPage(pages, cursor, target)
			cursor = p
		}
		// Inline fast path: skip expandRowSpan call and stack spills whenever
		// neither page p nor page p+1 carries FlagRowSpanPrev.
		hasSpan := pages[p].Flags&FlagRowSpanPrev != 0 || (p+1 < nPages && pages[p+1].Flags&FlagRowSpanPrev != 0)
		if !hasSpan {
			if p > lastEmitted {
				dst = append(dst, pages[p])
				lastEmitted = p
			}

			continue
		}
		lo, hi := expandRowSpan(pages, p, target)
		if lo <= lastEmitted {
			lo = lastEmitted + 1
		}
		for idx := lo; idx <= hi; idx++ {
			dst = append(dst, pages[idx])
		}
		if hi > lastEmitted {
			lastEmitted = hi
		}
	}

	return dst
}

func resolveUnsortedRows(pages []PageLocation, rgRowOff uint32, localRows []uint16, dst []PageLocation) []PageLocation {
	// Mark matched page indices in a small stack bitmap (up to 4096 pages = 512B stack).
	nPages := len(pages)
	var stackBits [64]uint64
	var bitsSlice []uint64
	words := (nPages + 63) >> 6
	if words <= len(stackBits) {
		bitsSlice = stackBits[:words]
	} else {
		bitsSlice = make([]uint64, words)
	}
	for _, lr := range localRows {
		target := rgRowOff + uint32(lr)
		p := upperBoundPage(pages, 0, target)
		lo, hi := expandRowSpan(pages, p, target)
		for idx := lo; idx <= hi; idx++ {
			bitsSlice[idx>>6] |= uint64(1) << (uint(idx) & 63)
		}
	}
	for w, mask := range bitsSlice {
		for mask != 0 {
			tz := bits.TrailingZeros64(mask)
			idx := w<<6 + tz
			if idx < nPages {
				dst = append(dst, pages[idx])
			}
			mask &= mask - 1
		}
	}

	return dst
}
