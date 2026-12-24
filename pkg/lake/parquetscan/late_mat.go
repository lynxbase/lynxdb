package parquetscan

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// MaxBatchRows bounds each exec.ExternalBatch emitted into pkg/colstore/exec.
	MaxBatchRows = 65536

	// S3CoalesceGapBytes merges adjacent surviving payload page spans separated
	// by <= 256 KiB on S3 to minimize GET count without excessive read amplification.
	S3CoalesceGapBytes int64 = 256 << 10

	// LocalCoalesceGapBytes merges adjacent page spans <= 64 KiB on NVMe / local disk.
	LocalCoalesceGapBytes int64 = 64 << 10

	// MaxCoalescedRangeBytes caps a single coalesced range pin (8 MiB).
	MaxCoalescedRangeBytes int64 = 8 << 20
)

type colBindingKind uint8

const (
	bindAbsent colBindingKind = iota
	bindHiveConst
	bindTime
	bindNode
	bindMultiNode
	bindMapSubkey
)

// colBinding maps one exec.ExternalScanReq.Paths[slot] to its source inside a
// specific Parquet file.
type colBinding struct {
	slot       int
	path       string
	kind       colBindingKind
	hiveVal    string
	node       *parquetpage.Node   // for bindNode / bindMapSubkey
	multiNodes []*parquetpage.Node // for bindMultiNode (duplicate dotted paths)
	timeLeaf   *parquetpage.Leaf   // for bindTime
	mapSubkey  string              // for bindMapSubkey
	isFilter   bool
	needOutput bool
}

// rgWorkerState holds per-worker reusable buffers across row groups and across
// queries (via rgWorkerPool) to avoid heap churn in the scan hot loop.
type rgWorkerState struct {
	budget       *mem.Budget
	decScratch   *parquetpage.DecodeScratch
	scanScr      parquetpage.ScanScratch
	batchFlt     *exec.BatchFilter
	filterCols   []colBinding
	payloadCols  []colBinding
	rgRowsBuf    []uint32
	survBuf      []uint32
	stage1Cols   []vec.Column
	outCols      []vec.Column
	mapTmpCols   []vec.Column
	multiTmpCols []vec.Column
	timesBuf     []int64
	spansBuf     []lxidx.PageSpan
	colPtrBuf    []*vec.Column
	batch        exec.ExternalBatch
}

var rgWorkerPool = sync.Pool{
	New: func() any {
		return &rgWorkerState{
			decScratch: parquetpage.NewDecodeScratch(nil),
		}
	},
}

func newRGWorkerState(req exec.ExternalScanReq) *rgWorkerState {
	st := rgWorkerPool.Get().(*rgWorkerState)
	st.budget = req.Budget
	st.decScratch.ResetBudget(req.Budget)
	nPaths := len(req.Paths)
	if cap(st.stage1Cols) < nPaths {
		st.stage1Cols = make([]vec.Column, nPaths)
	} else {
		st.stage1Cols = st.stage1Cols[:nPaths]
	}
	if cap(st.outCols) < nPaths {
		st.outCols = make([]vec.Column, nPaths)
	} else {
		st.outCols = st.outCols[:nPaths]
	}
	if cap(st.batch.DictUnsorted) < nPaths {
		st.batch.DictUnsorted = make([]bool, nPaths)
	} else {
		st.batch.DictUnsorted = st.batch.DictUnsorted[:nPaths]
	}
	if cap(st.batch.ChunkDictID) < nPaths {
		st.batch.ChunkDictID = make([]uint64, nPaths)
	} else {
		st.batch.ChunkDictID = st.batch.ChunkDictID[:nPaths]
	}
	st.batch.Cols = st.outCols
	if req.NewEvaluator != nil {
		st.batchFlt = req.NewEvaluator()
	}

	return st
}

func detachPooledCols(cols []vec.Column) {
	for i := range cols {
		if cols[i].Layout == vec.Dict {
			cols[i].Data = nil
			cols[i].Offsets = nil
			cols[i].Layout = vec.Flat
		}
		cols[i].Valid = nil
		cols[i].Rows = 0
		cols[i].Kind = 0
	}
}

func (st *rgWorkerState) Close() {
	if st == nil {
		return
	}
	if st.batchFlt != nil {
		st.batchFlt.Release()
		st.batchFlt = nil
	}
	st.decScratch.ClearDictCache()
	st.decScratch.ResetBudget(nil)
	detachPooledCols(st.stage1Cols)
	detachPooledCols(st.outCols)
	detachPooledCols(st.mapTmpCols)
	detachPooledCols(st.multiTmpCols)
	st.filterCols = st.filterCols[:0]
	st.payloadCols = st.payloadCols[:0]
	st.spansBuf = st.spansBuf[:0]
	clear(st.colPtrBuf)
	st.colPtrBuf = st.colPtrBuf[:0]
	st.budget = nil
	rgWorkerPool.Put(st)
}

// resolvePageSpan builds or retrieves the lxidx.PageSpan for (rgIdx, leafCol)
// from CachedFileMeta. Uses the native Parquet OffsetIndex when present (0 extra
// I/O), falling back to parquetpage.ScanChunk synthesis only for files written
// without OffsetIndex.
func resolvePageSpan(
	ctx context.Context,
	fh *openFileHandle,
	rgIdx uint32,
	leaf *parquetpage.Leaf,
	scanScr *parquetpage.ScanScratch,
	budget *mem.Budget,
) (lxidx.PageSpan, error) {
	if entry, ok := fh.meta.getChunkIndex(rgIdx, leaf.ColIdx); ok && entry.HasSpan {
		return entry.Span, nil
	}
	rg := &fh.meta.Meta.RowGroups[rgIdx]
	cm := &rg.Columns[leaf.ColIdx].MetaData

	var offIdx *format.OffsetIndex
	var colIdx *format.ColumnIndex
	if entry, ok := fh.meta.getChunkIndex(rgIdx, leaf.ColIdx); ok {
		offIdx = entry.OffIndex
		colIdx = entry.ColIndex
	}

	var span lxidx.PageSpan
	if offIdx != nil && len(offIdx.PageLocations) > 0 && leaf.MaxRepLevel == 0 {
		// Fast path: flat/struct leaf with native OffsetIndex -> zero data-page
		// scanning needed!
		nPages := len(offIdx.PageLocations)
		pages := make([]lxidx.PageLocation, nPages)
		numRows := rg.NumRows
		for i, pl := range offIdx.PageLocations {
			nextFirst := numRows
			if i+1 < nPages {
				nextFirst = offIdx.PageLocations[i+1].FirstRowIndex
			}
			pages[i] = lxidx.PageLocation{
				ByteOffset:     uint64(pl.Offset),
				FirstRowInRG:   uint32(pl.FirstRowIndex),
				TotalPageBytes: uint32(pl.CompressedPageSize),
				NumRows:        uint32(max(int64(0), nextFirst-pl.FirstRowIndex)),
			}
		}
		var dictOff uint64
		var dictLen uint32
		if cm.DictionaryPageOffset > 0 {
			dictOff = uint64(cm.DictionaryPageOffset)
			firstData := offIdx.PageLocations[0].Offset
			if firstData > cm.DictionaryPageOffset {
				dictLen = uint32(firstData - cm.DictionaryPageOffset)
			} else if cm.DataPageOffset > cm.DictionaryPageOffset {
				dictLen = uint32(cm.DataPageOffset - cm.DictionaryPageOffset)
			}
		}
		span = lxidx.PageSpan{
			RowGroupIdx: rgIdx,
			LeafColIdx:  leaf.ColIdx,
			DictOff:     dictOff,
			DictLen:     dictLen,
			Codec:       uint8(cm.Codec),
			Pages:       pages,
		}
	} else {
		// Fallback for files without OffsetIndex or repeated nested columns where
		// FlagRowSpanPrev needs synthesis.
		startOff, totalBytes, err := parquetpage.ChunkByteRange(cm)
		if err != nil || totalBytes <= 0 {
			return lxidx.PageSpan{}, fmt.Errorf("parquetscan: invalid chunk byte range for rg=%d col=%d: %w", rgIdx, leaf.ColIdx, err)
		}
		var acct mem.Account
		acct.Init(budget, "parquetscan.synth")
		if err := acct.ReserveNow(totalBytes); err != nil {
			return lxidx.PageSpan{}, budget.Check(err)
		}
		defer acct.ReleaseAll()

		var chunkBytes []byte
		var release func()
		if ds, ok := fh.src.(part.DirectPartSource); ok {
			raw := ds.DirectData()
			if startOff < 0 || startOff+totalBytes > int64(len(raw)) {
				return lxidx.PageSpan{}, fmt.Errorf("parquetscan: chunk [%d,%d) out of bounds", startOff, startOff+totalBytes)
			}
			chunkBytes = raw[startOff : startOff+totalBytes]
		} else {
			view, err := fh.src.PinRange(ctx, startOff, totalBytes)
			if err != nil {
				return lxidx.PageSpan{}, budget.Check(err)
			}
			chunkBytes = view.Data
			release = view.Release
		}
		cmRes, err := parquetpage.ScanChunk(bytes.NewReader(chunkBytes), uint64(startOff), cm, leaf.MaxRepLevel, offIdx, scanScr)
		if release != nil {
			release()
		}
		if err != nil {
			return lxidx.PageSpan{}, err
		}
		cmRes.RowGroupIdx = rgIdx
		cmRes.LeafColIdx = leaf.ColIdx
		span = cmRes.PageSpan()
	}

	fh.meta.putChunkIndex(rgIdx, leaf.ColIdx, &PageIndexEntry{
		ColIndex:   colIdx,
		OffIndex:   offIdx,
		Span:       span,
		HasSpan:    true,
		ColChecked: true,
		OffChecked: true,
	})

	return span, nil
}

// bindColumns maps req.Paths onto fh's schema, Hive partitions, and _time leaf.
func bindColumns(
	fh *openFileHandle,
	timeLeaf *parquetpage.Leaf,
	req exec.ExternalScanReq,
) ([]colBinding, bool) {
	bindings := make([]colBinding, len(req.Paths))
	hasTimeSlot := false
	for i, p := range req.Paths {
		b := colBinding{
			slot:       i,
			path:       p,
			isFilter:   i < req.FilterCount,
			needOutput: true,
		}
		if p == part.TimePath {
			hasTimeSlot = true
			if timeLeaf != nil {
				b.kind = bindTime
				b.timeLeaf = timeLeaf
			} else {
				b.kind = bindAbsent
			}
			bindings[i] = b

			continue
		}
		if dups := fh.meta.DupNodes[p]; len(dups) > 1 {
			b.kind = bindMultiNode
			b.multiNodes = dups
			bindings[i] = b

			continue
		}
		if node, ok := fh.meta.Schema.ByPath(p); ok {
			if node.Shape == parquetpage.ShapeStruct {
				// Shredded structs are containers whose leaf members are exposed
				// individually; exec resolves object presence via objectMembers.
				b.kind = bindAbsent
				bindings[i] = b

				continue
			}
			b.kind = bindNode
			b.node = node
			bindings[i] = b

			continue
		}
		if mapNode, subKey, ok := findMapSubkey(fh.meta.Schema, p); ok {
			b.kind = bindMapSubkey
			b.node = mapNode
			b.mapSubkey = subKey
			bindings[i] = b

			continue
		}
		if hv, ok := fh.hiveParts[p]; ok {
			b.kind = bindHiveConst
			b.hiveVal = hv
			bindings[i] = b

			continue
		}
		b.kind = bindAbsent
		bindings[i] = b
	}

	return bindings, hasTimeSlot
}

// scanRowGroup executes Level 2 pruning (ColumnIndex page bounds + pure-dict
// pre-filter) and Two-Stage Late Materialization over one surviving RowGroup.
func scanRowGroup(
	ctx context.Context,
	workerID int,
	fh *openFileHandle,
	rgIdx int,
	timeLeaf *parquetpage.Leaf,
	bindings []colBinding,
	hasTimeSlot bool,
	tree *predNode,
	req exec.ExternalScanReq,
	deletes lake.DeleteBitmap,
	reader *parquetpage.Reader,
	st *rgWorkerState,
	emit func(workerID int, batch *exec.ExternalBatch) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	metrics := MetricsFrom(ctx)
	rg := &fh.meta.Meta.RowGroups[rgIdx]
	numRows := int(rg.NumRows)
	if numRows == 0 {
		return nil
	}

	// Level 2a: ColumnIndex / OffsetIndex page pruning -> surviving row intervals.
	intervals, pagesSkipped := pruneRowGroupPages(fh, rgIdx, timeLeaf, tree, req.MinTime, req.MaxTime, req.HasMinTime, req.HasMaxTime)
	if metrics != nil && pagesSkipped > 0 {
		metrics.PagesSkipped.Add(int64(pagesSkipped))
	}
	if len(intervals) == 0 {
		if metrics != nil {
			metrics.RowGroupsPrunedPageIndex.Add(1)
		}

		return nil
	}

	// Level 2b: Pure-Dictionary Page Pre-Filter (ClickHouse ParquetV3 pattern).
	// For every string filter column whose EncodingStats prove 100% dictionary
	// encoding, coalesce their dictionary pages into 1 prefetch and test the
	// predicate against the dictionary entries BEFORE fetching any data pages.
	if st.batchFlt != nil && req.FilterCount > 0 {
		pruned, err := prefilterPureDictColumns(ctx, fh, uint32(rgIdx), bindings[:req.FilterCount], reader, st)
		if err != nil {
			return err
		}
		if pruned {
			if metrics != nil {
				metrics.RowGroupsPrunedDict.Add(1)
			}

			return nil
		}
	}

	// Optional external delete bitmap (e.g. Iceberg positional deletes).
	var delBits vec.Bitmap
	if deletes != nil {
		delBits = deletes.DeletedRows(fh.uri, rgIdx, numRows)
	}

	// Fast path: COUNT(*) with no filter columns and no payload columns (0 data bytes read!).
	if len(bindings) == 0 && req.Filter == nil && !hasTimeSlot {
		return emitMetadataOnlyRowGroup(ctx, workerID, fh, uint32(rgIdx), intervals, delBits, st, emit)
	}

	// Order Stage 1 filter columns by smallest compressed byte size first.
	st.filterCols = st.filterCols[:0]
	st.payloadCols = st.payloadCols[:0]
	for _, b := range bindings {
		if b.isFilter {
			st.filterCols = append(st.filterCols, b)
		} else {
			st.payloadCols = append(st.payloadCols, b)
		}
	}
	filterCols := st.filterCols
	payloadCols := st.payloadCols
	if len(filterCols) > 1 {
		slices.SortFunc(filterCols, func(a, b colBinding) int {
			sa := bindingCompressedSize(rg, a)
			sb := bindingCompressedSize(rg, b)
			if sa < sb {
				return -1
			}
			if sa > sb {
				return 1
			}

			return 0
		})
	}

	// Process surviving row intervals in batches of up to MaxBatchRows (65,536).
	rgID := makeRowGroupID(fh.meta.FileID, uint32(rgIdx))
	for _, iv := range intervals {
		for start := iv.start; start < iv.end; start += MaxBatchRows {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(start+MaxBatchRows, iv.end)
			count := int(end - start)
			if delBits == nil {
				if cap(st.rgRowsBuf) < count {
					st.rgRowsBuf = make([]uint32, count)
				} else {
					st.rgRowsBuf = st.rgRowsBuf[:count]
				}
				buf := st.rgRowsBuf
				for i := range buf {
					buf[i] = start + uint32(i)
				}
			} else {
				if cap(st.rgRowsBuf) < count {
					st.rgRowsBuf = make([]uint32, 0, count)
				} else {
					st.rgRowsBuf = st.rgRowsBuf[:0]
				}
				for r := start; r < end; r++ {
					if !delBits.Get(int(r)) {
						st.rgRowsBuf = append(st.rgRowsBuf, r)
					}
				}
			}
			if len(st.rgRowsBuf) == 0 {
				continue
			}

			batchRows := st.rgRowsBuf
			survivingRows := batchRows
			var survivingLocalIdx []uint32
			stage1Decoded := false

			// --- STAGE 1: Predicate Columns Only ---
			if st.batchFlt != nil && len(filterCols) > 0 {
				stage1Decoded = true
				clear(st.batch.DictUnsorted)
				clear(st.batch.ChunkDictID)
				stage1Bytes, stage1Pages, err := decodeBindingsForRows(
					ctx, fh, uint32(rgIdx), filterCols, batchRows, reader, st, st.stage1Cols, false,
				)
				if err != nil {
					return err
				}
				if metrics != nil {
					metrics.Stage1DataBytes.Add(stage1Bytes)
					metrics.PagesDecoded.Add(int64(stage1Pages))
				}

				// Populate Times for Stage 1 if _time is in filterCols.
				var stage1Times []int64
				for _, b := range filterCols {
					if b.kind == bindTime {
						stage1Times = buildTimesFromColumn(st.timesBuf, &st.stage1Cols[b.slot], b.timeLeaf, len(batchRows))
						st.timesBuf = stage1Times

						break
					}
				}

				stage1Batch := exec.ExternalBatch{
					Rows:         len(batchRows),
					Times:        stage1Times,
					Cols:         st.stage1Cols,
					DictUnsorted: st.batch.DictUnsorted,
					ChunkDictID:  st.batch.ChunkDictID,
					RowGroupID:   rgID,
				}
				allMatched, localIdx, err := st.batchFlt.Eval(&stage1Batch)
				if err != nil {
					return err
				}
				if !allMatched && len(localIdx) == 0 {
					// Zero surviving rows -> fetch 0 bytes of payload columns!
					if metrics != nil {
						metrics.Stage2SkippedBatches.Add(1)
					}

					continue
				}
				if !allMatched {
					st.survBuf = st.survBuf[:0]
					for _, li := range localIdx {
						st.survBuf = append(st.survBuf, batchRows[li])
					}
					survivingRows = st.survBuf
					survivingLocalIdx = localIdx
				}
			}

			// --- STAGE 2: Surviving Payload Pages Only ---
			// Decode payloadCols ONLY for survivingRows (mapping through OffsetIndex
			// so untouched payload pages are never fetched or decompressed).
			if len(payloadCols) > 0 {
				stage2Bytes, stage2Pages, err := decodeBindingsForRows(
					ctx, fh, uint32(rgIdx), payloadCols, survivingRows, reader, st, st.outCols, true,
				)
				if err != nil {
					return err
				}
				if metrics != nil {
					metrics.Stage2DataBytes.Add(stage2Bytes)
					metrics.PagesDecoded.Add(int64(stage2Pages))
				}
			}

			// Move or compact Stage 1 filter columns into st.outCols.
			if stage1Decoded {
				for _, b := range filterCols {
					if survivingLocalIdx == nil {
						st.outCols[b.slot] = st.stage1Cols[b.slot]
					} else {
						compactColumn(&st.outCols[b.slot], &st.stage1Cols[b.slot], survivingLocalIdx)
					}
				}
			} else if len(filterCols) > 0 {
				// No BatchFilter (e.g. req.Filter == nil) yet filterCols exist: decode now.
				s2b, s2p, err := decodeBindingsForRows(
					ctx, fh, uint32(rgIdx), filterCols, survivingRows, reader, st, st.outCols, true,
				)
				if err != nil {
					return err
				}
				if metrics != nil {
					metrics.Stage2DataBytes.Add(s2b)
					metrics.PagesDecoded.Add(int64(s2p))
				}
			}

			// Populate Times only when the query references _time.
			outRows := len(survivingRows)
			if hasTimeSlot {
				for _, b := range bindings {
					if b.kind == bindTime {
						st.timesBuf = buildTimesFromColumn(st.timesBuf, &st.outCols[b.slot], b.timeLeaf, outRows)

						break
					}
				}
				st.batch.Times = st.timesBuf[:outRows]
			} else {
				st.batch.Times = nil
			}

			st.batch.Rows = outRows
			st.batch.Cols = st.outCols
			st.batch.PreFiltered = stage1Decoded || req.Filter == nil
			st.batch.RowGroupID = rgID
			st.batch.ClearSelection()

			if err := emit(workerID, &st.batch); err != nil {
				return err
			}
		}
	}

	return nil
}

// prefilterPureDictColumns fetches ONLY the dictionary pages of pure-dict
// string filter columns in 1 coalesced prefetch, tests them via EvalDictOnly
// (caching the verdict LUT under chunkDictID), and returns true if any column's
// dictionary has zero matching entries (pruning the entire row group!).
func prefilterPureDictColumns(
	ctx context.Context,
	fh *openFileHandle,
	rgIdx uint32,
	filterCols []colBinding,
	reader *parquetpage.Reader,
	st *rgWorkerState,
) (bool, error) {
	rg := &fh.meta.Meta.RowGroups[rgIdx]
	type dictCandidate struct {
		slot    int
		leaf    *parquetpage.Leaf
		span    lxidx.PageSpan
		chunkID uint64
	}
	var cands []dictCandidate
	var prefetch []part.ByteRange
	for _, b := range filterCols {
		if b.kind != bindNode || b.node == nil || b.node.Shape != parquetpage.ShapeLeaf || b.node.Leaf == nil {
			continue
		}
		leaf := b.node.Leaf
		if leaf.MaxRepLevel > 0 || leaf.Kind() != vec.KindString || int(leaf.ColIdx) >= len(rg.Columns) {
			continue
		}
		cm := &rg.Columns[leaf.ColIdx].MetaData
		if !isPureDictChunk(cm) {
			continue
		}
		dictOff := uint64(cm.DictionaryPageOffset)
		dictLen := uint32(cm.DataPageOffset - cm.DictionaryPageOffset)
		if entry, ok := fh.meta.getChunkIndex(rgIdx, leaf.ColIdx); ok && entry.OffIndex != nil && len(entry.OffIndex.PageLocations) > 0 {
			if first := entry.OffIndex.PageLocations[0].Offset; first > cm.DictionaryPageOffset {
				dictLen = uint32(first - cm.DictionaryPageOffset)
			}
		}
		if dictLen == 0 {
			continue
		}
		span := lxidx.PageSpan{
			RowGroupIdx: rgIdx,
			LeafColIdx:  leaf.ColIdx,
			DictOff:     dictOff,
			DictLen:     dictLen,
			Codec:       uint8(cm.Codec),
		}
		cands = append(cands, dictCandidate{
			slot:    b.slot,
			leaf:    leaf,
			span:    span,
			chunkID: makeChunkDictID(fh.meta.FileID, rgIdx, leaf.ColIdx),
		})
		prefetch = append(prefetch, part.ByteRange{Off: int64(dictOff), Len: int64(dictLen)})
	}
	if len(cands) == 0 {
		return false, nil
	}

	prefetchClassRanges(ctx, fh.src, prefetch, objstore.ClassColumnar)

	for _, c := range cands {
		dictCol, ok, err := reader.DecodeDictColumn(ctx, st.decScratch, c.span)
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		if !st.batchFlt.EvalDictOnly(c.slot, dictCol, c.chunkID) {
			return true, nil
		}
	}

	return false, nil
}

// decodeBindingsForRows decodes a slice of column bindings for ascending rgRows
// in a single coalesced parquetpage.Reader.DecodeColumnsWithScratch call.
func decodeBindingsForRows(
	ctx context.Context,
	fh *openFileHandle,
	rgIdx uint32,
	cols []colBinding,
	rgRows []uint32,
	reader *parquetpage.Reader,
	st *rgWorkerState,
	dstCols []vec.Column,
	preserveOtherSlots bool,
) (bytesFetched int64, pagesDecoded int, err error) {
	_ = preserveOtherSlots
	nRows := len(rgRows)
	st.spansBuf = st.spansBuf[:0]
	st.colPtrBuf = st.colPtrBuf[:0]

	type mapExtraction struct {
		slot   int
		subkey string
		tmpIdx int
	}
	type multiMerge struct {
		slot     int
		tmpStart int
		tmpCount int
	}
	var mapExts []mapExtraction
	var multiMerges []multiMerge
	mapNodeToTmp := map[string]int(nil)
	tmpCount := 0
	multiTmpCount := 0

	// Pre-size temporary column slices before taking element pointers for
	// st.colPtrBuf so slice growth never invalidates earlier pointers.
	needMapTmp, needMultiTmp := 0, 0
	for _, b := range cols {
		switch b.kind {
		case bindMapSubkey:
			needMapTmp++
		case bindMultiNode:
			needMultiTmp += len(b.multiNodes)
		}
	}
	if needMapTmp > 0 {
		if cap(st.mapTmpCols) < needMapTmp {
			st.mapTmpCols = make([]vec.Column, needMapTmp)
		} else {
			st.mapTmpCols = st.mapTmpCols[:needMapTmp]
		}
	}
	if needMultiTmp > 0 {
		if cap(st.multiTmpCols) < needMultiTmp {
			st.multiTmpCols = make([]vec.Column, needMultiTmp)
		} else {
			st.multiTmpCols = st.multiTmpCols[:needMultiTmp]
		}
	}

	// Reset and collect spans for physical Parquet columns.
	for _, b := range cols {
		switch b.kind {
		case bindAbsent:
			dstCols[b.slot] = vec.Column{}
			st.batch.DictUnsorted[b.slot] = false
			st.batch.ChunkDictID[b.slot] = 0
		case bindHiveConst:
			makeConstStringColumn(&dstCols[b.slot], b.hiveVal, nRows)
			st.batch.DictUnsorted[b.slot] = false
			st.batch.ChunkDictID[b.slot] = 0
		case bindTime:
			sp, err := resolvePageSpan(ctx, fh, rgIdx, b.timeLeaf, &st.scanScr, st.budget)
			if err != nil {
				return 0, 0, err
			}
			// Request unix nanoseconds directly into KindInt when timeLeaf is a
			// timestamp/date leaf (zero RFC3339 formatting!).
			if b.timeLeaf.Conv.IsTime() || b.timeLeaf.Conv.Op == parquetpage.OpDate {
				dstCols[b.slot].Kind = vec.KindInt
			} else {
				dstCols[b.slot].Kind = 0
			}
			st.spansBuf = append(st.spansBuf, sp)
			st.colPtrBuf = append(st.colPtrBuf, &dstCols[b.slot])
			st.batch.DictUnsorted[b.slot] = false
			st.batch.ChunkDictID[b.slot] = 0
		case bindNode:
			if b.node.Shape == parquetpage.ShapeLeaf && b.node.Leaf != nil && b.node.Leaf.MaxRepLevel == 0 {
				sp, err := resolvePageSpan(ctx, fh, rgIdx, b.node.Leaf, &st.scanScr, st.budget)
				if err != nil {
					return 0, 0, err
				}
				// Ensure non-_time timestamp leaves decode as their normal KindString (RFC3339).
				dstCols[b.slot].Kind = 0
				st.spansBuf = append(st.spansBuf, sp)
				st.colPtrBuf = append(st.colPtrBuf, &dstCols[b.slot])
				st.batch.DictUnsorted[b.slot] = true
				st.batch.ChunkDictID[b.slot] = makeChunkDictID(fh.meta.FileID, rgIdx, b.node.Leaf.ColIdx)
			} else {
				// Nested LIST / MAP / STRUCT node: append spans for all member leaves.
				for _, lf := range b.node.Leaves {
					sp, err := resolvePageSpan(ctx, fh, rgIdx, lf, &st.scanScr, st.budget)
					if err != nil {
						return 0, 0, err
					}
					st.spansBuf = append(st.spansBuf, sp)
				}
				dstCols[b.slot].Kind = 0
				st.colPtrBuf = append(st.colPtrBuf, &dstCols[b.slot])
				st.batch.DictUnsorted[b.slot] = false
				st.batch.ChunkDictID[b.slot] = 0
			}
		case bindMultiNode:
			startIdx := multiTmpCount
			for _, node := range b.multiNodes {
				tmpIdx := multiTmpCount
				multiTmpCount++
				if node.Shape == parquetpage.ShapeLeaf && node.Leaf != nil && node.Leaf.MaxRepLevel == 0 {
					sp, err := resolvePageSpan(ctx, fh, rgIdx, node.Leaf, &st.scanScr, st.budget)
					if err != nil {
						return 0, 0, err
					}
					st.spansBuf = append(st.spansBuf, sp)
				} else {
					for _, lf := range node.Leaves {
						sp, err := resolvePageSpan(ctx, fh, rgIdx, lf, &st.scanScr, st.budget)
						if err != nil {
							return 0, 0, err
						}
						st.spansBuf = append(st.spansBuf, sp)
					}
				}
				st.multiTmpCols[tmpIdx].Kind = 0
				st.colPtrBuf = append(st.colPtrBuf, &st.multiTmpCols[tmpIdx])
			}
			multiMerges = append(multiMerges, multiMerge{
				slot:     b.slot,
				tmpStart: startIdx,
				tmpCount: len(b.multiNodes),
			})
			st.batch.DictUnsorted[b.slot] = false
			st.batch.ChunkDictID[b.slot] = 0
		case bindMapSubkey:
			if mapNodeToTmp == nil {
				mapNodeToTmp = make(map[string]int, 4)
			}
			tmpIdx, exists := mapNodeToTmp[b.node.Path]
			if !exists {
				tmpIdx = tmpCount
				tmpCount++
				mapNodeToTmp[b.node.Path] = tmpIdx
				for _, lf := range b.node.Leaves {
					sp, err := resolvePageSpan(ctx, fh, rgIdx, lf, &st.scanScr, st.budget)
					if err != nil {
						return 0, 0, err
					}
					st.spansBuf = append(st.spansBuf, sp)
				}
				st.mapTmpCols[tmpIdx].Kind = 0
				st.colPtrBuf = append(st.colPtrBuf, &st.mapTmpCols[tmpIdx])
			}
			mapExts = append(mapExts, mapExtraction{slot: b.slot, subkey: b.mapSubkey, tmpIdx: tmpIdx})
			st.batch.DictUnsorted[b.slot] = false
			st.batch.ChunkDictID[b.slot] = 0
		}
	}

	if len(st.spansBuf) > 0 {
		stats, err := reader.DecodeColumnsWithScratch(ctx, st.decScratch, st.spansBuf, rgRows, st.colPtrBuf)
		if err != nil {
			return 0, 0, err
		}
		bytesFetched = stats.BytesFetched
		pagesDecoded = stats.DataPagesDecoded
	}

	// Clear DictUnsorted for columns that did not actually materialize as vec.Dict,
	// and normalize decoded MAP columns to match shredded putMap null semantics.
	for _, b := range cols {
		if dstCols[b.slot].Layout != vec.Dict {
			st.batch.DictUnsorted[b.slot] = false
			st.batch.ChunkDictID[b.slot] = 0
		}
		if b.kind == bindNode && b.node != nil && b.node.Shape == parquetpage.ShapeMap {
			normalizeShreddedMapColumn(&dstCols[b.slot])
		}
	}

	// Merge any duplicate-path sources into their output columns.
	for _, mm := range multiMerges {
		mergeDuplicatePathColumns(&dstCols[mm.slot], st.multiTmpCols[mm.tmpStart:mm.tmpStart+mm.tmpCount], nRows)
	}

	// Extract any dotted map subkeys from their decoded KindVariant map columns.
	for _, me := range mapExts {
		extractMapSubkeyColumn(&dstCols[me.slot], &st.mapTmpCols[me.tmpIdx], me.subkey)
	}

	return bytesFetched, pagesDecoded, nil
}

func emitMetadataOnlyRowGroup(
	ctx context.Context,
	workerID int,
	fh *openFileHandle,
	rgIdx uint32,
	intervals []rowInterval,
	delBits vec.Bitmap,
	st *rgWorkerState,
	emit func(workerID int, batch *exec.ExternalBatch) error,
) error {
	rgID := makeRowGroupID(fh.meta.FileID, rgIdx)
	for _, iv := range intervals {
		for start := iv.start; start < iv.end; start += MaxBatchRows {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(start+MaxBatchRows, iv.end)
			rows := int(end - start)
			if delBits != nil {
				alive := 0
				for r := start; r < end; r++ {
					if !delBits.Get(int(r)) {
						alive++
					}
				}
				rows = alive
			}
			if rows == 0 {
				continue
			}
			if cap(st.timesBuf) < rows {
				st.timesBuf = make([]int64, rows)
			} else {
				st.timesBuf = st.timesBuf[:rows]
				clear(st.timesBuf)
			}
			st.batch.Rows = rows
			st.batch.Times = st.timesBuf
			st.batch.Cols = nil
			st.batch.PreFiltered = true
			st.batch.RowGroupID = rgID
			st.batch.ClearSelection()
			if err := emit(workerID, &st.batch); err != nil {
				return err
			}
		}
	}

	return nil
}

func bindingCompressedSize(rg *format.RowGroup, b colBinding) int64 {
	switch b.kind {
	case bindHiveConst, bindAbsent:
		return 0
	case bindTime:
		if b.timeLeaf != nil && int(b.timeLeaf.ColIdx) < len(rg.Columns) {
			return rg.Columns[b.timeLeaf.ColIdx].MetaData.TotalCompressedSize
		}
	case bindNode, bindMapSubkey:
		if b.node != nil {
			var total int64
			for _, lf := range b.node.Leaves {
				if int(lf.ColIdx) < len(rg.Columns) {
					total += rg.Columns[lf.ColIdx].MetaData.TotalCompressedSize
				}
			}

			return total
		}
	}

	return 1 << 60
}
