package lakeexec

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// RawParquetSplit implements Tier 2 direct raw S3 Parquet scanning behind the
// identical BlockStream contract as IndexedSplit. Used for fresh unindexed
// files, ETag/size drift, --no-sidecar A/B runs, and automatic runtime
// corruption recovery (supporting StartFileRowOffset resume with zero duplicates).
type RawParquetSplit struct {
	source             *LakeSource
	file               catalog.LakeFile
	plan               exec.LakePlan
	budget             *mem.Budget
	startFileRowOffset uint64 // resume row offset for mid-file Tier 1 corruption recovery

	opened        bool
	pqSrc         part.PartSource
	fileMeta      *format.FileMetaData
	schema        *parquetpage.Schema
	reader        *parquetpage.Reader
	scratch       *parquetpage.DecodeScratch
	scanScratch   parquetpage.ScanScratch
	timeNode      *parquetpage.Node
	reqCols       []rawColReq
	eqCols        []rawEqColReq
	needTime      bool
	rgIdx         int
	rgFileRowBase uint64
	rowInRG       uint32

	// Current row group's synthesized spans (computed once per RowGroup).
	curRGLoaded int
	curSpans    []lxidx.PageSpan

	// Reusable buffers.
	rgRowsBuf   []uint32
	outColsV    []vec.Column
	compactCols []vec.Column
	timesBuf    []int64
	keepIdx     []int
}

type rawColReq struct {
	name      string
	node      *parquetpage.Node
	isTime    bool
	wantNanos bool
}

type rawEqColReq struct {
	fieldID int32
	leaf    *parquetpage.Leaf
}

var _ BlockStream = (*RawParquetSplit)(nil)

func newRawParquetSplit(
	source *LakeSource,
	file catalog.LakeFile,
	plan exec.LakePlan,
	budget *mem.Budget,
	startFileRowOffset uint64,
) *RawParquetSplit {
	return &RawParquetSplit{
		source:             source,
		file:               file,
		plan:               plan,
		budget:             budget,
		startFileRowOffset: startFileRowOffset,
		curRGLoaded:        -1,
	}
}

// Close releases Parquet reader and PartSource resources held by sp.
func (sp *RawParquetSplit) Close() error {
	sp.scanScratch.Close()
	if sp.scratch != nil {
		sp.scratch.Close()
		sp.scratch = nil
	}
	if sp.reader != nil {
		_ = sp.reader.Close()
		sp.reader = nil
	}
	if sp.pqSrc != nil {
		_ = sp.pqSrc.Close()
		sp.pqSrc = nil
	}

	return nil
}

func (sp *RawParquetSplit) open(ctx context.Context) error {
	if sp.opened {
		return nil
	}
	sp.opened = true

	// File-level partition pruning even on Tier 2 raw scans!
	if sp.plan.Filter != nil && evalExprOnPartition(sp.plan.Filter, sp.file.PartitionValues) == triFalse {
		return nil
	}

	pqSrc := sp.source.openParquetPartSource(sp.file, tierLabel2, kindRawParquet)
	rawCtx := withIOKind(ctx, tierLabel2, kindRawParquet)
	meta, schema, err := readParquetFooterFromSource(rawCtx, pqSrc, 0, 0, sp.source.BinaryAsString)
	if err != nil {
		_ = pqSrc.Close()

		return err
	}

	sp.pqSrc = pqSrc
	sp.fileMeta = meta
	sp.schema = schema
	sp.timeNode = findTimeNode(schema, sp.file, sp.source.timeFields())
	sp.reader = parquetpage.NewReader(pqSrc, schema, parquetpage.DecodeOptions{
		CoalesceGap:    sp.source.coalesceGap(),
		MaxRangeBytes:  sp.source.maxRangeBytes(),
		BinaryAsString: sp.source.BinaryAsString,
		Budget:         sp.budget,
	})
	sp.scratch = parquetpage.NewDecodeScratch(sp.budget)

	// Build minimal set of required Parquet columns (filter + projection + eq-deletes).
	seen := make(map[string]struct{}, len(sp.plan.FilterCols)+len(sp.plan.ProjectCols)+2)
	addCol := func(name string) {
		if name == "" {
			return
		}
		if name == part.TimePath {
			sp.needTime = true

			return
		}
		if _, dup := seen[name]; dup {
			return
		}
		seen[name] = struct{}{}
		if _, isPart := sp.file.PartitionValues[name]; isPart {
			return
		}
		node := resolveSchemaNode(schema, sp.file, name)
		if node == nil {
			return
		}
		sp.reqCols = append(sp.reqCols, rawColReq{name: name, node: node})
	}

	if sp.plan.AllCols {
		for _, node := range schema.Sources() {
			if node.Path != "" {
				// Map back to Iceberg evolved name if FieldID is remapped.
				name := evolvedNameForNode(node, sp.file)
				addCol(name)
			}
		}
	}
	for _, c := range sp.plan.FilterCols {
		addCol(c)
	}
	for _, c := range sp.plan.ProjectCols {
		addCol(c)
	}
	if isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime) || sp.plan.TimeGroupOp != 0 {
		sp.needTime = true
	}
	if sp.needTime && sp.timeNode != nil {
		sp.reqCols = append(sp.reqCols, rawColReq{
			name:      part.TimePath,
			node:      sp.timeNode,
			isTime:    true,
			wantNanos: true,
		})
	}

	if sp.file.HasEqualityDeletes {
		for _, fid := range sp.file.EqualityDeleteCols {
			if lf, ok := schema.LeafByFieldID(fid); ok {
				sp.eqCols = append(sp.eqCols, rawEqColReq{fieldID: fid, leaf: lf})
			}
		}
	}

	return nil
}

func resolveSchemaNode(schema *parquetpage.Schema, file catalog.LakeFile, colName string) *parquetpage.Node {
	if fid, ok := file.FieldIDByName[colName]; ok && fid > 0 {
		if n, found := schema.ByFieldID(fid); found {
			return n
		}
	}
	if n, found := schema.ByPath(colName); found {
		return n
	}

	return nil
}

func evolvedNameForNode(node *parquetpage.Node, file catalog.LakeFile) string {
	if node.FieldID > 0 && len(file.FieldIDByName) > 0 {
		for name, fid := range file.FieldIDByName {
			if fid == node.FieldID {
				return name
			}
		}
	}

	return node.Path
}

// Next yields the next decoded Tier 2 BlockBatch (up to DefaultVBlockRows rows)
// with Iceberg positional and equality deletes already enforced.
func (sp *RawParquetSplit) Next(ctx context.Context, dst *BlockBatch) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !sp.opened {
		if err := sp.open(ctx); err != nil {
			return false, err
		}
	}
	if sp.fileMeta == nil {
		return false, nil
	}

	rawCtx := withIOKind(ctx, tierLabel2, kindRawParquet)

	for sp.rgIdx < len(sp.fileMeta.RowGroups) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		rg := &sp.fileMeta.RowGroups[sp.rgIdx]
		rgRowsTotal := uint64(max(rg.NumRows, 0))
		rgEndFileRow := sp.rgFileRowBase + rgRowsTotal

		// Skip row groups completely before startFileRowOffset (mid-file fallback resume).
		if rgRowsTotal == 0 || rgEndFileRow <= sp.startFileRowOffset {
			sp.rgFileRowBase = rgEndFileRow
			sp.rgIdx++
			sp.rowInRG = 0

			continue
		}

		// Advance rowInRG to startFileRowOffset if resuming mid-row-group.
		if sp.rgFileRowBase+uint64(sp.rowInRG) < sp.startFileRowOffset {
			sp.rowInRG = uint32(sp.startFileRowOffset - sp.rgFileRowBase)
		}

		if uint64(sp.rowInRG) >= rgRowsTotal {
			sp.rgFileRowBase = rgEndFileRow
			sp.rgIdx++
			sp.rowInRG = 0

			continue
		}

		// RowGroup-level min/max statistics pruning (0 column reads for pruned RowGroups).
		if sp.rowInRG == 0 && sp.rowGroupPruned(rg) {
			sp.rgFileRowBase = rgEndFileRow
			sp.rgIdx++
			sp.rowInRG = 0

			continue
		}

		// Determine current virtual-block slice inside this RowGroup.
		chunkRows := min(uint32(lxidx.DefaultVBlockRows), uint32(rgRowsTotal)-sp.rowInRG)
		vbStartInRG := sp.rowInRG
		vbFileRowBase := sp.rgFileRowBase + uint64(vbStartInRG)
		sp.rowInRG += chunkRows

		// Build surviving row IDs after Iceberg positional / Puffin DV subtraction.
		sp.rgRowsBuf = sp.rgRowsBuf[:0]
		if cap(sp.rgRowsBuf) < int(chunkRows) {
			sp.rgRowsBuf = make([]uint32, 0, chunkRows)
		}
		bm := sp.file.PositionalDeletes
		if hasDeletesInRange(bm, vbFileRowBase, chunkRows) {
			end := vbFileRowBase + uint64(chunkRows)
			c := bm.Cursor()
			c.Seek(vbFileRowBase)
			next, ok := c.Next()
			var i uint32
			for ok && next < end {
				delOff := uint32(next - vbFileRowBase)
				for ; i < delOff; i++ {
					sp.rgRowsBuf = append(sp.rgRowsBuf, vbStartInRG+i)
				}
				i = delOff + 1
				next, ok = c.Next()
			}
			for ; i < chunkRows; i++ {
				sp.rgRowsBuf = append(sp.rgRowsBuf, vbStartInRG+i)
			}
		} else {
			for i := range chunkRows {
				sp.rgRowsBuf = append(sp.rgRowsBuf, vbStartInRG+i)
			}
		}
		if len(sp.rgRowsBuf) == 0 {
			continue
		}

		// Synthesize or load PageSpans for this RowGroup once.
		if sp.curRGLoaded != sp.rgIdx {
			spans, err := sp.loadRowGroupSpans(rawCtx, rg, uint32(sp.rgIdx))
			if err != nil {
				return false, err
			}
			sp.curSpans = spans
			sp.curRGLoaded = sp.rgIdx
		}

		outCols := make(map[string]*vec.Column, len(sp.reqCols)+len(sp.file.PartitionValues))
		eqColsByFID := make(map[int32]*vec.Column, len(sp.eqCols))
		var timeCol *vec.Column

		totalOut := len(sp.reqCols) + len(sp.eqCols)
		if totalOut > 0 && len(sp.curSpans) > 0 {
			if cap(sp.outColsV) < totalOut {
				sp.outColsV = make([]vec.Column, totalOut)
			} else {
				sp.outColsV = sp.outColsV[:totalOut]
			}
			outPtrs := make([]*vec.Column, totalOut)
			for i, r := range sp.reqCols {
				sp.outColsV[i].Kind = 0
				if r.wantNanos {
					sp.outColsV[i].Kind = vec.KindInt
				}
				outPtrs[i] = &sp.outColsV[i]
			}
			for i := range sp.eqCols {
				idx := len(sp.reqCols) + i
				sp.outColsV[idx].Kind = 0
				outPtrs[idx] = &sp.outColsV[idx]
			}
			if _, err := sp.reader.DecodeColumnsWithScratch(rawCtx, sp.scratch, sp.curSpans, sp.rgRowsBuf, outPtrs); err != nil {
				return false, err
			}
			for i, r := range sp.reqCols {
				if r.isTime {
					timeCol = outPtrs[i]
				} else {
					outCols[r.name] = outPtrs[i]
				}
			}
			for i, er := range sp.eqCols {
				eqColsByFID[er.fieldID] = outPtrs[len(sp.reqCols)+i]
			}
		}

		rows := len(sp.rgRowsBuf)

		// Enforce Iceberg equality deletes if active on this file.
		if sp.file.HasEqualityDeletes && len(sp.file.EqualityDeleteSets) > 0 {
			keepMask := make([]bool, rows)
			for i := range keepMask {
				keepMask[i] = true
			}
			applyEqualityDeletesMask(keepMask, eqColsByFID, sp.file.EqualityDeleteSets)
			sp.keepIdx = sp.keepIdx[:0]
			for i, ok := range keepMask {
				if ok {
					sp.keepIdx = append(sp.keepIdx, i)
				}
			}
			if len(sp.keepIdx) == 0 {
				continue
			}
			if len(sp.keepIdx) < rows {
				if cap(sp.compactCols) < len(outCols)+1 {
					sp.compactCols = make([]vec.Column, len(outCols)+1)
				} else {
					sp.compactCols = sp.compactCols[:len(outCols)+1]
				}
				slot := 0
				for name, col := range outCols {
					compactColumnInto(&sp.compactCols[slot], col, sp.keepIdx)
					outCols[name] = &sp.compactCols[slot]
					slot++
				}
				if timeCol != nil {
					compactColumnInto(&sp.compactCols[slot], timeCol, sp.keepIdx)
					timeCol = &sp.compactCols[slot]
				}
				rows = len(sp.keepIdx)
			}
		}

		// Attach partition columns.
		for k, v := range sp.file.PartitionValues {
			if _, exists := outCols[k]; !exists {
				outCols[k] = makePartitionColumn(v, rows)
			}
		}

		if cap(sp.timesBuf) < rows {
			sp.timesBuf = make([]int64, rows)
		} else {
			sp.timesBuf = sp.timesBuf[:rows]
		}
		if timeCol != nil {
			for i := range rows {
				sp.timesBuf[i] = extractTimeNanos(timeCol, i, sp.timeNode)
			}
		} else {
			clear(sp.timesBuf)
		}

		dst.Rows = rows
		dst.Times = sp.timesBuf
		dst.Columns = outCols
		dst.Tier = 2
		sp.source.recordTierBlocks(2, 1)

		return true, nil
	}

	return false, nil
}

func (sp *RawParquetSplit) loadRowGroupSpans(ctx context.Context, rg *format.RowGroup, rgIdx uint32) ([]lxidx.PageSpan, error) {
	var leafCols []uint32
	for _, r := range sp.reqCols {
		leafCols = append(leafCols, r.node.LeafCols()...)
	}
	for _, er := range sp.eqCols {
		leafCols = append(leafCols, er.leaf.ColIdx)
	}
	if len(leafCols) == 0 {
		return nil, nil
	}

	// Prefetch all required column chunks (or native OffsetIndexes) in one batch.
	var pref []part.ByteRange
	for _, leafIdx := range leafCols {
		if int(leafIdx) >= len(rg.Columns) {
			return nil, fmt.Errorf("lakeexec: leaf %d out of row group columns (%d)", leafIdx, len(rg.Columns))
		}
		cc := &rg.Columns[leafIdx]
		if cc.OffsetIndexOffset > 0 && cc.OffsetIndexLength > 0 {
			pref = append(pref, part.ByteRange{Off: cc.OffsetIndexOffset, Len: int64(cc.OffsetIndexLength)})
		} else {
			off, length, err := parquetpage.ChunkByteRange(&cc.MetaData)
			if err != nil {
				return nil, err
			}
			pref = append(pref, part.ByteRange{Off: off, Len: length})
		}
	}
	if len(pref) > 1 {
		sp.pqSrc.PrefetchRanges(ctx, pref)
	}

	spans := make([]lxidx.PageSpan, 0, len(leafCols))
	for _, leafIdx := range leafCols {
		cc := &rg.Columns[leafIdx]
		lf, ok := sp.schema.Leaf(leafIdx)
		if !ok {
			return nil, fmt.Errorf("lakeexec: unknown leaf %d", leafIdx)
		}

		// Fast path: native Parquet OffsetIndex avoids downloading the entire chunk just to map pages!
		if cc.OffsetIndexOffset > 0 && cc.OffsetIndexLength > 0 {
			span, err := sp.spanFromNativeOffsetIndex(ctx, rg, rgIdx, leafIdx, cc)
			if err == nil {
				spans = append(spans, span)

				continue
			}
		}

		// Legacy Parquet v1 (no OffsetIndex): synthesize PageSpan from chunk bytes.
		off, length, err := parquetpage.ChunkByteRange(&cc.MetaData)
		if err != nil {
			return nil, err
		}
		view, err := sp.pqSrc.PinRange(ctx, off, length)
		if err != nil {
			return nil, err
		}
		cm, serr := parquetpage.SynthesizeChunkFromBytes(view.Data, uint64(off), &cc.MetaData, lf.MaxRepLevel, nil, &sp.scanScratch)
		view.Release()
		if serr != nil {
			return nil, serr
		}
		cm.RowGroupIdx = rgIdx
		cm.LeafColIdx = leafIdx
		spans = append(spans, cm.PageSpan())
	}

	return spans, nil
}

func (sp *RawParquetSplit) spanFromNativeOffsetIndex(
	ctx context.Context,
	rg *format.RowGroup,
	rgIdx uint32,
	leafIdx uint32,
	cc *format.ColumnChunk,
) (lxidx.PageSpan, error) {
	view, err := sp.pqSrc.PinRange(ctx, cc.OffsetIndexOffset, int64(cc.OffsetIndexLength))
	if err != nil {
		return lxidx.PageSpan{}, err
	}
	var proto thrift.CompactProtocol
	oi := new(format.OffsetIndex)
	err = thrift.NewDecoder(proto.NewReaderFromBytes(view.Data)).Decode(oi)
	view.Release()
	if err != nil || len(oi.PageLocations) == 0 {
		return lxidx.PageSpan{}, fmt.Errorf("invalid offset index")
	}

	var dictOff uint64
	var dictLen uint32
	if cc.MetaData.DictionaryPageOffset > 0 && cc.MetaData.DictionaryPageOffset < cc.MetaData.DataPageOffset {
		dictOff = uint64(cc.MetaData.DictionaryPageOffset)
		dictLen = uint32(cc.MetaData.DataPageOffset - cc.MetaData.DictionaryPageOffset)
	}

	pages := make([]lxidx.PageLocation, len(oi.PageLocations))
	for i, pl := range oi.PageLocations {
		var numRows uint32
		if i+1 < len(oi.PageLocations) {
			if oi.PageLocations[i+1].FirstRowIndex >= pl.FirstRowIndex {
				numRows = uint32(oi.PageLocations[i+1].FirstRowIndex - pl.FirstRowIndex)
			}
		} else if rg.NumRows >= pl.FirstRowIndex {
			numRows = uint32(rg.NumRows - pl.FirstRowIndex)
		}
		pages[i] = lxidx.PageLocation{
			ByteOffset:     uint64(pl.Offset),
			FirstRowInRG:   uint32(pl.FirstRowIndex),
			TotalPageBytes: uint32(pl.CompressedPageSize),
			NumRows:        numRows,
		}
	}

	return lxidx.PageSpan{
		DictOff:     dictOff,
		RowGroupIdx: rgIdx,
		LeafColIdx:  leafIdx,
		DictLen:     dictLen,
		Codec:       uint8(cc.MetaData.Codec),
		PageVersion: 2,
		Pages:       pages,
	}, nil
}

// rowGroupPruned checks Parquet RowGroup column min/max statistics against
// time bounds to skip completely out-of-range RowGroups in Tier 2.
func (sp *RawParquetSplit) rowGroupPruned(rg *format.RowGroup) bool {
	if !isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime) || sp.timeNode == nil || sp.timeNode.Leaf == nil {
		return false
	}
	leafIdx := int(sp.timeNode.Leaf.ColIdx)
	if leafIdx >= len(rg.Columns) {
		return false
	}
	stats := &rg.Columns[leafIdx].MetaData.Statistics
	minBytes := stats.MinValue
	if len(minBytes) == 0 {
		minBytes = stats.Min
	}
	maxBytes := stats.MaxValue
	if len(maxBytes) == 0 {
		maxBytes = stats.Max
	}
	if len(minBytes) != 8 || len(maxBytes) != 8 {
		return false
	}
	rawMin := int64(binary.LittleEndian.Uint64(minBytes))
	rawMax := int64(binary.LittleEndian.Uint64(maxBytes))
	unit, isTime := sp.timeNode.Leaf.Conv.TimeUnit()
	var rgMin, rgMax int64
	if isTime {
		var ok1, ok2 bool
		rgMin, ok1 = parquetpage.ScaledNanos(rawMin, unit)
		rgMax, ok2 = parquetpage.ScaledNanos(rawMax, unit)
		if !ok1 || !ok2 {
			return false
		}
	} else {
		if sp.timeNode.Leaf.Conv.Op != parquetpage.OpInt64 {
			return false
		}
		var ok bool
		rgMin, rgMax, ok = plainEpochNanosBounds(rawMin, rawMax)
		if !ok {
			return false
		}
	}

	return rgMax < sp.plan.MinTime || rgMin > sp.plan.MaxTime
}

// plainEpochNanosBounds proves that both endpoints and every value between
// them use one monotonic conversion, without overflowing int64. Unit
// thresholds are discontinuous; unknown bounds must not prune a row group.
func plainEpochNanosBounds(lo, hi int64) (int64, int64, bool) {
	scale := epochNanosScale(lo)
	if lo > hi || scale != epochNanosScale(hi) || (lo < 0 && hi >= 0) ||
		lo < math.MinInt64/scale || hi > math.MaxInt64/scale {
		return 0, 0, false
	}
	return lo * scale, hi * scale, true
}

// splitAssignment describes one file's resolved execution plan across Tier 0/1/2.
type splitAssignment struct {
	file             catalog.LakeFile
	hasSidecar       bool
	ref              indexer.SidecarRef
	ix               *lxidx.Index
	ixSrc            part.PartSource
	remainingVBlocks []int
	useRaw           bool
}

func (a *splitAssignment) closeSidecar() {
	if a.ix != nil {
		_ = a.ix.Close()
		a.ix = nil
	}
	if a.ixSrc != nil {
		_ = a.ixSrc.Close()
		a.ixSrc = nil
	}
}

// planSplits resolves catalog files, joins against SidecarRegistry, runs Tier 0
// metadata fast paths, and classifies every remaining file into Tier 1 or Tier 2.
func (s *LakeSource) planSplits(
	ctx context.Context,
	plan exec.LakePlan,
	opts exec.Options,
	workers int,
) (_ []*splitAssignment, _ *exec.LakeTier0Outcome, err error) {
	defer panicerr.Recover(&err)
	files, err := s.resolveFiles(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(files) == 0 {
		return nil, nil, nil
	}

	budget := opts.Budget
	if budget == nil {
		budget = s.Budget
	}
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}

	// Join LakeFiles against SidecarRegistry (<= 2 GETs via Sidecar Manifest).
	var refs map[string]indexer.SidecarRef
	if !s.DisableSidecars && s.Registry != nil {
		tasks := make([]indexer.Task, len(files))
		for i, f := range files {
			tasks[i] = indexer.Task{
				SourceURI:  f.URI,
				SourceSize: f.Size,
				SourceETag: f.ETag,
			}
		}
		refs, err = s.Registry.Lookup(withIOKind(ctx, tierLabel0, kindManifest), tasks)
		if err != nil {
			// Manifest lookup failure degrades gracefully to Tier 2 raw scanning
			// unless context was cancelled.
			if ctx.Err() != nil {
				return nil, nil, ctx.Err()
			}
			refs = nil
		}
	}

	hotTier := tierLabel1
	if plan.CountOnly && !opts.ScanText {
		hotTier = tierLabel0
	}
	hotCtx := withIOKind(ctx, hotTier, kindHotcache)

	if workers <= 1 || len(files) <= 1 {
		tier0 := &exec.LakeTier0Outcome{}
		assignments := make([]*splitAssignment, 0, len(files))
		commit := false
		defer func() {
			if !commit {
				for _, a := range assignments {
					a.closeSidecar()
				}
			}
		}()
		for _, f := range files {
			a, t0, perr := s.planOneFile(ctx, hotCtx, f, refs, plan, opts, budget)
			if perr != nil {
				return nil, nil, perr
			}
			if t0.handled {
				t0.mergeInto(tier0)
				s.recordTierBlocks(0, t0.blocks)
			}
			if a != nil {
				assignments = append(assignments, a)
			}
		}
		if !tier0.Handled {
			tier0 = nil
		}
		commit = true

		return assignments, tier0, nil
	}

	nWorkers := min(workers, len(files))
	slots := make([]*splitAssignment, len(files))
	tier0Parts := make([]exec.LakeTier0Outcome, nWorkers)
	var (
		nextIdx atomic.Int64
		stop    atomic.Bool
		errMu   sync.Mutex
		first   error
		panics  panicerr.Group
		wg      sync.WaitGroup
	)
	setErr := func(e error) {
		errMu.Lock()
		if first == nil {
			first = e
		}
		errMu.Unlock()
		stop.Store(true)
	}
	wg.Add(nWorkers)
	for w := range nWorkers {
		go func(slot int) {
			defer wg.Done()
			defer panics.Recover(setErr)
			localT0 := &tier0Parts[slot]
			for !stop.Load() {
				i := int(nextIdx.Add(1)) - 1
				if i >= len(files) {
					return
				}
				a, t0, perr := s.planOneFile(ctx, hotCtx, files[i], refs, plan, opts, budget)
				if perr != nil {
					setErr(perr)

					return
				}
				if t0.handled {
					t0.mergeInto(localT0)
					s.recordTierBlocks(0, t0.blocks)
				}
				slots[i] = a
			}
		}(w)
	}
	wg.Wait()

	if perr := panics.Err(); perr != nil {
		for _, a := range slots {
			if a != nil {
				a.closeSidecar()
			}
		}

		return nil, nil, perr
	}
	if first != nil {
		for _, a := range slots {
			if a != nil {
				a.closeSidecar()
			}
		}

		return nil, nil, first
	}

	tier0 := &exec.LakeTier0Outcome{}
	for i := range tier0Parts {
		mergeTier0Outcomes(tier0, &tier0Parts[i])
	}
	if !tier0.Handled {
		tier0 = nil
	}

	assignments := make([]*splitAssignment, 0, len(files))
	for _, a := range slots {
		if a != nil {
			assignments = append(assignments, a)
		}
	}

	return assignments, tier0, nil
}

func (s *LakeSource) planOneFile(
	ctx context.Context,
	hotCtx context.Context,
	f catalog.LakeFile,
	refs map[string]indexer.SidecarRef,
	plan exec.LakePlan,
	opts exec.Options,
	budget *mem.Budget,
) (*splitAssignment, tier0FileResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, tier0FileResult{}, err
	}

	// File-level partition pruning before touching S3 sidecars or Parquet!
	if !opts.ScanText && plan.Filter != nil && evalExprOnPartition(plan.Filter, f.PartitionValues) == triFalse {
		return nil, tier0FileResult{}, nil
	}

	if s.DisableSidecars || s.Registry == nil {
		return &splitAssignment{file: f, useRaw: true}, tier0FileResult{}, nil
	}

	ref, found := refs[f.URI]
	if !found {
		s.recordFallback(fallbackReasonMissing)

		return &splitAssignment{file: f, useRaw: true}, tier0FileResult{}, nil
	}

	normFileETag := objstore.NormalizeETag(f.ETag)
	normRefETag := objstore.NormalizeETag(ref.SourceETag)
	if normFileETag != "" && normRefETag != "" && normFileETag != normRefETag {
		s.recordFallback(fallbackReasonETagDrift)

		return &splitAssignment{file: f, useRaw: true}, tier0FileResult{}, nil
	}

	openCtx := hotCtx
	if f.HasEqualityDeletes && plan.CountOnly && !opts.ScanText {
		openCtx = withIOKind(ctx, tierLabel1, kindHotcache)
	}
	ix, ixSrc, oerr := s.openSidecar(openCtx, f, ref, budget)
	if oerr != nil {
		if ctx.Err() != nil {
			return nil, tier0FileResult{}, ctx.Err()
		}
		reason := classifyFallbackReason(oerr)
		s.recordFallback(reason)
		if reason == fallbackReasonCorrupt && s.OnCorruptSidecar != nil {
			s.OnCorruptSidecar(f, ref, oerr)
		}

		return &splitAssignment{file: f, useRaw: true}, tier0FileResult{}, nil
	}
	keepSidecar := false
	defer func() {
		if !keepSidecar {
			if ix != nil {
				_ = ix.Close()
			}
			if ixSrc != nil {
				_ = ixSrc.Close()
			}
		}
	}()

	// Attempt Tier 0 metadata-only execution (0 Parquet GETs).
	t0Res, t0Err := tryTier0File(ctx, ix, f, plan, opts)
	if t0Err != nil {
		if ctx.Err() != nil {
			return nil, tier0FileResult{}, ctx.Err()
		}
		// Runtime .lxidx corruption during Tier 0 WORD_DIRS/WORD_LISTS -> evict and fallback to Tier 2.
		evictSidecarCache(ixSrc)
		_ = ix.Close()
		_ = ixSrc.Close()
		ix, ixSrc = nil, nil
		s.recordFallback(fallbackReasonCorrupt)
		if s.OnCorruptSidecar != nil {
			s.OnCorruptSidecar(f, ref, t0Err)
		}

		return &splitAssignment{file: f, useRaw: true}, tier0FileResult{}, nil
	}

	if t0Res.handled && t0Res.allSettled {
		return nil, t0Res, nil
	}

	keepSidecar = true

	return &splitAssignment{
		file:             f,
		hasSidecar:       true,
		ref:              ref,
		ix:               ix,
		ixSrc:            ixSrc,
		remainingVBlocks: t0Res.remainingVBlocks,
	}, t0Res, nil
}

func mergeTier0Outcomes(dst, src *exec.LakeTier0Outcome) {
	if src == nil || !src.Handled {
		return
	}
	dst.Handled = true
	dst.TotalCount += src.TotalCount
	dst.NullCount += src.NullCount
	dst.Blocks += src.Blocks
	dst.CountedByIndex += src.CountedByIndex
	dst.CountedByTime += src.CountedByTime
	dst.CountedByDirectory += src.CountedByDirectory
	dst.RowsMatched += src.RowsMatched
	if len(src.StringCounts) > 0 {
		if dst.StringCounts == nil {
			dst.StringCounts = make(map[string]uint64, len(src.StringCounts))
		}
		for k, v := range src.StringCounts {
			dst.StringCounts[k] += v
		}
	}
	if len(src.TimeCounts) > 0 {
		if dst.TimeCounts == nil {
			dst.TimeCounts = make(map[int64]uint64, len(src.TimeCounts))
		}
		for k, v := range src.TimeCounts {
			dst.TimeCounts[k] += v
		}
	}
}

func classifyFallbackReason(err error) string {
	switch {
	case errors.Is(err, lxidx.ErrSourceMismatch):
		return fallbackReasonETagDrift
	case errors.Is(err, objstore.ErrNotFound):
		return fallbackReasonMissing
	default:
		return fallbackReasonCorrupt
	}
}

func isSidecarCorruptionErr(err error) bool {
	if err == nil {
		return false
	}

	return errors.Is(err, lxidx.ErrSidecarInvalid) ||
		errors.Is(err, lxidx.ErrSourceMismatch) ||
		errors.Is(err, lxidx.ErrUnsupportedVersion) ||
		errors.Is(err, part.ErrCorrupt) ||
		errors.Is(err, objstore.ErrNotFound)
}

// hybridStream iterates through all remaining Tier 1 (IndexedSplit) and Tier 2
// (RawParquetSplit) assignments behind a single exec.LakeStream contract,
// automatically recovering mid-file Tier 1 corruption via Tier 2 resume.
type hybridStream struct {
	source      *LakeSource
	plan        exec.LakePlan
	opts        exec.Options
	budget      *mem.Budget
	assignments []*splitAssignment
	idx         int
	curIndexed  *IndexedSplit
	curRaw      *RawParquetSplit
	batchBuf    BlockBatch
}

var _ exec.LakeStream = (*hybridStream)(nil)

func (h *hybridStream) Close() error {
	if h.curIndexed != nil {
		_ = h.curIndexed.Close()
		h.curIndexed = nil
	}
	if h.curRaw != nil {
		_ = h.curRaw.Close()
		h.curRaw = nil
	}
	for i := h.idx; i < len(h.assignments); i++ {
		if h.assignments[i] != nil {
			h.assignments[i].closeSidecar()
			h.assignments[i] = nil
		}
	}

	return nil
}

func (h *hybridStream) Next(ctx context.Context, dst *exec.LakeBatch) (_ bool, err error) {
	defer func() {
		if err != nil {
			_ = h.Close()
		}
	}()
	defer panicerr.Recover(&err)
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		// 1. Drain active RawParquetSplit (Tier 2).
		if h.curRaw != nil {
			ok, err := h.curRaw.Next(ctx, &h.batchBuf)
			if err != nil {
				return false, err
			}
			if ok {
				copyBlockToLakeBatch(dst, &h.batchBuf)

				return true, nil
			}
			_ = h.curRaw.Close()
			h.curRaw = nil
		}

		// 2. Drain active IndexedSplit (Tier 1) with transparent Tier 2 fallback on corruption.
		if h.curIndexed != nil {
			ok, err := h.curIndexed.Next(ctx, &h.batchBuf)
			if err != nil {
				if ctx.Err() == nil && isSidecarCorruptionErr(err) {
					resumeAt := h.curIndexed.NextFileRowOffset()
					file := h.curIndexed.file
					ref := h.curIndexed.ref
					evictSidecarCache(h.curIndexed.ixSrc)
					_ = h.curIndexed.Close()
					h.curIndexed = nil

					reason := classifyFallbackReason(err)
					h.source.recordFallback(reason)
					if reason == fallbackReasonCorrupt && h.source.OnCorruptSidecar != nil {
						h.source.OnCorruptSidecar(file, ref, err)
					}
					h.curRaw = newRawParquetSplit(h.source, file, h.plan, h.budget, resumeAt)

					continue
				}

				return false, err
			}
			if ok {
				copyBlockToLakeBatch(dst, &h.batchBuf)

				return true, nil
			}
			_ = h.curIndexed.Close()
			h.curIndexed = nil
		}

		// 3. Advance to next file assignment.
		if h.idx >= len(h.assignments) {
			return false, nil
		}
		a := h.assignments[h.idx]
		h.assignments[h.idx] = nil
		h.idx++

		if a.useRaw || !a.hasSidecar {
			h.curRaw = newRawParquetSplit(h.source, a.file, h.plan, h.budget, 0)
		} else {
			sp := newIndexedSplit(h.source, a.file, a.ix, a.ixSrc, h.plan, h.opts, h.budget, a.remainingVBlocks)
			sp.ref = a.ref
			// Transfer ownership of ix and ixSrc to sp.
			a.ix = nil
			a.ixSrc = nil
			h.curIndexed = sp
		}
	}
}

func copyBlockToLakeBatch(dst *exec.LakeBatch, src *BlockBatch) {
	dst.Rows = src.Rows
	dst.Times = src.Times
	dst.Columns = src.Columns
	dst.Tier = src.Tier
}

// OpenStream implements exec.LakeSource, returning any Tier 0 pre-settled
// metadata outcome plus a unified BlockStream over all remaining Tier 1/2 splits.
func (s *LakeSource) OpenStream(
	ctx context.Context,
	plan exec.LakePlan,
	opts exec.Options,
) (exec.LakeStream, *exec.LakeTier0Outcome, error) {
	budget := opts.Budget
	if budget == nil {
		budget = s.Budget
	}
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	assignments, tier0, err := s.planSplits(ctx, plan, opts, max(opts.Workers, 1))
	if err != nil {
		return nil, nil, err
	}
	if len(assignments) == 0 {
		return nil, tier0, nil
	}

	return &hybridStream{
		source:      s,
		plan:        plan,
		opts:        opts,
		budget:      budget,
		assignments: assignments,
	}, tier0, nil
}

// RunParallel implements exec.LakeParallelSource, dispatching independent file
// splits across up to workers goroutines with per-worker zero-contention scratch
// buffers and automatic mid-file Tier 2 corruption recovery.
func (s *LakeSource) RunParallel(
	ctx context.Context,
	plan exec.LakePlan,
	opts exec.Options,
	workers int,
	fn func(slot int, batch *exec.LakeBatch) error,
) (_ *exec.LakeTier0Outcome, err error) {
	budget := opts.Budget
	if budget == nil {
		budget = s.Budget
	}
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	assignments, tier0, err := s.planSplits(ctx, plan, opts, workers)
	if err != nil {
		return nil, err
	}
	if len(assignments) == 0 {
		return tier0, nil
	}

	defer func() {
		for _, a := range assignments {
			if a != nil {
				a.closeSidecar()
			}
		}
	}()

	workers = max(1, min(workers, len(assignments)))
	if workers == 1 {
		defer panicerr.Recover(&err)
		var blk BlockBatch
		var lb exec.LakeBatch
		for i, a := range assignments {
			if cerr := ctx.Err(); cerr != nil {
				return tier0, cerr
			}
			assignments[i] = nil
			if rerr := s.runOneAssignment(ctx, a, plan, opts, budget, &blk, &lb, func(b *exec.LakeBatch) error {
				return fn(0, b)
			}); rerr != nil {
				return tier0, rerr
			}
		}

		return tier0, nil
	}

	var (
		nextIdx atomic.Int64
		stop    atomic.Bool
		errMu   sync.Mutex
		first   error
		panics  panicerr.Group
		wg      sync.WaitGroup
	)

	setErr := func(e error) {
		errMu.Lock()
		if first == nil {
			first = e
		}
		errMu.Unlock()
		stop.Store(true)
	}

	wg.Add(workers)
	for slot := range workers {
		go func(slot int) {
			defer wg.Done()
			defer panics.Recover(setErr)
			var blk BlockBatch
			var lb exec.LakeBatch
			for !stop.Load() {
				if err := ctx.Err(); err != nil {
					setErr(err)

					return
				}
				i := int(nextIdx.Add(1)) - 1
				if i >= len(assignments) {
					return
				}
				a := assignments[i]
				assignments[i] = nil

				if err := s.runOneAssignment(ctx, a, plan, opts, budget, &blk, &lb, func(b *exec.LakeBatch) error {
					return fn(slot, b)
				}); err != nil {
					setErr(err)

					return
				}
			}
		}(slot)
	}
	wg.Wait()

	if perr := panics.Err(); perr != nil {
		return nil, perr
	}

	return tier0, first
}

func (s *LakeSource) runOneAssignment(
	ctx context.Context,
	a *splitAssignment,
	plan exec.LakePlan,
	opts exec.Options,
	budget *mem.Budget,
	blk *BlockBatch,
	lb *exec.LakeBatch,
	emit func(*exec.LakeBatch) error,
) error {
	defer a.closeSidecar()
	var resumeRawAt uint64
	needRaw := a.useRaw || !a.hasSidecar

	if !needRaw {
		sp := newIndexedSplit(s, a.file, a.ix, a.ixSrc, plan, opts, budget, a.remainingVBlocks)
		sp.ref = a.ref
		a.ix = nil
		a.ixSrc = nil
		defer func() { _ = sp.Close() }()

		for {
			ok, err := sp.Next(ctx, blk)
			if err != nil {
				if ctx.Err() == nil && isSidecarCorruptionErr(err) {
					resumeRawAt = sp.NextFileRowOffset()
					evictSidecarCache(sp.ixSrc)
					_ = sp.Close()

					reason := classifyFallbackReason(err)
					s.recordFallback(reason)
					if reason == fallbackReasonCorrupt && s.OnCorruptSidecar != nil {
						s.OnCorruptSidecar(a.file, a.ref, err)
					}
					needRaw = true

					break
				}
				_ = sp.Close()

				return err
			}
			if !ok {
				_ = sp.Close()

				return nil
			}
			copyBlockToLakeBatch(lb, blk)
			if err := emit(lb); err != nil {
				_ = sp.Close()

				return err
			}
		}
	}

	if needRaw {
		raw := newRawParquetSplit(s, a.file, plan, budget, resumeRawAt)
		defer func() { _ = raw.Close() }()
		for {
			ok, err := raw.Next(ctx, blk)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			copyBlockToLakeBatch(lb, blk)
			if err := emit(lb); err != nil {
				return err
			}
		}
	}

	return nil
}
