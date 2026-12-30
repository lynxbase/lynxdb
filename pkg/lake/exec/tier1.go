package lakeexec

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/lynxbase/parquet-go/encoding/thrift"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// IndexedSplit implements Tier 1 selective page fetch with two-stage late
// materialization and Slim Teddy SIMD verification over one .lxidx-indexed
// Parquet/Iceberg file.
type IndexedSplit struct {
	source  *LakeSource
	file    catalog.LakeFile
	ref     indexer.SidecarRef
	ix      *lxidx.Index
	ixSrc   part.PartSource
	plan    exec.LakePlan
	opts    exec.Options
	budget  *mem.Budget
	vblocks []int // explicit subset of vblocks to scan (nil = all vblocks)
	pruned  bool
	cursor  int
	lastRow uint64 // FileRowOffset of the next un-emitted vblock for Tier 2 recovery

	// Lazily opened Parquet reader (0 Parquet GETs if all vblocks prune out).
	pqSrc     part.PartSource
	pqSchema  *parquetpage.Schema
	pqReader  *parquetpage.Reader
	pqScratch *parquetpage.DecodeScratch
	timeNode  *parquetpage.Node

	// Precomputed column requirements and Stage 1 SIMD/filter matchers.
	stage1Cols   []string
	stage2Cols   []string
	stage1Set    map[string]struct{}
	needTime     bool
	teddyFilters []teddyColFilter

	// Reusable per-split scratch slices (zero steady-state allocs).
	dirScratch  []byte
	wordDir     part.WordIndex
	listBuf     []uint16
	candA       []uint16
	candB       []uint16
	rgRowsBuf   []uint32
	spansBuf    []lxidx.PageSpan
	pagesBuf    []lxidx.PageLocation
	holdersBuf  []uint32
	confirmIdx  []int
	confirmRows []uint16
	stage1ColsV []vec.Column
	stage2ColsV []vec.Column
	compactCols []vec.Column
	timesBuf    []int64
}

var _ BlockStream = (*IndexedSplit)(nil)

// teddyColFilter bundles up to 64 ASCII words or substrings on one column so
// Stage 1 runs a single Slim Teddy AVX2/AVX-512/NEON pass over contiguous text.
type teddyColFilter struct {
	colName string
	words   *tokenfilter.Words
	allMask uint64 // non-zero for AND (every word required); 0 for OR (any word)
	isAnd   bool
}

func newIndexedSplit(
	source *LakeSource,
	file catalog.LakeFile,
	ix *lxidx.Index,
	ixSrc part.PartSource,
	plan exec.LakePlan,
	opts exec.Options,
	budget *mem.Budget,
	vblocks []int,
) *IndexedSplit {
	sp := &IndexedSplit{
		source:    source,
		file:      file,
		ix:        ix,
		ixSrc:     ixSrc,
		plan:      plan,
		opts:      opts,
		budget:    budget,
		vblocks:   vblocks,
		stage1Set: make(map[string]struct{}, len(plan.FilterCols)+4),
	}
	sp.initColumnPlan()

	return sp
}

func (sp *IndexedSplit) initColumnPlan() {
	// Stage 1 columns: filter columns + _time (when time-filtered) + equality delete key cols.
	addStage1 := func(name string) {
		if name == "" {
			return
		}
		if name == part.TimePath {
			sp.needTime = true
		}
		if _, dup := sp.stage1Set[name]; dup {
			return
		}
		sp.stage1Set[name] = struct{}{}
		sp.stage1Cols = append(sp.stage1Cols, name)
	}

	if sp.plan.AllCols {
		// OpMatchAny needs all string/indexed columns in Stage 1.
		hot := sp.ix.Hotcache()
		for i := range hot.Columns {
			addStage1(hot.Columns[i].Path)
		}
		for name := range sp.file.FieldIDByName {
			addStage1(name)
		}
	}
	for _, c := range sp.plan.FilterCols {
		addStage1(c)
	}
	if isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime) {
		sp.needTime = true
	}

	// Stage 2 columns: projected/aggregation columns NOT already in Stage 1.
	seenStage2 := make(map[string]struct{}, len(sp.plan.ProjectCols))
	for _, c := range sp.plan.ProjectCols {
		if c == part.TimePath {
			sp.needTime = true
		}
		if _, in1 := sp.stage1Set[c]; in1 {
			continue
		}
		if _, dup := seenStage2[c]; dup {
			continue
		}
		seenStage2[c] = struct{}{}
		sp.stage2Cols = append(sp.stage2Cols, c)
	}

	// Precompile Slim Teddy multi-word / substring SIMD verifiers for Stage 1.
	sp.teddyFilters = compileTeddyFilters(sp.plan.Filter)
}

// NextFileRowOffset returns the FileRowOffset of the next un-emitted virtual
// block so hybrid.go can resume cleanly in Tier 2 on mid-stream corruption.
func (sp *IndexedSplit) NextFileRowOffset() uint64 {
	return sp.lastRow
}

// Close releases Parquet reader, scratch, and sidecar handles owned by sp.
func (sp *IndexedSplit) Close() error {
	if sp.pqScratch != nil {
		sp.pqScratch.Close()
		sp.pqScratch = nil
	}
	if sp.pqReader != nil {
		_ = sp.pqReader.Close()
		sp.pqReader = nil
	}
	if sp.pqSrc != nil {
		_ = sp.pqSrc.Close()
		sp.pqSrc = nil
	}
	if sp.ix != nil {
		_ = sp.ix.Close()
		sp.ix = nil
	}
	if sp.ixSrc != nil {
		_ = sp.ixSrc.Close()
		sp.ixSrc = nil
	}

	return nil
}

// Next yields the next confirmed Tier 1 BlockBatch or (false, nil) when done.
func (sp *IndexedSplit) Next(ctx context.Context, dst *BlockBatch) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !sp.pruned {
		if err := sp.pruneStageA(ctx); err != nil {
			return false, err
		}
		sp.pruned = true
	}

	for sp.cursor < len(sp.vblocks) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		vbIdx := sp.vblocks[sp.cursor]
		vb := sp.ix.VBlock(vbIdx)
		sp.lastRow = vb.FileRowOffset
		sp.cursor++

		ok, err := sp.processVBlock(ctx, vbIdx, dst)
		if err != nil {
			return false, err
		}
		if ok {
			sp.lastRow = vb.FileRowOffset + uint64(vb.Rows)
			sp.source.recordTierBlocks(1, 1)

			return true, nil
		}
		sp.lastRow = vb.FileRowOffset + uint64(vb.Rows)
	}

	return false, nil
}

// pruneStageA performs Stage A in-RAM (Hotcache time, ColStats, Counts,
// PartitionValues) and Region 1 striped filter pruning across the file.
func (sp *IndexedSplit) pruneStageA(ctx context.Context) error {
	hot := sp.ix.Hotcache()
	nVB := len(hot.VBlocks)
	if nVB == 0 {
		sp.vblocks = nil

		return nil
	}

	// Build initial candidate set (either caller-provided subset or 0..nVB-1).
	var cands []int
	if sp.vblocks != nil {
		cands = slices.Clone(sp.vblocks)
	} else {
		cands = make([]int, nVB)
		for i := range nVB {
			cands[i] = i
		}
	}

	// ScanText differential oracle skips all filter pruning (keeps time/delete correctness).
	if sp.opts.ScanText {
		sp.vblocks = cands

		return nil
	}

	// 1. File-level partition & low-cardinality Counts pruning (0 S3 GETs).
	if sp.plan.Filter != nil && filePrunedByMeta(sp.plan.Filter, sp.ix, sp.file) {
		sp.vblocks = nil

		return nil
	}

	// 2. Per-vblock in-RAM pruning (Hotcache time bounds + ColStats min/max/null/const).
	bounded := isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime)
	w := 0
	for _, vi := range cands {
		vb := &hot.VBlocks[vi]
		if bounded {
			if vb.MaxTime < sp.plan.MinTime || vb.MinTime > sp.plan.MaxTime || sp.ix.NoneWithin(vi, sp.plan.MinTime, sp.plan.MaxTime) {
				continue
			}
		}
		if sp.plan.Filter != nil && vblockPrunedByStats(sp.plan.Filter, sp.ix, sp.file, vi) {
			continue
		}
		cands[w] = vi
		w++
	}
	cands = cands[:w]
	if len(cands) == 0 || sp.plan.Filter == nil {
		sp.vblocks = cands

		return nil
	}

	// 3. Region 1 striped filter pruning (1 coalesced GET per filterGroup, 48-128 KiB).
	filterCtx := withIOKind(ctx, tierLabel1, kindFilter)
	surviving, err := sp.pruneExprStripes(filterCtx, sp.plan.Filter, cands)
	if err != nil {
		return err
	}
	sp.vblocks = surviving

	return nil
}

func filePrunedByMeta(e *exec.Expr, ix *lxidx.Index, file catalog.LakeFile) bool {
	if e == nil {
		return false
	}
	switch e.Op {
	case exec.OpAnd:
		for _, a := range e.Args {
			if filePrunedByMeta(a, ix, file) {
				return true
			}
		}

		return false
	case exec.OpOr:
		if len(e.Args) == 0 {
			return false
		}
		for _, a := range e.Args {
			if !filePrunedByMeta(a, ix, file) {
				return false
			}
		}

		return true
	}

	if evalExprOnPartition(e, file.PartitionValues) == triFalse {
		return true
	}

	// File-level low-cardinality Hotcache.Counts check for string equality.
	col, lit, op, ok := extractColLitOp(e)
	if ok && op == exec.OpEq && lit.Kind == vec.KindString {
		if colID, exists := resolveLxIdxColumnID(ix, file, col); exists {
			if counts, hasCounts := ix.Counts(colID); hasCounts {
				found := false
				for _, v := range counts.Values {
					if bytes.Equal(v, lit.Bytes) {
						found = true

						break
					}
				}
				if !found {
					return true
				}
			}
		}
	}

	return false
}

func vblockPrunedByStats(e *exec.Expr, ix *lxidx.Index, file catalog.LakeFile, vi int) bool {
	if e == nil {
		return false
	}
	switch e.Op {
	case exec.OpAnd:
		for _, a := range e.Args {
			if vblockPrunedByStats(a, ix, file, vi) {
				return true
			}
		}

		return false
	case exec.OpOr:
		if len(e.Args) == 0 {
			return false
		}
		for _, a := range e.Args {
			if !vblockPrunedByStats(a, ix, file, vi) {
				return false
			}
		}

		return true
	case exec.OpMatch:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == exec.OpColumn {
			col := e.Args[0].Path
			if pv, isPart := file.PartitionValues[col]; isPart {
				if pv == nil {
					return true
				}

				return !e.Pattern.Match([]byte(fmt.Sprint(pv)))
			}
			colID, exists := resolveLxIdxColumnID(ix, file, col)
			if !exists {
				return true
			}
			st, hasStat := ix.ColStats(vi, colID)
			if !hasStat {
				return false
			}
			vb := ix.VBlock(vi)
			if st.NullCount == vb.Rows {
				return true
			}
			if st.Flags&lxidx.StatHasConst != 0 && st.NullCount == 0 {
				return !e.Pattern.Match(st.ConstVal)
			}
		}

		return false
	default:
		return evalExprOnVBlockMeta(e, ix, file, vi) == triFalse
	}
}

func (sp *IndexedSplit) pruneExprStripes(ctx context.Context, e *exec.Expr, cands []int) ([]int, error) {
	if e == nil || len(cands) == 0 {
		return cands, nil
	}
	minT, maxT := sp.plan.MinTime, sp.plan.MaxTime
	if !isTimeBounded(minT, maxT) {
		minT, maxT = 1, 0 // disables time pruning inside ix.PruneBlocks*
	}

	switch e.Op {
	case exec.OpAnd:
		cur := cands
		for _, a := range e.Args {
			var err error
			cur, err = sp.pruneExprStripes(ctx, a, cur)
			if err != nil || len(cur) == 0 {
				return cur, err
			}
		}

		return cur, nil

	case exec.OpOr:
		var union []int
		for _, a := range e.Args {
			branch, err := sp.pruneExprStripes(ctx, a, cands)
			if err != nil {
				return nil, err
			}
			union = unionSortedInts(union, branch)
			if len(union) == len(cands) {
				return cands, nil
			}
		}

		return union, nil

	case exec.OpMatch:
		if len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != exec.OpColumn {
			return cands, nil
		}
		col := e.Args[0].Path
		if _, isPart := sp.file.PartitionValues[col]; isPart {
			return cands, nil
		}
		colID, exists := resolveLxIdxColumnID(sp.ix, sp.file, col)
		if !exists {
			return nil, nil
		}
		probe := filterProbeForPattern(e.Pattern)
		if probe.Empty() {
			// Check regex alternation branches (e.g. foo|bar) if top-level probe is empty.
			branches := e.Pattern.Branches()
			if len(branches) == 0 {
				return cands, nil
			}
			var union []int
			for _, b := range branches {
				bp := part.FilterProbe{
					Ngrams: b.Ngrams,
					Chars:  b.Chars,
				}
				if bp.Empty() {
					return cands, nil
				}
				matched, err := sp.ix.PruneBlocksInColumn(ctx, colID, vec.KindString, bp, minT, maxT, nil)
				if err != nil {
					return nil, err
				}
				union = unionSortedInts(union, intersectSortedInts(cands, matched))
			}

			return union, nil
		}
		matched, err := sp.ix.PruneBlocksInColumn(ctx, colID, vec.KindString, probe, minT, maxT, nil)
		if err != nil {
			return nil, err
		}

		return intersectSortedInts(cands, matched), nil

	case exec.OpMatchAny:
		probe := filterProbeForPattern(e.Pattern)
		if probe.Empty() {
			if n, isNum := e.Pattern.Number(); isNum {
				matched, err := sp.ix.PruneBlocksNumber(ctx, n, minT, maxT, nil)
				if err != nil {
					return nil, err
				}

				return intersectSortedInts(cands, matched), nil
			}

			return cands, nil
		}
		matched, err := sp.ix.PruneBlocks(ctx, probe, minT, maxT, nil)
		if err != nil {
			return nil, err
		}
		if n, isNum := e.Pattern.Number(); isNum {
			numMatched, err := sp.ix.PruneBlocksNumber(ctx, n, minT, maxT, nil)
			if err != nil {
				return nil, err
			}
			matched = unionSortedInts(matched, numMatched)
		}

		return intersectSortedInts(cands, matched), nil

	case exec.OpEq:
		col, lit, op, ok := extractColLitOp(e)
		if !ok || op != exec.OpEq {
			return cands, nil
		}
		if _, isPart := sp.file.PartitionValues[col]; isPart {
			return cands, nil
		}
		colID, exists := resolveLxIdxColumnID(sp.ix, sp.file, col)
		if !exists {
			return nil, nil
		}
		switch lit.Kind {
		case vec.KindString:
			if len(lit.Bytes) == 0 {
				return cands, nil
			}
			probe := filterProbeForExactString(lit.Bytes)
			if probe.Empty() {
				return cands, nil
			}
			matched, err := sp.ix.PruneBlocksInColumn(ctx, colID, vec.KindString, probe, minT, maxT, nil)
			if err != nil {
				return nil, err
			}

			return intersectSortedInts(cands, matched), nil
		case vec.KindInt:
			matched, err := sp.ix.PruneBlocksNumber(ctx, lit.Int, minT, maxT, nil)
			if err != nil {
				return nil, err
			}

			return intersectSortedInts(cands, matched), nil
		}
	}

	return cands, nil
}

func filterProbeForPattern(p tokenfilter.Pattern) part.FilterProbe {
	return part.FilterProbe{
		Hashes:   p.Tokens(nil),
		Prefixes: p.PrefixHashes(nil),
		Ngrams:   p.NgramHashes(nil),
		Chars:    p.CharHashes(nil),
	}
}

func filterProbeForExactString(b []byte) part.FilterProbe {
	hashes := tokenfilter.AppendHashesLongestFirst(nil, b)
	sub := tokenfilter.Substring(string(b)).IgnoreCase()

	return part.FilterProbe{
		Hashes: hashes,
		Ngrams: sub.NgramHashes(nil),
		Chars:  sub.CharHashes(nil),
	}
}

// processVBlock runs Stage B (WORD_DIRS / WORD_LISTS row-ID narrowing + Iceberg
// positional delete subtraction) and Stage C (two-stage late materialization +
// Slim Teddy SIMD verification) for virtual block vbIdx.
func (sp *IndexedSplit) processVBlock(ctx context.Context, vbIdx int, dst *BlockBatch) (bool, error) {
	vb := sp.ix.VBlock(vbIdx)

	// Stage B: Exact row-ID narrowing via WORD_DIRS + WORD_LISTS.
	hasCandidates := false
	sp.candA = sp.candA[:0]

	if !sp.opts.ScanText && sp.plan.Filter != nil {
		dirCtx := withIOKind(ctx, tierLabel1, kindWordDir)
		listCtx := withIOKind(ctx, tierLabel1, kindWordLists)
		narrowed, rows, err := sp.narrowRowsStageB(dirCtx, listCtx, vbIdx, sp.plan.Filter)
		if err != nil {
			return false, err
		}
		if narrowed {
			hasCandidates = true
			sp.candA = append(sp.candA[:0], rows...)
			if len(sp.candA) == 0 {
				return false, nil
			}
		}
	}

	// Subtract Iceberg positional / Puffin deletion-vector-v1 bitmap BEFORE PageDir lookup.
	if hasDeletesInRange(sp.file.PositionalDeletes, vb.FileRowOffset, vb.Rows) {
		bm := sp.file.PositionalDeletes
		if hasCandidates {
			w := 0
			if len(sp.candA) <= 16 {
				for _, lr := range sp.candA {
					if !bm.Contains(vb.FileRowOffset + uint64(lr)) {
						sp.candA[w] = lr
						w++
					}
				}
			} else {
				c := bm.Cursor()
				c.Seek(vb.FileRowOffset + uint64(sp.candA[0]))
				pos, ok := c.Next()
				for _, lr := range sp.candA {
					target := vb.FileRowOffset + uint64(lr)
					if ok && pos < target {
						c.Seek(target)
						pos, ok = c.Next()
					}
					if ok && pos == target {
						pos, ok = c.Next()

						continue
					}
					sp.candA[w] = lr
					w++
				}
			}
			sp.candA = sp.candA[:w]
		} else {
			hasCandidates = true
			sp.candA = sp.candA[:0]
			if cap(sp.candA) < int(vb.Rows) {
				sp.candA = make([]uint16, 0, vb.Rows)
			}
			base := vb.FileRowOffset
			end := base + uint64(vb.Rows)
			c := bm.Cursor()
			c.Seek(base)
			next, ok := c.Next()
			var r uint32
			for ok && next < end {
				delLocal := uint32(next - base)
				for ; r < delLocal; r++ {
					sp.candA = append(sp.candA, uint16(r))
				}
				r = delLocal + 1
				next, ok = c.Next()
			}
			for ; r < vb.Rows; r++ {
				sp.candA = append(sp.candA, uint16(r))
			}
		}
		if len(sp.candA) == 0 {
			return false, nil
		}
	}

	// Build local row IDs (sorted uint16) and RowGroup-relative row IDs (sorted uint32).
	if !hasCandidates {
		sp.candA = sp.candA[:0]
		for r := range vb.Rows {
			sp.candA = append(sp.candA, uint16(r))
		}
	}
	localRows := sp.candA
	if len(localRows) == 0 {
		return false, nil
	}
	if cap(sp.rgRowsBuf) < len(localRows) {
		sp.rgRowsBuf = make([]uint32, len(localRows))
	} else {
		sp.rgRowsBuf = sp.rgRowsBuf[:len(localRows)]
	}
	for i, lr := range localRows {
		sp.rgRowsBuf[i] = vb.RGRowOffset + uint32(lr)
	}

	// Lazily open Parquet footer + schema (exact 1 GET using Hotcache.ParquetFooterOff/Len).
	if err := sp.ensureParquetReader(ctx); err != nil {
		return false, err
	}
	pqCtx := withIOKind(ctx, tierLabel1, kindParquetPage)

	// Stage C Pass 1 (Filter Pass): fetch ONLY filter columns + time (if bounded) + eq-delete cols.
	stage1Decoded := make(map[string]*vec.Column, len(sp.stage1Cols)+2)
	var stage1TimeCol *vec.Column

	// Resolve Stage 1 logical columns to Parquet nodes, skipping partition/const columns.
	type decodeReq struct {
		name      string
		node      *parquetpage.Node
		isTime    bool
		wantNanos bool
	}
	var reqs1 []decodeReq
	var leafCols1 []uint32

	needTimeStage1 := sp.needTime && isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime)
	if needTimeStage1 && sp.timeNode != nil {
		reqs1 = append(reqs1, decodeReq{name: part.TimePath, node: sp.timeNode, isTime: true, wantNanos: true})
		leafCols1 = append(leafCols1, sp.timeNode.LeafCols()...)
	}

	for _, name := range sp.stage1Cols {
		if name == part.TimePath {
			if !needTimeStage1 && sp.timeNode != nil {
				needTimeStage1 = true
				reqs1 = append(reqs1, decodeReq{name: part.TimePath, node: sp.timeNode, isTime: true, wantNanos: true})
				leafCols1 = append(leafCols1, sp.timeNode.LeafCols()...)
			}

			continue
		}
		if pv, isPart := sp.file.PartitionValues[name]; isPart {
			stage1Decoded[name] = makePartitionColumn(pv, len(localRows))

			continue
		}
		if col, ok := sp.tryConstColumn(vbIdx, name, len(localRows)); ok {
			stage1Decoded[name] = col

			continue
		}
		node := sp.resolveParquetNode(name)
		if node == nil {
			continue
		}
		reqs1 = append(reqs1, decodeReq{name: name, node: node})
		leafCols1 = append(leafCols1, node.LeafCols()...)
	}

	// Force Iceberg equality-delete key columns into Stage 1 fetch.
	var eqLeafReqs []struct {
		fieldID int32
		leaf    *parquetpage.Leaf
	}
	if sp.file.HasEqualityDeletes {
		for _, fid := range sp.file.EqualityDeleteCols {
			if lf, ok := sp.pqSchema.LeafByFieldID(fid); ok {
				eqLeafReqs = append(eqLeafReqs, struct {
					fieldID int32
					leaf    *parquetpage.Leaf
				}{fieldID: fid, leaf: lf})
				leafCols1 = append(leafCols1, lf.ColIdx)
			}
		}
	}

	eqColsByFID := make(map[int32]*vec.Column, len(eqLeafReqs))

	if len(reqs1) > 0 || len(eqLeafReqs) > 0 {
		var err error
		sp.spansBuf, sp.pagesBuf, err = sp.ix.ResolvePagesInto(vbIdx, localRows, leafCols1, sp.spansBuf[:0], sp.pagesBuf[:0])
		if err != nil {
			return false, err
		}
		if len(sp.spansBuf) > 0 {
			totalOut := len(reqs1) + len(eqLeafReqs)
			if cap(sp.stage1ColsV) < totalOut {
				sp.stage1ColsV = make([]vec.Column, totalOut)
			} else {
				sp.stage1ColsV = sp.stage1ColsV[:totalOut]
			}
			outPtrs := make([]*vec.Column, totalOut)
			for i, r := range reqs1 {
				sp.stage1ColsV[i].Kind = 0
				if r.wantNanos {
					sp.stage1ColsV[i].Kind = vec.KindInt
				}
				outPtrs[i] = &sp.stage1ColsV[i]
			}
			for i := range eqLeafReqs {
				idx := len(reqs1) + i
				sp.stage1ColsV[idx].Kind = 0
				outPtrs[idx] = &sp.stage1ColsV[idx]
			}

			st, err := sp.pqReader.DecodeColumnsWithScratch(pqCtx, sp.pqScratch, sp.spansBuf, sp.rgRowsBuf, outPtrs)
			if err != nil {
				return false, err
			}
			if sp.source.Telemetry != nil {
				sp.source.Telemetry.Stage1PagesDecoded.Add(int64(st.DataPagesDecoded))
			}

			for i, r := range reqs1 {
				if r.isTime {
					stage1TimeCol = outPtrs[i]
				} else {
					stage1Decoded[r.name] = outPtrs[i]
				}
			}
			for i, er := range eqLeafReqs {
				eqColsByFID[er.fieldID] = outPtrs[len(reqs1)+i]
			}
		}
	}

	// Stage 1 verification: Slim Teddy SIMD + equality deletes + time/predicate filter.
	sp.confirmIdx = sp.confirmIdx[:0]
	sp.confirmRows = sp.confirmRows[:0]

	var keepMask []bool
	if len(sp.teddyFilters) > 0 || sp.plan.Filter != nil || sp.file.HasEqualityDeletes || isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime) {
		keepMask = make([]bool, len(localRows))
		for i := range keepMask {
			keepMask[i] = true
		}

		// 1. Iceberg equality delete verification.
		if sp.file.HasEqualityDeletes && len(sp.file.EqualityDeleteSets) > 0 {
			applyEqualityDeletesMask(keepMask, eqColsByFID, sp.file.EqualityDeleteSets)
		}

		// 2. Time range verification.
		if isTimeBounded(sp.plan.MinTime, sp.plan.MaxTime) && stage1TimeCol != nil {
			for i := range len(localRows) {
				if !keepMask[i] {
					continue
				}
				t := extractTimeNanos(stage1TimeCol, i, sp.timeNode)
				if t < sp.plan.MinTime || t > sp.plan.MaxTime {
					keepMask[i] = false
				}
			}
		}

		// 3. Slim Teddy AVX2/AVX-512/NEON batch scan over contiguous Stage 1 string columns.
		for i := range sp.teddyFilters {
			tf := &sp.teddyFilters[i]
			col := stage1Decoded[tf.colName]
			if col == nil || col.Kind != vec.KindString {
				for r := range keepMask {
					keepMask[r] = false
				}

				break
			}
			if tf.isAnd {
				for r := range len(localRows) {
					if !keepMask[r] {
						continue
					}
					if !col.IsValid(r) || tf.words.Holds(col.Bytes(r), tf.allMask, 0) != tf.allMask {
						keepMask[r] = false
					}
				}
			} else {
				// Contiguous Slim Teddy SIMD pass over col.Offsets + col.Data!
				sp.holdersBuf = tf.words.AppendHolders(sp.holdersBuf[:0], col.Offsets, col.Data)
				var matched []bool
				if len(sp.holdersBuf) > 0 {
					matched = make([]bool, len(localRows))
					for _, idx := range sp.holdersBuf {
						if int(idx) < len(matched) && col.IsValid(int(idx)) {
							matched[idx] = true
						}
					}
				}
				for r := range keepMask {
					if keepMask[r] && (matched == nil || !matched[r]) {
						keepMask[r] = false
					}
				}
			}
		}

		// 4. Residual predicate verification (exact phrases, regex, comparisons, boolean trees).
		if sp.plan.Filter != nil {
			for r := range len(localRows) {
				if !keepMask[r] {
					continue
				}
				if !evalFilterRow(sp.plan.Filter, r, stage1Decoded, stage1TimeCol, sp.timeNode) {
					keepMask[r] = false
				}
			}
		}

		for r, ok := range keepMask {
			if ok {
				sp.confirmIdx = append(sp.confirmIdx, r)
				sp.confirmRows = append(sp.confirmRows, localRows[r])
			}
		}
	} else {
		for r, lr := range localRows {
			sp.confirmIdx = append(sp.confirmIdx, r)
			sp.confirmRows = append(sp.confirmRows, lr)
		}
	}

	confirmedN := len(sp.confirmRows)
	if confirmedN == 0 {
		return false, nil
	}

	// Stage C Pass 2 (Projection Pass — Late Materialization):
	// Decode ONLY remaining projected columns for ONLY confirmedRows!
	outCols := make(map[string]*vec.Column, len(stage1Decoded)+len(sp.stage2Cols)+1)

	var reqs2 []decodeReq
	var leafCols2 []uint32

	needTimeStage2 := sp.needTime && stage1TimeCol == nil && sp.timeNode != nil
	if needTimeStage2 {
		reqs2 = append(reqs2, decodeReq{name: part.TimePath, node: sp.timeNode, isTime: true, wantNanos: true})
		leafCols2 = append(leafCols2, sp.timeNode.LeafCols()...)
	}

	for _, name := range sp.stage2Cols {
		if name == part.TimePath {
			continue
		}
		if pv, isPart := sp.file.PartitionValues[name]; isPart {
			outCols[name] = makePartitionColumn(pv, confirmedN)

			continue
		}
		if col, ok := sp.tryConstColumn(vbIdx, name, confirmedN); ok {
			outCols[name] = col

			continue
		}
		node := sp.resolveParquetNode(name)
		if node == nil {
			continue
		}
		reqs2 = append(reqs2, decodeReq{name: name, node: node})
		leafCols2 = append(leafCols2, node.LeafCols()...)
	}

	var stage2TimeCol *vec.Column
	if len(reqs2) > 0 {
		if cap(sp.rgRowsBuf) < confirmedN {
			sp.rgRowsBuf = make([]uint32, confirmedN)
		} else {
			sp.rgRowsBuf = sp.rgRowsBuf[:confirmedN]
		}
		for i, lr := range sp.confirmRows {
			sp.rgRowsBuf[i] = vb.RGRowOffset + uint32(lr)
		}

		var err error
		sp.spansBuf, sp.pagesBuf, err = sp.ix.ResolvePagesInto(vbIdx, sp.confirmRows, leafCols2, sp.spansBuf[:0], sp.pagesBuf[:0])
		if err != nil {
			return false, err
		}
		if len(sp.spansBuf) > 0 {
			if cap(sp.stage2ColsV) < len(reqs2) {
				sp.stage2ColsV = make([]vec.Column, len(reqs2))
			} else {
				sp.stage2ColsV = sp.stage2ColsV[:len(reqs2)]
			}
			outPtrs := make([]*vec.Column, len(reqs2))
			for i, r := range reqs2 {
				sp.stage2ColsV[i].Kind = 0
				if r.wantNanos {
					sp.stage2ColsV[i].Kind = vec.KindInt
				}
				outPtrs[i] = &sp.stage2ColsV[i]
			}
			st, err := sp.pqReader.DecodeColumnsWithScratch(pqCtx, sp.pqScratch, sp.spansBuf, sp.rgRowsBuf, outPtrs)
			if err != nil {
				return false, err
			}
			if sp.source.Telemetry != nil {
				sp.source.Telemetry.Stage2PagesDecoded.Add(int64(st.DataPagesDecoded))
			}
			for i, r := range reqs2 {
				if r.isTime {
					stage2TimeCol = outPtrs[i]
				} else {
					outCols[r.name] = outPtrs[i]
				}
			}
		}
	}

	// Compact Stage 1 columns down to confirmedIndices if subset < len(localRows).
	allKept := confirmedN == len(localRows)
	compactSlot := 0
	if !allKept && cap(sp.compactCols) < len(stage1Decoded) {
		sp.compactCols = make([]vec.Column, len(stage1Decoded))
	} else if !allKept {
		sp.compactCols = sp.compactCols[:len(stage1Decoded)]
	}
	for name, col := range stage1Decoded {
		if allKept {
			outCols[name] = col
		} else {
			compactColumnInto(&sp.compactCols[compactSlot], col, sp.confirmIdx)
			outCols[name] = &sp.compactCols[compactSlot]
			compactSlot++
		}
	}

	// Populate BlockBatch.Times (UTC nanoseconds).
	if cap(sp.timesBuf) < confirmedN {
		sp.timesBuf = make([]int64, confirmedN)
	} else {
		sp.timesBuf = sp.timesBuf[:confirmedN]
	}
	switch {
	case stage2TimeCol != nil:
		for i := range confirmedN {
			sp.timesBuf[i] = extractTimeNanos(stage2TimeCol, i, sp.timeNode)
		}
	case stage1TimeCol != nil:
		for i, r := range sp.confirmIdx {
			sp.timesBuf[i] = extractTimeNanos(stage1TimeCol, r, sp.timeNode)
		}
	default:
		clear(sp.timesBuf)
	}

	dst.Rows = confirmedN
	dst.Times = sp.timesBuf
	dst.Columns = outCols
	dst.Tier = 1

	return true, nil
}

// narrowRowsStageB narrows vblock vbIdx to exact surviving uint16 local row IDs
// using Region 2 WORD_DIRS and Region 3 WORD_LISTS.
func (sp *IndexedSplit) narrowRowsStageB(dirCtx, listCtx context.Context, vbIdx int, e *exec.Expr) (narrowed bool, rows []uint16, err error) {
	if e == nil {
		return false, nil, nil
	}
	switch e.Op {
	case exec.OpAnd:
		var cur []uint16
		hasCur := false
		for _, a := range e.Args {
			n, r, err := sp.narrowRowsStageB(dirCtx, listCtx, vbIdx, a)
			if err != nil {
				return false, nil, err
			}
			if !n {
				continue
			}
			if !hasCur {
				cur = slices.Clone(r)
				hasCur = true
			} else {
				cur = intersectSortedU16(cur, r, sp.candB[:0])
				sp.candB = cur
			}
			if len(cur) == 0 {
				return true, nil, nil
			}
		}

		return hasCur, cur, nil

	case exec.OpOr:
		if len(e.Args) == 0 {
			return false, nil, nil
		}
		var union []uint16
		for _, a := range e.Args {
			n, r, err := sp.narrowRowsStageB(dirCtx, listCtx, vbIdx, a)
			if err != nil {
				return false, nil, err
			}
			if !n {
				return false, nil, nil
			}
			union = unionSortedU16(union, r)
		}

		return true, union, nil

	case exec.OpMatch:
		if len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != exec.OpColumn {
			return false, nil, nil
		}

		return sp.narrowMatchWordIndex(dirCtx, listCtx, vbIdx, e.Args[0].Path, e.Pattern)

	case exec.OpEq:
		col, lit, op, ok := extractColLitOp(e)
		if !ok || op != exec.OpEq || lit.Kind != vec.KindString || len(lit.Bytes) == 0 {
			return false, nil, nil
		}

		return sp.narrowExactStringWordIndex(dirCtx, listCtx, vbIdx, col, lit.Bytes)
	}

	return false, nil, nil
}

func (sp *IndexedSplit) narrowMatchWordIndex(dirCtx, listCtx context.Context, vbIdx int, colName string, pat tokenfilter.Pattern) (bool, []uint16, error) {
	colID, exists := resolveLxIdxColumnID(sp.ix, sp.file, colName)
	if !exists {
		return false, nil, nil
	}
	st, hasStat := sp.ix.ColStats(vbIdx, colID)
	if !hasStat || st.Flags&lxidx.StatHasWordIndex == 0 {
		return false, nil, nil
	}

	// 1. Exact single word.
	if w, isWord := pat.AppendWord(nil); isWord && len(w) > 0 {
		hasDir, nextScratch, err := sp.ix.WordDirInto(dirCtx, vbIdx, colID, &sp.wordDir, sp.dirScratch)
		sp.dirScratch = nextScratch
		if err != nil || !hasDir {
			return false, nil, err
		}
		wi, found := sp.wordDir.Find(w)
		if !found {
			if sp.wordDir.Complete() {
				return true, nil, nil
			}

			return false, nil, nil
		}
		sp.listBuf, err = sp.ix.WordLists(listCtx, vbIdx, colID, &sp.wordDir, wi, sp.listBuf[:0])
		if err != nil {
			return false, nil, err
		}

		return true, sp.listBuf, nil
	}

	// 2. Settled prefix.
	if pfx, isPfx := pat.AppendPrefix(nil); isPfx && len(pfx) > 0 {
		hasDir, nextScratch, err := sp.ix.WordDirInto(dirCtx, vbIdx, colID, &sp.wordDir, sp.dirScratch)
		sp.dirScratch = nextScratch
		if err != nil || !hasDir {
			return false, nil, err
		}
		if !sp.wordDir.CanSettlePrefix(pfx) {
			return false, nil, nil
		}
		lo, hi := sp.wordDir.FindPrefix(pfx)
		if lo == hi {
			return true, nil, nil
		}
		if pat.PrefixHasIK() && sp.wordDir.HasNonASCIIWord(lo, hi) {
			return false, nil, nil
		}
		var union []uint16
		for wi := lo; wi < hi; wi++ {
			sp.listBuf, err = sp.ix.WordLists(listCtx, vbIdx, colID, &sp.wordDir, wi, sp.listBuf[:0])
			if err != nil {
				return false, nil, err
			}
			union = unionSortedU16(union, sp.listBuf)
		}

		return true, union, nil
	}

	// 3. Phrase or multi-token pattern: intersect posting lists of every listed token.
	tokens := pat.AppendTokenWords(nil)
	if len(tokens) == 0 {
		return false, nil, nil
	}
	hasDir, nextScratch, err := sp.ix.WordDirInto(dirCtx, vbIdx, colID, &sp.wordDir, sp.dirScratch)
	sp.dirScratch = nextScratch
	if err != nil || !hasDir {
		return false, nil, err
	}
	var cur []uint16
	hasCur := false
	for _, tok := range tokens {
		wi, found := sp.wordDir.Find(tok)
		if !found {
			if sp.wordDir.Complete() {
				return true, nil, nil
			}

			continue
		}
		sp.listBuf, err = sp.ix.WordLists(listCtx, vbIdx, colID, &sp.wordDir, wi, sp.listBuf[:0])
		if err != nil {
			return false, nil, err
		}
		if !hasCur {
			cur = slices.Clone(sp.listBuf)
			hasCur = true
		} else {
			cur = intersectSortedU16(cur, sp.listBuf, nil)
		}
		if len(cur) == 0 {
			return true, nil, nil
		}
	}

	return hasCur, cur, nil
}

func (sp *IndexedSplit) narrowExactStringWordIndex(dirCtx, listCtx context.Context, vbIdx int, colName string, lit []byte) (bool, []uint16, error) {
	colID, exists := resolveLxIdxColumnID(sp.ix, sp.file, colName)
	if !exists {
		return false, nil, nil
	}
	st, hasStat := sp.ix.ColStats(vbIdx, colID)
	if !hasStat || st.Flags&lxidx.StatHasWordIndex == 0 {
		return false, nil, nil
	}

	_, spans := tokenfilter.AppendHashesSpans(nil, nil, lit)
	if len(spans) < 2 {
		return false, nil, nil
	}

	hasDir, nextScratch, err := sp.ix.WordDirInto(dirCtx, vbIdx, colID, &sp.wordDir, sp.dirScratch)
	sp.dirScratch = nextScratch
	if err != nil || !hasDir {
		return false, nil, err
	}

	var cur []uint16
	hasCur := false
	var folded []byte
	for i := 0; i+1 < len(spans); i += 2 {
		tok := lit[spans[i]:spans[i+1]]
		folded = tokenfilter.AppendFolded(folded[:0], tok)
		if len(folded) == 0 {
			continue
		}
		wi, found := sp.wordDir.Find(folded)
		if !found {
			if sp.wordDir.Complete() {
				return true, nil, nil
			}

			continue
		}
		sp.listBuf, err = sp.ix.WordLists(listCtx, vbIdx, colID, &sp.wordDir, wi, sp.listBuf[:0])
		if err != nil {
			return false, nil, err
		}
		if !hasCur {
			cur = slices.Clone(sp.listBuf)
			hasCur = true
		} else {
			cur = intersectSortedU16(cur, sp.listBuf, nil)
		}
		if len(cur) == 0 {
			return true, nil, nil
		}
	}

	return hasCur, cur, nil
}

func (sp *IndexedSplit) ensureParquetReader(ctx context.Context) error {
	if sp.pqReader != nil {
		return nil
	}
	hot := sp.ix.Hotcache()
	pqSrc := sp.source.openParquetPartSource(sp.file, tierLabel1, kindParquetPage)
	pqCtx := withIOKind(ctx, tierLabel1, kindParquetDict)
	_, schema, err := readParquetFooterFromSource(pqCtx, pqSrc, hot.ParquetFooterOff, hot.ParquetFooterLen, sp.source.BinaryAsString)
	if err != nil {
		_ = pqSrc.Close()

		return err
	}
	sp.pqSrc = pqSrc
	sp.pqSchema = schema
	sp.timeNode = findTimeNode(schema, sp.file, sp.source.timeFields())
	sp.pqReader = parquetpage.NewReader(pqSrc, schema, parquetpage.DecodeOptions{
		CoalesceGap:    sp.source.coalesceGap(),
		MaxRangeBytes:  sp.source.maxRangeBytes(),
		BinaryAsString: sp.source.BinaryAsString,
		Budget:         sp.budget,
	})
	sp.pqScratch = parquetpage.NewDecodeScratch(sp.budget)

	return nil
}

func (sp *IndexedSplit) resolveParquetNode(colName string) *parquetpage.Node {
	if sp.pqSchema == nil {
		return nil
	}
	if fid, ok := sp.file.FieldIDByName[colName]; ok && fid > 0 {
		if n, found := sp.pqSchema.ByFieldID(fid); found {
			return n
		}
	}
	if n, found := sp.pqSchema.ByPath(colName); found {
		return n
	}

	return nil
}

func (sp *IndexedSplit) tryConstColumn(vbIdx int, colName string, rows int) (*vec.Column, bool) {
	colID, ok := resolveLxIdxColumnID(sp.ix, sp.file, colName)
	if !ok {
		return nil, false
	}
	st, ok := sp.ix.ColStats(vbIdx, colID)
	if !ok || st.Flags&lxidx.StatHasConst == 0 || st.NullCount != 0 {
		return nil, false
	}
	colDesc := sp.ix.Column(int(colID))
	if colDesc.Kind != vec.KindString {
		return nil, false
	}

	return makeConstStringColumn(st.ConstVal, rows), true
}

func readParquetFooterFromSource(
	ctx context.Context,
	src part.PartSource,
	hintFooterOff uint64,
	hintFooterLen uint32,
	binaryAsString bool,
) (*format.FileMetaData, *parquetpage.Schema, error) {
	var footerBytes []byte
	if hintFooterOff > 0 && hintFooterLen > 0 {
		view, err := src.PinRange(ctx, int64(hintFooterOff), int64(hintFooterLen))
		if err != nil {
			return nil, nil, err
		}
		if uint32(len(view.Data)) != hintFooterLen {
			view.Release()

			return nil, nil, fmt.Errorf("lakeexec: truncated parquet footer (%d != %d)", len(view.Data), hintFooterLen)
		}
		footerBytes = bytes.Clone(view.Data)
		view.Release()
	} else {
		view, off, totalSize, err := src.PinTail(ctx, part.TailHint{SpeculativeBytes: 128 << 10})
		if err != nil {
			return nil, nil, err
		}
		if totalSize < 12 || len(view.Data) < 8 || string(view.Data[len(view.Data)-4:]) != "PAR1" {
			view.Release()

			return nil, nil, errors.New("lakeexec: invalid parquet tail magic")
		}
		fLen := int64(binary.LittleEndian.Uint32(view.Data[len(view.Data)-8 : len(view.Data)-4]))
		fOff := totalSize - 8 - fLen
		if fLen <= 0 || fOff < 0 {
			view.Release()

			return nil, nil, fmt.Errorf("lakeexec: invalid parquet footer length %d", fLen)
		}
		if fOff >= off {
			rel := fOff - off
			footerBytes = bytes.Clone(view.Data[rel : rel+fLen])
			view.Release()
		} else {
			view.Release()
			v2, err := src.PinRange(ctx, fOff, fLen)
			if err != nil {
				return nil, nil, err
			}
			footerBytes = bytes.Clone(v2.Data)
			v2.Release()
		}
	}

	var proto thrift.CompactProtocol
	meta := new(format.FileMetaData)
	if err := thrift.NewDecoder(proto.NewReaderFromBytes(footerBytes)).Decode(meta); err != nil {
		return nil, nil, fmt.Errorf("lakeexec: decode parquet footer: %w", err)
	}
	schema, err := parquetpage.SchemaFromFileMetaData(meta, binaryAsString)
	if err != nil {
		return nil, nil, err
	}

	return meta, schema, nil
}

func findTimeNode(schema *parquetpage.Schema, file catalog.LakeFile, timeFields []string) *parquetpage.Node {
	if schema == nil {
		return nil
	}
	for _, tf := range timeFields {
		if fid, ok := file.FieldIDByName[tf]; ok && fid > 0 {
			if n, ok := schema.ByFieldID(fid); ok && n.Shape == parquetpage.ShapeLeaf {
				return n
			}
		}
		if n, ok := schema.ByPath(tf); ok && n.Shape == parquetpage.ShapeLeaf {
			return n
		}
	}
	// Fallback: first TIMESTAMP-annotated leaf column.
	for _, lf := range schema.Leaves() {
		if lf.MaxRepLevel == 0 {
			if _, isTime := lf.Conv.TimeUnit(); isTime {
				return lf.Node
			}
		}
	}

	return nil
}

func extractTimeNanos(col *vec.Column, row int, timeNode *parquetpage.Node) int64 {
	if col == nil || !col.IsValid(row) {
		return 0
	}
	switch col.Kind {
	case vec.KindInt:
		v := col.Int(row)
		if timeNode != nil && timeNode.Leaf != nil {
			if _, isTime := timeNode.Leaf.Conv.TimeUnit(); isTime {
				return v // parquetpage already scaled to UTC nanos when wantIntNanos=true
			}
		}
		// Plain epoch integer fallback matching pkg/lake/parquetpage/stream.go.
		if ns, ok := parquetpage.ScaledNanos(v, epochNanosScale(v)); ok {
			return ns
		}
		return 0
	case vec.KindString:
		if v, err := strconv.ParseInt(string(col.Bytes(row)), 10, 64); err == nil {
			return v
		}
	}

	return 0
}

// epochNanosScale is the scale selected for a plain integer event-time value.
func epochNanosScale(v int64) int64 {
	switch {
	case v >= 1e17 || v <= -1e17:
		return 1
	case v >= 1e14 || v <= -1e14:
		return 1e3
	case v >= 1e11 || v <= -1e11:
		return 1e6
	default:
		return 1e9
	}
}

// compileTeddyFilters extracts multi-word AND / OR ASCII word and substring
// groups from filter so Stage 1 runs Slim Teddy AVX2/AVX-512/NEON directly over
// decoded Parquet string pages.
func compileTeddyFilters(filter *exec.Expr) []teddyColFilter {
	if filter == nil {
		return nil
	}
	var out []teddyColFilter
	byColAndWords := make(map[string][]string)

	for _, c := range splitAnd(filter, nil) {
		switch c.Op {
		case exec.OpMatch:
			if len(c.Args) == 1 && c.Args[0] != nil && c.Args[0].Op == exec.OpColumn {
				if w, ok := c.Pattern.ASCIIWord(); ok {
					col := c.Args[0].Path
					if len(byColAndWords[col]) < tokenfilter.MaxWords {
						byColAndWords[col] = append(byColAndWords[col], w)
					}
				}
			}
		case exec.OpOr:
			// Group OR of ASCII words or substrings on the same column into one Slim Teddy pass!
			var colName string
			var orWords []string
			var orSubs []string
			allWord := true
			allSub := true
			for _, a := range c.Args {
				if a == nil || a.Op != exec.OpMatch || len(a.Args) != 1 || a.Args[0] == nil || a.Args[0].Op != exec.OpColumn {
					allWord, allSub = false, false

					break
				}
				if colName == "" {
					colName = a.Args[0].Path
				} else if colName != a.Args[0].Path {
					allWord, allSub = false, false

					break
				}
				if w, ok := a.Pattern.ASCIIWord(); ok {
					orWords = append(orWords, w)
				} else {
					allWord = false
				}
				if s, ok := a.Pattern.ASCIISubstring(); ok {
					orSubs = append(orSubs, s)
				} else {
					allSub = false
				}
			}
			if allWord && len(orWords) >= 2 && len(orWords) <= tokenfilter.MaxWords {
				out = append(out, teddyColFilter{
					colName: colName,
					words:   tokenfilter.NewWords(orWords),
					isAnd:   false,
				})
			} else if allSub && len(orSubs) >= 2 && len(orSubs) <= tokenfilter.MaxWords {
				out = append(out, teddyColFilter{
					colName: colName,
					words:   tokenfilter.NewSubstrings(orSubs),
					isAnd:   false,
				})
			}
		}
	}

	for col, words := range byColAndWords {
		if len(words) == 0 {
			continue
		}
		var mask uint64
		for i := range words {
			mask |= 1 << i
		}
		out = append(out, teddyColFilter{
			colName: col,
			words:   tokenfilter.NewWords(words),
			allMask: mask,
			isAnd:   len(words) > 1,
		})
	}

	return out
}

// applyEqualityDeletesMask clears keepMask[r] for any row matching an active
// Apache Iceberg equality delete tuple.
func applyEqualityDeletesMask(keepMask []bool, colsByFID map[int32]*vec.Column, sets []catalog.EqualityDeleteSet) {
	for _, set := range sets {
		if len(set.FieldIDs) == 0 || len(set.Rows) == 0 {
			continue
		}
		cols := make([]*vec.Column, len(set.FieldIDs))
		for i, fid := range set.FieldIDs {
			cols[i] = colsByFID[fid]
		}
		for r := range keepMask {
			if !keepMask[r] {
				continue
			}
			for _, delRow := range set.Rows {
				if rowMatchesEqualityTuple(cols, r, delRow) {
					keepMask[r] = false

					break
				}
			}
		}
	}
}

func rowMatchesEqualityTuple(cols []*vec.Column, row int, delRow []catalog.EqualityValue) bool {
	for i, want := range delRow {
		col := cols[i]
		if col == nil || !col.IsValid(row) {
			if !want.IsNull {
				return false
			}

			continue
		}
		if want.IsNull {
			return false
		}
		switch col.Kind {
		case vec.KindBool:
			if want.Kind != catalog.EqKindBool || col.Bools.Get(row) != want.Bool {
				return false
			}
		case vec.KindInt:
			if want.Kind != catalog.EqKindInt || col.Int(row) != want.Int {
				return false
			}
		case vec.KindFloat:
			if want.Kind != catalog.EqKindFloat || col.Float(row) != want.Float {
				return false
			}
		case vec.KindString, vec.KindVariant:
			if want.Kind != catalog.EqKindString || string(col.Bytes(row)) != want.String {
				return false
			}
		default:
			return false
		}
	}

	return true
}

// evalFilterRow performs conservative Stage 1 verification over decoded Stage 1
// columns so non-matching rows never trigger Stage 2 projected-column fetches.
// Any expression shape not handled directly returns true so pkg/colstore/exec
// evaluates it with 100% exact PPL semantics.
func evalFilterRow(e *exec.Expr, row int, cols map[string]*vec.Column, timeCol *vec.Column, timeNode *parquetpage.Node) bool {
	if e == nil {
		return true
	}
	switch e.Op {
	case exec.OpAnd:
		for _, a := range e.Args {
			if !evalFilterRow(a, row, cols, timeCol, timeNode) {
				return false
			}
		}

		return true
	case exec.OpOr:
		for _, a := range e.Args {
			if evalFilterRow(a, row, cols, timeCol, timeNode) {
				return true
			}
		}

		return false
	case exec.OpNot:
		if len(e.Args) == 1 {
			if exact, res := evalFilterRowExact(e.Args[0], row, cols, timeCol, timeNode); exact {
				return !res
			}
		}

		return true
	default:
		exact, res := evalFilterRowExact(e, row, cols, timeCol, timeNode)
		if !exact {
			return true
		}

		return res
	}
}

func evalFilterRowExact(e *exec.Expr, row int, cols map[string]*vec.Column, timeCol *vec.Column, timeNode *parquetpage.Node) (exact bool, matched bool) {
	if e == nil {
		return true, true
	}
	switch e.Op {
	case exec.OpAnd:
		for _, a := range e.Args {
			ex, res := evalFilterRowExact(a, row, cols, timeCol, timeNode)
			if !ex {
				return false, true
			}
			if !res {
				return true, false
			}
		}

		return true, true
	case exec.OpOr:
		allExact := true
		for _, a := range e.Args {
			ex, res := evalFilterRowExact(a, row, cols, timeCol, timeNode)
			if ex && res {
				return true, true
			}
			if !ex {
				allExact = false
			}
		}

		return allExact, false
	case exec.OpMatch:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == exec.OpColumn {
			col := cols[e.Args[0].Path]
			if col == nil || !col.IsValid(row) || col.Kind != vec.KindString {
				return true, false
			}

			return true, e.Pattern.Match(col.Bytes(row))
		}
	case exec.OpEq, exec.OpNe, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
		colName, lit, op, ok := extractColLitOp(e)
		if !ok {
			return false, true
		}
		if colName == part.TimePath {
			if timeCol == nil || !timeCol.IsValid(row) || lit.Kind != vec.KindInt {
				return false, true
			}
			t := extractTimeNanos(timeCol, row, timeNode)

			return true, evalIntCmp(t, lit.Int, op) == triTrue
		}
		col := cols[colName]
		if col == nil || !col.IsValid(row) {
			return true, false
		}
		switch col.Kind {
		case vec.KindString:
			if lit.Kind == vec.KindString {
				return true, evalBytesCmp(col.Bytes(row), lit, op) == triTrue
			}
		case vec.KindInt:
			if lit.Kind == vec.KindInt {
				return true, evalIntCmp(col.Int(row), lit.Int, op) == triTrue
			}
			if lit.Kind == vec.KindFloat {
				return true, evalFloatCmp(float64(col.Int(row)), lit.Float, op) == triTrue
			}
		case vec.KindFloat:
			if lit.Kind == vec.KindFloat {
				return true, evalFloatCmp(col.Float(row), lit.Float, op) == triTrue
			}
			if lit.Kind == vec.KindInt {
				return true, evalFloatCmp(col.Float(row), float64(lit.Int), op) == triTrue
			}
		case vec.KindBool:
			if lit.Kind == vec.KindBool {
				eq := col.Bools.Get(row) == lit.Bool
				if op == exec.OpEq {
					return true, eq
				}
				if op == exec.OpNe {
					return true, !eq
				}
			}
		}
	case exec.OpIn:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == exec.OpColumn {
			col := cols[e.Args[0].Path]
			if col == nil || !col.IsValid(row) || col.Kind != vec.KindString {
				return true, false
			}
			_, ok := e.Set[string(col.Bytes(row))]

			return true, ok
		}
	case exec.OpInSet:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == exec.OpColumn {
			col := cols[e.Args[0].Path]
			if col == nil || !col.IsValid(row) || col.Kind != vec.KindString {
				return true, false
			}

			return true, e.ValueSet.ContainsBytes(col.Bytes(row)) != e.Not
		}
	case exec.OpInNum:
		if len(e.Args) == 1 && e.Args[0] != nil && e.Args[0].Op == exec.OpColumn {
			col := cols[e.Args[0].Path]
			if col == nil || !col.IsValid(row) {
				return true, false
			}
			switch col.Kind {
			case vec.KindInt:
				return true, e.Nums.HasInt(col.Int(row)) != e.Not
			case vec.KindFloat:
				f := col.Float(row)
				if math.IsNaN(f) || math.IsInf(f, 0) {
					return true, false
				}

				return true, e.Nums.HasFloat(f) != e.Not
			case vec.KindString:
				// The executor can coerce numeric text (including a Hive
				// partition value) to a number. Defer rather than reject it.
				return false, true
			default:
				return true, false
			}
		}
	}

	return false, true
}

func makePartitionColumn(val any, rows int) *vec.Column {
	c := &vec.Column{Rows: rows, Layout: vec.Flat}
	if val == nil {
		c.Kind = vec.KindNull
		c.UseValid(rows)

		return c
	}
	switch v := val.(type) {
	case string:
		return makeConstStringColumn([]byte(v), rows)
	case int64:
		c.Kind = vec.KindInt
		c.Layout = vec.Const
		c.Ints = []int64{v}

		return c
	case int32:
		c.Kind = vec.KindInt
		c.Layout = vec.Const
		c.Ints = []int64{int64(v)}

		return c
	case int:
		c.Kind = vec.KindInt
		c.Layout = vec.Const
		c.Ints = []int64{int64(v)}

		return c
	case float64:
		c.Kind = vec.KindFloat
		c.Layout = vec.Const
		c.Floats = []float64{v}

		return c
	case bool:
		c.Kind = vec.KindBool
		c.Layout = vec.Const
		c.Bools = make(vec.Bitmap, 1)
		if v {
			c.Bools.Set(0)
		}

		return c
	default:
		return makeConstStringColumn([]byte(fmt.Sprint(v)), rows)
	}
}

func makeConstStringColumn(val []byte, rows int) *vec.Column {
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    rows,
		Offsets: make([]uint32, rows+1),
		Data:    make([]byte, 0, len(val)*rows),
	}
	for i := range rows {
		c.Data = append(c.Data, val...)
		c.Offsets[i+1] = uint32(len(c.Data))
	}

	return c
}

// compactColumnInto copies rows indexed by keepIdx from src into dst, reusing
// dst's backing slices.
func compactColumnInto(dst, src *vec.Column, keepIdx []int) {
	n := len(keepIdx)
	dst.Kind = src.Kind
	dst.Layout = vec.Flat
	dst.Rows = n
	dst.Valid = nil
	dst.Codes8 = dst.Codes8[:0]
	dst.Codes16 = dst.Codes16[:0]

	hasNull := false
	if src.Valid != nil {
		for _, r := range keepIdx {
			if !src.Valid.Get(r) {
				hasNull = true

				break
			}
		}
	}
	if hasNull {
		bm := dst.UseValid(n)
		for i, r := range keepIdx {
			if src.IsValid(r) {
				bm.Set(i)
			}
		}
	}

	switch src.Kind {
	case vec.KindInt:
		if cap(dst.Ints) < n {
			dst.Ints = make([]int64, n)
		} else {
			dst.Ints = dst.Ints[:n]
		}
		for i, r := range keepIdx {
			if src.IsValid(r) {
				dst.Ints[i] = src.Int(r)
			} else {
				dst.Ints[i] = 0
			}
		}
	case vec.KindFloat:
		if cap(dst.Floats) < n {
			dst.Floats = make([]float64, n)
		} else {
			dst.Floats = dst.Floats[:n]
		}
		for i, r := range keepIdx {
			if src.IsValid(r) {
				dst.Floats[i] = src.Float(r)
			} else {
				dst.Floats[i] = 0
			}
		}
	case vec.KindBool:
		words := vec.BitmapWords(n)
		if cap(dst.Bools) < words {
			dst.Bools = make(vec.Bitmap, words)
		} else {
			dst.Bools = dst.Bools[:words]
			clear(dst.Bools)
		}
		for i, r := range keepIdx {
			if src.IsValid(r) && src.Bool(r) {
				dst.Bools.Set(i)
			}
		}
	case vec.KindString, vec.KindVariant:
		if cap(dst.Offsets) < n+1 {
			dst.Offsets = make([]uint32, 1, n+1)
		} else {
			dst.Offsets = dst.Offsets[:1]
		}
		dst.Offsets[0] = 0
		dst.Data = dst.Data[:0]
		for _, r := range keepIdx {
			if src.IsValid(r) {
				dst.Data = append(dst.Data, src.Bytes(r)...)
			}
			dst.Offsets = append(dst.Offsets, uint32(len(dst.Data)))
		}
	}
}

func intersectSortedInts(a, b []int) []int {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	out := make([]int, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case a[i] > b[j]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}

	return out
}

func unionSortedInts(a, b []int) []int {
	if len(a) == 0 {
		return slices.Clone(b)
	}
	if len(b) == 0 {
		return a
	}
	out := make([]int, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case a[i] > b[j]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)

	return out
}

func intersectSortedU16(a, b, dst []uint16) []uint16 {
	out := dst[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		if va < vb {
			i++
		} else if va > vb {
			j++
		} else {
			out = append(out, va)
			i++
			j++
		}
	}

	return out
}

func unionSortedU16(a, b []uint16) []uint16 {
	if len(a) == 0 {
		return slices.Clone(b)
	}
	if len(b) == 0 {
		return a
	}
	out := make([]uint16, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		switch {
		case va < vb:
			out = append(out, va)
			i++
		case va > vb:
			out = append(out, vb)
			j++
		default:
			out = append(out, va)
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)

	return out
}
