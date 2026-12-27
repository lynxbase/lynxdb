package lakeexec

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/bits"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const hourNanos = int64(time.Hour)

// tier0FileResult captures the per-file Tier 0 counts accumulated before
// committing into the query-wide LakeTier0Outcome so any mid-file sidecar
// corruption cleanly aborts without double-counting.
type tier0FileResult struct {
	handled            bool
	allSettled         bool
	remainingVBlocks   []int
	totalCount         uint64
	stringCounts       map[string]uint64
	nullCount          uint64
	timeCounts         map[int64]uint64
	blocks             int64
	countedByIndex     int64
	countedByTime      int64
	countedByDirectory int64
	rowsMatched        int64
}

func (r *tier0FileResult) mergeInto(dst *exec.LakeTier0Outcome) {
	if !r.handled {
		return
	}
	dst.Handled = true
	dst.TotalCount += r.totalCount
	dst.NullCount += r.nullCount
	dst.Blocks += r.blocks
	dst.CountedByIndex += r.countedByIndex
	dst.CountedByTime += r.countedByTime
	dst.CountedByDirectory += r.countedByDirectory
	dst.RowsMatched += r.rowsMatched

	if len(r.stringCounts) > 0 {
		if dst.StringCounts == nil {
			dst.StringCounts = make(map[string]uint64, len(r.stringCounts))
		}
		for k, v := range r.stringCounts {
			dst.StringCounts[k] += v
		}
	}
	if len(r.timeCounts) > 0 {
		if dst.TimeCounts == nil {
			dst.TimeCounts = make(map[int64]uint64, len(r.timeCounts))
		}
		for k, v := range r.timeCounts {
			dst.TimeCounts[k] += v
		}
	}
}

// tryTier0File attempts zero-Parquet-GET metadata execution for one indexed
// file. It returns an error ONLY on sidecar corruption or cancellation so the
// caller can fall back to Tier 2 on corruption.
func tryTier0File(
	ctx context.Context,
	ix *lxidx.Index,
	file catalog.LakeFile,
	plan exec.LakePlan,
	opts exec.Options,
) (tier0FileResult, error) {
	// Safety guards:
	// 1. ScanText oracle disables all index shortcuts.
	// 2. Active Iceberg equality deletes disable Tier 0 completely (requires Stage 1 key columns).
	// 3. Only row-counting aggregations qualify for Tier 0.
	if opts.ScanText || file.HasEqualityDeletes || !plan.CountOnly {
		return tier0FileResult{}, nil
	}

	hot := ix.Hotcache()
	if hot == nil || len(hot.VBlocks) == 0 {
		return tier0FileResult{handled: true, allSettled: true}, nil
	}

	switch {
	case plan.GroupCol != "":
		return tryTier0GroupCounts(ix, file, plan)
	case plan.TimeGroupOp != 0:
		return tryTier0TimeCounts(ix, file, plan)
	case plan.SingleGroup:
		return tryTier0SingleGroup(ctx, ix, file, plan)
	default:
		return tier0FileResult{}, nil
	}
}

func fileTimeBounds(hot *lxidx.Hotcache) (minT, maxT int64, hasTime bool) {
	if hot.Flags&lxidx.FlagHasTimeCounts == 0 {
		// Check whether vblocks carry non-zero timestamps.
		any := false
		for i := range hot.VBlocks {
			if hot.VBlocks[i].MinTime != 0 || hot.VBlocks[i].MaxTime != 0 {
				any = true

				break
			}
		}
		if !any {
			return 0, 0, false
		}
	}
	minT, maxT = math.MaxInt64, math.MinInt64
	for i := range hot.VBlocks {
		vb := &hot.VBlocks[i]
		if vb.MinTime < minT {
			minT = vb.MinTime
		}
		if vb.MaxTime > maxT {
			maxT = vb.MaxTime
		}
	}

	return minT, maxT, true
}

func isTimeBounded(minT, maxT int64) bool {
	return minT != math.MinInt64 || maxT != math.MaxInt64
}

func hasPositionalDeletes(bm *roaring64.Bitmap) bool {
	return bm != nil && bm.GetCardinality() > 0
}

// countDeletesInRange returns how many deleted row positions in bm fall inside
// the half-open file row interval [start, start+count).
func countDeletesInRange(bm *roaring64.Bitmap, start uint64, count uint32) uint64 {
	if bm == nil || count == 0 || bm.GetCardinality() == 0 {
		return 0
	}
	end := start + uint64(count)
	it := bm.Iterator()
	it.AdvanceIfNeeded(start)
	var n uint64
	for it.HasNext() {
		pos := it.Next()
		if pos >= end {
			break
		}
		n++
	}

	return n
}

func hasDeletesInRange(bm *roaring64.Bitmap, start uint64, count uint32) bool {
	if bm == nil || count == 0 || bm.GetCardinality() == 0 {
		return false
	}
	it := bm.Iterator()
	it.AdvanceIfNeeded(start)
	if !it.HasNext() {
		return false
	}

	return it.Next() < start+uint64(count)
}

// resolveLxIdxColumnID maps a logical query column name to its .lxidx column ID,
// honoring Iceberg FieldID schema evolution across column renames.
func resolveLxIdxColumnID(ix *lxidx.Index, file catalog.LakeFile, colName string) (uint32, bool) {
	if fid, ok := file.FieldIDByName[colName]; ok && fid > 0 {
		hot := ix.Hotcache()
		for i := range hot.Columns {
			if hot.Columns[i].IcebergFieldID == fid {
				return uint32(i), true
			}
		}
	}

	return ix.ColumnID(colName)
}

// tryTier0GroupCounts settles `stats count() by <col>` from Hotcache.Counts
// (0 Parquet GETs) when the file has zero positional deletes and lies fully
// inside the query time window.
func tryTier0GroupCounts(ix *lxidx.Index, file catalog.LakeFile, plan exec.LakePlan) (tier0FileResult, error) {
	if !plan.TimedOnly && plan.Filter != nil {
		return tier0FileResult{}, nil
	}
	if hasPositionalDeletes(file.PositionalDeletes) {
		return tier0FileResult{}, nil
	}

	hot := ix.Hotcache()
	if isTimeBounded(plan.MinTime, plan.MaxTime) {
		fMin, fMax, hasTime := fileTimeBounds(hot)
		if !hasTime {
			return tier0FileResult{}, nil
		}
		if fMax < plan.MinTime || fMin > plan.MaxTime {
			// Entire file is outside the time window: 0 matching rows, 0 GETs.
			return tier0FileResult{handled: true, allSettled: true}, nil
		}
		if fMin < plan.MinTime || fMax > plan.MaxTime {
			// File straddles the query time window; let Tier 1 handle it.
			return tier0FileResult{}, nil
		}
	}

	// Fast path: grouping by a Hive/Iceberg partition column with zero deletes.
	if pv, ok := file.PartitionValues[plan.GroupCol]; ok {
		res := tier0FileResult{
			handled:        true,
			allSettled:     true,
			blocks:         int64(len(hot.VBlocks)),
			countedByIndex: int64(len(hot.VBlocks)),
			rowsMatched:    int64(hot.SourceRows),
		}
		if pv == nil {
			res.nullCount = hot.SourceRows
		} else {
			res.stringCounts = map[string]uint64{fmt.Sprint(pv): hot.SourceRows}
		}

		return res, nil
	}

	colID, ok := resolveLxIdxColumnID(ix, file, plan.GroupCol)
	if !ok {
		// Column does not exist in this file -> every row has null group key.
		return tier0FileResult{
			handled:        true,
			allSettled:     true,
			nullCount:      hot.SourceRows,
			blocks:         int64(len(hot.VBlocks)),
			countedByIndex: int64(len(hot.VBlocks)),
			rowsMatched:    int64(hot.SourceRows),
		}, nil
	}

	counts, ok := ix.Counts(colID)
	if !ok {
		return tier0FileResult{}, nil
	}

	sc := make(map[string]uint64, len(counts.Values))
	for i, v := range counts.Values {
		sc[string(v)] += counts.Rows[i]
	}
	var nullCnt uint64
	if hot.SourceRows > counts.Held {
		nullCnt = hot.SourceRows - counts.Held
	}

	return tier0FileResult{
		handled:        true,
		allSettled:     true,
		stringCounts:   sc,
		nullCount:      nullCnt,
		blocks:         int64(len(hot.VBlocks)),
		countedByIndex: int64(len(hot.VBlocks)),
		rowsMatched:    int64(hot.SourceRows),
	}, nil
}

// tryTier0TimeCounts settles `stats count() by bin(_time, G)` or `hour(_time)`
// per-vblock from Hotcache.TimeCounts (0 Parquet GETs), leaving only vblocks
// that straddle the time window or carry positional deletes for Tier 1.
func tryTier0TimeCounts(ix *lxidx.Index, file catalog.LakeFile, plan exec.LakePlan) (tier0FileResult, error) {
	if !plan.TimedOnly && plan.Filter != nil {
		return tier0FileResult{}, nil
	}
	hot := ix.Hotcache()
	if hot.Flags&lxidx.FlagHasTimeCounts == 0 {
		return tier0FileResult{}, nil
	}

	bounded := isTimeBounded(plan.MinTime, plan.MaxTime)
	tcBuf := make([]part.TimeCount, 0, 64)
	out := tier0FileResult{
		timeCounts: make(map[int64]uint64, 64),
	}

	for vi := range hot.VBlocks {
		vb := &hot.VBlocks[vi]
		if bounded {
			if vb.MaxTime < plan.MinTime || vb.MinTime > plan.MaxTime || ix.NoneWithin(vi, plan.MinTime, plan.MaxTime) {
				out.handled = true

				continue
			}
			if vb.MinTime < plan.MinTime || vb.MaxTime > plan.MaxTime {
				out.remainingVBlocks = append(out.remainingVBlocks, vi)

				continue
			}
		}
		if hasDeletesInRange(file.PositionalDeletes, vb.FileRowOffset, vb.Rows) {
			out.remainingVBlocks = append(out.remainingVBlocks, vi)

			continue
		}

		tcBuf, width := ix.TimeCounts(vi, plan.TimeGranule, tcBuf[:0])
		if width == 0 {
			out.remainingVBlocks = append(out.remainingVBlocks, vi)

			continue
		}

		var vbRows uint64
		for _, tc := range tcBuf {
			start := tc.Bucket * width
			var bucketKey int64
			switch plan.TimeGroupOp {
			case exec.OpHourOfDay:
				bucketKey = utcHourOfDay(start)
			case exec.OpBin:
				bucketKey = floorDivInt64(start, plan.TimeGranule) * plan.TimeGranule
			default:
				out.remainingVBlocks = append(out.remainingVBlocks, vi)
				vbRows = 0

				goto nextVB
			}
			out.timeCounts[bucketKey] += uint64(tc.Rows)
			vbRows += uint64(tc.Rows)
		}
		out.handled = true
		out.blocks++
		out.countedByTime++
		out.rowsMatched += int64(vbRows)
	nextVB:
	}

	out.allSettled = len(out.remainingVBlocks) == 0

	return out, nil
}

func floorDivInt64(a, d int64) int64 {
	q := a / d
	if r := a % d; r != 0 && (a < 0) != (d < 0) {
		q--
	}

	return q
}

func utcHourOfDay(ns int64) int64 {
	h := floorDivInt64(ns, hourNanos) % 24
	if h < 0 {
		h += 24
	}

	return h
}

// dirCountSpec describes a peeled Tier 0 single-group count query (either pure
// row count or a single word/prefix match with optional NOT and peeled
// time/const/partition conjuncts).
type dirCountSpec struct {
	plainCount bool // no word predicate; count all surviving rows
	negated    bool
	colName    string
	isPrefix   bool
	foldedWord []byte
	pat        tokenfilter.Pattern
	constPreds []*exec.Expr // additional conjuncts checked against PartitionValues / ColStats
}

func analyzeDirCountFilter(filter *exec.Expr) (dirCountSpec, bool) {
	if filter == nil {
		return dirCountSpec{plainCount: true}, true
	}
	conjs := splitAnd(filter, nil)
	var spec dirCountSpec
	hasWord := false

	for _, c := range conjs {
		if isTimeComparisonExpr(c) {
			continue
		}
		if colName, pat, negated, isPrefix, folded, ok := extractDirWordPred(c); ok {
			if hasWord {
				// Multiple word predicates -> defer to Tier 1 WORD_LISTS intersection.
				return dirCountSpec{}, false
			}
			hasWord = true
			spec.colName = colName
			spec.pat = pat
			spec.negated = negated
			spec.isPrefix = isPrefix
			spec.foldedWord = folded

			continue
		}
		spec.constPreds = append(spec.constPreds, c)
	}

	if !hasWord {
		spec.plainCount = true
	}

	return spec, true
}

func extractDirWordPred(e *exec.Expr) (colName string, pat tokenfilter.Pattern, negated bool, isPrefix bool, folded []byte, ok bool) {
	if e == nil {
		return "", tokenfilter.Pattern{}, false, false, nil, false
	}
	if e.Op == exec.OpNot && len(e.Args) == 1 {
		col, p, neg, pfx, fw, match := extractDirWordPred(e.Args[0])
		if match && !neg {
			return col, p, true, pfx, fw, true
		}

		return "", tokenfilter.Pattern{}, false, false, nil, false
	}
	if e.Op != exec.OpMatch || len(e.Args) != 1 || e.Args[0] == nil || e.Args[0].Op != exec.OpColumn {
		return "", tokenfilter.Pattern{}, false, false, nil, false
	}
	colName = e.Args[0].Path
	pat = e.Pattern
	if w, isW := pat.AppendWord(nil); isW && len(w) > 0 {
		return colName, pat, false, false, w, true
	}
	if pfx, isP := pat.AppendPrefix(nil); isP && len(pfx) > 0 {
		return colName, pat, false, true, pfx, true
	}

	return "", tokenfilter.Pattern{}, false, false, nil, false
}

// tryTier0SingleGroup settles `stats count()` and `where match(col, '<word>') |
// stats count()` (plus settled prefixes and const/partition-peeled conjuncts)
// using Region 2 WORD_DIRS (and Region 3 WORD_LISTS when positional deletes
// apply) with 0 Parquet GETs.
func tryTier0SingleGroup(
	ctx context.Context,
	ix *lxidx.Index,
	file catalog.LakeFile,
	plan exec.LakePlan,
) (tier0FileResult, error) {
	spec, ok := analyzeDirCountFilter(plan.Filter)
	if !ok {
		return tier0FileResult{}, nil
	}
	hot := ix.Hotcache()
	bounded := isTimeBounded(plan.MinTime, plan.MaxTime)

	// Evaluate file-level partition predicates up front.
	for _, cp := range spec.constPreds {
		if v := evalExprOnPartition(cp, file.PartitionValues); v == triFalse {
			return tier0FileResult{handled: true, allSettled: true}, nil
		}
	}

	var colID uint32
	var hasCol bool
	if !spec.plainCount {
		colID, hasCol = resolveLxIdxColumnID(ix, file, spec.colName)
	}

	var (
		out        tier0FileResult
		dir        part.WordIndex
		dirScratch []byte
		listBuf    []uint16
		unionBits  [1024]uint64 // covers up to MaxVBlockRows (65536) rows on stack
	)

	dirCtx := withIOKind(ctx, tierLabel0, kindWordDir)
	listCtx := withIOKind(ctx, tierLabel0, kindWordLists)

	for vi := range hot.VBlocks {
		if err := ctx.Err(); err != nil {
			return tier0FileResult{}, err
		}
		vb := &hot.VBlocks[vi]

		// 1. Time range check.
		if bounded {
			if vb.MaxTime < plan.MinTime || vb.MinTime > plan.MaxTime || ix.NoneWithin(vi, plan.MinTime, plan.MaxTime) {
				out.handled = true

				continue
			}
			if vb.MinTime < plan.MinTime || vb.MaxTime > plan.MaxTime {
				out.remainingVBlocks = append(out.remainingVBlocks, vi)

				continue
			}
		}

		// 2. Peeled constant/partition conjunct check.
		peelOutcome := triTrue
		for _, cp := range spec.constPreds {
			v := evalExprOnVBlockMeta(cp, ix, file, vi)
			if v == triFalse {
				peelOutcome = triFalse

				break
			}
			if v == triUnknown {
				peelOutcome = triUnknown
			}
		}
		if peelOutcome == triFalse {
			out.handled = true

			continue
		}
		if peelOutcome == triUnknown {
			out.remainingVBlocks = append(out.remainingVBlocks, vi)

			continue
		}

		deletedInVB := countDeletesInRange(file.PositionalDeletes, vb.FileRowOffset, vb.Rows)
		liveRows := uint64(vb.Rows) - deletedInVB

		// 3. Plain row count (no word predicate).
		if spec.plainCount {
			out.handled = true
			out.totalCount += liveRows
			out.blocks++
			out.countedByIndex++
			out.rowsMatched += int64(liveRows)

			continue
		}

		// 4. Word/prefix match on partition value or missing column.
		if pv, isPart := file.PartitionValues[spec.colName]; isPart {
			matched := pv != nil && spec.pat.Match([]byte(fmt.Sprint(pv)))
			if spec.negated {
				matched = !matched
			}
			out.handled = true
			out.blocks++
			out.countedByDirectory++
			if matched {
				out.totalCount += liveRows
				out.rowsMatched += int64(liveRows)
			}

			continue
		}
		if !hasCol {
			out.handled = true
			out.blocks++
			out.countedByDirectory++
			if spec.negated {
				out.totalCount += liveRows
				out.rowsMatched += int64(liveRows)
			}

			continue
		}

		// 5. Per-vblock ColStats fast check (all-null or constant).
		st, hasStat := ix.ColStats(vi, colID)
		if hasStat {
			if st.NullCount == vb.Rows {
				out.handled = true
				out.blocks++
				out.countedByDirectory++
				if spec.negated {
					out.totalCount += liveRows
					out.rowsMatched += int64(liveRows)
				}

				continue
			}
			if st.Flags&lxidx.StatHasConst != 0 && st.NullCount == 0 {
				matched := spec.pat.Match(st.ConstVal)
				if spec.negated {
					matched = !matched
				}
				out.handled = true
				out.blocks++
				out.countedByDirectory++
				if matched {
					out.totalCount += liveRows
					out.rowsMatched += int64(liveRows)
				}

				continue
			}
		}

		if !hasStat || st.Flags&lxidx.StatHasWordIndex == 0 {
			out.remainingVBlocks = append(out.remainingVBlocks, vi)

			continue
		}

		// 6. Probe Region 2 WORD_DIRS (0 Parquet GETs).
		hasDir, nextScratch, err := ix.WordDirInto(dirCtx, vi, colID, &dir, dirScratch)
		dirScratch = nextScratch
		if err != nil {
			// Propagate corruption/IO errors so hybrid.go falls back cleanly to Tier 2.
			return tier0FileResult{}, err
		}
		if !hasDir {
			out.remainingVBlocks = append(out.remainingVBlocks, vi)

			continue
		}

		var matchedLive uint64
		if !spec.isPrefix {
			wordIdx, found := dir.Find(spec.foldedWord)
			if !found {
				if !dir.Complete() {
					// Word may exist among unlisted words -> defer vblock to Tier 1.
					out.remainingVBlocks = append(out.remainingVBlocks, vi)

					continue
				}
				matchedLive = 0
			} else if deletedInVB == 0 {
				// Fast path: 0 Region 3 WORD_LISTS reads, 0 Parquet GETs!
				matchedLive = uint64(dir.Rows(wordIdx))
			} else {
				// Positional deletes exist: read Region 3 WORD_LISTS and subtract deleteBitmap (0 Parquet GETs).
				listBuf, err = ix.WordLists(listCtx, vi, colID, &dir, wordIdx, listBuf[:0])
				if err != nil {
					return tier0FileResult{}, err
				}
				for _, lr := range listBuf {
					if !file.PositionalDeletes.Contains(vb.FileRowOffset + uint64(lr)) {
						matchedLive++
					}
				}
			}
		} else {
			if !dir.CanSettlePrefix(spec.foldedWord) {
				out.remainingVBlocks = append(out.remainingVBlocks, vi)

				continue
			}
			lo, hi := dir.FindPrefix(spec.foldedWord)
			if lo != hi && spec.pat.PrefixHasIK() && dir.HasNonASCIIWord(lo, hi) {
				out.remainingVBlocks = append(out.remainingVBlocks, vi)

				continue
			}
			switch {
			case lo == hi:
				matchedLive = 0
			case hi-lo == 1 && deletedInVB == 0:
				matchedLive = uint64(dir.Rows(lo))
			default:
				// Union posting lists across [lo, hi) in stack bitmap to avoid
				// double-counting rows with multiple prefix-matching words.
				words := int((vb.Rows + 63) >> 6)
				clear(unionBits[:words])
				for wi := lo; wi < hi; wi++ {
					listBuf, err = ix.WordLists(listCtx, vi, colID, &dir, wi, listBuf[:0])
					if err != nil {
						return tier0FileResult{}, err
					}
					for _, lr := range listBuf {
						if deletedInVB == 0 || !file.PositionalDeletes.Contains(vb.FileRowOffset+uint64(lr)) {
							unionBits[lr>>6] |= 1 << (lr & 63)
						}
					}
				}
				for _, w := range unionBits[:words] {
					matchedLive += uint64(bits.OnesCount64(w))
				}
			}
		}

		finalCount := matchedLive
		if spec.negated {
			finalCount = liveRows - matchedLive
		}

		out.handled = true
		out.totalCount += finalCount
		out.blocks++
		out.countedByDirectory++
		out.rowsMatched += int64(finalCount)
	}

	out.allSettled = len(out.remainingVBlocks) == 0

	return out, nil
}

// triState represents a three-valued metadata evaluation (false / true / unknown).
type triState uint8

const (
	triUnknown triState = iota
	triFalse
	triTrue
)

func splitAnd(e *exec.Expr, dst []*exec.Expr) []*exec.Expr {
	if e == nil {
		return dst
	}
	if e.Op == exec.OpAnd {
		for _, a := range e.Args {
			dst = splitAnd(a, dst)
		}

		return dst
	}

	return append(dst, e)
}

func isTimeComparisonExpr(e *exec.Expr) bool {
	if e == nil || len(e.Args) != 2 {
		return false
	}
	switch e.Op {
	case exec.OpEq, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
	default:
		return false
	}
	a, b := e.Args[0], e.Args[1]
	if a != nil && b != nil {
		if a.Op == exec.OpColumn && a.Path == part.TimePath && b.Op == exec.OpLiteral {
			return true
		}
		if b.Op == exec.OpColumn && b.Path == part.TimePath && a.Op == exec.OpLiteral {
			return true
		}
	}

	return false
}

func evalExprOnPartition(e *exec.Expr, parts map[string]any) triState {
	if e == nil || len(parts) == 0 {
		return triUnknown
	}
	col, lit, op, ok := extractColLitOp(e)
	if !ok {
		return triUnknown
	}
	pv, exists := parts[col]
	if !exists {
		return triUnknown
	}
	if pv == nil {
		return triFalse
	}

	return evalScalarCmp(pv, lit, op)
}

func evalExprOnVBlockMeta(e *exec.Expr, ix *lxidx.Index, file catalog.LakeFile, vi int) triState {
	if e == nil {
		return triTrue
	}
	if v := evalExprOnPartition(e, file.PartitionValues); v != triUnknown {
		return v
	}
	col, lit, op, ok := extractColLitOp(e)
	if !ok {
		return triUnknown
	}
	// Virtual partition values and the derived event timestamp need not have
	// a physical sidecar column. An unsupported comparison is unknown, not
	// evidence that the column is missing. Time bounds are checked separately.
	if _, isPartition := file.PartitionValues[col]; isPartition || col == part.TimePath {
		return triUnknown
	}
	colID, exists := resolveLxIdxColumnID(ix, file, col)
	if !exists {
		// Column absent from file -> comparisons with literals are false.
		return triFalse
	}
	vb := ix.VBlock(vi)
	st, hasStat := ix.ColStats(vi, colID)
	if !hasStat {
		return triUnknown
	}
	if st.NullCount == vb.Rows {
		return triFalse
	}
	if st.Flags&lxidx.StatHasConst != 0 && st.NullCount == 0 {
		return evalBytesCmp(st.ConstVal, lit, op)
	}
	// Check integer/float min/max bounds for definite exclusion or inclusion.
	if st.Flags&lxidx.StatHasMinMaxInt != 0 && lit.Kind == vec.KindInt {
		return evalRangeInt(st.MinInt, st.MaxInt, st.NullCount > 0, lit.Int, op)
	}
	if st.Flags&lxidx.StatHasMinMaxFloat != 0 && st.Flags&lxidx.StatNoNaN != 0 {
		var fv float64
		switch lit.Kind {
		case vec.KindInt:
			fv = float64(lit.Int)
		case vec.KindFloat:
			fv = lit.Float
		default:
			return triUnknown
		}

		return evalRangeFloat(st.MinFloat, st.MaxFloat, st.NullCount > 0, fv, op)
	}

	return triUnknown
}

func extractColLitOp(e *exec.Expr) (col string, lit exec.Value, op exec.Op, ok bool) {
	if e == nil || len(e.Args) != 2 || e.Args[0] == nil || e.Args[1] == nil {
		return "", exec.Value{}, 0, false
	}
	switch e.Op {
	case exec.OpEq, exec.OpNe, exec.OpLt, exec.OpLe, exec.OpGt, exec.OpGe:
	default:
		return "", exec.Value{}, 0, false
	}
	a, b := e.Args[0], e.Args[1]
	if a.Op == exec.OpColumn && b.Op == exec.OpLiteral {
		return a.Path, b.Value, e.Op, true
	}
	if b.Op == exec.OpColumn && a.Op == exec.OpLiteral {
		return b.Path, a.Value, flipCmpOp(e.Op), true
	}

	return "", exec.Value{}, 0, false
}

func flipCmpOp(op exec.Op) exec.Op {
	switch op {
	case exec.OpLt:
		return exec.OpGt
	case exec.OpLe:
		return exec.OpGe
	case exec.OpGt:
		return exec.OpLt
	case exec.OpGe:
		return exec.OpLe
	default:
		return op
	}
}

func evalScalarCmp(val any, lit exec.Value, op exec.Op) triState {
	switch v := val.(type) {
	case string:
		return evalBytesCmp([]byte(v), lit, op)
	case int64:
		if lit.Kind == vec.KindInt {
			return evalIntCmp(v, lit.Int, op)
		}
	case int32:
		if lit.Kind == vec.KindInt {
			return evalIntCmp(int64(v), lit.Int, op)
		}
	case int:
		if lit.Kind == vec.KindInt {
			return evalIntCmp(int64(v), lit.Int, op)
		}
	case float64:
		if lit.Kind == vec.KindFloat {
			return evalFloatCmp(v, lit.Float, op)
		}
	case bool:
		if lit.Kind == vec.KindBool {
			eq := v == lit.Bool
			switch op {
			case exec.OpEq:
				return boolToTri(eq)
			case exec.OpNe:
				return boolToTri(!eq)
			}
		}
	}

	return triUnknown
}

func evalBytesCmp(val []byte, lit exec.Value, op exec.Op) triState {
	if lit.Kind != vec.KindString {
		return triUnknown
	}
	c := bytes.Compare(val, lit.Bytes)
	switch op {
	case exec.OpEq:
		return boolToTri(c == 0)
	case exec.OpNe:
		return boolToTri(c != 0)
	case exec.OpLt:
		return boolToTri(c < 0)
	case exec.OpLe:
		return boolToTri(c <= 0)
	case exec.OpGt:
		return boolToTri(c > 0)
	case exec.OpGe:
		return boolToTri(c >= 0)
	default:
		return triUnknown
	}
}

func evalIntCmp(a, b int64, op exec.Op) triState {
	switch op {
	case exec.OpEq:
		return boolToTri(a == b)
	case exec.OpNe:
		return boolToTri(a != b)
	case exec.OpLt:
		return boolToTri(a < b)
	case exec.OpLe:
		return boolToTri(a <= b)
	case exec.OpGt:
		return boolToTri(a > b)
	case exec.OpGe:
		return boolToTri(a >= b)
	default:
		return triUnknown
	}
}

func evalFloatCmp(a, b float64, op exec.Op) triState {
	if math.IsNaN(a) || math.IsNaN(b) {
		return triFalse
	}
	switch op {
	case exec.OpEq:
		return boolToTri(a == b)
	case exec.OpNe:
		return boolToTri(a != b)
	case exec.OpLt:
		return boolToTri(a < b)
	case exec.OpLe:
		return boolToTri(a <= b)
	case exec.OpGt:
		return boolToTri(a > b)
	case exec.OpGe:
		return boolToTri(a >= b)
	default:
		return triUnknown
	}
}

func evalRangeInt(minV, maxV int64, hasNulls bool, lit int64, op exec.Op) triState {
	switch op {
	case exec.OpEq:
		if lit < minV || lit > maxV {
			return triFalse
		}
		if minV == maxV && minV == lit && !hasNulls {
			return triTrue
		}
	case exec.OpNe:
		if minV == maxV && minV == lit {
			return triFalse
		}
		if (lit < minV || lit > maxV) && !hasNulls {
			return triTrue
		}
	case exec.OpLt:
		if minV >= lit {
			return triFalse
		}
		if maxV < lit && !hasNulls {
			return triTrue
		}
	case exec.OpLe:
		if minV > lit {
			return triFalse
		}
		if maxV <= lit && !hasNulls {
			return triTrue
		}
	case exec.OpGt:
		if maxV <= lit {
			return triFalse
		}
		if minV > lit && !hasNulls {
			return triTrue
		}
	case exec.OpGe:
		if maxV < lit {
			return triFalse
		}
		if minV >= lit && !hasNulls {
			return triTrue
		}
	}

	return triUnknown
}

func evalRangeFloat(minV, maxV float64, hasNulls bool, lit float64, op exec.Op) triState {
	if math.IsNaN(lit) {
		return triFalse
	}
	switch op {
	case exec.OpEq:
		if lit < minV || lit > maxV {
			return triFalse
		}
		if minV == maxV && minV == lit && !hasNulls {
			return triTrue
		}
	case exec.OpNe:
		if minV == maxV && minV == lit {
			return triFalse
		}
		if (lit < minV || lit > maxV) && !hasNulls {
			return triTrue
		}
	case exec.OpLt:
		if minV >= lit {
			return triFalse
		}
		if maxV < lit && !hasNulls {
			return triTrue
		}
	case exec.OpLe:
		if minV > lit {
			return triFalse
		}
		if maxV <= lit && !hasNulls {
			return triTrue
		}
	case exec.OpGt:
		if maxV <= lit {
			return triFalse
		}
		if minV > lit && !hasNulls {
			return triTrue
		}
	case exec.OpGe:
		if maxV < lit {
			return triFalse
		}
		if minV >= lit && !hasNulls {
			return triTrue
		}
	}

	return triUnknown
}

func boolToTri(b bool) triState {
	if b {
		return triTrue
	}

	return triFalse
}
