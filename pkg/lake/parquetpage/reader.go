package parquetpage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/big"
	"slices"
	"strconv"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/deprecated"
	"github.com/lynxbase/parquet-go/encoding"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/panicerr"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

var (
	// ErrInvalidArgs reports invalid arguments to DecodeColumns or NewReader.
	ErrInvalidArgs = errors.New("parquetpage: invalid arguments")

	// ErrRowOutOfRange reports that a requested rg_row_id is not covered by the
	// supplied PageSpan pages.
	ErrRowOutOfRange = errors.New("parquetpage: requested row out of page span range")
)

// DecodeOptions configures a page-targeted Parquet Reader.
type DecodeOptions struct {
	CoalesceGap    int64
	MaxRangeBytes  int64
	BinaryAsString bool
	// PreserveDict keeps dictionary-encoded string/text leaves in zero-copy
	// vec.Dict layout (Codes8/Codes16 aliasing the cached dictionary buffer)
	// instead of expanding strings per row into vec.Flat.
	PreserveDict bool
	Budget       *mem.Budget
}

// DecodeStats reports I/O and decode counters for one DecodeColumns call.
type DecodeStats struct {
	RangesPrefetched int
	BytesFetched     int64
	DictPagesDecoded int
	DictCacheHits    int
	DataPagesDecoded int
	RowsDecoded      int
}

type dictKey struct {
	rgIdx   uint32
	leafCol uint32
	dictOff uint64
	dictLen uint32
}

type decodedDict struct {
	raw        rawPage
	ownedBytes int64
	textView   dictTextView
}

// DecodeScratch holds reusable per-worker buffers and an optional lock-free
// dictionary cache for concurrent RowGroup decodes.
type DecodeScratch struct {
	decompBuf   []byte
	repBuf      []byte
	defBuf      []byte
	idxBuf      []int32
	rawI32      []int32
	rawI64      []int64
	rawI96      []deprecated.Int96
	rawF32      []float32
	rawF64      []float64
	rawBits     []byte
	rawData     []byte
	rawOffs     []uint32
	textBuf     []byte
	varBuf      []byte
	bigInt      big.Int
	zstdDec     *zstd.Decoder
	rangeBuf    []RangeRequest
	prefetchBuf []part.ByteRange
	pageBuf     []lxidx.PageLocation
	targetsBuf  []decodeTarget
	leavesBuf   []leafPlan
	leafPtrBuf  []*leafPlan

	dictCache map[dictKey]*decodedDict
	dictAcct  mem.Account
	budget    *mem.Budget
}

// NewDecodeScratch creates a reusable per-worker DecodeScratch charging its
// retained dictionary cache to budget.
func NewDecodeScratch(budget *mem.Budget) *DecodeScratch {
	return &DecodeScratch{
		dictCache: make(map[dictKey]*decodedDict),
		dictAcct:  mem.NewAccount(budget, "parquetpage.scratch.dict"),
		budget:    budget,
	}
}

// ClearDictCache drops all cached dictionaries in s and releases their budget charge.
func (s *DecodeScratch) ClearDictCache() {
	clear(s.dictCache)
	s.dictAcct.ReleaseAll()
}

// ResetBudget rebinds s's dictionary cache accounting to budget for pooled reuse.
func (s *DecodeScratch) ResetBudget(budget *mem.Budget) {
	s.ClearDictCache()
	s.budget = budget
	s.dictAcct.Init(budget, "parquetpage.scratch.dict")
}

// Close releases codec and budgeted cache resources held by s.
func (s *DecodeScratch) Close() {
	s.ClearDictCache()
	if s.zstdDec != nil {
		s.zstdDec.Close()
		s.zstdDec = nil
	}
}

func (s *DecodeScratch) ensureZstd() (*zstd.Decoder, error) {
	if s.zstdDec == nil {
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(maxPageUncompressedBytes),
		)
		if err != nil {
			return nil, err
		}
		s.zstdDec = dec
	}

	return s.zstdDec, nil
}

// Reader performs random-access page-targeted Parquet decoding over a PartSource.
// Reader is safe for concurrent DecodeColumns and DecodeColumnsWithScratch calls.
type Reader struct {
	src    part.PartSource
	direct []byte // non-nil when src implements part.DirectPartSource
	schema *Schema
	opts   DecodeOptions

	dictMu    sync.RWMutex
	dictCache map[dictKey]*decodedDict
	dictAcct  mem.Account

	scratchPool sync.Pool
}

// NewReader creates a random-access Parquet page Reader over src using schema.
func NewReader(src part.PartSource, schema *Schema, opts DecodeOptions) *Reader {
	if opts.CoalesceGap <= 0 {
		opts.CoalesceGap = DefaultCoalesceGap
	}
	if opts.MaxRangeBytes <= 0 {
		opts.MaxRangeBytes = DefaultMaxRangeBytes
	}
	var direct []byte
	if ds, ok := src.(part.DirectPartSource); ok {
		direct = ds.DirectData()
	}
	r := &Reader{
		src:       src,
		direct:    direct,
		schema:    schema,
		opts:      opts,
		dictCache: make(map[dictKey]*decodedDict),
		dictAcct:  mem.NewAccount(opts.Budget, "parquetpage.dict"),
	}
	r.scratchPool.New = func() any {
		return &DecodeScratch{}
	}

	return r
}

// Close releases cached dictionaries and their budget charges held by r.
func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	r.dictMu.Lock()
	clear(r.dictCache)
	r.dictAcct.ReleaseAll()
	r.dictMu.Unlock()

	return nil
}

// DecodeColumns fetches only the needed dictionary + data pages for sorted
// rgRows and decodes the requested columns into outCols (one *vec.Column per
// requested logical/leaf column).
func (r *Reader) DecodeColumns(
	ctx context.Context,
	spans []lxidx.PageSpan,
	rgRows []uint32,
	outCols []*vec.Column,
) (DecodeStats, error) {
	sc := r.scratchPool.Get().(*DecodeScratch)
	stats, err := r.DecodeColumnsWithScratch(ctx, sc, spans, rgRows, outCols)
	r.scratchPool.Put(sc)

	return stats, err
}

// DecodeColumnsWithScratch decodes using caller-owned scratch buffers for
// contention-free concurrent RowGroup execution.
func (r *Reader) DecodeColumnsWithScratch(
	ctx context.Context,
	sc *DecodeScratch,
	spans []lxidx.PageSpan,
	rgRows []uint32,
	outCols []*vec.Column,
) (stats DecodeStats, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return DecodeStats{}, err
	}
	if r == nil || r.src == nil || r.schema == nil {
		return DecodeStats{}, fmt.Errorf("%w: nil reader, source, or schema", ErrInvalidArgs)
	}
	if sc == nil {
		sc = r.scratchPool.Get().(*DecodeScratch)
		defer r.scratchPool.Put(sc)
	}
	for i := 1; i < len(rgRows); i++ {
		if rgRows[i] < rgRows[i-1] {
			return DecodeStats{}, fmt.Errorf("%w: rgRows must be sorted ascending", ErrInvalidArgs)
		}
	}
	for _, col := range outCols {
		if col == nil {
			return DecodeStats{}, fmt.Errorf("%w: nil output column", ErrInvalidArgs)
		}
	}
	if len(spans) == 0 && len(outCols) == 0 {
		return DecodeStats{}, nil
	}

	budget := r.opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	callAcct := mem.NewAccount(budget, "parquetpage.decode")
	defer callAcct.ReleaseAll()

	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: %w", ErrCorruptPage, panicerr.New(p))
		}
	}()

	// Map spans to output columns (supporting both 1-to-1 leaf columns and
	// multi-leaf nested LIST/MAP logical columns).
	plan, err := r.buildDecodePlan(sc, spans, outCols)
	if err != nil {
		return DecodeStats{}, err
	}

	if len(rgRows) == 0 {
		for _, target := range plan.targets {
			resetEmptyColumn(target.outCol, target.defaultKind)
		}

		return DecodeStats{}, nil
	}

	// Select and expand FlagRowSpanPrev pages for every participating leaf span.
	sc.pageBuf = sc.pageBuf[:0]
	type leafRangeBounds struct{ start, end int }
	var stackBounds [32]leafRangeBounds
	var pBounds []leafRangeBounds
	if len(plan.leaves) <= len(stackBounds) {
		pBounds = stackBounds[:len(plan.leaves)]
	} else {
		pBounds = make([]leafRangeBounds, len(plan.leaves))
	}
	for i := range plan.leaves {
		lp := &plan.leaves[i]
		start := len(sc.pageBuf)
		sc.pageBuf = selectAndExpandPages(lp.span.Pages, rgRows, sc.pageBuf)
		end := len(sc.pageBuf)
		pBounds[i] = leafRangeBounds{start: start, end: end}
	}
	for i := range plan.leaves {
		b := pBounds[i]
		plan.leaves[i].selected = sc.pageBuf[b.start:b.end:b.end]
		if len(plan.leaves[i].selected) == 0 {
			return DecodeStats{}, fmt.Errorf("%w: no pages cover requested rows for leaf %d", ErrRowOutOfRange, plan.leaves[i].leaf.ColIdx)
		}
	}

	// Prepare output columns and nested leaf streams, reserving output memory upfront.
	for i := range plan.targets {
		t := &plan.targets[i]
		t.preferDict = r.opts.PreserveDict && !t.isNested && t.defaultKind == vec.KindString && !t.wantIntNanos &&
			len(t.leaves) == 1 && t.leaves[0].span.DictLen > 0
		if err := initOutputColumn(t, len(rgRows), &callAcct); err != nil {
			return DecodeStats{}, budget.Check(err)
		}
	}
	for i := range plan.leaves {
		lp := &plan.leaves[i]
		if lp.isNested {
			lp.stream = &nestedLeafStream{
				leaf:     lp.leaf,
				isMapKey: lp.isMapKey,
				rowSeen:  make([]bool, len(rgRows)),
				rowStart: make([]int, len(rgRows)),
				rowEnd:   make([]int, len(rgRows)),
			}
			if err := callAcct.ReserveNow(int64(len(rgRows)) * 17); err != nil {
				return DecodeStats{}, budget.Check(err)
			}
		}
	}

	// Lookup cached dictionaries and collect uncached DictPages + selected DataPages.
	var stackRaw [stackRangeCap]RangeRequest
	rawRanges := stackRaw[:0]
	for i := range plan.leaves {
		lp := &plan.leaves[i]
		if lp.span.DictLen > 0 {
			dk := dictKey{
				rgIdx:   lp.span.RowGroupIdx,
				leafCol: lp.span.LeafColIdx,
				dictOff: lp.span.DictOff,
				dictLen: lp.span.DictLen,
			}
			if d := r.lookupDict(sc, dk); d != nil {
				lp.dict = d
				stats.DictCacheHits++
			} else {
				if lp.span.DictOff > math.MaxInt64-uint64(lp.span.DictLen) {
					return DecodeStats{}, fmt.Errorf("%w: dictionary offset overflow", ErrCorruptPage)
				}
				rawRanges = append(rawRanges, RangeRequest{
					Offset: int64(lp.span.DictOff),
					Length: int64(lp.span.DictLen),
				})
			}
		}
		for _, p := range lp.selected {
			if p.TotalPageBytes == 0 || p.ByteOffset > math.MaxInt64-uint64(p.TotalPageBytes) {
				return DecodeStats{}, fmt.Errorf("%w: invalid page byte range", ErrCorruptPage)
			}
			rawRanges = append(rawRanges, RangeRequest{
				Offset: int64(p.ByteOffset),
				Length: int64(p.TotalPageBytes),
			})
		}
	}

	// Coalesce intervals respecting CoalesceGap and MaxRangeBytes.
	sc.rangeBuf = coalesceRawRanges(rawRanges, r.opts.CoalesceGap, r.opts.MaxRangeBytes, sc.rangeBuf[:0])
	coalesced := sc.rangeBuf

	// Remote PartSource: issue one coalesced PrefetchRanges call up front.
	if r.direct == nil && len(coalesced) > 0 {
		if cap(sc.prefetchBuf) < len(coalesced) {
			sc.prefetchBuf = make([]part.ByteRange, len(coalesced))
		} else {
			sc.prefetchBuf = sc.prefetchBuf[:len(coalesced)]
		}
		for i, req := range coalesced {
			sc.prefetchBuf[i] = part.ByteRange{Off: req.Offset, Len: req.Length}
			stats.BytesFetched += req.Length
		}
		stats.RangesPrefetched = len(coalesced)
		r.src.PrefetchRanges(ctx, sc.prefetchBuf)
	} else {
		for _, req := range coalesced {
			stats.BytesFetched += req.Length
		}
		stats.RangesPrefetched = len(coalesced)
	}

	// Sweep coalesced ranges in ascending file-offset order:
	// - Peak pinned memory is at most ONE coalesced range (<= MaxRangeBytes).
	// - Within any column chunk, DictPage precedes DataPages and DataPages are
	//   in ascending offset & FirstRowInRG order.
	for _, req := range coalesced {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		if err := r.processCoalescedRange(ctx, sc, req, &plan, rgRows, &stats, &callAcct, budget); err != nil {
			return stats, budget.Check(err)
		}
	}

	// Verify all requested rows were materialized for flat columns, and
	// assemble nested LIST/MAP/STRUCT columns into variant vec.Columns.
	for i := range plan.leaves {
		lp := &plan.leaves[i]
		if !lp.isNested {
			if lp.rowCursor != len(rgRows) {
				return stats, fmt.Errorf("%w: decoded %d of %d rows for leaf %d", ErrRowOutOfRange, lp.rowCursor, len(rgRows), lp.leaf.ColIdx)
			}
		} else {
			for rIdx, seen := range lp.stream.rowSeen {
				if !seen {
					return stats, fmt.Errorf("%w: missing row %d for nested leaf %d", ErrRowOutOfRange, rgRows[rIdx], lp.leaf.ColIdx)
				}
			}
		}
	}

	for i := range plan.targets {
		t := &plan.targets[i]
		if t.isNested {
			if err := assembleNestedTarget(t, len(rgRows), sc, &callAcct); err != nil {
				return stats, budget.Check(err)
			}
		}
		finalizeOutputColumn(t)
	}

	stats.RowsDecoded = len(rgRows)

	return stats, nil
}

type decodeTarget struct {
	outCol       *vec.Column
	topNode      *Node // logical node (flat leaf, list, or map)
	defaultKind  vec.Kind
	wantIntNanos bool // caller pre-set KindInt on a timestamp/date leaf
	isNested     bool
	promotedVar  bool // OutNumber column promoted to KindVariant due to >MaxInt64 value
	anyNull      bool
	preferDict   bool // skip upfront Flat Offsets allocation when PreserveDict expects Dict
	dictActive   bool // outCol is currently accumulating zero-copy vec.Dict codes
	dict         *decodedDict
	leaves       []*leafPlan
	leafByColIdx map[uint32]*nestedLeafStream
}

type leafPlan struct {
	span        lxidx.PageSpan
	leaf        *Leaf
	target      *decodeTarget
	isNested    bool
	isMapKey    bool
	selected    []lxidx.PageLocation
	dict        *decodedDict
	dictDecoded bool
	nextPageIdx int // next index in selected to decode during range sweep
	rowCursor   int // next index in rgRows for flat leaves
	// Nested leaf state across consecutive pages:
	stream       *nestedLeafStream
	hasActiveRow bool
	curRow       uint32
	prevPageEnd  uint64
}

type decodePlan struct {
	targets []decodeTarget
	leaves  []leafPlan
}

func (r *Reader) buildDecodePlan(sc *DecodeScratch, spans []lxidx.PageSpan, outCols []*vec.Column) (decodePlan, error) {
	if len(spans) == 0 {
		return decodePlan{}, fmt.Errorf("%w: empty spans for %d output columns", ErrInvalidArgs, len(outCols))
	}

	// Fast zero-allocation path: 1-to-1 non-repeated leaf columns (the hot path
	// for flat and struct-member columns).
	if len(spans) == len(outCols) {
		allFlat := true
		for i := range spans {
			lf, ok := r.schema.Leaf(spans[i].LeafColIdx)
			if !ok {
				return decodePlan{}, fmt.Errorf("%w: leaf column %d out of schema range (%d leaves)", ErrInvalidArgs, spans[i].LeafColIdx, r.schema.NumLeaves())
			}
			if lf.MaxRepLevel > 0 {
				allFlat = false

				break
			}
		}
		if allFlat {
			n := len(spans)
			if cap(sc.targetsBuf) < n {
				sc.targetsBuf = make([]decodeTarget, n)
			} else {
				sc.targetsBuf = sc.targetsBuf[:n]
				clear(sc.targetsBuf)
			}
			if cap(sc.leavesBuf) < n {
				sc.leavesBuf = make([]leafPlan, n)
			} else {
				sc.leavesBuf = sc.leavesBuf[:n]
				clear(sc.leavesBuf)
			}
			if cap(sc.leafPtrBuf) < n {
				sc.leafPtrBuf = make([]*leafPlan, n)
			} else {
				sc.leafPtrBuf = sc.leafPtrBuf[:n]
			}
			for i := range n {
				lf := r.schema.leaves[spans[i].LeafColIdx]
				t := &sc.targetsBuf[i]
				t.outCol = outCols[i]
				t.topNode = lf.Node
				t.defaultKind = lf.Kind()
				if t.outCol.Kind == vec.KindInt {
					if _, isTime := lf.Conv.TimeUnit(); isTime {
						t.wantIntNanos = true
						t.defaultKind = vec.KindInt
					}
				}
				lp := &sc.leavesBuf[i]
				lp.span = spans[i]
				lp.leaf = lf
				lp.target = t
				sc.leafPtrBuf[i] = lp
				t.leaves = sc.leafPtrBuf[i : i+1 : i+1]
			}

			return decodePlan{targets: sc.targetsBuf, leaves: sc.leavesBuf}, nil
		}
	}

	// Validate every span's LeafColIdx against schema.
	spanLeaves := make([]*Leaf, len(spans))
	for i := range spans {
		lf, ok := r.schema.Leaf(spans[i].LeafColIdx)
		if !ok {
			return decodePlan{}, fmt.Errorf("%w: leaf column %d out of schema range (%d leaves)", ErrInvalidArgs, spans[i].LeafColIdx, r.schema.NumLeaves())
		}
		spanLeaves[i] = lf
	}

	// Try logical-column grouping first (groups leaves sharing a TopLogical LIST/MAP).
	type groupRec struct {
		top        *Node
		spanIdxs   []int
		leafColSet map[uint32]bool
	}
	var groups []groupRec
	groupByTop := make(map[*Node]int, len(outCols))
	for i, lf := range spanLeaves {
		top := lf.TopLogical
		if top == nil {
			top = lf.Node
		}
		gIdx, exists := groupByTop[top]
		if !exists {
			gIdx = len(groups)
			groupByTop[top] = gIdx
			groups = append(groups, groupRec{
				top:        top,
				leafColSet: make(map[uint32]bool, len(top.Leaves)),
			})
		}
		groups[gIdx].spanIdxs = append(groups[gIdx].spanIdxs, i)
		groups[gIdx].leafColSet[lf.ColIdx] = true
	}

	useLogical := len(groups) == len(outCols)
	if useLogical {
		for _, g := range groups {
			if g.top.Shape == ShapeList || g.top.Shape == ShapeMap {
				for _, reqLeaf := range g.top.Leaves {
					if !g.leafColSet[reqLeaf.ColIdx] {
						useLogical = false

						break
					}
				}
			}
			if !useLogical {
				break
			}
		}
	}

	if useLogical {
		plan := decodePlan{
			targets: make([]decodeTarget, len(groups)),
			leaves:  make([]leafPlan, len(spans)),
		}
		for gi, g := range groups {
			t := &plan.targets[gi]
			t.outCol = outCols[gi]
			t.topNode = g.top
			t.defaultKind = g.top.Kind()
			t.isNested = g.top.Shape == ShapeList || g.top.Shape == ShapeMap
			if !t.isNested && g.top.Leaf != nil && t.outCol.Kind == vec.KindInt {
				if _, isTime := g.top.Leaf.Conv.TimeUnit(); isTime {
					t.wantIntNanos = true
					t.defaultKind = vec.KindInt
				}
			}
			mapKeys := collectMapKeyLeaves(g.top)
			for _, si := range g.spanIdxs {
				lf := spanLeaves[si]
				lp := &plan.leaves[si]
				lp.span = spans[si]
				lp.leaf = lf
				lp.target = t
				lp.isNested = t.isNested
				lp.isMapKey = mapKeys[lf.ColIdx]
				t.leaves = append(t.leaves, lp)
			}
		}

		return plan, nil
	}

	// Fallback: 1-to-1 leaf mode when len(spans) == len(outCols).
	if len(spans) != len(outCols) {
		return decodePlan{}, fmt.Errorf("%w: %d spans cannot map to %d output columns", ErrInvalidArgs, len(spans), len(outCols))
	}

	plan := decodePlan{
		targets: make([]decodeTarget, len(spans)),
		leaves:  make([]leafPlan, len(spans)),
	}
	for i := range spans {
		lf := spanLeaves[i]
		t := &plan.targets[i]
		t.outCol = outCols[i]
		if lf.MaxRepLevel > 0 {
			// Single repeated leaf decoded as a list of its values.
			if lf.TopLogical != nil && len(lf.TopLogical.Leaves) == 1 {
				t.topNode = lf.TopLogical
			} else {
				t.topNode = &Node{
					Name:     lf.Name,
					Shape:    ShapeList,
					Defined:  max(0, lf.MaxDefLevel-1),
					Elem:     lf.MaxDefLevel,
					Rep:      1,
					Children: []*Node{lf.Node},
					First:    lf,
					Leaves:   []*Leaf{lf},
				}
			}
			t.defaultKind = vec.KindVariant
			t.isNested = true
		} else {
			t.topNode = lf.Node
			t.defaultKind = lf.Kind()
			if t.outCol.Kind == vec.KindInt {
				if _, isTime := lf.Conv.TimeUnit(); isTime {
					t.wantIntNanos = true
					t.defaultKind = vec.KindInt
				}
			}
		}
		lp := &plan.leaves[i]
		lp.span = spans[i]
		lp.leaf = lf
		lp.target = t
		lp.isNested = t.isNested
		t.leaves = []*leafPlan{lp}
	}

	return plan, nil
}

func collectMapKeyLeaves(n *Node) map[uint32]bool {
	if n == nil || n.Shape == ShapeLeaf {
		return nil
	}
	var out map[uint32]bool
	var walk func(*Node)
	walk = func(cur *Node) {
		if cur.Shape == ShapeMap && len(cur.Children) >= 1 && cur.Children[0].Leaf != nil {
			if out == nil {
				out = make(map[uint32]bool)
			}
			out[cur.Children[0].Leaf.ColIdx] = true
		}
		for _, c := range cur.Children {
			walk(c)
		}
	}
	walk(n)

	return out
}

func resetEmptyColumn(c *vec.Column, kind vec.Kind) {
	if c.Layout == vec.Dict {
		// Detach aliased cached dictionary buffers before clearing.
		c.Offsets = nil
		c.Data = nil
	} else {
		c.Offsets = c.Offsets[:0]
		c.Data = c.Data[:0]
	}
	c.Kind = kind
	c.Layout = vec.Flat
	c.Rows = 0
	c.Valid = nil
	c.Ints = c.Ints[:0]
	c.Floats = c.Floats[:0]
	c.Bools = c.Bools[:0]
	c.Codes8 = c.Codes8[:0]
	c.Codes16 = c.Codes16[:0]
}

func initOutputColumn(t *decodeTarget, rows int, acct *mem.Account) error {
	c := t.outCol
	if c.Layout == vec.Dict {
		// Never reuse slices aliasing a cached decodedDict buffer.
		c.Offsets = nil
		c.Data = nil
	} else {
		c.Offsets = c.Offsets[:0]
		c.Data = c.Data[:0]
	}
	c.Kind = t.defaultKind
	c.Layout = vec.Flat
	c.Rows = rows
	c.Valid = nil
	c.Codes8 = c.Codes8[:0]
	c.Codes16 = c.Codes16[:0]
	c.Ints = c.Ints[:0]
	c.Floats = c.Floats[:0]
	c.Bools = c.Bools[:0]

	switch c.Kind {
	case vec.KindInt:
		if err := acct.ReserveNow(int64(rows) * 8); err != nil {
			return err
		}
		if cap(c.Ints) < rows {
			c.Ints = make([]int64, rows)
		} else {
			c.Ints = c.Ints[:rows]
			clear(c.Ints)
		}
	case vec.KindFloat:
		if err := acct.ReserveNow(int64(rows) * 8); err != nil {
			return err
		}
		if cap(c.Floats) < rows {
			c.Floats = make([]float64, rows)
		} else {
			c.Floats = c.Floats[:rows]
			clear(c.Floats)
		}
	case vec.KindBool:
		words := vec.BitmapWords(rows)
		if err := acct.ReserveNow(int64(words) * 8); err != nil {
			return err
		}
		if cap(c.Bools) < words {
			c.Bools = make(vec.Bitmap, words)
		} else {
			c.Bools = c.Bools[:words]
			clear(c.Bools)
		}
	case vec.KindString, vec.KindVariant:
		if t.preferDict {
			break
		}
		if err := acct.ReserveNow(int64(rows+1) * 4); err != nil {
			return err
		}
		if cap(c.Offsets) < rows+1 {
			c.Offsets = make([]uint32, 1, rows+1)
		} else {
			c.Offsets = c.Offsets[:1]
		}
		c.Offsets[0] = 0
	case vec.KindNull:
		if err := acct.ReserveNow(int64(vec.BitmapWords(rows)) * 8); err != nil {
			return err
		}
		c.UseValid(rows)
		t.anyNull = true
	}

	return nil
}

func markNullRow(t *decodeTarget, rowIdx int) {
	c := t.outCol
	if !t.anyNull {
		t.anyNull = true
		bm := c.UseValid(c.Rows)
		for i := range rowIdx {
			bm.Set(i)
		}
	}
}

func markValidRow(t *decodeTarget, rowIdx int) {
	if t.anyNull {
		t.outCol.Valid.Set(rowIdx)
	}
}

func finalizeOutputColumn(t *decodeTarget) {
	c := t.outCol
	if !t.anyNull {
		c.Valid = nil
	}
}

// promoteIntToVariant converts an in-progress KindInt column (rows [0..rowIdx))
// into KindVariant when an OpUint64 or scale-0 OpDecimal value exceeds int64.
func promoteIntToVariant(t *decodeTarget, rowIdx int, acct *mem.Account) error {
	c := t.outCol
	t.promotedVar = true
	c.Kind = vec.KindVariant
	if err := acct.ReserveNow(int64(c.Rows+1)*4 + int64(rowIdx)*10); err != nil {
		return err
	}
	if cap(c.Offsets) < c.Rows+1 {
		c.Offsets = make([]uint32, 1, c.Rows+1)
	} else {
		c.Offsets = c.Offsets[:1]
	}
	c.Offsets[0] = 0
	c.Data = c.Data[:0]
	for i := range rowIdx {
		if !t.anyNull || c.Valid.Get(i) {
			c.Data = variant.AppendInt(c.Data, c.Ints[i])
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))
	}
	c.Ints = c.Ints[:0]

	return nil
}

// selectAndExpandPages selects the minimal subset of pages covering sorted
// targetRows and expands FlagRowSpanPrev multi-page rows in both directions.
func selectAndExpandPages(pages []lxidx.PageLocation, targetRows []uint32, dst []lxidx.PageLocation) []lxidx.PageLocation {
	nPages := len(pages)
	if nPages == 0 || len(targetRows) == 0 {
		return dst
	}

	// O(log P + K) fast path for contiguous row slices [first..last] (common
	// Stage 1 and unfiltered Stage 2 batches): avoids iterating over every row.
	first := targetRows[0]
	last := targetRows[len(targetRows)-1]
	if last-first == uint32(len(targetRows)-1) {
		pStart := upperBoundPageLoc(pages, 0, first)
		pEnd := upperBoundPageLoc(pages, pStart, last)
		// Expand FlagRowSpanPrev boundaries if needed.
		lo, _ := expandRowSpanLoc(pages, pStart, first)
		_, hi := expandRowSpanLoc(pages, pEnd, last)

		return append(dst, pages[lo:hi+1]...)
	}

	cursor := 0
	lastEmitted := -1
	for _, target := range targetRows {
		// Gallop/binary search for the last page with FirstRowInRG <= target.
		var p int
		if cursor+1 < nPages && pages[cursor+1].FirstRowInRG > target {
			p = cursor
		} else if cursor+1 == nPages {
			p = cursor
		} else {
			p = upperBoundPageLoc(pages, cursor, target)
			cursor = p
		}

		// Fast path: neither page p nor page p+1 carries FlagRowSpanPrev.
		hasSpan := pages[p].Flags&lxidx.FlagRowSpanPrev != 0 ||
			(p+1 < nPages && pages[p+1].Flags&lxidx.FlagRowSpanPrev != 0)
		if !hasSpan {
			if p > lastEmitted {
				dst = append(dst, pages[p])
				lastEmitted = p
			}

			continue
		}

		lo, hi := expandRowSpanLoc(pages, p, target)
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

func upperBoundPageLoc(pages []lxidx.PageLocation, start int, targetRow uint32) int {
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

func expandRowSpanLoc(pages []lxidx.PageLocation, p int, targetRow uint32) (lo, hi int) {
	lo, hi = p, p
	for lo > 0 && pages[lo].Flags&lxidx.FlagRowSpanPrev != 0 {
		prev := &pages[lo-1]
		if pages[lo].NumRows == 0 ||
			(pages[lo].FirstRowInRG == targetRow && (prev.NumRows == 0 || prev.FirstRowInRG+prev.NumRows > targetRow)) {
			lo--
		} else {
			break
		}
	}
	for hi+1 < len(pages) && pages[hi+1].Flags&lxidx.FlagRowSpanPrev != 0 {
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

func (r *Reader) lookupDict(sc *DecodeScratch, k dictKey) *decodedDict {
	if sc != nil && sc.dictCache != nil {
		if d, ok := sc.dictCache[k]; ok {
			return d
		}
	}
	r.dictMu.RLock()
	d := r.dictCache[k]
	r.dictMu.RUnlock()

	return d
}

func (r *Reader) storeDict(sc *DecodeScratch, k dictKey, d *decodedDict, callAcct *mem.Account) error {
	if sc != nil && sc.dictCache != nil {
		if err := sc.dictAcct.ReserveNow(d.ownedBytes); err != nil {
			return err
		}
		sc.dictCache[k] = d

		return nil
	}
	// If Reader has an explicit budget, charge retained cache to r.dictAcct;
	// otherwise charge callAcct so per-context tight budgets catch dict memory.
	if r.opts.Budget != nil {
		r.dictMu.Lock()
		if _, exists := r.dictCache[k]; !exists {
			if err := r.dictAcct.ReserveNow(d.ownedBytes); err != nil {
				r.dictMu.Unlock()

				return err
			}
			r.dictCache[k] = d
		}
		r.dictMu.Unlock()

		return nil
	}
	if err := callAcct.ReserveNow(d.ownedBytes); err != nil {
		return err
	}
	r.dictMu.Lock()
	if _, exists := r.dictCache[k]; !exists {
		r.dictCache[k] = d
	}
	r.dictMu.Unlock()

	return nil
}

func (r *Reader) processCoalescedRange(
	ctx context.Context,
	sc *DecodeScratch,
	req RangeRequest,
	plan *decodePlan,
	rgRows []uint32,
	stats *DecodeStats,
	callAcct *mem.Account,
	budget *mem.Budget,
) error {
	reqEnd := req.Offset + req.Length
	if r.direct != nil {
		if req.Offset < 0 || req.Length <= 0 || reqEnd > int64(len(r.direct)) {
			return fmt.Errorf("%w: range [%d,%d) out of bounds (%d)", ErrCorruptPage, req.Offset, reqEnd, len(r.direct))
		}

		return r.decodeRangeSlice(sc, req, r.direct[req.Offset:reqEnd], plan, rgRows, stats, callAcct)
	}

	for attempt := range 2 {
		view, err := r.src.PinRange(ctx, req.Offset, req.Length)
		if err != nil {
			return budget.Check(err)
		}
		if int64(len(view.Data)) != req.Length {
			view.Release()
			if attempt == 0 {
				if inv, ok := r.src.(part.RangeInvalidator); ok {
					inv.InvalidateRange(req.Offset, req.Length)

					continue
				}
			}

			return fmt.Errorf("%w: short PinRange got %d want %d", ErrCorruptPage, len(view.Data), req.Length)
		}

		derr := r.decodeRangeSlice(sc, req, view.Data, plan, rgRows, stats, callAcct)
		view.Release()
		if derr == nil {
			return nil
		}
		if attempt == 0 && errors.Is(derr, errCRCMismatch) {
			if inv, ok := r.src.(part.RangeInvalidator); ok {
				inv.InvalidateRange(req.Offset, req.Length)

				continue
			}
		}

		return derr
	}

	return ErrCorruptPage
}

var errCRCMismatch = fmt.Errorf("%w: crc32 checksum mismatch", ErrCorruptPage)

func (r *Reader) decodeRangeSlice(
	sc *DecodeScratch,
	req RangeRequest,
	buf []byte,
	plan *decodePlan,
	rgRows []uint32,
	stats *DecodeStats,
	callAcct *mem.Account,
) error {
	reqOff := uint64(req.Offset)
	reqEnd := uint64(req.Offset + req.Length)

	// Pass 1: Decode any DictionaryPages residing within this coalesced range
	// before decoding DataPages so dictionary pages in the same range are ready.
	for i := range plan.leaves {
		lp := &plan.leaves[i]
		if lp.dict != nil || lp.span.DictLen == 0 {
			continue
		}
		dOff := lp.span.DictOff
		dEnd := dOff + uint64(lp.span.DictLen)
		if dOff < reqOff || dEnd > reqEnd {
			continue
		}
		dictBytes := buf[dOff-reqOff : dEnd-reqOff]
		d, err := r.decodeDictPage(sc, lp.leaf, format.CompressionCodec(lp.span.Codec), dictBytes, callAcct)
		if err != nil {
			return err
		}
		dk := dictKey{
			rgIdx:   lp.span.RowGroupIdx,
			leafCol: lp.span.LeafColIdx,
			dictOff: lp.span.DictOff,
			dictLen: lp.span.DictLen,
		}
		if err := r.storeDict(sc, dk, d, callAcct); err != nil {
			return err
		}
		lp.dict = d
		lp.dictDecoded = true
		stats.DictPagesDecoded++
	}

	// Pass 2: Decode every DataPage residing within this coalesced range in order.
	for i := range plan.leaves {
		lp := &plan.leaves[i]
		for lp.nextPageIdx < len(lp.selected) {
			p := lp.selected[lp.nextPageIdx]
			pOff := p.ByteOffset
			pEnd := pOff + uint64(p.TotalPageBytes)
			if pOff < reqOff || pEnd > reqEnd {
				break
			}
			pageBytes := buf[pOff-reqOff : pEnd-reqOff]
			if err := r.decodeDataPage(sc, lp, p, pageBytes, rgRows, callAcct); err != nil {
				return err
			}
			lp.nextPageIdx++
			stats.DataPagesDecoded++
		}
	}

	return nil
}

func (r *Reader) decodeDictPage(
	sc *DecodeScratch,
	leaf *Leaf,
	codec format.CompressionCodec,
	pageBytes []byte,
	callAcct *mem.Account,
) (*decodedDict, error) {
	var hdr format.PageHeader
	hdrBytes, err := decodePageHeaderBytes(pageBytes, &hdr)
	if err != nil {
		return nil, fmt.Errorf("%w: decoding dict page header: %w", ErrCorruptPage, err)
	}
	if err := validatePageHeader(&hdr); err != nil {
		return nil, err
	}
	if hdr.Type != format.DictionaryPage || !hdr.DictionaryPageHeader.Valid {
		return nil, fmt.Errorf("%w: expected DICTIONARY_PAGE, got %v", ErrCorruptPage, hdr.Type)
	}
	compSize := int(hdr.CompressedPageSize)
	if hdrBytes+compSize > len(pageBytes) {
		return nil, fmt.Errorf("%w: truncated dict page payload", ErrCorruptPage)
	}
	payload := pageBytes[hdrBytes : hdrBytes+compSize]
	if hdr.CRC != 0 && crc32.ChecksumIEEE(payload) != uint32(hdr.CRC) {
		return nil, errCRCMismatch
	}

	if err := callAcct.ReserveNow(int64(hdr.UncompressedPageSize)); err != nil {
		return nil, err
	}
	var zdec *zstd.Decoder
	if codec == format.Zstd {
		var err error
		zdec, err = sc.ensureZstd()
		if err != nil {
			return nil, err
		}
	}
	uncomp, err := decompressBytes(codec, sc.decompBuf, payload, hdr.UncompressedPageSize, zdec)
	if err != nil {
		return nil, err
	}
	if codec != format.Uncompressed {
		sc.decompBuf = uncomp
	}

	numValues := int(hdr.DictionaryPageHeader.V.NumValues)
	enc := hdr.DictionaryPageHeader.V.Encoding
	//nolint:staticcheck // Parquet v1 dictionary pages use legacy PLAIN_DICTIONARY encoding.
	if enc == format.PlainDictionary {
		enc = format.Plain
	}
	if enc != format.Plain {
		return nil, fmt.Errorf("%w: unsupported dictionary encoding %v", ErrCorruptPage, enc)
	}

	// Decode dictionary into an independent owned rawPage so it outlives sc.decompBuf.
	d := &decodedDict{}
	d.raw.n = numValues
	d.raw.fixed = int(leaf.TypeLength)
	if numValues == 0 {
		return d, nil
	}

	pe := parquet.LookupEncoding(format.Plain)
	switch leaf.Conv.Physical {
	case format.Boolean:
		need := (numValues + 7) / 8
		if err := callAcct.ReserveNow(int64(need)); err != nil {
			return nil, err
		}
		bits, err := pe.DecodeBoolean(make([]byte, 0, need), uncomp)
		if err != nil || len(bits)*8 < numValues {
			return nil, fmt.Errorf("%w: dict boolean decode: %v", ErrCorruptPage, err)
		}
		d.raw.bits = bits
		d.ownedBytes = int64(cap(bits))

	case format.Int32:
		if err := callAcct.ReserveNow(int64(numValues) * 4); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeInt32(make([]int32, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict int32 decode: %v", ErrCorruptPage, err)
		}
		d.raw.i32 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 4

	case format.Int64:
		if err := callAcct.ReserveNow(int64(numValues) * 8); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeInt64(make([]int64, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict int64 decode: %v", ErrCorruptPage, err)
		}
		d.raw.i64 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 8

	case format.Int96:
		if err := callAcct.ReserveNow(int64(numValues) * 12); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeInt96(make([]deprecated.Int96, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict int96 decode: %v", ErrCorruptPage, err)
		}
		d.raw.i96 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 12

	case format.Float:
		if err := callAcct.ReserveNow(int64(numValues) * 4); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeFloat(make([]float32, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict float decode: %v", ErrCorruptPage, err)
		}
		d.raw.f32 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 4

	case format.Double:
		if err := callAcct.ReserveNow(int64(numValues) * 8); err != nil {
			return nil, err
		}
		vals, err := pe.DecodeDouble(make([]float64, 0, numValues), uncomp)
		if err != nil || len(vals) < numValues {
			return nil, fmt.Errorf("%w: dict double decode: %v", ErrCorruptPage, err)
		}
		d.raw.f64 = vals[:numValues]
		d.ownedBytes = int64(cap(vals)) * 8

	case format.ByteArray:
		estData := len(uncomp)
		if err := callAcct.ReserveNow(int64(estData) + int64(numValues+1)*4); err != nil {
			return nil, err
		}
		data, offs, err := pe.DecodeByteArray(make([]byte, 0, estData), uncomp, make([]uint32, 0, numValues+1))
		if err != nil || len(offs)-1 < numValues {
			return nil, fmt.Errorf("%w: dict byte_array decode: %v", ErrCorruptPage, err)
		}
		d.raw.data = data
		d.raw.offs = offs[:numValues+1]
		d.ownedBytes = int64(cap(data)) + int64(cap(offs))*4

	case format.FixedLenByteArray:
		fixed := int(leaf.TypeLength)
		if fixed <= 0 {
			return nil, fmt.Errorf("%w: invalid fixed_len_byte_array length %d", ErrCorruptPage, fixed)
		}
		need := numValues * fixed
		if err := callAcct.ReserveNow(int64(need)); err != nil {
			return nil, err
		}
		data, err := pe.DecodeFixedLenByteArray(make([]byte, 0, need), uncomp, fixed)
		if err != nil || len(data) < need {
			return nil, fmt.Errorf("%w: dict fixed_len decode: %v", ErrCorruptPage, err)
		}
		d.raw.data = data[:need]
		d.raw.fixed = fixed
		d.ownedBytes = int64(cap(data))

	default:
		return nil, fmt.Errorf("%w: unsupported physical type %v", ErrCorruptPage, leaf.Conv.Physical)
	}

	return d, nil
}

func (r *Reader) decodeDataPage(
	sc *DecodeScratch,
	lp *leafPlan,
	loc lxidx.PageLocation,
	pageBytes []byte,
	rgRows []uint32,
	callAcct *mem.Account,
) error {
	var hdr format.PageHeader
	hdrBytes, err := decodePageHeaderBytes(pageBytes, &hdr)
	if err != nil {
		return fmt.Errorf("%w: decoding data page header: %w", ErrCorruptPage, err)
	}
	if err := validatePageHeader(&hdr); err != nil {
		return err
	}
	compSize := int(hdr.CompressedPageSize)
	if hdrBytes+compSize > len(pageBytes) {
		return fmt.Errorf("%w: truncated data page payload", ErrCorruptPage)
	}
	payload := pageBytes[hdrBytes : hdrBytes+compSize]
	if hdr.CRC != 0 && crc32.ChecksumIEEE(payload) != uint32(hdr.CRC) {
		return errCRCMismatch
	}

	codec := format.CompressionCodec(lp.span.Codec)
	leaf := lp.leaf

	var (
		numValues int
		present   int
		valEnc    format.Encoding
		reps      []byte
		defs      []byte
		valData   []byte
	)

	switch hdr.Type {
	case format.DataPage:
		if !hdr.DataPageHeader.Valid {
			return fmt.Errorf("%w: missing data page v1 header", ErrCorruptPage)
		}
		v1 := &hdr.DataPageHeader.V
		numValues = int(v1.NumValues)
		valEnc = v1.Encoding
		if err := callAcct.ReserveNow(int64(hdr.UncompressedPageSize)); err != nil {
			return err
		}
		var zdec *zstd.Decoder
		if codec == format.Zstd {
			zdec, err = sc.ensureZstd()
			if err != nil {
				return err
			}
		}
		uncomp, err := decompressBytes(codec, sc.decompBuf, payload, hdr.UncompressedPageSize, zdec)
		if err != nil {
			return err
		}
		if codec != format.Uncompressed {
			sc.decompBuf = uncomp
		}
		rem := uncomp
		if leaf.MaxRepLevel > 0 {
			if err := callAcct.ReserveNow(int64(numValues)); err != nil {
				return err
			}
			reps, rem, err = decodeLevelsV1Into(sc.repBuf, v1.RepetitionLevelEncoding, leaf.MaxRepLevel, numValues, rem)
			if err != nil {
				return err
			}
			sc.repBuf = reps
		}
		if leaf.MaxDefLevel > 0 {
			if err := callAcct.ReserveNow(int64(numValues)); err != nil {
				return err
			}
			defs, rem, err = decodeLevelsV1Into(sc.defBuf, v1.DefinitionLevelEncoding, leaf.MaxDefLevel, numValues, rem)
			if err != nil {
				return err
			}
			sc.defBuf = defs
			present = countByteEqual(defs, uint8(leaf.MaxDefLevel))
		} else {
			present = numValues
		}
		valData = rem

	case format.DataPageV2:
		if !hdr.DataPageHeaderV2.Valid {
			return fmt.Errorf("%w: missing data page v2 header", ErrCorruptPage)
		}
		v2 := &hdr.DataPageHeaderV2.V
		numValues = int(v2.NumValues)
		valEnc = v2.Encoding
		repLen := int(v2.RepetitionLevelsByteLength)
		defLen := int(v2.DefinitionLevelsByteLength)
		levelsLen := repLen + defLen
		if levelsLen > len(payload) || levelsLen > int(hdr.UncompressedPageSize) {
			return fmt.Errorf("%w: v2 level byte lengths (%d+%d) exceed page size", ErrCorruptPage, repLen, defLen)
		}
		if repLen > 0 && leaf.MaxRepLevel > 0 {
			if err := callAcct.ReserveNow(int64(numValues)); err != nil {
				return err
			}
			reps, err = decodeLevelsV2Into(sc.repBuf, format.RLE, leaf.MaxRepLevel, numValues, payload[:repLen])
			if err != nil {
				return err
			}
			sc.repBuf = reps
			if len(reps) > 0 && reps[0] != 0 {
				return fmt.Errorf("%w: v2 data page starts with non-zero rep level %d", ErrCorruptPage, reps[0])
			}
		} else if leaf.MaxRepLevel > 0 && numValues > 0 {
			return fmt.Errorf("%w: v2 repeated page missing repetition levels", ErrCorruptPage)
		}
		if defLen > 0 && leaf.MaxDefLevel > 0 {
			if err := callAcct.ReserveNow(int64(numValues)); err != nil {
				return err
			}
			defs, err = decodeLevelsV2Into(sc.defBuf, format.RLE, leaf.MaxDefLevel, numValues, payload[repLen:levelsLen])
			if err != nil {
				return err
			}
			sc.defBuf = defs
		} else if leaf.MaxDefLevel > 0 && numValues > 0 {
			return fmt.Errorf("%w: v2 optional page missing definition levels", ErrCorruptPage)
		}

		expectedValSize := hdr.UncompressedPageSize - int32(levelsLen)
		compVals := payload[levelsLen:]
		isComp := codec != format.Uncompressed && (!v2.IsCompressed.Valid || v2.IsCompressed.V)
		if isComp {
			if err := callAcct.ReserveNow(int64(expectedValSize)); err != nil {
				return err
			}
			var zdec *zstd.Decoder
			if codec == format.Zstd {
				zdec, err = sc.ensureZstd()
				if err != nil {
					return err
				}
			}
			uncomp, err := decompressBytes(codec, sc.decompBuf, compVals, expectedValSize, zdec)
			if err != nil {
				return err
			}
			sc.decompBuf = uncomp
			valData = uncomp
		} else {
			if len(compVals) != int(expectedValSize) {
				return fmt.Errorf("%w: v2 uncompressed value length %d != header %d", ErrCorruptPage, len(compVals), expectedValSize)
			}
			valData = compVals
		}
		present = numValues - int(v2.NumNulls)
		if defs != nil {
			actualPresent := countByteEqual(defs, uint8(leaf.MaxDefLevel))
			if actualPresent != present {
				return fmt.Errorf("%w: v2 num_nulls mismatch (%d present vs %d defs)", ErrCorruptPage, present, actualPresent)
			}
		}

	default:
		return fmt.Errorf("%w: unexpected page type %v in DataPage decode", ErrCorruptPage, hdr.Type)
	}

	if numValues == 0 {
		return nil
	}

	// Null logical type leaf: emit nulls for target rows without decoding values.
	if leaf.Conv.Op == OpNull && !lp.isNested {
		return consumeNullFlatPage(lp, loc, numValues, rgRows)
	}

	// Decode dictionary indices OR physical values (using zero-copy fast path for PLAIN).
	var (
		srcRaw *rawPage
		idx    []int32
		plainB []byte // non-nil when PLAIN fixed-width / ByteArray fast path is active
		plainE bool
	)

	//nolint:staticcheck // Parquet v1 data pages use legacy PLAIN_DICTIONARY encoding.
	isDict := valEnc == format.PlainDictionary || valEnc == format.RLEDictionary
	if isDict {
		if lp.dict == nil {
			return fmt.Errorf("%w: dictionary-encoded page without dictionary for leaf %d", ErrCorruptPage, leaf.ColIdx)
		}
		if present > 0 {
			if err := callAcct.ReserveNow(int64(present) * 4); err != nil {
				return err
			}
			idx, err = decodeDictIndices(sc, valData, present, lp.dict.raw.n)
			if err != nil {
				return err
			}
		}
		srcRaw = &lp.dict.raw
	} else if valEnc == format.Plain && !lp.isNested && leaf.Conv.Physical != format.Int96 {
		// Fast path: PLAIN fixed-width and ByteArray pages read directly from
		// valData for ONLY the selected target rows without copying unselected values.
		plainB = valData
		plainE = true
	} else if present > 0 {
		var pageRaw rawPage
		if err := decodePhysicalValues(sc, leaf, valEnc, valData, present, &pageRaw, callAcct); err != nil {
			return err
		}
		srcRaw = &pageRaw
	}

	if lp.isNested {
		if plainE {
			var pageRaw rawPage
			if err := decodePhysicalValues(sc, leaf, valEnc, valData, present, &pageRaw, callAcct); err != nil {
				return err
			}
			srcRaw = &pageRaw
		}

		return consumeNestedPage(sc, lp, loc, reps, defs, numValues, present, srcRaw, idx, rgRows, callAcct)
	}

	if isDict && r.opts.PreserveDict && !lp.isNested && lp.target.defaultKind == vec.KindString && !lp.target.wantIntNanos &&
		lp.dict != nil && lp.dict.raw.n > 0 && lp.dict.raw.n <= maxPreserveDictEntries &&
		(lp.rowCursor == 0 || lp.target.dictActive) {
		return consumeFlatDictCodesPage(sc, lp, loc, defs, numValues, idx, rgRows, callAcct)
	}
	if lp.target.dictActive {
		if err := demoteDictToFlat(lp.target, lp.rowCursor, callAcct); err != nil {
			return err
		}
	} else if lp.target.preferDict && len(lp.target.outCol.Offsets) == 0 {
		// First page was non-dictionary despite DictLen > 0; initialize Flat offsets lazily.
		c := lp.target.outCol
		if err := callAcct.ReserveNow(int64(c.Rows+1) * 4); err != nil {
			return err
		}
		c.Offsets = make([]uint32, 1, c.Rows+1)
		c.Offsets[0] = 0
		lp.target.preferDict = false
	}

	if plainE {
		return consumeFlatPlainPage(sc, lp, loc, defs, numValues, present, plainB, rgRows, callAcct)
	}

	return consumeFlatDecodedPage(sc, lp, loc, defs, numValues, srcRaw, idx, rgRows, callAcct)
}

func decodeDictIndices(sc *DecodeScratch, valData []byte, present, dictLen int) ([]int32, error) {
	if dictLen <= 0 {
		return nil, fmt.Errorf("%w: non-empty dictionary page references empty dictionary", ErrCorruptPage)
	}
	if cap(sc.idxBuf) < present {
		sc.idxBuf = make([]int32, 0, present)
	}
	decoded, err := parquet.RLEDictionary.DecodeInt32(sc.idxBuf[:0], valData)
	if err != nil {
		return nil, fmt.Errorf("%w: rle dictionary decode: %w", ErrCorruptPage, err)
	}
	if len(decoded) < present {
		// Bit-width 0 (1-entry dictionary) or truncated trailing all-zero run.
		if cap(decoded) < present {
			grown := make([]int32, present)
			copy(grown, decoded)
			decoded = grown
		} else {
			prev := len(decoded)
			decoded = decoded[:present]
			clear(decoded[prev:])
		}
	} else if len(decoded) > present {
		decoded = decoded[:present]
	}
	sc.idxBuf = decoded

	limit := uint32(dictLen)
	for _, code := range decoded {
		if uint32(code) >= limit {
			return nil, fmt.Errorf("%w: dictionary index %d out of [0,%d)", ErrCorruptPage, code, dictLen)
		}
	}

	return decoded, nil
}

func decodePhysicalValues(
	sc *DecodeScratch,
	leaf *Leaf,
	enc format.Encoding,
	src []byte,
	present int,
	dst *rawPage,
	callAcct *mem.Account,
) error {
	dst.n = present
	dst.fixed = int(leaf.TypeLength)
	if present == 0 {
		return nil
	}
	dec := parquet.LookupEncoding(enc)
	if _, notSup := dec.(encoding.NotSupported); notSup {
		return fmt.Errorf("%w: unsupported encoding %v", ErrCorruptPage, enc)
	}

	switch leaf.Conv.Physical {
	case format.Boolean:
		need := (present + 7) / 8
		if err := callAcct.ReserveNow(int64(need)); err != nil {
			return err
		}
		if cap(sc.rawBits) < need {
			sc.rawBits = make([]byte, 0, need)
		}
		bits, err := dec.DecodeBoolean(sc.rawBits[:0], src)
		if err != nil || len(bits)*8 < present {
			return fmt.Errorf("%w: decode boolean: %v", ErrCorruptPage, err)
		}
		sc.rawBits = bits
		dst.bits = bits

	case format.Int32:
		if err := callAcct.ReserveNow(int64(present) * 4); err != nil {
			return err
		}
		if cap(sc.rawI32) < present {
			sc.rawI32 = make([]int32, 0, present)
		}
		vals, err := dec.DecodeInt32(sc.rawI32[:0], src)
		if err != nil || len(vals) < present {
			return fmt.Errorf("%w: decode int32: %v", ErrCorruptPage, err)
		}
		sc.rawI32 = vals
		dst.i32 = vals[:present]

	case format.Int64:
		if err := callAcct.ReserveNow(int64(present) * 8); err != nil {
			return err
		}
		if cap(sc.rawI64) < present {
			sc.rawI64 = make([]int64, 0, present)
		}
		vals, err := dec.DecodeInt64(sc.rawI64[:0], src)
		if err != nil || len(vals) < present {
			return fmt.Errorf("%w: decode int64: %v", ErrCorruptPage, err)
		}
		sc.rawI64 = vals
		dst.i64 = vals[:present]

	case format.Int96:
		if err := callAcct.ReserveNow(int64(present) * 12); err != nil {
			return err
		}
		if cap(sc.rawI96) < present {
			sc.rawI96 = make([]deprecated.Int96, 0, present)
		}
		vals, err := dec.DecodeInt96(sc.rawI96[:0], src)
		if err != nil || len(vals) < present {
			return fmt.Errorf("%w: decode int96: %v", ErrCorruptPage, err)
		}
		sc.rawI96 = vals
		dst.i96 = vals[:present]

	case format.Float:
		if err := callAcct.ReserveNow(int64(present) * 4); err != nil {
			return err
		}
		if cap(sc.rawF32) < present {
			sc.rawF32 = make([]float32, 0, present)
		}
		vals, err := dec.DecodeFloat(sc.rawF32[:0], src)
		if err != nil || len(vals) < present {
			return fmt.Errorf("%w: decode float: %v", ErrCorruptPage, err)
		}
		sc.rawF32 = vals
		dst.f32 = vals[:present]

	case format.Double:
		if err := callAcct.ReserveNow(int64(present) * 8); err != nil {
			return err
		}
		if cap(sc.rawF64) < present {
			sc.rawF64 = make([]float64, 0, present)
		}
		vals, err := dec.DecodeDouble(sc.rawF64[:0], src)
		if err != nil || len(vals) < present {
			return fmt.Errorf("%w: decode double: %v", ErrCorruptPage, err)
		}
		sc.rawF64 = vals
		dst.f64 = vals[:present]

	case format.ByteArray:
		est := dec.EstimateDecodeByteArraySize(src)
		if err := callAcct.ReserveNow(int64(est) + int64(present+1)*4); err != nil {
			return err
		}
		if cap(sc.rawData) < est {
			sc.rawData = make([]byte, 0, est)
		}
		if cap(sc.rawOffs) < present+1 {
			sc.rawOffs = make([]uint32, 0, present+1)
		}
		data, offs, err := dec.DecodeByteArray(sc.rawData[:0], src, sc.rawOffs[:0])
		if err != nil || len(offs)-1 < present {
			return fmt.Errorf("%w: decode byte_array: %v", ErrCorruptPage, err)
		}
		sc.rawData = data
		sc.rawOffs = offs
		dst.data = data
		dst.offs = offs[:present+1]

	case format.FixedLenByteArray:
		fixed := int(leaf.TypeLength)
		if fixed <= 0 {
			return fmt.Errorf("%w: invalid fixed_len_byte_array width %d", ErrCorruptPage, fixed)
		}
		need := present * fixed
		if err := callAcct.ReserveNow(int64(need)); err != nil {
			return err
		}
		if cap(sc.rawData) < need {
			sc.rawData = make([]byte, 0, need)
		}
		data, err := dec.DecodeFixedLenByteArray(sc.rawData[:0], src, fixed)
		if err != nil || len(data) < need {
			return fmt.Errorf("%w: decode fixed_len_byte_array: %v", ErrCorruptPage, err)
		}
		sc.rawData = data
		dst.data = data[:need]
		dst.fixed = fixed

	default:
		return fmt.Errorf("%w: unsupported physical type %v", ErrCorruptPage, leaf.Conv.Physical)
	}

	return nil
}

func consumeNullFlatPage(lp *leafPlan, loc lxidx.PageLocation, numValues int, rgRows []uint32) error {
	pageEnd := loc.FirstRowInRG + uint32(numValues)
	for lp.rowCursor < len(rgRows) {
		r := rgRows[lp.rowCursor]
		if r < loc.FirstRowInRG {
			return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, r, loc.FirstRowInRG)
		}
		if r >= pageEnd {
			break
		}
		lp.rowCursor++
	}

	return nil
}

// consumeFlatPlainPage decodes ONLY the target rows directly from a PLAIN
// uncompressed value slice without copying or converting unselected rows.
func consumeFlatPlainPage(
	sc *DecodeScratch,
	lp *leafPlan,
	loc lxidx.PageLocation,
	defs []byte,
	numValues, present int,
	valData []byte,
	rgRows []uint32,
	callAcct *mem.Account,
) error {
	pageStart := loc.FirstRowInRG
	pageEnd := pageStart + uint32(numValues)
	leaf := lp.leaf
	t := lp.target
	c := t.outCol
	maxDef := uint8(leaf.MaxDefLevel)

	// Validate PLAIN byte buffer length for fixed-width physical types once per page.
	fixed := int(leaf.TypeLength)
	switch leaf.Conv.Physical {
	case format.Boolean:
		if len(valData)*8 < present {
			return fmt.Errorf("%w: plain boolean buffer too short (%d bytes for %d values)", ErrCorruptPage, len(valData), present)
		}
	case format.Int32, format.Float:
		if len(valData) < present*4 {
			return fmt.Errorf("%w: plain 32-bit buffer too short (%d < %d)", ErrCorruptPage, len(valData), present*4)
		}
	case format.Int64, format.Double:
		if len(valData) < present*8 {
			return fmt.Errorf("%w: plain 64-bit buffer too short (%d < %d)", ErrCorruptPage, len(valData), present*8)
		}
	case format.FixedLenByteArray:
		if fixed <= 0 || len(valData) < present*fixed {
			return fmt.Errorf("%w: plain fixed_len buffer too short (%d < %d)", ErrCorruptPage, len(valData), present*fixed)
		}
	}

	// Special zero-copy scan for PLAIN ByteArray: skip unselected strings by 4-byte length prefix.
	if leaf.Conv.Physical == format.ByteArray {
		return consumeFlatPlainByteArray(sc, lp, loc, defs, numValues, present, valData, rgRows, callAcct)
	}

	prevPos := 0
	vpos := 0
	for lp.rowCursor < len(rgRows) {
		targetRow := rgRows[lp.rowCursor]
		if targetRow < pageStart {
			return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, targetRow, pageStart)
		}
		if targetRow >= pageEnd {
			break
		}
		pos := int(targetRow - pageStart)
		rowIdx := lp.rowCursor

		var isPresent bool
		var valIdx int
		if defs == nil {
			isPresent = true
			valIdx = pos
		} else {
			if pos > prevPos {
				vpos += countByteEqual(defs[prevPos:pos], maxDef)
				prevPos = pos
			}
			isPresent = defs[pos] == maxDef
			valIdx = vpos
		}

		if !isPresent {
			markNullRow(t, rowIdx)
			if c.Kind == vec.KindString || c.Kind == vec.KindVariant {
				c.Offsets = append(c.Offsets, uint32(len(c.Data)))
			}
			lp.rowCursor++

			continue
		}

		if err := emitPlainFixedValue(sc, t, &leaf.Conv, fixed, valData, valIdx, rowIdx, callAcct); err != nil {
			return err
		}
		lp.rowCursor++
	}

	return nil
}

func consumeFlatPlainByteArray(
	sc *DecodeScratch,
	lp *leafPlan,
	loc lxidx.PageLocation,
	defs []byte,
	numValues, present int,
	valData []byte,
	rgRows []uint32,
	callAcct *mem.Account,
) error {
	pageStart := loc.FirstRowInRG
	pageEnd := pageStart + uint32(numValues)
	leaf := lp.leaf
	t := lp.target
	c := t.outCol
	maxDef := uint8(leaf.MaxDefLevel)

	prevPos := 0
	vpos := 0
	baIdx := 0
	baOff := 0
	var curBytes []byte
	haveCur := false
	curValIdx := -1

	seekByteArray := func(wantIdx int) ([]byte, error) {
		if haveCur && wantIdx == curValIdx {
			return curBytes, nil
		}
		for baIdx <= wantIdx {
			if baOff+4 > len(valData) {
				return nil, fmt.Errorf("%w: truncated plain byte_array length at %d", ErrCorruptPage, baIdx)
			}
			n := int(binary.LittleEndian.Uint32(valData[baOff:]))
			baOff += 4
			if n < 0 || baOff+n > len(valData) {
				return nil, fmt.Errorf("%w: truncated plain byte_array body (%d bytes) at %d", ErrCorruptPage, n, baIdx)
			}
			curBytes = valData[baOff : baOff+n]
			curValIdx = baIdx
			haveCur = true
			baOff += n
			baIdx++
		}

		return curBytes, nil
	}

	for lp.rowCursor < len(rgRows) {
		targetRow := rgRows[lp.rowCursor]
		if targetRow < pageStart {
			return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, targetRow, pageStart)
		}
		if targetRow >= pageEnd {
			break
		}
		pos := int(targetRow - pageStart)
		rowIdx := lp.rowCursor

		var isPresent bool
		var valIdx int
		if defs == nil {
			isPresent = true
			valIdx = pos
		} else {
			if pos > prevPos {
				vpos += countByteEqual(defs[prevPos:pos], maxDef)
				prevPos = pos
			}
			isPresent = defs[pos] == maxDef
			valIdx = vpos
		}

		if !isPresent {
			markNullRow(t, rowIdx)
			if c.Kind == vec.KindString || c.Kind == vec.KindVariant {
				c.Offsets = append(c.Offsets, uint32(len(c.Data)))
			}
			lp.rowCursor++

			continue
		}
		if valIdx >= present {
			return fmt.Errorf("%w: plain byte_array index %d >= present %d", ErrCorruptPage, valIdx, present)
		}
		b, err := seekByteArray(valIdx)
		if err != nil {
			return err
		}
		if err := emitByteSliceValue(sc, t, &leaf.Conv, b, rowIdx, callAcct); err != nil {
			return err
		}
		lp.rowCursor++
	}

	return nil
}

func emitPlainFixedValue(
	sc *DecodeScratch,
	t *decodeTarget,
	conv *Conversion,
	fixed int,
	valData []byte,
	valIdx, rowIdx int,
	callAcct *mem.Account,
) error {
	c := t.outCol
	if t.wantIntNanos {
		var nanos int64
		var ok bool
		switch conv.Op {
		case OpTimestamp:
			raw := int64(binary.LittleEndian.Uint64(valData[valIdx*8:]))
			nanos, ok = ScaledNanos(raw, conv.Unit)
		case OpDate:
			raw := int32(binary.LittleEndian.Uint32(valData[valIdx*4:]))
			nanos, ok = ScaledNanos(int64(raw), 86400e9)
		}
		if !ok {
			markNullRow(t, rowIdx)

			return nil
		}
		markValidRow(t, rowIdx)
		c.Ints[rowIdx] = nanos

		return nil
	}

	switch conv.Op {
	case OpInt64:
		markValidRow(t, rowIdx)
		c.Ints[rowIdx] = int64(binary.LittleEndian.Uint64(valData[valIdx*8:]))

		return nil
	case OpInt32:
		markValidRow(t, rowIdx)
		c.Ints[rowIdx] = int64(int32(binary.LittleEndian.Uint32(valData[valIdx*4:])))

		return nil
	case OpUint32:
		markValidRow(t, rowIdx)
		c.Ints[rowIdx] = int64(binary.LittleEndian.Uint32(valData[valIdx*4:]))

		return nil
	case OpUint64:
		u := binary.LittleEndian.Uint64(valData[valIdx*8:])
		if !t.promotedVar && u <= math.MaxInt64 {
			markValidRow(t, rowIdx)
			c.Ints[rowIdx] = int64(u)

			return nil
		}
		if !t.promotedVar {
			if err := promoteIntToVariant(t, rowIdx, callAcct); err != nil {
				return err
			}
		}
		markValidRow(t, rowIdx)
		if u <= math.MaxInt64 {
			c.Data = variant.AppendInt(c.Data, int64(u))
		} else {
			sc.textBuf = strconv.AppendUint(sc.textBuf[:0], u, 10)
			c.Data = variant.AppendNumber(c.Data, sc.textBuf)
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	case OpFloat64:
		markValidRow(t, rowIdx)
		c.Floats[rowIdx] = math.Float64frombits(binary.LittleEndian.Uint64(valData[valIdx*8:]))

		return nil
	case OpFloat32:
		markValidRow(t, rowIdx)
		c.Floats[rowIdx] = float64(math.Float32frombits(binary.LittleEndian.Uint32(valData[valIdx*4:])))

		return nil
	case OpFloat16:
		markValidRow(t, rowIdx)
		c.Floats[rowIdx] = HalfFloat(binary.LittleEndian.Uint16(valData[valIdx*2:]))

		return nil
	case OpBool:
		markValidRow(t, rowIdx)
		if (valData[valIdx>>3]>>(uint(valIdx)&7))&1 != 0 {
			c.Bools.Set(rowIdx)
		}

		return nil
	case OpTimestamp:
		raw := int64(binary.LittleEndian.Uint64(valData[valIdx*8:]))
		perSec := int64(1e9) / conv.Unit
		secs, steps := FloorDiv(raw, perSec)
		before := len(c.Data)
		markValidRow(t, rowIdx)
		c.Data = appendTSWithBudget(c.Data, secs, steps*conv.Unit)
		if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
			return err
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	case OpDate:
		raw := int32(binary.LittleEndian.Uint32(valData[valIdx*4:]))
		before := len(c.Data)
		markValidRow(t, rowIdx)
		c.Data = appendTSWithBudget(c.Data, int64(raw)*86400, 0)
		if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
			return err
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	case OpTime:
		var raw int64
		if conv.Physical == format.Int32 {
			raw = int64(int32(binary.LittleEndian.Uint32(valData[valIdx*4:])))
		} else {
			raw = int64(binary.LittleEndian.Uint64(valData[valIdx*8:]))
		}
		nanos, _ := ScaledNanos(raw, conv.Unit)
		before := len(c.Data)
		markValidRow(t, rowIdx)
		c.Data = AppendTimeOfDay(c.Data, nanos)
		if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
			return err
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	case OpDecimal:
		switch conv.Physical {
		case format.Int32:
			raw := int64(int32(binary.LittleEndian.Uint32(valData[valIdx*4:])))

			return emitDecimalIntValue(sc, t, conv, raw, rowIdx, callAcct)
		case format.Int64:
			raw := int64(binary.LittleEndian.Uint64(valData[valIdx*8:]))

			return emitDecimalIntValue(sc, t, conv, raw, rowIdx, callAcct)
		default:
			b := valData[valIdx*fixed : (valIdx+1)*fixed]

			return emitByteSliceValue(sc, t, conv, b, rowIdx, callAcct)
		}
	default:
		// FIXED_LEN_BYTE_ARRAY: OpString, OpHex, OpUTF8, OpUUID
		b := valData[valIdx*fixed : (valIdx+1)*fixed]

		return emitByteSliceValue(sc, t, conv, b, rowIdx, callAcct)
	}
}

func emitDecimalIntValue(
	sc *DecodeScratch,
	t *decodeTarget,
	conv *Conversion,
	small int64,
	rowIdx int,
	callAcct *mem.Account,
) error {
	c := t.outCol
	switch conv.Out {
	case OutNumber:
		if !t.promotedVar {
			markValidRow(t, rowIdx)
			c.Ints[rowIdx] = small

			return nil
		}
		markValidRow(t, rowIdx)
		c.Data = variant.AppendInt(c.Data, small)
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	case OutFloat:
		markValidRow(t, rowIdx)
		c.Floats[rowIdx] = float64(small) / math.Pow10(int(conv.Scale))

		return nil
	default:
		sc.bigInt.SetInt64(small)
		before := len(c.Data)
		markValidRow(t, rowIdx)
		c.Data = AppendScaledDecimal(c.Data, &sc.bigInt, int(conv.Scale))
		if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
			return err
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	}
}

func emitByteSliceValue(
	sc *DecodeScratch,
	t *decodeTarget,
	conv *Conversion,
	b []byte,
	rowIdx int,
	callAcct *mem.Account,
) error {
	c := t.outCol
	if conv.Op == OpDecimal {
		if len(b) > MaxDecimalBytes {
			return fmt.Errorf("%w: decimal of %d bytes", ErrCorruptPage, len(b))
		}
		small, fits := TwosComplement(b, &sc.bigInt)
		switch conv.Out {
		case OutNumber:
			if !t.promotedVar && fits {
				markValidRow(t, rowIdx)
				c.Ints[rowIdx] = small

				return nil
			}
			if !t.promotedVar {
				if err := promoteIntToVariant(t, rowIdx, callAcct); err != nil {
					return err
				}
			}
			markValidRow(t, rowIdx)
			before := len(c.Data)
			if fits {
				c.Data = variant.AppendInt(c.Data, small)
			} else {
				sc.textBuf = sc.bigInt.Append(sc.textBuf[:0], 10)
				c.Data = variant.AppendNumber(c.Data, sc.textBuf)
			}
			if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
				return err
			}
			c.Offsets = append(c.Offsets, uint32(len(c.Data)))

			return nil
		case OutFloat:
			markValidRow(t, rowIdx)
			if fits {
				c.Floats[rowIdx] = float64(small) / math.Pow10(int(conv.Scale))
			} else {
				f, _ := sc.bigInt.Float64()
				c.Floats[rowIdx] = f / math.Pow10(int(conv.Scale))
			}

			return nil
		default:
			if fits {
				sc.bigInt.SetInt64(small)
			}
			before := len(c.Data)
			markValidRow(t, rowIdx)
			c.Data = AppendScaledDecimal(c.Data, &sc.bigInt, int(conv.Scale))
			if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
				return err
			}
			c.Offsets = append(c.Offsets, uint32(len(c.Data)))

			return nil
		}
	}

	before := len(c.Data)
	markValidRow(t, rowIdx)
	switch conv.Op {
	case OpString:
		if err := callAcct.ReserveNow(int64(len(b))); err != nil {
			return err
		}
		c.Data = append(c.Data, b...)
	case OpHex:
		if err := callAcct.ReserveNow(int64(len(b)) * 2); err != nil {
			return err
		}
		c.Data = appendHex(c.Data, b)
	case OpUTF8:
		if err := callAcct.ReserveNow(int64(len(b))); err != nil {
			return err
		}
		c.Data = AppendValidUTF8(c.Data, b)
	case OpUUID:
		if len(b) != 16 {
			return fmt.Errorf("%w: uuid of %d bytes", ErrCorruptPage, len(b))
		}
		c.Data = AppendUUID(c.Data, b)
	}
	if conv.Op == OpUUID {
		if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
			return err
		}
	}
	c.Offsets = append(c.Offsets, uint32(len(c.Data)))

	return nil
}

func appendHex(dst, b []byte) []byte {
	const hexDigits = "0123456789abcdef"
	dst = slices.Grow(dst, len(b)*2)
	for _, x := range b {
		dst = append(dst, hexDigits[x>>4], hexDigits[x&0xF])
	}

	return dst
}

func appendTSWithBudget(dst []byte, secs, nanos int64) []byte {
	return timestamp.AppendUnixRFC3339(dst, secs, nanos)
}

func consumeFlatDecodedPage(
	sc *DecodeScratch,
	lp *leafPlan,
	loc lxidx.PageLocation,
	defs []byte,
	numValues int,
	srcRaw *rawPage,
	idx []int32,
	rgRows []uint32,
	callAcct *mem.Account,
) error {
	pageStart := loc.FirstRowInRG
	pageEnd := pageStart + uint32(numValues)
	leaf := lp.leaf
	t := lp.target
	c := t.outCol
	maxDef := uint8(leaf.MaxDefLevel)

	prevPos := 0
	vpos := 0
	for lp.rowCursor < len(rgRows) {
		targetRow := rgRows[lp.rowCursor]
		if targetRow < pageStart {
			return fmt.Errorf("%w: row %d precedes page start %d", ErrRowOutOfRange, targetRow, pageStart)
		}
		if targetRow >= pageEnd {
			break
		}
		pos := int(targetRow - pageStart)
		rowIdx := lp.rowCursor

		var isPresent bool
		var rawIdx int
		if defs == nil {
			isPresent = true
			rawIdx = pos
		} else {
			if pos > prevPos {
				vpos += countByteEqual(defs[prevPos:pos], maxDef)
				prevPos = pos
			}
			isPresent = defs[pos] == maxDef
			rawIdx = vpos
		}

		if !isPresent {
			markNullRow(t, rowIdx)
			if c.Kind == vec.KindString || c.Kind == vec.KindVariant {
				c.Offsets = append(c.Offsets, uint32(len(c.Data)))
			}
			lp.rowCursor++

			continue
		}

		vi := rawIdx
		if idx != nil {
			vi = int(idx[rawIdx])
		}
		if err := emitDecodedRawValue(sc, t, &leaf.Conv, srcRaw, vi, rowIdx, callAcct); err != nil {
			return err
		}
		lp.rowCursor++
	}

	return nil
}

func emitDecodedRawValue(
	sc *DecodeScratch,
	t *decodeTarget,
	conv *Conversion,
	src *rawPage,
	vi, rowIdx int,
	callAcct *mem.Account,
) error {
	c := t.outCol
	if t.wantIntNanos {
		nanos, ok := conv.convertNanosAt(src, vi)
		if !ok {
			markNullRow(t, rowIdx)

			return nil
		}
		markValidRow(t, rowIdx)
		c.Ints[rowIdx] = nanos

		return nil
	}

	switch conv.Out {
	case OutInt:
		markValidRow(t, rowIdx)
		c.Ints[rowIdx] = conv.convertIntAt(src, vi)

		return nil
	case OutFloat:
		f, err := conv.convertFloatAt(src, vi, &sc.bigInt)
		if err != nil {
			return err
		}
		markValidRow(t, rowIdx)
		c.Floats[rowIdx] = f

		return nil
	case OutBool:
		markValidRow(t, rowIdx)
		if convertBoolAt(src, vi) {
			c.Bools.Set(rowIdx)
		}

		return nil
	case OutNumber:
		small, fits, digits, err := conv.convertNumberAt(sc.textBuf[:0], src, vi, &sc.bigInt)
		sc.textBuf = digits
		if err != nil {
			return err
		}
		if !t.promotedVar && fits {
			markValidRow(t, rowIdx)
			c.Ints[rowIdx] = small

			return nil
		}
		if !t.promotedVar {
			if err := promoteIntToVariant(t, rowIdx, callAcct); err != nil {
				return err
			}
		}
		markValidRow(t, rowIdx)
		before := len(c.Data)
		if fits {
			c.Data = variant.AppendInt(c.Data, small)
		} else {
			c.Data = variant.AppendNumber(c.Data, digits)
		}
		if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
			return err
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	default:
		before := len(c.Data)
		markValidRow(t, rowIdx)
		var err error
		if conv.Op == OpString {
			b := src.bytesAt(vi)
			if err := callAcct.ReserveNow(int64(len(b))); err != nil {
				return err
			}
			c.Data = append(c.Data, b...)
		} else {
			c.Data, err = conv.appendTextAt(c.Data, src, vi, &sc.bigInt)
			if err != nil {
				return err
			}
			if err := callAcct.Add(int64(len(c.Data) - before)); err != nil {
				return err
			}
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))

		return nil
	}
}

// nestedEntry stores one (rep, def, value) record for a target row in a repeated leaf.
type nestedEntry struct {
	rep    uint8
	def    uint8
	valIdx int32 // index into nestedLeafStream.valOffs, or -1 if null/absent
}

type nestedLeafStream struct {
	leaf     *Leaf
	isMapKey bool
	entries  []nestedEntry
	valData  []byte
	valOffs  []uint32 // length = numValues + 1
	rowSeen  []bool
	rowStart []int
	rowEnd   []int

	// Cursor state during variant assembly of one target row.
	pos int
	end int
}

func (s *nestedLeafStream) setRowWindow(rowIdx int) {
	s.pos = s.rowStart[rowIdx]
	s.end = s.rowEnd[rowIdx]
}

func (s *nestedLeafStream) peek() (rep, def int, ok bool) {
	if s.pos >= s.end {
		return 0, 0, false
	}
	e := s.entries[s.pos]

	return int(e.rep), int(e.def), true
}

func (s *nestedLeafStream) next() (def int, val []byte, hasVal bool, err error) {
	if s.pos >= s.end {
		return 0, nil, false, fmt.Errorf("%w: nested column %s ended early", ErrCorruptPage, s.leaf.Name)
	}
	e := s.entries[s.pos]
	s.pos++
	if e.valIdx < 0 {
		return int(e.def), nil, false, nil
	}
	off0 := s.valOffs[e.valIdx]
	off1 := s.valOffs[e.valIdx+1]

	return int(e.def), s.valData[off0:off1], true, nil
}

func consumeNestedPage(
	sc *DecodeScratch,
	lp *leafPlan,
	loc lxidx.PageLocation,
	reps, defs []byte,
	numValues, present int,
	srcRaw *rawPage,
	idx []int32,
	rgRows []uint32,
	callAcct *mem.Account,
) error {
	if len(reps) != numValues {
		return fmt.Errorf("%w: missing repetition levels for repeated leaf %d", ErrCorruptPage, lp.leaf.ColIdx)
	}
	leaf := lp.leaf
	st := lp.stream
	if len(st.valOffs) == 0 {
		st.valOffs = append(st.valOffs, 0)
	}
	maxDef := uint8(leaf.MaxDefLevel)
	conv := &leaf.Conv

	// Determine how entry 0 of this page aligns with row numbering.
	skipLeadingSpan := false
	isContPage := loc.Flags&lxidx.FlagRowSpanPrev != 0
	if isContPage {
		if lp.hasActiveRow && lp.prevPageEnd == loc.ByteOffset {
			// Immediately following the previous page: continue active row if reps[0] > 0.
			if reps[0] == 0 {
				lp.curRow++
			}
		} else {
			// Pre-resolved PageDir skipped the preceding page because the caller
			// does not need the split continuing row. Ensure no target row asks for it.
			if lp.rowCursor < len(rgRows) && rgRows[lp.rowCursor] <= loc.FirstRowInRG {
				return fmt.Errorf("%w: missing preceding page for FlagRowSpanPrev row %d", ErrCorruptPage, rgRows[lp.rowCursor])
			}
			if reps[0] > 0 {
				skipLeadingSpan = true
			} else {
				lp.curRow = loc.FirstRowInRG + 1
				lp.hasActiveRow = true
			}
		}
	} else {
		if reps[0] != 0 {
			return fmt.Errorf("%w: page without FlagRowSpanPrev starts with rep=%d", ErrCorruptPage, reps[0])
		}
		lp.curRow = loc.FirstRowInRG
		lp.hasActiveRow = true
	}

	vpos := 0
	activeTarget := -1 // index in rgRows if curRow is currently selected

	advanceTarget := func(row uint32) {
		for lp.rowCursor < len(rgRows) && rgRows[lp.rowCursor] < row {
			lp.rowCursor++
		}
		if lp.rowCursor < len(rgRows) && rgRows[lp.rowCursor] == row {
			activeTarget = lp.rowCursor
			if !st.rowSeen[activeTarget] {
				st.rowSeen[activeTarget] = true
				st.rowStart[activeTarget] = len(st.entries)
				st.rowEnd[activeTarget] = len(st.entries)
			}
		} else {
			activeTarget = -1
		}
	}

	if !skipLeadingSpan {
		advanceTarget(lp.curRow)
	}

	for i := range numValues {
		rep := reps[i]
		def := maxDef
		if defs != nil {
			def = defs[i]
		}
		hasVal := def == maxDef

		if skipLeadingSpan {
			if rep > 0 {
				if hasVal {
					vpos++
				}

				continue
			}
			skipLeadingSpan = false
			lp.curRow = loc.FirstRowInRG + 1
			lp.hasActiveRow = true
			advanceTarget(lp.curRow)
		} else if i > 0 && rep == 0 {
			lp.curRow++
			advanceTarget(lp.curRow)
		}

		if activeTarget >= 0 {
			valIdx := int32(-1)
			if hasVal {
				if vpos >= present {
					return fmt.Errorf("%w: nested leaf value index %d >= present %d", ErrCorruptPage, vpos, present)
				}
				vi := vpos
				if idx != nil {
					vi = int(idx[vpos])
				}
				before := len(st.valData)
				if st.isMapKey {
					var err error
					st.valData, err = conv.appendKeyAt(st.valData, srcRaw, vi, &sc.bigInt)
					if err != nil {
						return err
					}
				} else {
					var err error
					st.valData, sc.textBuf, err = conv.appendVariantAt(st.valData, srcRaw, vi, &sc.bigInt, sc.textBuf)
					if err != nil {
						return err
					}
				}
				if err := callAcct.Add(int64(len(st.valData)-before) + 12); err != nil {
					return err
				}
				valIdx = int32(len(st.valOffs) - 1)
				st.valOffs = append(st.valOffs, uint32(len(st.valData)))
			} else if err := callAcct.Add(8); err != nil {
				return err
			}
			st.entries = append(st.entries, nestedEntry{
				rep:    rep,
				def:    def,
				valIdx: valIdx,
			})
			st.rowEnd[activeTarget] = len(st.entries)
			// Mirror duplicate consecutive target rows if rgRows contains duplicates.
			for dup := activeTarget + 1; dup < len(rgRows) && rgRows[dup] == lp.curRow; dup++ {
				st.rowSeen[dup] = true
				st.rowStart[dup] = st.rowStart[activeTarget]
				st.rowEnd[dup] = st.rowEnd[activeTarget]
			}
		}

		if hasVal {
			vpos++
		}
	}

	// Advance lp.rowCursor past any duplicate entries of lp.curRow if the next page
	// won't continue lp.curRow; safe to leave at activeTarget if continuing.
	lp.prevPageEnd = loc.ByteOffset + uint64(loc.TotalPageBytes)

	return nil
}

func assembleNestedTarget(t *decodeTarget, rows int, sc *DecodeScratch, callAcct *mem.Account) error {
	c := t.outCol
	t.leafByColIdx = make(map[uint32]*nestedLeafStream, len(t.leaves))
	for _, lp := range t.leaves {
		t.leafByColIdx[lp.leaf.ColIdx] = lp.stream
	}

	for rIdx := range rows {
		for _, lp := range t.leaves {
			lp.stream.setRowWindow(rIdx)
		}
		var present bool
		var err error
		sc.varBuf, present, err = appendNestedNode(sc.varBuf[:0], t.topNode, t.leafByColIdx, sc)
		if err != nil {
			return err
		}
		if !present {
			markNullRow(t, rIdx)
			c.Offsets = append(c.Offsets, uint32(len(c.Data)))

			continue
		}
		if err := callAcct.Add(int64(len(sc.varBuf))); err != nil {
			return err
		}
		markValidRow(t, rIdx)
		c.Data = append(c.Data, sc.varBuf...)
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))
	}

	return nil
}

func skipNestedNode(n *Node, streams map[uint32]*nestedLeafStream) error {
	for _, lf := range n.Leaves {
		st := streams[lf.ColIdx]
		if _, _, _, err := st.next(); err != nil {
			return err
		}
	}

	return nil
}

func appendNestedNode(dst []byte, n *Node, streams map[uint32]*nestedLeafStream, sc *DecodeScratch) ([]byte, bool, error) {
	if n.Shape == ShapeLeaf {
		st := streams[n.Leaf.ColIdx]
		_, val, hasVal, err := st.next()
		if err != nil || !hasVal {
			return dst, false, err
		}

		return append(dst, val...), true, nil
	}

	first := streams[n.First.ColIdx]
	_, def, ok := first.peek()
	if !ok {
		return dst, false, fmt.Errorf("%w: nested column %s ends prematurely", ErrCorruptPage, n.Name)
	}
	if def < n.Defined {
		return dst, false, skipNestedNode(n, streams)
	}

	switch n.Shape {
	case ShapeStruct:
		dst, mark := variant.BeginObject(dst)
		for _, child := range n.Children {
			at := len(dst)
			dst = variant.AppendKeyStr(dst, child.Name)
			var present bool
			var err error
			if dst, present, err = appendNestedNode(dst, child, streams, sc); err != nil {
				return dst, false, err
			}
			if !present {
				dst = dst[:at]
			}
		}

		return variant.End(dst, mark), true, nil

	case ShapeList:
		dst, mark := variant.BeginArray(dst)
		if def < n.Elem {
			return variant.End(dst, mark), true, skipNestedNode(n, streams)
		}
		elem := n.Children[0]
		for {
			var present bool
			var err error
			if dst, present, err = appendNestedNode(dst, elem, streams, sc); err != nil {
				return dst, false, err
			}
			if !present {
				dst = variant.AppendNull(dst)
			}
			rep, _, more := first.peek()
			if !more || rep < n.Rep {
				return variant.End(dst, mark), true, nil
			}
		}

	case ShapeMap:
		dst, mark := variant.BeginObject(dst)
		if def < n.Elem {
			return variant.End(dst, mark), true, skipNestedNode(n, streams)
		}
		keyNode, valNode := n.Children[0], n.Children[1]
		kc := streams[keyNode.Leaf.ColIdx]
		type mapEntry struct {
			key     []byte
			val     []byte
			present bool
		}
		var entries []mapEntry
		var keyBuf, valBuf []byte
		var keyIdx map[string]int
		for {
			_, keyBytes, hasKey, err := kc.next()
			if err != nil {
				return dst, false, err
			}
			if hasKey {
				vStart := len(valBuf)
				var present bool
				valBuf, present, err = appendNestedNode(valBuf, valNode, streams, sc)
				if err != nil {
					return dst, false, err
				}
				var valSlice []byte
				if present {
					valSlice = valBuf[vStart:]
				} else {
					valBuf = valBuf[:vStart]
				}
				slot := -1
				if keyIdx != nil {
					if idx, ok := keyIdx[string(keyBytes)]; ok {
						slot = idx
					}
				} else {
					for i := range entries {
						if bytes.Equal(entries[i].key, keyBytes) {
							slot = i
							break
						}
					}
				}
				if slot >= 0 {
					entries[slot].val = valSlice
					entries[slot].present = present
				} else {
					kStart := len(keyBuf)
					keyBuf = append(keyBuf, keyBytes...)
					kSlice := keyBuf[kStart:]
					slot = len(entries)
					entries = append(entries, mapEntry{key: kSlice, val: valSlice, present: present})
					if keyIdx != nil {
						keyIdx[string(kSlice)] = slot
					} else if len(entries) > 16 {
						keyIdx = make(map[string]int, len(entries)*2)
						for i := range entries {
							keyIdx[string(entries[i].key)] = i
						}
					}
				}
			} else if err := skipNestedNode(valNode, streams); err != nil {
				return dst, false, err
			}
			rep, _, more := first.peek()
			if !more || rep < n.Rep {
				for i := range entries {
					if !entries[i].present {
						continue
					}
					dst = variant.AppendKey(dst, entries[i].key)
					dst = append(dst, entries[i].val...)
				}
				return variant.End(dst, mark), true, nil
			}
		}
	}

	return dst, false, fmt.Errorf("%w: unknown schema shape %d", ErrCorruptPage, n.Shape)
}

func countByteEqual(b []byte, target uint8) int {
	var sep [1]byte
	sep[0] = target

	return bytes.Count(b, sep[:])
}
