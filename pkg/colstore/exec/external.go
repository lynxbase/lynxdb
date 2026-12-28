package exec

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// extSharedSentinel is assigned to worker.shared during external batch
// execution so existing w.shared != nil fast-path guards route through
// sharedColumn -> extColumn without adding branches to the local mmap path.
var extSharedSentinel colstore.SharedBlock

// extWorkerState holds per-worker state used exclusively by RunExternal and
// EachExternal. Kept behind a single pointer on worker so local mmap workers
// pay zero struct bloat or GC pointer-scan overhead.
type extWorkerState struct {
	batch    *ExternalBatch
	timeCol  vec.Column
	verdicts map[extVerdictKey]*extVerdict
	coded    extCodedState
}

func (e *extWorkerState) release() {
	e.coded.release()
	e.batch = nil
	e.verdicts = nil
}

// ExternalBatch is a decoded batch of up to 65,536 rows from an external
// Parquet or Iceberg row group, already projected and late-materialized.
type ExternalBatch struct {
	Rows         int
	Times        []int64      // _time in unix nanoseconds
	Cols         []vec.Column // indexed by query path slot; Layout is Flat, Const, or Dict
	DictUnsorted []bool       // true for Parquet RLE_DICTIONARY (insertion-ordered entries)
	ChunkDictID  []uint64     // stable per-(fileID, rowGroup, colIdx) ID for verdict caching
	Sel          selection    // pre-evaluated selection from late materialization / delete bitmap
	// PreFiltered is true when Stage 1 late materialization already evaluated
	// the scan filter (and any delete bitmap) so RunExternal skips re-running
	// q.filter on this batch.
	PreFiltered bool
	// RowGroupID uniquely identifies the source (fileID, rowGroup) for
	// per-row-group dense dictionary code aggregation.
	RowGroupID uint64
}

// SetSelectionBits configures a bitmap pre-selection on b (e.g. from a delete
// bitmap or Stage 1 filter).
func (b *ExternalBatch) SetSelectionBits(bits vec.Bitmap) {
	b.Sel = selection{kind: selBits, bits: bits}
}

// SetSelectionList configures an ascending row-index pre-selection on b.
func (b *ExternalBatch) SetSelectionList(rows []uint32) {
	b.Sel = selection{kind: selList, list: rows}
}

// SetSelectionMask configures a 0x00/0xFF byte-mask pre-selection on b.
func (b *ExternalBatch) SetSelectionMask(mask []uint8) {
	b.Sel = selection{kind: selMask, mask: mask}
}

// ClearSelection resets b's pre-selection so every row [0, Rows) is active.
func (b *ExternalBatch) ClearSelection() {
	b.Sel = selection{}
}

// HasSelection reports whether b carries a pre-evaluated selection.
func (b *ExternalBatch) HasSelection() bool {
	return len(b.Sel.mask) > 0 || len(b.Sel.list) > 0 || len(b.Sel.bits) > 0
}

func (b *ExternalBatch) isDictUnsorted(path int) bool {
	return path >= 0 && path < len(b.DictUnsorted) && b.DictUnsorted[path]
}

func (b *ExternalBatch) chunkDictID(path int) uint64 {
	if path >= 0 && path < len(b.ChunkDictID) {
		return b.ChunkDictID[path]
	}

	return 0
}

// ExternalScanReq describes the columns, filter, time bounds, and concurrency
// requested by RunExternal or EachExternal.
type ExternalScanReq struct {
	// Paths are the query path slots; ExternalBatch.Cols[i] corresponds to Paths[i].
	Paths []string
	// FilterCount is the number of leading Paths referenced by the scan filter.
	// Columns at indices [0, FilterCount) are Stage 1 filter columns; columns at
	// [FilterCount, len(Paths)) are Stage 2 late-materialized payload columns.
	FilterCount int
	// Values marks per path whether full values are needed (vs presence-only).
	Values []bool
	// Filter is the compiled scan filter expression for metadata/stats/Bloom/page
	// pruning. May be nil for unfiltered scans.
	Filter *Expr
	// MinTime and MaxTime carry inclusive _time bounds (unix nanoseconds) when
	// HasMinTime / HasMaxTime are set.
	MinTime    int64
	MaxTime    int64
	HasMinTime bool
	HasMaxTime bool
	// Limit is positive when an unordered scan can stop early once Limit rows
	// have been emitted.
	Limit int64
	// Workers is the target scan parallelism.
	Workers int
	// Budget tracks query memory allocations.
	Budget *mem.Budget
	// NewEvaluator creates a per-worker Stage 1 vectorized filter evaluator
	// backed by the exact compiled exec filter and shared unsorted-dict LUT cache.
	// Nil when the query has no filter.
	NewEvaluator func() *BatchFilter
}

// ExternalSource streams ExternalBatches across parallel workers.
// Dispatch happens once per 64K-row batch (never per row).
type ExternalSource interface {
	SchemaPaths() []string
	Scan(ctx context.Context, req ExternalScanReq, fn func(workerID int, batch *ExternalBatch) error) error
}

// BatchFilter evaluates a query's compiled scan filter over Stage 1 decoded
// ExternalBatches using unsorted Parquet dictionary verdict LUTs. Each
// goroutine owns its own BatchFilter instance created via ExternalScanReq.NewEvaluator.
type BatchFilter struct {
	w *worker
}

// Eval evaluates the compiled scan filter over batch.
//   - allRows == true, idx == nil: every row [0, batch.Rows) matched.
//   - allRows == false, idx == nil: zero rows matched (Stage 2 can be skipped).
//   - allRows == false, len(idx) > 0: the ascending row indices in idx matched
//     (returned slice aliases internal scratch and is valid until the next Eval call).
func (bf *BatchFilter) Eval(batch *ExternalBatch) (allRows bool, idx []uint32, err error) {
	if bf == nil || bf.w == nil || bf.w.q.filter == nil {
		return true, nil, nil
	}
	if batch.Rows == 0 {
		return false, nil, nil
	}
	w := bf.w
	w.openExternal(batch, 0)
	v, err := w.eval(w.q.filter, 0)
	if err != nil {
		return false, nil, err
	}
	switch v {
	case none:
		return false, nil, nil
	case all:
		return true, nil, nil
	default:
		out := w.toIndexes(&w.sels[0])
		if len(out) == 0 {
			return false, nil, nil
		}
		if len(out) == batch.Rows {
			return true, nil, nil
		}

		return false, out, nil
	}
}

// EvalDictOnly implements pure-dictionary page pre-filtering (ClickHouse ParquetV3
// pattern). Given a decoded dictionary page for pathIdx (as a vec.Column with
// Kind == KindString, Layout == Dict, Data/Offsets populated) and its stable
// chunkDictID, it evaluates every top-level AND conjunct targeting pathIdx once
// against the dictionary entries and caches the resulting verdict LUT under
// chunkDictID. If any conjunct matches zero dictionary entries, EvalDictOnly
// returns false so the caller skips all data pages of that column and prunes the
// row group.
func (bf *BatchFilter) EvalDictOnly(pathIdx int, dict *vec.Column, chunkDictID uint64) bool {
	if bf == nil || bf.w == nil || bf.w.q.filter == nil || dict == nil {
		return true
	}
	if dict.DictLen() == 0 {
		return bf.dictEmptyMayMatch(bf.w.q.filter, pathIdx)
	}

	return bf.evalDictConjunct(bf.w.q.filter, pathIdx, dict, chunkDictID)
}

func (bf *BatchFilter) dictEmptyMayMatch(p *pred, pathIdx int) bool {
	switch p.kind {
	case predAnd:
		for _, a := range p.args {
			if !bf.dictEmptyMayMatch(a, pathIdx) {
				return false
			}
		}

		return true
	case predStrEq, predStr:
		if p.path == pathIdx && (p.lowerFallback == nil || p.lowerASCIISafe) {
			return false
		}
	}

	return true
}

func (bf *BatchFilter) evalDictConjunct(p *pred, pathIdx int, dict *vec.Column, chunkDictID uint64) bool {
	switch p.kind {
	case predAnd:
		for _, a := range p.args {
			if !bf.evalDictConjunct(a, pathIdx, dict, chunkDictID) {
				return false
			}
		}

		return true
	case predStrEq:
		if p.path != pathIdx || (p.lowerFallback != nil && !p.lowerASCIISafe) {
			return true
		}
		ev := bf.w.extVerdictForEq(p, dict, chunkDictID)

		return ev.mode != settledNone
	case predStr:
		if p.path != pathIdx || (p.lowerFallback != nil && !p.lowerASCIISafe) {
			return true
		}
		ev := bf.w.extVerdictFor(p, dict, chunkDictID)

		return ev.mode != settledNone
	}

	return true
}

// Release frees scratch memory owned by bf.
func (bf *BatchFilter) Release() {
	if bf == nil || bf.w == nil {
		return
	}
	bf.w.release()
	bf.w = nil
}

// expandExternalProject materializes Project{Rest: true} against src.SchemaPaths()
// so external plans never depend on snapshot-backed opPlace/rest resolution.
func expandExternalProject(src ExternalSource, plan Node) Node {
	if src == nil || plan == nil {
		return plan
	}
	var srt *Sort
	n := plan
	if s, ok := n.(*Sort); ok {
		srt = s
		n = s.Input
	}
	prj, ok := n.(*Project)
	if !ok || !prj.Rest {
		return plan
	}
	// Only expand when there is no Aggregate under Project (Aggregate does not set Rest).
	scan, ok := prj.Input.(*Scan)
	if !ok {
		return plan
	}
	schemaPaths := src.SchemaPaths()
	seen := make(map[string]bool, len(prj.Exprs)+len(prj.Except))
	for _, e := range prj.Exprs {
		seen[e.Name] = true
	}
	for _, ex := range prj.Except {
		seen[ex] = true
	}
	exprs := make([]Named, len(prj.Exprs), len(prj.Exprs)+len(schemaPaths))
	copy(exprs, prj.Exprs)
	for _, path := range schemaPaths {
		if seen[path] || scan.Hidden.Hides(path) {
			continue
		}
		if len(prj.Under) > 0 && !underAnyPrefix(path, prj.Under) {
			continue
		}
		seen[path] = true
		exprs = append(exprs, Named{
			Name: path,
			Expr: &Expr{Op: OpColumn, Path: path, Kind: KindAny},
		})
	}
	if len(exprs) == 0 {
		// Empty external schema: keep _time so Project is non-empty.
		exprs = append(exprs, Named{
			Name: part.TimePath,
			Expr: &Expr{Op: OpColumn, Path: part.TimePath, Kind: vec.KindInt},
		})
	}
	newPrj := &Project{
		Input: prj.Input,
		Exprs: exprs,
		Rest:  false,
	}
	if srt != nil {
		cp := *srt
		cp.Input = newPrj

		return &cp
	}

	return newPrj
}

func underAnyPrefix(path string, prefixes []string) bool {
	for _, pref := range prefixes {
		if path == pref || (len(path) > len(pref) && path[len(pref)] == '.' && path[:len(pref)] == pref) {
			return true
		}
	}

	return false
}

func compileExternal(ctx context.Context, src ExternalSource, plan Node) (*query, *Scan, error) {
	expanded := expandExternalProject(src, plan)
	var extPaths []string
	if src != nil {
		extPaths = src.SchemaPaths()
	}
	q, err := compilePlanWithExt(ctx, nil, expanded, false, extPaths)
	if err != nil {
		return nil, nil, err
	}
	if q.located != nil {
		return nil, nil, unsupported("located aggregates on external source")
	}
	if q.dedup != nil {
		return nil, nil, unsupported("dedup on external source")
	}
	if q.rest {
		return nil, nil, unsupported("rest projection on external source")
	}

	return q, findScanNode(expanded), nil
}

// SupportsExternal reports whether plan can execute directly over an ExternalSource.
func SupportsExternal(src ExternalSource, plan Node) error {
	_, _, err := compileExternal(context.Background(), src, plan)

	return err
}

// EachExternal streams projected batches from an ExternalSource without
// aggregate or sort operators, calling fn for each non-empty batch.
func EachExternal(ctx context.Context, src ExternalSource, plan Node, opts Options, fn func(*Result) error) error {
	q, scanNode, err := compileExternal(ctx, src, plan)
	if err != nil {
		return err
	}
	if q.agg != nil || len(q.order) != 0 {
		return unsupported("streaming external scan requires no aggregate or sort")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	scanCtx, scanCancel := context.WithCancel(ctx)
	defer scanCancel()
	x := &execution{
		limits:  defaultLimits(),
		ctx:     scanCtx,
		budget:  budget,
		op:      q.memOp(),
		q:       q,
		workers: make([]*worker, n),
	}
	defer x.release()

	emitter := newEachEmitter(budget, x.op, scanCancel, opts.OnIdleFlush, opts.IdleFlushDelay, fn)
	var handed atomic.Int64

	x.streamProject = func(_ int, w *worker, count int, idx []uint32) error {
		if q.limit > 0 {
			rows := claimLimitRows(&handed, count, q.limit)
			if rows <= 0 {
				return errEnough
			}
			count = rows
			if idx != nil {
				idx = idx[:rows]
			}
		}
		if err := w.projectInto(&w.row.batch, count, idx); err != nil {
			return err
		}
		cols := make([]Column, 0, len(w.row.batch))
		for i, name := range q.names {
			if name == placeName || slices.Contains(q.hide, name) {
				continue
			}
			c := w.row.batch[i].column(name)
			c.Field = i < len(q.fields) && q.fields[i]
			cols = append(cols, c)
		}
		if err := emitter.deliver(scanCtx, &Result{Columns: cols, Rows: count, MatchedAll: true}); err != nil {
			return err
		}
		if q.limit > 0 && x.taken.Add(int64(count)) >= int64(q.limit) {
			return errEnough
		}

		return nil
	}

	req := buildExternalScanReq(x, q, scanNode, n, budget)
	var batchSeq atomic.Int64
	scanErr := src.Scan(scanCtx, req, func(workerID int, batch *ExternalBatch) error {
		return x.externalBlock(workerID, batch, batchSeq.Add(1))
	})
	idleErr := emitter.close()

	if opts.Stats != nil {
		*opts.Stats = x.collectStats(colstore.ScanStats{Blocks: batchSeq.Load()}, 0, 0, 0, "")
	}
	if idleErr != nil {
		return budget.Check(idleErr)
	}
	if scanErr != nil && !errors.Is(scanErr, errEnough) {
		return budget.Check(scanErr)
	}

	return budget.Err()
}

// EachExternalParallel streams projected batches from an ExternalSource
// concurrently across scan workers, invoking fn with each worker's stable
// workerID (0..workers-1) without serializing calls.
func EachExternalParallel(ctx context.Context, src ExternalSource, plan Node, opts Options, fn func(workerID int, res *Result) error) error {
	q, scanNode, err := compileExternal(ctx, src, plan)
	if err != nil {
		return err
	}
	if q.agg != nil || len(q.order) != 0 {
		return unsupported("streaming external scan requires no aggregate or sort")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	scanCtx, scanCancel := context.WithCancel(ctx)
	defer scanCancel()
	x := &execution{
		limits:  defaultLimits(),
		ctx:     scanCtx,
		budget:  budget,
		op:      q.memOp(),
		q:       q,
		workers: make([]*worker, n),
	}
	defer x.release()

	var handed atomic.Int64
	x.streamProject = func(workerID int, w *worker, count int, idx []uint32) error {
		if q.limit > 0 {
			rows := claimLimitRows(&handed, count, q.limit)
			if rows <= 0 {
				return errEnough
			}
			count = rows
			if idx != nil {
				idx = idx[:rows]
			}
		}
		if err := w.projectInto(&w.row.batch, count, idx); err != nil {
			return err
		}
		cols := make([]Column, 0, len(w.row.batch))
		for i, name := range q.names {
			if name == placeName || slices.Contains(q.hide, name) {
				continue
			}
			c := w.row.batch[i].column(name)
			c.Field = i < len(q.fields) && q.fields[i]
			cols = append(cols, c)
		}
		res := &Result{Columns: cols, Rows: count, MatchedAll: true}
		var charged int64
		if budget != nil {
			charged = res.RetainedBytes()
			if err := budget.Reserve(charged, x.op); err != nil {
				return err
			}
		}
		callErr := fn(workerID, res)
		if charged > 0 {
			budget.Release(charged)
		}
		if callErr != nil {
			scanCancel()
			return callErr
		}
		if q.limit > 0 && x.taken.Add(int64(count)) >= int64(q.limit) {
			return errEnough
		}
		return nil
	}

	req := buildExternalScanReq(x, q, scanNode, n, budget)
	var batchSeq atomic.Int64
	scanErr := src.Scan(scanCtx, req, func(workerID int, batch *ExternalBatch) error {
		return x.externalBlock(workerID, batch, batchSeq.Add(1))
	})

	if opts.Stats != nil {
		*opts.Stats = x.collectStats(colstore.ScanStats{Blocks: batchSeq.Load()}, 0, 0, 0, "")
	}
	if scanErr != nil && !errors.Is(scanErr, errEnough) {
		return budget.Check(scanErr)
	}

	return budget.Err()
}

// RunExternal executes plan over an ExternalSource using the vectorized
// columnar executor, returning the same *Result as Run.
func RunExternal(ctx context.Context, src ExternalSource, plan Node, opts Options) (*Result, error) {
	q, scanNode, err := compileExternal(ctx, src, plan)
	if err != nil {
		return nil, err
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	store := opts.Spill
	if store == nil {
		store = spill.StoreFrom(ctx)
	}
	queryID := spill.QueryIDFrom(ctx)
	if budget != nil && (q.agg != nil || len(q.order) > 0) {
		budget.RegisterSpillable()
		defer budget.UnregisterSpillable()
	}
	limits := defaultLimits()
	memStage := stageBudgetFor(budget)
	if limits.StageBudget == stageBudget {
		limits.StageBudget = memStage
	}
	op := q.memOp()
	partBits := partitionBitsFor(n, memStage)
	if store != nil {
		partBits = spillPartitionBits(n)
	}
	x := &execution{
		limits:   limits,
		ctx:      ctx,
		budget:   budget,
		spill:    store,
		queryID:  queryID,
		op:       op,
		q:        q,
		workers:  make([]*worker, n),
		partBits: partBits,
	}
	if q.fusedDC != nil {
		if x.fusedDC, err = newFusedDCState(q.fusedDC.vset, budget, op); err != nil {
			return nil, err
		}
	}
	if q.agg != nil && q.agg.group >= 0 {
		if err := budget.Reserve(sharedGroupBytes, op); err != nil {
			return nil, err
		}
		x.shared = &sharedGroups{}
	}
	if q.agg != nil && len(q.agg.keys) > 1 {
		x.others = newOtherGroups(budget, op)
	}
	if q.byTime != 0 {
		rank := q.limit
		if opts.PageRows > 0 && opts.PageRows == q.limit-1 {
			rank, x.pageRows = opts.PageRows, opts.PageRows
		}
		x.first = newFirstTimes(rank, q.byTime < 0)
		x.first.waitExtra = x.pageRows > 0
	}
	defer x.release()

	var scanErr error
	if q.agg == nil || !q.agg.chartDrop {
		req := buildExternalScanReq(x, q, scanNode, n, budget)
		var batchSeq atomic.Int64
		scanErr = src.Scan(ctx, req, func(workerID int, batch *ExternalBatch) error {
			return x.externalBlock(workerID, batch, batchSeq.Add(1))
		})
		if scanErr != nil && !errors.Is(scanErr, errEnough) {
			return nil, budget.Check(scanErr)
		}
		if err := budget.Err(); err != nil {
			return nil, err
		}
	}

	active := x.workers[:0:0]
	for _, w := range x.workers {
		if w != nil {
			active = append(active, w)
		}
	}
	var sinks []*sink
	if q.agg != nil {
		if sinks, err = x.finishAggregate(active); err != nil {
			return nil, budget.Check(err)
		}
	} else {
		for _, w := range active {
			sinks = append(sinks, &w.sink)
		}
	}
	res := &Result{MatchedAll: scanErr == nil}
	if res.Columns, res.Rows, err = x.finish(nil, sinks); err != nil {
		return nil, budget.Check(err)
	}
	res.HasMore = x.hasMore || x.pageRows > 0 && x.first != nil && !x.first.waitExtra
	var blocks int64
	for _, w := range active {
		blocks += w.blocks
	}
	res.Stats = Stats{
		Blocks:       blocks,
		HeldBytes:    x.held(),
		SpilledBytes: x.spilledBytes.Load(),
	}

	return res, nil
}

func buildExternalScanReq(x *execution, q *query, scanNode *Scan, workers int, budget *mem.Budget) ExternalScanReq {
	paths := make([]string, len(q.paths))
	copy(paths, q.paths)
	values := make([]bool, len(q.values))
	copy(values, q.values)
	var filterExpr *Expr
	if scanNode != nil {
		filterExpr = scanNode.Filter
	}
	minT, maxT := scanTimeBounds(scanNode)
	req := ExternalScanReq{
		Paths:       paths,
		FilterCount: q.filtered,
		Values:      values,
		Filter:      filterExpr,
		MinTime:     minT,
		MaxTime:     maxT,
		HasMinTime:  minT > math.MinInt64,
		HasMaxTime:  maxT < math.MaxInt64,
		Workers:     workers,
		Budget:      budget,
	}
	if q.agg == nil && q.limit > 0 && len(q.order) == 0 {
		req.Limit = int64(q.limit)
	}
	if q.filter != nil {
		req.NewEvaluator = func() *BatchFilter {
			return &BatchFilter{w: newWorker(x)}
		}
	}

	return req
}

// externalBlock runs the plan's scan-side operators over one decoded
// ExternalBatch on worker slot workerID.
func (x *execution) externalBlock(workerID int, batch *ExternalBatch, seq int64) error {
	if err := x.check(); err != nil {
		return err
	}
	if batch == nil || batch.Rows <= 0 {
		return nil
	}
	if workerID < 0 || workerID >= len(x.workers) {
		workerID = 0
	}
	w := x.workers[workerID]
	if w == nil {
		w = newWorker(x)
		x.workers[workerID] = w
	}
	w.openExternal(batch, seq<<16)
	q := x.q
	if q.fusedDC != nil {
		return x.fusedDCBlock(w)
	}

	count, idx := w.rows, []uint32(nil)
	hasPreSel := batch.HasSelection()
	if hasPreSel {
		w.sels[0] = batch.Sel
		idx = w.toIndexes(&w.sels[0])
		count = len(idx)
		if count == 0 {
			return nil
		}
		if count == w.rows {
			idx = nil
		}
	}
	if q.filter != nil && !batch.PreFiltered {
		v, err := w.eval(q.filter, 0)
		if err != nil {
			return err
		}
		switch v {
		case none:
			return nil
		case all:
			// keep existing pre-selection (if any)
		default:
			if hasPreSel {
				// Intersect pre-selection (e.g. delete bitmap) with filter selection.
				w.toMask(&w.sels[0])
				m := w.sels[0].mask
				if idx != nil {
					out := w.idx2[:0]
					for _, r := range idx {
						if m[r] != 0 {
							out = append(out, r)
						}
					}
					w.idx2 = out
					idx = out
					count = len(idx)
				} else {
					idx = w.toIndexes(&w.sels[0])
					count = len(idx)
				}
			} else {
				idx = w.toIndexes(&w.sels[0])
				count = len(idx)
			}
			if count == 0 {
				return nil
			}
			if count == w.rows {
				idx = nil
			}
		}
	}

	w.blocks++
	w.matched += int64(count)
	if x.streamProject != nil {
		return x.streamProject(workerID, w, count, idx)
	}
	limited := q.agg == nil && q.limit > 0 && len(q.order) == 0
	if limited && x.taken.Load() >= int64(q.limit) {
		return errEnough
	}
	if q.agg != nil {
		return w.agg.block(count, idx)
	}
	if err := w.project(count, idx); err != nil {
		return err
	}
	if limited && x.taken.Add(int64(count)) >= int64(q.limit) {
		return errEnough
	}

	return nil
}

// openExternal points w at an ExternalBatch without touching any part.Block.
func (w *worker) openExternal(batch *ExternalBatch, place int64) {
	if w.ext == nil {
		w.ext = &extWorkerState{}
	}
	w.p = nil
	w.b = nil
	w.shared = &extSharedSentinel
	w.ext.batch = batch
	w.rows = batch.Rows
	w.from = 0
	w.whole = true
	w.place = place
	w.decoded = true
	w.fault = nil
	w.blockHasRest = false
	if len(batch.Times) >= batch.Rows {
		w.ext.timeCol = vec.Column{
			Kind:   vec.KindInt,
			Layout: vec.Flat,
			Rows:   batch.Rows,
			Ints:   batch.Times[:batch.Rows],
		}
	} else {
		w.ext.timeCol = vec.Column{}
	}
	w.blockGen++
	w.nextSelGen++
	w.selGen = w.nextSelGen
}

// extColumn returns the column of kind at query path slot path from w.ext,
// or nil when absent or of a different kind.
func (w *worker) extColumn(path int, kind vec.Kind) *vec.Column {
	if path < 0 || path >= len(w.q.paths) {
		return nil
	}
	if w.q.paths[path] == part.TimePath {
		if kind == vec.KindInt && w.ext.timeCol.Rows > 0 {
			return &w.ext.timeCol
		}
		// Allow explicit _time column in Cols if Times wasn't populated separately.
	}
	if path < len(w.ext.batch.Cols) {
		c := &w.ext.batch.Cols[path]
		if c.Kind == kind && c.Rows > 0 {
			return c
		}
	}

	return nil
}

// evalAnyExternal evaluates a full-text match across all non-excluded string
// and variant columns of w.ext.
func (w *worker) evalAnyExternal(p *pred, depth int) verdict {
	n := w.rows
	m := w.mask(depth)
	clear(m)
	anyMatch := false
	for path := range w.ext.batch.Cols {
		if path < len(w.q.paths) && w.q.excluded.Hides(w.q.paths[path]) {
			continue
		}
		c := &w.ext.batch.Cols[path]
		if c.Rows == 0 {
			continue
		}
		switch c.Kind {
		case vec.KindString:
			switch c.Layout {
			case vec.Const:
				if p.pat.Match(c.DictValue(0)) {
					if c.Valid == nil {
						return all
					}
					anyMatch = true
					for i := 0; i < n; i++ {
						if c.Valid.Get(i) {
							m[i] = 0xFF
						}
					}
				}
			case vec.Dict:
				dl := c.DictLen()
				if dl == 0 {
					continue
				}
				w.table = sized(w.table, max(dl, 256))
				tab := w.table
				clear(tab)
				w.idx = p.pat.AppendMatches(w.idx[:0], c.Offsets[:dl+1], c.Data)
				if len(w.idx) == 0 {
					continue
				}
				for _, code := range w.idx {
					tab[code] = 0xFF
				}
				anyMatch = true
				if len(c.Codes8) != 0 {
					for i := 0; i < n; i++ {
						if tab[c.Codes8[i]] != 0 && c.IsValid(i) {
							m[i] = 0xFF
						}
					}
				} else {
					for i := 0; i < n; i++ {
						if tab[c.Codes16[i]] != 0 && c.IsValid(i) {
							m[i] = 0xFF
						}
					}
				}
			default:
				w.idx = p.pat.AppendMatches(w.idx[:0], c.Offsets[:c.Rows+1], c.Data)
				for _, r := range w.idx {
					if c.IsValid(int(r)) {
						m[r] = 0xFF
						anyMatch = true
					}
				}
			}
		case vec.KindVariant:
			pm := p.pat.Matcher()
			w.anyMatcher = pm
			for i := 0; i < n; i++ {
				if m[i] != 0 || !c.IsValid(i) {
					continue
				}
				w.anyHit = false
				variant.ForEachString(c.Bytes(i), w.anyString)
				if w.anyHit {
					m[i] = 0xFF
					anyMatch = true
				}
			}
			pm.Close()
		}
	}
	if !anyMatch {
		return none
	}
	if vec.MaskCount(m) == n {
		return all
	}

	return some
}
