package exec

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// LakeBatch is one decoded virtual-block batch delivered by a LakeSource into
// pkg/colstore/exec without touching the native *colstore.Snapshot path.
type LakeBatch struct {
	Rows    int
	Times   []int64
	Columns map[string]*vec.Column
	Tier    uint8 // 0, 1, or 2
}

// LakeStream yields decoded virtual-block batches until exhausted (returning
// false, nil).
type LakeStream interface {
	Next(ctx context.Context, dst *LakeBatch) (bool, error)
	Close() error
}

// LakeTier0Outcome holds exact metadata-only counts settled in Tier 0 (0
// Parquet GETs) for all or a subset of lake splits. When combined with a
// non-nil LakeStream, RunLake merges Tier 0 counts with Tier 1/2 streamed
// batches in the same aggregation state.
type LakeTier0Outcome struct {
	Handled            bool
	TotalCount         uint64
	StringCounts       map[string]uint64
	NullCount          uint64
	TimeCounts         map[int64]uint64
	Blocks             int64
	CountedByIndex     int64
	CountedByTime      int64
	CountedByDirectory int64
	RowsMatched        int64
}

// LakePlan describes the compiled plan requirements handed to a LakeSource so
// it can plan Tier 0 metadata shortcuts, Stage 1 filter fetches, and Stage 2
// late-materialized projection fetches.
type LakePlan struct {
	Plan        Node
	Filter      *Expr
	MinTime     int64
	MaxTime     int64
	TimedOnly   bool
	FilterCols  []string
	ProjectCols []string
	AllCols     bool
	CountOnly   bool
	SingleGroup bool
	GroupCol    string
	TimeGroupOp Op
	TimeGranule int64
	Limit       int
}

// LakeSource plugs external S3 Parquet and Apache Iceberg lakes into
// pkg/colstore/exec without modifying the local *colstore.Snapshot mmap path.
type LakeSource interface {
	OpenStream(ctx context.Context, plan LakePlan, opts Options) (LakeStream, *LakeTier0Outcome, error)
}

// LakeSchemaProvider is an optional interface implemented by a LakeSource that
// can enumerate the union of column names in the lake for Project.Rest expansion.
type LakeSchemaProvider interface {
	LakeColumns(ctx context.Context) ([]string, error)
}

// LakeParallelSource is an optional extension implemented by a LakeSource that
// dispatches independent lake splits across up to workers goroutines directly,
// invoking fn(slot, batch) with per-slot LakeBatch buffers.
type LakeParallelSource interface {
	RunParallel(
		ctx context.Context,
		plan LakePlan,
		opts Options,
		workers int,
		fn func(slot int, batch *LakeBatch) error,
	) (*LakeTier0Outcome, error)
}

func runLake(ctx context.Context, src LakeSource, plan Node, opts Options) (*Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if src == nil {
		return nil, unsupported("nil lake source")
	}

	// Expand Project.Rest into explicit columns using the lake schema so
	// RunLake avoids *colstore.Snapshot place-based row lookups while
	// preserving Stage 2 late materialization.
	expandedPlan, expandedRest, err := expandLakeRestProject(ctx, src, plan)
	if err != nil {
		return nil, err
	}
	plan = expandedPlan

	q, err := compileContext(ctx, nil, plan)
	if err != nil {
		return nil, err
	}
	if q.located != nil || q.final != nil || q.rest {
		return nil, unsupported("lake execution does not support part-placed row lookups")
	}
	// Disable part-level time-ordered dedup skip; sink handles Dedup over batches.
	q.dedup = nil
	q.rowTop = nil
	q.least = nil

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
	partBits := partitionBitsFor(n, memStage)
	if store != nil {
		partBits = spillPartitionBits(n)
	}

	op := q.memOp()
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
		scanText: opts.ScanText,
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
	defer x.release()

	lp := buildLakePlan(plan, q, expandedRest)

	var (
		tier0       *LakeTier0Outcome
		blocksTotal atomic.Int64
		scanErr     error
	)

	if ps, ok := src.(LakeParallelSource); ok && n > 1 {
		tier0, scanErr = ps.RunParallel(ctx, lp, opts, n, func(slot int, batch *LakeBatch) error {
			if slot < 0 || slot >= len(x.workers) {
				slot = 0
			}
			seq := blocksTotal.Add(1)

			return x.lakeBlock(slot, seq, batch)
		})
		if scanErr != nil && !errors.Is(scanErr, errEnough) {
			return nil, budget.Check(scanErr)
		}
	} else {
		var stream LakeStream
		stream, tier0, err = src.OpenStream(ctx, lp, opts)
		if err != nil {
			return nil, budget.Check(err)
		}
		if stream != nil {
			defer func() { _ = stream.Close() }()
			var batch LakeBatch
			for {
				if err := x.check(); err != nil {
					return nil, budget.Check(err)
				}
				ok, nerr := stream.Next(ctx, &batch)
				if nerr != nil {
					return nil, budget.Check(nerr)
				}
				if !ok {
					break
				}
				if batch.Rows == 0 {
					continue
				}
				seq := blocksTotal.Add(1)
				if berr := x.lakeBlock(0, seq, &batch); berr != nil {
					if errors.Is(berr, errEnough) {
						scanErr = errEnough

						break
					}

					return nil, budget.Check(berr)
				}
			}
		}
	}

	if err := budget.Err(); err != nil {
		return nil, err
	}

	if tier0 != nil && tier0.Handled {
		if err := x.applyLakeTier0(tier0, lp); err != nil {
			return nil, budget.Check(err)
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
	res.HasMore = x.hasMore

	res.Stats = Stats{
		Blocks:       blocksTotal.Load(),
		HeldBytes:    x.held(),
		SpilledBytes: x.spilledBytes.Load(),
	}
	if tier0 != nil && tier0.Handled {
		res.Stats.Blocks += tier0.Blocks
		res.Stats.CountedByIndex += tier0.CountedByIndex
		res.Stats.CountedByTime += tier0.CountedByTime
		res.Stats.CountedByDirectory += tier0.CountedByDirectory
	}
	for _, w := range active {
		res.MatchedAll = res.MatchedAll && !w.partialCount
		res.Stats.BlocksMatched += w.blocks
		res.Stats.RowsMatched += w.matched
		res.Stats.CountedByDirectory += w.byDirectory
		res.Stats.CountedByTime += w.byTime
	}

	return res, nil
}

func buildLakePlan(plan Node, q *query, expandedRest bool) LakePlan {
	scan := findScanNode(plan)
	var filter *Expr
	if scan != nil {
		filter = scan.Filter
	}
	minT, maxT := q.minT, q.maxT
	if !q.timed {
		minT, maxT = scanTimeBounds(plan)
	}

	filterCols := make([]string, 0, q.filtered)
	for i := range q.filtered {
		filterCols = append(filterCols, q.paths[i])
	}
	projectCols := make([]string, 0, len(q.paths)-q.filtered)
	for i := q.filtered; i < len(q.paths); i++ {
		projectCols = append(projectCols, q.paths[i])
	}

	lp := LakePlan{
		Plan:        plan,
		Filter:      filter,
		MinTime:     minT,
		MaxTime:     maxT,
		TimedOnly:   q.timed,
		FilterCols:  filterCols,
		ProjectCols: projectCols,
		AllCols:     expandedRest || exprHasMatchAny(filter),
	}

	if q.agg != nil && q.agg.rowsOnly && q.agg.chart == nil {
		lp.CountOnly = true
		switch len(q.agg.keys) {
		case 0:
			lp.SingleGroup = true
		case 1:
			k := q.agg.keys[0]
			if k.op == OpColumn && (k.kind == KindAny || k.kind == vec.KindString) && q.paths[k.path] != part.TimePath {
				lp.GroupCol = q.paths[k.path]
			} else if len(q.timeKeys) == 1 && q.timeKeys[0].op != 0 {
				lp.TimeGroupOp = q.timeKeys[0].op
				lp.TimeGranule = q.timeKeys[0].granule
			}
		}
	}
	if q.agg == nil && q.limit > 0 && len(q.order) == 0 {
		lp.Limit = q.limit
	}

	return lp
}

func exprHasMatchAny(e *Expr) bool {
	if e == nil {
		return false
	}
	if e.Op == OpMatchAny {
		return true
	}
	for _, a := range e.Args {
		if exprHasMatchAny(a) {
			return true
		}
	}

	return false
}

// expandLakeRestProject replaces Project{Rest: true} above a Scan with explicit
// columns discovered from LakeSchemaProvider so RunLake can run without
// part-based row locations.
func expandLakeRestProject(ctx context.Context, src LakeSource, plan Node) (Node, bool, error) {
	sp, hasSchema := src.(LakeSchemaProvider)
	var prj *Project
	var srt *Sort
	cur := plan
	if s, ok := cur.(*Sort); ok {
		srt = s
		cur = s.Input
	}
	if p, ok := cur.(*Project); ok {
		prj = p
	}
	if prj == nil || !prj.Rest {
		return plan, false, nil
	}
	if _, isScan := prj.Input.(*Scan); !isScan {
		return plan, false, nil
	}
	if !hasSchema {
		return plan, false, nil
	}
	allCols, err := sp.LakeColumns(ctx)
	if err != nil {
		return nil, false, err
	}
	scan := prj.Input.(*Scan)
	seen := make(map[string]struct{}, len(prj.Exprs)+len(prj.Except))
	for _, ex := range prj.Exprs {
		seen[ex.Name] = struct{}{}
	}
	for _, ex := range prj.Except {
		seen[ex] = struct{}{}
	}

	exprs := make([]Named, 0, len(prj.Exprs)+len(allCols))
	exprs = append(exprs, prj.Exprs...)
	sorted := slices.Clone(allCols)
	slices.Sort(sorted)
	for _, name := range sorted {
		if _, dup := seen[name]; dup {
			continue
		}
		if len(scan.Hidden) > 0 && scan.Hidden.Hides(name) {
			continue
		}
		if len(prj.Under) > 0 {
			underOK := false
			for _, u := range prj.Under {
				if name == u || (len(name) > len(u) && name[len(u)] == '.' && name[:len(u)] == u) {
					underOK = true

					break
				}
			}
			if !underOK {
				continue
			}
		}
		seen[name] = struct{}{}
		exprs = append(exprs, Named{Name: name, Expr: ColumnExpr(name, KindAny)})
	}
	if len(exprs) == 0 {
		exprs = append(exprs, Named{Name: part.TimePath, Expr: ColumnExpr(part.TimePath, vec.KindInt)})
	}

	newPrj := &Project{
		Input: prj.Input,
		Exprs: exprs,
	}
	if srt != nil {
		copied := *srt
		copied.Input = newPrj

		return &copied, true, nil
	}

	return newPrj, true, nil
}

// ColumnExpr constructs an OpColumn expression node.
func ColumnExpr(path string, kind vec.Kind) *Expr {
	return &Expr{Op: OpColumn, Path: path, Kind: kind}
}

func (x *execution) applyLakeTier0(t0 *LakeTier0Outcome, lp LakePlan) error {
	if x.q.agg == nil {
		return nil
	}
	w := x.workers[0]
	if w == nil {
		w = newWorker(x)
		x.workers[0] = w
	}
	a := &w.agg
	w.blocks += t0.Blocks
	w.matched += t0.RowsMatched

	switch {
	case lp.SingleGroup:
		if a.plan.rows >= 0 {
			a.words[a.plan.rows] += int64(t0.TotalCount)
		}
	case lp.GroupCol != "":
		for k, cnt := range t0.StringCounts {
			if cnt == 0 {
				continue
			}
			a.s.key = appendKeyBytes(a.s.key[:0], tagString, []byte(k), true)
			a.addRows(a.s.key, cnt)
		}
		if t0.NullCount != 0 && (a.plan.chart == nil || a.plan.chart.UseNull) {
			a.s.key = append(a.s.key[:0], tagNull)
			a.addRows(a.s.key, t0.NullCount)
		}
	case lp.TimeGroupOp != 0:
		for bucket, cnt := range t0.TimeCounts {
			if cnt == 0 {
				continue
			}
			a.s.key = appendKeyInt(a.s.key[:0], bucket)
			a.addRows(a.s.key, cnt)
		}
	}

	return nil
}

type lakeWorkerState struct {
	shared colstore.SharedBlock
	batch  *LakeBatch
	refs   []part.ColumnRef
}

// openLakeBatch binds an in-memory LakeBatch onto worker w using the existing
// shared-block path (w.shared != nil && w.q.ordered == nil), copying only
// vec.Column headers with zero value copies.
func (w *worker) openLakeBatch(batch *LakeBatch) {
	if w.lake == nil {
		w.lake = &lakeWorkerState{}
	}
	ls := w.lake
	w.p = nil
	w.b = nil
	w.ext = nil
	w.early = 0
	w.filtered = 0
	w.afterLead = 0
	w.wants = w.wants[:0]
	w.wantAt = w.wantAt[:0]
	ls.shared.Rows = batch.Rows
	w.shared = &ls.shared
	ls.batch = batch
	w.rows = batch.Rows
	w.from = 0
	w.whole = true
	w.decoded = true
	w.fault = nil
	w.blockHasRest = false
	w.blockGen++
	w.nextSelGen++
	w.selGen = w.nextSelGen
	if cap(ls.refs) < len(w.state) {
		ls.refs = make([]part.ColumnRef, len(w.state))
	} else {
		ls.refs = ls.refs[:len(w.state)]
	}
	for s := range w.state {
		w.state[s] = slotAbsent
		w.refs[s] = nil
	}

	setCol := func(s int, col vec.Column) {
		cnt := col.Rows
		if col.Valid != nil {
			cnt = col.Valid.Count()
		}
		if cnt == 0 {
			return
		}
		w.cols[s] = col
		ls.refs[s] = part.ColumnRef{
			Kind:     col.Kind,
			Count:    cnt,
			MinInt:   math.MinInt64,
			MaxInt:   math.MaxInt64,
			MinFloat: math.Inf(-1),
			MaxFloat: math.Inf(1),
		}
		w.refs[s] = &ls.refs[s]
		w.state[s] = slotDecoded
	}

	for i, name := range w.q.paths {
		if name == part.TimePath && len(batch.Times) == batch.Rows {
			s := i*kindSlots + int(vec.KindInt) - 1
			setCol(s, vec.Column{
				Kind:   vec.KindInt,
				Layout: vec.Flat,
				Rows:   batch.Rows,
				Ints:   batch.Times,
			})

			continue
		}
		col := batch.Columns[name]
		if col == nil || col.Rows != batch.Rows {
			continue
		}
		if col.Kind < vec.KindBool || col.Kind > vec.KindVariant {
			continue
		}
		s := i*kindSlots + int(col.Kind) - 1
		setCol(s, *col)
	}
}

func (x *execution) lakeBlock(slot int, blockSeq int64, batch *LakeBatch) error {
	if err := x.check(); err != nil {
		return err
	}
	if batch == nil || batch.Rows <= 0 {
		return nil
	}
	w := x.workers[slot]
	if w == nil {
		w = newWorker(x)
		x.workers[slot] = w
	}
	w.place = blockSeq << 16
	w.openLakeBatch(batch)
	q := x.q

	if q.fusedDC != nil {
		return x.fusedDCBlock(w)
	}

	count, idx := w.rows, []uint32(nil)
	if q.filter != nil {
		v, _, err := w.evalBlock()
		if err != nil {
			return err
		}
		switch s := &w.sels[0]; {
		case v == none:
			return nil
		case v == all:
		default:
			idx = w.toIndexes(s)
			count = len(idx)
		}
		if count == 0 {
			return nil
		}
		if count == w.rows {
			idx = nil
		}
	}

	w.blocks++
	w.matched += int64(count)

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

// evalAnyLake evaluates an OpMatchAny predicate across all columns of an open
// LakeBatch (excluding _time and q.excluded).
func (w *worker) evalAnyLake(p *pred, depth int) (verdict, error) {
	if w.lake == nil || w.lake.batch == nil || len(w.lake.batch.Columns) == 0 {
		return none, nil
	}
	batch := w.lake.batch
	m := w.mask(depth)
	clear(m)
	hit := false
	whole := float64(p.number)

	for name, col := range batch.Columns {
		if col == nil || col.Rows != w.rows || name == part.TimePath {
			continue
		}
		if len(w.q.excluded) > 0 && w.q.excluded.Hides(name) {
			continue
		}
		switch col.Kind {
		case vec.KindString:
			for r := range w.rows {
				if m[r] != 0 || !col.IsValid(r) {
					continue
				}
				if w.holds(p, false, col.Bytes(r)) {
					m[r], hit = 0xFF, true
				}
			}
		case vec.KindVariant:
			for r := range w.rows {
				if m[r] != 0 || !col.IsValid(r) {
					continue
				}
				if w.holds(p, true, col.Bytes(r)) {
					m[r], hit = 0xFF, true
				}
			}
		case vec.KindInt:
			if !p.numbered {
				continue
			}
			for r := range w.rows {
				if m[r] != 0 || !col.IsValid(r) {
					continue
				}
				if v := col.Int(r); v == p.number || v == -p.number {
					m[r], hit = 0xFF, true
				}
			}
		case vec.KindFloat:
			if !p.numbered {
				continue
			}
			for r := range w.rows {
				if m[r] != 0 || !col.IsValid(r) {
					continue
				}
				if math.Trunc(math.Abs(col.Float(r))) == whole {
					m[r], hit = 0xFF, true
				}
			}
		}
	}

	if !hit {
		return none, nil
	}
	allMatched := true
	for r := range w.rows {
		if m[r] == 0 {
			allMatched = false

			break
		}
	}
	if allMatched {
		return all, nil
	}

	return some, nil
}
