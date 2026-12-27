package columnar

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/timestamp"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// streamChunkRows is the maximum number of rows emitted per batch when
// streaming a materialized blocking table (sort, stats, dedup, etc.).
// It is a multiple of 64 so Result.Slice shares validity/bool bitmaps zero-copy.
const streamChunkRows = 65536

// BatchConsumer receives columnar batches as execution produces them.
// The batch is valid only until BatchConsumer returns; callers must encode
// or copy any retained bytes before returning.
type BatchConsumer func(batch *exec.Result, schema ir.Schema) error

// ParallelBatchConsumer receives columnar batches concurrently from execution
// workers, each tagged with a stable workerID in [0, workers). The batch is
// valid only until ParallelBatchConsumer returns.
type ParallelBatchConsumer func(workerID int, batch *exec.Result, schema ir.Schema) error

// StreamMeta summarizes a completed stream execution.
type StreamMeta struct {
	Rows     int64
	Stats    exec.Stats
	HasStats bool
	Warnings []string
}

// Stream executes plan over tables, invoking consume per batch as produced.
func Stream(
	ctx context.Context,
	plan *ir.Plan,
	tables Tables,
	opts Options,
	consume BatchConsumer,
) (StreamMeta, error) {
	return runStream(ctx, plan, tables, opts, consume, nil)
}

// StreamParallel executes plan over tables, invoking consume concurrently from
// scan workers whenever the plan supports parallel columnar streaming. Blocking
// unordered plans fan out zero-copy table chunks across workers; ordered plans
// and row-pipeline fallbacks invoke consume sequentially on worker 0.
func StreamParallel(
	ctx context.Context,
	plan *ir.Plan,
	tables Tables,
	opts Options,
	consume ParallelBatchConsumer,
) (StreamMeta, error) {
	return runStream(ctx, plan, tables, opts, nil, consume)
}

func runStream(
	ctx context.Context,
	plan *ir.Plan,
	tables Tables,
	opts Options,
	consume BatchConsumer,
	parallel ParallelBatchConsumer,
) (StreamMeta, error) {
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	if opts.OnUnavailable == colstore.OnUnavailablePartial && colstore.SkippedS3TrackerFrom(ctx) == nil {
		ctx = colstore.WithSkippedS3Tracker(ctx, colstore.NewSkippedS3Tracker(colstore.OnUnavailablePartial))
	}
	budget := mem.BudgetFrom(ctx)
	r := &run{
		ctx:       ctx,
		budget:    budget,
		acct:      mem.NewAccount(budget, "query"),
		tables:    tables,
		opts:      opts,
		streaming: true,
	}
	defer r.release()

	planRoot, hasSystem := bindSystemTables(r, plan.Root)
	if plan.Optimized {
		planRoot, _ = r.optimizeWithSnapshots(planRoot)
	}
	planSchema := planRoot.Schema()
	clearSystemFields := func(batch *exec.Result) {
		if hasSystem && !planSchema.Open && batch != nil {
			for i := range batch.Columns {
				batch.Columns[i].Field = false
			}
		}
	}

	if fused, ok, err := tryFusedSemiJoinDC(r, planRoot); err != nil {
		return StreamMeta{}, budget.Check(err)
	} else if ok {
		warnings := fused.Warnings
		if unavailWarnings, unavailInc := r.unavailableWarnings(); unavailInc {
			warnings = append(warnings, unavailWarnings...)
		}
		clearSystemFields(fused.table)
		var rows int64
		if parallel != nil {
			rows, err = emitTableChunksParallel(ctx, fused.table, fused.schema, streamChunkWorkers(opts), hasTopOrder(planRoot), parallel)
		} else {
			rows, err = emitTableChunks(ctx, fused.table, fused.schema, consume)
		}
		meta := StreamMeta{Rows: rows, Warnings: warnings}
		if st, ok := fused.Stats(); ok {
			meta.Stats = st
			meta.HasStats = true
		}
		return meta, budget.Check(err)
	}

	root, warnings, err := resolved(r, planRoot)
	if err != nil {
		return StreamMeta{}, budget.Check(err)
	}
	root, lookupWarnings, err := r.resolveLookups(root, nil)
	if err != nil {
		return StreamMeta{}, budget.Check(err)
	}
	warnings = append(warnings, lookupWarnings...)
	warnings = append(warnings, r.absentFields(root)...)
	coldWarnings, _ := r.missingColdWarnings(root)
	unavailWarnings, _ := r.unavailableWarnings()
	warnings = append(warnings, r.coldWarnings...)
	warnings = append(warnings, coldWarnings...)
	warnings = append(warnings, unavailWarnings...)

	if root, err = r.push(prepareAggs(root), true); err != nil {
		return StreamMeta{}, budget.Check(err)
	}

	appendRestWarnings := func(fields []string, maxCols int) {
		if len(fields) == 0 {
			return
		}
		if maxCols <= 0 {
			maxCols = r.maxColumnsOf(r.opts.DefaultSource)
		}
		for _, field := range fields {
			msg := fmt.Sprintf("field %s resolved from _rest overflow (max_columns=%d)", field, maxCols)
			if !slices.Contains(warnings, msg) {
				warnings = append(warnings, msg)
			}
		}
	}
	for _, p := range r.ran {
		if p != nil && p.table != nil && len(p.table.RestResolved) > 0 {
			appendRestWarnings(p.table.RestResolved, p.maxColumns)
		}
	}
	appendSkippedS3 := func() {
		if tracker := colstore.SkippedS3TrackerFrom(r.ctx); tracker != nil && tracker.HasSkipped() {
			warnings = append(warnings, tracker.Warnings()...)
		}
	}

	schema := planSchema

	if scan, ok := root.(*ir.Scan); ok && len(scan.Sources) == 1 {
		if p := r.ran[scan.Sources[0].Name]; p != nil {
			// Mode 1: direct columnar streaming via exec.Each / exec.EachExternal.
			if p.plan != nil {
				var (
					st           exec.Stats
					restResolved []string
					totalRows    atomic.Int64
				)
				execOpts := exec.Options{
					ScanText:       r.opts.scanText,
					Workers:        r.opts.Workers,
					MaxWorkers:     r.opts.MaxWorkers,
					Budget:         r.budget,
					Stats:          &st,
					RestResolved:   &restResolved,
					OnStreamSchema: r.opts.OnStreamSchema,
					OnIdleFlush:    r.opts.OnIdleFlush,
				}
				if parallel != nil {
					emitParallel := func(workerID int, batch *exec.Result) error {
						if batch == nil || batch.Rows == 0 {
							return nil
						}
						clearSystemFields(batch)
						totalRows.Add(int64(batch.Rows))
						return parallel(workerID, batch, schema)
					}
					if p.ext != nil {
						err = exec.EachExternalParallel(ctx, p.ext, p.plan, execOpts, emitParallel)
					} else {
						err = exec.EachParallel(ctx, p.snap, p.plan, execOpts, emitParallel)
					}
				} else {
					emitFn := func(batch *exec.Result) error {
						if batch == nil || batch.Rows == 0 {
							return nil
						}
						clearSystemFields(batch)
						totalRows.Add(int64(batch.Rows))
						return consume(batch, schema)
					}
					if p.ext != nil {
						err = exec.EachExternal(ctx, p.ext, p.plan, execOpts, emitFn)
					} else {
						err = exec.Each(ctx, p.snap, p.plan, execOpts, emitFn)
					}
				}
				appendRestWarnings(restResolved, p.maxColumns)
				appendSkippedS3()
				return StreamMeta{
					Rows:     totalRows.Load(),
					Stats:    st,
					HasStats: true,
					Warnings: warnings,
				}, budget.Check(err)
			}
			// Mode 2: blocking columnar plan (sort, stats, dedup, etc.).
			if p.table != nil {
				clearSystemFields(p.table)
				var rows int64
				if parallel != nil {
					rows, err = emitTableChunksParallel(ctx, p.table, schema, streamChunkWorkers(opts), hasTopOrder(planRoot), parallel)
				} else {
					rows, err = emitTableChunks(ctx, p.table, schema, consume)
				}
				appendSkippedS3()
				return StreamMeta{
					Rows:     rows,
					Stats:    p.table.Stats,
					HasStats: true,
					Warnings: warnings,
				}, budget.Check(err)
			}
		}
	}

	// Mode 3: row-pipeline streaming via pipeline.Iterator.
	for at := root; len(at.Inputs()) == 1; at = at.Inputs()[0] {
		switch at.(type) {
		case *ir.Sort, *ir.TopN:
			r.opts.Workers = 1
		}
	}
	root = irplan.BindScanTime(root, opts.Now)
	iter, err := r.build(root)
	if err != nil {
		return StreamMeta{}, budget.Check(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = iter.Close()
		}
	}()
	if err := iter.Init(ctx); err != nil {
		return StreamMeta{}, budget.Check(err)
	}

	var (
		totalRows int64
		varBuf    []byte
	)
	for {
		batch, nextErr := iter.Next(ctx)
		if nextErr != nil {
			appendSkippedS3()
			return StreamMeta{Rows: totalRows, Warnings: warnings}, budget.Check(nextErr)
		}
		if batch == nil {
			break
		}
		if batch.Len == 0 {
			continue
		}
		res, batchSchema := pipelineBatchToResult(batch, schema, &varBuf)
		var charged int64
		if budget != nil {
			charged = res.RetainedBytes()
			if err := budget.Reserve(charged, "query"); err != nil {
				appendSkippedS3()
				return StreamMeta{Rows: totalRows, Warnings: warnings}, err
			}
		}
		totalRows += int64(res.Rows)
		var consumeErr error
		if parallel != nil {
			consumeErr = parallel(0, res, batchSchema)
		} else {
			consumeErr = consume(res, batchSchema)
		}
		if charged > 0 {
			budget.Release(charged)
		}
		if consumeErr != nil {
			appendSkippedS3()
			return StreamMeta{Rows: totalRows, Warnings: warnings}, budget.Check(consumeErr)
		}
	}
	closed = true
	if err := iter.Close(); err != nil {
		appendSkippedS3()
		return StreamMeta{Rows: totalRows, Warnings: warnings}, budget.Check(err)
	}

	st, hasStats := r.combinedStats(root)
	appendSkippedS3()
	return StreamMeta{
		Rows:     totalRows,
		Stats:    st,
		HasStats: hasStats,
		Warnings: warnings,
	}, nil
}

// emitTableChunks streams a completed blocking *exec.Result in zero-copy
// 65,536-row chunks through consume.
func emitTableChunks(ctx context.Context, table *exec.Result, schema ir.Schema, consume BatchConsumer) (int64, error) {
	if table == nil || table.Rows == 0 {
		return 0, nil
	}
	var total int64
	for from := 0; from < table.Rows; from += streamChunkRows {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		to := min(from+streamChunkRows, table.Rows)
		chunk := table.Slice(from, to)
		total += int64(chunk.Rows)
		if err := consume(chunk, schema); err != nil {
			return total, err
		}
	}

	return total, nil
}

func streamChunkWorkers(opts Options) int {
	n := opts.Workers
	if n <= 0 {
		n = runtime.GOMAXPROCS(0)
	}
	if opts.MaxWorkers > 0 && n > opts.MaxWorkers {
		n = opts.MaxWorkers
	}
	if n < 1 {
		n = 1
	}
	return n
}

func hasTopOrder(root ir.Node) bool {
	for n := root; n != nil; {
		switch n.(type) {
		case *ir.Sort, *ir.TopN, *ir.Reverse:
			return true
		case *ir.Project, *ir.Hide, *ir.RenameColumns, *ir.Compute, *ir.Limit:
			ins := n.Inputs()
			if len(ins) != 1 {
				return false
			}
			n = ins[0]
		default:
			return false
		}
	}
	return false
}

// emitTableChunksParallel fans out zero-copy 65,536-row chunks across workers
// when the table is unordered and spans multiple chunks, preserving sequential
// worker-0 delivery for ordered plans or single-chunk tables.
func emitTableChunksParallel(
	ctx context.Context,
	table *exec.Result,
	schema ir.Schema,
	workers int,
	ordered bool,
	consume ParallelBatchConsumer,
) (int64, error) {
	if table == nil || table.Rows == 0 {
		return 0, nil
	}
	if ordered || workers <= 1 || table.Rows <= streamChunkRows {
		return emitTableChunks(ctx, table, schema, func(batch *exec.Result, sc ir.Schema) error {
			return consume(0, batch, sc)
		})
	}
	numChunks := (table.Rows + streamChunkRows - 1) / streamChunkRows
	if workers > numChunks {
		workers = numChunks
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		nextChunk atomic.Int64
		total     atomic.Int64
		firstErr  error
		errOnce   sync.Once
		wg        sync.WaitGroup
	)
	wg.Add(workers)
	for wid := range workers {
		go func(workerID int) {
			defer wg.Done()
			for {
				if workCtx.Err() != nil {
					return
				}
				c := int(nextChunk.Add(1) - 1)
				if c >= numChunks {
					return
				}
				from := c * streamChunkRows
				to := min(from+streamChunkRows, table.Rows)
				chunk := table.Slice(from, to)
				if err := consume(workerID, chunk, schema); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				total.Add(int64(chunk.Rows))
			}
		}(wid)
	}
	wg.Wait()
	if firstErr != nil {
		return total.Load(), firstErr
	}
	if err := ctx.Err(); err != nil {
		return total.Load(), err
	}
	return total.Load(), nil
}

// pipelineBatchToResult converts a row-pipeline columnar batch directly into
// an *exec.Result without allocating per-row Go maps.
func pipelineBatchToResult(batch *pipeline.Batch, schema ir.Schema, varBuf *[]byte) (*exec.Result, ir.Schema) {
	n := batch.Len
	names := make([]string, 0, len(batch.Columns))
	seen := make(map[string]struct{}, len(batch.Columns))
	for _, col := range schema.Columns {
		if _, ok := batch.Columns[col.Name]; ok {
			names = append(names, col.Name)
			seen[col.Name] = struct{}{}
		}
	}
	extraStart := len(names)
	for name := range batch.Columns {
		if _, ok := seen[name]; !ok {
			names = append(names, name)
		}
	}
	if len(names)-extraStart > 1 {
		sort.Strings(names[extraStart:])
	}

	cols := make([]exec.Column, len(names))
	vals := make([]exec.Value, n)
	var extraTimeCols []string

	for c, name := range names {
		colVals := batch.Columns[name]
		pres := batch.Present[name]
		hasAbsent := false
		hasTimestamp := false
		buf := (*varBuf)[:0]
		type varSpan struct {
			row, start, end int
		}
		var spans []varSpan

		for i := 0; i < n; i++ {
			if i >= len(colVals) || (pres != nil && (i >= len(pres) || !pres[i])) {
				vals[i] = exec.Value{}
				hasAbsent = true
				continue
			}
			v := colVals[i]
			switch v.Type() {
			case event.FieldTypeNull:
				vals[i] = exec.Value{Kind: vec.KindNull}
			case event.FieldTypeBool:
				vals[i] = exec.Value{Kind: vec.KindBool, Bool: v.AsBool()}
			case event.FieldTypeInt:
				vals[i] = exec.Value{Kind: vec.KindInt, Int: v.AsInt()}
			case event.FieldTypeFloat:
				vals[i] = exec.Value{Kind: vec.KindFloat, Float: v.AsFloat()}
			case event.FieldTypeString:
				s := v.AsString()
				vals[i] = exec.Value{Kind: vec.KindString, Bytes: unsafe.Slice(unsafe.StringData(s), len(s))}
			case event.FieldTypeTimestamp:
				hasTimestamp = true
				vals[i] = exec.Value{Kind: vec.KindInt, Int: v.AsTimestamp().UnixNano()}
			case event.FieldTypeDuration:
				vals[i] = exec.Value{Kind: vec.KindInt, Int: int64(v.AsDuration())}
			case event.FieldTypeArray, event.FieldTypeObject:
				start := len(buf)
				buf = appendEventVariant(buf, v)
				spans = append(spans, varSpan{row: i, start: start, end: len(buf)})
			default:
				vals[i] = exec.Value{Kind: vec.KindNull}
			}
		}
		*varBuf = buf
		for _, sp := range spans {
			vals[sp.row] = exec.Value{Kind: vec.KindVariant, Bytes: buf[sp.start:sp.end]}
		}

		cols[c] = exec.NewColumn(name, hasAbsent, vals)
		if hasTimestamp && name != ir.TimeColumn {
			if sc, ok := schema.Lookup(name); !ok || sc.Type.Kind != ir.KindTimestamp {
				extraTimeCols = append(extraTimeCols, name)
			}
		}
	}

	outSchema := schema
	if len(extraTimeCols) > 0 {
		outCols := slices.Clone(schema.Columns)
		for _, name := range extraTimeCols {
			updated := false
			for i := range outCols {
				if outCols[i].Name == name {
					outCols[i].Type.Kind = ir.KindTimestamp
					updated = true
					break
				}
			}
			if !updated {
				outCols = append(outCols, ir.Column{Name: name, Type: ir.Type{Kind: ir.KindTimestamp}})
			}
		}
		outSchema = ir.Schema{Columns: outCols, Open: schema.Open}
	}

	return &exec.Result{Columns: cols, Rows: n}, outSchema
}

func appendEventVariant(dst []byte, v event.Value) []byte {
	switch v.Type() {
	case event.FieldTypeBool:
		return variant.AppendBool(dst, v.AsBool())
	case event.FieldTypeInt:
		return variant.AppendInt(dst, v.AsInt())
	case event.FieldTypeFloat:
		return variant.AppendFloat(dst, v.AsFloat())
	case event.FieldTypeString:
		return variant.AppendStr(dst, v.AsString())
	case event.FieldTypeTimestamp:
		var ts [64]byte
		return variant.AppendString(dst, timestamp.AppendRFC3339(ts[:0], v.AsTimestamp().UnixNano()))
	case event.FieldTypeDuration:
		return variant.AppendInt(dst, int64(v.AsDuration()))
	case event.FieldTypeArray:
		var mark int
		dst, mark = variant.BeginArray(dst)
		for _, elem := range v.AsArray() {
			dst = appendEventVariant(dst, elem)
		}
		return variant.End(dst, mark)
	case event.FieldTypeObject:
		fields := v.AsObject()
		keys := make([]string, 0, len(fields))
		for k := range fields {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var mark int
		dst, mark = variant.BeginObject(dst)
		for _, k := range keys {
			dst = variant.AppendKeyStr(dst, k)
			dst = appendEventVariant(dst, fields[k])
		}
		return variant.End(dst, mark)
	default:
		return variant.AppendNull(dst)
	}
}
