package physical

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"math/big"
	"regexp"
	"sync"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/querysort"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// aggFuncs prepares the aggregates of rows.
func (b *builder) aggFuncs(aggs []ir.NamedAgg) ([]pipeline.AggFunc, error) {
	out := make([]pipeline.AggFunc, len(aggs))
	for i, a := range aggs {
		call := a.Agg
		fn, ok := irplan.AggFunc(call.Func.Name)
		if !ok {
			return nil, unsupported("aggregate %s", call.Func.Name)
		}
		f := pipeline.AggFunc{Alias: a.Name, Agg: exec.RowAgg{Func: fn}, Kind: call.Type().Kind}
		args := call.Args
		switch call.Func.Name {
		case "percentile", "take":
			lit, ok := args[1].(*ir.Literal)
			if !ok {
				return nil, unsupported("%s with a second argument that is not a constant", call.Func.Name)
			}
			switch v := lit.V.(type) {
			case int64:
				f.Agg.P, f.Agg.Size = float64(v), int(v)
			case float64:
				f.Agg.P, f.Agg.Size = v, int(v)
			}
			args = args[:1]
		case "earliest", "latest":
			if len(args) > 1 {
				if fr, ok := args[1].(*ir.FieldRef); !ok || fr.Name != ir.TimeColumn {
					return nil, unsupported("%s ordered by a column other than %s", call.Func.Name, ir.TimeColumn)
				}
				args = args[:1]
			}
		case "arg_min", "arg_max":
			by, err := b.compile(args[1])
			if err != nil {
				return nil, err
			}
			f.By = by
			args = args[:1]
		}
		if len(args) == 0 {
			f.Agg.Rows = true
		} else {
			e, err := b.compile(args[0])
			if err != nil {
				return nil, err
			}
			f.Arg = e
		}
		if call.Filter != nil {
			cond, err := b.cond(call.Filter)
			if err != nil {
				return nil, err
			}
			f.Cond = cond
			if f.Agg.Rows {
				// A count of the rows where the condition holds counts a
				// value in each of them.
				f.Agg.Rows, f.Arg = false, nil
				if f.Arg, err = b.compile(ir.BoolLit(true)); err != nil {
					return nil, err
				}
			}
		}
		out[i] = f
	}
	return out, nil
}

func (b *builder) aggregate(x *ir.Aggregate) (pipeline.Iterator, error) {
	child, err := b.input(x)
	if err != nil {
		return nil, err
	}
	var temps []ir.Assign
	groupBy := make([]string, len(x.Groups))
	kinds := make([]ir.Kind, len(x.Groups))
	var renames []ir.Rename
	var nullChecks []ir.Expr
	for i, g := range x.Groups {
		kinds[i] = g.Expr.Type().Kind
		if fr, ok := g.Expr.(*ir.FieldRef); ok && fr.Name == g.Name {
			groupBy[i] = g.Name
		} else {
			t := b.temp()
			temps = append(temps, ir.Assign{Name: t, Expr: g.Expr})
			groupBy[i] = t
			renames = append(renames, ir.Rename{From: t, To: g.Name})
		}
		if x.DropNullGroups {
			nullChecks = append(nullChecks, &ir.Unary{Op: ir.OpNot, X: &ir.Call{Func: ir.MustFunc("is_null"),
				Args: []ir.Expr{&ir.FieldRef{Name: groupBy[i], T: ir.Any}}, T: ir.Bool}, T: ir.Bool})
		}
	}
	var it pipeline.Iterator = child
	if len(temps) > 0 {
		if it, err = b.compute(it, temps); err != nil {
			return nil, err
		}
	}
	if len(nullChecks) > 0 {
		cond, err := b.cond(ir.And(nullChecks...))
		if err != nil {
			return nil, err
		}
		it = pipeline.NewFilterIterator(it, cond)
	}
	aggs, err := b.aggFuncs(x.Aggs)
	if err != nil {
		return nil, err
	}
	if it, err = pipeline.NewAggregateIterator(it, aggs, groupBy, kinds); err != nil {
		return nil, err
	}
	if len(renames) > 0 {
		it = newRenameIterator(it, renames)
	}
	return it, nil
}

func (b *builder) chartSeries(x *ir.ChartSeries) (pipeline.Iterator, error) {
	agg, ok := x.Input.(*ir.Aggregate)
	if !ok {
		return nil, unsupported("ChartSeries input must be Aggregate, got %s", x.Input.Label())
	}
	child, err := b.input(agg)
	if err != nil {
		return nil, err
	}
	var temps []ir.Assign
	var rowKeys []string
	var rowKinds []ir.Kind
	var renames []ir.Rename
	var nullChecks []ir.Expr
	var seriesRef *ir.FieldRef
	for _, g := range agg.Groups {
		if g.Name == x.Series {
			if fr, isRef := g.Expr.(*ir.FieldRef); isRef {
				seriesRef = fr
			} else {
				t := b.temp()
				temps = append(temps, ir.Assign{Name: t, Expr: g.Expr})
				seriesRef = &ir.FieldRef{Name: t, T: g.Expr.Type()}
			}
			if agg.DropNullGroups {
				nullChecks = append(nullChecks, &ir.Unary{Op: ir.OpNot, X: &ir.Call{Func: ir.MustFunc("is_null"),
					Args: []ir.Expr{seriesRef}, T: ir.Bool}, T: ir.Bool})
			}
			continue
		}
		rowKinds = append(rowKinds, g.Expr.Type().Kind)
		col := g.Name
		if fr, isRef := g.Expr.(*ir.FieldRef); !isRef || fr.Name != g.Name {
			t := b.temp()
			temps = append(temps, ir.Assign{Name: t, Expr: g.Expr})
			col = t
			renames = append(renames, ir.Rename{From: t, To: g.Name})
		}
		rowKeys = append(rowKeys, col)
		if agg.DropNullGroups {
			nullChecks = append(nullChecks, &ir.Unary{Op: ir.OpNot, X: &ir.Call{Func: ir.MustFunc("is_null"),
				Args: []ir.Expr{&ir.FieldRef{Name: col, T: ir.Any}}, T: ir.Bool}, T: ir.Bool})
		}
	}
	if seriesRef == nil {
		return nil, unsupported("ChartSeries unknown series column %s", x.Series)
	}
	valueAgg := -1
	for i, a := range agg.Aggs {
		if a.Name == x.Value {
			valueAgg = i
			break
		}
	}
	if valueAgg < 0 {
		return nil, unsupported("ChartSeries unknown value column %s", x.Value)
	}
	it := child
	if len(temps) > 0 {
		if it, err = b.compute(it, temps); err != nil {
			return nil, err
		}
	}
	if len(nullChecks) > 0 {
		cond, err := b.cond(ir.And(nullChecks...))
		if err != nil {
			return nil, err
		}
		it = pipeline.NewFilterIterator(it, cond)
	}
	seriesExpr, err := b.compile(seriesRef)
	if err != nil {
		return nil, err
	}
	labelExpr, err := b.compile(&ir.Cast{X: seriesRef, To: ir.String})
	if err != nil {
		return nil, err
	}
	aggs, err := b.aggFuncs(agg.Aggs)
	if err != nil {
		return nil, err
	}
	it, err = pipeline.NewChartSeriesIterator(it, pipeline.ChartSeriesSpec{
		RowKeys:    rowKeys,
		RowKinds:   rowKinds,
		SeriesKey:  x.Series,
		SeriesExpr: seriesExpr,
		LabelExpr:  labelExpr,
		Aggs:       aggs,
		ValueAgg:   valueAgg,
		Limit:      int(x.Limit),
		Bottom:     x.Bottom,
		UseOther:   x.UseOther,
		UseNull:    x.UseNull,
		NullStr:    x.NullStr,
		OtherStr:   x.OtherStr,
	})
	if err != nil {
		return nil, err
	}
	if len(renames) > 0 {
		it = newRenameIterator(it, renames)
	}
	return it, nil
}

func isSQLWindow(x *ir.Window) (sqlWin, hasTrend bool) {
	allTrend := len(x.Funcs) > 0
	for _, f := range x.Funcs {
		if f.Agg.Func.Kind == ir.WindowFunc {
			switch f.Agg.Func.Name {
			case "moving_avg", "weighted_moving_avg":
				hasTrend = true
			default:
				allTrend = false
				sqlWin = true
			}
		} else {
			allTrend = false
		}
	}
	// PPL trendline uses FrameRunning with no PARTITION BY or ORDER BY; SQL
	// windows using moving_avg/weighted_moving_avg with OVER(...) execute
	// through the SQL window evaluator.
	if hasTrend && allTrend && x.Frame.Kind == ir.FrameRunning && len(x.PartitionBy) == 0 && len(x.OrderBy) == 0 {
		return false, true
	}
	if hasTrend || len(x.OrderBy) > 0 || x.Frame.Kind == ir.FrameBounds {
		sqlWin = true
	}
	return sqlWin, false
}

func (b *builder) window(x *ir.Window) (pipeline.Iterator, error) {
	sqlWin, hasTrend := isSQLWindow(x)
	if hasTrend {
		child, err := b.input(x)
		if err != nil {
			return nil, err
		}
		trend := 0
		for _, f := range x.Funcs {
			if f.Agg.Func.Kind == ir.WindowFunc {
				trend++
			}
		}
		if trend != len(x.Funcs) || len(x.PartitionBy) > 0 || len(x.OrderBy) > 0 || x.Frame.Kind != ir.FrameRunning {
			return nil, unsupported("moving averages mixed with other window functions")
		}
		return b.movingAverages(child, x)
	}
	if sqlWin {
		// Fuse consecutive SQL Window operators into a single blocking pass so
		// multi-window queries drain input rows once instead of re-packing
		// batches between stages.
		var chain []*ir.Window
		cur := ir.Node(x)
		for {
			w, ok := cur.(*ir.Window)
			if !ok {
				break
			}
			isSQL, trend := isSQLWindow(w)
			if !isSQL || trend {
				break
			}
			chain = append(chain, w)
			cur = w.Input
		}
		// Reverse chain so bottom-most window executes first.
		for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
			chain[i], chain[j] = chain[j], chain[i]
		}
		child, err := b.node(cur)
		if err != nil {
			return nil, err
		}
		return b.sqlWindowChain(child, chain)
	}
	child, err := b.input(x)
	if err != nil {
		return nil, err
	}
	var temps []ir.Assign
	groupBy := make([]string, len(x.PartitionBy))
	for i, p := range x.PartitionBy {
		groupBy[i] = b.fieldOrTemp(p.Expr, &temps)
	}
	it := child
	if len(temps) > 0 {
		if it, err = b.compute(it, temps); err != nil {
			return nil, err
		}
	}
	aggs, err := b.aggFuncs(x.Funcs)
	if err != nil {
		return nil, err
	}
	if x.Frame.Kind == ir.FramePartition {
		it, err = pipeline.NewEventStatsIterator(it, aggs, groupBy, b.batchSize())
	} else {
		it, err = pipeline.NewStreamStatsIterator(it, aggs, groupBy, x.Frame.Rows, !x.Frame.ExcludeCurrent)
	}
	if err != nil {
		return nil, err
	}
	return dropTemps(it, temps), nil
}

type sqlWinKind uint8

const (
	winKindAgg sqlWinKind = iota
	winKindRowNumber
	winKindRank
	winKindDenseRank
	winKindPercentRank
	winKindCumeDist
	winKindNtile
	winKindLag
	winKindLead
	winKindFirstValue
	winKindLastValue
	winKindNthValue
	winKindMovingAvg
	winKindWeightedMovingAvg
)

type sqlWinFunc struct {
	alias      string
	kind       sqlWinKind
	aggIdx     int // index into aggSpecs when kind == winKindAgg
	argExpr    *pipeline.Expr
	offsetExpr *pipeline.Expr
	defExpr    *pipeline.Expr
}

type sqlWinStage struct {
	partExprs     []*pipeline.Expr
	orderExprs    []*pipeline.Expr
	orderBy       []ir.SortKey
	funcs         []sqlWinFunc
	aggFuncs      []pipeline.AggFunc
	aggSpecs      []exec.RowAgg
	frame         ir.Frame
	dropNullParts bool
}

func (b *builder) compileSQLWindowStage(x *ir.Window) (*sqlWinStage, error) {
	partExprs := make([]*pipeline.Expr, len(x.PartitionBy))
	for i, p := range x.PartitionBy {
		e, err := b.compile(p.Expr)
		if err != nil {
			return nil, err
		}
		partExprs[i] = e
	}
	orderExprs := make([]*pipeline.Expr, len(x.OrderBy))
	for i, k := range x.OrderBy {
		e, err := b.compile(k.Expr)
		if err != nil {
			return nil, err
		}
		orderExprs[i] = e
	}

	funcs := make([]sqlWinFunc, len(x.Funcs))
	var aggNodes []ir.NamedAgg
	for i, f := range x.Funcs {
		call := f.Agg
		wf := sqlWinFunc{alias: f.Name, aggIdx: -1}
		switch call.Func.Name {
		case "row_number":
			wf.kind = winKindRowNumber
		case "rank":
			wf.kind = winKindRank
		case "dense_rank":
			wf.kind = winKindDenseRank
		case "percent_rank":
			wf.kind = winKindPercentRank
		case "cume_dist":
			wf.kind = winKindCumeDist
		case "ntile":
			wf.kind = winKindNtile
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
		case "lag", "lead":
			if call.Func.Name == "lag" {
				wf.kind = winKindLag
			} else {
				wf.kind = winKindLead
			}
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
			if len(call.Args) >= 2 {
				oe, err := b.compile(call.Args[1])
				if err != nil {
					return nil, err
				}
				wf.offsetExpr = oe
			}
			if len(call.Args) >= 3 {
				de, err := b.compile(call.Args[2])
				if err != nil {
					return nil, err
				}
				wf.defExpr = de
			}
		case "first_value":
			wf.kind = winKindFirstValue
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
		case "last_value":
			wf.kind = winKindLastValue
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
		case "nth_value":
			wf.kind = winKindNthValue
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			oe, err := b.compile(call.Args[1])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
			wf.offsetExpr = oe
		case "moving_avg":
			wf.kind = winKindMovingAvg
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
		case "weighted_moving_avg":
			wf.kind = winKindWeightedMovingAvg
			e, err := b.compile(call.Args[0])
			if err != nil {
				return nil, err
			}
			wf.argExpr = e
		default:
			wf.kind = winKindAgg
			wf.aggIdx = len(aggNodes)
			aggNodes = append(aggNodes, f)
		}
		funcs[i] = wf
	}

	var aggFuncs []pipeline.AggFunc
	var aggSpecs []exec.RowAgg
	if len(aggNodes) > 0 {
		var err error
		aggFuncs, err = b.aggFuncs(aggNodes)
		if err != nil {
			return nil, err
		}
		aggSpecs = make([]exec.RowAgg, len(aggFuncs))
		for i, af := range aggFuncs {
			aggSpecs[i] = af.Agg
		}
	}

	return &sqlWinStage{
		partExprs:     partExprs,
		orderExprs:    orderExprs,
		orderBy:       x.OrderBy,
		funcs:         funcs,
		aggFuncs:      aggFuncs,
		aggSpecs:      aggSpecs,
		frame:         x.Frame,
		dropNullParts: x.DropNullPartitions,
	}, nil
}

func (b *builder) sqlWindowChain(child pipeline.Iterator, chain []*ir.Window) (pipeline.Iterator, error) {
	stages := make([]*sqlWinStage, len(chain))
	for i, w := range chain {
		st, err := b.compileSQLWindowStage(w)
		if err != nil {
			return nil, err
		}
		stages[i] = st
	}

	return newBlockingIterator(child, b.batchSize(), func(ctx context.Context, acct *mem.Account, rows []map[string]event.Value) ([]map[string]event.Value, error) {
		if len(rows) == 0 {
			return rows, nil
		}
		budget := mem.BudgetFrom(ctx)
		for _, st := range stages {
			if err := runSQLWindowStage(ctx, budget, acct, rows, st); err != nil {
				return nil, err
			}
		}
		if err := acct.Flush(); err != nil {
			return nil, err
		}
		return rows, nil
	}), nil
}

func runSQLWindowStage(ctx context.Context, budget *mem.Budget, acct *mem.Account, rows []map[string]event.Value, st *sqlWinStage) error {
	partExprs := st.partExprs
	orderExprs := st.orderExprs
	orderBy := st.orderBy
	funcs := st.funcs
	aggFuncs := st.aggFuncs
	aggSpecs := st.aggSpecs
	frame := st.frame
	dropNullParts := st.dropNullParts

	// 1. Partition row indices.
	var partitions [][]int
	var partIndexBytes int64
	if len(partExprs) == 0 {
		p := make([]int, len(rows))
		for i := range p {
			p[i] = i
		}
		partIndexBytes = int64(len(p)) * 8
		if err := acct.ReserveNow(partIndexBytes); err != nil {
			return err
		}
		defer acct.Release(partIndexBytes)
		partitions = [][]int{p}
	} else {
		partMap := make(map[string]int)
		var keyBuf []byte
		for i, row := range rows {
			if i&1023 == 0 {
				if err := budget.Check(ctx.Err()); err != nil {
					acct.Release(partIndexBytes)
					return err
				}
			}
			keyBuf = keyBuf[:0]
			hasNull := false
			for _, pe := range partExprs {
				v := pe.Exec(row)
				if v.IsNull() {
					hasNull = true
				}
				keyBuf = exec.AppendKey(keyBuf, v)
			}
			if hasNull && dropNullParts {
				for _, wf := range funcs {
					row[wf.alias] = event.NullValue()
				}
				continue
			}
			idx, ok := partMap[string(keyBuf)]
			if !ok {
				k := string(keyBuf)
				idx = len(partitions)
				partMap[k] = idx
				partitions = append(partitions, nil)
				delta := int64(len(k)) + 64
				partIndexBytes += delta
				if err := acct.Add(delta); err != nil {
					acct.Release(partIndexBytes)
					return err
				}
			}
			prevCap := cap(partitions[idx])
			partitions[idx] = append(partitions[idx], i)
			if newCap := cap(partitions[idx]); newCap > prevCap {
				delta := int64(newCap-prevCap) * 8
				partIndexBytes += delta
				if err := acct.Add(delta); err != nil {
					acct.Release(partIndexBytes)
					return err
				}
			}
		}
		defer acct.Release(partIndexBytes)
		if err := acct.Flush(); err != nil {
			return err
		}
	}

	// Allocate accumulator once across partitions when aggregate window functions exist.
	var acc *exec.Accumulator
	if len(aggSpecs) > 0 {
		var err error
		acc, err = exec.NewAccumulator(aggSpecs)
		if err != nil {
			return err
		}
		acc.SetBudget(budget, "window")
		defer acc.Release()
	}

	nOrder := len(orderExprs)
	var aggVals []exec.Value
	var resultsBuf []event.Value
	var partArgsBuf []exec.Value
	var partTimesBuf []int64

	// 2. Process each partition.
	for _, part := range partitions {
		if err := budget.Check(ctx.Err()); err != nil {
			return err
		}
		P := len(part)
		if P == 0 {
			continue
		}

		// Evaluate ORDER BY keys and stably sort partition indices.
		var sortKeys []exec.Value
		var peerStart, peerEnd []int
		if nOrder > 0 {
			keyBytes := int64(P) * int64(nOrder) * int64(unsafe.Sizeof(exec.Value{}))
			if err := acct.ReserveNow(keyBytes); err != nil {
				return err
			}
			sortKeys = make([]exec.Value, P*nOrder)
			type sortEntry struct {
				rowIdx  int
				keyBase int
			}
			entryBytes := int64(P) * int64(unsafe.Sizeof(sortEntry{}))
			if err := acct.ReserveNow(entryBytes); err != nil {
				acct.Release(keyBytes)
				return err
			}
			entries := make([]sortEntry, P)
			var strCopyBytes int64
			for i, rIdx := range part {
				if i&1023 == 0 {
					if err := budget.Check(ctx.Err()); err != nil {
						acct.Release(keyBytes + entryBytes + strCopyBytes)
						return err
					}
				}
				base := i * nOrder
				entries[i] = sortEntry{rowIdx: rIdx, keyBase: base}
				row := rows[rIdx]
				for k, oe := range orderExprs {
					v := oe.Exec(row)
					if (v.Kind == vec.KindString || v.Kind == vec.KindVariant) && len(v.Bytes) > 0 {
						cp := make([]byte, len(v.Bytes))
						copy(cp, v.Bytes)
						v.Bytes = cp
						strCopyBytes += int64(len(cp))
						if err := acct.Add(int64(len(cp))); err != nil {
							acct.Release(keyBytes + entryBytes + strCopyBytes)
							return err
						}
					}
					sortKeys[base+k] = v
				}
			}
			cmpEntry := func(a, b sortEntry) int {
				for k := 0; k < nOrder; k++ {
					var c int
					if orderBy[k].Lexical {
						c = exec.CompareLexical(sortKeys[a.keyBase+k], sortKeys[b.keyBase+k], orderBy[k].Desc, orderBy[k].NullsFirst)
					} else {
						c = exec.Compare(sortKeys[a.keyBase+k], sortKeys[b.keyBase+k], orderBy[k].Desc, orderBy[k].NullsFirst)
					}
					if c != 0 {
						return c
					}
				}
				return 0
			}
			if err := querysort.Stable(ctx, entries, cmpEntry); err != nil {
				acct.Release(keyBytes + entryBytes + strCopyBytes)
				return err
			}
			sortedKeys := make([]exec.Value, P*nOrder)
			if err := acct.ReserveNow(keyBytes); err != nil {
				acct.Release(keyBytes + entryBytes + strCopyBytes)
				return err
			}
			for i, e := range entries {
				part[i] = e.rowIdx
				copy(sortedKeys[i*nOrder:(i+1)*nOrder], sortKeys[e.keyBase:e.keyBase+nOrder])
			}
			sortKeys = sortedKeys
			acct.Release(keyBytes + entryBytes)

			peerBytes := int64(P) * 16
			if err := acct.ReserveNow(peerBytes); err != nil {
				acct.Release(keyBytes + strCopyBytes)
				return err
			}
			peerStart = make([]int, P)
			peerEnd = make([]int, P)
			for i := 0; i < P; {
				j := i + 1
				for j < P && peersEqual(sortKeys, i, j, nOrder, orderBy) {
					j++
				}
				for k := i; k < j; k++ {
					peerStart[k] = i
					peerEnd[k] = j - 1
				}
				i = j
			}
			err := evalPartitionWindow(ctx, budget, acct, rows, part, funcs, aggFuncs, acc, &aggVals, &resultsBuf, &partArgsBuf, &partTimesBuf, frame, orderBy, sortKeys, peerStart, peerEnd)
			acct.Release(keyBytes + peerBytes + strCopyBytes)
			if err != nil {
				return err
			}
			continue
		}

		// No ORDER BY: all rows in the partition are peers.
		peerStart = make([]int, P)
		peerEnd = make([]int, P)
		for i := range peerEnd {
			peerEnd[i] = P - 1
		}
		if err := evalPartitionWindow(ctx, budget, acct, rows, part, funcs, aggFuncs, acc, &aggVals, &resultsBuf, &partArgsBuf, &partTimesBuf, frame, orderBy, nil, peerStart, peerEnd); err != nil {
			return err
		}
	}
	return nil
}

func peersEqual(keys []exec.Value, i, j, nOrder int, orderBy []ir.SortKey) bool {
	bi, bj := i*nOrder, j*nOrder
	for k := 0; k < nOrder; k++ {
		var c int
		if orderBy[k].Lexical {
			c = exec.CompareLexical(keys[bi+k], keys[bj+k], orderBy[k].Desc, orderBy[k].NullsFirst)
		} else {
			c = exec.Compare(keys[bi+k], keys[bj+k], orderBy[k].Desc, orderBy[k].NullsFirst)
		}
		if c != 0 {
			return false
		}
	}
	return true
}

// nthFrameIndex converts a one-based ordinal into a partition index. Check the
// distance before narrowing it to int or adding it to the frame start.
func nthFrameIndex(lo, hi int, n int64) (int, bool) {
	if n <= 0 || lo < 0 || lo > hi || n-1 > int64(hi-lo) {
		return 0, false
	}
	return lo + int(n-1), true
}

// rowsFrameBound returns an inclusive endpoint, using -1 and size to
// distinguish a frame wholly outside the partition from a one-row frame.
func rowsFrameBound(i, size int, bound ir.FrameBound) int {
	switch bound.Kind {
	case ir.BoundUnboundedPreceding:
		return 0
	case ir.BoundUnboundedFollowing:
		return size - 1
	case ir.BoundPreceding:
		if bound.Offset > int64(i) {
			return -1
		}
		return i - int(bound.Offset)
	case ir.BoundFollowing:
		if bound.Offset >= int64(size-i) {
			return size
		}
		return i + int(bound.Offset)
	default: // CURRENT ROW
		return i
	}
}

func evalPartitionWindow(
	ctx context.Context,
	budget *mem.Budget,
	acct *mem.Account,
	rows []map[string]event.Value,
	part []int,
	funcs []sqlWinFunc,
	aggFuncs []pipeline.AggFunc,
	acc *exec.Accumulator,
	aggVals *[]exec.Value,
	resultsBuf *[]event.Value,
	partArgsBuf *[]exec.Value,
	partTimesBuf *[]int64,
	frame ir.Frame,
	orderBy []ir.SortKey,
	sortKeys []exec.Value,
	peerStart, peerEnd []int,
) error {
	P := len(part)
	nOrder := len(orderBy)

	// Reuse a flat output buffer across partitions so no function mutates row
	// fields read by a sibling function and per-partition allocations stay O(1).
	needResults := len(funcs) * P
	outBytes := int64(needResults) * int64(unsafe.Sizeof(event.Value{}))
	if err := acct.ReserveNow(outBytes); err != nil {
		return err
	}
	defer acct.Release(outBytes)
	if cap(*resultsBuf) < needResults {
		*resultsBuf = make([]event.Value, needResults)
	}
	flatResults := (*resultsBuf)[:needResults]
	results := make([][]event.Value, len(funcs))
	for fi := range funcs {
		results[fi] = flatResults[fi*P : (fi+1)*P]
	}

	// Precompute frame bounds [lo, hi] for row i.
	frameRange := func(i int) (int, int) {
		if frame.Kind == ir.FramePartition {
			return 0, P - 1
		}
		if frame.Unit == ir.FrameUnitRows {
			lo := rowsFrameBound(i, P, frame.Start)
			hi := rowsFrameBound(i, P, frame.End)
			return max(0, lo), min(P-1, hi)
		}
		// FrameUnitRange
		lo := rangeBoundStart(i, frame.Start, P, nOrder, orderBy, sortKeys, peerStart, peerEnd)
		hi := rangeBoundEnd(i, frame.End, P, nOrder, orderBy, sortKeys, peerStart, peerEnd)
		if lo < 0 {
			lo = 0
		}
		if hi >= P {
			hi = P - 1
		}
		return lo, hi
	}

	// Evaluate non-aggregate window functions.
	for fi, wf := range funcs {
		out := results[fi]
		switch wf.kind {
		case winKindRowNumber:
			for i := range out {
				out[i] = event.IntValue(int64(i + 1))
			}
		case winKindRank:
			ps := peerStart[:len(out)]
			for i := range out {
				out[i] = event.IntValue(int64(ps[i] + 1))
			}
		case winKindDenseRank:
			ps := peerStart[:len(out)]
			var dr int64
			for i := range out {
				if i == 0 || ps[i] != ps[i-1] {
					dr++
				}
				out[i] = event.IntValue(dr)
			}
		case winKindPercentRank:
			ps := peerStart[:len(out)]
			for i := range out {
				if P <= 1 {
					out[i] = event.FloatValue(0)
				} else {
					out[i] = event.FloatValue(float64(ps[i]) / float64(P-1))
				}
			}
		case winKindCumeDist:
			pe := peerEnd[:len(out)]
			for i := range out {
				out[i] = event.FloatValue(float64(pe[i]+1) / float64(P))
			}
		case winKindNtile:
			for i := 0; i < P; i++ {
				v, ok := wf.argExpr.Value(rows[part[i]])
				if !ok || v.IsNull() {
					out[i] = event.NullValue()
					continue
				}
				n, ok := intArg(v)
				if !ok || n <= 0 {
					return fmt.Errorf("ntile argument must be a positive integer")
				}
				q := int64(P) / n
				rem := int64(P) % n
				split := rem * (q + 1)
				var bucket int64
				if int64(i) < split {
					bucket = int64(i)/(q+1) + 1
				} else {
					bucket = rem + (int64(i)-split)/q + 1
				}
				out[i] = event.IntValue(bucket)
			}
		case winKindLag, winKindLead:
			for i := 0; i < P; i++ {
				off := int64(1)
				if wf.offsetExpr != nil {
					ov, ok := wf.offsetExpr.Value(rows[part[i]])
					if !ok || ov.IsNull() {
						out[i] = event.NullValue()
						continue
					}
					n, ok := intArg(ov)
					if !ok {
						out[i] = event.NullValue()
						continue
					}
					off = n
				}
				target := i - int(off)
				if wf.kind == winKindLead {
					target = i + int(off)
				}
				if target >= 0 && target < P {
					v, ok := wf.argExpr.Value(rows[part[target]])
					if !ok {
						out[i] = event.NullValue()
					} else {
						out[i] = v
					}
				} else if wf.defExpr != nil {
					v, ok := wf.defExpr.Value(rows[part[i]])
					if !ok {
						out[i] = event.NullValue()
					} else {
						out[i] = v
					}
				} else {
					out[i] = event.NullValue()
				}
			}
		case winKindFirstValue:
			for i := 0; i < P; i++ {
				lo, hi := frameRange(i)
				if lo > hi {
					out[i] = event.NullValue()
					continue
				}
				v, ok := wf.argExpr.Value(rows[part[lo]])
				if !ok {
					out[i] = event.NullValue()
				} else {
					out[i] = v
				}
			}
		case winKindLastValue:
			for i := 0; i < P; i++ {
				lo, hi := frameRange(i)
				if lo > hi {
					out[i] = event.NullValue()
					continue
				}
				v, ok := wf.argExpr.Value(rows[part[hi]])
				if !ok {
					out[i] = event.NullValue()
				} else {
					out[i] = v
				}
			}
		case winKindNthValue:
			for i := 0; i < P; i++ {
				lo, hi := frameRange(i)
				if lo > hi {
					out[i] = event.NullValue()
					continue
				}
				nv, ok := wf.offsetExpr.Value(rows[part[i]])
				if !ok || nv.IsNull() {
					out[i] = event.NullValue()
					continue
				}
				n, ok := intArg(nv)
				if !ok {
					out[i] = event.NullValue()
					continue
				}
				idx, inFrame := nthFrameIndex(lo, hi, n)
				if !inFrame {
					out[i] = event.NullValue()
					continue
				}
				v, ok := wf.argExpr.Value(rows[part[idx]])
				if !ok {
					out[i] = event.NullValue()
				} else {
					out[i] = v
				}
			}
		case winKindMovingAvg, winKindWeightedMovingAvg:
			weighted := wf.kind == winKindWeightedMovingAvg
			vals := make([]float64, P)
			valid := make([]bool, P)
			for i := 0; i < P; i++ {
				v, ok := wf.argExpr.Value(rows[part[i]])
				if ok && !v.IsNull() {
					if f, isNum := numeric(v); isNum && !math.IsNaN(f) {
						vals[i] = f
						valid[i] = true
					}
				}
			}
			for i := 0; i < P; i++ {
				lo, hi := frameRange(i)
				if lo > hi {
					out[i] = event.NullValue()
					continue
				}
				var sum, wsum float64
				var w float64
				for k := lo; k <= hi; k++ {
					if !valid[k] {
						continue
					}
					if weighted {
						w++
						sum += w * vals[k]
						wsum += w
					} else {
						sum += vals[k]
						wsum++
					}
				}
				if wsum == 0 {
					out[i] = event.NullValue()
				} else {
					out[i] = event.FloatValue(sum / wsum)
				}
			}
		}
	}

	// Evaluate aggregate window functions.
	if len(aggFuncs) > 0 {
		nAgg := len(aggFuncs)
		hasBy := false
		for _, af := range aggFuncs {
			if af.By != nil {
				hasBy = true
				break
			}
		}
		// Pre-read aggregate inputs once per row in the partition.
		argBufBytes := int64(P) * int64(nAgg) * int64(unsafe.Sizeof(exec.Value{}))
		if err := acct.ReserveNow(argBufBytes); err != nil {
			return err
		}
		defer acct.Release(argBufBytes)
		needArgs := P * nAgg
		if cap(*partArgsBuf) < needArgs {
			*partArgsBuf = make([]exec.Value, needArgs)
		}
		partArgs := (*partArgsBuf)[:needArgs]
		var partBys []exec.Value
		if hasBy {
			partBys = make([]exec.Value, needArgs)
		}
		if cap(*partTimesBuf) < P {
			*partTimesBuf = make([]int64, P)
		}
		partTimes := (*partTimesBuf)[:P]
		for i, rIdx := range part {
			if i&1023 == 0 {
				if err := budget.Check(ctx.Err()); err != nil {
					return err
				}
			}
			row := rows[rIdx]
			if t, ok := row[ir.TimeColumn]; ok && t.Type() == event.FieldTypeTimestamp {
				partTimes[i] = t.AsTimestamp().UnixNano()
			} else {
				partTimes[i] = math.MinInt64
			}
			base := i * nAgg
			for ai, af := range aggFuncs {
				if af.Agg.Rows || (af.Cond != nil && !af.Cond.True(row)) {
					partArgs[base+ai] = exec.Value{}
				} else {
					v := af.Arg.Exec(row)
					if (v.Kind == vec.KindString || v.Kind == vec.KindVariant) && len(v.Bytes) > 0 {
						cp := make([]byte, len(v.Bytes))
						copy(cp, v.Bytes)
						v.Bytes = cp
						if err := acct.Add(int64(len(cp))); err != nil {
							return err
						}
					}
					partArgs[base+ai] = v
					if hasBy && af.By != nil {
						bv := af.By.Exec(row)
						if (bv.Kind == vec.KindString || bv.Kind == vec.KindVariant) && len(bv.Bytes) > 0 {
							cp := make([]byte, len(bv.Bytes))
							copy(cp, bv.Bytes)
							bv.Bytes = cp
							if err := acct.Add(int64(len(cp))); err != nil {
								return err
							}
						}
						partBys[base+ai] = bv
					}
				}
			}
		}

		addRow := func(pos int) {
			base := pos * nAgg
			if hasBy {
				acc.AddWithBy(0, partArgs[base:base+nAgg], partBys[base:base+nAgg], partTimes[pos])
			} else {
				acc.Add(0, partArgs[base:base+nAgg], partTimes[pos])
			}
		}

		writeAggs := func(rowPos int) {
			*aggVals = acc.Result(0, (*aggVals)[:0])
			for fi, wf := range funcs {
				if wf.kind == winKindAgg {
					results[fi][rowPos] = pipeline.RowValue((*aggVals)[wf.aggIdx], aggFuncs[wf.aggIdx].Kind)
				}
			}
		}

		isWholePartition := frame.Kind == ir.FramePartition ||
			(frame.Kind == ir.FrameBounds && frame.Start.Kind == ir.BoundUnboundedPreceding && frame.End.Kind == ir.BoundUnboundedFollowing)
		isRunningUnbounded := frame.Kind == ir.FrameBounds && frame.Start.Kind == ir.BoundUnboundedPreceding && frame.End.Kind == ir.BoundCurrentRow

		switch {
		case isWholePartition:
			acc.Reset(0)
			for i := 0; i < P; i++ {
				addRow(i)
			}
			*aggVals = acc.Result(0, (*aggVals)[:0])
			for fi, wf := range funcs {
				if wf.kind == winKindAgg {
					val := pipeline.RowValue((*aggVals)[wf.aggIdx], aggFuncs[wf.aggIdx].Kind)
					for i := 0; i < P; i++ {
						results[fi][i] = val
					}
				}
			}

		case isRunningUnbounded && frame.Unit == ir.FrameUnitRows:
			acc.Reset(0)
			for i := 0; i < P; i++ {
				if i&1023 == 0 {
					if err := budget.Check(ctx.Err()); err != nil {
						return err
					}
				}
				addRow(i)
				writeAggs(i)
			}

		case isRunningUnbounded && frame.Unit == ir.FrameUnitRange:
			acc.Reset(0)
			for i := 0; i < P; {
				if err := budget.Check(ctx.Err()); err != nil {
					return err
				}
				end := peerEnd[i]
				for k := i; k <= end; k++ {
					addRow(k)
				}
				*aggVals = acc.Result(0, (*aggVals)[:0])
				for fi, wf := range funcs {
					if wf.kind == winKindAgg {
						val := pipeline.RowValue((*aggVals)[wf.aggIdx], aggFuncs[wf.aggIdx].Kind)
						for k := i; k <= end; k++ {
							results[fi][k] = val
						}
					}
				}
				i = end + 1
			}

		default:
			for i := 0; i < P; i++ {
				if i&255 == 0 {
					if err := budget.Check(ctx.Err()); err != nil {
						return err
					}
				}
				lo, hi := frameRange(i)
				acc.Reset(0)
				for k := lo; k <= hi; k++ {
					addRow(k)
				}
				writeAggs(i)
			}
		}
	}

	// Commit buffered window outputs onto partition rows.
	for fi, wf := range funcs {
		out := results[fi]
		for i, rIdx := range part {
			rows[rIdx][wf.alias] = out[i]
		}
	}
	return nil
}

func rangeBoundStart(i int, bound ir.FrameBound, P, nOrder int, orderBy []ir.SortKey, keys []exec.Value, peerStart, peerEnd []int) int {
	// Both spellings of a zero offset mean CURRENT ROW, including all peers.
	if bound.Offset == 0 && (bound.Kind == ir.BoundFollowing || bound.Kind == ir.BoundPreceding) {
		return peerStart[i]
	}
	switch bound.Kind {
	case ir.BoundUnboundedPreceding:
		return 0
	case ir.BoundCurrentRow:
		return peerStart[i]
	case ir.BoundPreceding:
		if nOrder != 1 || len(keys) == 0 {
			return peerStart[i]
		}
		cur := keys[i]
		if rangeFixedPeer(cur) || !rangeNumeric(cur) {
			return peerStart[i]
		}
		desc := orderBy[0].Desc
		lo := peerStart[i]
		for lo > 0 {
			v := keys[lo-1]
			if !rangeNumeric(v) {
				break
			}
			if compareRangeDistance(cur, v, desc, bound.Offset) > 0 {
				break
			}
			lo--
		}
		return lo
	case ir.BoundFollowing:
		if nOrder != 1 || len(keys) == 0 {
			return peerEnd[i] + 1
		}
		cur := keys[i]
		// NULL and non-finite float keys are unchanged by finite offsets.
		if rangeFixedPeer(cur) {
			return peerStart[i]
		}
		if !rangeNumeric(cur) {
			return peerEnd[i] + 1
		}
		desc := orderBy[0].Desc
		lo := peerEnd[i] + 1
		for lo < P {
			v := keys[lo]
			if v.IsNull() {
				return lo
			}
			if !rangeNumeric(v) {
				break
			}
			if compareRangeDistance(v, cur, desc, bound.Offset) >= 0 {
				return lo
			}
			lo++
		}
		return P
	default:
		return 0
	}
}

func rangeBoundEnd(i int, bound ir.FrameBound, P, nOrder int, orderBy []ir.SortKey, keys []exec.Value, peerStart, peerEnd []int) int {
	// Both spellings of a zero offset mean CURRENT ROW, including all peers.
	if bound.Offset == 0 && (bound.Kind == ir.BoundFollowing || bound.Kind == ir.BoundPreceding) {
		return peerEnd[i]
	}
	switch bound.Kind {
	case ir.BoundUnboundedFollowing:
		return P - 1
	case ir.BoundCurrentRow:
		return peerEnd[i]
	case ir.BoundFollowing:
		if nOrder != 1 || len(keys) == 0 {
			return peerEnd[i]
		}
		cur := keys[i]
		if rangeFixedPeer(cur) || !rangeNumeric(cur) {
			return peerEnd[i]
		}
		desc := orderBy[0].Desc
		hi := peerEnd[i]
		for hi+1 < P {
			v := keys[hi+1]
			if !rangeNumeric(v) {
				break
			}
			if compareRangeDistance(v, cur, desc, bound.Offset) > 0 {
				break
			}
			hi++
		}
		return hi
	case ir.BoundPreceding:
		if nOrder != 1 || len(keys) == 0 {
			return peerStart[i] - 1
		}
		cur := keys[i]
		// NULL and non-finite float keys are unchanged by finite offsets.
		if rangeFixedPeer(cur) {
			return peerEnd[i]
		}
		if !rangeNumeric(cur) {
			return peerStart[i] - 1
		}
		desc := orderBy[0].Desc
		hi := peerStart[i] - 1
		for hi >= 0 {
			v := keys[hi]
			if v.IsNull() {
				return hi
			}
			if !rangeNumeric(v) {
				break
			}
			if compareRangeDistance(cur, v, desc, bound.Offset) >= 0 {
				return hi
			}
			hi--
		}
		return -1
	default:
		return P - 1
	}
}

func rangeNumeric(v exec.Value) bool { return v.Kind == vec.KindInt || v.Kind == vec.KindFloat }

func rangeFixedPeer(v exec.Value) bool {
	return v.IsNull() || (v.Kind == vec.KindFloat && (math.IsNaN(v.Float) || math.IsInf(v.Float, 0)))
}

// compareRangeDistance compares (high-low) with a nonnegative integral offset.
// In descending order high and low are reversed. Do not form an int64
// difference: the distance from MinInt64 to MaxInt64 is MaxUint64.
func compareRangeDistance(high, low exec.Value, desc bool, offset int64) int {
	if desc {
		high, low = low, high
	}
	if h, ok := rangeIntegral(high); ok {
		if l, ok := rangeIntegral(low); ok {
			if h < l {
				return -1
			}
			return cmp.Compare(uint64(h)-uint64(l), uint64(offset))
		}
	}
	hNaN := high.Kind == vec.KindFloat && math.IsNaN(high.Float)
	lNaN := low.Kind == vec.KindFloat && math.IsNaN(low.Float)
	if hNaN || lNaN {
		if hNaN && lNaN {
			return cmp.Compare(int64(0), offset)
		}
		if hNaN {
			return 1
		}
		return -1
	}
	h, hExact := rangeFloat(high)
	l, lExact := rangeFloat(low)
	d := h - l
	if math.IsNaN(d) {
		return cmp.Compare(int64(0), offset)
	}
	if math.IsInf(d, 1) {
		return 1
	}
	if math.IsInf(d, -1) {
		return -1
	}
	// Rounding is monotone: distinct rounded values establish a strict
	// comparison provided neither key was rounded before subtraction.
	if hExact && lExact {
		if c := cmp.Compare(d, float64(offset)); c != 0 {
			return c
		}
	}
	// A rounded tie may hide a difference, e.g. 1 - (-1e-16) vs 1.
	// Use exact dyadic values also for mixed-type keys outside float64's
	// consecutive-integer range. Integer-only windows never take this path.
	var a, b, c big.Rat
	setRangeRat(&a, high)
	setRangeRat(&b, low)
	return a.Sub(&a, &b).Cmp(c.SetInt64(offset))
}

// A float key with an exactly integral value can use the same path as an
// int key. This is common after ingesting mixed numeric JSON.
func rangeIntegral(v exec.Value) (int64, bool) {
	if v.Kind == vec.KindInt {
		return v.Int, true
	}
	f := v.Float
	if f >= -0x1p63 && f < 0x1p63 {
		i := int64(f)
		return i, float64(i) == f
	}
	return 0, false
}

func rangeFloat(v exec.Value) (float64, bool) {
	if v.Kind == vec.KindFloat {
		return v.Float, true
	}
	return float64(v.Int), v.Int >= -(1<<53) && v.Int <= 1<<53
}

func setRangeRat(r *big.Rat, v exec.Value) {
	if v.Kind == vec.KindInt {
		r.SetInt64(v.Int)
	} else {
		r.SetFloat64(v.Float)
	}
}

func intArg(v event.Value) (int64, bool) {
	switch v.Type() {
	case event.FieldTypeInt:
		return v.AsInt(), true
	case event.FieldTypeFloat:
		return int64(v.AsFloat()), true
	default:
		return 0, false
	}
}

// cteBuffer lazily materializes a multi-reference CTE once and serves shallow
// row copies to each CTERef consumer while tracking memory against mem.Budget.
type cteBuffer struct {
	b      *builder
	plan   ir.Node
	mu     sync.Mutex
	loaded bool
	rows   []map[string]event.Value
	err    error
	acct   mem.Account
}

func (c *cteBuffer) load(ctx context.Context) ([]map[string]event.Value, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loaded {
		return c.rows, c.err
	}
	budget := mem.BudgetFrom(ctx)
	c.acct.Init(budget, "cte")
	it, err := c.b.node(c.plan)
	if err != nil {
		c.err = err
		c.loaded = true
		return nil, err
	}
	defer func() { _ = it.Close() }()
	if err := it.Init(ctx); err != nil {
		c.acct.ReleaseAll()
		c.err = budget.Check(err)
		c.loaded = true
		return nil, c.err
	}
	rows, err := pipeline.DrainInto(ctx, it, &c.acct)
	if err != nil {
		c.acct.ReleaseAll()
		c.err = budget.Check(err)
		c.loaded = true
		return nil, c.err
	}
	c.rows = rows
	c.loaded = true
	return c.rows, nil
}

func (c *cteBuffer) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rows = nil
	c.acct.ReleaseAll()
}

type withIterator struct {
	body pipeline.Iterator
	bufs []*cteBuffer
}

func (w *withIterator) Init(ctx context.Context) error                    { return w.body.Init(ctx) }
func (w *withIterator) Next(ctx context.Context) (*pipeline.Batch, error) { return w.body.Next(ctx) }
func (w *withIterator) Close() error {
	err := w.body.Close()
	for _, buf := range w.bufs {
		buf.close()
	}
	return err
}

type cteRefIterator struct {
	buf       *cteBuffer
	batchSize int
	off       int
	rows      []map[string]event.Value
	ready     bool
}

func (r *cteRefIterator) Init(context.Context) error { return nil }
func (r *cteRefIterator) Close() error {
	r.rows = nil
	return nil
}

func (r *cteRefIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	if !r.ready {
		rows, err := r.buf.load(ctx)
		if err != nil {
			return nil, err
		}
		r.rows = rows
		r.ready = true
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.off >= len(r.rows) {
		return nil, nil
	}
	end := min(r.off+r.batchSize, len(r.rows))
	chunk := make([]map[string]event.Value, end-r.off)
	for i := r.off; i < end; i++ {
		chunk[i-r.off] = maps.Clone(r.rows[i])
	}
	r.off = end
	return pipeline.BatchFromRows(chunk), nil
}

func (b *builder) with(x *ir.With) (pipeline.Iterator, error) {
	prev := b.ctes
	scoped := make(map[string]*cteBuffer, len(prev)+len(x.CTEs))
	for k, v := range prev {
		scoped[k] = v
	}
	b.ctes = scoped
	defer func() { b.ctes = prev }()

	bufs := make([]*cteBuffer, 0, len(x.CTEs))
	for _, cte := range x.CTEs {
		// Snapshot builder state for this CTE so it sees earlier CTEs only.
		cteScope := make(map[string]*cteBuffer, len(scoped))
		for k, v := range scoped {
			cteScope[k] = v
		}
		subBuilder := &builder{opts: b.opts, ctes: cteScope}
		buf := &cteBuffer{b: subBuilder, plan: cte.Plan}
		scoped[cte.Name] = buf
		bufs = append(bufs, buf)
	}
	body, err := b.node(x.Body)
	if err != nil {
		return nil, err
	}
	return &withIterator{body: body, bufs: bufs}, nil
}

func (b *builder) cteRef(x *ir.CTERef) (pipeline.Iterator, error) {
	buf, ok := b.ctes[x.Name]
	if !ok {
		return nil, fmt.Errorf("physical: unknown CTE %s", ir.QuoteName(x.Name))
	}
	return &cteRefIterator{buf: buf, batchSize: b.batchSize()}, nil
}

func (b *builder) dedup(x *ir.Dedup) (pipeline.Iterator, error) {
	child, err := b.input(x)
	if err != nil {
		return nil, err
	}
	keys := make([]*pipeline.Expr, len(x.Keys))
	for i, k := range x.Keys {
		if keys[i], err = b.compile(k); err != nil {
			return nil, err
		}
	}
	return newDedupIterator(child, keys, x.Count, x.Nulls, x.Consecutive, b.batchSize()), nil
}

func (b *builder) join(x *ir.Join) (pipeline.Iterator, error) {
	left, err := b.node(x.Left)
	if err != nil {
		return nil, err
	}
	right, err := b.node(x.Right)
	if err != nil {
		return nil, err
	}
	j := &joinIterator{left: left, right: right, spec: x, batch: b.batchSize()}
	for _, k := range x.LeftKeys {
		p, err := b.compile(k)
		if err != nil {
			return nil, err
		}
		j.leftKeys = append(j.leftKeys, p)
	}
	for _, k := range x.RightKeys {
		p, err := b.compile(k)
		if err != nil {
			return nil, err
		}
		j.rightKeys = append(j.rightKeys, p)
	}
	if x.Cond != nil {
		if j.cond, err = b.cond(x.Cond); err != nil {
			return nil, err
		}
	}
	return j, nil
}

func (b *builder) extract(x *ir.Extract) (pipeline.Iterator, error) {
	child, err := b.input(x)
	if err != nil {
		return nil, err
	}
	src, err := b.compile(x.Source)
	if err != nil {
		return nil, err
	}
	re, err := regexp.Compile(x.Pattern)
	if err != nil {
		return nil, err
	}
	return newMapIterator(child, b.batchSize(), regexExtractor(src, re, x)), nil
}

func regexExtractor(src *pipeline.Expr, re *regexp.Regexp, x *ir.Extract) func(map[string]event.Value) []map[string]event.Value {
	groups := map[string]int{}
	for i, n := range re.SubexpNames() {
		if n != "" {
			groups[n] = i
		}
	}
	noMatch := event.NullValue()
	if x.NoMatchEmpty {
		noMatch = event.StringValue("")
	}
	return func(row map[string]event.Value) []map[string]event.Value {
		text, ok := textOf(src, row)
		if x.MaxMatches > 1 {
			var all [][]string
			if ok {
				all = re.FindAllStringSubmatch(text, x.MaxMatches)
			}
			for _, c := range x.Outputs {
				if len(all) == 0 {
					row[c.Name] = noMatch
					continue
				}
				vals := make([]event.Value, len(all))
				for i, m := range all {
					vals[i] = event.StringValue(m[groups[c.Name]])
				}
				row[c.Name] = event.ArrayValue(vals)
			}
			return []map[string]event.Value{row}
		}
		var m []string
		if ok {
			m = re.FindStringSubmatch(text)
		}
		for _, c := range x.Outputs {
			if m == nil {
				row[c.Name] = noMatch
				continue
			}
			row[c.Name] = event.StringValue(m[groups[c.Name]])
		}
		return []map[string]event.Value{row}
	}
}

func (b *builder) patterns(x *ir.Patterns) (pipeline.Iterator, error) {
	child, err := b.input(x)
	if err != nil {
		return nil, err
	}
	src, err := b.compile(x.Source)
	if err != nil {
		return nil, err
	}
	re, err := regexp.Compile(x.Regex)
	if err != nil {
		return nil, err
	}
	label := func(row map[string]event.Value) (string, string, bool) {
		text, ok := textOf(src, row)
		if !ok {
			return "", "", false
		}
		return re.ReplaceAllString(text, "<*>"), text, true
	}
	if !x.Aggregate {
		return newMapIterator(child, b.batchSize(), func(row map[string]event.Value) []map[string]event.Value {
			if p, _, ok := label(row); ok {
				row[x.Output] = event.StringValue(p)
			} else {
				row[x.Output] = event.NullValue()
			}
			return []map[string]event.Value{row}
		}), nil
	}
	groupExprs := make([]*pipeline.Expr, len(x.GroupBy))
	groupNames := make([]string, len(x.GroupBy))
	for i, g := range x.GroupBy {
		if groupExprs[i], err = b.compile(g); err != nil {
			return nil, err
		}
		if fr, ok := g.(*ir.FieldRef); ok {
			groupNames[i] = fr.Name
		}
	}
	return newBlockingIterator(child, b.batchSize(), func(ctx context.Context, acct *mem.Account, rows []map[string]event.Value) ([]map[string]event.Value, error) {
		type agg struct {
			row     map[string]event.Value
			count   int64
			samples []event.Value
		}
		index := map[string]*agg{}
		var order []string
		groupVals := make([]event.Value, len(groupExprs))
		for i, r := range rows {
			if i&255 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			p, text, ok := label(r)
			if !ok {
				continue
			}
			key := []byte(p)

			for i, ge := range groupExprs {
				key = exec.AppendKey(key, ge.Exec(r))
				groupVals[i], _ = ge.Value(r)
			}
			a, ok := index[string(key)]
			if !ok {
				out := map[string]event.Value{x.Output: event.StringValue(p)}
				for i, n := range groupNames {
					if n != "" {
						out[n] = groupVals[i]
					}
				}
				if err := acct.Add(pipeline.RowBytes(out) + int64(len(key)) + 128); err != nil {
					return nil, err
				}
				a = &agg{row: out}
				index[string(key)] = a
				order = append(order, string(key))
			}
			a.count++
			if len(a.samples) < x.MaxSamples {
				if err := acct.Add(48); err != nil {
					return nil, err
				}
				a.samples = append(a.samples, event.StringValue(text))
			}
		}
		out := make([]map[string]event.Value, 0, len(order))
		for i, k := range order {
			if i&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			a := index[k]
			a.row[ir.PatternCountColumn] = event.IntValue(a.count)
			a.row[ir.PatternSamplesColumn] = event.ArrayValue(a.samples)
			out = append(out, a.row)
		}
		return out, nil
	}), nil
}

// textOf returns the text of the value of src for row, false for a null or
// a field the row does not hold.
func textOf(src *pipeline.Expr, row map[string]event.Value) (string, bool) {
	v, ok := src.Value(row)
	if !ok || v.IsNull() {
		return "", false
	}
	if v.Type() == event.FieldTypeString {
		return v.AsString(), true
	}
	return v.String(), true
}
