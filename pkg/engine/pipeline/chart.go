package pipeline

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"unsafe"

	"github.com/lynxbase/lynxdb/internal/querysort"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// ChartSeriesSpec describes single-pass chart series aggregation, ranking,
// and OTHER folding in the row pipeline.
type ChartSeriesSpec struct {
	RowKeys    []string
	RowKinds   []ir.Kind
	SeriesKey  string
	SeriesExpr *Expr
	LabelExpr  *Expr
	Aggs       []AggFunc
	ValueAgg   int
	Limit      int
	Bottom     bool
	UseOther   bool
	UseNull    bool
	NullStr    string
	OtherStr   string
}

type chartGroup struct {
	rowKey   string
	seriesID int32
	other    bool
}

type chartRank struct {
	id       int32
	label    string
	ints     vec.Int128
	floats   float64
	hasFloat bool
	hasVal   bool
}

func (r *chartRank) add(v exec.Value) {
	switch v.Kind {
	case vec.KindInt:
		r.ints.AddInt64(v.Int)
		r.hasVal = true
	case vec.KindFloat:
		r.floats += v.Float
		r.hasFloat = true
		r.hasVal = true
	case vec.KindString:
		if n, ok := exec.NumberText(v.Bytes); ok {
			r.add(n)
		}
	}
}

func (r *chartRank) value() exec.Value {
	if !r.hasVal {
		return exec.Value{}
	}
	if !r.hasFloat {
		if n, ok := r.ints.Int64(); ok {
			return exec.Value{Kind: vec.KindInt, Int: n}
		}
	}

	return exec.Value{Kind: vec.KindFloat, Float: r.ints.Float64() + r.floats}
}

// ChartSeriesIterator aggregates rows by (rowKeys, formatted series), ranks
// series by the sum of ValueAgg across row keys, and folds or drops series
// outside Limit without buffering input rows.
type ChartSeriesIterator struct {
	acct      mem.Account
	child     Iterator
	spec      ChartSeriesSpec
	acc       *exec.Accumulator
	args      []exec.Value
	vals      []exec.Value
	fields    fields
	key       []byte
	nullBytes []byte
	emitted   bool
}

// NewChartSeriesIterator returns the row-pipeline operator for ChartSeries.
func NewChartSeriesIterator(child Iterator, spec ChartSeriesSpec) (*ChartSeriesIterator, error) {
	specs := make([]exec.RowAgg, len(spec.Aggs))
	for i, a := range spec.Aggs {
		specs[i] = a.Agg
	}
	acc, err := exec.NewAccumulator(specs)
	if err != nil {
		return nil, err
	}

	return &ChartSeriesIterator{
		child:     child,
		spec:      spec,
		acc:       acc,
		args:      make([]exec.Value, len(spec.Aggs)),
		nullBytes: []byte(spec.NullStr),
	}, nil
}

func (c *ChartSeriesIterator) Init(ctx context.Context) error {
	b := mem.BudgetFrom(ctx)
	c.acct.Init(b, "chart")
	c.acc.SetBudget(b, "chart")
	return c.child.Init(ctx)
}

func (c *ChartSeriesIterator) Close() error {
	c.acct.ReleaseAll()
	c.acc.Release()

	return c.child.Close()
}

func (c *ChartSeriesIterator) readArgs(row map[string]event.Value) int64 {
	for i, f := range c.spec.Aggs {
		switch {
		case f.Agg.Rows, f.Cond != nil && !f.Cond.True(row):
			c.args[i] = exec.Value{}
		default:
			c.args[i] = f.Arg.Exec(row)
		}
	}
	if t, ok := row[ir.TimeColumn]; ok && t.Type() == event.FieldTypeTimestamp {
		return t.AsTimestamp().UnixNano()
	}

	return math.MinInt64
}

func (c *ChartSeriesIterator) Next(ctx context.Context) (*Batch, error) {
	if c.emitted {
		return nil, nil
	}

	budget := mem.BudgetFrom(ctx)
	seriesMap := map[string]int32{}
	var seriesLabels []string
	groups := map[string]int{}
	var meta []chartGroup

	row := map[string]event.Value{}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := c.child.Next(ctx)
		if err != nil {
			return nil, err
		}
		if batch == nil {
			break
		}
		for i := 0; i < batch.Len; i++ {
			if i&1023 == 0 {
				if err := budget.Check(ctx.Err()); err != nil {
					return nil, err
				}
			}
			batch.RowInto(i, row)
			labelBytes, ok := c.formatSeries(row)
			if !ok {
				continue
			}
			sid, seen := seriesMap[string(labelBytes)]
			if !seen {
				if err := c.acct.Add(128 + int64(len(labelBytes))); err != nil {
					return nil, err
				}
				lbl := string(labelBytes)
				sid = int32(len(seriesLabels))
				seriesMap[lbl] = sid
				seriesLabels = append(seriesLabels, lbl)
			}
			c.fields.reset(row)
			c.key = c.key[:0]
			for _, k := range c.spec.RowKeys {
				c.key = exec.AppendKey(c.key, c.fields.Field(k))
			}
			rowKeyEnd := len(c.key)
			c.key = binary.LittleEndian.AppendUint32(c.key, uint32(sid))
			g, exists := groups[string(c.key)]
			if !exists {
				if err := c.acct.Add(96 + int64(len(c.key))); err != nil {
					return nil, err
				}
				fullKey := string(c.key)
				g = len(meta)
				groups[fullKey] = g
				meta = append(meta, chartGroup{rowKey: fullKey[:rowKeyEnd], seriesID: sid})
			}
			at := c.readArgs(row)
			c.acc.Add(g, c.args, at)
		}
	}
	if err := c.acct.Flush(); err != nil {
		return nil, err
	}
	c.emitted = true

	if len(meta) == 0 {
		return NewBatch(0), nil
	}

	if err := c.acct.ReserveNow(int64(len(meta)) * 8); err != nil {
		return nil, err
	}
	var surviving []int
	var floats []bool
	if c.spec.Limit > 0 && len(seriesLabels) > c.spec.Limit {
		if err := c.acct.ReserveNow(int64(len(seriesLabels)) * (int64(unsafe.Sizeof(chartRank{})) + 1)); err != nil {
			return nil, err
		}
		ranks := make([]chartRank, len(seriesLabels))
		for i, lbl := range seriesLabels {
			if i&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			ranks[i] = chartRank{id: int32(i), label: lbl}
		}
		for g := range meta {
			if g&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			c.vals = c.acc.Result(g, c.vals[:0])
			ranks[meta[g].seriesID].add(c.vals[c.spec.ValueAgg])
		}
		if err := querysort.Sort(ctx, ranks, func(a, b chartRank) int {
			if cmp := exec.Compare(a.value(), b.value(), !c.spec.Bottom, false); cmp != 0 {
				return cmp
			}

			return exec.Compare(
				exec.Value{Kind: vec.KindString, Bytes: []byte(a.label)},
				exec.Value{Kind: vec.KindString, Bytes: []byte(b.label)},
				false, true,
			)
		}); err != nil {
			return nil, err
		}
		kept := make([]bool, len(seriesLabels))
		for i := 0; i < c.spec.Limit; i++ {
			kept[ranks[i].id] = true
		}

		if !c.spec.UseOther {
			surviving = make([]int, 0, len(meta))
			for g := range meta {
				if g&1023 == 0 && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if kept[meta[g].seriesID] {
					surviving = append(surviving, g)
				}
			}
		} else {
			otherSID, hasOther := seriesMap[c.spec.OtherStr]
			otherGroup := map[string]int{}
			surviving = make([]int, 0, len(meta))
			for g := range meta {
				if g&1023 == 0 && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if kept[meta[g].seriesID] {
					surviving = append(surviving, g)
					if hasOther && meta[g].seriesID == otherSID {
						otherGroup[meta[g].rowKey] = g
					}
				}
			}
			for g := range meta {
				if g&1023 == 0 && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if kept[meta[g].seriesID] {
					continue
				}
				if dst, ok := otherGroup[meta[g].rowKey]; ok {
					ok, err := c.acc.MergeContext(ctx, dst, g)
					if err != nil {
						return nil, budget.Check(err)
					}
					if !ok {
						return nil, fmt.Errorf("pipeline: chart series cannot merge aggregate state")
					}
				} else {
					otherGroup[meta[g].rowKey] = g
					meta[g].other = true
					surviving = append(surviving, g)
				}
			}
		}
		floats = c.acc.ArgFloats(surviving)
	} else {
		surviving = make([]int, len(meta))
		for g := range meta {
			if g&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			surviving[g] = g
		}
	}

	width := len(c.spec.RowKeys) + 1 + len(c.spec.Aggs)
	if err := c.acct.ReserveNow(int64(len(surviving)) * int64(width) * eventValueSize); err != nil {
		return nil, err
	}
	out := NewBatch(len(surviving))
	r := make(map[string]event.Value, width)
	for i, g := range surviving {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		m := &meta[g]
		key := []byte(m.rowKey)
		for i, k := range c.spec.RowKeys {
			var v exec.Value
			v, key = exec.KeyValue(key)
			r[k] = RowValue(v, c.spec.RowKinds[i])
		}
		if m.other {
			r[c.spec.SeriesKey] = event.StringValue(c.spec.OtherStr)
		} else {
			r[c.spec.SeriesKey] = event.StringValue(seriesLabels[m.seriesID])
		}
		c.vals = c.acc.ResultWithFloats(g, c.vals[:0], floats)
		for i, f := range c.spec.Aggs {
			r[f.Alias] = RowValue(c.vals[i], f.Kind)
		}
		out.AddRow(r)
	}

	return out, nil
}

func (c *ChartSeriesIterator) formatSeries(row map[string]event.Value) ([]byte, bool) {
	sv := c.spec.SeriesExpr.Exec(row)
	if sv.IsNull() {
		if !c.spec.UseNull {
			return nil, false
		}

		return c.nullBytes, true
	}
	if sv.Kind == vec.KindString {
		return sv.Bytes, true
	}
	lv := c.spec.LabelExpr.Exec(row)
	if lv.IsNull() {
		if !c.spec.UseNull {
			return nil, false
		}

		return c.nullBytes, true
	}

	return lv.Bytes, true
}
