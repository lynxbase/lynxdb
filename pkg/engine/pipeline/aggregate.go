package pipeline

import (
	"context"
	"math"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// AggFunc is one aggregate of rows, which the columnar executor's states
// compute: Agg of the values of Arg in the rows where Cond, when set, is
// true. Kind is the IR kind of its value.
type AggFunc struct {
	Alias string
	Agg   exec.RowAgg
	Arg   *Expr
	Cond  *Expr
	Kind  ir.Kind
}

// aggregator feeds rows to the groups of an exec.Accumulator. A group is
// the rows whose values in the key columns form one key of exec.AppendKey.
type aggregator struct {
	aggs   []AggFunc
	keys   []string
	kinds  []ir.Kind
	acc    *exec.Accumulator
	args   []exec.Value
	vals   []exec.Value
	fields fields
	key    []byte
	groups map[string]int
	// order holds the key of every group in the order the groups came.
	order []string
	acct  mem.Account
}

func (a *aggregator) setBudget(b *mem.Budget, op string) {
	a.acct.Init(b, op)
	a.acc.SetBudget(b, op)
}

func (a *aggregator) release() {
	a.groups = nil
	a.order = nil
	a.acc.Release()
	a.acct.ReleaseAll()
}

func newAggregator(aggs []AggFunc, keys []string, kinds []ir.Kind) (*aggregator, error) {
	specs := make([]exec.RowAgg, len(aggs))
	for i, a := range aggs {
		specs[i] = a.Agg
	}
	acc, err := exec.NewAccumulator(specs)
	if err != nil {
		return nil, err
	}

	return &aggregator{aggs: aggs, keys: keys, kinds: kinds, acc: acc, args: make([]exec.Value, len(aggs)), groups: map[string]int{}}, nil
}

// group returns the number of the group of row, which it adds when it is
// new.
func (a *aggregator) group(row map[string]event.Value) int {
	a.fields.reset(row)
	a.key = a.key[:0]
	for _, k := range a.keys {
		a.key = exec.AppendKey(a.key, a.fields.Field(k))
	}
	g, ok := a.groups[string(a.key)]
	if !ok {
		g = len(a.order)
		ks := string(a.key)
		a.groups[ks] = g
		prevCap := cap(a.order)
		a.order = append(a.order, ks)
		_ = a.acct.Add(int64(len(ks)) + 32 + 16*int64(cap(a.order)-prevCap))
	}

	return g
}

// read sets args to the arguments of the aggregates for row and returns the
// time of row; the bytes of args stay valid until the next read.
func (a *aggregator) read(row map[string]event.Value) int64 {
	for i, f := range a.aggs {
		switch {
		case f.Agg.Rows, f.Cond != nil && !f.Cond.True(row):
			a.args[i] = exec.Value{}
		default:
			a.args[i] = f.Arg.Exec(row)
		}
	}
	if t, ok := row[ir.TimeColumn]; ok && t.Type() == event.FieldTypeTimestamp {
		return t.AsTimestamp().UnixNano()
	}

	return math.MinInt64
}

// add adds row to group g.
func (a *aggregator) add(g int, row map[string]event.Value) {
	at := a.read(row)
	a.acc.Add(g, a.args, at)
}

// set gives row the values of the aggregates of group g.
func (a *aggregator) set(g int, row map[string]event.Value) {
	a.vals = a.acc.Result(g, a.vals[:0])
	for i, f := range a.aggs {
		row[f.Alias] = RowValue(a.vals[i], f.Kind)
	}
}

// keyRow returns a row of the values of the keys of group g.
func (a *aggregator) keyRow(g int) map[string]event.Value {
	row := make(map[string]event.Value, len(a.keys)+len(a.aggs))
	key := []byte(a.order[g])
	for i, k := range a.keys {
		var v exec.Value
		v, key = exec.KeyValue(key)
		row[k] = RowValue(v, a.kinds[i])
	}

	return row
}

// AggregateIterator groups its input by the values of key columns and
// gives one row per group: the keys and the aggregates.
type AggregateIterator struct {
	child   Iterator
	agg     *aggregator
	offset  int
	emitted bool
}

// NewAggregateIterator returns the aggregation of the rows of child by the
// columns of groupBy, whose IR kinds kinds gives.
func NewAggregateIterator(child Iterator, aggs []AggFunc, groupBy []string, kinds []ir.Kind) (*AggregateIterator, error) {
	agg, err := newAggregator(aggs, groupBy, kinds)
	if err != nil {
		return nil, err
	}

	return &AggregateIterator{child: child, agg: agg}, nil
}

func (a *AggregateIterator) Init(ctx context.Context) error {
	a.agg.setBudget(mem.BudgetFrom(ctx), "stats")

	return a.child.Init(ctx)
}

func (a *AggregateIterator) Close() error {
	a.agg.release()

	return a.child.Close()
}

func (a *AggregateIterator) Next(ctx context.Context) (*Batch, error) {
	budget := mem.BudgetFrom(ctx)
	if err := budget.Check(ctx.Err()); err != nil {
		return nil, err
	}
	if !a.emitted {
		row := map[string]event.Value{}
		for {
			if err := ctx.Err(); err != nil {
				return nil, budget.Check(err)
			}
			batch, err := a.child.Next(ctx)
			if err != nil {
				return nil, budget.Check(err)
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
				a.agg.add(a.agg.group(row), row)
			}
			if err := budget.Err(); err != nil {
				return nil, err
			}
		}
		if err := a.agg.acct.Flush(); err != nil {
			return nil, err
		}
		a.emitted = true
		groups := len(a.agg.order)
		if groups == 0 && len(a.agg.keys) == 0 {
			// Without keys there is one group, also of no rows.
			a.agg.order = append(a.agg.order, "")
		}
	}
	if a.offset == len(a.agg.order) {
		return nil, nil
	}
	end := min(len(a.agg.order), a.offset+DefaultBatchSize)
	out := NewBatch(end - a.offset)
	for g := a.offset; g < end; g++ {
		r := a.agg.keyRow(g)
		a.agg.set(g, r)
		out.AddRow(r)
	}
	a.offset = end
	return out, nil
}

// EventStatsIterator gives every row the aggregates of the rows of its
// group.
type EventStatsIterator struct {
	child     Iterator
	agg       *aggregator
	rows      []map[string]event.Value
	group     []int
	batchSize int
	offset    int
	emitted   bool
	acct      mem.Account
}

// NewEventStatsIterator returns the operator that gives each row of child
// the aggregates of the rows that share its values of groupBy.
func NewEventStatsIterator(child Iterator, aggs []AggFunc, groupBy []string, batchSize int) (*EventStatsIterator, error) {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	agg, err := newAggregator(aggs, groupBy, nil)
	if err != nil {
		return nil, err
	}

	return &EventStatsIterator{child: child, agg: agg, batchSize: batchSize}, nil
}

func (e *EventStatsIterator) Init(ctx context.Context) error {
	b := mem.BudgetFrom(ctx)
	e.agg.setBudget(b, "eventstats")
	e.acct.Init(b, "eventstats")

	return e.child.Init(ctx)
}

func (e *EventStatsIterator) Close() error {
	e.rows = nil
	e.group = nil
	e.agg.release()
	e.acct.ReleaseAll()

	return e.child.Close()
}

func (e *EventStatsIterator) Next(ctx context.Context) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !e.emitted {
		budget := mem.BudgetFrom(ctx)
		for {
			if err := ctx.Err(); err != nil {
				return nil, budget.Check(err)
			}
			batch, err := e.child.Next(ctx)
			if err != nil {
				return nil, budget.Check(err)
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
				row := batch.Row(i)
				g := e.agg.group(row)
				e.agg.add(g, row)
				prevCap := cap(e.rows)
				e.rows, e.group = append(e.rows, row), append(e.group, g)
				if err := e.acct.Add(RowBytes(row) + 16*int64(cap(e.rows)-prevCap)); err != nil {
					return nil, err
				}
			}
			if err := budget.Err(); err != nil {
				return nil, err
			}
		}
		if err := e.acct.Flush(); err != nil {
			return nil, err
		}
		e.emitted = true
	}
	if e.offset >= len(e.rows) {
		return nil, nil
	}
	end := min(e.offset+e.batchSize, len(e.rows))
	for i := e.offset; i < end; i++ {
		e.agg.set(e.group[i], e.rows[i])
	}
	batch := BatchFromRows(e.rows[e.offset:end])
	e.offset = end

	return batch, nil
}

// StreamStatsIterator gives every row the aggregates of the rows of its
// group that came before it, and of itself when current is set: all of
// them, or the last window of them.
type StreamStatsIterator struct {
	child   Iterator
	agg     *aggregator
	window  int
	current bool
	// recent holds, for a window, what the aggregates read of the last rows
	// of every group.
	recent map[int][]windowRow
}

// windowRow is what the aggregates read of a row of a window: their
// arguments, with bytes of their own, and the time of the row.
type windowRow struct {
	args []exec.Value
	at   int64
}

// NewStreamStatsIterator returns the operator of running aggregates over
// the rows of child by the columns of groupBy, over a window of the last
// rows of a group when window is positive.
func NewStreamStatsIterator(child Iterator, aggs []AggFunc, groupBy []string, window int, current bool) (*StreamStatsIterator, error) {
	agg, err := newAggregator(aggs, groupBy, nil)
	if err != nil {
		return nil, err
	}

	return &StreamStatsIterator{child: child, agg: agg, window: window, current: current, recent: map[int][]windowRow{}}, nil
}

func (s *StreamStatsIterator) Init(ctx context.Context) error {
	s.agg.setBudget(mem.BudgetFrom(ctx), "streamstats")

	return s.child.Init(ctx)
}

func (s *StreamStatsIterator) Close() error {
	s.recent = nil
	s.agg.release()

	return s.child.Close()
}

func (s *StreamStatsIterator) Next(ctx context.Context) (*Batch, error) {
	budget := mem.BudgetFrom(ctx)
	if err := budget.Err(); err != nil {
		return nil, err
	}
	batch, err := s.child.Next(ctx)
	if batch == nil || err != nil {
		return nil, budget.Check(err)
	}
	rows := make([]map[string]event.Value, batch.Len)
	for i := range rows {
		if i&1023 == 0 {
			if err := budget.Check(ctx.Err()); err != nil {
				return nil, err
			}
		}
		row := batch.Row(i)
		g := s.agg.group(row)
		// The aggregates read the row before it gets their values, which
		// may replace the fields that they read.
		at := s.agg.read(row)
		if s.window <= 0 {
			if s.current {
				s.agg.acc.Add(g, s.agg.args, at)
			}
			s.agg.set(g, row)
			if !s.current {
				s.agg.acc.Add(g, s.agg.args, at)
			}
			rows[i] = row

			continue
		}
		// A window of rows is aggregated anew for every row.
		recent := s.recent[g]
		if s.current {
			recent = s.keep(recent, at)
		}
		s.agg.acc.Reset(g)
		for j, r := range recent {
			if j&1023 == 1023 {
				if err := budget.Check(ctx.Err()); err != nil {
					return nil, err
				}
			}
			s.agg.acc.Add(g, r.args, r.at)
		}
		s.agg.set(g, row)
		if !s.current {
			recent = s.keep(recent, at)
		}
		s.recent[g] = recent
		rows[i] = row
	}

	return BatchFromRows(rows), nil
}

// keep appends to recent a copy of the arguments of the last read, of a row
// at time at, after dropping the oldest row when recent holds a full window.
func (s *StreamStatsIterator) keep(recent []windowRow, at int64) []windowRow {
	var r windowRow
	if len(recent) == s.window {
		// The row that leaves the window gives its memory to the new one.
		r = recent[0]
		recent = append(recent[:0], recent[1:]...)
	} else {
		_ = s.agg.acct.Add(32 + int64(len(s.agg.args))*int64(unsafe.Sizeof(exec.Value{})))
		r.args = make([]exec.Value, len(s.agg.args))
	}
	for i, v := range s.agg.args {
		if v.Bytes != nil {
			prev := cap(r.args[i].Bytes)
			v.Bytes = append(r.args[i].Bytes[:0], v.Bytes...)
			_ = s.agg.acct.Add(int64(cap(v.Bytes) - prev))
		}
		r.args[i] = v
	}
	r.at = at

	return append(recent, r)
}
