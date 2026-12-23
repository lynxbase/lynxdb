package physical

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"unsafe"

	"github.com/lynxbase/lynxdb/internal/querysort"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/engine/pipeline"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// mapIterator streams rows through f, which returns zero or more rows per
// input row.
type mapIterator struct {
	child pipeline.Iterator
	batch int
	f     func(map[string]event.Value) []map[string]event.Value
}

func newMapIterator(child pipeline.Iterator, batch int, f func(map[string]event.Value) []map[string]event.Value) *mapIterator {
	return &mapIterator{child: child, batch: batch, f: f}
}

func (m *mapIterator) Init(ctx context.Context) error { return m.child.Init(ctx) }
func (m *mapIterator) Close() error                   { return m.child.Close() }

func (m *mapIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	for {
		in, err := m.child.Next(ctx)
		if err != nil || in == nil {
			return nil, err
		}
		var out []map[string]event.Value
		for i := 0; i < in.Len; i++ {
			if i&255 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			out = append(out, m.f(in.Row(i))...)
		}
		if len(out) > 0 {
			return pipeline.BatchFromRows(out), nil
		}
	}
}

type blockingOp func(context.Context, *mem.Account, []map[string]event.Value) ([]map[string]event.Value, error)

// blockingIterator collects its whole input and emits f's result.
type blockingIterator struct {
	child  pipeline.Iterator
	batch  int
	f      blockingOp
	out    []map[string]event.Value
	off    int
	done   bool
	budget *mem.Budget
	acct   mem.Account
}

func newBlockingIterator(child pipeline.Iterator, batch int, f blockingOp) *blockingIterator {
	return &blockingIterator{child: child, batch: batch, f: f}
}

func (b *blockingIterator) Init(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	b.acct.Init(budget, "query")
	if err := b.child.Init(ctx); err != nil {
		b.acct.ReleaseAll()
		return err
	}
	b.budget = budget
	b.budget.RegisterSpillable()

	return nil
}

func (b *blockingIterator) Close() error {
	b.out = nil
	b.acct.ReleaseAll()
	if b.budget != nil {
		b.budget.UnregisterSpillable()
		b.budget = nil
	}

	return b.child.Close()
}

func (b *blockingIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	if !b.done {
		budget := mem.BudgetFrom(ctx)
		rows, err := pipeline.DrainInto(ctx, b.child, &b.acct)
		if err != nil {
			return nil, err
		}
		b.out, err = b.f(ctx, &b.acct, rows)
		if err != nil {
			return nil, budget.Check(err)
		}
		if err := b.acct.Flush(); err != nil {
			return nil, err
		}
		b.done = true
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.off >= len(b.out) {
		return nil, nil
	}
	end := min(b.off+b.batch, len(b.out))
	batch := pipeline.BatchFromRows(b.out[b.off:end])
	b.off = end
	return batch, nil
}

func sortByTimeDesc(ctx context.Context, acct *mem.Account, rows []map[string]event.Value) ([]map[string]event.Value, error) {
	// The times are converted once per row, and the rows sorted with them.
	type timed struct {
		at  exec.Value
		row map[string]event.Value
	}
	size := int64(len(rows)) * int64(unsafe.Sizeof(timed{}))
	if err := acct.ReserveNow(size); err != nil {
		return nil, err
	}
	defer acct.Release(size)
	byTime := make([]timed, len(rows))
	for i, r := range rows {
		if i&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		byTime[i].at, _ = pipeline.ExecValue(r[ir.TimeColumn], nil)
		byTime[i].row = r
	}
	if err := querysort.Stable(ctx, byTime, func(a, b timed) int { return exec.Compare(a.at, b.at, true, false) }); err != nil {
		return nil, err
	}
	for i := range byTime {
		if i&4095 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		rows[i] = byTime[i].row
	}
	return rows, nil
}

func hasObjectPrefix(name, prefix string) bool {
	return len(name) > len(prefix) && name[len(prefix)] == '.' && strings.HasPrefix(name, prefix)
}

func newRenameIterator(child pipeline.Iterator, renames []ir.Rename) pipeline.Iterator {
	return newMapIterator(child, 0, func(row map[string]event.Value) []map[string]event.Value {
		for _, rn := range renames {
			if !ir.IsNamePattern(rn.From) {
				if rn.From == rn.To {
					continue
				}
				v, hasExact := row[rn.From]
				var moved map[string]event.Value
				for k, mv := range row {
					if hasObjectPrefix(k, rn.From) {
						if moved == nil {
							moved = map[string]event.Value{}
						}
						moved[rn.To+k[len(rn.From):]] = mv
						delete(row, k)
					}
				}
				if hasExact || len(moved) > 0 {
					delete(row, rn.From)
					delete(row, rn.To)
					if len(moved) > 0 {
						for k := range row {
							if hasObjectPrefix(k, rn.To) {
								delete(row, k)
							}
						}
					}
					if hasExact {
						row[rn.To] = v
					}
					for k, mv := range moved {
						row[k] = mv
					}
				}
				continue
			}
			moved := map[string]event.Value{}
			for k, v := range row {
				if to, ok := ir.RenameTarget(rn, k); ok {
					moved[to] = v
					delete(row, k)
				}
			}
			for k, v := range moved {
				row[k] = v
			}
		}
		return []map[string]event.Value{row}
	})
}

// zipIterator pairs rows of two inputs by position.
type zipIterator struct {
	left, right pipeline.Iterator
	override    bool
	batch       int
	rightRows   []map[string]event.Value
	loaded      bool
	pos         int
	leftDone    bool
	acct        mem.Account
}

func newZipIterator(left, right pipeline.Iterator, override bool, batch int) *zipIterator {
	return &zipIterator{left: left, right: right, override: override, batch: batch}
}

func (z *zipIterator) Init(ctx context.Context) error {
	z.acct.Init(mem.BudgetFrom(ctx), "appendcols")
	if err := z.left.Init(ctx); err != nil {
		return err
	}
	if err := z.right.Init(ctx); err != nil {
		z.left.Close()
		return err
	}
	return nil
}

func (z *zipIterator) Close() error {
	z.rightRows = nil
	z.acct.ReleaseAll()
	return errors.Join(z.left.Close(), z.right.Close())
}

func (z *zipIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !z.loaded {
		rows, err := pipeline.DrainInto(ctx, z.right, &z.acct)
		if err != nil {
			return nil, err
		}
		z.rightRows, z.loaded = rows, true
	}
	if !z.leftDone {
		in, err := z.left.Next(ctx)
		if err != nil {
			return nil, err
		}
		if in != nil {
			out := make([]map[string]event.Value, in.Len)
			for i := 0; i < in.Len; i++ {
				row := in.Row(i)
				if z.pos < len(z.rightRows) {
					for k, v := range z.rightRows[z.pos] {
						if _, exists := row[k]; !exists || z.override {
							row[k] = v
						}
					}
				}
				z.pos++
				out[i] = row
			}
			return pipeline.BatchFromRows(out), nil
		}
		z.leftDone = true
	}
	if z.pos >= len(z.rightRows) {
		return nil, nil
	}
	end := min(z.pos+z.batch, len(z.rightRows))
	b := pipeline.BatchFromRows(z.rightRows[z.pos:end])
	z.pos = end
	return b, nil
}

// keyOf returns the key of the values of exprs for row, which two rows
// share when the values group alike, a NULL grouping with a NULL; null
// reports a null value.
func keyOf(exprs []*pipeline.Expr, row map[string]event.Value) (key string, null bool) {
	var b []byte
	for _, e := range exprs {
		v := e.Exec(row)
		null = null || v.IsNull()
		b = exec.AppendKey(b, v)
	}
	return string(b), null
}

type dedupIterator struct {
	child       pipeline.Iterator
	keys        []*pipeline.Expr
	count       int64
	nulls       ir.DedupNulls
	consecutive bool
	batch       int
	seen        map[string]int64
	last        string
	run         int64
	budget      *mem.Budget
	acct        mem.Account
}

func newDedupIterator(child pipeline.Iterator, keys []*pipeline.Expr, count int64, nulls ir.DedupNulls, consecutive bool, batch int) pipeline.Iterator {
	return &dedupIterator{
		child:       child,
		keys:        keys,
		count:       count,
		nulls:       nulls,
		consecutive: consecutive,
		batch:       batch,
		seen:        map[string]int64{},
	}
}

func (d *dedupIterator) Init(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	d.acct.Init(budget, "dedup")
	if err := d.child.Init(ctx); err != nil {
		d.acct.ReleaseAll()
		return err
	}
	d.budget = budget
	d.budget.RegisterSpillable()

	return nil
}

func (d *dedupIterator) Close() error {
	d.seen = nil
	d.acct.ReleaseAll()
	if d.budget != nil {
		d.budget.UnregisterSpillable()
		d.budget = nil
	}

	return d.child.Close()
}

func (d *dedupIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	budget := mem.BudgetFrom(ctx)
	for {
		if err := ctx.Err(); err != nil {
			return nil, budget.Check(err)
		}
		in, err := d.child.Next(ctx)
		if err != nil || in == nil {
			return nil, budget.Check(err)
		}
		var out []map[string]event.Value
		for i := 0; i < in.Len; i++ {
			row := in.Row(i)
			k, null := keyOf(d.keys, row)
			if null && d.nulls != ir.DedupNullGroups {
				if d.nulls == ir.DedupKeepNulls {
					out = append(out, row)
				}
				continue
			}
			if d.consecutive {
				if k == d.last {
					d.run++
				} else {
					d.last, d.run = k, 1
				}
				if d.run <= d.count {
					out = append(out, row)
				}
				continue
			}
			prev := d.seen[k]
			if prev == 0 {
				if err := d.acct.Add(int64(len(k)) + 32); err != nil {
					return nil, err
				}
			}
			d.seen[k] = prev + 1
			if prev+1 <= d.count {
				out = append(out, row)
			}
		}
		if len(out) > 0 {
			return pipeline.BatchFromRows(out), nil
		}
	}
}

// joinIterator is a hash join: it builds a table of the right input keyed
// by the right key expressions and probes it with each left row.
type joinIterator struct {
	left, right         pipeline.Iterator
	spec                *ir.Join
	leftKeys, rightKeys []*pipeline.Expr
	cond                *pipeline.Expr
	batch               int

	table   map[string][]int
	rows    []map[string]event.Value
	matched []bool
	built   bool
	// A left row can span many output batches. A cross join uses the
	// candidate offset directly as a right row number.
	input                     *pipeline.Batch
	leftRow, scratch          map[string]event.Value
	candidates                []int
	pos, candidate, end, tail int
	hits                      int64
	leftDone                  bool
	buildBytes, probeBytes    int64
	budget                    *mem.Budget
	acct                      mem.Account
}

func (j *joinIterator) Init(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	j.acct.Init(budget, "join")
	if err := j.left.Init(ctx); err != nil {
		j.acct.ReleaseAll()
		return err
	}
	if err := j.right.Init(ctx); err != nil {
		j.left.Close()
		j.acct.ReleaseAll()
		return err
	}
	j.budget = budget
	j.budget.RegisterSpillable()
	j.leftRow = make(map[string]event.Value)
	j.scratch = make(map[string]event.Value)
	return nil
}

func (j *joinIterator) Close() error {
	j.input, j.leftRow, j.scratch, j.candidates = nil, nil, nil, nil
	j.rows = nil
	j.matched = nil
	j.table = nil
	j.acct.ReleaseAll()
	if j.budget != nil {
		j.budget.UnregisterSpillable()
		j.budget = nil
	}
	return errors.Join(j.left.Close(), j.right.Close())
}

func (j *joinIterator) build(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	rows, err := pipeline.DrainInto(ctx, j.right, &j.acct)
	if err != nil {
		return err
	}
	j.rows = rows
	// Reserve matched slice and initial hash table bucket capacity before allocating.
	baseBytes := int64(len(rows))
	if len(j.leftKeys) > 0 {
		baseBytes += int64(len(rows)) * 48
	}
	if err := j.acct.ReserveNow(baseBytes); err != nil {
		j.rows = nil
		j.acct.ReleaseAll()

		return err
	}
	j.matched = make([]bool, len(rows))
	if len(j.leftKeys) == 0 {
		j.built = true
		return nil
	}
	j.table = make(map[string][]int, len(rows))
	for i, r := range rows {
		if i&0x3FF == 0 {
			if err := ctx.Err(); err != nil {
				j.rows, j.matched, j.table = nil, nil, nil
				j.acct.ReleaseAll()

				return budget.Check(err)
			}
		}
		k, null := keyOf(j.rightKeys, r)
		if null {
			continue
		}
		prev := j.table[k]
		prevCap := cap(prev)
		next := append(prev, i)
		j.table[k] = next
		delta := 8 * int64(cap(next)-prevCap)
		if prev == nil {
			delta += int64(len(k))
		}
		if err := j.acct.Add(delta); err != nil {
			j.rows, j.matched, j.table = nil, nil, nil
			j.acct.ReleaseAll()

			return err
		}
	}
	if err := j.acct.Flush(); err != nil {
		j.rows, j.matched, j.table = nil, nil, nil
		j.acct.ReleaseAll()

		return err
	}
	j.built = true
	return nil
}

func (j *joinIterator) combine(l, r map[string]event.Value) map[string]event.Value {
	out := j.scratch
	clear(out)
	for k, v := range l {
		out[k] = v
	}
	for k, v := range r {
		if _, dup := out[k]; dup && j.spec.Collision == ir.CollisionLeft {
			continue
		}
		out[k] = v
	}
	if q := j.spec.LeftQualifier; q != "" {
		for k, v := range l {
			out[q+"."+k] = v
		}
	}
	if q := j.spec.RightQualifier; q != "" {
		for k, v := range r {
			out[q+"."+k] = v
		}
	}
	return out
}

func (j *joinIterator) condTrue(row map[string]event.Value) bool {
	if j.cond == nil {
		return true
	}
	return j.cond.True(row)
}

func (j *joinIterator) startRow() {
	j.input.RowInto(j.pos, j.leftRow)
	j.pos++
	j.hits, j.candidate = 0, 0
	if len(j.leftKeys) == 0 {
		j.end = len(j.rows)
		return
	}
	j.candidates = nil
	if key, null := keyOf(j.leftKeys, j.leftRow); !null {
		j.candidates = j.table[key]
	}
	j.end = len(j.candidates)
}

func (j *joinIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	budget := mem.BudgetFrom(ctx)
	if err := budget.Check(ctx.Err()); err != nil {
		return nil, err
	}
	if !j.built {
		if err := j.build(ctx); err != nil {
			return nil, err
		}
		j.buildBytes = j.acct.Held()
	}
	// The consumer owns the preceding output from here on.
	if err := j.acct.SetNow(j.buildBytes + j.probeBytes); err != nil {
		return nil, err
	}
	out := pipeline.NewBatch(j.batch)
	charged := 0
	kind := j.spec.Kind
	for steps := 0; out.Len < j.batch; steps++ {
		if steps&255 == 0 {
			if err := budget.Check(ctx.Err()); err != nil {
				return nil, err
			}
			if budget != nil && out.Len != charged {
				charged = out.Len
				if err := j.acct.SetNow(j.buildBytes + j.probeBytes + pipeline.BatchBytes(out)); err != nil {
					return nil, err
				}
			}
		}
		if j.leftDone {
			if (kind != ir.JoinRight && kind != ir.JoinFull) || j.tail == len(j.rows) {
				break
			}
			i := j.tail
			j.tail++
			if !j.matched[i] {
				out.AddRow(j.combine(nil, j.rows[i]))
			}
			continue
		}
		if j.candidate == j.end {
			if j.input == nil || j.pos == j.input.Len {
				in, err := j.left.Next(ctx)
				if err != nil {
					return nil, err
				}
				j.input, j.pos = in, 0
				j.leftDone = in == nil
				if budget != nil {
					j.probeBytes = pipeline.BatchBytes(in)
					if err := j.acct.SetNow(j.buildBytes + j.probeBytes + pipeline.BatchBytes(out)); err != nil {
						return nil, err
					}
				}
				continue
			}
			j.startRow()
		}
		if j.candidate < j.end {
			ri := j.candidate
			if len(j.leftKeys) > 0 {
				ri = j.candidates[ri]
			}
			j.candidate++
			combined := j.combine(j.leftRow, j.rows[ri])
			if j.condTrue(combined) {
				j.matched[ri] = true
				j.hits++
				switch kind {
				case ir.JoinSemi, ir.JoinAnti:
					j.candidate = j.end
				default:
					out.AddRow(combined)
					if j.spec.MaxMatches > 0 && j.hits >= j.spec.MaxMatches {
						j.candidate = j.end
					}
				}
			}
		}
		if j.candidate == j.end {
			switch {
			case kind == ir.JoinSemi && j.hits > 0, kind == ir.JoinAnti && j.hits == 0:
				out.AddRow(j.leftRow)
			case j.hits == 0 && (kind == ir.JoinLeft || kind == ir.JoinFull):
				out.AddRow(j.combine(j.leftRow, nil))
			}
		}
	}
	if out.Len == 0 {
		return nil, nil
	}
	if budget != nil {
		if err := j.acct.SetNow(j.buildBytes + j.probeBytes + pipeline.BatchBytes(out)); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// unnestIterator keeps the remainder of an array across output batches.
type unnestIterator struct {
	child      pipeline.Iterator
	spec       *ir.Unnest
	batch, pos int
	input      *pipeline.Batch
	row        map[string]event.Value
	elems      []event.Value
	acct       mem.Account
}

func (u *unnestIterator) Init(ctx context.Context) error {
	u.acct.Init(mem.BudgetFrom(ctx), "unnest")
	u.row = make(map[string]event.Value)
	return u.child.Init(ctx)
}
func (u *unnestIterator) Close() error {
	u.input, u.row, u.elems = nil, nil, nil
	u.acct.ReleaseAll()
	return u.child.Close()
}
func (u *unnestIterator) Next(ctx context.Context) (*pipeline.Batch, error) {
	target := u.spec.As
	if target == "" {
		target = u.spec.Field
	}
	out := pipeline.NewBatch(u.batch)
	for out.Len < u.batch {
		if out.Len&255 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if len(u.elems) == 0 {
			if u.input == nil || u.pos == u.input.Len {
				if out.Len > 0 {
					break
				}
				in, err := u.child.Next(ctx)
				if err != nil || in == nil {
					return nil, err
				}
				u.input, u.pos = in, 0
				if mem.BudgetFrom(ctx) != nil {
					if err := u.acct.SetNow(pipeline.BatchBytes(in)); err != nil {
						return nil, err
					}
				}
				continue
			}
			u.input.RowInto(u.pos, u.row)
			u.pos++
			v := u.row[u.spec.Field]
			if v.Type() != event.FieldTypeArray {
				if target != u.spec.Field {
					u.row[target] = v
				}
				out.AddRow(u.row)
				continue
			}
			u.elems = v.AsArray()
			if limit := u.spec.Limit; limit > 0 && len(u.elems) > limit {
				u.elems = u.elems[:limit]
			}
			if len(u.elems) == 0 {
				u.row[target] = event.NullValue()
				out.AddRow(u.row)
				continue
			}
		}
		u.row[target] = u.elems[0]
		u.elems = u.elems[1:]
		out.AddRow(u.row)
	}
	return out, nil
}

func flattenRow(x *ir.FlattenObject) func(map[string]event.Value) []map[string]event.Value {
	prefix := x.Field + "."
	return func(row map[string]event.Value) []map[string]event.Value {
		v, ok := row[x.Field]
		var obj map[string]event.Value
		switch {
		case ok && v.Type() == event.FieldTypeObject:
			obj = v.AsObject()
			delete(row, x.Field)
		case !ok:
			// A stored object comes as the columns of its members.
			for k, m := range row {
				if member, found := strings.CutPrefix(k, prefix); found {
					if obj == nil {
						obj = map[string]event.Value{}
					}
					obj[member] = m
					delete(row, k)
				}
			}
		}
		if obj == nil {
			return []map[string]event.Value{row}
		}
		if len(x.Aliases) > 0 {
			keys := make([]string, 0, len(obj))
			for k := range obj {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for i, k := range keys {
				if i < len(x.Aliases) {
					row[x.Aliases[i]] = obj[k]
				}
			}
			return []map[string]event.Value{row}
		}
		var walk func(prefix string, o map[string]event.Value)
		walk = func(prefix string, o map[string]event.Value) {
			for k, val := range o {
				name := k
				if prefix != "" {
					name = prefix + "." + k
				}
				if val.Type() == event.FieldTypeObject {
					walk(name, val.AsObject())
					continue
				}
				row[name] = val
			}
		}
		walk("", obj)
		return []map[string]event.Value{row}
	}
}

func columnsOf(ctx context.Context, rows []map[string]event.Value) ([]string, error) {
	seen := map[string]bool{}
	var out []string
	for indexRow, r := range rows {
		if indexRow&255 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		keys := make([]string, 0, len(r))
		for k := range r {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if !seen[k] {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	return out, nil
}

func transposeRows(x *ir.Transpose) blockingOp {
	return func(ctx context.Context, acct *mem.Account, rows []map[string]event.Value) ([]map[string]event.Value, error) {
		if len(rows) > x.MaxRows {
			rows = rows[:x.MaxRows]
		}
		cols, err := columnsOf(ctx, rows)
		if err != nil {
			return nil, err
		}
		out := make([]map[string]event.Value, 0, len(cols))
		for _, c := range cols {
			r := map[string]event.Value{x.HeaderColumn: event.StringValue(c)}
			for i, in := range rows {
				if i&1023 == 0 && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if err := acct.Add(96); err != nil {
					return nil, err
				}
				v, ok := in[c]
				if !ok {
					v = event.NullValue()
				}
				r[fmt.Sprintf("row %d", i+1)] = v
			}
			out = append(out, r)
		}
		return out, nil
	}
}

// numeric returns the number that a value is or, as a string, holds.
func numeric(v event.Value) (float64, bool) {
	x, _ := pipeline.ExecValue(v, nil)
	if x.Kind == exec.KindAny || v.Type() == event.FieldTypeTimestamp || v.Type() == event.FieldTypeDuration {
		return 0, false
	}
	return exec.Number(x)
}

func totalsRows(x *ir.Totals) blockingOp {
	include := func(name string) bool {
		if len(x.Fields) == 0 {
			return !strings.HasPrefix(name, "_")
		}
		for _, f := range x.Fields {
			if ir.MatchName(f, name) {
				return true
			}
		}
		return false
	}
	return func(ctx context.Context, acct *mem.Account, rows []map[string]event.Value) ([]map[string]event.Value, error) {
		colSums := map[string]float64{}
		colInt := map[string]bool{}
		for indexRow, r := range rows {
			if indexRow&255 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			var rowSum float64
			has := false
			for k, v := range r {
				if !include(k) || k == x.RowColumn {
					continue
				}
				f, ok := numeric(v)
				if !ok {
					continue
				}
				rowSum += f
				has = true
				if _, seen := colInt[k]; !seen {
					if err := acct.Add(96); err != nil {
						return nil, err
					}
					colInt[k] = true
				}
				colInt[k] = colInt[k] && v.Type() == event.FieldTypeInt
				colSums[k] += f
			}
			if x.RowTotals && has {
				if err := acct.Add(64); err != nil {
					return nil, err
				}
				r[x.RowColumn] = numberValue(rowSum)
			}
		}
		if x.ColumnTotals {
			total := map[string]event.Value{}
			for k, s := range colSums {
				if colInt[k] {
					total[k] = event.IntValue(int64(s))
				} else {
					total[k] = event.FloatValue(s)
				}
			}
			if x.LabelColumn != "" {
				total[x.LabelColumn] = event.StringValue(x.LabelValue)
			}
			rows = append(rows, total)
		}
		return rows, nil
	}
}

func numberValue(f float64) event.Value {
	if f == float64(int64(f)) {
		return event.IntValue(int64(f))
	}
	return event.FloatValue(f)
}

func combineRows(field string) blockingOp {
	return func(ctx context.Context, acct *mem.Account, rows []map[string]event.Value) ([]map[string]event.Value, error) {
		index := map[string]int{}
		var out []map[string]event.Value
		var vals [][]event.Value
		for indexRow, r := range rows {
			if indexRow&255 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			keys := make([]string, 0, len(r))
			for k := range r {
				if k != field {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			var b strings.Builder
			for _, k := range keys {
				b.WriteString(k + "=" + r[k].Type().String() + ":" + r[k].String() + "\x00")
			}
			key := b.String()
			i, ok := index[key]
			if !ok {
				i = len(out)
				if err := acct.Add(int64(len(key)) + 80); err != nil {
					return nil, err
				}
				index[key] = i
				out = append(out, r)
				vals = append(vals, nil)
			}
			v := r[field]
			prev := cap(vals[i])
			switch v.Type() {
			case event.FieldTypeNull:
			case event.FieldTypeArray:
				vals[i] = append(vals[i], v.AsArray()...)
			default:
				vals[i] = append(vals[i], v)
			}
			if err := acct.Add(int64(cap(vals[i])-prev) * int64(unsafe.Sizeof(v))); err != nil {
				return nil, err
			}
		}
		for i, r := range out {
			if i&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			r[field] = event.ArrayValue(vals[i])
		}
		return out, nil
	}
}

// movingAverages evaluates trendline moving averages: NULL until the frame
// holds its full row count.
func (b *builder) movingAverages(child pipeline.Iterator, x *ir.Window) (pipeline.Iterator, error) {
	type state struct {
		arg  *pipeline.Expr
		ring []float64
		name string
		wma  bool
	}
	states := make([]*state, len(x.Funcs))
	for i, f := range x.Funcs {
		p, err := b.compile(f.Agg.Args[0])
		if err != nil {
			return nil, err
		}
		states[i] = &state{arg: p, name: f.Name, wma: f.Agg.Func.Name == "weighted_moving_avg"}
	}
	n := x.Frame.Rows
	return newMapIterator(child, b.batchSize(), func(row map[string]event.Value) []map[string]event.Value {
		for _, s := range states {
			v, _ := s.arg.Value(row)
			f, ok := numeric(v)
			if !ok {
				row[s.name] = event.NullValue()
				continue
			}
			s.ring = append(s.ring, f)
			if len(s.ring) > n {
				s.ring = s.ring[1:]
			}
			if len(s.ring) < n {
				row[s.name] = event.NullValue()
				continue
			}
			var sum, weights float64
			for i, val := range s.ring {
				w := 1.0
				if s.wma {
					w = float64(i + 1)
				}
				sum += w * val
				weights += w
			}
			row[s.name] = event.FloatValue(sum / weights)
		}
		return []map[string]event.Value{row}
	}), nil
}
