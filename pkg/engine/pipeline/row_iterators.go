package pipeline

// Row-level streaming iterators (filter, project) used by the physical
// planner, plus batch/row collection helpers.

import (
	"context"
	"errors"
	"path"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// FilterIterator keeps the rows that pass a condition.
type FilterIterator struct {
	child     Iterator
	predicate *Expr
}

func (f *FilterIterator) Init(ctx context.Context) error { return f.child.Init(ctx) }
func (f *FilterIterator) Next(ctx context.Context) (*Batch, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := f.child.Next(ctx)
		if batch == nil || err != nil {
			return nil, err
		}
		mask := make([]bool, batch.Len)
		matchCount := 0
		row := make(map[string]event.Value, len(batch.Columns))
		for i := 0; i < batch.Len; i++ {
			batch.RowInto(i, row)
			if f.predicate.True(row) {
				mask[i] = true
				matchCount++
			}
		}
		if matchCount == 0 {
			continue
		}
		if matchCount == batch.Len {
			return batch, nil
		}
		return compactBatch(batch, mask, matchCount), nil
	}
}
func (f *FilterIterator) Close() error { return f.child.Close() }

// NewFilterIterator returns the rows of child that pass predicate.
func NewFilterIterator(child Iterator, predicate *Expr) *FilterIterator {
	return &FilterIterator{child: child, predicate: predicate}
}

type ProjectIterator struct {
	child  Iterator
	fields []string
	remove bool
}

func (p *ProjectIterator) Init(ctx context.Context) error { return p.child.Init(ctx) }
func (p *ProjectIterator) Next(ctx context.Context) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	batch, err := p.child.Next(ctx)
	if batch == nil || err != nil {
		return nil, err
	}
	if p.remove {
		return p.applyRemove(batch), nil
	}
	return p.applyKeep(batch), nil
}
func (p *ProjectIterator) Close() error { return p.child.Close() }

func (p *ProjectIterator) applyKeep(batch *Batch) *Batch {
	out := &Batch{Columns: make(map[string][]event.Value, len(p.fields)), Len: batch.Len}
	for _, f := range p.fields {
		if strings.ContainsAny(f, "*?") {
			for col, vals := range batch.Columns {
				if matched, _ := path.Match(f, col); matched {
					out.Columns[col] = vals
					copyPresenceColumn(out, batch, col)
				}
			}
		} else {
			// A field that is an object has no column of its own: its
			// members are columns named after it.
			for col, vals := range batch.Columns {
				if len(col) > len(f) && col[len(f)] == '.' && strings.HasPrefix(col, f) {
					out.Columns[col] = vals
					copyPresenceColumn(out, batch, col)
				}
			}
			// A row without the field does not hold it.
			if vals, ok := batch.Columns[f]; ok {
				out.Columns[f] = vals
				copyPresenceColumn(out, batch, f)
			}
		}
	}
	if restCol, hasRest := batch.Columns[shred.RestPath]; hasRest {
		p.applyKeepFromRest(batch, out, restCol)
	}
	return out
}

// applyKeepFromRest projects fields kept by p that live inside _rest when a
// row does not already carry them in a native column.
func (p *ProjectIterator) applyKeepFromRest(batch, out *Batch, restCol []event.Value) {
	rowMap := map[string]event.Value{}
	for _, f := range p.fields {
		if f == shred.RestPath || strings.ContainsAny(f, "*?") {
			continue
		}
		var dst []event.Value
		var pres []bool
		existing, hasExisting := out.Columns[f]
		for i := 0; i < batch.Len; i++ {
			if hasExisting && batch.IsPresent(f, i) {
				continue
			}
			if !batch.IsPresent(shred.RestPath, i) {
				continue
			}
			rowMap[shred.RestPath] = restCol[i]
			v, ok := restMember(rowMap, f)
			if !ok {
				continue
			}
			if dst == nil {
				dst = make([]event.Value, batch.Len)
				pres = make([]bool, batch.Len)
				if hasExisting {
					copy(dst, existing)
					for j := 0; j < batch.Len; j++ {
						pres[j] = batch.IsPresent(f, j)
					}
				}
			}
			dst[i] = v
			pres[i] = true
		}
		if dst != nil {
			out.Columns[f] = dst
			if out.Present == nil {
				out.Present = make(map[string][]bool, 1)
			}
			out.Present[f] = pres
		}
	}
}

func (p *ProjectIterator) applyRemove(batch *Batch) *Batch {
	out := &Batch{Columns: make(map[string][]event.Value, len(batch.Columns)), Len: batch.Len}
	for col, vals := range batch.Columns {
		drop := false
		for _, f := range p.fields {
			if strings.ContainsAny(f, "*?") {
				if matched, _ := path.Match(f, col); matched {
					drop = true
					break
				}
			} else if col == f || (len(col) > len(f) && col[len(f)] == '.' && strings.HasPrefix(col, f)) {
				// The members of a dropped object go with it.
				drop = true
				break
			}
		}
		if !drop {
			out.Columns[col] = vals
			copyPresenceColumn(out, batch, col)
		}
	}
	return out
}

func NewProjectIterator(child Iterator, fields []string, remove bool) *ProjectIterator {
	return &ProjectIterator{child: child, fields: fields, remove: remove}
}

func compactBatch(batch *Batch, mask []bool, matchCount int) *Batch {
	result := &Batch{Columns: make(map[string][]event.Value, len(batch.Columns)), Len: matchCount}
	for k, col := range batch.Columns {
		out := make([]event.Value, 0, matchCount)
		var outPres []bool
		if _, ok := batch.Present[k]; ok {
			outPres = make([]bool, 0, matchCount)
		}
		for i, v := range col {
			if i < batch.Len && mask[i] {
				out = append(out, v)
				if outPres != nil {
					outPres = append(outPres, batch.IsPresent(k, i))
				}
			}
		}
		result.Columns[k] = out
		if outPres != nil {
			setPresenceIfSparse(result, k, outPres)
		}
	}
	return result
}

func CollectAll(ctx context.Context, iter Iterator) (rows []map[string]event.Value, err error) {
	acct := mem.NewAccount(mem.BudgetFrom(ctx), "query")
	defer acct.ReleaseAll()

	return CollectAllInto(ctx, iter, &acct)
}

// CollectAllInto reads every row from iter and charges the collected rows to
// acct. On error the collected rows are dropped and acct is released.
func CollectAllInto(ctx context.Context, iter Iterator, acct *mem.Account) (rows []map[string]event.Value, err error) {
	budget := mem.BudgetFrom(ctx)
	defer func() {
		if e := iter.Close(); e != nil {
			err = errors.Join(err, e)
		}
		err = budget.Check(err)
		if err != nil {
			rows = nil
			if acct != nil {
				acct.ReleaseAll()
			}
		}
	}()
	if err := iter.Init(ctx); err != nil {
		return nil, budget.Check(err)
	}
	return DrainInto(ctx, iter, acct)
}

// DrainInto collects the remaining rows of an initialized iterator. The
// caller owns the account and must close the iterator, including on error.
func DrainInto(ctx context.Context, iter Iterator, acct *mem.Account) ([]map[string]event.Value, error) {
	budget := mem.BudgetFrom(ctx)
	var rows []map[string]event.Value
	for {
		if err := ctx.Err(); err != nil {
			return nil, budget.Check(err)
		}
		batch, err := iter.Next(ctx)
		if err != nil {
			return nil, budget.Check(err)
		}
		if batch == nil {
			break
		}
		for i := 0; i < batch.Len; i++ {
			if i&1023 == 0 && ctx.Err() != nil {
				return nil, budget.Check(ctx.Err())
			}
			prevCap := cap(rows)
			r := batch.Row(i)
			rows = append(rows, r)
			if acct != nil {
				delta := RowBytes(r) + 8*int64(cap(rows)-prevCap)
				if err := acct.Add(delta); err != nil {
					return nil, err
				}
			}
		}
	}
	if acct != nil {
		if err := acct.Flush(); err != nil {
			return nil, err
		}
	}

	return rows, nil
}
