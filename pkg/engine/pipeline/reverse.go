package pipeline

import (
	"context"

	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// ReverseIterator materializes input rows and emits them in reverse order.
type ReverseIterator struct {
	child     Iterator
	acct      mem.Account
	rows      []map[string]event.Value
	emitted   bool
	offset    int
	batchSize int
}

// NewReverseIterator creates an operator that emits its input in reverse order.
func NewReverseIterator(child Iterator, batchSize int) *ReverseIterator {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	return &ReverseIterator{
		child:     child,
		batchSize: batchSize,
	}
}

func (r *ReverseIterator) Init(ctx context.Context) error {
	r.acct.Init(mem.BudgetFrom(ctx), "reverse")
	return r.child.Init(ctx)
}

func (r *ReverseIterator) Next(ctx context.Context) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !r.emitted {
		if err := r.materialize(ctx); err != nil {
			return nil, err
		}
		r.emitted = true
	}

	if r.offset >= len(r.rows) {
		return nil, nil
	}

	end := r.offset + r.batchSize
	if end > len(r.rows) {
		end = len(r.rows)
	}
	batch := BatchFromRows(r.rows[r.offset:end])
	r.offset = end

	return batch, nil
}

func (r *ReverseIterator) materialize(ctx context.Context) error {
	for {
		batch, err := r.child.Next(ctx)
		if err != nil {
			return err
		}
		if batch == nil {
			break
		}
		for i := 0; i < batch.Len; i++ {
			row := batch.Row(i)
			if err := r.acct.Add(RowBytes(row) + 8); err != nil {
				return err
			}
			r.rows = append(r.rows, row)
		}
	}
	for i, j := 0, len(r.rows)-1; i < j; i, j = i+1, j-1 {
		if i&4095 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		r.rows[i], r.rows[j] = r.rows[j], r.rows[i]
	}
	return r.acct.Flush()
}

func (r *ReverseIterator) Close() error {
	r.rows = nil
	r.acct.ReleaseAll()
	return r.child.Close()
}
