package pipeline

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

// DefaultMaxSortRows is the maximum number of rows that SortIterator will
// materialize in memory. Beyond this limit the query is aborted with
// ErrSortLimitExceeded.
const DefaultMaxSortRows = 10_000_000

// ErrSortLimitExceeded is returned when a sort operation exceeds the maximum
// number of materializable rows. Return sites wrap it with the effective
// per-query limit; match with errors.Is.
var ErrSortLimitExceeded = errors.New("sort: row limit exceeded")

// SortField describes a sort key: a column in the order of exec.Compare,
// with its nulls last or, with NullsFirst, first.
type SortField struct {
	Name       string
	Desc       bool
	NullsFirst bool
}

// sortKeys holds the values of the sort fields of rows as the executor
// compares them, converted once per row, row after row.
type sortKeys struct {
	fields []SortField
	vals   []exec.Value
	// buf holds the bytes of the arrays and objects among the values.
	buf []byte
}

// add appends the value of the next field of the row being added.
func (k *sortKeys) add(v event.Value) {
	var x exec.Value
	x, k.buf = ExecValue(v, k.buf)
	k.vals = append(k.vals, x)
}

// compare orders the rows a and b by the sort fields.
func (k *sortKeys) compare(a, b int) int {
	n := len(k.fields)
	for f, field := range k.fields {
		if c := exec.Compare(k.vals[a*n+f], k.vals[b*n+f], field.Desc, field.NullsFirst); c != 0 {
			return c
		}
	}

	return 0
}

// SortIterator fully materializes input, sorts, then streams output. It
// merges the input batches into one and sorts a permutation index over it,
// which avoids building a row map per row and a map lookup per comparison.
type SortIterator struct {
	child       Iterator
	fields      []SortField
	sorted      bool
	offset      int
	batchSize   int
	maxSortRows int

	mergedBatch   *Batch // accumulated columnar data from child batches
	sortedIndices []int  // permutation index after sort
	acct          mem.Account
}

// NewSortIterator creates a full-materialization sort operator.
func NewSortIterator(child Iterator, fields []SortField, batchSize int) *SortIterator {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	return &SortIterator{
		child:       child,
		fields:      fields,
		batchSize:   batchSize,
		maxSortRows: DefaultMaxSortRows,
	}
}

func (s *SortIterator) Init(ctx context.Context) error {
	s.acct.Init(mem.BudgetFrom(ctx), "sort")

	return s.child.Init(ctx)
}

func (s *SortIterator) Next(ctx context.Context) (*Batch, error) {
	if !s.sorted {
		if err := s.materialize(ctx); err != nil {
			return nil, err
		}
	}
	if s.offset >= len(s.sortedIndices) {
		return nil, nil
	}
	end := s.offset + s.batchSize
	if end > len(s.sortedIndices) {
		end = len(s.sortedIndices)
	}
	batch := s.mergedBatch.PermuteSlice(s.sortedIndices[s.offset:end])
	s.offset = end

	return batch, nil
}

func (s *SortIterator) Close() error {
	s.mergedBatch = nil
	s.sortedIndices = nil
	s.acct.ReleaseAll()

	return s.child.Close()
}

func (s *SortIterator) materialize(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	s.mergedBatch = NewBatch(0)
	for {
		if err := ctx.Err(); err != nil {
			s.mergedBatch = nil
			s.acct.ReleaseAll()

			return budget.Check(err)
		}

		batch, err := s.child.Next(ctx)
		if err != nil {
			s.mergedBatch = nil
			s.acct.ReleaseAll()

			return budget.Check(err)
		}
		if batch == nil {
			break
		}
		if s.mergedBatch.Len+batch.Len > s.maxSortRows {
			s.mergedBatch = nil
			s.acct.ReleaseAll()

			return fmt.Errorf("%w (limit %d rows)", ErrSortLimitExceeded, s.maxSortRows)
		}
		if err := s.acct.Add(BatchBytes(batch)); err != nil {
			s.mergedBatch = nil
			s.acct.ReleaseAll()

			return err
		}
		s.mergedBatch.AppendBatch(batch)
	}
	if err := s.acct.Flush(); err != nil {
		s.mergedBatch = nil
		s.acct.ReleaseAll()

		return err
	}

	if err := s.sortColumnar(ctx); err != nil {
		s.mergedBatch = nil
		s.sortedIndices = nil
		s.acct.ReleaseAll()

		return budget.Check(err)
	}
	s.sorted = true

	return nil
}

// sortColumnar sorts the accumulated columnar data using a permutation
// index, over the sort fields of each row converted once.
func (s *SortIterator) sortColumnar(ctx context.Context) error {
	n := s.mergedBatch.Len
	keysBytes := int64(n*len(s.fields)) * int64(unsafe.Sizeof(exec.Value{}))
	idxBytes := int64(n) * 8
	if err := s.acct.ReserveNow(keysBytes + idxBytes); err != nil {
		return err
	}
	keyBufCharged := int64(0)
	defer func() {
		s.acct.Release(keysBytes + keyBufCharged)
	}()
	keys := &sortKeys{fields: s.fields, vals: make([]exec.Value, 0, n*len(s.fields))}
	cols := make([][]event.Value, len(s.fields))
	rowLookup := make([]bool, len(s.fields))
	anyRowLookup := false
	for f, field := range s.fields {
		if batchNeedsRowLookup(s.mergedBatch, field.Name) {
			rowLookup[f] = true
			anyRowLookup = true
		} else {
			cols[f] = s.mergedBatch.Columns[field.Name]
		}
	}
	var row map[string]event.Value
	var rowFields fields
	if anyRowLookup {
		row = make(map[string]event.Value, len(s.mergedBatch.Columns))
	}
	s.sortedIndices = make([]int, n)
	for i := range s.sortedIndices {
		if i&0xFFF == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			if bc := int64(cap(keys.buf)); bc > keyBufCharged {
				if err := s.acct.Add(bc - keyBufCharged); err != nil {
					return err
				}
				keyBufCharged = bc
			}
		}
		s.sortedIndices[i] = i
		if anyRowLookup {
			s.mergedBatch.RowInto(i, row)
			rowFields.row = row
		}
		for f, col := range cols {
			if rowLookup[f] {
				rowFields.buf = keys.buf
				v := rowFields.Field(s.fields[f].Name)
				keys.buf = rowFields.buf
				keys.vals = append(keys.vals, v)

				continue
			}
			var v event.Value
			if i < len(col) {
				v = col[i]
			}
			keys.add(v)
		}
	}

	var canceled bool
	var comparisons int64
	slices.SortStableFunc(s.sortedIndices, func(a, b int) int {
		if canceled {
			return 0
		}
		comparisons++
		if comparisons&0x3FF == 0 {
			select {
			case <-ctx.Done():
				canceled = true

				return 0
			default:
			}
		}

		return keys.compare(a, b)
	})
	if canceled {
		return ctx.Err()
	}

	return nil
}
