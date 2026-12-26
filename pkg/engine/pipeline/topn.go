package pipeline

import (
	"container/heap"
	"context"
	"slices"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TopNIterator keeps the first rows of a sort, in O(n log k) for k rows; of
// rows that sort alike, the earlier comes first.
type TopNIterator struct {
	acct      mem.Account
	child     Iterator
	fields    []SortField
	limit     int
	batchSize int

	h      *topNHeap
	result []map[string]event.Value
	built  bool
	offset int
}

// NewTopNIterator creates a top-N selection operator.
func NewTopNIterator(child Iterator, fields []SortField, limit, batchSize int) *TopNIterator {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	return &TopNIterator{
		child:     child,
		fields:    fields,
		limit:     limit,
		batchSize: batchSize,
	}
}

func (t *TopNIterator) Init(ctx context.Context) error {
	t.acct.Init(mem.BudgetFrom(ctx), "top")
	return t.child.Init(ctx)
}

func (t *TopNIterator) Next(ctx context.Context) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !t.built {
		if err := t.buildTopN(ctx); err != nil {
			return nil, err
		}
	}
	if t.offset >= len(t.result) {
		return nil, nil
	}
	end := min(t.offset+t.batchSize, len(t.result))
	batch := BatchFromRows(t.result[t.offset:end])
	t.offset = end

	return batch, nil
}

func (t *TopNIterator) Close() error {
	t.result, t.h = nil, nil
	t.acct.ReleaseAll()
	return t.child.Close()
}

func (t *TopNIterator) buildTopN(ctx context.Context) error {
	t.h = &topNHeap{keys: sortKeys{fields: t.fields}}
	// The keys of the row offered go after those of the rows the heap holds.
	cand := sortKeys{fields: t.fields}
	rowLookup := make([]bool, len(t.fields))
	var row map[string]event.Value
	var rowFields fields
	budget := mem.BudgetFrom(ctx)
	seq := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch, err := t.child.Next(ctx)
		if err != nil {
			return err
		}
		if batch == nil {
			break
		}
		anyRowLookup := false
		for f, field := range t.fields {
			rowLookup[f] = batchNeedsRowLookup(batch, field.Name)
			anyRowLookup = anyRowLookup || rowLookup[f]
		}
		if anyRowLookup && row == nil {
			row = make(map[string]event.Value, len(batch.Columns))
		}
		for i := 0; i < batch.Len; i++ {
			seq++
			if t.limit <= 0 {
				continue
			}
			cand.vals, cand.buf = cand.vals[:0], cand.buf[:0]
			if anyRowLookup {
				batch.RowInto(i, row)
				rowFields.row = row
			}
			for f, field := range t.fields {
				if rowLookup[f] {
					rowFields.buf = cand.buf
					v := rowFields.Field(field.Name)
					cand.buf = rowFields.buf
					cand.vals = append(cand.vals, v)

					continue
				}
				cand.add(batch.Value(field.Name, i))
			}
			switch {
			case t.h.Len() < t.limit:
				candidate := batch.Row(i)
				if budget != nil {
					if err := t.acct.Add(RowBytes(candidate) + int64(unsafe.Sizeof(ranked{})) + int64(len(cand.vals))*int64(unsafe.Sizeof(exec.Value{}))); err != nil {
						return err
					}
				}
				heap.Push(t.h, t.h.kept(candidate, seq, cand.vals))
			case t.h.beats(cand.vals, seq):
				candidate := batch.Row(i)
				if budget != nil {
					if err := t.acct.Set(t.acct.Held() - RowBytes(t.h.rows[0].row) + RowBytes(candidate)); err != nil {
						return err
					}
				}
				t.h.replace(candidate, seq, cand.vals)
				heap.Fix(t.h, 0)
			}
		}
	}
	if err := t.acct.ReserveNow(int64(t.h.Len()) * 8); err != nil {
		return err
	}
	t.result = make([]map[string]event.Value, t.h.Len())
	for i := len(t.result) - 1; i >= 0; i-- {
		if i&1023 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		t.result[i] = heap.Pop(t.h).(ranked).row
	}
	t.built = true

	return nil
}

// ranked is a row, its place in the input and the place of its keys.
type ranked struct {
	row map[string]event.Value
	seq int
	at  int
}

// topNHeap keeps at its root the row that sorts last; keys holds the sort
// keys of the rows it holds, one slot per row that it reuses.
type topNHeap struct {
	rows []ranked
	keys sortKeys
}

// ownBytes gives the arrays and objects among vals bytes of their own.
func ownBytes(vals []exec.Value) {
	for i := range vals {
		if vals[i].Kind == vec.KindVariant {
			vals[i].Bytes = slices.Clone(vals[i].Bytes)
		}
	}
}

// kept returns the entry of a row that the heap takes, with its keys in a
// new slot.
func (h *topNHeap) kept(row map[string]event.Value, seq int, keys []exec.Value) ranked {
	at := len(h.keys.vals) / max(len(h.keys.fields), 1)
	h.keys.vals = append(h.keys.vals, keys...)
	ownBytes(h.keys.vals[len(h.keys.vals)-len(keys):])

	return ranked{row: row, seq: seq, at: at}
}

// replace puts a row in place of the root, in the root's slot of keys.
func (h *topNHeap) replace(row map[string]event.Value, seq int, keys []exec.Value) {
	root := &h.rows[0]
	n := len(h.keys.fields)
	slot := h.keys.vals[root.at*n : (root.at+1)*n]
	copy(slot, keys)
	ownBytes(slot)
	root.row, root.seq = row, seq
}

// beats reports whether the row of keys and seq sorts before the root.
func (h *topNHeap) beats(keys []exec.Value, seq int) bool {
	root := h.rows[0]
	n := len(h.keys.fields)
	for f, field := range h.keys.fields {
		var c int
		if field.Lexical {
			c = exec.CompareLexical(keys[f], h.keys.vals[root.at*n+f], field.Desc, field.NullsFirst)
		} else {
			c = exec.Compare(keys[f], h.keys.vals[root.at*n+f], field.Desc, field.NullsFirst)
		}
		if c != 0 {
			return c < 0
		}
	}

	return seq < root.seq
}

// before reports whether a sorts before b.
func (h *topNHeap) before(a, b ranked) bool {
	if c := h.keys.compare(a.at, b.at); c != 0 {
		return c < 0
	}

	return a.seq < b.seq
}

func (h *topNHeap) Len() int           { return len(h.rows) }
func (h *topNHeap) Less(i, j int) bool { return h.before(h.rows[j], h.rows[i]) }
func (h *topNHeap) Swap(i, j int)      { h.rows[i], h.rows[j] = h.rows[j], h.rows[i] }
func (h *topNHeap) Push(x any)         { h.rows = append(h.rows, x.(ranked)) }

func (h *topNHeap) Pop() any {
	n := len(h.rows)
	item := h.rows[n-1]
	h.rows = h.rows[:n-1]

	return item
}
