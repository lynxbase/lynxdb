package pipeline

import (
	"context"
	"errors"
	"fmt"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
)

// DefaultMaxSortRows is retained as a legacy reference constant. SortIterator
// no longer imposes a hardcoded 10M-row ceiling by default because large sorts
// spill deterministically to disk via pkg/spill; callers may still configure an
// explicit cap with SetMaxRows.
const DefaultMaxSortRows = 10_000_000

// ErrSortLimitExceeded is returned when an explicitly configured row cap on
// SortIterator is exceeded. Return sites wrap it with the effective cap; match
// with errors.Is.
var ErrSortLimitExceeded = errors.New("sort: row limit exceeded")

// SortField describes a sort key: a column in the order of exec.Compare,
// with its nulls last or, with NullsFirst, first.
type SortField struct {
	Name       string
	Desc       bool
	NullsFirst bool
	Lexical    bool
}

// sortKeys holds the values of the sort fields of rows as the executor
// compares them, converted once per row, row after row. Used by TopNIterator.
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
		var c int
		if field.Lexical {
			c = exec.CompareLexical(k.vals[a*n+f], k.vals[b*n+f], field.Desc, field.NullsFirst)
		} else {
			c = exec.Compare(k.vals[a*n+f], k.vals[b*n+f], field.Desc, field.NullsFirst)
		}
		if c != 0 {
			return c
		}
	}

	return 0
}

// SortIterator orders its input using memcomparable keys + 8-byte inline radix
// prefix sorting in memory, spilling sorted runs to .lxsp and streaming via a
// 64-way Loser Tournament Tree whenever working memory approaches SoftLimit().
type SortIterator struct {
	child       Iterator
	fields      []SortField
	sorted      bool
	offset      int
	batchSize   int
	maxSortRows int // 0 = unlimited (spillable)

	// In-memory fast path state (used when input fits in RAM without spilling).
	mergedBatch   *Batch
	sortedIndices []int

	// External merge-sort state (used when input spills to .lxsp).
	store     spill.Store
	queryID   string
	schema    *RowSchema
	extSorter *spill.ExtSorter
	extReader *spill.ExtSortReader
	rowBuf    map[string]event.Value

	budget *mem.Budget
	acct   mem.Account
}

// NewSortIterator creates a sort operator backed by in-RAM radix sort with
// automatic out-of-core spill via pkg/spill when a spill.Store is on ctx.
func NewSortIterator(child Iterator, fields []SortField, batchSize int) *SortIterator {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	return &SortIterator{
		child:     child,
		fields:    fields,
		batchSize: batchSize,
	}
}

// SetMaxRows configures an optional explicit maximum row count (0 disables).
func (s *SortIterator) SetMaxRows(limit int) {
	s.maxSortRows = limit
}

func (s *SortIterator) Init(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	s.budget = budget
	s.acct.Init(budget, "sort")
	s.store = spill.StoreFrom(ctx)
	s.queryID = spill.QueryIDFrom(ctx)
	if err := s.child.Init(ctx); err != nil {
		s.acct.ReleaseAll()
		return err
	}
	if s.budget != nil {
		s.budget.RegisterSpillable()
	}
	return nil
}

func (s *SortIterator) Next(ctx context.Context) (*Batch, error) {
	if err := ctx.Err(); err != nil {
		return nil, mem.BudgetFrom(ctx).Check(err)
	}
	if !s.sorted {
		if err := s.materialize(ctx); err != nil {
			return nil, err
		}
	}
	if s.extReader != nil {
		return s.nextExternal(ctx)
	}
	if s.offset >= len(s.sortedIndices) {
		return nil, nil
	}
	end := min(s.offset+s.batchSize, len(s.sortedIndices))
	batch := s.mergedBatch.PermuteSlice(s.sortedIndices[s.offset:end])
	s.offset = end

	return batch, nil
}

func (s *SortIterator) nextExternal(ctx context.Context) (*Batch, error) {
	budget := s.budget
	out := NewBatch(s.batchSize)
	if s.rowBuf == nil {
		s.rowBuf = make(map[string]event.Value, len(s.schema.Names))
	}
	for out.Len < s.batchSize {
		if out.Len&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, budget.Check(err)
			}
		}
		_, payload, ok, err := s.extReader.Next()
		if err != nil {
			return nil, budget.Check(err)
		}
		if !ok {
			break
		}
		if err := s.schema.DecodeRowInto(payload, s.rowBuf); err != nil {
			return nil, err
		}
		out.AddRow(s.rowBuf)
	}
	if out.Len == 0 {
		_ = s.extReader.Close()
		s.extReader = nil
		return nil, nil
	}
	return out, nil
}

func (s *SortIterator) Close() error {
	s.mergedBatch = nil
	s.sortedIndices = nil
	s.rowBuf = nil
	var err error
	if s.extReader != nil {
		err = errors.Join(err, s.extReader.Close())
		s.extReader = nil
	}
	if s.extSorter != nil {
		err = errors.Join(err, s.extSorter.Close())
		s.extSorter = nil
	}
	s.acct.ReleaseAll()
	if s.budget != nil {
		s.budget.UnregisterSpillable()
		s.budget = nil
	}
	return errors.Join(err, s.child.Close())
}

func (s *SortIterator) shouldSpill(held int64) bool {
	if s.store == nil || s.budget == nil {
		return false
	}
	if s.budget.ShouldSpill() {
		return true
	}
	if soft := s.budget.SoftLimit(); soft > 0 && held >= (soft*3)/4 {
		return true
	}
	return false
}

func (s *SortIterator) materialize(ctx context.Context) error {
	budget := mem.BudgetFrom(ctx)
	s.mergedBatch = NewBatch(0)
	totalRows := 0
	var keyBuf, payBuf, varBuf []byte

	cleanup := func() {
		s.mergedBatch = nil
		s.sortedIndices = nil
		if s.extSorter != nil {
			_ = s.extSorter.Close()
			s.extSorter = nil
		}
		s.acct.ReleaseAll()
	}

	for {
		if err := ctx.Err(); err != nil {
			cleanup()
			return budget.Check(err)
		}

		batch, err := s.child.Next(ctx)
		if err != nil {
			cleanup()
			return budget.Check(err)
		}
		if batch == nil {
			break
		}
		if s.maxSortRows > 0 && totalRows+batch.Len > s.maxSortRows {
			cleanup()
			return fmt.Errorf("%w (limit %d rows)", ErrSortLimitExceeded, s.maxSortRows)
		}
		totalRows += batch.Len

		if s.extSorter != nil {
			if err := s.feedBatchToExtSorter(ctx, batch, &keyBuf, &payBuf, &varBuf); err != nil {
				cleanup()
				return budget.Check(err)
			}
			continue
		}

		bBytes := BatchBytes(batch)
		if s.shouldSpill(s.acct.Held() + bBytes) {
			if err := s.switchToExternal(ctx, batch, &keyBuf, &payBuf, &varBuf); err != nil {
				cleanup()
				return budget.Check(err)
			}
			continue
		}

		if err := s.acct.Add(bBytes); err != nil {
			cleanup()
			return err
		}
		s.mergedBatch.AppendBatch(batch)
	}

	if s.extSorter != nil {
		reader, err := s.extSorter.Finish(ctx)
		if err != nil {
			cleanup()
			return budget.Check(err)
		}
		s.extReader = reader
		s.extSorter = nil
		s.sorted = true
		return nil
	}

	if err := s.acct.Flush(); err != nil {
		cleanup()
		return err
	}

	// If sorting in RAM would push past SoftLimit() and a spill store is
	// available, spill now instead of failing with mem.LimitError.
	n := s.mergedBatch.Len
	if n > 1 && s.store != nil && budget != nil {
		estSortMem := int64(n) * (int64(unsafe.Sizeof(spill.SortEntry{})) + 24)
		if s.shouldSpill(s.acct.Held() + estSortMem) {
			if err := s.switchToExternal(ctx, nil, &keyBuf, &payBuf, &varBuf); err != nil {
				cleanup()
				return budget.Check(err)
			}
			reader, err := s.extSorter.Finish(ctx)
			if err != nil {
				cleanup()
				return budget.Check(err)
			}
			s.extReader = reader
			s.extSorter = nil
			s.sorted = true
			return nil
		}
	}

	if err := s.sortColumnar(ctx); err != nil {
		cleanup()
		return budget.Check(err)
	}
	s.sorted = true

	return nil
}

func (s *SortIterator) switchToExternal(ctx context.Context, nextBatch *Batch, keyBuf, payBuf, varBuf *[]byte) error {
	s.schema = NewRowSchema()
	s.extSorter = spill.NewExtSorter(spill.ExtSorterConfig{
		Store:   s.store,
		QueryID: s.queryID,
		Budget:  s.budget,
	})
	if s.mergedBatch != nil && s.mergedBatch.Len > 0 {
		if err := s.feedBatchToExtSorter(ctx, s.mergedBatch, keyBuf, payBuf, varBuf); err != nil {
			return err
		}
		s.mergedBatch = nil
		s.acct.ReleaseAll()
		if err := s.extSorter.SpillRun(); err != nil {
			return err
		}
	} else {
		s.mergedBatch = nil
		s.acct.ReleaseAll()
	}
	if nextBatch != nil && nextBatch.Len > 0 {
		return s.feedBatchToExtSorter(ctx, nextBatch, keyBuf, payBuf, varBuf)
	}
	return nil
}

func (s *SortIterator) feedBatchToExtSorter(ctx context.Context, batch *Batch, keyBuf, payBuf, varBuf *[]byte) error {
	cols := make([][]event.Value, len(s.fields))
	rowLookup := make([]bool, len(s.fields))
	anyRowLookup := false
	for f, field := range s.fields {
		if batchNeedsRowLookup(batch, field.Name) {
			rowLookup[f] = true
			anyRowLookup = true
		} else {
			cols[f] = batch.Columns[field.Name]
		}
	}
	var row map[string]event.Value
	var rowFields fields
	if anyRowLookup {
		row = make(map[string]event.Value, len(batch.Columns))
	}
	for i := 0; i < batch.Len; i++ {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if anyRowLookup {
			batch.RowInto(i, row)
			rowFields.row = row
		}
		kb := (*keyBuf)[:0]
		vb := (*varBuf)[:0]
		for f, field := range s.fields {
			var ev exec.Value
			if rowLookup[f] {
				rowFields.buf = vb
				ev = rowFields.Field(field.Name)
				vb = rowFields.buf
			} else {
				var v event.Value
				if i < len(cols[f]) {
					v = cols[f][i]
				}
				ev, vb = ExecValue(v, vb)
			}
			kb = spill.AppendSortKeyWithLexical(kb, ev.Kind, ev.Int, ev.Float, ev.Bool, ev.Bytes, field.Desc, field.NullsFirst, field.Lexical)
		}
		*keyBuf = kb
		*varBuf = vb
		*payBuf = s.schema.EncodeBatchRow((*payBuf)[:0], batch, i)
		if err := s.extSorter.Add(kb, *payBuf); err != nil {
			return err
		}
	}
	return nil
}

// sortColumnar sorts the accumulated in-memory columnar batch using
// memcomparable keys and 8-byte inline radix prefix sort (avoiding virtual
// per-comparison exec.Compare calls).
func (s *SortIterator) sortColumnar(ctx context.Context) error {
	n := s.mergedBatch.Len
	if n == 0 {
		s.sortedIndices = nil
		return nil
	}
	if n == 1 {
		s.sortedIndices = []int{0}
		return nil
	}
	entryBytes := int64(n) * int64(unsafe.Sizeof(spill.SortEntry{}))
	idxBytes := int64(n) * 8
	if err := s.acct.ReserveNow(entryBytes + idxBytes); err != nil {
		return err
	}
	keyArenaCharged := int64(0)
	defer func() {
		s.acct.Release(entryBytes + keyArenaCharged)
	}()

	entries := make([]spill.SortEntry, n)
	keyArena := make([]byte, 0, n*16)
	var varBuf []byte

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

	for i := range n {
		if i&0xFFF == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			if kc := int64(cap(keyArena)); kc > keyArenaCharged {
				if err := s.acct.Add(kc - keyArenaCharged); err != nil {
					return err
				}
				keyArenaCharged = kc
			}
		}
		if anyRowLookup {
			s.mergedBatch.RowInto(i, row)
			rowFields.row = row
		}
		off := len(keyArena)
		varBuf = varBuf[:0]
		for f, field := range s.fields {
			var ev exec.Value
			if rowLookup[f] {
				rowFields.buf = varBuf
				ev = rowFields.Field(field.Name)
				varBuf = rowFields.buf
			} else {
				var v event.Value
				if i < len(cols[f]) {
					v = cols[f][i]
				}
				ev, varBuf = ExecValue(v, varBuf)
			}
			keyArena = spill.AppendSortKeyWithLexical(keyArena, ev.Kind, ev.Int, ev.Float, ev.Bool, ev.Bytes, field.Desc, field.NullsFirst, field.Lexical)
		}
		key := keyArena[off:]
		entries[i] = spill.SortEntry{
			Prefix: spill.SortKeyPrefix(key),
			KeyOff: uint32(off),
			KeyLen: uint32(len(key)),
			RowIdx: uint32(i),
		}
	}

	spill.SortEntries(entries, keyArena)
	s.sortedIndices = make([]int, n)
	for i, e := range entries {
		s.sortedIndices[i] = int(e.RowIdx)
	}
	return nil
}
