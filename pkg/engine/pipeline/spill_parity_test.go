package pipeline

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/spill"
)

type sliceBatchIter struct {
	batches []*Batch
	idx     int
}

func (s *sliceBatchIter) Init(context.Context) error { s.idx = 0; return nil }
func (s *sliceBatchIter) Next(context.Context) (*Batch, error) {
	if s.idx >= len(s.batches) {
		return nil, nil
	}
	b := s.batches[s.idx]
	s.idx++
	return b, nil
}
func (s *sliceBatchIter) Close() error { return nil }

func makeSortTestBatches(totalRows, batchSize int) []*Batch {
	rng := rand.New(rand.NewPCG(107, 7))
	pad := strings.Repeat("p", 96)
	var batches []*Batch
	for base := 0; base < totalRows; base += batchSize {
		n := min(batchSize, totalRows-base)
		b := NewBatch(n)
		for i := range n {
			id := base + i
			row := map[string]event.Value{
				"seq":     event.IntValue(int64(id)),
				"payload": event.StringValue(fmt.Sprintf("%s-%06d", pad, id)),
				"_time":   event.TimestampValue(time.Unix(0, 1700000000000000000+int64(rng.IntN(2000))*1000).UTC()),
			}
			// Mix types, nulls, NaN, -0.0, numeric strings, and embedded NUL bytes.
			switch id % 13 {
			case 0:
				// missing key (null)
			case 1:
				row["k"] = event.NullValue()
			case 2:
				row["k"] = event.FloatValue(math.NaN())
			case 3:
				row["k"] = event.FloatValue(math.Copysign(0, -1))
			case 4:
				row["k"] = event.IntValue(0)
			case 5:
				row["k"] = event.StringValue("42")
			case 6:
				row["k"] = event.IntValue(42)
			case 7:
				row["k"] = event.FloatValue(42.0)
			case 8:
				row["k"] = event.StringValue(fmt.Sprintf("nul\x00%03d\x00end", id%17))
			case 9:
				row["k"] = event.BoolValue(id%2 == 0)
			case 10:
				row["k"] = event.FloatValue(float64(rng.IntN(500)) - 250.5)
			default:
				row["k"] = event.StringValue(fmt.Sprintf("str-%04d", rng.IntN(400)))
			}
			b.AddRow(row)
		}
		batches = append(batches, b)
	}
	return batches
}

func TestSortIteratorForcedSpillDifferentialParity(t *testing.T) {
	batches := makeSortTestBatches(14000, 512)
	fields := []SortField{
		{Name: "k", Desc: true, NullsFirst: true},
		{Name: "_time", Desc: false, NullsFirst: false},
	}

	run := func(t *testing.T, forceSpill bool, stopAfter int) ([]int64, int64) {
		t.Helper()
		ctx := context.Background()
		var store *spill.LocalStore
		var budget *mem.Budget
		if forceSpill {
			store = spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
			defer store.Close()
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			defer cancel()
			budget = mem.NewBudget(2<<20, cancel)
			defer budget.Close()
			ctx = mem.WithBudget(ctx, budget)
			ctx = spill.WithStore(ctx, store)
		}
		it := NewSortIterator(&sliceBatchIter{batches: batches}, fields, 512)
		if err := it.Init(ctx); err != nil {
			t.Fatalf("Init: %v", err)
		}
		defer it.Close()

		var seqs []int64
		for {
			b, err := it.Next(ctx)
			if err != nil {
				t.Fatalf("Next: %v", err)
			}
			if b == nil {
				break
			}
			for i := range b.Len {
				seqs = append(seqs, b.Value("seq", i).AsInt())
				if stopAfter > 0 && len(seqs) >= stopAfter {
					break
				}
			}
			if stopAfter > 0 && len(seqs) >= stopAfter {
				break
			}
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		var spilled int64
		if store != nil {
			if used, _ := store.Usage(); used != 0 {
				t.Fatalf("leaked spill bytes: %d", used)
			}
		}
		if budget != nil {
			spilled = budget.SpilledBytes()
			if budget.Used() != 0 {
				t.Fatalf("leaked budget bytes: %d", budget.Used())
			}
		}
		return seqs, spilled
	}

	wantFull, _ := run(t, false, 0)
	gotFull, spilled := run(t, true, 0)
	if spilled == 0 {
		t.Fatal("expected forced-spill sort to spill > 0 bytes")
	}
	if len(wantFull) != len(gotFull) {
		t.Fatalf("len mismatch: got=%d want=%d", len(gotFull), len(wantFull))
	}
	for i := range wantFull {
		if wantFull[i] != gotFull[i] {
			t.Fatalf("sort parity mismatch at row %d: got seq=%d want seq=%d", i, gotFull[i], wantFull[i])
		}
	}

	// Verify early-stop (LIMIT) closes cleanly with zero leaked spill/budget bytes.
	gotHead, _ := run(t, true, 250)
	for i := range 250 {
		if gotHead[i] != wantFull[i] {
			t.Fatalf("early-stop head mismatch at %d: got=%d want=%d", i, gotHead[i], wantFull[i])
		}
	}
}

func TestSortIteratorExplicitMaxRowsCap(t *testing.T) {
	batches := makeSortTestBatches(100, 50)
	it := NewSortIterator(&sliceBatchIter{batches: batches}, []SortField{{Name: "seq"}}, 64)
	it.SetMaxRows(75)
	if err := it.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer it.Close()
	if _, err := it.Next(context.Background()); !errors.Is(err, ErrSortLimitExceeded) {
		t.Fatalf("expected ErrSortLimitExceeded, got %v", err)
	}
}

func TestAggregateIteratorForcedSpillDifferentialParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(77, 107))
	pad := strings.Repeat("k", 80)
	const totalRows = 12000
	var batches []*Batch
	for base := 0; base < totalRows; base += 400 {
		b := NewBatch(400)
		for i := range 400 {
			id := base + i
			gk := fmt.Sprintf("grp-%05d-%s", id%5000, pad)
			b.AddRow(map[string]event.Value{
				"_time": event.TimestampValue(time.Unix(0, 1700000000000000000+int64(id)*1000).UTC()),
				"g":     event.StringValue(gk),
				"v":     event.FloatValue(float64(1+rng.IntN(1000)) + 0.25),
				"u":     event.StringValue(fmt.Sprintf("u-%04d", rng.IntN(300))),
			})
		}
		batches = append(batches, b)
	}

	fieldExpr := func(name string) *Expr {
		e, err := NewExpr(&ir.FieldRef{Name: name, T: ir.Any}, time.Time{})
		if err != nil {
			t.Fatalf("NewExpr(%s): %v", name, err)
		}
		return e
	}

	aggs := []AggFunc{
		{Alias: "cnt", Agg: exec.RowAgg{Func: exec.Count, Rows: true}, Kind: ir.KindInt},
		{Alias: "sum_v", Agg: exec.RowAgg{Func: exec.Sum}, Arg: fieldExpr("v"), Kind: ir.KindFloat},
		{Alias: "p99_v", Agg: exec.RowAgg{Func: exec.Percentile, P: 99}, Arg: fieldExpr("v"), Kind: ir.KindFloat},
		{Alias: "dc_u", Agg: exec.RowAgg{Func: exec.CountDistinct}, Arg: fieldExpr("u"), Kind: ir.KindInt},
		{Alias: "first_u", Agg: exec.RowAgg{Func: exec.First}, Arg: fieldExpr("u"), Kind: ir.KindString},
		{Alias: "last_u", Agg: exec.RowAgg{Func: exec.Last}, Arg: fieldExpr("u"), Kind: ir.KindString},
		{Alias: "earliest_u", Agg: exec.RowAgg{Func: exec.Earliest}, Arg: fieldExpr("u"), Kind: ir.KindString},
		{Alias: "latest_u", Agg: exec.RowAgg{Func: exec.Latest}, Arg: fieldExpr("u"), Kind: ir.KindString},
		{Alias: "take_u", Agg: exec.RowAgg{Func: exec.Take, Size: 3}, Arg: fieldExpr("u"), Kind: ir.KindArray},
	}

	run := func(t *testing.T, forceSpill bool) (map[string]string, int64) {
		t.Helper()
		ctx := context.Background()
		var store *spill.LocalStore
		var budget *mem.Budget
		if forceSpill {
			store = spill.NewLocalStore(spill.DefaultConfig(t.TempDir()))
			defer store.Close()
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			defer cancel()
			budget = mem.NewBudget(2<<20, cancel)
			defer budget.Close()
			ctx = mem.WithBudget(ctx, budget)
			ctx = spill.WithStore(ctx, store)
		}
		it, err := NewAggregateIterator(&sliceBatchIter{batches: batches}, aggs, []string{"g"}, []ir.Kind{ir.KindString})
		if err != nil {
			t.Fatalf("NewAggregateIterator: %v", err)
		}
		if err := it.Init(ctx); err != nil {
			t.Fatalf("Init: %v", err)
		}
		defer it.Close()

		got := make(map[string]string)
		for {
			b, err := it.Next(ctx)
			if err != nil {
				t.Fatalf("Next: %v", err)
			}
			if b == nil {
				break
			}
			for i := range b.Len {
				r := b.Row(i)
				k := r["g"].AsString()
				got[k] = fmt.Sprintf("cnt=%v sum=%.6f p99=%.6f dc=%v f=%v l=%v e=%v la=%v t=%v",
					r["cnt"].AsInt(), r["sum_v"].AsFloat(), r["p99_v"].AsFloat(), r["dc_u"].AsInt(),
					r["first_u"].AsString(), r["last_u"].AsString(), r["earliest_u"].AsString(), r["latest_u"].AsString(),
					r["take_u"].String(),
				)
			}
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		var spilled int64
		if store != nil {
			if used, _ := store.Usage(); used != 0 {
				t.Fatalf("leaked spill bytes: %d", used)
			}
		}
		if budget != nil {
			spilled = budget.SpilledBytes()
			if budget.Used() != 0 {
				t.Fatalf("leaked budget bytes: %d", budget.Used())
			}
		}
		return got, spilled
	}

	want, _ := run(t, false)
	got, spilled := run(t, true)
	if spilled == 0 {
		t.Fatal("expected pipeline AggregateIterator to spill > 0 bytes")
	}
	if len(want) != len(got) {
		t.Fatalf("group count mismatch: got=%d want=%d", len(got), len(want))
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			t.Fatalf("group %s mismatch:\n  want: %s\n  got:  %s", k, wv, gv)
		}
	}
}
