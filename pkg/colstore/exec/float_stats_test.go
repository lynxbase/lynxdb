package exec_test

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildFloatStatsSnapshot(t *testing.T) *colstore.Snapshot {
	t.Helper()
	type rowSpec struct {
		id  int64
		f   float64
		has bool
		i   int64
		hi  bool
	}
	blocks := [][]rowSpec{
		// Block 0: finite floats [1.0, 5.0]
		{
			{id: 0, f: 1.0, has: true},
			{id: 1, f: 2.5, has: true},
			{id: 2, f: 5.0, has: true},
		},
		// Block 1: finite floats [10.0, 20.0]
		{
			{id: 3, f: 10.0, has: true},
			{id: 4, f: 15.0, has: true},
			{id: 5, f: 20.0, has: true},
		},
		// Block 2: mixed finite + NaN (must not return all for >, <, == or none for !=)
		{
			{id: 6, f: 1.0, has: true},
			{id: 7, f: math.NaN(), has: true},
			{id: 8, f: 1.0, has: true},
		},
		// Block 3: all NaN (distinct NaN payloads -> non-const, minF > maxF)
		{
			{id: 9, f: math.Float64frombits(0x7ff8000000000001), has: true},
			{id: 10, f: math.Float64frombits(0x7ff8000000000002), has: true},
		},
		// Block 4: const NaN
		{
			{id: 11, f: math.NaN(), has: true},
			{id: 12, f: math.NaN(), has: true},
		},
		// Block 5: -0.0 and +0.0 (non-const bitwise, equal numerically)
		{
			{id: 13, f: math.Copysign(0, -1), has: true},
			{id: 14, f: 0.0, has: true},
		},
		// Block 6: -Inf, 0, +Inf
		{
			{id: 15, f: math.Inf(-1), has: true},
			{id: 16, f: 0.0, has: true},
			{id: 17, f: math.Inf(1), has: true},
		},
		// Block 7: const +Inf
		{
			{id: 18, f: math.Inf(1), has: true},
			{id: 19, f: math.Inf(1), has: true},
		},
		// Block 8: const -Inf
		{
			{id: 20, f: math.Inf(-1), has: true},
			{id: 21, f: math.Inf(-1), has: true},
		},
		// Block 9: sparse floats [100.0, 200.0] with a missing row
		{
			{id: 22, f: 100.0, has: true},
			{id: 23, has: false},
			{id: 24, f: 200.0, has: true},
		},
		// Block 10: mixed int and float on the same path
		{
			{id: 25, i: 50, hi: true},
			{id: 26, f: 50.5, has: true},
			{id: 27, f: 60.0, has: true},
		},
	}

	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	var ts int64 = 1_700_000_000_000_000_000
	for _, blk := range blocks {
		batch := shred.NewBatch(shred.Options{})
		times := make([]int64, len(blk))
		for r, row := range blk {
			batch.Col("id", vec.KindInt).AppendInt(r, row.id)
			if row.has {
				batch.Col("v", vec.KindFloat).AppendFloat(r, row.f)
			}
			if row.hi {
				batch.Col("v", vec.KindInt).AppendInt(r, row.i)
			}
			times[r] = ts
			ts += 1_000_000
		}
		batch.AppendRows(times, 0)
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(bytes.Clone(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	t.Cleanup(tbl.Close)
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	t.Cleanup(snap.Release)
	return snap
}

func evalNumericRow(op exec.Op, v, lit exec.Value, wantKind vec.Kind) bool {
	if wantKind != exec.KindAny && v.Kind != wantKind {
		return false
	}
	var rhs float64
	switch lit.Kind {
	case vec.KindInt:
		rhs = float64(lit.Int)
	case vec.KindFloat:
		rhs = lit.Float
	default:
		return false
	}
	switch v.Kind {
	case vec.KindFloat:
		switch op {
		case exec.OpEq:
			return v.Float == rhs
		case exec.OpNe:
			return v.Float != rhs
		case exec.OpLt:
			return v.Float < rhs
		case exec.OpLe:
			return v.Float <= rhs
		case exec.OpGt:
			return v.Float > rhs
		case exec.OpGe:
			return v.Float >= rhs
		}
	case vec.KindInt:
		if math.IsNaN(rhs) {
			return op == exec.OpNe
		}
		if lit.Kind == vec.KindInt {
			switch op {
			case exec.OpEq:
				return v.Int == lit.Int
			case exec.OpNe:
				return v.Int != lit.Int
			case exec.OpLt:
				return v.Int < lit.Int
			case exec.OpLe:
				return v.Int <= lit.Int
			case exec.OpGt:
				return v.Int > lit.Int
			case exec.OpGe:
				return v.Int >= lit.Int
			}
		}
		f := float64(v.Int)
		switch op {
		case exec.OpEq:
			return f == rhs
		case exec.OpNe:
			return f != rhs
		case exec.OpLt:
			return f < rhs
		case exec.OpLe:
			return f <= rhs
		case exec.OpGt:
			return f > rhs
		case exec.OpGe:
			return f >= rhs
		}
	}
	return false
}

func TestFloatMinMaxPruningMatchesRowEval(t *testing.T) {
	t.Parallel()
	snap := buildFloatStatsSnapshot(t)
	ops := []struct {
		name string
		op   exec.Op
		fn   func(*exec.Expr, *exec.Expr) *exec.Expr
	}{
		{"eq", exec.OpEq, exec.Eq},
		{"ne", exec.OpNe, exec.Ne},
		{"lt", exec.OpLt, exec.Lt},
		{"le", exec.OpLe, exec.Le},
		{"gt", exec.OpGt, exec.Gt},
		{"ge", exec.OpGe, exec.Ge},
	}
	lits := []struct {
		name string
		val  *exec.Expr
	}{
		{"neg_inf", exec.Float(math.Inf(-1))},
		{"neg_zero", exec.Float(math.Copysign(0, -1))},
		{"pos_zero", exec.Float(0.0)},
		{"one", exec.Float(1.0)},
		{"three", exec.Float(3.0)},
		{"ten", exec.Float(10.0)},
		{"fifty", exec.Int(50)},
		{"fifty_half", exec.Float(50.5)},
		{"pos_inf", exec.Float(math.Inf(1))},
		{"nan", exec.Float(math.NaN())},
	}
	kinds := []struct {
		name string
		kind vec.Kind
	}{
		{"float", vec.KindFloat},
		{"any", exec.KindAny},
	}

	// Row-level oracle: evaluate via scalar expression (op(v + 0.0, lit) is not
	// identical for ints, so compare directly via reference engine by running
	// exec.RowExpr over every row of an unfiltered scan).
	allPlan := &exec.Project{
		Input: &exec.Scan{},
		Exprs: []exec.Named{
			{Name: "id", Expr: exec.Col("id", vec.KindInt)},
			{Name: "v", Expr: exec.Col("v", exec.KindAny)},
		},
	}
	allRes, err := exec.Run(context.Background(), snap, allPlan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}

	for _, k := range kinds {
		for _, op := range ops {
			for _, lit := range lits {
				name := k.name + "/" + op.name + "/" + lit.name
				t.Run(name, func(t *testing.T) {
					pred := op.fn(exec.Col("v", k.kind), lit.val)
					var wantIDs []int64
					for r := 0; r < allRes.Rows; r++ {
						if evalNumericRow(op.op, allRes.Value(r, 1), lit.val.Value, k.kind) {
							wantIDs = append(wantIDs, allRes.Value(r, 0).Int)
						}
					}

					plan := &exec.Sort{
						Input: &exec.Project{
							Input: &exec.Scan{Filter: pred},
							Exprs: []exec.Named{{Name: "id", Expr: exec.Col("id", vec.KindInt)}},
						},
						By: []exec.Order{{Column: "id"}},
					}
					gotRes, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4, Forgetful: true})
					if err != nil {
						t.Fatal(err)
					}
					var gotIDs []int64
					for r := 0; r < gotRes.Rows; r++ {
						gotIDs = append(gotIDs, gotRes.Value(r, 0).Int)
					}
					if len(gotIDs) != len(wantIDs) {
						t.Fatalf("got IDs %v, want %v", gotIDs, wantIDs)
					}
					for i := range gotIDs {
						if gotIDs[i] != wantIDs[i] {
							t.Fatalf("got IDs %v, want %v", gotIDs, wantIDs)
						}
					}
				})
			}
		}
	}

	// Verify that MinFloat/MaxFloat actually skips blocks without decoding.
	plan := &exec.Project{
		Input: &exec.Scan{Filter: exec.Gt(exec.Col("v", vec.KindFloat), exec.Float(150.0))},
		Exprs: []exec.Named{{Name: "id", Expr: exec.Col("id", vec.KindInt)}},
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	// Blocks 0, 1, 2, 3, 4, 5, 8, 10 have MaxFloat <= 150 or all NaN -> 8 skipped by stats.
	if res.Stats.SkippedByStats < 8 {
		t.Fatalf("expected >= 8 blocks skipped by float stats, got %d (blocks=%d matched=%d)",
			res.Stats.SkippedByStats, res.Stats.Blocks, res.Stats.BlocksMatched)
	}
}
