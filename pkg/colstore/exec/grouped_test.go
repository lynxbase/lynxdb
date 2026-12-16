package exec_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestGroupedDistinctAcrossSpills(t *testing.T) {
	t.Parallel()
	bounds := exec.DefaultLimits()
	bounds.TableGroups, bounds.SerialGroups = 16, 8
	bounds.StageBudget = 16 << 10
	// Each part supplies a different physical kind for the same key and
	// argument. The integer and float parts overlap at exactly one.
	var docs [][]byte
	for i := range 3072 {
		k, v := fmt.Sprint(i%71*100003+1), fmt.Sprint(i%37+1)
		switch i / 1024 {
		case 1:
			k = fmt.Sprintf("%d.0", i%7+1)
			v = fmt.Sprintf("%d.0", i%37+1)
		case 2:
			k = fmt.Sprintf("\"%d\"", i%7+1)
			v = fmt.Sprintf("\"%d\"", i%37+1)
		}
		switch i % 13 {
		case 0:
			docs = append(docs, []byte(`{}`))
		case 1:
			docs = append(docs, []byte(`{"k":null,"v":null}`))
		default:
			docs = append(docs, fmt.Appendf(nil, `{"k":%s,"v":%s,"s":"value%d"}`, k, v, i%11))
		}
	}
	plan := &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("k"), Aggs: []exec.Agg{
		{Name: "rows", Func: exec.Count}, {Name: "users", Func: exec.CountDistinct, Arg: anyOf("v")},
		{Name: "sum", Func: exec.Sum, Arg: anyOf("v")}, {Name: "avg", Func: exec.Avg, Arg: anyOf("v")},
		{Name: "low", Func: exec.Min, Arg: str("s")}, {Name: "high", Func: exec.Max, Arg: str("s")},
		{Name: "estimate", Func: exec.ApproxDistinct, Arg: anyOf("v")}, {Name: "median", Func: exec.Percentile, Arg: anyOf("v"), P: 50},
	}}
	for _, n := range []int{0, 1, len(docs)} {
		snap := buildTable(t, docs[:n], "", layout{blockRows: 128, parts: 3}).Snapshot()
		rows := referenceRows(t, docs[:n], "")
		want := reference(rows, plan, false)
		for _, w := range []int{1, 4} {
			want.run(t, snap, plan, w, bounds)
		}
		if n == len(docs) {
			ctx, cancel := context.WithCancel(t.Context())
			budget := mem.NewBudget(256<<10, cancel)
			_, err := bounds.Run(ctx, snap, plan, exec.Options{Workers: 4, Budget: budget})
			cancel()
			var le *mem.LimitError
			if !errors.As(err, &le) || budget.Used() != 0 {
				t.Fatalf("budget error %v, %d bytes still charged", err, budget.Used())
			}
			_, err = bounds.Run(ctx, snap, plan, exec.Options{Workers: 4})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled query returned %v", err)
			}
		}
		snap.Release()
	}
}

func TestDistinctOnlyOutputBatches(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	for i := range 3200 {
		docs = append(docs, fmt.Appendf(nil, `{"k":%d,"v":%d}`, i*100003, i%7))
		docs = append(docs, fmt.Appendf(nil, `{"k":%d}`, i*100003))
	}
	snap := buildTable(t, docs, "", layout{blockRows: 2048, parts: 2}).Snapshot()
	defer snap.Release()
	rows := referenceRows(t, docs, "")
	agg := &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("k"), Aggs: []exec.Agg{
		{Name: "users", Func: exec.CountDistinct, Arg: anyOf("v")},
		{Name: "empty", Func: exec.CountDistinct, Arg: anyOf("absent")},
	}}
	top := &exec.Sort{Input: &exec.Filter{Input: agg, Cond: exec.Gt(anyOf("users"), exec.Int(0))}, By: []exec.Order{{Column: "k", Desc: true}}, Limit: 10}
	for _, workers := range []int{1, 4} {
		check(t, snap, rows, agg, false, workers)
		check(t, snap, rows, top, true, workers)
	}
}

func TestSelectedSparseIntegerGroups(t *testing.T) {
	t.Parallel()
	bounds := exec.DefaultLimits()
	bounds.TableGroups, bounds.SerialGroups = 16, 8
	bounds.StageBudget = 4 << 10
	var docs [][]byte
	for i := range 4096 {
		k := int64(i%67-33) << 40
		if i%5 < 3 {
			k = -1
		}
		docs = append(docs, fmt.Appendf(nil, `{"k":%d,"v":%d,"pick":%d}`, k, i%23, i%7))
	}
	snap := buildTable(t, docs, "", layout{blockRows: 256, parts: 3}).Snapshot()
	defer snap.Release()
	rows := referenceRows(t, docs, "")
	input := &exec.Scan{Filter: exec.Gt(anyOf("pick"), exec.Int(2))}
	for _, aggs := range [][]exec.Agg{
		{{Name: "rows", Func: exec.Count}},
		{{Name: "users", Func: exec.CountDistinct, Arg: anyOf("v")}, {Name: "total", Func: exec.Sum, Arg: anyOf("v")}},
	} {
		plan := &exec.Aggregate{Input: input, Keys: keys("k"), Aggs: aggs}
		want := reference(rows, plan, false)
		for _, workers := range []int{1, 4} {
			want.run(t, snap, plan, workers, bounds)
		}
	}
}
