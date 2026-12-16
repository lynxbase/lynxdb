package exec_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func castStringFunc(t *testing.T, from ir.Type) func() exec.Func {
	t.Helper()
	fn, err := irfunc.Cast(&ir.Cast{X: &ir.FieldRef{Name: "s", T: from}, To: ir.String})
	if err != nil {
		t.Fatal(err)
	}

	return fn
}

func TestChartSeriesPartCounts(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	for i := 0; i < 600; i++ {
		if i%6 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"v":1}`, 1_700_000_000_000_000+int64(i)*1_000_000)))
			continue
		}
		svc := fmt.Sprintf("svc-%02d", i%12)
		docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"svc":%q,"v":1}`, 1_700_000_000_000_000+int64(i)*1_000_000, svc)))
	}
	tbl := buildTable(t, docs, "ts", layout{name: "arrival", blockRows: 100, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	for _, useNull := range []bool{true, false} {
		t.Run(fmt.Sprintf("usenull=%v", useNull), func(t *testing.T) {
			plan := &exec.Sort{
				By: []exec.Order{{Column: "svc", NullsFirst: true}},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys:  []exec.Named{{Name: "svc", Expr: exec.Col("svc", exec.KindAny)}},
					Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 0,
						ValueAgg:  0,
						Limit:     4,
						UseOther:  true,
						UseNull:   useNull,
						NullStr:   "NULL",
						OtherStr:  "OTHER",
						Format:    castStringFunc(t, ir.Any),
					},
				},
			}
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
			if err != nil {
				t.Fatal(err)
			}
			if res.Stats.CountedByIndex == 0 {
				t.Fatalf("expected Part.Counts fast path (CountedByIndex > 0), got %+v", res.Stats)
			}
			var total int64
			hasNull := false
			for i := 0; i < res.Rows; i++ {
				lbl := string(res.Value(i, 0).Bytes)
				n := res.Value(i, 1).Int
				total += n
				if lbl == "NULL" {
					hasNull = true
				}
			}
			wantTotal := int64(600)
			if !useNull {
				wantTotal = 500
			}
			if total != wantTotal {
				t.Fatalf("total=%d, want %d", total, wantTotal)
			}
			if hasNull != useNull {
				t.Fatalf("hasNull=%v, want %v", hasNull, useNull)
			}
		})
	}
}

func TestChartSeriesCountedByTime(t *testing.T) {
	t.Parallel()
	var docs [][]byte
	base := int64(1_700_000_000_000_000)
	// First 400 rows belong to 4 services, sorted by svc; last 200 rows have null svc.
	for i := 0; i < 600; i++ {
		ts := base + int64(i%10)*60_000_000
		if i < 400 {
			svc := fmt.Sprintf("svc-%02d", i/100)
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"svc":%q}`, ts, svc)))
		} else {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d}`, ts)))
		}
	}
	tbl := buildTable(t, docs, "ts", layout{name: "sorted", blockRows: 50, parts: 2, sortKey: []string{"svc"}})
	snap := tbl.Snapshot()
	defer snap.Release()

	for _, useNull := range []bool{true, false} {
		t.Run(fmt.Sprintf("usenull=%v", useNull), func(t *testing.T) {
			plan := &exec.Sort{
				By: []exec.Order{
					{Column: "_time", NullsFirst: true},
					{Column: "svc", NullsFirst: true},
				},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(60_000_000_000))},
						{Name: "svc", Expr: exec.Col("svc", exec.KindAny)},
					},
					Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1,
						ValueAgg:  0,
						Limit:     2,
						UseOther:  false,
						UseNull:   useNull,
						NullStr:   "NULL",
						OtherStr:  "OTHER",
						Format:    castStringFunc(t, ir.Any),
					},
				},
			}
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
			if err != nil {
				t.Fatal(err)
			}
			if res.Stats.CountedByTime == 0 {
				t.Fatalf("expected CountedByTime > 0, got %+v", res.Stats)
			}
			for i := 0; i < res.Rows; i++ {
				if !useNull && string(res.Value(i, 1).Bytes) == "NULL" {
					t.Fatalf("unexpected NULL series when usenull=false")
				}
			}
		})
	}
}

func TestChartSeriesSharedPartDictAndMissingParts(t *testing.T) {
	t.Parallel()
	// Part 0 has svc-00..svc-05; part 1 has svc-03..svc-09.
	var docs [][]byte
	base := int64(1_700_000_000_000_000)
	for i := 0; i < 600; i++ {
		svc := fmt.Sprintf("svc-%02d", i%6)
		if i >= 300 {
			svc = fmt.Sprintf("svc-%02d", 3+(i%7))
		}
		docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"k":"b%d","svc":%q,"x":%d}`, base+int64(i)*1000, i%4, svc, i%10)))
	}
	tbl := buildTable(t, docs, "ts", layout{name: "shared", blockRows: 100, parts: 2, shared: true})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Sort{
		By: []exec.Order{
			{Column: "k", NullsFirst: true},
			{Column: "svc", NullsFirst: true},
		},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "k", Expr: exec.Col("k", exec.KindAny)},
				{Name: "svc", Expr: exec.Col("svc", exec.KindAny)},
			},
			Aggs: []exec.Agg{
				{Name: "c", Func: exec.Count},
				{Name: "s", Func: exec.Sum, Arg: exec.Col("x", exec.KindAny)},
			},
			Chart: &exec.ChartSeries{
				SeriesKey: 1,
				ValueAgg:  0,
				Limit:     4,
				UseOther:  true,
				UseNull:   true,
				NullStr:   "NULL",
				OtherStr:  "OTHER",
				Format:    castStringFunc(t, ir.Any),
			},
		},
	}
	res1, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	res4, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if got1, got4 := resultRows(res1), resultRows(res4); fmt.Sprint(got1) != fmt.Sprint(got4) {
		t.Fatalf("worker mismatch:\nw1=%v\nw4=%v", got1, got4)
	}
	var total int64
	for i := 0; i < res4.Rows; i++ {
		total += res4.Value(i, 2).Int
	}
	if total != 600 {
		t.Fatalf("total rows=%d, want 600", total)
	}
}

func TestChartSeriesRawFloatFormatting(t *testing.T) {
	t.Parallel()
	docs := [][]byte{
		[]byte(`{"ts":1700000000000000,"k":"a","s":1,"v":10}`),
		[]byte(`{"ts":1700000001000000,"k":"a","s":1.0,"v":20}`),
		[]byte(`{"ts":1700000002000000,"k":"a","s":"1","v":30}`),
		[]byte(`{"ts":1700000003000000,"k":"a","s":"1.0","v":40}`),
		[]byte(`{"ts":1700000004000000,"k":"a","s":2.5,"v":5}`),
		[]byte(`{"ts":1700000005000000,"k":"a","s":true,"v":6}`),
		[]byte(`{"ts":1700000006000000,"k":"a","s":"true","v":7}`),
		[]byte(`{"ts":1700000007000000,"k":"a","s":null,"v":8}`),
		[]byte(`{"ts":1700000008000000,"k":"a","s":"NULL","v":9}`),
	}
	tbl := buildTable(t, docs, "ts", layout{name: "one", blockRows: 100, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Sort{
		By: []exec.Order{{Column: "s", NullsFirst: true}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "k", Expr: exec.Col("k", exec.KindAny)},
				{Name: "s", Expr: exec.Col("s", exec.KindAny)},
			},
			Aggs: []exec.Agg{
				{Name: "sum_v", Func: exec.Sum, Arg: exec.Col("v", exec.KindAny)},
			},
			Chart: &exec.ChartSeries{
				SeriesKey: 1,
				ValueAgg:  0,
				Limit:     0,
				UseOther:  false,
				UseNull:   true,
				NullStr:   "NULL",
				OtherStr:  "OTHER",
				Format:    castStringFunc(t, ir.Any),
			},
		},
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for i := 0; i < res.Rows; i++ {
		got[string(res.Value(i, 1).Bytes)] = res.Value(i, 2).Int
	}
	// int(1)+"1"=40, float(1.0)+"1.0"=60, float(2.5)=5, bool(true)+"true"=13, null+"NULL"=17
	want := map[string]int64{
		"1":    40,
		"1.0":  60,
		"2.5":  5,
		"true": 13,
		"NULL": 17,
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, wv := range want {
		if got[k] != wv {
			t.Fatalf("series %q: got %d, want %d (all=%v)", k, got[k], wv, got)
		}
	}
}

func TestChartSeriesStagedPartitionPath(t *testing.T) {
	t.Parallel()
	// Generate enough distinct (k, s) groups to cross the default serialGroups threshold (4096)
	// so finishChart exercises the multi-partition spill and merge path.
	var docs [][]byte
	base := int64(1_700_000_000_000_000)
	for b := 0; b < 300; b++ {
		for s := 0; s < 16; s++ {
			docs = append(docs, []byte(fmt.Sprintf(
				`{"ts":%d,"k":"b%03d","s":"s%02d","v":%d,"u":"u%d"}`,
				base+int64(b*16+s)*1000, b, s, (s+1)*10, (b+s)%25,
			)))
		}
	}
	tbl := buildTable(t, docs, "ts", layout{name: "parts", blockRows: 256, parts: 3})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Sort{
		By: []exec.Order{
			{Column: "k", NullsFirst: true},
			{Column: "s", NullsFirst: true},
		},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "k", Expr: exec.Col("k", exec.KindAny)},
				{Name: "s", Expr: exec.Col("s", exec.KindAny)},
			},
			Aggs: []exec.Agg{
				{Name: "c", Func: exec.Count},
				{Name: "s_v", Func: exec.Sum, Arg: exec.Col("v", exec.KindAny)},
				{Name: "avg_v", Func: exec.Avg, Arg: exec.Col("v", exec.KindAny)},
				{Name: "dc_u", Func: exec.CountDistinct, Arg: exec.Col("u", exec.KindAny)},
				{Name: "p95_v", Func: exec.Percentile, Arg: exec.Col("v", exec.KindAny), P: 95},
			},
			Chart: &exec.ChartSeries{
				SeriesKey: 1,
				ValueAgg:  1,
				Limit:     5,
				UseOther:  true,
				UseNull:   true,
				NullStr:   "NULL",
				OtherStr:  "OTHER",
				Format:    castStringFunc(t, ir.Any),
			},
		},
	}
	res1, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	res4, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	if res4.Rows != 300*6 {
		t.Fatalf("got %d rows, want %d (300 buckets x 5 top + OTHER)", res4.Rows, 300*6)
	}
	if got1, got4 := resultRows(res1), resultRows(res4); fmt.Sprint(got1) != fmt.Sprint(got4) {
		t.Fatalf("worker 1 vs 4 mismatch on staged chart path")
	}
}

func TestAccumulatorMergeAndFloats(t *testing.T) {
	t.Parallel()
	aggs := []exec.RowAgg{
		{Func: exec.Count, Rows: true},
		{Func: exec.Sum},
		{Func: exec.Avg},
		{Func: exec.Min},
		{Func: exec.Max},
		{Func: exec.Var},
		{Func: exec.StdevPop},
		{Func: exec.CountDistinct},
		{Func: exec.ApproxDistinct},
		{Func: exec.Percentile, P: 50},
		{Func: exec.First},
		{Func: exec.Last},
		{Func: exec.Earliest},
		{Func: exec.Latest},
	}
	acc, err := exec.NewAccumulator(aggs)
	if err != nil {
		t.Fatal(err)
	}
	defer acc.Release()

	ref, err := exec.NewAccumulator(aggs)
	if err != nil {
		t.Fatal(err)
	}
	defer ref.Release()

	type row struct {
		g  int
		v  exec.Value
		at int64
	}
	rows := []row{
		{0, exec.Value{Kind: vec.KindInt, Int: 10}, 300},
		{1, exec.Value{Kind: vec.KindInt, Int: 20}, 100},
		{0, exec.Value{Kind: vec.KindInt, Int: 30}, 200},
		{1, exec.Value{Kind: vec.KindInt, Int: 10}, 400},
		{2, exec.Value{Kind: vec.KindFloat, Float: 1.5}, 500},
	}
	vals := make([]exec.Value, len(aggs))
	for _, r := range rows {
		for i := range vals {
			vals[i] = r.v
		}
		acc.Add(r.g, vals, r.at)
		if r.g < 2 {
			ref.Add(0, vals, r.at)
		}
	}
	if !acc.Merge(0, 1) {
		t.Fatal("Merge returned false for mergeable aggs")
	}
	// Group 2 has a float, but only group 0 survives -> Sum/Min/Max must emit KindInt.
	floats := acc.ArgFloats([]int{0})
	got := acc.ResultWithFloats(0, nil, floats)
	want := ref.Result(0, nil)
	if len(got) != len(want) {
		t.Fatalf("len=%d, want %d", len(got), len(want))
	}
	for i := range got {
		if render(got[i]) != render(want[i]) {
			t.Fatalf("agg[%d]: got %s, want %s", i, render(got[i]), render(want[i]))
		}
	}

	// Verify List/Take reject Merge.
	for _, fn := range []exec.AggFunc{exec.List, exec.Take} {
		a, err := exec.NewAccumulator([]exec.RowAgg{{Func: fn, Size: 5}})
		if err != nil {
			t.Fatal(err)
		}
		a.Add(0, []exec.Value{{Kind: vec.KindInt, Int: 1}}, 1)
		a.Add(1, []exec.Value{{Kind: vec.KindInt, Int: 2}}, 2)
		if a.Merge(0, 1) {
			a.Release()
			t.Fatalf("expected Merge to return false for %v", fn)
		}
		a.Release()
	}
}

func TestChartSeriesPostTotal(t *testing.T) {
	t.Parallel()
	// Verify OpTotal above ChartSeries sums surviving post-chart rows instead
	// of substituting raw scan row count (which includes dropped null/other rows).
	docs := [][]byte{
		[]byte(`{"ts":1700000000000000,"s":"a"}`),
		[]byte(`{"ts":1700000001000000,"s":"a"}`),
		[]byte(`{"ts":1700000002000000,"s":"b"}`),
		[]byte(`{"ts":1700000003000000,"s":"c"}`),
		[]byte(`{"ts":1700000004000000}`),
	}
	tbl := buildTable(t, docs, "ts", layout{name: "one", blockRows: 100, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Sort{
		By: []exec.Order{{Column: "s", NullsFirst: true}},
		Input: &exec.Project{
			Exprs: []exec.Named{
				{Name: "s", Expr: exec.Col("s", exec.KindAny)},
				{Name: "n", Expr: exec.Col("n", exec.KindAny)},
				{Name: "tot", Expr: exec.Total(exec.Col("n", exec.KindAny))},
			},
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "s", Expr: exec.Col("s", exec.KindAny)}},
				Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
				Chart: &exec.ChartSeries{
					SeriesKey: 0,
					ValueAgg:  0,
					Limit:     1,
					UseOther:  false,
					UseNull:   false,
					NullStr:   "NULL",
					OtherStr:  "OTHER",
					Format:    castStringFunc(t, ir.Any),
				},
			},
		},
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 1 {
		t.Fatalf("got %d rows, want 1", res.Rows)
	}
	if got := res.Value(0, 2).Int; got != 2 {
		t.Fatalf("tot=%d, want 2 (surviving rows, not raw scan 5)", got)
	}
}

func TestChartSeriesMissingFormatterErrorsUnsupported(t *testing.T) {
	t.Parallel()
	docs := [][]byte{[]byte(`{"ts":1700000000000000,"s":42}`)}
	tbl := buildTable(t, docs, "ts", layout{name: "one", blockRows: 100, parts: 1})
	snap := tbl.Snapshot()
	defer snap.Release()

	plan := &exec.Aggregate{
		Input: &exec.Scan{},
		Keys:  []exec.Named{{Name: "s", Expr: exec.Col("s", exec.KindAny)}},
		Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		Chart: &exec.ChartSeries{
			SeriesKey: 0,
			ValueAgg:  0,
			UseNull:   true,
			NullStr:   "NULL",
		},
	}
	_, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
	if !errors.Is(err, exec.ErrUnsupported) {
		t.Fatalf("err=%v, want ErrUnsupported", err)
	}
	// Verify unused part import check is clean: ensure snapshot has parts.
	if len(snap.Parts()) == 0 || snap.Parts()[0].Part == (*part.Part)(nil) || tbl == (*colstore.Table)(nil) {
		t.Fatal("unexpected empty snapshot")
	}
}

func TestChartSeriesStagedDirectAbsorb(t *testing.T) {
	t.Parallel()
	// Wide integer key range (> maxCodes) forces aggWorker.byRow -> w.agg.staged
	// while x.parts stays nil, exercising finishChart's direct staged record
	// absorption with both word-only and variable-size (DDSketch/HLL) states.
	var docs [][]byte
	base := int64(1_700_000_000_000_000)
	for i := 0; i < 600; i++ {
		k := int64((i % 20) * 100_000)
		s := fmt.Sprintf("s%02d", i%15)
		if i%30 == 0 {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"k":%d,"v":%d}`, base+int64(i)*1000, k, (i%50)+1)))
		} else {
			docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"k":%d,"s":%q,"v":%d}`, base+int64(i)*1000, k, s, (i%50)+1)))
		}
	}
	tbl := buildTable(t, docs, "ts", layout{name: "wide", blockRows: 150, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	for _, tc := range []struct {
		name     string
		useOther bool
		useNull  bool
	}{
		{"useother_true_usenull_true", true, true},
		{"useother_false_usenull_false", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Sort{
				By: []exec.Order{
					{Column: "k", NullsFirst: true},
					{Column: "s", NullsFirst: true},
				},
				Input: &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "k", Expr: exec.Col("k", exec.KindAny)},
						{Name: "s", Expr: exec.Col("s", exec.KindAny)},
					},
					Aggs: []exec.Agg{
						{Name: "c", Func: exec.Count},
						{Name: "p95", Func: exec.Percentile, Arg: exec.Col("v", exec.KindAny), P: 95},
						{Name: "est", Func: exec.ApproxDistinct, Arg: exec.Col("v", exec.KindAny)},
					},
					Chart: &exec.ChartSeries{
						SeriesKey: 1,
						ValueAgg:  0,
						Limit:     5,
						UseOther:  tc.useOther,
						UseNull:   tc.useNull,
						NullStr:   "NULL",
						OtherStr:  "OTHER",
						Format:    castStringFunc(t, ir.Any),
					},
				},
			}
			res1, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			res4, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
			if err != nil {
				t.Fatal(err)
			}
			if got1, got4 := resultRows(res1), resultRows(res4); fmt.Sprint(got1) != fmt.Sprint(got4) {
				t.Fatalf("worker 1 vs 4 mismatch:\nw1=%v\nw4=%v", got1, got4)
			}
		})
	}
}

func TestChartSeriesCountedDictTrailingKey(t *testing.T) {
	t.Parallel()
	// Sort by leading key ServiceName so blocks have encConst ServiceName +
	// encDict (counted) SeverityText (including blocks with nulls), exercising
	// classifyKey's DecodeCounts path on multi-key count aggregations.
	var docs [][]byte
	base := int64(1_700_000_000_000_000)
	sevs := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	for s := 0; s < 4; s++ {
		for i := 0; i < 400; i++ {
			ts := base + int64(s*400+i)*1000
			if s == 3 && i%5 == 0 {
				docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"ServiceName":"svc-%d"}`, ts, s)))
			} else {
				docs = append(docs, []byte(fmt.Sprintf(`{"ts":%d,"ServiceName":"svc-%d","SeverityText":%q}`, ts, s, sevs[i%len(sevs)])))
			}
		}
	}
	tbl := buildTable(t, docs, "ts", layout{name: "sorted", blockRows: 200, parts: 1, sortKey: []string{"ServiceName"}})
	snap := tbl.Snapshot()
	defer snap.Release()

	for _, useNull := range []bool{false, true} {
		plan := &exec.Sort{
			By: []exec.Order{
				{Column: "ServiceName", NullsFirst: true},
				{Column: "SeverityText", NullsFirst: true},
			},
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
					{Name: "SeverityText", Expr: exec.Col("SeverityText", exec.KindAny)},
				},
				Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
				Chart: &exec.ChartSeries{
					SeriesKey: 1,
					ValueAgg:  0,
					Limit:     10,
					UseOther:  true,
					UseNull:   useNull,
					NullStr:   "NULL",
					OtherStr:  "OTHER",
					Format:    castStringFunc(t, ir.Any),
				},
			},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatalf("usenull=%v: %v", useNull, err)
		}
		var total int64
		for i := 0; i < res.Rows; i++ {
			total += res.Value(i, 2).Int
		}
		want := int64(1600)
		if !useNull {
			want = 1600 - 80
		}
		if total != want {
			t.Fatalf("usenull=%v: total=%d, want %d", useNull, total, want)
		}
	}
}

func TestCancelDistinctSeriesMerge(t *testing.T) {
	t.Parallel()
	acc, err := exec.NewAccumulator([]exec.RowAgg{{Func: exec.CountDistinct}})
	if err != nil {
		t.Fatal(err)
	}
	defer acc.Release()
	for i := range 4096 {
		acc.Add(1, []exec.Value{{Kind: vec.KindInt, Int: int64(i)}}, 0)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ok, err := acc.MergeContext(ctx, 0, 1); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("merge after cancellation: %v, %v", ok, err)
	}
}
