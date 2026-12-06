package exec_test

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestSumAvgInt64Overflow(t *testing.T) {
	const (
		fiveE18  = int64(5_000_000_000_000_000_000)
		exactBig = int64((1 << 53) + 1) // 9007199254740993: exact in int64, not in float64
	)

	var docs [][]byte
	ts := int64(1_700_000_000_000_000)
	add := func(doc string) {
		docs = append(docs, []byte(doc))
		ts += 1_000_000
	}

	// Group "pos": 3 * 5e18 -> sum = 1.5e19 (float), avg = 5e18.
	for i := 0; i < 3; i++ {
		add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"pos","u":%d,"s":"%d","m":%d,"keep":%d}`, ts, fiveE18, fiveE18, fiveE18, i%2))
	}
	// Group "neg": 3 * -5e18 -> sum = -1.5e19 (float), avg = -5e18.
	for i := 0; i < 3; i++ {
		add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"neg","u":%d,"s":"%d","m":%d,"keep":%d}`, ts, -fiveE18, -fiveE18, -fiveE18, i%2))
	}
	// Group "cancel": MaxInt64 + MaxInt64 + MinInt64 + MinInt64 + 42 -> sum = 40 (exact int64), avg = 8.
	for i, v := range []int64{math.MaxInt64, math.MaxInt64, math.MinInt64, math.MinInt64, 42} {
		add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"cancel","u":%d,"s":"%d","m":%d,"keep":%d}`, ts, v, v, v, i%2))
	}
	// Group "exact": 2^53 + 1 -> sum must stay exact int64 even while sibling groups overflow.
	add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"exact","u":%d,"s":"%d","m":%d,"keep":1}`, ts, exactBig, exactBig, exactBig))
	// Group "mix": 5e18 + 5e18 + 0.5 in column m -> sum = 1e19, avg ≈ 3333333333333333500.
	add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"mix","u":%d,"s":"%d","m":%d,"keep":1}`, ts, fiveE18, fiveE18, fiveE18))
	add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"mix","u":%d,"s":"%d","m":%d,"keep":0}`, ts, fiveE18, fiveE18, fiveE18))
	add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"mix","u":0,"s":"0","m":0.5,"keep":1}`, ts))
	// Group "mix_cancel": 5e18 + 5e18 - 5e18 - 5e18 + 0.5 -> int sum cancels to 0, leaving exact 0.5.
	for _, v := range []int64{fiveE18, fiveE18, -fiveE18, -fiveE18} {
		add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"mix_cancel","u":%d,"s":"%d","m":%d,"keep":1}`, ts, v, v, v))
	}
	add(fmt.Sprintf(`{"ts":%d,"k":"all","g":"mix_cancel","u":0,"s":"0","m":0.5,"keep":1}`, ts))

	// Extra single-group table for pure ungrouped overflow (Case 1 and Case 2).
	pureDocs := [][]byte{
		[]byte(fmt.Sprintf(`{"ts":1,"u":%d}`, fiveE18)),
		[]byte(fmt.Sprintf(`{"ts":2,"u":%d}`, fiveE18)),
		[]byte(fmt.Sprintf(`{"ts":3,"u":%d}`, fiveE18)),
	}
	mixDocs := [][]byte{
		[]byte(fmt.Sprintf(`{"ts":1,"u":%d}`, fiveE18)),
		[]byte(fmt.Sprintf(`{"ts":2,"u":%d}`, fiveE18)),
		[]byte(`{"ts":3,"u":0.5}`),
	}

	t.Run("ungrouped_pure_int64", func(t *testing.T) {
		tbl := buildTable(t, pureDocs, "ts", layout{name: "multi", blockRows: 1, parts: 3})
		snap := tbl.Snapshot()
		defer snap.Release()

		for _, workers := range []int{1, 4} {
			plan := &exec.Aggregate{
				Input: &exec.Scan{},
				Aggs: []exec.Agg{
					{Name: "s", Func: exec.Sum, Arg: exec.Col("u", vec.KindInt)},
					{Name: "a", Func: exec.Avg, Arg: exec.Col("u", vec.KindInt)},
				},
			}
			res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers})
			if err != nil {
				t.Fatal(err)
			}
			if res.Rows != 1 {
				t.Fatalf("rows=%d, want 1", res.Rows)
			}
			gotS, gotA := res.Value(0, 0), res.Value(0, 1)
			if gotS.Kind != vec.KindFloat || gotS.Float != 1.5e19 {
				t.Fatalf("workers=%d sum=%+v, want float 1.5e19", workers, gotS)
			}
			if gotA.Kind != vec.KindFloat || gotA.Float != 5e18 {
				t.Fatalf("workers=%d avg=%+v, want float 5e18", workers, gotA)
			}
		}
	})

	t.Run("ungrouped_mixed_int_float", func(t *testing.T) {
		tbl := buildTable(t, mixDocs, "ts", layout{name: "multi", blockRows: 1, parts: 3})
		snap := tbl.Snapshot()
		defer snap.Release()

		plan := &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs: []exec.Agg{
				{Name: "s", Func: exec.Sum, Arg: exec.Col("u", exec.KindAny)},
				{Name: "a", Func: exec.Avg, Arg: exec.Col("u", exec.KindAny)},
			},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		gotS, gotA := res.Value(0, 0), res.Value(0, 1)
		if gotS.Kind != vec.KindFloat || gotS.Float != 1e19 {
			t.Fatalf("sum=%+v, want float 1e19", gotS)
		}
		wantA := 1e19 / 3.0
		if gotA.Kind != vec.KindFloat || gotA.Float != wantA {
			t.Fatalf("avg=%+v, want float %g", gotA, wantA)
		}
	})

	t.Run("grouped_all_paths", func(t *testing.T) {
		testLayouts := []layout{
			{name: "one_block", blockRows: 1024, parts: 1},
			{name: "multi_part", blockRows: 2, parts: 4},
			{name: "shared_dict", blockRows: 2, parts: 3, shared: true},
			{name: "ordered", blockRows: 2, parts: 3, sortKey: []string{"k", "g"}},
		}

		for _, l := range testLayouts {
			t.Run(l.name, func(t *testing.T) {
				tbl := buildTable(t, docs, "ts", l)
				snap := tbl.Snapshot()
				defer snap.Release()

				// Ordered aggregation requires a filter on the leading sort key and typed KindInt arg.
				var filter *exec.Expr
				if l.sortKey != nil {
					filter = exec.Eq(exec.Col("k", vec.KindString), exec.Str("all"))
				}

				// 1. Pure integer column (with some groups overflowing and others staying exact int64).
				plan := &exec.Sort{
					By: []exec.Order{{Column: "g"}},
					Input: &exec.Aggregate{
						Input: &exec.Scan{Filter: filter},
						Keys:  []exec.Named{{Name: "g", Expr: exec.Col("g", vec.KindString)}},
						Aggs: []exec.Agg{
							{Name: "s", Func: exec.Sum, Arg: exec.Col("u", vec.KindInt)},
							{Name: "a", Func: exec.Avg, Arg: exec.Col("u", vec.KindInt)},
						},
					},
				}

				for _, workers := range []int{1, 4} {
					res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers})
					if err != nil {
						t.Fatal(err)
					}
					if l.sortKey != nil && !res.Stats.Ordered {
						t.Fatalf("expected ordered aggregation for layout %s", l.name)
					}
					checkGroupedIntResult(t, res, exactBig)
				}

				// 2. Filtered scan (exercises rows != nil in sumInts/addInts).
				flt := exec.Eq(exec.Col("keep", vec.KindInt), exec.Int(1))
				if filter != nil {
					flt = exec.And(filter, flt)
				}
				filteredPlan := &exec.Sort{
					By: []exec.Order{{Column: "g"}},
					Input: &exec.Aggregate{
						Input: &exec.Scan{Filter: flt},
						Keys:  []exec.Named{{Name: "g", Expr: exec.Col("g", vec.KindString)}},
						Aggs: []exec.Agg{
							{Name: "s", Func: exec.Sum, Arg: exec.Col("u", vec.KindInt)},
							{Name: "a", Func: exec.Avg, Arg: exec.Col("u", vec.KindInt)},
						},
					},
				}
				refRows := make([]refRow, len(docs))
				for i, d := range docs {
					refRows[i] = flatten(t, d, "ts")
				}
				check(t, snap, refRows, filteredPlan, true, 4)

				// 3. Mixed int64 + float64 column and numeric strings column.
				if l.sortKey == nil {
					mixedPlan := &exec.Sort{
						By: []exec.Order{{Column: "g"}},
						Input: &exec.Aggregate{
							Input: &exec.Scan{},
							Keys:  []exec.Named{{Name: "g", Expr: exec.Col("g", vec.KindString)}},
							Aggs: []exec.Agg{
								{Name: "sm", Func: exec.Sum, Arg: exec.Col("m", exec.KindAny)},
								{Name: "am", Func: exec.Avg, Arg: exec.Col("m", exec.KindAny)},
								{Name: "ss", Func: exec.Sum, Arg: exec.Col("s", vec.KindString)},
								{Name: "as", Func: exec.Avg, Arg: exec.Col("s", vec.KindString)},
							},
						},
					}
					check(t, snap, refRows, mixedPlan, true, 4)
				}
			})
		}
	})

	t.Run("spilled_partition_merge", func(t *testing.T) {
		restoreLimits := exec.SetLimits(1, 1)
		defer restoreLimits()
		restoreBudget := exec.SetStageBudget(1)
		defer restoreBudget()

		tbl := buildTable(t, docs, "ts", layout{name: "spill", blockRows: 2, parts: 4})
		snap := tbl.Snapshot()
		defer snap.Release()

		plan := &exec.Sort{
			By: []exec.Order{{Column: "g"}},
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys:  []exec.Named{{Name: "g", Expr: exec.Col("g", vec.KindString)}},
				Aggs: []exec.Agg{
					{Name: "s", Func: exec.Sum, Arg: exec.Col("u", vec.KindInt)},
					{Name: "a", Func: exec.Avg, Arg: exec.Col("u", vec.KindInt)},
				},
			},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		checkGroupedIntResult(t, res, exactBig)
	})

	t.Run("post_total_overflow", func(t *testing.T) {
		totDocs := [][]byte{
			[]byte(fmt.Sprintf(`{"ts":1,"g":"a","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":2,"g":"b","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":3,"g":"c","u":%d}`, fiveE18)),
		}
		tbl := buildTable(t, totDocs, "ts", layout{name: "tot", blockRows: 1, parts: 3})
		snap := tbl.Snapshot()
		defer snap.Release()

		agg := &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{{Name: "g", Expr: exec.Col("g", vec.KindString)}},
			Aggs:  []exec.Agg{{Name: "s", Func: exec.Sum, Arg: exec.Col("u", vec.KindInt)}},
		}
		plan := &exec.Sort{
			By: []exec.Order{{Column: "g"}},
			Input: &exec.Project{
				Input: agg,
				Exprs: []exec.Named{
					{Name: "g", Expr: exec.Col("g", exec.KindAny)},
					{Name: "s", Expr: exec.Col("s", exec.KindAny)},
					{Name: "tot", Expr: exec.Total(exec.Col("s", exec.KindAny))},
				},
			},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		if res.Rows != 3 {
			t.Fatalf("rows=%d, want 3", res.Rows)
		}
		for i := 0; i < res.Rows; i++ {
			if s := res.Value(i, 1); s.Kind != vec.KindInt || s.Int != fiveE18 {
				t.Fatalf("row %d s=%+v, want int %d", i, s, fiveE18)
			}
			if tot := res.Value(i, 2); tot.Kind != vec.KindFloat || tot.Float != 1.5e19 {
				t.Fatalf("row %d tot=%+v, want float 1.5e19", i, tot)
			}
		}

		// Cancellation back into int64 range in OpTotal.
		cancelDocs := [][]byte{
			[]byte(fmt.Sprintf(`{"ts":1,"g":"a","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":2,"g":"b","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":3,"g":"c","u":%d}`, -fiveE18)),
		}
		ctbl := buildTable(t, cancelDocs, "ts", layout{name: "cancel", blockRows: 1, parts: 3})
		csnap := ctbl.Snapshot()
		defer csnap.Release()

		cres, err := exec.Run(context.Background(), csnap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < cres.Rows; i++ {
			if tot := cres.Value(i, 2); tot.Kind != vec.KindInt || tot.Int != fiveE18 {
				t.Fatalf("row %d tot=%+v, want int %d", i, tot, fiveE18)
			}
		}
	})

	t.Run("chart_series_rank_and_other_overflow", func(t *testing.T) {
		chartDocs := [][]byte{
			[]byte(fmt.Sprintf(`{"ts":1,"g":"a","k":"s1","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":2,"g":"b","k":"s1","u":%d}`, fiveE18)),
			[]byte(`{"ts":3,"g":"a","k":"s2","u":100}`),
		}
		tbl := buildTable(t, chartDocs, "ts", layout{name: "chart", blockRows: 1, parts: 3})
		snap := tbl.Snapshot()
		defer snap.Release()

		plan := &exec.Sort{
			By: []exec.Order{{Column: "g"}, {Column: "k"}},
			Input: &exec.Aggregate{
				Input: &exec.Scan{},
				Keys: []exec.Named{
					{Name: "g", Expr: exec.Col("g", exec.KindAny)},
					{Name: "k", Expr: exec.Col("k", exec.KindAny)},
				},
				Aggs: []exec.Agg{{Name: "s", Func: exec.Sum, Arg: exec.Col("u", exec.KindAny)}},
				Chart: &exec.ChartSeries{
					SeriesKey: 1,
					ValueAgg:  0,
					Limit:     1,
					UseOther:  true,
					UseNull:   true,
					NullStr:   "NULL",
					OtherStr:  "OTHER",
					Format:    castStringFunc(t, ir.Any),
				},
			},
		}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		type row struct {
			g, k string
			v    exec.Value
		}
		want := []row{
			{"a", "OTHER", exec.Value{Kind: vec.KindInt, Int: 100}},
			{"a", "s1", exec.Value{Kind: vec.KindInt, Int: fiveE18}},
			{"b", "s1", exec.Value{Kind: vec.KindInt, Int: fiveE18}},
		}
		if res.Rows != len(want) {
			t.Fatalf("rows=%d, want %d", res.Rows, len(want))
		}
		for i, w := range want {
			g, k, v := string(res.Value(i, 0).Bytes), string(res.Value(i, 1).Bytes), res.Value(i, 2)
			if g != w.g || k != w.k || v.Kind != w.v.Kind || v.Int != w.v.Int {
				t.Fatalf("row %d = (%q, %q, %+v), want (%q, %q, %+v)", i, g, k, v, w.g, w.k, w.v)
			}
		}

		// Folded OTHER bucket itself overflows int64 across two non-top series.
		foldDocs := [][]byte{
			[]byte(fmt.Sprintf(`{"ts":1,"g":"a","k":"top","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":2,"g":"b","k":"top","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":3,"g":"c","k":"top","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":4,"g":"a","k":"s2","u":%d}`, fiveE18)),
			[]byte(fmt.Sprintf(`{"ts":5,"g":"a","k":"s3","u":%d}`, fiveE18)),
		}
		ftbl := buildTable(t, foldDocs, "ts", layout{name: "fold", blockRows: 2, parts: 3})
		fsnap := ftbl.Snapshot()
		defer fsnap.Release()

		fres, err := exec.Run(context.Background(), fsnap, plan, exec.Options{Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		foundOther := false
		for i := 0; i < fres.Rows; i++ {
			g, k, v := string(fres.Value(i, 0).Bytes), string(fres.Value(i, 1).Bytes), fres.Value(i, 2)
			if g == "a" && k == "OTHER" {
				foundOther = true
				if v.Kind != vec.KindFloat || v.Float != 1e19 {
					t.Fatalf("OTHER sum=%+v, want float 1e19", v)
				}
			}
		}
		if !foundOther {
			t.Fatal("missing OTHER row")
		}
	})

	t.Run("accumulator_add_merge_reset", func(t *testing.T) {
		acc, err := exec.NewAccumulator([]exec.RowAgg{
			{Func: exec.Sum},
			{Func: exec.Avg},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer acc.Release()

		intVal := func(n int64) exec.Value { return exec.Value{Kind: vec.KindInt, Int: n} }
		// Group 0: 5e18 + 5e18 -> 1e19 (float)
		acc.Add(0, []exec.Value{intVal(fiveE18), intVal(fiveE18)}, 1)
		acc.Add(0, []exec.Value{intVal(fiveE18), intVal(fiveE18)}, 2)
		got := acc.Result(0, nil)
		if got[0].Kind != vec.KindFloat || got[0].Float != 1e19 {
			t.Fatalf("group 0 sum=%+v, want float 1e19", got[0])
		}
		if got[1].Kind != vec.KindFloat || got[1].Float != 5e18 {
			t.Fatalf("group 0 avg=%+v, want float 5e18", got[1])
		}

		// Group 1: -5e18; merging group 1 into group 0 cancels back to exact int64 5e18.
		acc.Add(1, []exec.Value{intVal(-fiveE18), intVal(-fiveE18)}, 3)
		if !acc.Merge(0, 1) {
			t.Fatal("Merge returned false")
		}
		got = acc.Result(0, got[:0])
		if got[0].Kind != vec.KindInt || got[0].Int != fiveE18 {
			t.Fatalf("merged sum=%+v, want int %d", got[0], fiveE18)
		}
		wantAvg := float64(fiveE18) / 3.0
		if got[1].Kind != vec.KindFloat || got[1].Float != wantAvg {
			t.Fatalf("merged avg=%+v, want float %g", got[1], wantAvg)
		}

		// Reset clears both low and high words of the 128-bit sum.
		acc.Reset(0)
		acc.Add(0, []exec.Value{intVal(7), intVal(7)}, 4)
		got = acc.Result(0, got[:0])
		if got[0].Kind != vec.KindInt || got[0].Int != 7 {
			t.Fatalf("after reset sum=%+v, want int 7", got[0])
		}
		if got[1].Kind != vec.KindFloat || got[1].Float != 7 {
			t.Fatalf("after reset avg=%+v, want float 7", got[1])
		}
	})
}

func checkGroupedIntResult(t *testing.T, res *exec.Result, exactBig int64) {
	t.Helper()
	got := map[string][2]exec.Value{}
	for i := 0; i < res.Rows; i++ {
		got[string(res.Value(i, 0).Bytes)] = [2]exec.Value{res.Value(i, 1), res.Value(i, 2)}
	}
	check := func(key string, wantS, wantA exec.Value) {
		t.Helper()
		pair, ok := got[key]
		if !ok {
			t.Fatalf("missing group %q", key)
		}
		if pair[0].Kind != wantS.Kind || pair[0].Int != wantS.Int || pair[0].Float != wantS.Float {
			t.Fatalf("group %q sum=%+v, want %+v", key, pair[0], wantS)
		}
		if pair[1].Kind != wantA.Kind || pair[1].Int != wantA.Int || pair[1].Float != wantA.Float {
			t.Fatalf("group %q avg=%+v, want %+v", key, pair[1], wantA)
		}
	}
	check("cancel", exec.Value{Kind: vec.KindInt, Int: 40}, exec.Value{Kind: vec.KindFloat, Float: 8})
	check("exact", exec.Value{Kind: vec.KindInt, Int: exactBig}, exec.Value{Kind: vec.KindFloat, Float: float64(exactBig)})
	check("mix", exec.Value{Kind: vec.KindFloat, Float: 1e19}, exec.Value{Kind: vec.KindFloat, Float: 1e19 / 3.0})
	check("mix_cancel", exec.Value{Kind: vec.KindInt, Int: 0}, exec.Value{Kind: vec.KindFloat, Float: 0})
	check("neg", exec.Value{Kind: vec.KindFloat, Float: -1.5e19}, exec.Value{Kind: vec.KindFloat, Float: -5e18})
	check("pos", exec.Value{Kind: vec.KindFloat, Float: 1.5e19}, exec.Value{Kind: vec.KindFloat, Float: 5e18})
}
