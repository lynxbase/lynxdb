package exec_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irfunc"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

func benchChartDocs(rows, buckets, services int) [][]byte {
	docs := make([][]byte, rows)
	base := int64(1_700_000_000_000_000)
	sevs := []string{"INFO", "WARN", "ERROR", "DEBUG", "FATAL"}
	for i := 0; i < rows; i++ {
		ts := base + int64(i%buckets)*60_000_000 + int64(i%1000)
		svc := fmt.Sprintf("svc-%03d", (i/buckets)%services)
		sev := sevs[i%len(sevs)]
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"SeverityText":%q,"SeverityNumber":%d}`,
			ts, svc, sev, (i%24)+1))
	}

	return docs
}

func benchCastString(b *testing.B) func() exec.Func {
	b.Helper()
	fn, err := irfunc.Cast(&ir.Cast{X: &ir.FieldRef{Name: "s", T: ir.Any}, To: ir.String})
	if err != nil {
		b.Fatal(err)
	}

	return fn
}

func BenchmarkChartAggregation(b *testing.B) {
	docs := benchChartDocs(48_000, 60, 20)
	arrival := buildTable(b, docs, "ts", layout{name: "arrival", blockRows: 1024, parts: 2})
	sorted := buildTable(b, docs, "ts", layout{name: "sorted", blockRows: 1024, parts: 2, sortKey: []string{"ServiceName"}})
	format := benchCastString(b)

	cases := []struct {
		name string
		snap func() *exec.Aggregate
		sort []exec.Order
		tbl  bool // true = sorted
	}{
		{
			name: "timechart_count_arrival",
			sort: []exec.Order{{Column: "_time", NullsFirst: true}, {Column: "ServiceName", NullsFirst: true}},
			snap: func() *exec.Aggregate {
				return &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(60_000_000_000))},
						{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
					},
					Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1, ValueAgg: 0, Limit: 10, UseOther: true, UseNull: true,
						NullStr: "NULL", OtherStr: "OTHER", Format: format,
					},
				}
			},
		},
		{
			name: "timechart_count_sorted_usenull_false",
			tbl:  true,
			sort: []exec.Order{{Column: "_time", NullsFirst: true}, {Column: "ServiceName", NullsFirst: true}},
			snap: func() *exec.Aggregate {
				return &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(60_000_000_000))},
						{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
					},
					Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1, ValueAgg: 0, Limit: 10, UseOther: false, UseNull: false,
						NullStr: "NULL", OtherStr: "OTHER", Format: format,
					},
				}
			},
		},
		{
			name: "timechart_avg",
			sort: []exec.Order{{Column: "_time", NullsFirst: true}, {Column: "ServiceName", NullsFirst: true}},
			snap: func() *exec.Aggregate {
				return &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(60_000_000_000))},
						{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
					},
					Aggs: []exec.Agg{{Name: "a", Func: exec.Avg, Arg: exec.Col("SeverityNumber", exec.KindAny)}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1, ValueAgg: 0, Limit: 10, UseOther: true, UseNull: true,
						NullStr: "NULL", OtherStr: "OTHER", Format: format,
					},
				}
			},
		},
		{
			name: "timechart_p95",
			sort: []exec.Order{{Column: "_time", NullsFirst: true}, {Column: "ServiceName", NullsFirst: true}},
			snap: func() *exec.Aggregate {
				return &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(60_000_000_000))},
						{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
					},
					Aggs: []exec.Agg{{Name: "p", Func: exec.Percentile, Arg: exec.Col("SeverityNumber", exec.KindAny), P: 95}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1, ValueAgg: 0, Limit: 10, UseOther: true, UseNull: true,
						NullStr: "NULL", OtherStr: "OTHER", Format: format,
					},
				}
			},
		},
		{
			name: "chart_over_by_count",
			sort: []exec.Order{{Column: "ServiceName", NullsFirst: true}, {Column: "SeverityText", NullsFirst: true}},
			snap: func() *exec.Aggregate {
				return &exec.Aggregate{
					Input: &exec.Scan{},
					Keys: []exec.Named{
						{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
						{Name: "SeverityText", Expr: exec.Col("SeverityText", exec.KindAny)},
					},
					Aggs: []exec.Agg{{Name: "n", Func: exec.Count}},
					Chart: &exec.ChartSeries{
						SeriesKey: 1, ValueAgg: 0, Limit: 10, UseOther: true, UseNull: true,
						NullStr: "NULL", OtherStr: "OTHER", Format: format,
					},
				}
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			tbl := arrival
			if tc.tbl {
				tbl = sorted
			}
			snap := tbl.Snapshot()
			defer snap.Release()
			plan := &exec.Sort{Input: tc.snap(), By: tc.sort}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows == 0 {
					b.Fatal("empty result")
				}
			}
		})
	}
}

func BenchmarkChartSeriesFolding(b *testing.B) {
	// 200 distinct series across 60 buckets folded into top 10 + OTHER.
	docs := benchChartDocs(48_000, 60, 200)
	tbl := buildTable(b, docs, "ts", layout{name: "fold", blockRows: 4096, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()
	format := benchCastString(b)

	plan := &exec.Sort{
		By: []exec.Order{{Column: "_time", NullsFirst: true}, {Column: "ServiceName", NullsFirst: true}},
		Input: &exec.Aggregate{
			Input: &exec.Scan{},
			Keys: []exec.Named{
				{Name: "_time", Expr: exec.Bin(exec.Time(), exec.Int(60_000_000_000))},
				{Name: "ServiceName", Expr: exec.Col("ServiceName", exec.KindAny)},
			},
			Aggs: []exec.Agg{
				{Name: "n", Func: exec.Count},
				{Name: "avg_sev", Func: exec.Avg, Arg: exec.Col("SeverityNumber", exec.KindAny)},
			},
			Chart: &exec.ChartSeries{
				SeriesKey: 1, ValueAgg: 0, Limit: 10, UseOther: true, UseNull: true,
				NullStr: "NULL", OtherStr: "OTHER", Format: format,
			},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 4})
		if err != nil {
			b.Fatal(err)
		}
		if res.Rows != 60*11 {
			b.Fatalf("rows=%d, want %d", res.Rows, 60*11)
		}
	}
}
