package pipeline

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/event"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

func BenchmarkChartSeriesIterator(b *testing.B) {
	const numRows = 20_000
	const numBuckets = 30
	const numSeries = 25

	base := time.Unix(1_700_000_000, 0).UTC()
	rows := make([]map[string]event.Value, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = map[string]event.Value{
			"_time":          event.TimestampValue(base.Add(time.Duration(i%numBuckets) * time.Minute)),
			"ServiceName":    event.StringValue(fmt.Sprintf("svc-%02d", (i/numBuckets)%numSeries)),
			"SeverityNumber": event.IntValue(int64((i % 24) + 1)),
			"uid":            event.StringValue(fmt.Sprintf("u-%03d", i%200)),
		}
	}

	now := base.Add(time.Hour)
	seriesRef := &ir.FieldRef{Name: "ServiceName", T: ir.Any}
	seriesExpr, err := NewExpr(seriesRef, now)
	if err != nil {
		b.Fatal(err)
	}
	labelExpr, err := NewExpr(&ir.Cast{X: seriesRef, To: ir.String}, now)
	if err != nil {
		b.Fatal(err)
	}
	sevExpr, err := NewExpr(&ir.FieldRef{Name: "SeverityNumber", T: ir.Any}, now)
	if err != nil {
		b.Fatal(err)
	}
	uidExpr, err := NewExpr(&ir.FieldRef{Name: "uid", T: ir.Any}, now)
	if err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name string
		aggs []AggFunc
	}{
		{
			name: "count_fold",
			aggs: []AggFunc{{Alias: "n", Agg: exec.RowAgg{Func: exec.Count, Rows: true}, Kind: ir.KindInt}},
		},
		{
			name: "avg_fold",
			aggs: []AggFunc{{Alias: "a", Agg: exec.RowAgg{Func: exec.Avg}, Arg: sevExpr, Kind: ir.KindFloat}},
		},
		{
			name: "dc_fold",
			aggs: []AggFunc{{Alias: "d", Agg: exec.RowAgg{Func: exec.CountDistinct}, Arg: uidExpr, Kind: ir.KindInt}},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			spec := ChartSeriesSpec{
				RowKeys:    []string{"_time"},
				RowKinds:   []ir.Kind{ir.KindTimestamp},
				SeriesKey:  "ServiceName",
				SeriesExpr: seriesExpr,
				LabelExpr:  labelExpr,
				Aggs:       tc.aggs,
				ValueAgg:   0,
				Limit:      10,
				UseOther:   true,
				UseNull:    true,
				NullStr:    "NULL",
				OtherStr:   "OTHER",
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				src := NewRowScanIterator(rows, DefaultBatchSize)
				it, err := NewChartSeriesIterator(src, spec)
				if err != nil {
					b.Fatal(err)
				}
				got, err := CollectAll(context.Background(), it)
				if err != nil {
					b.Fatal(err)
				}
				if len(got) != numBuckets*11 {
					b.Fatalf("rows=%d, want %d", len(got), numBuckets*11)
				}
			}
		})
	}
}
