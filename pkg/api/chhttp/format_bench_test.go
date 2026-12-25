package chhttp

import (
	"context"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type countingDiscard struct {
	n int64
}

func (c *countingDiscard) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

func makeBenchResult(rows int) *columnar.Result {
	baseTS := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixNano()
	tsVals := make([]exec.Value, rows)
	hostVals := make([]exec.Value, rows)
	statusVals := make([]exec.Value, rows)
	latVals := make([]exec.Value, rows)
	pathVals := make([]exec.Value, rows)
	for i := range rows {
		tsVals[i] = exec.Value{Kind: vec.KindInt, Int: baseTS + int64(i)*int64(time.Millisecond)}
		hostVals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("prod-web-%02d.eu-north-1.internal", i%32))}
		statusVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(200 + (i%5)*100)}
		latVals[i] = exec.Value{Kind: vec.KindFloat, Float: 1.25 + float64(i%500)*0.125}
		pathVals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("/api/v1/items/%d/details?region=eu", i%1000))}
	}
	table := &exec.Result{
		Columns: []exec.Column{
			exec.NewColumn("_time", false, tsVals),
			exec.NewColumn("host", false, hostVals),
			exec.NewColumn("status", false, statusVals),
			exec.NewColumn("latency_ms", false, latVals),
			exec.NewColumn("path", false, pathVals),
		},
		Rows:  rows,
		Stats: exec.Stats{RowsMatched: int64(rows), HeldBytes: int64(rows) * 128},
	}
	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "host", Type: ir.String},
		ir.Column{Name: "status", Type: ir.Int},
		ir.Column{Name: "latency_ms", Type: ir.Float},
		ir.Column{Name: "path", Type: ir.String},
	)
	return columnar.NewTableResult(table, schema, []string{"_time", "host", "status", "latency_ms", "path"})
}

func benchmarkFormat(b *testing.B, rows int, format Format) {
	res := makeBenchResult(rows)
	summary := Summary{ReadRows: int64(rows), ReadBytes: int64(rows) * 128, ResultRows: int64(rows), ElapsedNS: 1_000_000}
	ctx := context.Background()

	var probe countingDiscard
	if err := WriteResult(ctx, &probe, res, format, summary); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(probe.n)
	b.ReportAllocs()
	for b.Loop() {
		if err := WriteResult(ctx, io.Discard, res, format, summary); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWriteResult_TabSeparated_100k(b *testing.B) {
	benchmarkFormat(b, 100_000, FormatTabSeparated)
}

func BenchmarkWriteResult_JSONEachRow_100k(b *testing.B) {
	benchmarkFormat(b, 100_000, FormatJSONEachRow)
}

func BenchmarkWriteResult_JSONCompact_100k(b *testing.B) {
	benchmarkFormat(b, 100_000, FormatJSONCompact)
}

func BenchmarkWriteResult_JSON_100k(b *testing.B) {
	benchmarkFormat(b, 100_000, FormatJSON)
}

func BenchmarkWriteResult_CSV_100k(b *testing.B) {
	benchmarkFormat(b, 100_000, FormatCSV)
}
