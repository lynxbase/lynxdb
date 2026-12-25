package encode_test

import (
	"context"
	"io"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBenchStreamResult(rows int) (*exec.Result, ir.Schema) {
	tsVals := make([]exec.Value, rows)
	hostVals := make([]exec.Value, rows)
	statusVals := make([]exec.Value, rows)
	msgVals := make([]exec.Value, rows)
	base := int64(1_700_000_000_000_000_000)
	hosts := [][]byte{[]byte("web-01"), []byte("web-02"), []byte("web-03"), []byte("web-04")}
	msg := []byte("GET /api/v1/query/stream HTTP/1.1 200 ok latency_ms=12.4 region=eu-north-1")
	for i := 0; i < rows; i++ {
		tsVals[i] = exec.Value{Kind: vec.KindInt, Int: base + int64(i)*1_000_000}
		hostVals[i] = exec.Value{Kind: vec.KindString, Bytes: hosts[i&3]}
		statusVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(200 + (i % 5))}
		msgVals[i] = exec.Value{Kind: vec.KindString, Bytes: msg}
	}
	res := &exec.Result{
		Columns: []exec.Column{
			exec.NewColumn("_time", false, tsVals),
			exec.NewColumn("host", false, hostVals),
			exec.NewColumn("status", false, statusVals),
			exec.NewColumn("msg", false, msgVals),
		},
		Rows: rows,
	}
	schema := ir.Schema{
		Columns: []ir.Column{
			{Name: "_time", Type: ir.Type{Kind: ir.KindTimestamp}},
			{Name: "host", Type: ir.Type{Kind: ir.KindString}},
			{Name: "status", Type: ir.Type{Kind: ir.KindInt}},
			{Name: "msg", Type: ir.Type{Kind: ir.KindString}},
		},
	}
	return res, schema
}

func BenchmarkStreamEncoderNDJSON(b *testing.B) {
	res, schema := buildBenchStreamResult(16384)
	fixed := schema.Names()
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		enc := encode.NewStreamEncoder(encode.StreamEncoderConfig{
			Writer:        io.Discard,
			FixedColumns:  fixed,
			FlushBytes:    encode.DefaultStreamFlushBytes,
			FlushInterval: encode.DefaultStreamFlushInterval,
		})
		if err := enc.WriteBatch(ctx, res, schema); err != nil {
			b.Fatal(err)
		}
		if err := enc.Flush(); err != nil {
			b.Fatal(err)
		}
		enc.Release()
	}
}
