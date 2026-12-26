package parquet_test

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/encode"
	"github.com/lynxbase/lynxdb/pkg/export"
	pqexport "github.com/lynxbase/lynxdb/pkg/export/parquet"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeBenchBatch(rows int) (*exec.Result, ir.Schema) {
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	services := [][]byte{[]byte("auth"), []byte("billing"), []byte("checkout"), []byte("search"), []byte("edge"), []byte("ingest"), []byte("query"), []byte("catalog")}
	hosts := [][]byte{[]byte("host-01"), []byte("host-02"), []byte("host-03"), []byte("host-04")}

	tsVals := make([]exec.Value, rows)
	statusVals := make([]exec.Value, rows)
	latVals := make([]exec.Value, rows)
	okVals := make([]exec.Value, rows)
	svcVals := make([]exec.Value, rows)
	hostVals := make([]exec.Value, rows)
	traceVals := make([]exec.Value, rows)

	traceBuf := make([]byte, 0, rows*24)
	type span struct{ s, e int }
	spans := make([]span, rows)
	for i := range rows {
		tsVals[i] = exec.Value{Kind: vec.KindInt, Int: baseTS + int64(i)*1000}
		statusVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(200 + (i%5)*100)}
		latVals[i] = exec.Value{Kind: vec.KindFloat, Float: float64(i%500) * 0.5}
		okVals[i] = exec.Value{Kind: vec.KindBool, Bool: i%10 != 0}
		svcVals[i] = exec.Value{Kind: vec.KindString, Bytes: services[i%len(services)]}
		hostVals[i] = exec.Value{Kind: vec.KindString, Bytes: hosts[i%len(hosts)]}
		s := len(traceBuf)
		traceBuf = fmt.Appendf(traceBuf, "trace-%010d", i)
		spans[i] = span{s, len(traceBuf)}
	}
	for i := range rows {
		traceVals[i] = exec.Value{Kind: vec.KindString, Bytes: traceBuf[spans[i].s:spans[i].e]}
	}

	cols := []exec.Column{
		exec.NewColumn("_time", false, tsVals),
		exec.NewColumn("status", false, statusVals),
		exec.NewColumn("latency_ms", false, latVals),
		exec.NewColumn("ok", false, okVals),
		exec.NewColumn("service", false, svcVals),
		exec.NewColumn("host", false, hostVals),
		exec.NewColumn("trace_id", false, traceVals),
	}
	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "status", Type: ir.Int},
		ir.Column{Name: "latency_ms", Type: ir.Float},
		ir.Column{Name: "ok", Type: ir.Bool},
		ir.Column{Name: "service", Type: ir.String},
		ir.Column{Name: "host", Type: ir.String},
		ir.Column{Name: "trace_id", Type: ir.String},
	)
	return &exec.Result{Columns: cols, Rows: rows}, schema
}

// BenchmarkParquetExport_LegacyRowMap measures the previous path: boxing
// columnar results into []map[string]interface{} and writing row-by-row via
// parquet.Writer.WriteRows.
func BenchmarkParquetExport_LegacyRowMap(b *testing.B) {
	const rows = 65536
	batch, _ := makeBenchBatch(rows)

	schema := pq.NewSchema("results", pq.Group{
		"_time":      pq.Optional(pq.Timestamp(pq.Nanosecond)),
		"host":       pq.Optional(pq.String()),
		"latency_ms": pq.Optional(pq.Leaf(pq.DoubleType)),
		"ok":         pq.Optional(pq.Leaf(pq.BooleanType)),
		"service":    pq.Optional(pq.String()),
		"status":     pq.Optional(pq.Leaf(pq.Int64Type)),
		"trace_id":   pq.Optional(pq.String()),
	})

	b.ReportAllocs()
	var totalOutBytes int64
	for b.Loop() {
		// Box into []map[string]interface{} as emitLocalResult previously did.
		rowMaps := make([]map[string]any, rows)
		for r := range rows {
			m := make(map[string]any, 7)
			m["_time"] = time.Unix(0, batch.Value(r, 0).Int).UTC()
			m["status"] = batch.Value(r, 1).Int
			m["latency_ms"] = batch.Value(r, 2).Float
			m["ok"] = batch.Value(r, 3).Bool
			m["service"] = string(batch.Value(r, 4).Bytes)
			m["host"] = string(batch.Value(r, 5).Bytes)
			m["trace_id"] = string(batch.Value(r, 6).Bytes)
			rowMaps[r] = m
		}
		var out bytes.Buffer
		pw := pq.NewGenericWriter[any](&out, schema, pq.Compression(&pq.Zstd), pq.MaxRowsPerRowGroup(128<<10))
		rowBuf := make([]pq.Row, 1024)
		for start := 0; start < rows; start += 1024 {
			n := min(1024, rows-start)
			for i, m := range rowMaps[start : start+n] {
				vals := rowBuf[i][:0]
				vals = append(vals, pq.Int64Value(m["_time"].(time.Time).UnixNano()).Level(0, 1, 0))
				vals = append(vals, pq.ByteArrayValue([]byte(m["host"].(string))).Level(0, 1, 1))
				vals = append(vals, pq.DoubleValue(m["latency_ms"].(float64)).Level(0, 1, 2))
				vals = append(vals, pq.BooleanValue(m["ok"].(bool)).Level(0, 1, 3))
				vals = append(vals, pq.ByteArrayValue([]byte(m["service"].(string))).Level(0, 1, 4))
				vals = append(vals, pq.Int64Value(m["status"].(int64)).Level(0, 1, 5))
				vals = append(vals, pq.ByteArrayValue([]byte(m["trace_id"].(string))).Level(0, 1, 6))
				rowBuf[i] = vals
			}
			if _, err := pw.WriteRows(rowBuf[:n]); err != nil {
				b.Fatal(err)
			}
		}
		if err := pw.Close(); err != nil {
			b.Fatal(err)
		}
		totalOutBytes += int64(out.Len())
	}
	b.ReportMetric(float64(totalOutBytes)/b.Elapsed().Seconds()/(1<<20), "MB_out/s")
	b.ReportMetric(float64(totalOutBytes)/float64(b.N), "out_bytes/op")
}

// BenchmarkParquetExport_Native uses the same batch and fresh output buffer
// as LegacyRowMap, including schema selection and file finalization.
func BenchmarkParquetExport_Native(b *testing.B) {
	batch, schema := makeBenchBatch(65536)
	registry := encode.NewRegistry()
	b.ReportAllocs()
	var written int64
	for b.Loop() {
		var out bytes.Buffer
		e := registry["parquet"].New(encode.StreamEncoderConfig{Writer: &out})
		if err := e.WriteBatch(b.Context(), batch, schema); err != nil {
			b.Fatal(err)
		}
		if err := e.WriteFinalLine(nil, nil); err != nil {
			b.Fatal(err)
		}
		e.Release()
		written += int64(out.Len())
	}
	b.ReportMetric(float64(written)/b.Elapsed().Seconds()/(1<<20), "MB_out/s")
	b.ReportMetric(float64(written)/float64(b.N), "out_bytes/op")
}

// BenchmarkParquetExport_ColumnarSingle measures the new zero-boxed columnar
// ShardWriter on a single core over the exact same 65,536-row batch.
func BenchmarkParquetExport_ColumnarSingle(b *testing.B) {
	const rows = 65536
	batch, schema := makeBenchBatch(rows)
	ctx := context.Background()

	b.ReportAllocs()
	var totalOutBytes int64
	for b.Loop() {
		sink := &discardSink{}
		exp, err := pqexport.NewExporter(sink, pqexport.Options{
			Destination: "discard://single/",
			Compression: export.CompressionZstd,
			SingleFile:  true,
		})
		if err != nil {
			b.Fatal(err)
		}
		exp.LockInitialSchema(schema)
		if err := exp.ConsumeBatch(ctx, 0, batch, schema); err != nil {
			b.Fatal(err)
		}
		res, err := exp.Finish(ctx, schema)
		if err != nil {
			b.Fatal(err)
		}
		totalOutBytes += res.Bytes
	}
	b.ReportMetric(float64(totalOutBytes)/b.Elapsed().Seconds()/(1<<20), "MB_out/s")
	b.ReportMetric(float64(totalOutBytes)/float64(b.N), "out_bytes/op")
}

// BenchmarkParquetExport_ColumnarParallel measures parallel multi-shard Zstd
// Parquet export across GOMAXPROCS cores (16 batches = 1,048,576 rows per op).
func BenchmarkParquetExport_ColumnarParallel(b *testing.B) {
	const batchRows = 65536
	const batchesPerOp = 16
	batch, schema := makeBenchBatch(batchRows)
	ctx := context.Background()
	workers := runtime.GOMAXPROCS(0)
	if workers > batchesPerOp {
		workers = batchesPerOp
	}

	b.ReportAllocs()
	var totalOutBytes int64
	for b.Loop() {
		sink := &discardSink{}
		exp, err := pqexport.NewExporter(sink, pqexport.Options{
			Destination: "discard://parallel/",
			Compression: export.CompressionZstd,
		})
		if err != nil {
			b.Fatal(err)
		}
		exp.LockInitialSchema(schema)

		var wg sync.WaitGroup
		wg.Add(workers)
		for w := range workers {
			go func(wid int) {
				defer wg.Done()
				for i := wid; i < batchesPerOp; i += workers {
					if err := exp.ConsumeBatch(ctx, wid, batch, schema); err != nil {
						b.Error(err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		res, err := exp.Finish(ctx, schema)
		if err != nil {
			b.Fatal(err)
		}
		totalOutBytes += res.Bytes
	}
	b.ReportMetric(float64(totalOutBytes)/b.Elapsed().Seconds()/(1<<20), "MB_out/s")
	b.ReportMetric(float64(batchRows*batchesPerOp*b.N)/b.Elapsed().Seconds()/1e6, "Mrows/s")
}

// BenchmarkParquetExport_HivePartitioned measures Hash Router + LRU PartitionPool.
func BenchmarkParquetExport_HivePartitioned(b *testing.B) {
	const rows = 65536
	batch, schema := makeBenchBatch(rows)
	ctx := context.Background()

	b.ReportAllocs()
	var totalOutBytes int64
	for b.Loop() {
		sink := &discardSink{}
		exp, err := pqexport.NewExporter(sink, pqexport.Options{
			Destination:    "discard://hive/",
			Compression:    export.CompressionZstd,
			PartitionBy:    []string{"service"},
			MaxOpenWriters: 32,
		})
		if err != nil {
			b.Fatal(err)
		}
		exp.LockInitialSchema(schema)
		if err := exp.ConsumeBatch(ctx, 0, batch, schema); err != nil {
			b.Fatal(err)
		}
		res, err := exp.Finish(ctx, schema)
		if err != nil {
			b.Fatal(err)
		}
		totalOutBytes += res.Bytes
	}
	b.ReportMetric(float64(totalOutBytes)/b.Elapsed().Seconds()/(1<<20), "MB_out/s")
}

// BenchmarkParquetExport_FlatStrings isolates flat string conversion from
// dictionary lookup and compression. Every iteration writes a complete file.
func BenchmarkParquetExport_FlatStrings(b *testing.B) {
	const rows = 65536
	names := []string{"service"}
	cols := []vec.Column{{Kind: vec.KindString, Layout: vec.Flat}}
	services := [...]string{"gateway", "api", "billing", "search"}
	for i := range rows {
		cols[0].AppendString(services[i%len(services)])
	}
	schema := pqexport.LockVecSchema(names, cols, false)
	cfg := pqexport.ShardConfig{SingleFile: true, Compression: export.CompressionUncompressed}
	ctx := b.Context()
	var size int64
	b.ReportAllocs()
	for b.Loop() {
		sw, err := pqexport.NewShardWriter(&discardSink{}, schema, cfg, func(int) string { return "out.parquet" })
		if err != nil {
			b.Fatal(err)
		}
		if err := sw.WriteVecBatch(ctx, names, cols, rows); err != nil {
			b.Fatal(err)
		}
		parts, err := sw.Close(ctx)
		if err != nil {
			b.Fatal(err)
		}
		size = parts[0].Bytes
	}
	b.ReportMetric(float64(size), "out_bytes/op")
}
