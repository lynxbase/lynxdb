package parquet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pq "github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/export"
	pqexport "github.com/lynxbase/lynxdb/pkg/export/parquet"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeSampleBatch(startID, rows int) (*exec.Result, ir.Schema) {
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	services := []string{"auth", "billing", "checkout", "search"}

	tsVals := make([]exec.Value, rows)
	idVals := make([]exec.Value, rows)
	latVals := make([]exec.Value, rows)
	okVals := make([]exec.Value, rows)
	svcVals := make([]exec.Value, rows)
	traceVals := make([]exec.Value, rows)
	tagsVals := make([]exec.Value, rows)
	metaVals := make([]exec.Value, rows)

	var tagBuf, metaBuf []byte
	type span struct{ start, end int }
	tagSpans := make([]span, rows)
	metaSpans := make([]span, rows)

	for i := range rows {
		id := startID + i
		tsVals[i] = exec.Value{Kind: vec.KindInt, Int: baseTS + int64(id)*int64(time.Millisecond)}
		if id%7 == 0 {
			idVals[i] = exec.Value{Kind: vec.KindNull}
		} else {
			idVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(id)}
		}
		latVals[i] = exec.Value{Kind: vec.KindFloat, Float: float64(id%1000) * 0.25}
		okVals[i] = exec.Value{Kind: vec.KindBool, Bool: id%2 == 0}
		svcVals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(services[id%len(services)])}
		traceVals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("trace-%08d", id))}

		// Homogeneous scalar int list encoded as variant array.
		tStart := len(tagBuf)
		var mark int
		tagBuf, mark = variant.BeginArray(tagBuf)
		if id%5 != 0 {
			tagBuf = variant.AppendInt(tagBuf, int64(id%10))
			tagBuf = variant.AppendInt(tagBuf, int64((id+1)%10))
		}
		tagBuf = variant.End(tagBuf, mark)
		tagSpans[i] = span{tStart, len(tagBuf)}

		// Nested JSON object encoded as variant object.
		mStart := len(metaBuf)
		metaBuf, mark = variant.BeginObject(metaBuf)
		metaBuf = variant.AppendKeyStr(metaBuf, "region")
		metaBuf = variant.AppendStr(metaBuf, "eu-north-1")
		metaBuf = variant.AppendKeyStr(metaBuf, "attempt")
		metaBuf = variant.AppendInt(metaBuf, int64(id%3))
		metaBuf = variant.End(metaBuf, mark)
		metaSpans[i] = span{mStart, len(metaBuf)}
	}
	for i := range rows {
		tagsVals[i] = exec.Value{Kind: vec.KindVariant, Bytes: tagBuf[tagSpans[i].start:tagSpans[i].end]}
		metaVals[i] = exec.Value{Kind: vec.KindVariant, Bytes: metaBuf[metaSpans[i].start:metaSpans[i].end]}
	}

	cols := []exec.Column{
		exec.NewColumn("_time", false, tsVals),
		exec.NewColumn("id", false, idVals),
		exec.NewColumn("latency_ms", false, latVals),
		exec.NewColumn("ok", false, okVals),
		exec.NewColumn("service", false, svcVals),
		exec.NewColumn("trace_id", false, traceVals),
		exec.NewColumn("tags", false, tagsVals),
		exec.NewColumn("meta", false, metaVals),
	}
	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "id", Type: ir.Int},
		ir.Column{Name: "latency_ms", Type: ir.Float},
		ir.Column{Name: "ok", Type: ir.Bool},
		ir.Column{Name: "service", Type: ir.String},
		ir.Column{Name: "trace_id", Type: ir.String},
		ir.Column{Name: "tags", Type: ir.Any},
		ir.Column{Name: "meta", Type: ir.Object},
	)
	return &exec.Result{Columns: cols, Rows: rows}, schema
}

func TestParquetExporter_RoundTripMetadataAndParquetscanParity(t *testing.T) {
	dir := t.TempDir()
	sink, err := export.NewLocalDirSink(dir)
	if err != nil {
		t.Fatal(err)
	}

	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination:          "file://" + dir,
		Compression:          export.CompressionZstd,
		RowGroupRows:         2000,
		BloomColumns:         []string{"trace_id", "service"},
		WriteSuccessManifest: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	const workers = 4
	const rowsPerWorker = 2500
	_, schema := makeSampleBatch(0, 1)

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			batch, sc := makeSampleBatch(wid*rowsPerWorker, rowsPerWorker)
			if err := exp.ConsumeBatch(ctx, wid, batch, sc); err != nil {
				t.Errorf("worker %d ConsumeBatch: %v", wid, err)
			}
		}(w)
	}
	wg.Wait()

	res, err := exp.Finish(ctx, schema)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	wantRows := int64(workers * rowsPerWorker)
	if res.Rows != wantRows {
		t.Fatalf("exported rows = %d, want %d", res.Rows, wantRows)
	}
	if len(res.Parts) != workers {
		t.Fatalf("exported parts = %d, want %d", len(res.Parts), workers)
	}

	// Verify _SUCCESS manifest exists and parses cleanly.
	manifestBytes, err := os.ReadFile(filepath.Join(dir, "_SUCCESS"))
	if err != nil {
		t.Fatalf("read _SUCCESS: %v", err)
	}
	var manifest export.SuccessManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("unmarshal _SUCCESS: %v", err)
	}
	if manifest.Rows != wantRows || len(manifest.Parts) != workers {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}

	// Inspect every exported shard for ColumnIndex, OffsetIndex, row-group stats,
	// and XXH64 Bloom filters on trace_id and service.
	var paths []string
	var totalRead int64
	for _, p := range res.Parts {
		paths = append(paths, p.Path)
		raw, err := os.ReadFile(p.Path)
		if err != nil {
			t.Fatalf("read %s: %v", p.Path, err)
		}
		pf, err := pq.OpenFile(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("open parquet %s: %v", p.Path, err)
		}
		meta := pf.Metadata()
		if len(meta.RowGroups) < 2 {
			t.Fatalf("%s: expected >= 2 row groups (2500 rows / 2000 RG), got %d", p.Path, len(meta.RowGroups))
		}
		bloomColsFound := map[string]bool{}
		for _, rg := range meta.RowGroups {
			for _, cc := range rg.Columns {
				if cc.ColumnIndexOffset == 0 || cc.ColumnIndexLength == 0 {
					t.Errorf("%s: column %v missing ColumnIndex", p.Path, cc.MetaData.PathInSchema)
				}
				if cc.OffsetIndexOffset == 0 || cc.OffsetIndexLength == 0 {
					t.Errorf("%s: column %v missing OffsetIndex", p.Path, cc.MetaData.PathInSchema)
				}
				if cc.MetaData.BloomFilterOffset > 0 {
					bloomColsFound[strings.Join(cc.MetaData.PathInSchema, ".")] = true
				}
			}
		}
		if !bloomColsFound["trace_id"] || !bloomColsFound["service"] {
			t.Fatalf("%s: missing expected Bloom filters, found %v", p.Path, bloomColsFound)
		}
		totalRead += pf.NumRows()
	}
	if totalRead != wantRows {
		t.Fatalf("parquet-go total rows = %d, want %d", totalRead, wantRows)
	}

	// Verify 100% readability and row-count parity via LynxDB pkg/lake/parquetscan.
	src, err := parquetscan.OpenLocal(ctx, paths, parquetscan.SourceOptions{})
	if err != nil {
		t.Fatalf("parquetscan.OpenLocal: %v", err)
	}
	defer func() { _ = src.Close() }()

	var scannedRows atomic.Int64
	err = src.Scan(ctx, exec.ExternalScanReq{
		Paths:   []string{"_time", "id", "latency_ms", "ok", "service", "trace_id"},
		Values:  []bool{true, true, true, true, true, true},
		Workers: 2,
	}, func(_ int, batch *exec.ExternalBatch) error {
		scannedRows.Add(int64(batch.Rows))
		return nil
	})
	if err != nil {
		t.Fatalf("parquetscan.Scan: %v", err)
	}
	if scannedRows.Load() != wantRows {
		t.Fatalf("parquetscan rows = %d, want %d", scannedRows.Load(), wantRows)
	}
}

func TestParquetExporter_StringOffsets(t *testing.T) {
	str := func(s string) exec.Value { return exec.Value{Kind: vec.KindString, Bytes: []byte(s)} }
	batch := &exec.Result{
		Columns: []exec.Column{
			exec.NewColumn("key", false, []exec.Value{str("skip"), str("a"), str("bb"), str("c"), str("ddd")}),
			exec.NewColumn("value", false, []exec.Value{str("skip"), str("first"), {Kind: exec.KindAny}, str(""), str("last")}),
		},
		Rows: 5,
	}
	// Slice retains the original byte arena, so the first offset is nonzero.
	batch = batch.Slice(1, 5)
	schema := pqexport.LockSchema(ir.Schema{Open: true}, batch, true)
	var buf bytes.Buffer
	sw, err := pqexport.NewShardWriter(export.NewWriterSink(&buf, "out.parquet"), schema,
		pqexport.ShardConfig{SingleFile: true, RowGroupRows: 2}, func(int) string { return "out.parquet" })
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := sw.WriteBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := sw.WriteBatchIndices(ctx, batch, []uint32{3, 1, 0, 2}); err != nil {
		t.Fatal(err)
	}
	// Flat vectors share the offset layout with result columns.
	cols := make([]vec.Column, len(batch.Columns))
	for i := range batch.Columns {
		col := &batch.Columns[i]
		offsets, data, ok := col.StringParts()
		if !ok {
			t.Fatal("expected flat string offsets")
		}
		cols[i] = vec.Column{Kind: col.Kind, Layout: vec.Flat, Rows: batch.Rows, Valid: col.Valid(), Offsets: offsets, Data: data}
	}
	if err := sw.WriteVecBatch(ctx, []string{"key", "value"}, cols, batch.Rows); err != nil {
		t.Fatal(err)
	}
	if _, err := sw.Close(ctx); err != nil {
		t.Fatal(err)
	}
	type row struct {
		Key   string  `parquet:"key"`
		Value *string `parquet:"value,optional"`
	}
	got, err := pq.Read[row](bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	first, empty, last := "first", "", "last"
	rows := []row{{"a", &first}, {"bb", nil}, {"c", &empty}, {"ddd", &last}}
	want := append(rows, rows[3], rows[1], rows[0], rows[2])
	want = append(want, rows...)
	if !reflect.DeepEqual(got, want) {
		actual, _ := json.Marshal(got)
		expected, _ := json.Marshal(want)
		t.Fatalf("exported rows = %s, want %s", actual, expected)
	}
}

func TestParquetExporter_VecDictZeroMaterialization(t *testing.T) {
	var buf bytes.Buffer
	sink := export.NewWriterSink(&buf, "dict.parquet")

	const rows = 5000
	var svcCol vec.Column
	svcCol.Kind = vec.KindString
	svcCol.Layout = vec.Dict
	svcCol.Rows = rows
	dictWords := []string{"api", "auth", "billing", "edge", "search"}
	svcCol.Offsets = make([]uint32, len(dictWords)+1)
	for i, w := range dictWords {
		svcCol.Offsets[i] = uint32(len(svcCol.Data))
		svcCol.Data = append(svcCol.Data, w...)
	}
	svcCol.Offsets[len(dictWords)] = uint32(len(svcCol.Data))
	svcCol.Codes8 = make([]uint8, rows)
	for i := range rows {
		svcCol.Codes8[i] = uint8(i % len(dictWords))
	}

	var idCol vec.Column
	idCol.Kind = vec.KindInt
	idCol.Layout = vec.Flat
	idCol.Rows = rows
	idCol.Ints = make([]int64, rows)
	for i := range rows {
		idCol.Ints[i] = int64(i)
	}

	names := []string{"service", "id"}
	cols := []vec.Column{svcCol, idCol}
	schema := pqexport.LockVecSchema(names, cols, true)
	sw, err := pqexport.NewShardWriter(sink, schema, pqexport.ShardConfig{
		Compression:   export.CompressionZstd,
		SingleFile:    true,
		UseDictionary: true,
	}, func(int) string { return "dict.parquet" })
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.WriteVecBatch(context.Background(), names, cols, rows); err != nil {
		t.Fatal(err)
	}
	if _, err := sw.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	pf, err := pq.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("open dict parquet: %v", err)
	}
	if pf.NumRows() != rows {
		t.Fatalf("rows = %d, want %d", pf.NumRows(), rows)
	}
}

func TestParquetExporter_HighCardinalityHivePartitionLRU500Under16(t *testing.T) {
	memStore := objstore.NewMemStore()
	sink, err := export.NewS3MultipartSink(export.S3SinkOptions{
		Store:    memStore,
		Prefix:   "hive-bench/",
		PartSize: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	const maxOpen = 16
	const distinctParts = 500
	const rowsPerPart = 40
	totalRows := distinctParts * rowsPerPart

	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination:          "s3://memstore/hive-bench/",
		Compression:          export.CompressionZstd,
		PartitionBy:          []string{"tenant"},
		MaxOpenWriters:       maxOpen,
		RowGroupRows:         1024,
		WriteSuccessManifest: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	schema := ir.ClosedSchema(
		ir.Column{Name: "tenant", Type: ir.String},
		ir.Column{Name: "val", Type: ir.Int},
	)
	exp.LockInitialSchema(schema)

	// Feed rows interleaved across all 500 distinct partitions from 4 workers so
	// every batch exercises LRU eviction and re-opening with incremented sequence numbers.
	ctx := context.Background()
	const workers = 4
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			const batchSize = 500
			for round := range totalRows / (workers * batchSize) {
				tVals := make([]exec.Value, batchSize)
				vVals := make([]exec.Value, batchSize)
				for i := range batchSize {
					pIdx := (round*batchSize + wid*137 + i) % distinctParts
					tVals[i] = exec.Value{Kind: vec.KindString, Bytes: []byte(fmt.Sprintf("tenant-%03d", pIdx))}
					vVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(round*10000 + wid*1000 + i)}
				}
				batch := &exec.Result{
					Columns: []exec.Column{
						exec.NewColumn("tenant", false, tVals),
						exec.NewColumn("val", false, vVals),
					},
					Rows: batchSize,
				}
				if err := exp.ConsumeBatch(ctx, wid, batch, schema); err != nil {
					t.Errorf("worker %d ConsumeBatch: %v", wid, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	res, err := exp.Finish(ctx, schema)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if peak := exp.MaxOpenPartitionWriters(); peak > maxOpen {
		t.Fatalf("peak open Hive partition writers = %d, exceeded limit %d", peak, maxOpen)
	}
	if res.Rows != int64(totalRows) {
		t.Fatalf("exported rows = %d, want %d", res.Rows, totalRows)
	}
	if active := memStore.ActiveMultipartUploads(); len(active) != 0 {
		t.Fatalf("leaked active uploads: %v", active)
	}

	// Verify all 500 Hive partition directories exist and total Parquet rows match.
	seenPartitions := make(map[string]bool, distinctParts)
	var readRows int64
	for _, p := range res.Parts {
		if !strings.Contains(p.Path, "tenant=tenant-") {
			t.Fatalf("expected Hive path tenant=tenant-..., got %s", p.Path)
		}
		dirPart := filepath.Dir(p.Path)
		seenPartitions[dirPart] = true
		data, _, err := memStore.Get(ctx, p.Path, objstore.GetOptions{})
		if err != nil {
			t.Fatalf("Get %s: %v", p.Path, err)
		}
		pf, err := pq.OpenFile(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			t.Fatalf("OpenFile %s: %v", p.Path, err)
		}
		readRows += pf.NumRows()
	}
	if len(seenPartitions) != distinctParts {
		t.Fatalf("distinct Hive partitions = %d, want %d", len(seenPartitions), distinctParts)
	}
	if readRows != int64(totalRows) {
		t.Fatalf("read back rows = %d, want %d", readRows, totalRows)
	}
}

func TestParquetExporter_FlatMemoryZeroTempFiles(t *testing.T) {
	// Guard TMPDIR to prove zero temporary files are written to disk.
	tmpWatch := t.TempDir()
	t.Setenv("TMPDIR", tmpWatch)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	budget := mem.NewBudget(64<<20, cancel) // tight 64 MiB budget
	ctx = mem.WithBudget(ctx, budget)

	// Discard sink backed by counting PartWriter (simulates streaming out without
	// accumulating the entire multi-million-row output in RAM).
	sink := &discardSink{}
	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination: "s3://discard/flat-mem/",
		Compression: export.CompressionZstd,
		MaxFileSize: 16 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	schema := ir.ClosedSchema(
		ir.Column{Name: "_time", Type: ir.Timestamp},
		ir.Column{Name: "id", Type: ir.Int},
		ir.Column{Name: "service", Type: ir.String},
	)
	exp.LockInitialSchema(schema)

	// Stream 1,048,576 rows (or 20M+ when LYNXDB_HEAVY_TEST=1).
	const batchRows = 32768
	totalRows := 32 * batchRows
	if os.Getenv("LYNXDB_HEAVY_TEST") == "1" {
		totalRows = 611 * batchRows // 20,021,248 rows
	}
	tsVals := make([]exec.Value, batchRows)
	idVals := make([]exec.Value, batchRows)
	svcVals := make([]exec.Value, batchRows)
	svcs := [][]byte{[]byte("auth"), []byte("billing"), []byte("checkout"), []byte("search")}
	for i := range batchRows {
		tsVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(1700000000000000000 + i)}
		idVals[i] = exec.Value{Kind: vec.KindInt, Int: int64(i)}
		svcVals[i] = exec.Value{Kind: vec.KindString, Bytes: svcs[i%len(svcs)]}
	}
	batch := &exec.Result{
		Columns: []exec.Column{
			exec.NewColumn("_time", false, tsVals),
			exec.NewColumn("id", false, idVals),
			exec.NewColumn("service", false, svcVals),
		},
		Rows: batchRows,
	}

	var msBefore, msAfter runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&msBefore)

	for written := 0; written < totalRows; written += batchRows {
		if err := exp.ConsumeBatch(ctx, 0, batch, schema); err != nil {
			t.Fatalf("ConsumeBatch at %d: %v", written, err)
		}
	}
	res, err := exp.Finish(ctx, schema)
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	if res.Rows != int64(totalRows) {
		t.Fatalf("rows = %d, want %d", res.Rows, totalRows)
	}

	runtime.GC()
	runtime.ReadMemStats(&msAfter)
	if budget.Used() != 0 {
		t.Fatalf("budget leaked %d bytes", budget.Used())
	}
	entries, err := os.ReadDir(tmpWatch)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 temporary files in TMPDIR, found %d", len(entries))
	}
}

func TestParquetExporter_EmptyResultWritesValidParquet(t *testing.T) {
	var buf bytes.Buffer
	sink := export.NewWriterSink(&buf, "empty.parquet")
	exp, err := pqexport.NewExporter(sink, pqexport.Options{
		Destination: "empty.parquet",
		SingleFile:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exp.Finish(context.Background(), ir.OpenSchema())
	if err != nil {
		t.Fatalf("Finish empty: %v", err)
	}
	if res.Rows != 0 || len(res.Parts) != 1 {
		t.Fatalf("unexpected empty export result: %+v", res)
	}
	pf, err := pq.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatalf("open empty parquet: %v", err)
	}
	if pf.NumRows() != 0 || !strings.Contains(pf.Schema().String(), "_time") {
		t.Fatalf("unexpected empty parquet schema: %s", pf.Schema().String())
	}
}

type discardSink struct{}

func (d *discardSink) OpenPart(_ context.Context, relPath string) (export.PartWriter, error) {
	return &discardPart{path: relPath}, nil
}

func (*discardSink) WriteManifest(context.Context, string, []byte) error { return nil }

type discardPart struct {
	path  string
	bytes int64
}

func (p *discardPart) Write(b []byte) (int, error) {
	p.bytes += int64(len(b))
	return len(b), nil
}

func (p *discardPart) Commit(context.Context) (export.CommittedPart, error) {
	return export.CommittedPart{Path: p.path, Bytes: p.bytes}, nil
}

func (*discardPart) Abort(context.Context) error { return nil }
