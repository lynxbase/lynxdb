package parquetscan_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/goaring/goaring64"
	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/database"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetscan"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

type benchOTelRow struct {
	TraceID    string `parquet:"trace_id"`
	Service    string `parquet:"service,dict"`
	Status     int32  `parquet:"status"`
	DurationNS int64  `parquet:"duration_ns"`
	Body       string `parquet:"body"`
	TS         int64  `parquet:"ts,timestamp(nanosecond)"`
}

func buildBenchParquet(b *testing.B, numRGs, rowsPerRG int) ([]byte, string) {
	b.Helper()
	services := make([]string, 64)
	for i := range services {
		// Deliberately unsorted insertion order.
		services[i] = fmt.Sprintf("service-%02d", (i*23+7)%64)
	}
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	targetTrace := "4bf92f3577b34da6a3ce929d0e0e4736"

	var buf bytes.Buffer
	w := parquet.NewGenericWriter[benchOTelRow](&buf,
		parquet.PageBufferSize(64<<10),
		parquet.BloomFilters(parquet.SplitBlockFilter(12, "trace_id")),
	)
	for g := range numRGs {
		rows := make([]benchOTelRow, rowsPerRG)
		rows[0] = benchOTelRow{
			TraceID:    "00000000000000000000000000000000",
			Service:    services[0],
			Status:     200,
			DurationNS: 1000,
			Body:       strings.Repeat("B", 128),
			TS:         baseTS,
		}
		rows[rowsPerRG-1] = benchOTelRow{
			TraceID:    "ffffffffffffffffffffffffffffffff",
			Service:    services[1],
			Status:     500,
			DurationNS: 9000,
			Body:       strings.Repeat("B", 128),
			TS:         baseTS + int64(rowsPerRG),
		}
		for i := 1; i < rowsPerRG-1; i++ {
			idx := g*rowsPerRG + i
			tid := fmt.Sprintf("22222222%08x00000000%08x", g, i)
			if g == numRGs/2 && i == rowsPerRG/2 {
				tid = targetTrace
			}
			status := int32(200)
			if idx%10 == 0 {
				status = 500
			}
			rows[i] = benchOTelRow{
				TraceID:    tid,
				Service:    services[idx%len(services)],
				Status:     status,
				DurationNS: int64(1000 + (idx*37)%50000),
				Body:       strings.Repeat("log-payload-", 12),
				TS:         baseTS + int64(idx)*1000,
			}
		}
		if _, err := w.Write(rows); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}

	return buf.Bytes(), targetTrace
}

// BenchmarkParquetScanFilteredDictGroupBy measures filtered GROUP BY over an
// unsorted Parquet RLE_DICTIONARY column with zero-copy dict bridging and
// per-row-group dense code aggregation.
func BenchmarkParquetScanFilteredDictGroupBy(b *testing.B) {
	ctx := context.Background()
	raw, _ := buildBenchParquet(b, 8, 25_000) // 200K rows across 8 row groups
	pqPath := filepath.Join(b.TempDir(), "otel.parquet")
	if err := os.WriteFile(pqPath, raw, 0o600); err != nil {
		b.Fatal(err)
	}
	mc := parquetscan.NewMetadataCache(32 << 20)
	c, err := query.CompileWith(`where status = 500 | stats count() as cnt, sum(duration_ns) as sum_d by service | sort - cnt`, query.Options{DefaultSource: "main"})
	if err != nil {
		b.Fatal(err)
	}
	tables := singleExtTables{
		open: func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error) {
			return parquetscan.OpenLocal(ctx, []string{pqPath}, parquetscan.SourceOptions{
				MetaCache: mc,
				Filter:    scanToRowFilter(ctx, scan, now),
			})
		},
	}

	// Warm metadata cache once.
	if _, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: "main", Workers: 4}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for b.Loop() {
		res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: "main", Workers: 4})
		if err != nil {
			b.Fatal(err)
		}
		if res.Len() == 0 {
			b.Fatal("empty result")
		}
	}
}

// BenchmarkParquetScanTracePointLookup measures Bloom + PageIndex + two-stage
// late materialization for a point trace_id lookup over a 20-row-group file.
func BenchmarkParquetScanTracePointLookup(b *testing.B) {
	ctx := context.Background()
	raw, targetTrace := buildBenchParquet(b, 20, 10_000) // 200K rows across 20 row groups
	ms := objstore.NewMemStore()
	meta, err := ms.Put(ctx, "otel.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
	if err != nil {
		b.Fatal(err)
	}
	mc := parquetscan.NewMetadataCache(32 << 20)
	c, err := query.CompileWith(fmt.Sprintf(`where trace_id = '%s' | fields service, status, duration_ns, body`, targetTrace), query.Options{DefaultSource: "main"})
	if err != nil {
		b.Fatal(err)
	}
	tables := singleExtTables{
		open: func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error) {
			return parquetscan.OpenStore(ctx, ms, "bench", []objstore.ObjectMeta{meta}, parquetscan.SourceOptions{
				MetaCache: mc,
				Filter:    scanToRowFilter(ctx, scan, now),
			})
		},
	}

	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for b.Loop() {
		res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: "main", Workers: 4})
		if err != nil {
			b.Fatal(err)
		}
		if res.Len() != 1 {
			b.Fatalf("expected 1 trace span, got %d", res.Len())
		}
	}
}

// BenchmarkParquetDirectVsEphemeralIngest compares zero-copy local Parquet
// querying against the legacy CLI path (ephemeral database.Open + LoadParquet + Sync + Query).
func BenchmarkParquetDirectVsEphemeralIngest(b *testing.B) {
	ctx := context.Background()
	raw, _ := buildBenchParquet(b, 4, 25_000) // 100K rows
	pqPath := filepath.Join(b.TempDir(), "cli.parquet")
	if err := os.WriteFile(pqPath, raw, 0o600); err != nil {
		b.Fatal(err)
	}
	ppl := `where status = 500 | stats count() as cnt, sum(duration_ns) as sum_d by service | sort - cnt`
	c, err := query.CompileWith(ppl, query.Options{DefaultSource: database.DefaultSource})
	if err != nil {
		b.Fatal(err)
	}

	b.Run("zero_copy_direct", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(raw)))
		for b.Loop() {
			tables := singleExtTables{
				open: func(ctx context.Context, scan *ir.Scan, now time.Time) (exec.ExternalSource, error) {
					return parquetscan.OpenLocal(ctx, []string{pqPath}, parquetscan.SourceOptions{
						Filter: scanToRowFilter(ctx, scan, now),
					})
				},
			}
			res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: database.DefaultSource})
			if err != nil || res.Len() == 0 {
				b.Fatalf("direct failed: %v len=%d", err, res.Len())
			}
		}
	})

	b.Run("legacy_ephemeral_ingest", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(raw)))
		for b.Loop() {
			db, err := database.Open(database.Config{})
			if err != nil {
				b.Fatal(err)
			}
			f, err := os.Open(pqPath)
			if err != nil {
				_ = db.Close()
				b.Fatal(err)
			}
			if _, err := db.LoadParquet(ctx, database.DefaultSource, f, int64(len(raw)), database.ParquetOptions{
				Fields: []string{"service", "status", "duration_ns"},
			}); err != nil {
				_ = f.Close()
				_ = db.Close()
				b.Fatal(err)
			}
			_ = f.Close()
			_ = db.Sync()
			res, err := db.Query(ctx, c, database.QueryOptions{})
			if err != nil || res.Len() == 0 {
				_ = db.Close()
				b.Fatalf("legacy failed: %v", err)
			}
			_ = db.Close()
		}
	})
}

// BenchmarkIcebergMetadataOnlyCountWithDV measures metadata-only COUNT(*) over
// a 200K-row multi-RowGroup Iceberg data file with 5% Puffin deletion-vector-v1
// rows using the zero-materialization goaring64.Rank fast path.
func BenchmarkIcebergMetadataOnlyCountWithDV(b *testing.B) {
	ctx := context.Background()
	raw, _ := buildBenchParquet(b, 4, 50_000) // 200K rows across 4 row groups
	store := objstore.NewMemStore()
	if _, err := store.Put(ctx, "tbl/data/d.parquet", bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))}); err != nil {
		b.Fatal(err)
	}

	var bd goaring64.Builder
	for p := uint64(0); p < 200_000; p += 20 {
		bd.Add(p)
	}
	bm := bd.Bitmap(nil)
	pf, offs, err := catalog.EncodePuffinDeletionVectors([]catalog.PuffinDeletionVectorEntry{
		{ReferencedDataFile: "s3://bench/tbl/data/d.parquet", SnapshotID: 1, SequenceNumber: 2, Bitmap: bm},
	})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := store.Put(ctx, "tbl/data/dv.puffin", bytes.NewReader(pf), objstore.PutOptions{ContentLength: int64(len(pf))}); err != nil {
		b.Fatal(err)
	}

	snap, err := catalog.ParseTableMetadata([]byte(`{
		"format-version": 3,
		"table-uuid": "bench-dv",
		"location": "s3://bench/tbl",
		"current-schema-id": 0,
		"current-snapshot-id": 1,
		"schemas": [{"schema-id": 0, "type": "struct", "fields": [
			{"id": 1, "name": "status", "required": true, "type": "int"}
		]}],
		"snapshots": [{"snapshot-id": 1, "sequence-number": 2, "schema-id": 0, "manifest-list": "s3://bench/tbl/metadata/s1.avro"}]
	}`), "s3://bench/tbl/metadata/v1.metadata.json", 1)
	if err != nil {
		b.Fatal(err)
	}
	tasks := []catalog.FileScanTask{{
		DataFilePath:   "s3://bench/tbl/data/d.parquet",
		FileSizeBytes:  int64(len(raw)),
		RecordCount:    200_000,
		SequenceNumber: 1,
		DeletionVector: &catalog.DeletionVectorRef{
			FilePath:               "s3://bench/tbl/data/dv.puffin",
			FileSizeBytes:          int64(len(pf)),
			ContentOffset:          offs[0][0],
			ContentSizeInBytes:     offs[0][1],
			Cardinality:            10_000,
			HasCardinality:         true,
			SequenceNumber:         2,
			ReferencedDataFile:     "s3://bench/tbl/data/d.parquet",
			DataFileRecordCount:    200_000,
			HasDataFileRecordCount: true,
		},
	}}

	mc := parquetscan.NewMetadataCache(32 << 20)
	ic := catalog.NewMetadataCache(catalog.DefaultIcebergMetaCacheBytes, nil, nil)
	src, err := parquetscan.OpenIceberg(ctx, tasks, snap, parquetscan.IcebergSourceOptions{
		Store:        store,
		Bucket:       "bench",
		MetaCache:    mc,
		IcebergCache: ic,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = src.Close() }()

	c, err := query.CompileWith(`stats count() as cnt`, query.Options{DefaultSource: "main"})
	if err != nil {
		b.Fatal(err)
	}
	tables := singleExtTables{
		open: func(_ context.Context, _ *ir.Scan, _ time.Time) (exec.ExternalSource, error) {
			return src, nil
		},
	}

	b.ReportAllocs()
	for b.Loop() {
		res, err := columnar.Run(ctx, c.Plan, tables, columnar.Options{DefaultSource: "main", Workers: 4})
		if err != nil || res.Len() != 1 {
			b.Fatalf("Run: err=%v len=%d", err, res.Len())
		}
	}
}
