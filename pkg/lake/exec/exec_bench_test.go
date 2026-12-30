package lakeexec_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/goaring/goaring64"
	"github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/compress/snappy"
	"github.com/lynxbase/parquet-go/compress/zstd"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/lake/catalog"
	lakeexec "github.com/lynxbase/lynxdb/pkg/lake/exec"
	"github.com/lynxbase/lynxdb/pkg/lake/indexer"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func writeBenchParquetFile(b *testing.B, rows []otelLogRow, style int) []byte {
	b.Helper()
	var buf bytes.Buffer
	var opts []parquet.WriterOption
	switch style % 3 {
	case 0:
		opts = []parquet.WriterOption{
			parquet.Compression(&snappy.Codec{}),
			parquet.PageBufferSize(4096),
			parquet.MaxRowsPerRowGroup(16384),
			parquet.DataPageVersion(1),
		}
	case 1:
		opts = []parquet.WriterOption{
			parquet.Compression(&zstd.Codec{}),
			parquet.PageBufferSize(4096),
			parquet.MaxRowsPerRowGroup(16384),
			parquet.DataPageVersion(2),
		}
	default:
		opts = []parquet.WriterOption{
			parquet.Compression(&snappy.Codec{}),
			parquet.PageBufferSize(8192),
			parquet.MaxRowsPerRowGroup(16384),
		}
	}
	w := parquet.NewGenericWriter[otelLogRow](&buf, opts...)
	if _, err := w.Write(rows); err != nil {
		b.Fatalf("write parquet style %d: %v", style, err)
	}
	if err := w.Close(); err != nil {
		b.Fatalf("close parquet style %d: %v", style, err)
	}

	return buf.Bytes()
}

type lakeBenchFixture struct {
	srcStore    *objstore.MemStore
	idxStore    *objstore.MemStore
	cat         catalog.Catalog
	reg         *indexer.ShadowPrefixRegistry
	needleTrace string
}

func setupLakeBenchFixture(b *testing.B, numFiles, rowsPerFile int) *lakeBenchFixture {
	b.Helper()
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	needleTrace := "550e8400-e29b-41d4-a716-446655440000"

	srcStore := objstore.NewMemStore()
	idxStore := objstore.NewMemStore()
	reg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "bench-idx",
		IndexPrefix:        "otel/",
		KeyPrefix:          "otel/",
		DeferManifestFlush: true,
	})
	if err != nil {
		b.Fatal(err)
	}

	for i := range numFiles {
		nt := ""
		if i == numFiles/2 {
			nt = needleTrace
		}
		rows := makeOtelRows(i, rowsPerFile, baseTime, nt)
		raw := writeBenchParquetFile(b, rows, i)
		key := fmt.Sprintf("otel/part-%04d.parquet", i)
		meta, err := srcStore.Put(ctx, key, bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
		if err != nil {
			b.Fatal(err)
		}
		task := indexer.Task{
			SourceURI:  "s3://bench-lake/" + key,
			SourceSize: meta.Size,
			SourceETag: meta.ETag,
		}
		res, err := indexer.BuildSidecar(ctx, srcStore, idxStore, task, indexer.BuildOptions{
			IndexBucket:      "bench-idx",
			IndexPrefix:      "otel/",
			IndexKeyPrefix:   "otel/",
			Registry:         reg,
			VBlockRows:       16384,
			MaxOverheadRatio: 0.25,
		})
		if err != nil {
			b.Fatalf("build sidecar %d: %v", i, err)
		}
		if err := reg.Publish(ctx, task, res.Ref); err != nil {
			b.Fatal(err)
		}
	}
	if err := reg.Flush(ctx); err != nil {
		b.Fatal(err)
	}

	return &lakeBenchFixture{
		srcStore:    srcStore,
		idxStore:    idxStore,
		cat:         &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "bench-lake"},
		reg:         reg,
		needleTrace: needleTrace,
	}
}

func compilePPLBench(b *testing.B, pplStr string) exec.Node {
	b.Helper()
	c, err := query.CompileWith(pplStr, query.Options{DefaultSource: "lake"})
	if err != nil {
		b.Fatalf("compile %q: %v", pplStr, err)
	}
	node, err := irplan.Plan(c.Plan, irplan.Options{Now: time.Unix(1_700_000_000, 0).UTC()})
	if err != nil {
		b.Fatalf("irplan %q: %v", pplStr, err)
	}

	return node
}

func runLakeBenchQuery(b *testing.B, fix *lakeBenchFixture, pplStr string, disableSidecars bool) {
	b.Helper()
	ctx := context.Background()
	plan := compilePPLBench(b, pplStr)
	metrics := lakeexec.NewMetrics(nil)
	var totalPQGets, totalPQBytes, totalS3Bytes int64
	var iters int64

	b.ReportAllocs()
	for b.Loop() {
		tel := &lakeexec.QueryTelemetry{}
		src := &lakeexec.LakeSource{
			Catalog:         fix.cat,
			Registry:        fix.reg,
			SourceStore:     fix.srcStore,
			IndexStore:      fix.idxStore,
			TableURI:        "s3://bench-lake/otel/",
			DisableSidecars: disableSidecars,
			Metrics:         metrics,
			Telemetry:       tel,
		}
		res, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: 4})
		if err != nil {
			b.Fatalf("RunLake: %v", err)
		}
		if res == nil {
			b.Fatal("nil result")
		}
		totalPQGets += tel.ParquetGets.Load()
		totalPQBytes += tel.ParquetBytes.Load()
		totalS3Bytes += tel.S3Bytes.Load()
		iters++
	}
	if iters > 0 {
		b.ReportMetric(float64(totalPQGets)/float64(iters), "pq_gets/op")
		b.ReportMetric(float64(totalPQBytes)/float64(iters), "pq_B/op")
		b.ReportMetric(float64(totalS3Bytes)/float64(iters), "s3_B/op")
	}
}

func BenchmarkLakeThreeTier(b *testing.B) {
	// 16 files x 2,500 rows = 40,000 rows (~5 MB Parquet across mixed v1/v2/Zstd/Snappy).
	fix := setupLakeBenchFixture(b, 16, 2500)

	cases := []struct {
		name string
		ppl  string
	}{
		{name: "QMeta1_SeverityCounts", ppl: "stats count() by severity_text"},
		{name: "QMeta2_TimeHistogram", ppl: "stats count() by span(_time, 1h)"},
		{name: "QMeta3_WordCount", ppl: "where match(body, 'timeout') | stats count()"},
		{name: "QNeedle1_TraceID", ppl: fmt.Sprintf("where trace_id = '%s' | fields _time, service_name, body", fix.needleTrace)},
		{name: "QNeedle2_MultiWordFilter", ppl: "where match(body, 'deadlock') and service_name = 'checkout' | fields _time, host, body | head 100"},
		{name: "QSubstr1_Regex", ppl: "where regexp_match(body, 'timeout after [0-9]+ms waiting') | stats count() by service_name"},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/sidecar", func(b *testing.B) {
			runLakeBenchQuery(b, fix, tc.ppl, false)
		})
		b.Run(tc.name+"/raw_tier2", func(b *testing.B) {
			runLakeBenchQuery(b, fix, tc.ppl, true)
		})
	}
}

func BenchmarkLakeLocalFSMmapVsMemStore(b *testing.B) {
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	needleTrace := "550e8400-e29b-41d4-a716-446655440000"

	srcStore := objstore.NewMemStore()
	memIdxStore := objstore.NewMemStore()
	localIdxStore, err := objstore.NewLocalFSStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = localIdxStore.Close() }()

	memReg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              memIdxStore,
		IndexBucket:        "bench-idx",
		IndexPrefix:        "otel/",
		KeyPrefix:          "otel/",
		DeferManifestFlush: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	localReg, err := indexer.NewShadowPrefixRegistry(indexer.ShadowRegistryOptions{
		Store:              localIdxStore,
		DeferManifestFlush: true,
	})
	if err != nil {
		b.Fatal(err)
	}

	const numFiles = 16
	const rowsPerFile = 2500
	for i := range numFiles {
		nt := ""
		if i == numFiles/2 {
			nt = needleTrace
		}
		raw := writeBenchParquetFile(b, makeOtelRows(i, rowsPerFile, baseTime, nt), i)
		key := fmt.Sprintf("otel/part-%04d.parquet", i)
		meta, err := srcStore.Put(ctx, key, bytes.NewReader(raw), objstore.PutOptions{ContentLength: int64(len(raw))})
		if err != nil {
			b.Fatal(err)
		}
		task := indexer.Task{
			SourceURI:  "s3://bench-lake/" + key,
			SourceSize: meta.Size,
			SourceETag: meta.ETag,
		}
		rMem, err := indexer.BuildSidecar(ctx, srcStore, memIdxStore, task, indexer.BuildOptions{
			IndexBucket:      "bench-idx",
			IndexPrefix:      "otel/",
			IndexKeyPrefix:   "otel/",
			Registry:         memReg,
			VBlockRows:       16384,
			MaxOverheadRatio: 0.25,
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := memReg.Publish(ctx, task, rMem.Ref); err != nil {
			b.Fatal(err)
		}
		rLoc, err := indexer.BuildSidecar(ctx, srcStore, localIdxStore, task, indexer.BuildOptions{
			Registry:         localReg,
			VBlockRows:       16384,
			MaxOverheadRatio: 0.25,
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := localReg.Publish(ctx, task, rLoc.Ref); err != nil {
			b.Fatal(err)
		}
	}
	if err := memReg.Flush(ctx); err != nil {
		b.Fatal(err)
	}
	if err := localReg.Flush(ctx); err != nil {
		b.Fatal(err)
	}

	cat := &catalog.S3PrefixCatalog{Store: srcStore, Bucket: "bench-lake"}
	plan := compilePPLBench(b, fmt.Sprintf("where trace_id = '%s' | fields _time, service_name, body", needleTrace))
	metrics := lakeexec.NewMetrics(nil)

	for _, mode := range []struct {
		name  string
		store objstore.Store
		reg   *indexer.ShadowPrefixRegistry
	}{
		{name: "RemoteGetRange_MemStore", store: memIdxStore, reg: memReg},
		{name: "LocalNVMeZeroCopy_Mmap", store: localIdxStore, reg: localReg},
	} {
		b.Run(mode.name, func(b *testing.B) {
			// Warm manifest cache before timing query hot path.
			_, _ = mode.reg.Lookup(ctx, []indexer.Task{{SourceURI: "s3://bench-lake/otel/part-0000.parquet"}})
			var sidecarGets, pqGets int64
			var iters int64
			b.ReportAllocs()
			for b.Loop() {
				tel := &lakeexec.QueryTelemetry{}
				src := &lakeexec.LakeSource{
					Catalog:     cat,
					Registry:    mode.reg,
					SourceStore: srcStore,
					IndexStore:  mode.store,
					TableURI:    "s3://bench-lake/otel/",
					Metrics:     metrics,
					Telemetry:   tel,
				}
				if _, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: 4}); err != nil {
					b.Fatal(err)
				}
				sidecarGets += tel.SidecarGets.Load()
				pqGets += tel.ParquetGets.Load()
				iters++
			}
			if iters > 0 {
				b.ReportMetric(float64(sidecarGets)/float64(iters), "sidecar_gets/op")
				b.ReportMetric(float64(pqGets)/float64(iters), "pq_gets/op")
			}
		})
	}
}

type benchDeleteCatalog struct {
	files []catalog.LakeFile
}

func (c benchDeleteCatalog) ListFiles(_ context.Context, _ string, _ int64) ([]catalog.LakeFile, error) {
	return c.files, nil
}

func BenchmarkLakePositionalDeletes(b *testing.B) {
	ctx := context.Background()
	fix := setupLakeBenchFixture(b, 8, 16384) // 131K rows across 8 files

	rawFiles, err := fix.cat.ListFiles(ctx, "s3://bench-lake/otel/", 0)
	if err != nil {
		b.Fatal(err)
	}
	var bd goaring64.Builder
	for p := uint64(0); p < 16384; p += 20 {
		bd.Add(p)
	}
	delBM := bd.Bitmap(nil)
	for i := range rawFiles {
		rawFiles[i].PositionalDeletes = delBM
	}
	delCat := benchDeleteCatalog{files: rawFiles}
	metrics := lakeexec.NewMetrics(nil)

	for _, tc := range []struct {
		name            string
		ppl             string
		disableSidecars bool
	}{
		{"Tier0_WordCount_Rank", "where match(body, 'timeout') | stats count()", false},
		{"Tier1_CandGT16_CursorSeek", "where match(body, 'timeout') | stats sum(latency_ms)", false},
		{"Tier1_NoCand_OrderedCursor", "where status_code >= 500 | stats sum(latency_ms)", false},
		{"Tier2_Raw_OrderedCursor", "where status_code >= 500 | stats sum(latency_ms)", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			plan := compilePPLBench(b, tc.ppl)
			b.ReportAllocs()
			for b.Loop() {
				src := &lakeexec.LakeSource{
					Catalog:         delCat,
					Registry:        fix.reg,
					SourceStore:     fix.srcStore,
					IndexStore:      fix.idxStore,
					TableURI:        "s3://bench-lake/otel/",
					DisableSidecars: tc.disableSidecars,
					Metrics:         metrics,
				}
				if _, err := exec.RunLake(ctx, src, plan, exec.Options{Workers: 4}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
