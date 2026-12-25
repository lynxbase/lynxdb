package indexer

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func BenchmarkBuildSidecar(b *testing.B) {
	ctx := context.Background()
	pqBytes := makeOTelParquetBytes(b, 4, 16384, true) // 65,536 OTel rows across 4 RowGroups

	srcStore := objstore.NewMemStore()
	meta, err := srcStore.Put(ctx, "otel/bench.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		b.Fatal(err)
	}
	task := Task{
		SourceURI:  "s3://otel-bench/otel/bench.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}

	b.SetBytes(meta.Size)
	b.ReportAllocs()
	for b.Loop() {
		idxStore := objstore.NewMemStore()
		budget := mem.NewBudget(48<<20, nil)
		_, err := BuildSidecar(ctx, srcStore, idxStore, task, BuildOptions{
			IndexBucket:      "idx-bench",
			IndexPrefix:      "v/",
			IndexKeyPrefix:   "v/",
			Budget:           budget,
			MaxOverheadRatio: 0.15,
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBuildSidecarSmall100KB(b *testing.B) {
	ctx := context.Background()
	pqBytes := makeOTelParquetBytes(b, 1, 900, false) // ~100 KiB uncompressed Parquet (<= 128 KiB tail window)
	if len(pqBytes) <= 32<<10 || len(pqBytes) > speculativeParquetFooterBytes {
		b.Fatalf("fixture size = %d bytes, want in (32 KiB, %d]", len(pqBytes), speculativeParquetFooterBytes)
	}

	rawSrc := objstore.NewMemStore()
	meta, err := rawSrc.Put(ctx, "otel/small_100kb.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		b.Fatal(err)
	}
	srcStore := objstore.NewFaultStore(rawSrc)
	idxStore := objstore.NewMemStore()
	reg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx-bench",
		IndexPrefix:        "v/",
		KeyPrefix:          "v/",
		DeferManifestFlush: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	task := Task{
		SourceURI:  "s3://otel-bench/otel/small_100kb.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}

	b.SetBytes(meta.Size)
	b.ReportAllocs()
	getsBefore, _, _, _, _ := srcStore.Counts()
	var ops int64
	for b.Loop() {
		budget := mem.NewBudget(48<<20, nil)
		_, err := BuildSidecar(ctx, srcStore, idxStore, task, BuildOptions{
			Registry:         reg,
			Budget:           budget,
			MaxOverheadRatio: 0.50,
		})
		if err != nil {
			b.Fatal(err)
		}
		ops++
	}
	getsAfter, _, _, _, _ := srcStore.Counts()
	if ops > 0 {
		b.ReportMetric(float64(getsAfter-getsBefore)/float64(ops), "s3_gets/op")
	}
}

func BenchmarkBuildSidecarHighCardDict(b *testing.B) {
	type highCardDictRow struct {
		Timestamp int64  `parquet:"timestamp,timestamp(nanosecond)"`
		Service   string `parquet:"service,dict"`
		TraceID   string `parquet:"trace_id,dict"`
		SpanID    string `parquet:"span_id,dict"`
		Body      string `parquet:"body,dict"`
		Status    int64  `parquet:"status"`
	}

	var buf bytes.Buffer
	pw := parquet.NewGenericWriter[highCardDictRow](&buf, parquet.PageBufferSize(64<<10))
	const rows = 2000
	batch := make([]highCardDictRow, rows)
	services := []string{"checkout", "payments", "auth", "gateway"}
	baseTS := int64(1_700_000_000) * 1e9
	for r := range rows {
		batch[r] = highCardDictRow{
			Timestamp: baseTS + int64(r)*1e6,
			Service:   services[r%len(services)],
			TraceID:   fmt.Sprintf("4bf92f3577b34da6a3ce929d0e0e%04x", r),
			SpanID:    fmt.Sprintf("00f067aa0ba9%04x", r),
			Body:      fmt.Sprintf("request completed trace=%04d region=eu-north-1 ok", r),
			Status:    200,
		}
	}
	if _, err := pw.Write(batch); err != nil {
		b.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		b.Fatal(err)
	}
	pqBytes := buf.Bytes()

	ctx := context.Background()
	srcStore := objstore.NewMemStore()
	meta, err := srcStore.Put(ctx, "otel/highcard.parquet", bytes.NewReader(pqBytes), objstore.PutOptions{})
	if err != nil {
		b.Fatal(err)
	}
	idxStore := objstore.NewMemStore()
	reg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              idxStore,
		IndexBucket:        "idx-bench",
		IndexPrefix:        "v/",
		KeyPrefix:          "v/",
		DeferManifestFlush: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	task := Task{
		SourceURI:  "s3://otel-bench/otel/highcard.parquet",
		SourceSize: meta.Size,
		SourceETag: meta.ETag,
	}

	b.SetBytes(meta.Size)
	b.ReportAllocs()
	for b.Loop() {
		budget := mem.NewBudget(48<<20, nil)
		if _, err := BuildSidecar(ctx, srcStore, idxStore, task, BuildOptions{
			Registry:         reg,
			Budget:           budget,
			MaxOverheadRatio: 0.50,
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkManifestEncodeDecode10K(b *testing.B) {
	const n = 10000
	records := make([]manifestRecord, n)
	for i := range n {
		uri := fmt.Sprintf("s3://otel-lake/year=2026/month=12/part_%06d.parquet", i)
		_, h, _, shaLo := SourceURIHashes(uri)
		records[i] = manifestRecord{
			uriHash:     h,
			uriShaLo:    shaLo,
			sourceSize:  300<<20 + uint64(i)*1024,
			lxidxSize:   12<<20 + uint64(i),
			hotcacheLen: 64<<10 + uint32(i),
			etag:        fmt.Sprintf("a1b2c3d4e5f6%08x-4", i),
		}
	}

	encoded, err := encodeManifest(records)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Encode", func(b *testing.B) {
		b.SetBytes(int64(len(encoded)))
		b.ReportAllocs()
		for b.Loop() {
			if _, err := encodeManifest(records); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Decode", func(b *testing.B) {
		b.SetBytes(int64(len(encoded)))
		b.ReportAllocs()
		now := time.Now()
		for b.Loop() {
			if _, err := decodeManifest(encoded, "m.bin", 1, now); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkManifestLookup10K(b *testing.B) {
	ctx := context.Background()
	const n = 10000
	memStore := objstore.NewMemStore()
	reg, err := NewShadowPrefixRegistry(ShadowRegistryOptions{
		Store:              memStore,
		IndexBucket:        "idx",
		IndexPrefix:        "lake/",
		KeyPrefix:          "lake/",
		DeferManifestFlush: true,
	})
	if err != nil {
		b.Fatal(err)
	}

	tasks := make([]Task, n)
	refs := make([]SidecarRef, n)
	for i := range n {
		tasks[i] = Task{
			SourceURI:  fmt.Sprintf("s3://otel-lake/year=2026/month=12/part_%06d.parquet", i),
			SourceSize: 300<<20 + int64(i)*1024,
			SourceETag: fmt.Sprintf("a1b2c3d4e5f6%08x-4", i),
		}
		refs[i] = SidecarRef{
			SidecarURI:  reg.SidecarURI(tasks[i], false),
			SidecarSize: 12<<20 + int64(i),
			HotcacheLen: 64<<10 + uint32(i),
			SourceETag:  tasks[i].SourceETag,
		}
	}
	if err := reg.PublishBatch(ctx, tasks, refs); err != nil {
		b.Fatal(err)
	}
	// Warm cache once.
	if _, err := reg.Lookup(ctx, tasks[:1]); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		found, err := reg.Lookup(ctx, tasks)
		if err != nil || len(found) != n {
			b.Fatalf("Lookup failed: %v len=%d", err, len(found))
		}
	}
}
