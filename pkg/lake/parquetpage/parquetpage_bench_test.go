package parquetpage_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/lynxbase/parquet-go"

	"github.com/lynxbase/lynxdb/pkg/lake/lxidx"
	"github.com/lynxbase/lynxdb/pkg/lake/parquetpage"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type benchOTelRow struct {
	Timestamp int64  `parquet:"ts"`
	Service   string `parquet:"service,dict"`
	Severity  string `parquet:"severity,dict"`
	Status    int32  `parquet:"status"`
	Body      string `parquet:"body"`
}

func buildBenchParquetFixture(b *testing.B, numRows int, pageSize int, version int) ([]byte, int64) {
	b.Helper()
	var buf bytes.Buffer
	w := parquet.NewGenericWriter[benchOTelRow](&buf,
		parquet.Compression(&parquet.Zstd),
		parquet.DataPageVersion(version),
		parquet.PageBufferSize(pageSize),
	)
	services := []string{"checkout", "payments", "auth", "inventory", "shipping", "gateway"}
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	const batchSize = 4096
	batch := make([]benchOTelRow, batchSize)
	baseTS := int64(1_700_000_000_000_000_000)

	written := 0
	for written < numRows {
		n := min(batchSize, numRows-written)
		for i := range n {
			r := written + i
			batch[i] = benchOTelRow{
				Timestamp: baseTS + int64(r)*1000,
				Service:   services[r%len(services)],
				Severity:  severities[r%len(severities)],
				Status:    int32(200 + r%5),
				Body:      fmt.Sprintf("handled http request trace=%016x path=/api/v1/orders/%04d region=eu-north-1 latency_ms=%d", r*2654435761, r%1000, r%500),
			}
		}
		if _, err := w.Write(batch[:n]); err != nil {
			b.Fatal(err)
		}
		written += n
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	raw := buf.Bytes()

	return raw, int64(len(raw))
}

// BenchmarkParquetTargetedPageDecode compares decoding 1 targeted row (1 ~64 KiB
// page) through parquetpage.Reader against a full column-chunk sequential scan
// using parquet-go, reporting ns/op, bytes-read/op, and allocs/op.
func BenchmarkParquetTargetedPageDecode(b *testing.B) {
	const numRows = 500_000
	raw, fileSize := buildBenchParquetFixture(b, numRows, 64<<10, 1)
	meta := openParquetMeta(b, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		b.Fatal(err)
	}
	chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), fileSize, meta, schema)
	if err != nil {
		b.Fatal(err)
	}
	bodyChunk := chunks[0][4] // Body column (PLAIN Zstd ~64 KiB pages)
	svcChunk := chunks[0][1]  // Service column (dict-encoded)
	tsChunk := chunks[0][0]   // Timestamp column (INT64)

	targetRow := uint32(numRows / 2)
	targetRows := []uint32{targetRow}

	b.Run("Targeted_1Row_Body_Direct", func(b *testing.B) {
		rdr := parquetpage.NewReader(&directBytesSource{data: raw}, schema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		sc := parquetpage.NewDecodeScratch(nil)
		defer sc.Close()
		spans := []lxidx.PageSpan{bodyChunk.PageSpan()}
		out := []*vec.Column{{}}

		// Warm buffers once.
		st, err := rdr.DecodeColumnsWithScratch(context.Background(), sc, spans, targetRows, out)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			st, err = rdr.DecodeColumnsWithScratch(context.Background(), sc, spans, targetRows, out)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(st.BytesFetched), "bytes-read/op")
		b.ReportMetric(float64(st.BytesFetched)*100/float64(fileSize), "pct-file")
	})

	b.Run("Targeted_1Row_3Cols_Remote", func(b *testing.B) {
		remote := newInstrumentedRemoteSource(raw)
		rdr := parquetpage.NewReader(remote, schema, parquetpage.DecodeOptions{})
		defer rdr.Close()
		sc := parquetpage.NewDecodeScratch(nil)
		defer sc.Close()
		spans := []lxidx.PageSpan{tsChunk.PageSpan(), svcChunk.PageSpan(), bodyChunk.PageSpan()}
		out := []*vec.Column{{}, {}, {}}

		st, err := rdr.DecodeColumnsWithScratch(context.Background(), sc, spans, targetRows, out)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			st, err = rdr.DecodeColumnsWithScratch(context.Background(), sc, spans, targetRows, out)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(st.BytesFetched), "bytes-read/op")
		b.ReportMetric(float64(st.BytesFetched)*100/float64(fileSize), "pct-file")
	})

	b.Run("FullColumnChunkScan_Body", func(b *testing.B) {
		pf, err := parquet.OpenFile(bytes.NewReader(raw), fileSize, parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
		if err != nil {
			b.Fatal(err)
		}
		bodyCompBytes := float64(meta.RowGroups[0].Columns[4].MetaData.TotalCompressedSize)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			pages := pf.RowGroups()[0].ColumnChunks()[4].Pages()
			var seen uint32
			for {
				p, err := pages.ReadPage()
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
				n := uint32(p.NumValues())
				if targetRow >= seen && targetRow < seen+n {
					data := p.Data()
					d, offs := data.ByteArray()
					idx := targetRow - seen
					_ = d[offs[idx]:offs[idx+1]]
					parquet.Release(p)

					break
				}
				seen += n
				parquet.Release(p)
			}
			_ = pages.Close()
		}
		b.ReportMetric(bodyCompBytes, "bytes-read/op")
	})
}

// BenchmarkPageDirSynthesize measures single-pass PageDir synthesis throughput
// over a streaming Parquet column chunk scan (MB/s and allocs/op).
func BenchmarkPageDirSynthesize(b *testing.B) {
	const numRows = 500_000
	raw, fileSize := buildBenchParquetFixture(b, numRows, 64<<10, 1)
	meta := openParquetMeta(b, raw)
	schema, err := parquetpage.SchemaFromFileMetaData(meta, false)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("SynthesizeFile_Streaming", func(b *testing.B) {
		b.SetBytes(fileSize)
		b.ReportAllocs()
		for b.Loop() {
			chunks, err := parquetpage.SynthesizeFile(bytes.NewReader(raw), fileSize, meta, schema)
			if err != nil || len(chunks) == 0 {
				b.Fatalf("SynthesizeFile: %v", err)
			}
		}
	})

	b.Run("SynthesizeChunkFromBytes_Body", func(b *testing.B) {
		cc := &meta.RowGroups[0].Columns[4]
		off, length, err := parquetpage.ChunkByteRange(&cc.MetaData)
		if err != nil {
			b.Fatal(err)
		}
		chunkBytes := raw[off : off+length]
		var sc parquetpage.ScanScratch
		defer sc.Close()
		b.SetBytes(length)
		b.ReportAllocs()
		for b.Loop() {
			cm, err := parquetpage.SynthesizeChunkFromBytes(chunkBytes, uint64(off), &cc.MetaData, 0, nil, &sc)
			if err != nil || len(cm.Pages) == 0 {
				b.Fatalf("SynthesizeChunkFromBytes: %v", err)
			}
		}
	})
}

// BenchmarkCoalesceSpans measures range deduplication and coalescing overhead.
func BenchmarkCoalesceSpans(b *testing.B) {
	spans := make([]lxidx.PageSpan, 8)
	for c := range spans {
		pages := make([]lxidx.PageLocation, 8)
		base := uint64(c * 4_000_000)
		for p := range pages {
			pages[p] = lxidx.PageLocation{
				ByteOffset:     base + uint64(p*90_000),
				TotalPageBytes: 64 << 10,
			}
		}
		spans[c] = lxidx.PageSpan{
			RowGroupIdx: 0,
			LeafColIdx:  uint32(c),
			DictOff:     base,
			DictLen:     8 << 10,
			Pages:       pages,
		}
	}
	dst := make([]parquetpage.RangeRequest, 0, 64)
	b.ReportAllocs()
	for b.Loop() {
		dst = parquetpage.CoalesceSpans(spans, parquetpage.DefaultCoalesceGap, parquetpage.DefaultMaxRangeBytes, dst)
	}
}
