package parquet

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pq "github.com/lynxbase/parquet-go"
	"github.com/lynxbase/parquet-go/format"
)

// makeBenchParquet builds a multi-row-group Zstd Parquet buffer for repeatable
// micro-benchmarks comparing naive 4 KiB ReaderAt vs coalesced ReadRemote and
// local *os.File fast path.
func makeBenchParquet(b *testing.B, rowGroups, rowsPerRG int) []byte {
	b.Helper()
	var buf bytes.Buffer
	w := pq.NewGenericWriter[synthRow](&buf, pq.Compression(&pq.Zstd))
	baseTS := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	bodyBase := strings.Repeat("service=checkout status=200 trace_id=abcdef0123456789 ", 8)
	var id int64
	for rg := range rowGroups {
		batch := make([]synthRow, rowsPerRG)
		for i := range rowsPerRG {
			batch[i] = synthRow{
				TS:   baseTS + id*int64(time.Millisecond),
				ID:   id,
				Host: fmt.Sprintf("ip-10-0-%d-%d", rg%16, i%64),
				Body: fmt.Sprintf("rg=%d row=%d %s", rg, i, bodyBase),
			}
			id++
		}
		if _, err := w.Write(batch); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes()
}

type countingReaderAt struct {
	data  []byte
	reads atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	if off < 0 || off >= int64(len(c.data)) {
		return 0, os.ErrInvalid
	}
	return copy(p, c.data[off:]), nil
}

type benchRangeSource struct {
	data []byte
	gets atomic.Int64
}

func (s *benchRangeSource) Size() int64  { return int64(len(s.data)) }
func (s *benchRangeSource) ETag() string { return "bench-etag" }
func (s *benchRangeSource) URI() string  { return "s3://bench/part.parquet" }

func (s *benchRangeSource) FetchTail(_ context.Context, maxBytes int64) ([]byte, int64, string, error) {
	s.gets.Add(1)
	n := min(int64(len(s.data)), maxBytes)
	return s.data[int64(len(s.data))-n:], int64(len(s.data)), "bench-etag", nil
}

func (s *benchRangeSource) FetchRange(_ context.Context, off int64, dst []byte) (int, error) {
	s.gets.Add(1)
	return copy(dst, s.data[off:off+int64(len(dst))]), nil
}

// BenchmarkParquetReadComparison compares:
//   - Naive4KiBReaderAt: parquet.Read over raw io.ReaderAt (parquet-go 4 KiB default)
//   - CoalescedReadRemote: OpenRemote + ReadRemote with PagesFrom + pooled stripes
//   - LocalOSFileFastPath: Read directly on *os.File (1 MiB buffer + fadvise)
func BenchmarkParquetReadComparison(b *testing.B) {
	data := makeBenchParquet(b, 8, 2000) // 16,000 rows, 8 row groups
	opts := Options{TimeFields: timeFields, Since: math.MinInt64, Workers: 4}

	b.Run("Naive4KiBReaderAt", func(b *testing.B) {
		b.ReportAllocs()
		var totalReads int64
		for b.Loop() {
			ra := &countingReaderAt{data: data}
			sink := &collect{}
			if _, err := Read(b.Context(), ra, int64(len(data)), opts, sink); err != nil {
				b.Fatal(err)
			}
			totalReads += ra.reads.Load()
		}
		b.ReportMetric(float64(totalReads)/float64(b.N), "gets/op")
	})

	b.Run("CoalescedReadRemote", func(b *testing.B) {
		b.ReportAllocs()
		var totalGets int64
		for b.Loop() {
			src := &benchRangeSource{data: data}
			rf, err := OpenRemote(b.Context(), src, DefaultTailHintBytes, opts)
			if err != nil {
				b.Fatal(err)
			}
			sink := &collect{}
			if _, err := ReadRemote(b.Context(), rf, opts, sink); err != nil {
				b.Fatal(err)
			}
			totalGets += src.gets.Load()
		}
		b.ReportMetric(float64(totalGets)/float64(b.N), "gets/op")
	})

	tmpPath := filepath.Join(b.TempDir(), "bench.parquet")
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		b.Fatal(err)
	}
	b.Run("LocalOSFileFastPath", func(b *testing.B) {
		f, err := os.Open(tmpPath)
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		b.ReportAllocs()
		for b.Loop() {
			sink := &collect{}
			if _, err := Read(b.Context(), f, int64(len(data)), opts, sink); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkPlanRowGroupColumns40Cols(b *testing.B) {
	rg := &format.RowGroup{Columns: make([]format.ColumnChunk, 40)}
	wanted := make([]int, 40)
	off := int64(4)
	colSize := int64(275<<20) / 40
	for i := range 40 {
		rg.Columns[i] = format.ColumnChunk{
			MetaData: format.ColumnMetaData{
				DataPageOffset:      off,
				TotalCompressedSize: colSize,
			},
		}
		wanted[i] = i
		off += colSize + 4096
	}
	b.ReportAllocs()
	var sink RowGroupPlan
	for b.Loop() {
		sink = PlanRowGroupColumns(rg, wanted, DefaultRemoteMaxGapBytes, DefaultMaxCoalescedBytes)
	}
	_ = sink
}

func BenchmarkRangeSliceReaderAt(b *testing.B) {
	ra := &rangeSliceReaderAt{base: 4096, buf: make([]byte, 1<<20)}
	dst := make([]byte, 4096)
	b.ReportAllocs()
	var total int
	for b.Loop() {
		n, err := ra.ReadAt(dst, 4096+65536)
		if err != nil {
			b.Fatal(err)
		}
		total += n
	}
	_ = total
}
