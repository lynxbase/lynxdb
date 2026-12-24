package lxidx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func BenchmarkLxIdxBuildBlock(b *testing.B) {
	const rows = DefaultVBlockRows // 16,384 OTel rows
	cols := []ColumnDesc{
		{Path: part.TimePath, Kind: vec.KindInt, LeafColIdx: 0},
		{Path: "service", Kind: vec.KindString, LeafColIdx: 1},
		{Path: "severity", Kind: vec.KindString, LeafColIdx: 2},
		{Path: "body", Kind: vec.KindString, LeafColIdx: 3},
		{Path: "status", Kind: vec.KindInt, LeafColIdx: 4},
		{Path: "latency_ms", Kind: vec.KindFloat, LeafColIdx: 5},
	}
	services := []string{"checkout", "payments", "auth", "inventory", "shipping", "gateway"}
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	rng := rand.New(rand.NewSource(7))
	baseTime := int64(1_700_000_000) * 1e9

	times := make([]int64, rows)
	statusVals := make([]int64, rows)
	latVals := make([]float64, rows)

	var svcData, sevData, bodyData []byte
	svcOffs := make([]uint32, rows+1)
	sevOffs := make([]uint32, rows+1)
	bodyOffs := make([]uint32, rows+1)

	for r := range rows {
		times[r] = baseTime + int64(r)*1e6
		svcOffs[r] = uint32(len(svcData))
		svcData = append(svcData, services[r%len(services)]...)
		sevOffs[r] = uint32(len(sevData))
		sevData = append(sevData, severities[r%len(severities)]...)
		bodyOffs[r] = uint32(len(bodyData))
		if r%23 == 0 {
			bodyData = fmt.Appendf(bodyData, "timeout upstream_db_pool_exhausted shard_%02d req=%06d region=eu-north-1", r%16, rng.Intn(50000))
		} else {
			bodyData = fmt.Appendf(bodyData, "handled http request path=/api/v1/orders/%02d status=200 region=eu-north-1 ok", r%32)
		}
		statusVals[r] = 200 + int64(r%5)
		latVals[r] = 1.2 + float64(r%80)*0.1
	}
	svcOffs[rows] = uint32(len(svcData))
	sevOffs[rows] = uint32(len(sevData))
	bodyOffs[rows] = uint32(len(bodyData))

	rawPayloadBytes := int64(len(svcData) + len(sevData) + len(bodyData) + rows*(8+8+8))
	vb := VBlockInput{
		RowGroupIdx:   0,
		RGRowOffset:   0,
		FileRowOffset: 0,
		Rows:          rows,
		Times:         times,
		Columns: []VBlockColumn{
			{ColID: 0, Ints: times},
			{ColID: 1, StringData: svcData, StringOffs: svcOffs},
			{ColID: 2, StringData: sevData, StringOffs: sevOffs},
			{ColID: 3, StringData: bodyData, StringOffs: bodyOffs},
			{ColID: 4, Ints: statusVals},
			{ColID: 5, Floats: latVals},
		},
	}
	opts := WriterOptions{
		Source: SourceBinding{
			URI:        "s3://lynxdb-bench/otel/block.parquet",
			Size:       rawPayloadBytes / 2, // representative ~2x Zstd Parquet size
			ETag:       "bench-etag",
			SchemaHash: 0x12345678,
		},
	}

	b.SetBytes(rawPayloadBytes)
	b.ReportAllocs()
	for b.Loop() {
		w, err := NewWriter(io.Discard, cols, opts)
		if err != nil {
			b.Fatal(err)
		}
		if err := w.AddVBlock(vb); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLxIdxPruneAndResolvePages(b *testing.B) {
	// Build an uncompressed-WORD_DIRS direct sidecar with FlagRowSpanPrev pages
	// to benchmark the steady-state zero-alloc hot path:
	// filter stripe probe + WordDir lookup + PageDir binary search + FlagRowSpanPrev expansion.
	cols := []ColumnDesc{
		{Path: "service", Kind: vec.KindString, LeafColIdx: 0},
		{Path: "body", Kind: vec.KindString, LeafColIdx: 1},
		{Path: "status", Kind: vec.KindInt, LeafColIdx: 2},
	}
	src := SourceBinding{URI: "s3://bench/hot.parquet", Size: 8 << 20, ETag: "hot-1"}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, cols, WriterOptions{Source: src})
	if err != nil {
		b.Fatal(err)
	}

	const rowsPerVB = 2048
	const numVB = 4
	// Build PageDir with FlagRowSpanPrev boundary pages across 3 leaf columns.
	for leaf := range uint32(3) {
		var pages []PageLocation
		off := uint64(4096 + leaf*1_000_000)
		for p := range uint32(64) {
			flags := uint8(0)
			firstRow := p * 128
			if p > 0 && p%4 == 0 {
				flags = FlagRowSpanPrev
				firstRow-- // row spans from previous page
			}
			pages = append(pages, PageLocation{
				ByteOffset:     off,
				FirstRowInRG:   firstRow,
				TotalPageBytes: 4096,
				NumRows:        128,
				Flags:          flags,
			})
			off += 4096
		}
		if err := w.AddPageDir(PageDirEntry{
			RowGroupIdx:      0,
			LeafColIdx:       leaf,
			DictPageOff:      1024,
			DictPageLen:      256,
			CompressionCodec: 6,
			PageVersion:      1,
			Pages:            pages,
		}); err != nil {
			b.Fatal(err)
		}
	}

	for vb := range numVB {
		svcs := make([][]byte, rowsPerVB)
		bodies := make([][]byte, rowsPerVB)
		stats := make([]int64, rowsPerVB)
		for r := range rowsPerVB {
			svcs[r] = []byte("checkout")
			if vb == 1 && r%64 == 0 {
				bodies[r] = fmt.Appendf(nil, "needleerrortoken shard_%02d payload_padding_for_own_filter_threshold", r%4)
			} else {
				bodies[r] = fmt.Appendf(nil, "normal_log_entry_%02d payload_padding_for_own_filter_threshold", r%8)
			}
			stats[r] = 200
		}
		if err := w.AddVBlock(VBlockInput{
			RowGroupIdx:   0,
			RGRowOffset:   uint32(vb * rowsPerVB),
			FileRowOffset: uint64(vb * rowsPerVB),
			Rows:          rowsPerVB,
			Columns: []VBlockColumn{
				{ColID: 0, Strings: svcs},
				{ColID: 1, Strings: bodies},
				{ColID: 2, Ints: stats},
			},
		}); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}

	ix, err := Open(context.Background(), newDirectMemSource(buf.Bytes()), src, 0, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer ix.Close()

	ctx := context.Background()
	probe := part.FilterProbe{Hashes: tokenfilter.AppendHashes(nil, []byte("needleerrortoken"))}
	targetWord := []byte("needleerrortoken")
	leafCols := []uint32{0, 1, 2}

	// Pre-allocate caller scratch slices once outside the timed loop.
	matchedBlocks := make([]int, 0, numVB)
	var wi part.WordIndex
	dirScratch := make([]byte, 0, 16<<10)
	localRows := make([]uint16, 0, 64)
	dstSpans := make([]PageSpan, 0, 4)
	dstPages := make([]PageLocation, 0, 64)

	// Warm WordIndex internal scratch once.
	var has bool
	has, _, err = ix.WordDirInto(ctx, 1, 1, &wi, dirScratch)
	if err != nil || !has {
		b.Fatalf("warm WordDirInto: has=%v err=%v", has, err)
	}
	wIdx, ok := wi.Find(targetWord)
	if !ok {
		b.Fatal("warm word missing")
	}
	localRows, err = ix.WordLists(ctx, 1, 1, &wi, wIdx, localRows[:0])
	if err != nil || len(localRows) == 0 {
		b.Fatalf("warm WordLists: %v %d", err, len(localRows))
	}

	b.Run("FullPipeline", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			matchedBlocks, err = ix.PruneBlocksInColumn(ctx, 1, vec.KindString, probe, 1, 0, matchedBlocks[:0])
			if err != nil || len(matchedBlocks) != 1 {
				b.Fatalf("PruneBlocks: %v %v", matchedBlocks, err)
			}
			wIdx, ok = wi.Find(targetWord)
			if !ok {
				b.Fatal("Find failed")
			}
			localRows, err = ix.WordLists(ctx, matchedBlocks[0], 1, &wi, wIdx, localRows[:0])
			if err != nil || len(localRows) == 0 {
				b.Fatalf("WordLists: %v", err)
			}
			dstSpans, dstPages, err = ix.ResolvePagesInto(matchedBlocks[0], localRows, leafCols, dstSpans, dstPages)
			if err != nil || len(dstSpans) != 3 {
				b.Fatalf("ResolvePagesInto: %v %d", err, len(dstSpans))
			}
		}
	})

	b.Run("ResolvePagesInto", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			dstSpans, dstPages, err = ix.ResolvePagesInto(1, localRows, leafCols, dstSpans, dstPages)
			if err != nil || len(dstSpans) != 3 {
				b.Fatalf("ResolvePagesInto: %v %d", err, len(dstSpans))
			}
		}
	})
}
