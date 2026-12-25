package part

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildBlobBenchPart(b *testing.B, rows, payloadSize int, blobTier, sidecar bool) (rawPart []byte, sidecarSrc *MemoryBlobSidecarSource, coldOff, coldLen uint64) {
	b.Helper()
	batch := shred.NewBatch(shred.Options{})
	for i := range rows {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		p := makePromptPayload(i, payloadSize)
		doc := fmt.Sprintf(`{"model":"gpt-4o-%d","tokens":%d,"trace_id":"tr-%06d","prompt":%q}`, i%4, 100+i%500, i, p)
		if err := batch.AddJSON([]byte(doc), ts); err != nil {
			b.Fatal(err)
		}
	}
	var buf bytes.Buffer
	var sink MemoryBlobSidecarSink
	opts := Options{
		Codec:    CodecZstd,
		BlobTier: blobTier,
	}
	if sidecar {
		opts.BlobSidecarBytes = 1
		opts.BlobSidecar = &sink
	}
	w := NewWriter(&buf, opts)
	if err := w.WriteBatch(batch); err != nil {
		b.Fatal(err)
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	rawPart = buf.Bytes()
	if sidecar {
		sidecarSrc = sink.Source()
	} else if blobTier {
		p, err := Open(rawPart)
		if err != nil {
			b.Fatal(err)
		}
		coldOff, coldLen, _ = p.ColdBlobRange()
		p.Close()
	}

	return rawPart, sidecarSrc, coldOff, coldLen
}

func BenchmarkBlobFrameTableFindFrame(b *testing.B) {
	for _, nFrames := range []int{64, 512, 4096} {
		b.Run(fmt.Sprintf("frames=%d", nFrames), func(b *testing.B) {
			tbl := BlobFrameTable{
				FrameFirstVal: make([]uint32, nFrames),
			}
			for i := range nFrames {
				tbl.FrameFirstVal[i] = uint32(i * 4)
			}
			var sink int
			i := uint32(0)
			mask := uint32(nFrames*4 - 1)
			for b.Loop() {
				sink += tbl.FindFrame(i & mask)
				i += 7
			}
			_ = sink
		})
	}
}

func BenchmarkBlobFrameTableParse(b *testing.B) {
	for _, rows := range []int{64, 512} {
		b.Run(fmt.Sprintf("frames=%d", rows), func(b *testing.B) {
			rawPart, _, _, _ := buildBlobBenchPart(b, rows, 64<<10, true, false)
			p, err := Open(rawPart)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var blk Block
			if err := p.OpenBlock(0, &blk); err != nil {
				b.Fatal(err)
			}
			defer blk.Release()
			pid, _ := p.PathID("prompt")
			ref, _ := blk.Column(pid, vec.KindString)
			chunk := blk.data[ref.off : ref.off+ref.length]
			hdr, afterHdr, err := parseBlobChunkHeader(chunk)
			if err != nil {
				b.Fatal(err)
			}
			var zbuf []byte
			var tbl BlobFrameTable
			b.ReportAllocs()
			for b.Loop() {
				if err := parseBlobFrameTable(afterHdr, hdr.FrameCount, hdr.BlobLen, ref.Count, &zbuf, &tbl); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBlobExtractFrameValues(b *testing.B) {
	for _, tc := range []struct {
		name      string
		rows      int
		payloadSz int
		pick      []uint32
	}{
		{"single_row_64KiB", 1, 64 << 10, []uint32{0}},
		{"packed_16rows_4KiB_pick1", 16, 4 << 10, []uint32{11}},
		{"packed_16rows_4KiB_pick4", 16, 4 << 10, []uint32{1, 5, 10, 15}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			batch := shred.NewBatch(shred.Options{})
			for i := range tc.rows {
				doc := fmt.Sprintf(`{"prompt":%q}`, makePromptPayload(i, tc.payloadSz))
				if err := batch.AddJSON([]byte(doc), int64(i+1)*1000); err != nil {
					b.Fatal(err)
				}
			}
			var promptCol *shred.Column
			for _, col := range batch.Columns() {
				if col.Path == "prompt" {
					promptCol = col
					break
				}
			}
			frameRaw := encodeBlobFrame(nil, promptCol, 0, tc.rows)
			var dst vec.Column
			var scratch []uint32
			b.ReportAllocs()
			for b.Loop() {
				dst.Data = dst.Data[:0]
				dst.Offsets = append(dst.Offsets[:0], 0)
				if err := extractBlobFrameValues(frameRaw, tc.rows, tc.pick, &dst, &scratch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBlobSingleSpanLookup(b *testing.B) {
	const rows = 512
	const payloadSize = 64 << 10
	for _, tc := range []struct {
		name     string
		blobTier bool
		sidecar  bool
		remote   bool
	}{
		{"flagPaged_local", false, false, false},
		{"flagBlob_inline_local", true, false, false},
		{"flagBlob_sidecar_local", true, true, false},
		{"flagPaged_remote", false, false, true},
		{"flagBlob_inline_remote", true, false, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rawPart, sideSrc, coldOff, coldLen := buildBlobBenchPart(b, rows, payloadSize, tc.blobTier, tc.sidecar)
			var (
				p   *Part
				src *countingBlobSource
				err error
			)
			if tc.remote {
				lp, lerr := Open(rawPart)
				if lerr != nil {
					b.Fatal(lerr)
				}
				hint := lp.TailHint()
				lp.Close()
				src = newCountingBlobSource("bench/part", rawPart, coldOff, coldLen)
				p, err = OpenSource(context.Background(), src, hint)
				if err != nil {
					b.Fatal(err)
				}
			} else {
				p, err = Open(rawPart)
				if err != nil {
					b.Fatal(err)
				}
				if sideSrc != nil {
					p.SetBlobSource(sideSrc)
				}
			}
			defer p.Close()

			var blk Block
			pid, _ := p.PathID("prompt")
			var out vec.Column
			target := []uint32{321}

			if tc.remote {
				b.ReportAllocs()
				iters := 0
				for b.Loop() {
					if err := p.OpenBlock(0, &blk); err != nil {
						b.Fatal(err)
					}
					ref, _ := blk.Column(pid, vec.KindString)
					if err := blk.DecodeRows(ref, target, &out); err != nil {
						b.Fatal(err)
					}
					blk.Release()
					iters++
				}
				if iters > 0 {
					b.ReportMetric(float64(src.hotBytes.Load()+src.coldBytes.Load())/float64(iters), "io-B/op")
					b.ReportMetric(float64(src.coldBytes.Load())/float64(iters), "cold-B/op")
					b.ReportMetric(float64(src.hotGets.Load()+src.coldGets.Load())/float64(iters), "gets/op")
				}
				return
			}

			if err := p.OpenBlock(0, &blk); err != nil {
				b.Fatal(err)
			}
			defer blk.Release()
			ref, _ := blk.Column(pid, vec.KindString)

			// Warm CRC sound bitsets once before timed loop for local mode.
			if err := blk.DecodeRows(ref, target, &out); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := blk.DecodeRows(ref, target, &out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBlobBatchRows(b *testing.B) {
	const rows = 512
	const payloadSize = 64 << 10
	pick := make([]uint32, 32)
	for i := range pick {
		pick[i] = uint32(i*15 + 3)
	}
	for _, tc := range []struct {
		name     string
		blobTier bool
	}{
		{"flagPaged_local", false},
		{"flagBlob_inline_local", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rawPart, _, _, _ := buildBlobBenchPart(b, rows, payloadSize, tc.blobTier, false)
			p, err := Open(rawPart)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()
			var blk Block
			if err := p.OpenBlock(0, &blk); err != nil {
				b.Fatal(err)
			}
			defer blk.Release()
			pid, _ := p.PathID("prompt")
			ref, _ := blk.Column(pid, vec.KindString)
			var out vec.Column
			if err := blk.DecodeRows(ref, pick, &out); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := blk.DecodeRows(ref, pick, &out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBlobAnalyticalScan(b *testing.B) {
	const rows = 512
	const payloadSize = 64 << 10
	for _, tc := range []struct {
		name     string
		blobTier bool
	}{
		{"flagPaged_remote", false},
		{"flagBlob_inline_remote", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			rawPart, _, coldOff, coldLen := buildBlobBenchPart(b, rows, payloadSize, tc.blobTier, false)
			lp, err := Open(rawPart)
			if err != nil {
				b.Fatal(err)
			}
			hint := lp.TailHint()
			lp.Close()
			src := newCountingBlobSource("bench/t4", rawPart, coldOff, coldLen)
			p, err := OpenSource(context.Background(), src, hint)
			if err != nil {
				b.Fatal(err)
			}
			defer p.Close()

			modelID, _ := p.PathID("model")
			tokensID, _ := p.PathID("tokens")
			var blk Block
			var col vec.Column
			src.resetCounters()
			b.ReportAllocs()
			iters := 0
			for b.Loop() {
				if err := p.OpenBlock(0, &blk); err != nil {
					b.Fatal(err)
				}
				mRef, _ := blk.Column(modelID, vec.KindString)
				tRef, _ := blk.Column(tokensID, vec.KindInt)
				if err := blk.Decode(mRef, &col); err != nil {
					b.Fatal(err)
				}
				if err := blk.Decode(tRef, &col); err != nil {
					b.Fatal(err)
				}
				blk.Release()
				iters++
			}
			if iters > 0 {
				b.ReportMetric(float64(src.hotBytes.Load()+src.coldBytes.Load())/float64(iters), "io-B/op")
				b.ReportMetric(float64(src.coldBytes.Load())/float64(iters), "cold-B/op")
			}
		})
	}
}

func BenchmarkBlobWriterEncode(b *testing.B) {
	batch := shred.NewBatch(shred.Options{})
	for i := range 128 {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		p := makePromptPayload(i, 32<<10)
		doc := fmt.Sprintf(`{"model":"gpt-4o","tokens":%d,"prompt":%q}`, 100+i, p)
		if err := batch.AddJSON([]byte(doc), ts); err != nil {
			b.Fatal(err)
		}
	}
	for _, blobTier := range []bool{false, true} {
		name := "flagPaged"
		if blobTier {
			name = "flagBlob"
		}
		b.Run(name, func(b *testing.B) {
			var buf bytes.Buffer
			b.ReportAllocs()
			for b.Loop() {
				buf.Reset()
				w := NewWriter(&buf, Options{Codec: CodecZstd, BlobTier: blobTier})
				if err := w.WriteBatch(batch); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkBlobMergePassthrough(b *testing.B) {
	makePart := func(offset int) *Part {
		batch := shred.NewBatch(shred.Options{})
		for i := range 64 {
			row := offset + i
			ts := int64(1_700_000_000_000_000_000) + int64(row)*1_000_000
			p := makePromptPayload(row, 32<<10)
			doc := fmt.Sprintf(`{"svc":"s%d","prompt":%q}`, row/32, p)
			if err := batch.AddJSON([]byte(doc), ts); err != nil {
				b.Fatal(err)
			}
		}
		batch.SortBy([]string{"svc"})
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"svc"}, BlobTier: true})
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			b.Fatal(err)
		}
		return p
	}
	p1 := makePart(0)
	defer p1.Close()
	p2 := makePart(100)
	defer p2.Close()

	for _, tc := range []struct {
		name     string
		blobTier bool
	}{
		{"reencode_to_paged", false},
		{"passthrough_blob", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var buf bytes.Buffer
			b.ReportAllocs()
			for b.Loop() {
				buf.Reset()
				mw := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"svc"}, BlobTier: tc.blobTier})
				if err := Merge(mw, []*Part{p1, p2}, 64); err != nil {
					b.Fatal(err)
				}
				if err := mw.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
