package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// countingBlobSource tracks every PinRange / PrefetchRanges call split by
// [HOT REGION] vs [COLD REGION] and PriorityClass, and optionally simulates
// a single cached range corruption for RangeInvalidator testing.
type countingBlobSource struct {
	id   PartID
	data []byte

	coldOff uint64
	coldLen uint64

	hotGets    atomic.Int64
	hotBytes   atomic.Int64
	coldGets   atomic.Int64
	coldBytes  atomic.Int64
	blobClass  atomic.Int64
	prefetches atomic.Int64

	corruptOnceOff int64
	corruptOnceLen int64
	corruptedOnce  atomic.Bool
	invalidations  atomic.Int64
}

var (
	_ PartSource       = (*countingBlobSource)(nil)
	_ ClassPartSource  = (*countingBlobSource)(nil)
	_ RangeInvalidator = (*countingBlobSource)(nil)
)

func newCountingBlobSource(key string, data []byte, coldOff, coldLen uint64) *countingBlobSource {
	return &countingBlobSource{
		id:      PartID{Key: key, Size: int64(len(data))},
		data:    data,
		coldOff: coldOff,
		coldLen: coldLen,
	}
}

func (s *countingBlobSource) ID() PartID   { return s.id }
func (s *countingBlobSource) Size() int64  { return int64(len(s.data)) }
func (s *countingBlobSource) Close() error { return nil }
func (s *countingBlobSource) IOPolicy() IOPolicy {
	return IOPolicy{
		CoalesceGap:     256 << 10,
		MinReadSize:     64 << 10,
		MaxReadSize:     4 << 20,
		SkipHeaderCheck: true,
	}
}

func (s *countingBlobSource) overlapsCold(off, length int64) bool {
	if s.coldLen == 0 {
		return false
	}
	rStart := uint64(off)
	rEnd := uint64(off + length)
	cStart := s.coldOff
	cEnd := s.coldOff + s.coldLen

	return rStart < cEnd && cStart < rEnd
}

func (s *countingBlobSource) PinRange(ctx context.Context, off, length int64) (SectionView, error) {
	return s.PinSectionClass(ctx, off, length, objstore.ClassColumnar)
}

func (s *countingBlobSource) PinSectionClass(ctx context.Context, off, length int64, class objstore.PriorityClass) (SectionView, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, err
		}
	}
	if off < 0 || length < 0 || off+length > int64(len(s.data)) {
		return SectionView{}, ErrCorrupt
	}
	if s.overlapsCold(off, length) {
		s.coldGets.Add(1)
		s.coldBytes.Add(length)
	} else {
		s.hotGets.Add(1)
		s.hotBytes.Add(length)
	}
	if class == objstore.ClassTextBlob {
		s.blobClass.Add(1)
	}
	out := make([]byte, length)
	copy(out, s.data[off:off+length])
	if s.corruptOnceLen > 0 && off == s.corruptOnceOff && length == s.corruptOnceLen && s.corruptedOnce.CompareAndSwap(false, true) {
		out[0] ^= 0xFF
	}

	return SectionView{Data: out}, nil
}

func (s *countingBlobSource) PinTail(ctx context.Context, hint TailHint) (SectionView, int64, int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return SectionView{}, 0, 0, err
		}
	}
	total := int64(len(s.data))
	off := max(int64(0), total-defaultSpeculativeTailBytes)
	if hint.HotTailOff > 0 && hint.HotTailOff < total {
		off = hint.HotTailOff
	} else if hint.FooterOff > 0 && hint.FooterOff < total {
		off = hint.FooterOff
	}
	view, err := s.PinSectionClass(ctx, off, total-off, objstore.ClassMetadata)

	return view, off, total, err
}

func (s *countingBlobSource) PrefetchRanges(_ context.Context, ranges []ByteRange) {
	if len(ranges) > 0 {
		s.prefetches.Add(1)
	}
}

func (s *countingBlobSource) PrefetchSectionClass(_ context.Context, ranges []ByteRange, class objstore.PriorityClass) {
	if len(ranges) > 0 {
		s.prefetches.Add(1)
		if class == objstore.ClassTextBlob {
			s.blobClass.Add(1)
		}
	}
}

func (s *countingBlobSource) InvalidateRange(_, _ int64) {
	s.invalidations.Add(1)
}

func (s *countingBlobSource) resetCounters() {
	s.hotGets.Store(0)
	s.hotBytes.Store(0)
	s.coldGets.Store(0)
	s.coldBytes.Store(0)
	s.blobClass.Store(0)
	s.prefetches.Store(0)
}

func makePromptPayload(row, size int) string {
	var b strings.Builder
	b.Grow(size)
	fmt.Fprintf(&b, "row_%06d marker_token_%d ", row, row%97)
	if row%13 == 0 {
		b.WriteString("RateLimitError upstream_503 ")
	}
	chunk := fmt.Sprintf("prompt_segment_%d_context_payload_for_llm_turn_history ", row%31)
	for b.Len() < size {
		b.WriteString(chunk)
	}

	return b.String()[:size]
}

func buildBlobTestBatch(t testing.TB, rows int, sizes []int, sparseEvery int) (*shred.Batch, []string, []bool) {
	t.Helper()
	b := shred.NewBatch(shred.Options{})
	prompts := make([]string, rows)
	present := make([]bool, rows)
	for i := range rows {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		model := fmt.Sprintf("gpt-4o-%d", i%4)
		tokens := int64(100 + (i % 500))
		if sparseEvery > 0 && i%sparseEvery == 0 {
			doc := fmt.Sprintf(`{"model":%q,"tokens":%d,"trace_id":"tr-%06d"}`, model, tokens, i)
			if err := b.AddJSON([]byte(doc), ts); err != nil {
				t.Fatal(err)
			}
			continue
		}
		sz := sizes[i%len(sizes)]
		p := makePromptPayload(i, sz)
		prompts[i] = p
		present[i] = true
		doc := fmt.Sprintf(`{"model":%q,"tokens":%d,"trace_id":"tr-%06d","prompt":%q,"payload":{"nested":"val_%d","body":%q}}`,
			model, tokens, i, p, i, p[:min(len(p), 512)])
		if err := b.AddJSON([]byte(doc), ts); err != nil {
			t.Fatal(err)
		}
	}

	return b, prompts, present
}

func TestBlobTierRoundTripCodecsAndUsage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		codec       Codec
		sparseEvery int
		sidecar     bool
	}{
		{"zstd_dense_inline", CodecZstd, 0, false},
		{"lz4_dense_inline", CodecLZ4, 0, false},
		{"none_dense_inline", CodecNone, 0, false},
		{"zstd_sparse_inline", CodecZstd, 3, false},
		{"lz4_sparse_sidecar", CodecLZ4, 5, true},
		{"zstd_dense_sidecar", CodecZstd, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Mix 1 KiB, 16 KiB, 48 KiB (dedicated 1-row frame), and 256 KiB rows.
			sizes := []int{1 << 10, 16 << 10, 48 << 10, 256 << 10}
			batch, prompts, present := buildBlobTestBatch(t, 120, sizes, tc.sparseEvery)

			var buf bytes.Buffer
			var sink MemoryBlobSidecarSink
			opts := Options{
				Codec:    tc.codec,
				BlobTier: true,
			}
			if tc.sidecar {
				opts.BlobSidecarBytes = 1 // force external .lxblob sidecar
				opts.BlobSidecar = &sink
			}
			w := NewWriter(&buf, opts)
			if err := w.WriteBatch(batch); err != nil {
				t.Fatalf("WriteBatch: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			rawPart := buf.Bytes()
			p, err := Open(rawPart)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer p.Close()
			if !p.HasBlobTier() {
				t.Fatal("expected HasBlobTier() == true")
			}
			if tc.sidecar {
				if !p.HasBlobSidecar() {
					t.Fatal("expected HasBlobSidecar() == true")
				}
				if _, _, ok := p.ColdBlobRange(); ok {
					t.Fatal("expected no inline ColdBlobRange when sidecar is used")
				}
				p.SetBlobSource(sink.Source())
			} else {
				if p.HasBlobSidecar() {
					t.Fatal("expected HasBlobSidecar() == false")
				}
				off, length, ok := p.ColdBlobRange()
				if !ok || off < headerSize || length == 0 {
					t.Fatalf("invalid ColdBlobRange: off=%d len=%d ok=%v", off, length, ok)
				}
			}

			// Verify 100% AddUsage accounting.
			var u Usage
			if err := p.AddUsage(&u, func(string) bool { return true }); err != nil {
				t.Fatalf("AddUsage: %v", err)
			}
			var accounted int64
			for _, v := range u.Regions {
				accounted += v
			}
			for _, cu := range u.Columns {
				accounted += cu.ChunkBytes + cu.DirectoryBytes + cu.FilterBytes
				if cu.Dictionary != nil {
					accounted += cu.Dictionary.Bytes
				}
			}
			if accounted != int64(p.Size()) {
				t.Fatalf("AddUsage accounted=%d != part.Size=%d", accounted, p.Size())
			}

			// Verify prompt column promoted to flagBlob and stays indexed in [HOT REGION].
			pid, ok := p.PathID("prompt")
			if !ok {
				t.Fatal("missing prompt path")
			}
			var blk Block
			if err := p.OpenBlock(0, &blk); err != nil {
				t.Fatalf("OpenBlock: %v", err)
			}
			defer blk.Release()
			ref, ok := blk.Column(pid, vec.KindString)
			if !ok || !ref.Blob() || ref.Paged() {
				t.Fatalf("prompt ref: ok=%v blob=%v paged=%v", ok, ref != nil && ref.Blob(), ref != nil && ref.Paged())
			}
			if ref.index == 0 {
				t.Fatal("expected flagBlob column to retain WordIndex in [HOT REGION]")
			}

			// 1. Full Decode parity.
			var full vec.Column
			if err := blk.Decode(ref, &full); err != nil {
				t.Fatalf("Decode: %v", err)
			}
			for r := range prompts {
				if full.IsValid(r) != present[r] {
					t.Fatalf("row %d valid=%v want %v", r, full.IsValid(r), present[r])
				}
				if present[r] && string(full.Bytes(r)) != prompts[r] {
					t.Fatalf("row %d mismatch (len got=%d want=%d)", r, len(full.Bytes(r)), len(prompts[r]))
				}
			}

			// 2. ReadBlobRows / DecodeRows parity (unsorted, with duplicates & absent rows).
			pickRows := []uint32{119, 0, 5, 5, 37, 64, 13, 100}
			var picked vec.Column
			if err := blk.DecodeRows(ref, pickRows, &picked); err != nil {
				t.Fatalf("DecodeRows: %v", err)
			}
			for _, r := range pickRows {
				ri := int(r)
				if picked.IsValid(ri) != present[ri] {
					t.Fatalf("picked row %d valid=%v want %v", ri, picked.IsValid(ri), present[ri])
				}
				if present[ri] && string(picked.Bytes(ri)) != prompts[ri] {
					t.Fatalf("picked row %d value mismatch", ri)
				}
			}

			// 3. BlobTextOf parity on ascending present rows.
			var presentIDs []uint32
			for _, r := range []uint32{1, 13, 37, 64, 101, 118} {
				if present[r] {
					presentIDs = append(presentIDs, r)
				}
			}
			var txt vec.Column
			read, frames, err := blk.BlobTextOf(ref, presentIDs, &txt)
			if err != nil {
				t.Fatalf("BlobTextOf: %v", err)
			}
			if read == 0 || frames == 0 || read > frames {
				t.Fatalf("BlobTextOf read=%d frames=%d", read, frames)
			}
			for k, r := range presentIDs {
				if got := string(txt.Data[txt.Offsets[k]:txt.Offsets[k+1]]); got != prompts[r] {
					t.Fatalf("BlobTextOf k=%d row=%d mismatch", k, r)
				}
			}

			// 4. Recheck clears lazy blobSound bitsets without panics.
			p.Recheck()
			if err := blk.ReadBlobRows(ref, []uint32{presentIDs[0]}, &picked); err != nil {
				t.Fatalf("ReadBlobRows after Recheck: %v", err)
			}
		})
	}
}

func TestBlobTierLargeFrameCountAndSingleSpanS3Math(t *testing.T) {
	t.Parallel()
	// 16,384-row block with 16 KiB prompts (actually 512 rows of 64 KiB = 32 MiB raw,
	// producing 512 dedicated 1-row frames, breaking maxPages = 64 by 8x!).
	const rows = 512
	b := shred.NewBatch(shred.Options{})
	prompts := make([]string, rows)
	for i := range rows {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		p := makePromptPayload(i, 64<<10)
		prompts[i] = p
		doc := fmt.Sprintf(`{"model":"claude-4","tokens":%d,"prompt":%q}`, 500+i, p)
		if err := b.AddJSON([]byte(doc), ts); err != nil {
			t.Fatal(err)
		}
	}

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{BlobTier: true})
	if err := w.WriteBatch(b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rawPart := buf.Bytes()
	lp, err := Open(rawPart)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	coldOff, coldLen, ok := lp.ColdBlobRange()
	if !ok {
		t.Fatal("expected inline ColdBlobRange")
	}
	hint := lp.TailHint()
	lp.Close()

	src := newCountingBlobSource("parts/t2.part", rawPart, coldOff, coldLen)
	rp, err := OpenSource(context.Background(), src, hint)
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer rp.Close()

	// T4 Analytical scan: decode ONLY scalar columns (model, tokens) -> 0 bytes from [COLD REGION]!
	src.resetCounters()
	var blk Block
	if err := rp.OpenBlock(0, &blk); err != nil {
		t.Fatalf("OpenBlock: %v", err)
	}
	modelID, _ := rp.PathID("model")
	tokensID, _ := rp.PathID("tokens")
	mRef, _ := blk.Column(modelID, vec.KindString)
	tRef, _ := blk.Column(tokensID, vec.KindInt)
	var col vec.Column
	if err := blk.Decode(mRef, &col); err != nil {
		t.Fatalf("Decode model: %v", err)
	}
	if err := blk.Decode(tRef, &col); err != nil {
		t.Fatalf("Decode tokens: %v", err)
	}
	if src.coldGets.Load() != 0 || src.coldBytes.Load() != 0 {
		t.Fatalf("T4 analytical scan touched [COLD REGION]: gets=%d bytes=%d, want 0", src.coldGets.Load(), src.coldBytes.Load())
	}

	// T2 Single-span 64 KiB prompt point lookup: <= 2 GETs total (1 HOT + 1 COLD) and <= 128 KiB cold bytes!
	blk.Release()
	if err := rp.OpenBlock(0, &blk); err != nil {
		t.Fatalf("OpenBlock T2: %v", err)
	}
	defer blk.Release()
	src.resetCounters()
	promptID, _ := rp.PathID("prompt")
	pRef, ok := blk.Column(promptID, vec.KindString)
	if !ok || !pRef.Blob() {
		t.Fatal("expected prompt flagBlob column")
	}
	var out vec.Column
	if err := blk.ReadBlobRows(pRef, []uint32{321}, &out); err != nil {
		t.Fatalf("ReadBlobRows(321): %v", err)
	}
	if got := string(out.Bytes(321)); got != prompts[321] {
		t.Fatalf("T2 prompt mismatch: got len %d want %d", len(got), len(prompts[321]))
	}
	hotGets, coldGets, coldBytes := src.hotGets.Load(), src.coldGets.Load(), src.coldBytes.Load()
	if hotGets+coldGets > 2 {
		t.Fatalf("T2 GET budget exceeded: hotGets=%d coldGets=%d (total %d > 2)", hotGets, coldGets, hotGets+coldGets)
	}
	if coldGets != 1 {
		t.Fatalf("T2 coldGets=%d, want 1", coldGets)
	}
	if coldBytes > 128<<10 {
		t.Fatalf("T2 coldBytes=%d > 128 KiB", coldBytes)
	}
	if src.blobClass.Load() == 0 {
		t.Fatal("expected cold read tagged with objstore.ClassTextBlob")
	}

	// Verify frame count == 512 (> 64, exercising compressed BlobFrameTable).
	var txt vec.Column
	read, frames, err := blk.BlobTextOf(pRef, []uint32{10, 200, 511}, &txt)
	if err != nil {
		t.Fatalf("BlobTextOf: %v", err)
	}
	if frames != rows || read != 3 {
		t.Fatalf("frames=%d want %d, read=%d want 3", frames, rows, read)
	}
	if src.prefetches.Load() == 0 {
		t.Fatal("expected multi-frame batch read to issue coalesced PrefetchRanges")
	}
}

func TestBlobTierRangeInvalidatorRetryAndBudget(t *testing.T) {
	t.Parallel()
	b, prompts, _ := buildBlobTestBatch(t, 16, []int{2 << 20}, 0) // 2 MiB rows (> 1 MiB budget threshold)

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{BlobTier: true})
	if err := w.WriteBatch(b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rawPart := buf.Bytes()
	lp, err := Open(rawPart)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	coldOff, coldLen, _ := lp.ColdBlobRange()
	hint := lp.TailHint()
	var lb Block
	if err := lp.OpenBlock(0, &lb); err != nil {
		t.Fatal(err)
	}
	pid, _ := lp.PathID("prompt")
	lref, _ := lb.Column(pid, vec.KindString)
	chunk := lb.data[lref.off : lref.off+lref.length]
	hdr, afterHdr, err := parseBlobChunkHeader(chunk)
	if err != nil {
		t.Fatal(err)
	}
	var tbl BlobFrameTable
	if err := parseBlobFrameTable(afterHdr, hdr.FrameCount, hdr.BlobLen, lref.Count, &lb.ownD.zbuf, &tbl); err != nil {
		t.Fatal(err)
	}
	frame0AbsOff := int64(coldOff + hdr.BlobOff + tbl.FrameOffs[0])
	frame0CompLen := int64(tbl.FrameCompLen[0])
	lb.Release()
	lp.Close()

	// 1. Corrupt first cold read once; RangeInvalidator must invalidate and recover cleanly.
	src := newCountingBlobSource("parts/retry.part", rawPart, coldOff, coldLen)
	src.corruptOnceOff = frame0AbsOff
	src.corruptOnceLen = frame0CompLen
	rp, err := OpenSource(context.Background(), src, hint)
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer rp.Close()

	var rb Block
	if err := rp.OpenBlock(0, &rb); err != nil {
		t.Fatal(err)
	}
	defer rb.Release()
	ref, _ := rb.Column(pid, vec.KindString)
	var out vec.Column
	if err := rb.ReadBlobRows(ref, []uint32{0}, &out); err != nil {
		t.Fatalf("ReadBlobRows should recover after 1 corrupt read: %v", err)
	}
	if string(out.Bytes(0)) != prompts[0] {
		t.Fatal("recovered value mismatch")
	}
	if src.invalidations.Load() != 1 {
		t.Fatalf("invalidations=%d, want 1", src.invalidations.Load())
	}

	// 2. Tiny mem.Budget (< 2 MiB) must reject > 1 MiB frame decompression with *mem.LimitError.
	rp.Recheck()
	tight := mem.NewBudget(512<<10, nil)
	rb.SetContext(mem.WithBudget(context.Background(), tight))
	var out2 vec.Column
	err = rb.ReadBlobRows(ref, []uint32{1}, &out2)
	var limitErr *mem.LimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("expected *mem.LimitError under tight budget, got %v", err)
	}
}

func TestBlobTierParallelEncodeAndMergePassthrough(t *testing.T) {
	t.Parallel()
	// Two heavy columns in a batch >= minParallelBlockBytes to exercise writeColumnsParallel.
	buildBatch := func(offset int) *shred.Batch {
		b := shred.NewBatch(shred.Options{})
		for i := range 48 {
			row := offset + i
			ts := int64(1_700_000_000_000_000_000) + int64(row)*1_000_000
			p1 := makePromptPayload(row, 16<<10)
			p2 := makePromptPayload(row+10000, 12<<10)
			doc := fmt.Sprintf(`{"svc":"s%d","prompt":%q,"completion":%q}`, row/16, p1, p2)
			if err := b.AddJSON([]byte(doc), ts); err != nil {
				t.Fatal(err)
			}
		}
		b.SortBy([]string{"svc"})

		return b
	}

	b1 := buildBatch(0)
	b2 := buildBatch(100)

	// Sequential vs parallel encode must produce byte-for-byte identical output.
	var seqBuf, parBuf bytes.Buffer
	seqW := NewWriter(&seqBuf, Options{Ordered: true, SortKey: []string{"svc"}, BlobTier: true})
	if err := seqW.WriteBatch(b1); err != nil {
		t.Fatal(err)
	}
	if err := seqW.Close(); err != nil {
		t.Fatal(err)
	}

	parW := NewWriter(&parBuf, Options{
		Ordered:     true,
		SortKey:     []string{"svc"},
		BlobTier:    true,
		AcquireCore: func() (func(), bool) { return func() {}, true },
	})
	if err := parW.WriteBatch(b1); err != nil {
		t.Fatal(err)
	}
	if err := parW.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(seqBuf.Bytes(), parBuf.Bytes()) {
		t.Fatal("parallel column encode differed from sequential encode on flagBlob batch")
	}

	// Build second part and merge both with copyBlock passthrough.
	var p2Buf bytes.Buffer
	w2 := NewWriter(&p2Buf, Options{Ordered: true, SortKey: []string{"svc"}, BlobTier: true})
	if err := w2.WriteBatch(b2); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}

	part1, err := Open(seqBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer part1.Close()
	part2, err := Open(p2Buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer part2.Close()

	// Merge with BlobTier enabled -> copyBlock passthrough (zero recompression).
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{Ordered: true, SortKey: []string{"svc"}, BlobTier: true})
	if err := Merge(mw, []*Part{part1, part2}, 48); err != nil {
		t.Fatalf("Merge(BlobTier=true): %v", err)
	}
	_, _, copied, _ := mw.Counts()
	if err := mw.Close(); err != nil {
		t.Fatalf("Merge Close: %v", err)
	}
	if copied == 0 {
		t.Fatal("expected copyBlock passthrough during merge of disjoint flagBlob parts")
	}
	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatalf("Open merged: %v", err)
	}
	defer mp.Close()
	if mp.Rows != part1.Rows+part2.Rows {
		t.Fatalf("merged rows=%d want %d", mp.Rows, part1.Rows+part2.Rows)
	}
	var mb Block
	promptID, _ := mp.PathID("prompt")
	for bi := range mp.NumBlocks() {
		if err := mp.OpenBlock(bi, &mb); err != nil {
			t.Fatal(err)
		}
		ref, ok := mb.Column(promptID, vec.KindString)
		if !ok || !ref.Blob() {
			t.Fatalf("merged block %d prompt not flagBlob", bi)
		}
		var col vec.Column
		if err := mb.Decode(ref, &col); err != nil {
			t.Fatalf("merged block %d Decode: %v", bi, err)
		}
		if col.Rows != 48 {
			t.Fatalf("merged block %d rows=%d want 48", bi, col.Rows)
		}
		mb.Release()
	}

	// Merge with BlobTier=false -> re-encodes back to inline flagPaged.
	var nonBlobBuf bytes.Buffer
	nbw := NewWriter(&nonBlobBuf, Options{Ordered: true, SortKey: []string{"svc"}, BlobTier: false})
	if err := Merge(nbw, []*Part{part1, part2}, 48); err != nil {
		t.Fatalf("Merge(BlobTier=false): %v", err)
	}
	if err := nbw.Close(); err != nil {
		t.Fatal(err)
	}
	nbp, err := Open(nonBlobBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer nbp.Close()
	if nbp.HasBlobTier() {
		t.Fatal("expected non-blob merge output to have HasBlobTier()==false")
	}
}

func TestBlobTierWriterSpillAndLocalSidecar(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	b, prompts, _ := buildBlobTestBatch(t, 64, []int{64 << 10}, 0) // 4 MiB raw

	sink := &LocalBlobSidecarSink{Dir: dir, Name: "0001.lxblob"}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{
		BlobTier:         true,
		BlobSpillDir:     dir,
		MergeBytes:       4 << 20, // spillLimit = 1 MiB -> forces spill file
		BlobSidecarBytes: 1,       // force .lxblob sidecar
		BlobSidecar:      sink,
	})
	if err := w.WriteBatch(b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify temp spill file was cleaned up and only 0001.lxblob remains.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if !slices.Equal(names, []string{"0001.lxblob"}) {
		t.Fatalf("unexpected files in spill/sidecar dir: %v", names)
	}

	// Open part and mmap local .lxblob sidecar.
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	refMeta, ok := p.BlobSidecar()
	if !ok || refMeta.Name != "0001.lxblob" || refMeta.Size != sink.Ref.Size {
		t.Fatalf("unexpected BlobSidecar meta: %+v ok=%v", refMeta, ok)
	}
	sidecarSrc, err := OpenLocalBlobSidecar(filepath.Join(dir, refMeta.Name), refMeta.Name)
	if err != nil {
		t.Fatal(err)
	}
	defer sidecarSrc.Close()
	p.SetBlobSource(sidecarSrc)

	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	defer blk.Release()
	pid, _ := p.PathID("prompt")
	ref, _ := blk.Column(pid, vec.KindString)
	var col vec.Column
	if err := blk.ReadBlobRows(ref, []uint32{0, 31, 63}, &col); err != nil {
		t.Fatal(err)
	}
	for _, r := range []int{0, 31, 63} {
		if string(col.Bytes(r)) != prompts[r] {
			t.Fatalf("row %d mismatch", r)
		}
	}
}

func TestBlobTierCorruptionChecks(t *testing.T) {
	t.Parallel()
	b, _, _ := buildBlobTestBatch(t, 16, []int{16 << 10}, 0)
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{BlobTier: true})
	if err := w.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	base := buf.Bytes()
	p, err := Open(base)
	if err != nil {
		t.Fatal(err)
	}
	coldOff, coldLen, _ := p.ColdBlobRange()
	p.Close()

	// Flip a byte inside [COLD REGION] -> reading frame must return ErrCorrupt.
	mut := bytes.Clone(base)
	mut[coldOff+coldLen/2] ^= 0x01
	mp, err := Open(mut)
	if err != nil {
		t.Fatalf("Open with corrupted cold frame should succeed lazily: %v", err)
	}
	defer mp.Close()
	var blk Block
	if err := mp.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	defer blk.Release()
	pid, _ := mp.PathID("prompt")
	ref, _ := blk.Column(pid, vec.KindString)
	var col vec.Column
	if err := blk.Decode(ref, &col); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Decode corrupted cold frame: got %v, want ErrCorrupt", err)
	}
}

func TestBlobTierVariantAndSidecarPassthrough(t *testing.T) {
	t.Parallel()
	// Use a batch with a mixed-type array field (which shreds to KindVariant)
	// whose values exceed DefaultBlobMinAvgBytes, plus a large string field.
	b := shred.NewBatch(shred.Options{})
	var want []string
	for i := range 24 {
		ts := int64(1_700_000_000_000_000_000) + int64(i)*1_000_000
		p := makePromptPayload(i, 12<<10)
		want = append(want, p)
		// Array of heterogeneous objects/scalars forces KindVariant for "messages".
		doc := fmt.Sprintf(`{"svc":"s%d","messages":[{"role":"user","text":%q},%d]}`, i/12, p, i)
		if err := b.AddJSON([]byte(doc), ts); err != nil {
			t.Fatal(err)
		}
	}
	b.SortBy([]string{"svc"})

	var sink MemoryBlobSidecarSink
	var partBuf bytes.Buffer
	w := NewWriter(&partBuf, Options{
		Ordered:          true,
		SortKey:          []string{"svc"},
		BlobTier:         true,
		BlobSidecarBytes: 1,
		BlobSidecar:      &sink,
	})
	if err := w.WriteBatch(b); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	p, err := Open(partBuf.Bytes())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer p.Close()
	sideRef, ok := p.BlobSidecar()
	if !ok {
		t.Fatal("expected external .lxblob sidecar")
	}
	p.SetBlobSource(sink.Source())

	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	msgID, ok := p.PathID("messages")
	if !ok {
		t.Fatal("missing messages path")
	}
	vRef, ok := blk.Column(msgID, vec.KindVariant)
	if !ok || !vRef.Blob() {
		t.Fatalf("messages variant column: ok=%v blob=%v", ok, vRef != nil && vRef.Blob())
	}
	var full vec.Column
	if err := blk.Decode(vRef, &full); err != nil {
		t.Fatalf("Decode variant blob: %v", err)
	}
	var picked vec.Column
	if err := blk.ReadBlobRows(vRef, []uint32{0, 11, 23}, &picked); err != nil {
		t.Fatalf("ReadBlobRows variant blob: %v", err)
	}
	for _, r := range []int{0, 11, 23} {
		if !bytes.Equal(picked.Bytes(r), full.Bytes(r)) {
			t.Fatalf("variant row %d mismatch", r)
		}
		if !bytes.Contains(picked.Bytes(r), []byte(want[r][:64])) {
			t.Fatalf("variant row %d missing expected payload prefix", r)
		}
	}
	blk.Release()

	// Merge using PassthroughSidecar -> retains the same immutable .lxblob
	// sidecar reference without copying or recompressing cold frames.
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{
		Ordered:            true,
		SortKey:            []string{"svc"},
		BlobTier:           true,
		PassthroughSidecar: &sideRef,
	})
	if err := Merge(mw, []*Part{p}, 24); err != nil {
		t.Fatalf("Merge with PassthroughSidecar: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Merge Close: %v", err)
	}

	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatalf("Open merged: %v", err)
	}
	defer mp.Close()
	mSideRef, ok := mp.BlobSidecar()
	if !ok || mSideRef != sideRef {
		t.Fatalf("merged sidecar=%+v (ok=%v), want %+v", mSideRef, ok, sideRef)
	}
	mp.SetBlobSource(sink.Source())
	var mblk Block
	if err := mp.OpenBlock(0, &mblk); err != nil {
		t.Fatal(err)
	}
	defer mblk.Release()
	mMsgID, _ := mp.PathID("messages")
	mvRef, _ := mblk.Column(mMsgID, vec.KindVariant)
	var mPicked vec.Column
	if err := mblk.ReadBlobRows(mvRef, []uint32{0, 11, 23}, &mPicked); err != nil {
		t.Fatalf("merged ReadBlobRows: %v", err)
	}
	for _, r := range []int{0, 11, 23} {
		if !bytes.Equal(mPicked.Bytes(r), full.Bytes(r)) {
			t.Fatalf("merged variant row %d mismatch", r)
		}
	}
}

func FuzzBlobFrameTable(f *testing.F) {
	// Seed with valid encoded header + frame table + frame payload.
	b := shred.NewBatch(shred.Options{})
	for i := range 8 {
		doc := fmt.Sprintf(`{"prompt":%q}`, makePromptPayload(i, 8<<10))
		if err := b.AddJSON([]byte(doc), int64(i+1)*1000); err != nil {
			f.Fatal(err)
		}
	}
	var partBuf bytes.Buffer
	w := NewWriter(&partBuf, Options{BlobTier: true})
	if err := w.WriteBatch(b); err != nil {
		f.Fatal(err)
	}
	if err := w.Close(); err != nil {
		f.Fatal(err)
	}
	p, err := Open(partBuf.Bytes())
	if err != nil {
		f.Fatal(err)
	}
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		f.Fatal(err)
	}
	pid, _ := p.PathID("prompt")
	ref, _ := blk.Column(pid, vec.KindString)
	chunk := blk.data[ref.off : ref.off+ref.length]
	f.Add(chunk, uint32(8))
	f.Add([]byte{}, uint32(1))
	f.Add(make([]byte, blobChunkHeaderSize), uint32(1))
	f.Add(bytes.Repeat([]byte{0xFF}, 64), uint32(100))
	blk.Release()
	p.Close()

	f.Fuzz(func(t *testing.T, data []byte, colCount uint32) {
		if colCount > 65536 {
			colCount = colCount % 65536
		}
		hdr, rest, err := parseBlobChunkHeader(data)
		if err != nil {
			return
		}
		var zbuf []byte
		var tbl BlobFrameTable
		if err := parseBlobFrameTable(rest, hdr.FrameCount, hdr.BlobLen, int(colCount), &zbuf, &tbl); err != nil {
			return
		}
		// Valid parsed table must satisfy invariants without panicking.
		for i := range tbl.FrameFirstVal {
			if got := tbl.FindFrame(tbl.FrameFirstVal[i]); got != i {
				t.Fatalf("FindFrame(%d) = %d, want %d", tbl.FrameFirstVal[i], got, i)
			}
		}
		// Also fuzz frame payload extractor on arbitrary rest bytes.
		var dst vec.Column
		var lenScratch []uint32
		_ = extractBlobFrameValues(rest, max(1, int(colCount%16)), []uint32{0}, &dst, &lenScratch)
		// Also fuzz SEC_BLOB_TIER decoder.
		_, _ = decodeBlobTierSection(data, uint64(len(data))+headerSize)
		_ = crc32.Checksum(data, castagnoli)
		_ = binary.LittleEndian
	})
}
