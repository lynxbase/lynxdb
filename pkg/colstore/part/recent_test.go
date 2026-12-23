package part

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestRecentRowsKeepFieldsAndPhysicalTies(t *testing.T) {
	t.Parallel()
	var data bytes.Buffer
	w := NewWriter(&data, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true})
	rng := rand.New(rand.NewSource(17))
	batch := shred.NewBatch(shred.Options{})
	noise := make([]byte, 2048)
	const rows = 8192
	for block := range 2 {
		batch.Reset()
		for row := range rows {
			tm := int64(0)
			if row%32 == 0 {
				tm = 1
				if (row/32)%2 == block || block == 1 && row == 0 {
					tm = 2
				}
				batch.Col("name", vec.KindString).AppendBytes(row, []byte("row"))
				batch.Col("row", vec.KindInt).AppendInt(row, int64(block*rows+row))
				if row%64 == 0 {
					batch.Col("extra", vec.KindNull).AppendNull(row)
				}
			} else {
				_, _ = rng.Read(noise)
				batch.Col("payload", vec.KindString).AppendBytes(row, noise)
			}
			batch.Times = append(batch.Times, tm)
		}
		batch.Rows = rows
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(data.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	at, tail, err := p.RecentSuffix()
	if err != nil || len(tail) == 0 {
		t.Fatalf("recent tail: %d bytes, %v", len(tail), err)
	}
	indexed := append(bytes.Clone(data.Bytes()[:at]), tail...)
	p, err = Open(indexed)
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	for block := range 2 {
		for i := range rows / 32 {
			source := i * 32
			row, found := p.RecentPosition(uint64(block)<<16 | uint64(source))
			small, err := p.RecentBlock()
			want := i%2 == block || block == 1 && i == 0
			// One extra tie precedes the last of the 256 rows.
			if block == 1 && i == rows/32-1 {
				want = false
			}
			if err != nil || found != want {
				t.Fatalf("block %d row %d: %v, %v", block, source, found, err)
			}
			if !want {
				continue
			}
			if err := small.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			path, _ := small.PathID("row")
			ref, _ := b.Column(path, vec.KindInt)
			var c vec.Column
			if err := b.Decode(ref, &c); err != nil || c.Int(row) != int64(block*rows+source) {
				t.Fatalf("wrong row: %v", err)
			}
			path, _ = small.PathID("extra")
			ref, _ = b.Column(path, vec.KindNull)
			if err := b.DecodePresence(ref, &c); err != nil || c.IsValid(row) != (source%64 == 0) {
				t.Fatalf("wrong null presence: %v", err)
			}
		}
	}
	if _, again, err := p.RecentSuffix(); err != nil || len(again) != 0 {
		t.Fatalf("indexing the same part twice: %d bytes, %v", len(again), err)
	}
	// Rechecking the parent also rechecks fields read from a secondary block.
	small, err := p.RecentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if err := small.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := small.PathID("row")
	ref, _ := b.Column(id, vec.KindInt)
	var cell vec.Column
	if err := b.Decode(ref, &cell); err != nil {
		t.Fatal(err)
	}
	b.data[ref.off] ^= 1
	p.Recheck()
	if err := b.Decode(ref, &cell); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("damaged row: %v", err)
	}
	b.data[ref.off] ^= 1
	// Corrupting the secondary part never redirects a row silently.
	indexed[at] ^= 1
	p, err = Open(indexed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.RecentBlock(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt recent fields: %v", err)
	}
}

func assertRecentBlocksEqual(t *testing.T, onlinePart, suffixPart *Part) {
	t.Helper()
	if onlinePart.RecentCount() != suffixPart.RecentCount() {
		t.Fatalf("RecentCount mismatch: online=%d suffix=%d", onlinePart.RecentCount(), suffixPart.RecentCount())
	}
	if !slices.Equal(onlinePart.recent.places, suffixPart.recent.places) {
		t.Fatalf("places mismatch: online=%v suffix=%v", onlinePart.recent.places[:min(8, len(onlinePart.recent.places))], suffixPart.recent.places[:min(8, len(suffixPart.recent.places))])
	}
	aSmall, err := onlinePart.RecentBlock()
	if err != nil {
		t.Fatalf("online RecentBlock: %v", err)
	}
	bSmall, err := suffixPart.RecentBlock()
	if err != nil {
		t.Fatalf("suffix RecentBlock: %v", err)
	}
	aDocs, aTimes := readAll(t, aSmall)
	bDocs, bTimes := readAll(t, bSmall)
	if len(aDocs) != len(bDocs) || !slices.Equal(aTimes, bTimes) {
		t.Fatalf("decoded rows/times mismatch: online=%d suffix=%d", len(aDocs), len(bDocs))
	}
	for i := range aDocs {
		if aDocs[i] != bDocs[i] {
			t.Fatalf("row %d mismatch:\n online=%s\n suffix=%s", i, aDocs[i], bDocs[i])
		}
	}
	var u Usage
	if err := onlinePart.AddUsage(&u, anyPath); err != nil {
		t.Fatalf("AddUsage: %v", err)
	}
	total := int64(0)
	for _, n := range u.Regions {
		total += n
	}
	for _, c := range u.Columns {
		total += c.ChunkBytes + c.DirectoryBytes + c.FilterBytes
		if c.Dictionary != nil {
			total += c.Dictionary.Bytes
		}
	}
	if total != int64(onlinePart.Size()) {
		t.Fatalf("AddUsage total=%d, want %d", total, onlinePart.Size())
	}
}

func TestWriterRecentRowsSingleBlockAndMultiBlockMatchSuffix(t *testing.T) {
	t.Parallel()
	for _, blocks := range []int{1, 3} {
		t.Run(fmt.Sprintf("blocks=%d", blocks), func(t *testing.T) {
			t.Parallel()
			blockRows := 4096
			if blocks == 1 {
				blockRows = 16384
			}
			batches := make([]*shred.Batch, blocks)
			rng := rand.New(rand.NewSource(int64(41 + blocks)))
			for blk := range blocks {
				b := shred.NewBatch(shred.Options{})
				for r := range blockRows {
					ts := int64(1000 + (r%17)*10)
					if r%47 == 0 {
						ts = 5000 + int64((r/47)%3)
					}
					b.Col("key", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "k%02d", blk))
					b.Col("id", vec.KindInt).AppendInt(r, int64(blk*blockRows+r))
					if r%2 == 0 {
						b.Col("ok", vec.KindBool).AppendBool(r, r%4 == 0)
					}
					if r%3 == 0 {
						b.Col("score", vec.KindFloat).AppendFloat(r, float64(r)*0.25)
					}
					if r%5 == 0 {
						b.Col("nilf", vec.KindNull).AppendNull(r)
					}
					if r%7 == 0 {
						b.Col("msg", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "event-%d-%d", blk, r))
					} else {
						b.Col("msg", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "pad-%08x", rng.Uint32()))
					}
					if r%11 == 0 {
						b.Col("stamp", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "2026-01-15T00:00:%02dZ", r%60))
					}
					b.Times = append(b.Times, ts)
				}
				b.Rows = blockRows
				b.SortBy([]string{"key"})
				batches[blk] = b
			}

			opts := Options{
				Ordered:       true,
				SortKey:       []string{"key"},
				NoTokenFilter: true,
				NoWords:       []string{"stamp"},
			}
			var onlineBuf, baseBuf bytes.Buffer
			ow := NewWriter(&onlineBuf, Options{
				Ordered:       opts.Ordered,
				SortKey:       opts.SortKey,
				NoTokenFilter: opts.NoTokenFilter,
				NoWords:       opts.NoWords,
				RecentRows:    true,
			})
			bw := NewWriter(&baseBuf, opts)
			for _, b := range batches {
				if err := ow.WriteBatch(b); err != nil {
					t.Fatal(err)
				}
				if err := bw.WriteBatch(b); err != nil {
					t.Fatal(err)
				}
			}
			if err := ow.Close(); err != nil {
				t.Fatal(err)
			}
			if err := bw.Close(); err != nil {
				t.Fatal(err)
			}
			if ow.NeedsRecentFallback() {
				t.Fatal("unexpected NeedsRecentFallback")
			}

			onlinePart, err := Open(onlineBuf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			if onlinePart.RecentCount() != recentRows {
				t.Fatalf("online RecentCount = %d, want %d", onlinePart.RecentCount(), recentRows)
			}
			if onlinePart.CompatFlags()&CompatRecentBlock == 0 {
				t.Fatalf("CompatRecentBlock unset")
			}

			basePart, err := Open(baseBuf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			at, tail, err := basePart.RecentSuffix()
			if err != nil || len(tail) == 0 {
				t.Fatalf("RecentSuffix: len=%d err=%v", len(tail), err)
			}
			suffixPart, err := Open(append(bytes.Clone(baseBuf.Bytes()[:at]), tail...))
			if err != nil {
				t.Fatal(err)
			}

			assertRecentBlocksEqual(t, onlinePart, suffixPart)
			small, err := onlinePart.RecentBlock()
			if err != nil {
				t.Fatal(err)
			}
			if id, ok := small.PathID("stamp"); !ok || !small.NoWords(id) {
				t.Fatalf("recent block lost NoWords for stamp (ok=%v)", ok)
			}
			// Verify OpenTail from HotTailOff attaches both dirs and recent data.
			hint := onlinePart.TailHint()
			tp, err := OpenTail(onlineBuf.Bytes()[hint.HotTailOff:], hint.TotalSize)
			if err != nil {
				t.Fatalf("OpenTail: %v", err)
			}
			if tp.RecentCount() != recentRows {
				t.Fatalf("OpenTail RecentCount = %d, want %d", tp.RecentCount(), recentRows)
			}
			if _, err := tp.RecentBlock(); err != nil {
				t.Fatalf("OpenTail RecentBlock: %v", err)
			}
		})
	}
}

func TestWriterRecentRowsMergeWithCopyBlockAndPartDict(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	// Build two disjoint-keyed runs and one overlapping run using Bluesky-shaped
	// data with part dictionaries enabled so Merge exercises both WriteBatch
	// (including merged shared plans) and copyBlock.
	g := benchdata.New(7, 4096)
	buildRun := func(n int) *Part {
		lines := g.Append(nil, n)
		all := shred.NewBatch(shred.Options{TimeField: "time_us"})
		if errs, _ := all.AddNDJSON(lines, 0, shred.Intake{}, nil); len(errs) > 0 {
			t.Fatal(errs[0])
		}
		all.SortBy(blueskyKey)
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: blueskyKey, Dictionary: true})
		blk := shred.NewBatch(shred.Options{})
		for from := 0; from < all.Rows; from += blockRows {
			blk.Reset()
			all.CopyRows(blk, from, min(from+blockRows, all.Rows))
			if err := w.WriteBatch(blk); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	srcs := []*Part{buildRun(3 * blockRows), buildRun(3 * blockRows)}

	var onlineBuf, baseBuf bytes.Buffer
	ow := NewWriter(&onlineBuf, Options{Ordered: true, SortKey: blueskyKey, Dictionary: true, RecentRows: true})
	if err := Merge(ow, srcs, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := ow.Close(); err != nil {
		t.Fatal(err)
	}
	if ow.NeedsRecentFallback() {
		t.Fatal("unexpected NeedsRecentFallback")
	}

	bw := NewWriter(&baseBuf, Options{Ordered: true, SortKey: blueskyKey, Dictionary: true})
	if err := Merge(bw, srcs, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}

	onlinePart, err := Open(onlineBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if onlinePart.RecentCount() != recentRows {
		t.Fatalf("online merge RecentCount = %d, want %d", onlinePart.RecentCount(), recentRows)
	}
	basePart, err := Open(baseBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	at, tail, err := basePart.RecentSuffix()
	if err != nil || len(tail) == 0 {
		t.Fatalf("RecentSuffix: len=%d err=%v", len(tail), err)
	}
	suffixPart, err := Open(append(bytes.Clone(baseBuf.Bytes()[:at]), tail...))
	if err != nil {
		t.Fatal(err)
	}
	assertRecentBlocksEqual(t, onlinePart, suffixPart)

	// Also merge a single stored part so every block goes through copyBlock.
	var copyOnlineBuf, copyBaseBuf bytes.Buffer
	cow := NewWriter(&copyOnlineBuf, Options{Ordered: true, SortKey: blueskyKey, Dictionary: true, RecentRows: true})
	if err := Merge(cow, []*Part{srcs[0]}, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}
	if _, blocks, copied, _ := cow.Counts(); copied == 0 || copied != blocks {
		t.Fatalf("expected all blocks copied, got copied=%d blocks=%d", copied, blocks)
	}
	cbw := NewWriter(&copyBaseBuf, Options{Ordered: true, SortKey: blueskyKey, Dictionary: true})
	if err := Merge(cbw, []*Part{srcs[0]}, blockRows); err != nil {
		t.Fatal(err)
	}
	if err := cbw.Close(); err != nil {
		t.Fatal(err)
	}
	copyOnlinePart, err := Open(copyOnlineBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	copyBasePart, err := Open(copyBaseBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	at2, tail2, err := copyBasePart.RecentSuffix()
	if err != nil || len(tail2) == 0 {
		t.Fatalf("copy RecentSuffix: len=%d err=%v", len(tail2), err)
	}
	copySuffixPart, err := Open(append(bytes.Clone(copyBaseBuf.Bytes()[:at2]), tail2...))
	if err != nil {
		t.Fatal(err)
	}
	assertRecentBlocksEqual(t, copyOnlinePart, copySuffixPart)
}

func TestWriterRecentRowsCapsAndFallback(t *testing.T) {
	t.Parallel()
	// 1. <= 256 rows gets no SEC_RECENT.
	{
		b := shred.NewBatch(shred.Options{})
		for r := range recentRows {
			b.Col("key", vec.KindString).AppendBytes(r, []byte("k"))
			b.Times = append(b.Times, int64(r+1))
		}
		b.Rows = recentRows
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true, RecentRows: true})
		if err := w.WriteBatch(b); err != nil || w.Close() != nil {
			t.Fatalf("write small part: %v", err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if p.RecentCount() != 0 || w.NeedsRecentFallback() {
			t.Fatalf("<=256 rows got RecentCount=%d fallback=%v", p.RecentCount(), w.NeedsRecentFallback())
		}
	}

	// 2. Final 256 rows exceeding maxRecentRawBytes (1 MiB) get no SEC_RECENT.
	{
		b := shred.NewBatch(shred.Options{})
		big := bytes.Repeat([]byte("a"), 5000)
		for r := range 4096 {
			b.Col("key", vec.KindString).AppendBytes(r, []byte("k"))
			if r < recentRows {
				b.Col("body", vec.KindString).AppendBytes(r, big)
				b.Times = append(b.Times, 2000)
			} else {
				b.Col("body", vec.KindString).AppendBytes(r, []byte("small"))
				b.Times = append(b.Times, 1000)
			}
		}
		b.Rows = 4096
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true, RecentRows: true})
		if err := w.WriteBatch(b); err != nil || w.Close() != nil {
			t.Fatalf("write oversized recent: %v", err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if p.RecentCount() != 0 || w.NeedsRecentFallback() {
			t.Fatalf("oversized recent got RecentCount=%d fallback=%v", p.RecentCount(), w.NeedsRecentFallback())
		}
	}

	// 3. Transient overflow (>2 MiB in block 0) followed by a small surviving
	// row in block 1 (marked missing while block 0's big rows still occupy the
	// tracker), then block 2 evicts block 0's big rows -> NeedsRecentFallback,
	// and RecentSuffix recovers SEC_RECENT identically.
	{
		rng := rand.New(rand.NewSource(99))
		big := make([]byte, 12000)
		b0 := shred.NewBatch(shred.Options{})
		for r := range 4096 {
			b0.Col("key", vec.KindString).AppendBytes(r, []byte("a"))
			if r < recentRows {
				_, _ = rng.Read(big)
				b0.Col("body", vec.KindString).AppendBytes(r, big)
				b0.Times = append(b0.Times, 200)
			} else {
				b0.Col("body", vec.KindString).AppendBytes(r, []byte("old"))
				b0.Times = append(b0.Times, 10)
			}
		}
		b0.Rows = 4096

		b1 := shred.NewBatch(shred.Options{})
		for r := range 4096 {
			b1.Col("key", vec.KindString).AppendBytes(r, []byte("b"))
			if r == 0 {
				// Arrives while block 0's stored big rows fill nearly all of the
				// 2 MiB tracker cap, so this 12 KB row is marked missing, yet its
				// timestamp (500) survives block 2's 255 rows!
				b1.Col("body", vec.KindString).AppendBytes(r, bytes.Repeat([]byte("s"), 12000))
				b1.Times = append(b1.Times, 500)
			} else {
				b1.Col("body", vec.KindString).AppendBytes(r, []byte("old"))
				b1.Times = append(b1.Times, 10)
			}
		}
		b1.Rows = 4096

		b2 := shred.NewBatch(shred.Options{})
		for r := range 4096 {
			b2.Col("key", vec.KindString).AppendBytes(r, []byte("c"))
			if r < recentRows-1 {
				b2.Col("body", vec.KindString).AppendBytes(r, []byte("newest"))
				b2.Times = append(b2.Times, 1000)
			} else {
				b2.Col("body", vec.KindString).AppendBytes(r, []byte("old"))
				b2.Times = append(b2.Times, 10)
			}
		}
		b2.Rows = 4096

		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true, RecentRows: true})
		if err := w.WriteBatch(b0); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteBatch(b1); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteBatch(b2); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if !w.NeedsRecentFallback() {
			t.Fatal("expected NeedsRecentFallback=true after transient overflow")
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if p.RecentCount() != 0 {
			t.Fatalf("fallback part should not have inline recent yet, got %d", p.RecentCount())
		}
		at, tail, err := p.RecentSuffix()
		if err != nil || len(tail) == 0 {
			t.Fatalf("fallback RecentSuffix: len=%d err=%v", len(tail), err)
		}
		recovered, err := Open(append(bytes.Clone(buf.Bytes()[:at]), tail...))
		if err != nil {
			t.Fatal(err)
		}
		if recovered.RecentCount() != recentRows {
			t.Fatalf("recovered RecentCount=%d, want %d", recovered.RecentCount(), recentRows)
		}
	}
}

func TestWriterRecentRowsCompactsArenasAcrossManyEvictions(t *testing.T) {
	t.Parallel()
	// Write 12 blocks with monotonically rising timestamps and ~1 KiB strings so
	// earlier rows are repeatedly evicted, forcing bytesArena and fieldsArena
	// compaction while matching RecentSuffix identically.
	const blocks = 12
	const blockRows = 1024
	rng := rand.New(rand.NewSource(123))
	pad := make([]byte, 1024)
	batches := make([]*shred.Batch, blocks)
	for blk := range blocks {
		b := shred.NewBatch(shred.Options{})
		for r := range blockRows {
			_, _ = rng.Read(pad)
			b.Col("key", vec.KindString).AppendBytes(r, fmt.Appendf(nil, "k%02d", blk))
			b.Col("seq", vec.KindInt).AppendInt(r, int64(blk*blockRows+r))
			b.Col("body", vec.KindString).AppendBytes(r, pad)
			b.Times = append(b.Times, int64(blk*10000+r))
		}
		b.Rows = blockRows
		batches[blk] = b
	}

	var onlineBuf, baseBuf bytes.Buffer
	ow := NewWriter(&onlineBuf, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true, RecentRows: true})
	bw := NewWriter(&baseBuf, Options{Ordered: true, SortKey: []string{"key"}, NoTokenFilter: true})
	for _, b := range batches {
		if err := ow.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
		if err := bw.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := ow.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}
	if ow.NeedsRecentFallback() {
		t.Fatal("unexpected NeedsRecentFallback")
	}
	onlinePart, err := Open(onlineBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if onlinePart.RecentCount() != recentRows {
		t.Fatalf("online RecentCount = %d, want %d", onlinePart.RecentCount(), recentRows)
	}
	basePart, err := Open(baseBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	at, tail, err := basePart.RecentSuffix()
	if err != nil || len(tail) == 0 {
		t.Fatalf("RecentSuffix: len=%d err=%v", len(tail), err)
	}
	suffixPart, err := Open(append(bytes.Clone(baseBuf.Bytes()[:at]), tail...))
	if err != nil {
		t.Fatal(err)
	}
	assertRecentBlocksEqual(t, onlinePart, suffixPart)
}
