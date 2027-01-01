package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func wordRowFixture(t testing.TB, opts Options) ([]byte, *Block, *ColumnRef) {
	t.Helper()
	var data bytes.Buffer
	r := rand.New(rand.NewSource(44))
	for row := range 16384 {
		if row%23 == 0 {
			data.WriteString("{}\n")

			continue
		}
		fmt.Fprintf(&data, `{"stream":"s%d","body":"message %d`, row%4, row)
		for range 10 + r.Intn(12) {
			fmt.Fprintf(&data, " part%d", r.Intn(10000))
		}
		if row%47 == 1 {
			data.WriteString(" ERROR error")
		}
		if row%53 == 2 {
			data.WriteString(" timeout")
		}
		data.WriteString("\"}\n")
	}
	raw := encodeNDJSON(t, data.Bytes(), 16384, opts, "")
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	b := new(Block)
	if err := p.OpenBlock(0, b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("body")
	ref, ok := b.Column(id, vec.KindString)
	if !ok || ref.enc != encFlat {
		t.Fatal("expected flat text")
	}

	return raw, b, ref
}

func TestWordRowsPruneSelectedText(t *testing.T) {
	t.Parallel()
	pattern := tokenfilter.Word("error").IgnoreCase()
	tokens := pattern.Tokens(nil)
	timeoutTokens := tokenfilter.Word("timeout").IgnoreCase().Tokens(nil)
	bothTokens := append(slices.Clone(tokens), timeoutTokens...)

	cases := []struct {
		name     string
		opts     Options
		wantRows bool
		wantIdx  bool
	}{
		{
			name:     "keyed_no_word_index",
			opts:     Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: true},
			wantRows: true,
		},
		{
			name:     "unkeyed_no_word_index",
			opts:     Options{NoWordIndex: true},
			wantRows: false,
		},
		{
			name:     "keyed_with_word_index",
			opts:     Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: false},
			wantRows: false,
			wantIdx:  true,
		},
		{
			name:     "keyed_no_token_filter",
			opts:     Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: true, NoTokenFilter: true},
			wantRows: false,
		},
		{
			name:     "keyed_no_words_path",
			opts:     Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: true, NoWords: []string{"body"}},
			wantRows: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, b, ref := wordRowFixture(t, tc.opts)
			if ref.HasWordRows() != tc.wantRows {
				t.Fatalf("HasWordRows() = %t, want %t", ref.HasWordRows(), tc.wantRows)
			}
			if (b.part.CompatFlags()&CompatWordRows != 0) != tc.wantRows {
				t.Fatalf("CompatWordRows = %t, want %t", b.part.CompatFlags()&CompatWordRows != 0, tc.wantRows)
			}
			if (ref.index > 0) != tc.wantIdx {
				t.Fatalf("ref.index = %d, wantIdx = %t", ref.index, tc.wantIdx)
			}
			var full vec.Column
			if err := b.Decode(ref, &full); err != nil {
				t.Fatal(err)
			}
			var selected, want, wantBoth []uint32
			timeoutPat := tokenfilter.Word("timeout").IgnoreCase()
			for i := 0; i < b.Rows; i += 3 {
				selected = append(selected, uint32(i))
				if full.IsValid(i) && pattern.Match(full.Bytes(i)) {
					want = append(want, uint32(i))
					if timeoutPat.Match(full.Bytes(i)) {
						wantBoth = append(wantBoth, uint32(i))
					}
				}
			}
			candidates, err := b.FilterTokenRows(ref, tokens, slices.Clone(selected))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantRows && len(candidates) >= len(selected)/8 || !tc.wantRows && !slices.Equal(candidates, selected) {
				t.Fatalf("%d candidates of %d, wantRows=%t", len(candidates), len(selected), tc.wantRows)
			}
			var got []uint32
			for _, r := range candidates {
				if full.IsValid(int(r)) && pattern.Match(full.Bytes(int(r))) {
					got = append(got, r)
				}
			}
			if len(want) == 0 || !slices.Equal(got, want) {
				t.Fatal("token postings lost matching rows")
			}

			// Multi-token intersection narrows further without losing any matches.
			bothCands, err := b.FilterTokenRows(ref, bothTokens, slices.Clone(selected))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantRows && len(bothCands) >= len(candidates)/4 {
				t.Fatalf("multi-token intersection left %d candidates vs %d single-token", len(bothCands), len(candidates))
			}
			var gotBoth []uint32
			for _, r := range bothCands {
				if full.IsValid(int(r)) && pattern.Match(full.Bytes(int(r))) && timeoutPat.Match(full.Bytes(int(r))) {
					gotBoth = append(gotBoth, r)
				}
			}
			if !slices.Equal(gotBoth, wantBoth) {
				t.Fatalf("multi-token postings lost matching rows: got %v want %v", gotBoth, wantBoth)
			}

			// Usage accounts for every byte including word.rows.
			var u Usage
			if err := b.part.AddUsage(&u, anyPath); err != nil {
				t.Fatal(err)
			}
			colUsage := u.Columns[ColumnKey{Path: "body", Kind: vec.KindString}]
			if colUsage == nil {
				t.Fatal("missing body column usage")
			}
			if colUsage.Sections["unparsed"] != nil {
				t.Fatalf("unexpected unparsed bytes: %+v", colUsage.Sections["unparsed"])
			}
			if (colUsage.Sections["word.rows"] != nil) != tc.wantRows {
				t.Fatalf("word.rows usage = %v, wantRows = %t", colUsage.Sections["word.rows"], tc.wantRows)
			}

			if tc.wantRows {
				// Flip bytes in suffix (footer CRC, count, directory, and list).
				base := int(ref.off + ref.length - ref.wordRows)
				for _, pos := range []int{
					int(ref.off + ref.length - 1),
					int(ref.off + ref.length - wordRowsFooterSize),
					base,
					base + int(ref.wordRows)/2,
				} {
					b.data[pos] ^= 1
					b.part.Recheck()
					if _, err := b.FilterTokenRows(ref, tokens, slices.Clone(selected)); !errors.Is(err, ErrCorrupt) {
						t.Fatalf("flip at %d: got %v, want ErrCorrupt", pos, err)
					}
					b.data[pos] ^= 1
					b.part.Recheck()
				}
			}
		})
	}
}

func TestWordRowsAheadAndRemoteSource(t *testing.T) {
	t.Parallel()
	raw, b, ref := wordRowFixture(t, Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: true})
	if !ref.HasWordRows() || ref.wordRows == 0 {
		t.Fatal("expected word rows on keyed NoWordIndex fixture")
	}
	suffixStart := b.start + int(ref.off+ref.length-ref.wordRows)
	suffixEnd := b.start + int(ref.off+ref.length)
	chunkStart := b.start + int(ref.off)

	var asked [][2]int
	b.part.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })

	// UseWordRows advises only the trailing word-rows suffix, not the whole text.
	b.part.ForgetReadAhead()
	asked = asked[:0]
	b.Ahead([]Want{{ID: ref.PathID, Use: UseWordRows}})
	wantSuffix := [][2]int{{suffixStart, suffixEnd}}
	if !slices.Equal(asked, wantSuffix) {
		t.Fatalf("UseWordRows advised %v, want %v", asked, wantSuffix)
	}

	// FilterTokenRows after UseWordRows issues no further read-ahead.
	tokens := tokenfilter.Word("error").IgnoreCase().Tokens(nil)
	asked = asked[:0]
	rows := []uint32{0, 1, 2, 3, 47, 48, 49}
	got, err := b.FilterTokenRows(ref, tokens, slices.Clone(rows))
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 0 {
		t.Fatalf("FilterTokenRows after UseWordRows asked for %v more", asked)
	}

	// UseLists on an unindexed column still advises the full chunk (1 read).
	b.part.ForgetReadAhead()
	asked = asked[:0]
	b.Ahead([]Want{{ID: ref.PathID, Use: UseLists}})
	wantFull := [][2]int{{chunkStart, suffixEnd}}
	if !slices.Equal(asked, wantFull) {
		t.Fatalf("UseLists advised %v, want %v", asked, wantFull)
	}

	// Remote PartSource: UseWordRows + FilterTokenRows fetches only the suffix.
	src := newMockRemoteSource(raw, IOPolicy{})
	rp, err := OpenSource(context.Background(), src, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	var rb Block
	defer rb.Release()
	if err := rp.OpenBlock(0, &rb); err != nil {
		t.Fatal(err)
	}
	rRef, ok := rb.Column(ref.PathID, vec.KindString)
	if !ok || !rRef.HasWordRows() {
		t.Fatal("remote block missing word rows")
	}
	src.mu.Lock()
	src.gets = nil
	src.bytesRead = 0
	src.mu.Unlock()

	rb.Ahead([]Want{{ID: rRef.PathID, Use: UseWordRows}})
	gotRemote, err := rb.FilterTokenRows(rRef, tokens, slices.Clone(rows))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotRemote, got) {
		t.Fatalf("remote FilterTokenRows = %v, local = %v", gotRemote, got)
	}
	src.mu.Lock()
	nGets, readBytes := len(src.gets), src.bytesRead
	src.mu.Unlock()
	if nGets != 1 || readBytes != int64(rRef.wordRows) {
		t.Fatalf("remote word rows read %d GETs / %d bytes, want 1 GET / %d bytes", nGets, readBytes, rRef.wordRows)
	}

	// Corrupt once on remote source triggers RangeInvalidator retry and succeeds.
	rp.Recheck()
	rb.ReleaseBlock()
	src.mu.Lock()
	src.corruptOnce = func(off, length int64) bool {
		return off == int64(suffixStart) && length == int64(rRef.wordRows)
	}
	src.invalidations = nil
	src.mu.Unlock()
	gotRetry, err := rb.FilterTokenRows(rRef, tokens, slices.Clone(rows))
	if err != nil {
		t.Fatalf("FilterTokenRows retry failed: %v", err)
	}
	if !slices.Equal(gotRetry, got) {
		t.Fatalf("retry result = %v, want %v", gotRetry, got)
	}
	src.mu.Lock()
	invCount := len(src.invalidations)
	src.mu.Unlock()
	if invCount != 1 {
		t.Fatalf("expected 1 range invalidation on corrupt suffix, got %d", invCount)
	}
}

func TestWordRowsParallelAndCopyBlock(t *testing.T) {
	t.Parallel()
	var data bytes.Buffer
	r := rand.New(rand.NewSource(71))
	base := int64(1_700_000_000_000_000)
	for row := range 32768 {
		fmt.Fprintf(&data, `{"time_us":%d,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","record":{"text":"post %d`,
			base+int64(row)*1000, row)
		for range 12 + r.Intn(8) {
			fmt.Fprintf(&data, " tok%d", r.Intn(8000))
		}
		if row%41 == 3 {
			data.WriteString(" love")
		}
		fmt.Fprintf(&data, `"}},"did":"did:plc:%08x"}`+"\n", r.Intn(256))
	}
	key := []string{"kind", "commit.operation", "commit.collection", "did"}
	batch := shred.NewBatch(shred.Options{TimeField: "time_us"})
	if errs, _ := batch.AddNDJSON(data.Bytes(), 0, shred.Intake{}, nil); len(errs) != 0 {
		t.Fatal(errs[0].Err)
	}
	batch.SortBy(key)

	write := func(acquire func() (func(), bool)) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{
			Ordered:     true,
			SortKey:     key,
			NoWordIndex: true,
			AcquireCore: acquire,
		})
		for from := 0; from < batch.Rows; from += 16384 {
			blk := shred.NewBatch(shred.Options{})
			batch.CopyRows(blk, from, min(from+16384, batch.Rows))
			if err := w.WriteBatch(blk); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		return buf.Bytes()
	}

	seq := write(nil)
	cores := make(chan struct{}, max(2, runtime.GOMAXPROCS(0)))
	cores <- struct{}{}
	par := write(func() (func(), bool) {
		select {
		case cores <- struct{}{}:
			return func() { <-cores }, true
		default:
			return nil, false
		}
	})
	if !bytes.Equal(seq, par) {
		t.Fatal("parallel column encoding diverged from sequential encoding with word rows")
	}

	p, err := Open(seq)
	if err != nil {
		t.Fatal(err)
	}
	if p.CompatFlags()&CompatWordRows == 0 {
		t.Fatal("expected CompatWordRows on Bluesky NoWordIndex part")
	}

	// Merging a single NoWordIndex part copies blocks verbatim and preserves CompatWordRows.
	var merged bytes.Buffer
	mw := NewWriter(&merged, Options{Ordered: true, SortKey: key, NoWordIndex: true})
	if err := Merge(mw, []*Part{p}, 16384); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	mp, err := Open(merged.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if mp.CompatFlags()&CompatWordRows == 0 {
		t.Fatal("copied merge lost CompatWordRows")
	}
	var u Usage
	if err := mp.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	col := u.Columns[ColumnKey{Path: "commit.record.text", Kind: vec.KindString}]
	if col == nil || col.Sections["word.rows"] == nil || col.Sections["unparsed"] != nil {
		t.Fatalf("unexpected merged usage for commit.record.text: %+v", col)
	}
}

func TestWordRowsReadStatsValidation(t *testing.T) {
	t.Parallel()
	var validLen [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(validLen[:], 24)
	var tinyLen [binary.MaxVarintLen64]byte
	tn := binary.PutUvarint(tinyLen[:], wordRowsFooterSize-1)
	var hugeLen [binary.MaxVarintLen64]byte
	hn := binary.PutUvarint(hugeLen[:], 200)

	cases := []struct {
		name  string
		kind  vec.Kind
		enc   uint8
		flags uint8
		stats []byte
	}{
		{"wrong_kind", vec.KindInt, encFlat, 0, append([]byte{0, 0}, validLen[:n]...)},
		{"wrong_enc", vec.KindString, encConst, 0, append([]byte{1, 'a'}, validLen[:n]...)},
		{"with_indexed", vec.KindString, encFlat, flagIndexed, validLen[:n]},
		{"too_small", vec.KindString, encFlat, 0, tinyLen[:tn]},
		{"exceeds_length", vec.KindString, encFlat, 0, hugeLen[:hn]},
		{"truncated", vec.KindString, encFlat, 0, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := ColumnRef{Kind: tc.kind, enc: tc.enc, flags: tc.flags, extFlags: flagWordRows, length: 100}
			readStats(tc.stats, 0, &c, true, true)
			if !c.bad {
				t.Fatalf("expected bad ColumnRef for %s, got %+v", tc.name, c)
			}
		})
	}
}

func TestWordRowsFlippedBytes(t *testing.T) {
	t.Parallel()
	raw, b, ref := wordRowFixture(t, Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: true})
	if !ref.HasWordRows() {
		t.Fatal("expected word rows")
	}
	tokens := tokenfilter.Word("error").IgnoreCase().Tokens(nil)
	selected := []uint32{0, 1, 2, 10, 48, 95, 200, 1000, 5000, 10000, 16380}
	wantCands, err := b.FilterTokenRows(ref, tokens, slices.Clone(selected))
	if err != nil {
		t.Fatal(err)
	}
	suffixStart := b.start + int(ref.off+ref.length-ref.wordRows)
	suffixEnd := b.start + int(ref.off+ref.length)
	r := rand.New(rand.NewSource(99))
	trials := 200
	if raceDetector {
		trials = 25
	}
	for trial := range trials {
		bad := slices.Clone(raw)
		at := r.Intn(len(bad))
		if trial%2 == 0 {
			at = suffixStart + r.Intn(suffixEnd-suffixStart)
		}
		bad[at] ^= byte(1 + r.Intn(255))
		p, err := Open(bad)
		if err != nil {
			continue
		}
		var blk Block
		if err := p.OpenBlock(0, &blk); err != nil {
			continue
		}
		id, ok := p.PathID("body")
		if !ok {
			continue
		}
		rRef, ok := blk.Column(id, vec.KindString)
		if !ok {
			continue
		}
		got, err := blk.FilterTokenRows(rRef, tokens, slices.Clone(selected))
		if err == nil && !slices.Equal(got, wantCands) {
			t.Fatalf("flip at %d silently changed FilterTokenRows: got %v want %v", at, got, wantCands)
		}
	}
}

func BenchmarkSparseWordRows(b *testing.B) {
	pattern := tokenfilter.Word("error").IgnoreCase()
	tokens := pattern.Tokens(nil)
	for _, keyed := range []bool{false, true} {
		opts := Options{NoWordIndex: true}
		if keyed {
			opts.Ordered = true
			opts.SortKey = []string{"stream"}
		}
		_, block, ref := wordRowFixture(b, opts)
		b.Run(fmt.Sprintf("keyed=%t", keyed), func(b *testing.B) {
			var text vec.Column
			var work [10]uint32
			b.ReportAllocs()
			for b.Loop() {
				for i := range work {
					work[i] = uint32(i * 361)
				}
				candidates, err := block.FilterTokenRows(ref, tokens, work[:])
				if err != nil {
					b.Fatal(err)
				}
				if len(candidates) > 0 {
					if err := block.Decode(ref, &text); err != nil {
						b.Fatal(err)
					}
					for _, r := range candidates {
						if text.IsValid(int(r)) && pattern.Match(text.Bytes(int(r))) {
							b.Fatal("unexpected match in fixture")
						}
					}
				}
			}
			b.ReportMetric(float64(ref.Size()), "stored-bytes")
			b.ReportMetric(float64(ref.wordRows), "word-rows-bytes")
		})
	}
}

func BenchmarkWriteBlueskyFlush(b *testing.B) {
	data := benchdata.New(1, 1<<20).Append(nil, 300000)
	key := []string{"kind", "commit.operation", "commit.collection", "did"}
	batch := shred.NewBatch(shred.Options{TimeField: "time_us"})
	if errs, _ := batch.AddNDJSON(data, 0, shred.Intake{}, nil); len(errs) != 0 {
		b.Fatal(errs[0].Err)
	}
	batch.SortBy(key)
	var blocks []*shred.Batch
	for from := 0; from < batch.Rows; from += 16384 {
		block := shred.NewBatch(shred.Options{})
		batch.CopyRows(block, from, min(from+16384, batch.Rows))
		blocks = append(blocks, block)
	}
	opts := Options{
		Ordered:     true,
		SortKey:     key,
		Level:       LevelFastest,
		NoWordIndex: true,
	}
	var out countingWriter
	w := NewWriter(&out, opts)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for b.Loop() {
		out.n = 0
		w.Reset(&out, opts)
		for _, block := range blocks {
			if err := w.WriteBatch(block); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(out.n)/1e6, "part-MB")
}

func TestWordRowsRarePaymentTokenAndSizeBudget(t *testing.T) {
	t.Parallel()
	const blockRows = 16384
	vocab := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta", "iota", "kappa",
		"lambda", "mu", "nu", "xi", "omicron", "pi", "rho", "sigma", "tau", "upsilon"}
	rng := rand.New(rand.NewSource(2027))
	var data bytes.Buffer
	var want []uint32
	for row := range blockRows {
		extra := ""
		if row%575 == 0 { // ~0.174% (~29 rows in 16,384)
			extra = " payment"
			want = append(want, uint32(row))
		}
		fmt.Fprintf(&data, `{"stream":"svc-00","body":"service request handler %s %s status completed%s req=%016x trace=%016x"}`+"\n",
			vocab[row%len(vocab)], vocab[(row/7)%len(vocab)], extra, rng.Uint64(), rng.Uint64())
	}

	opts := Options{Ordered: true, SortKey: []string{"stream"}, NoWordIndex: true}
	raw := encodeNDJSON(t, data.Bytes(), blockRows, opts, "")
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	ref, ok := b.Column(bodyID, vec.KindString)
	if !ok || !ref.HasWordRows() {
		t.Fatalf("expected flat column with flagWordRows, got ok=%v ref=%+v", ok, ref)
	}

	allRows := make([]uint32, blockRows)
	for i := range allRows {
		allRows[i] = uint32(i)
	}
	pat := tokenfilter.Word("payment").IgnoreCase()
	cands, err := b.FilterTokenRows(ref, pat.Tokens(nil), allRows)
	if err != nil {
		t.Fatal(err)
	}
	// Must narrow 16,384 rows down to ~29-45 candidate rows (accounting for possible 16-bit hash collisions).
	if len(cands) < len(want) || len(cands) > len(want)*3 {
		t.Fatalf("FilterTokenRows(payment) narrowed %d -> %d candidates, want ~%d", blockRows, len(cands), len(want))
	}
	var full vec.Column
	if err := b.Decode(ref, &full); err != nil {
		t.Fatal(err)
	}
	var got []uint32
	for _, r := range cands {
		if full.IsValid(int(r)) && pat.Match(full.Bytes(int(r))) {
			got = append(got, r)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("FilterTokenRows lost matching rows: got %d want %d", len(got), len(want))
	}

	// Verify wordRows overhead stays well under 5% of total part size.
	pct := 100 * float64(ref.wordRows) / float64(len(raw))
	t.Logf("rare payment wordRows: cands=%d/%d want=%d wordRows=%dB part=%dB (%.3f%%)",
		len(cands), blockRows, len(want), ref.wordRows, len(raw), pct)
	if pct >= 5.0 {
		t.Fatalf("wordRows overhead %.3f%% exceeds 5%% cap", pct)
	}
}
