package part

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// wantSmallUnion returns the exact union of rows for every folded word across
// every non-empty string/variant column of b that does not own a token filter
// and is not marked NoWords.
func wantSmallUnion(t *testing.T, p *Part, b *Block) (rowsByWord map[string][]uint32, smallCols int) {
	t.Helper()
	rowsByWord = map[string][]uint32{}
	var c vec.Column
	for i := range b.Columns() {
		ref := &b.Columns()[i]
		if ref.Count == 0 || (ref.Kind != vec.KindString && ref.Kind != vec.KindVariant) {
			continue
		}
		if b.NoWords(ref.PathID) || b.OwnFilter(ref.PathID, ref.Kind) {
			continue
		}
		smallCols++
		if err := b.Decode(ref, &c); err != nil {
			t.Fatalf("decode %s: %v", p.Paths()[ref.PathID], err)
		}
		for r := 0; r < b.Rows; r++ {
			if !c.IsValid(r) {
				continue
			}
			var ws []string
			extract := func(s []byte) {
				_, spans := tokenfilter.AppendHashesSpans(nil, nil, s)
				for k := 0; k < len(spans); k += 2 {
					f := tokenfilter.AppendFolded(nil, s[spans[k]:spans[k+1]])
					if len(f) > 0 {
						ws = append(ws, string(f))
					}
				}
			}
			if ref.Kind == vec.KindVariant {
				variant.ForEachString(c.Bytes(r), extract)
			} else {
				extract(c.Bytes(r))
			}
			slices.Sort(ws)
			for _, w := range slices.Compact(ws) {
				rowsByWord[w] = append(rowsByWord[w], uint32(r))
			}
		}
	}
	for w, rs := range rowsByWord {
		slices.Sort(rs)
		rowsByWord[w] = slices.Compact(rs)
	}

	return rowsByWord, smallCols
}

// buildSmallEncodingsBatch creates a batch covering every small column
// encoding: dense/sparse encConst, dense/sparse encDict, dense/sparse encFlat,
// encTimed, singleToken, KindVariant, and a large paged body column.
func buildSmallEncodingsBatch(t *testing.T, rows int, baseOffset time.Duration) *shred.Batch {
	t.Helper()
	base := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC).Add(baseOffset)
	batch := shred.NewBatch(shred.Options{TimeFields: []string{"ts"}})
	var line []byte
	for r := range rows {
		ts := base.Add(time.Duration(r) * time.Millisecond)
		line = line[:0]
		h1 := uint32(r*2654435761 + 17)
		h2 := uint32(r*2246822519 + 31)
		line = fmt.Appendf(line,
			`{"ts":%d,"timed_ts":"%s","dense_const":"alpha-const shared-every","single_dict":"svc%d","multi_dict":"env-%d region-eu-%c",`+
				`"body":"largebodytoken %s req=%08x span=%08x msg=%08x%08x payload=%08x%08x"}`,
			ts.UnixNano(),
			ts.Format(time.RFC3339Nano),
			r%7,
			r%11, 'a'+byte(r%3),
			strings.Repeat("word ", 1+r%7),
			h1, h2, h1^h2, h1+h2, h2*3, h1*5,
		)
		// Inject sparse const, sparse dict, sparse variable-length flat, and small variant fields.
		line = line[:len(line)-1]
		if r%4 == 0 {
			line = append(line, `,"sparse_const":"canary-only shared-every"`...)
		}
		if r%5 == 0 {
			line = fmt.Appendf(line, `,"sparse_dict":"sdict-%d common-small"`, r%6)
		}
		if r%8 == 0 {
			line = fmt.Appendf(line, `,"sparse_flat":"sflat-%04x %s overlap-tok"`, r, strings.Repeat("q", 1+r%11))
		}
		switch {
		case r%200 == 0:
			line = fmt.Appendf(line, `,"meta":["vtag-%d","overlap-tok","longword_%s"]`, r%5, strings.Repeat("z", 260))
		case r%4 == 0:
			line = fmt.Appendf(line, `,"meta":["vtag-%d","overlap-tok"]`, r%5)
		}
		// Add 24 extra small dict columns so small raw bytes easily exceed pagedFrom.
		for k := range 24 {
			line = fmt.Appendf(line, `,"sm_%02d":"k%02d-v%d shared-multi"`, k, k, (r+k)%9)
		}
		line = append(line, '}', '\n')
		if errs, _ := batch.AddNDJSON(line, 0, shred.Intake{}, nil); len(errs) != 0 {
			t.Fatalf("row %d: %v", r, errs[0].Err)
		}
	}

	return batch
}

func TestSmallWordIndexExactUnionAllEncodings(t *testing.T) {
	t.Parallel()
	const rows = 4096
	batch := buildSmallEncodingsBatch(t, rows, 0)

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Level: LevelFast})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if p.incompatFlags&IncompatSharedWordIndex == 0 {
		t.Fatal("expected IncompatSharedWordIndex flag to be set")
	}
	if !p.HasSharedWords(0) {
		t.Fatal("expected Part.HasSharedWords(0) == true")
	}

	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	if !b.HasSharedWords() {
		t.Fatal("expected Block.HasSharedWords() == true")
	}
	sx, err := b.SharedWords()
	if err != nil {
		t.Fatal(err)
	}
	if sx == nil || sx.Words() == 0 {
		t.Fatalf("expected non-empty SharedWords index, got %v", sx)
	}
	if sx.Entries() {
		t.Fatal("SharedWords must range over block rows, not dictionary entries")
	}

	// Verify we actually exercised multiple encodings among small columns.
	var sawConst, sawDict, sawFlat, sawTimed, sawSingle, sawVariant bool
	for i := range b.Columns() {
		ref := &b.Columns()[i]
		if b.OwnFilter(ref.PathID, ref.Kind) {
			continue
		}
		switch {
		case ref.Kind == vec.KindVariant:
			sawVariant = true
		case ref.Kind == vec.KindString:
			if ref.Const() {
				sawConst = true
			}
			if ref.Dict() {
				sawDict = true
			}
			if ref.SingleTokenLower() {
				sawSingle = true
			}
			if ref.enc == encFlat {
				sawFlat = true
			}
			if ref.enc == encTimed {
				sawTimed = true
			}
		}
	}
	if !sawConst || !sawDict || !sawFlat || !sawTimed || !sawSingle || !sawVariant {
		t.Fatalf("missing small column encodings: const=%v dict=%v flat=%v timed=%v single=%v variant=%v",
			sawConst, sawDict, sawFlat, sawTimed, sawSingle, sawVariant)
	}

	want, smallCols := wantSmallUnion(t, p, &b)
	if smallCols < 25 {
		t.Fatalf("expected >= 25 small columns, got %d", smallCols)
	}

	// Verify every listed word has exact sorted row union and exact row count.
	listed := make(map[string]struct{}, sx.Words())
	var prev []byte
	var got []uint32
	for i := 0; i < sx.Words(); i++ {
		word := sx.AppendWord(i, nil)
		if i > 0 && bytes.Compare(prev, word) >= 0 {
			t.Fatalf("directory word %d (%q) out of order after %q", i, word, prev)
		}
		if at, ok := sx.Find(word); !ok || at != i {
			t.Fatalf("Find(%q) = (%d, %v), want (%d, true)", word, at, ok, i)
		}
		prev = word
		ws := string(word)
		listed[ws] = struct{}{}
		wantRows, ok := want[ws]
		if !ok {
			t.Fatalf("listed word %q not present in any small column", ws)
		}
		if sx.Rows(i) != len(wantRows) {
			t.Fatalf("word %q: Rows()=%d, want %d", ws, sx.Rows(i), len(wantRows))
		}
		got, err = sx.AppendList(i, got[:0])
		if err != nil {
			t.Fatalf("AppendList(%q): %v", ws, err)
		}
		if !slices.Equal(got, wantRows) {
			t.Fatalf("word %q: got %d rows (first=%v), want %d rows (first=%v)",
				ws, len(got), got[:min(5, len(got))], len(wantRows), wantRows[:min(5, len(wantRows))])
		}
	}

	// Verify key multi-column / all-rows words are listed and exact.
	for _, must := range []string{"shared", "every", "common", "overlap", "canary", "svc0"} {
		if _, ok := listed[must]; !ok {
			t.Errorf("expected frequent small-column word %q to be listed", must)
		}
	}

	// Verify UnlistedSummary never gives a false negative for any omitted word
	// (including > 255 byte overflow tokens).
	for w := range want {
		if _, ok := listed[w]; ok {
			continue
		}
		if sx.CanSettlePrefix([]byte(w)) {
			t.Fatalf("omitted small-column word %q falsely settled as absent by CanSettlePrefix", w)
		}
		for pLen := 1; pLen <= min(len(w), 6); pLen++ {
			if sx.CanSettlePrefix([]byte(w[:pLen])) {
				t.Fatalf("prefix %q of omitted word %q falsely settled by CanSettlePrefix", w[:pLen], w)
			}
		}
	}

	// Verify Usage accounts for index.shared.directory and index.shared.lists
	// and sums exactly to part size.
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	if u.Regions["index.shared.directory"] == 0 || u.Regions["index.shared.lists"] == 0 {
		t.Fatalf("expected non-zero shared word index usage regions, got %+v", u.Regions)
	}
	var sum int64
	for _, n := range u.Regions {
		sum += n
	}
	for _, c := range u.Columns {
		sum += c.ChunkBytes + c.DirectoryBytes + c.FilterBytes
		if c.Dictionary != nil {
			sum += c.Dictionary.Bytes
		}
	}
	if sum != int64(len(buf.Bytes())) {
		t.Fatalf("Usage total %d != part size %d", sum, len(buf.Bytes()))
	}
}

func TestSmallWordIndexHashCollision(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Level: LevelFast})
	w.blockRows = 64

	// Directly insert two distinct folded words with the exact same token hash
	// into smallBuffers to exercise the extra collision table in internFolded
	// and buildSmallIndex.
	const sharedHash uint64 = 0xdeadbeefcafebabe
	wordA := []byte("collision_alpha_word")
	wordB := []byte("collision_beta_word")
	idA := w.small.internFolded(sharedHash, headOf(wordA), wordA)
	idB := w.small.internFolded(sharedHash, headOf(wordB), wordB)
	if idA == idB {
		t.Fatalf("colliding words got identical ID %d", idA)
	}
	if got := w.small.internFolded(sharedHash, headOf(wordA), wordA); got != idA {
		t.Fatalf("re-intern wordA = %d, want %d", got, idA)
	}
	if got := w.small.internFolded(sharedHash, headOf(wordB), wordB); got != idB {
		t.Fatalf("re-intern wordB = %d, want %d", got, idB)
	}

	// Assign disjoint rows to wordA (even rows) and wordB (odd rows).
	from := len(w.small.pairToks)
	for r := uint16(0); r < 64; r++ {
		if r%2 == 0 {
			w.small.pairToks = append(w.small.pairToks, idA)
		} else {
			w.small.pairToks = append(w.small.pairToks, idB)
		}
		w.small.pairIDs = append(w.small.pairIDs, r)
	}
	w.small.cols = append(w.small.cols, smallColumn{
		kind:      smallColFlat,
		length:    1024,
		rawBytes:  1024,
		pairsFrom: from,
		pairsTo:   len(w.small.pairToks),
	})

	idxBytes := w.buildSmallIndex(64 << 10)
	if len(idxBytes) == 0 {
		t.Fatal("expected non-empty small WordIndex bytes")
	}
	// Open raw WordIndex directly using bindWordDir.
	var x WordIndex
	ref := ColumnRef{index: uint32(len(idxBytes))}
	words, lists, wordBytes, ok := ref.indexShape(idxBytes)
	if !ok || words != 2 {
		t.Fatalf("indexShape ok=%v words=%d, want true, 2", ok, words)
	}
	if err := bindWordDir(idxBytes[lists:], words, lists, wordBytes, 8, 64, false, &x); err != nil {
		t.Fatal(err)
	}
	x.lists = idxBytes[:lists]
	ia, okA := x.Find(wordA)
	ib, okB := x.Find(wordB)
	if !okA || !okB || ia == ib {
		t.Fatalf("Find(A)=(%d,%v) Find(B)=(%d,%v)", ia, okA, ib, okB)
	}
	rowsA, err := x.AppendList(ia, nil)
	if err != nil {
		t.Fatal(err)
	}
	rowsB, err := x.AppendList(ib, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rowsA) != 32 || len(rowsB) != 32 {
		t.Fatalf("len(rowsA)=%d len(rowsB)=%d, want 32 each", len(rowsA), len(rowsB))
	}
	for i := range 32 {
		if rowsA[i] != uint32(2*i) || rowsB[i] != uint32(2*i+1) {
			t.Fatalf("mismatch at %d: A=%d B=%d", i, rowsA[i], rowsB[i])
		}
	}
}

func TestSmallWordIndexBudgetAndGating(t *testing.T) {
	t.Parallel()
	const rows = 4096
	batch := buildSmallEncodingsBatch(t, rows, 0)

	// 1. Default options: total WordIndex (large + small) must stay within block/16.
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Level: LevelFast})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	sharedIdxBytes := u.Regions["index.shared.directory"] + u.Regions["index.shared.lists"]
	var largeIdxBytes int64
	for _, c := range u.Columns {
		if a := c.Sections["index.directory"]; a != nil {
			largeIdxBytes += a.Bytes
		}
		if a := c.Sections["index.lists"]; a != nil {
			largeIdxBytes += a.Bytes
		}
	}
	var b0 Block
	if err := p.OpenBlock(0, &b0); err != nil {
		t.Fatal(err)
	}
	blockBytes := uint64(len(b0.data))
	b0.Release()
	if sharedIdxBytes == 0 || largeIdxBytes == 0 {
		t.Fatalf("expected both large (%d) and shared (%d) word indexes", largeIdxBytes, sharedIdxBytes)
	}
	// Budget is block/16 (with small rounding per column).
	if uint64(sharedIdxBytes+largeIdxBytes) > blockBytes/indexShare+1024 {
		t.Fatalf("total word index %d (large=%d shared=%d) exceeds block/16 (%d)",
			sharedIdxBytes+largeIdxBytes, largeIdxBytes, sharedIdxBytes, blockBytes/indexShare)
	}

	// 2. NoWordIndex disables shared small-column WordIndex and incompat flag.
	var noIdxBuf bytes.Buffer
	wNoIdx := NewWriter(&noIdxBuf, Options{Level: LevelFast, NoWordIndex: true})
	if err := wNoIdx.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := wNoIdx.Close(); err != nil {
		t.Fatal(err)
	}
	pNoIdx, err := Open(noIdxBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if pNoIdx.HasSharedWords(0) || pNoIdx.incompatFlags&IncompatSharedWordIndex != 0 {
		t.Fatalf("NoWordIndex must not emit shared word index or flag")
	}

	// 3. NoTokenFilter disables shared small-column WordIndex.
	var noTokBuf bytes.Buffer
	wNoTok := NewWriter(&noTokBuf, Options{Level: LevelFast, NoTokenFilter: true})
	if err := wNoTok.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := wNoTok.Close(); err != nil {
		t.Fatal(err)
	}
	pNoTok, err := Open(noTokBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if pNoTok.HasSharedWords(0) {
		t.Fatalf("NoTokenFilter must not emit shared word index")
	}

	// 4. NoWords path is excluded from the shared small-column WordIndex.
	var noWordsBuf bytes.Buffer
	wNW := NewWriter(&noWordsBuf, Options{Level: LevelFast, NoWords: []string{"dense_const"}})
	if err := wNW.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := wNW.Close(); err != nil {
		t.Fatal(err)
	}
	pNW, err := Open(noWordsBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var bNW Block
	if err := pNW.OpenBlock(0, &bNW); err != nil {
		t.Fatal(err)
	}
	defer bNW.Release()
	sxNW, err := bNW.SharedWords()
	if err != nil || sxNW == nil {
		t.Fatalf("expected SharedWords, got sx=%v err=%v", sxNW, err)
	}
	// "alpha" appears only in dense_const; must not be in SharedWords.
	if _, ok := sxNW.Find([]byte("alpha")); ok {
		t.Fatal("NoWords column word \"alpha\" must not appear in SharedWords")
	}
}

func TestSmallWordIndexMergeAndCopyBlock(t *testing.T) {
	t.Parallel()
	const rows = 2048
	b1 := buildSmallEncodingsBatch(t, rows, 0)
	b2Disjoint := buildSmallEncodingsBatch(t, rows, time.Hour)
	b2Overlap := buildSmallEncodingsBatch(t, rows, 500*time.Millisecond)

	writePart := func(batches ...*shred.Batch) *Part {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Level: LevelFast, Ordered: true})
		for _, b := range batches {
			if err := w.WriteBatch(b); err != nil {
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

	p1 := writePart(b1)
	p2Disjoint := writePart(b2Disjoint)
	p2Overlap := writePart(b2Overlap)

	// Merge both verbatim (hits copyBlock -> copySharedWordIndex) and interleaved
	// (hits decode + re-encode into merged blocks).
	for _, tc := range []struct {
		name       string
		second     *Part
		blockRows  int
		wantCopied int
	}{
		{"copyBlock", p2Disjoint, rows, 2},
		{"reencode", p2Overlap, rows, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			w := NewWriter(&out, Options{Level: LevelFast, Ordered: true})
			if err := Merge(w, []*Part{p1, tc.second}, tc.blockRows); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if w.copied != tc.wantCopied {
				t.Fatalf("copied=%d, want %d", w.copied, tc.wantCopied)
			}
			merged, err := Open(out.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			if !merged.HasSharedWords(0) {
				t.Fatal("merged part missing SharedWords")
			}
			for bi := 0; bi < merged.NumBlocks(); bi++ {
				var blk Block
				if err := merged.OpenBlock(bi, &blk); err != nil {
					t.Fatal(err)
				}
				sx, err := blk.SharedWords()
				if err != nil || sx == nil || sx.Words() == 0 {
					t.Fatalf("block %d: SharedWords sx=%v err=%v", bi, sx, err)
				}
				want, _ := wantSmallUnion(t, merged, &blk)
				var got []uint32
				for i := 0; i < sx.Words(); i++ {
					ws := string(sx.AppendWord(i, nil))
					got, err = sx.AppendList(i, got[:0])
					if err != nil {
						t.Fatalf("block %d word %q: %v", bi, ws, err)
					}
					if !slices.Equal(got, want[ws]) {
						t.Fatalf("block %d word %q: len(got)=%d len(want)=%d", bi, ws, len(got), len(want[ws]))
					}
				}
				blk.Release()
			}
		})
	}
}

func TestSmallWordIndexRemoteRecheckAndProbe(t *testing.T) {
	t.Parallel()
	const rows = 4096
	batch := buildSmallEncodingsBatch(t, rows, 0)

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Level: LevelFast})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	// Open via MockRemoteSource with transient corruption on shared word dir
	// to verify CRC check + RangeInvalidator retry + Recheck.
	src := newMockRemoteSource(raw, remoteS3Policy())
	p, err := OpenSource(context.Background(), src, TailHint{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close() }()

	if !p.HasSharedWords(0) {
		t.Fatal("remote part missing SharedWords")
	}
	loc := p.sharedWords[0]
	if loc.dirLen == 0 || loc.listsLen == 0 {
		t.Fatalf("expected non-zero sharedWords[0], got %+v", loc)
	}
	g := &p.groups[p.groupOf(0)]
	dirAbsOff := int64(g.wordDirsOff) + int64(loc.dirOff)

	// Corrupt the shared word directory once; Open/SharedWords must invalidate & retry.
	src.corruptOnce = func(off, length int64) bool {
		return off == dirAbsOff && length == int64(loc.dirLen)
	}

	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	// Verify ProbeSearch splits large own-filter columns from shared small-column filter.
	var probe SearchProbe
	fp := FilterProbe{Hashes: tokenfilter.AppendHashes(nil, []byte("canary"))}
	if err := b.ProbeSearch(&probe, fp, nil); err != nil {
		t.Fatal(err)
	}
	if !probe.SharedMay {
		t.Fatal("expected ProbeSearch.SharedMay == true for small-column word \"canary\"")
	}
	if len(probe.OwnRefs) != 0 {
		t.Fatalf("expected 0 large own-filter matches for small-only word \"canary\", got %d", len(probe.OwnRefs))
	}

	// Verify AheadSharedWords triggers prefetch and SharedWords recovers after corruptOnce.
	b.AheadSharedWords(false)
	sx, err := b.SharedWords()
	if err != nil || sx == nil {
		t.Fatalf("SharedWords failed after transient corruption: sx=%v err=%v", sx, err)
	}
	i, ok := sx.Find([]byte("canary"))
	if !ok {
		t.Fatal("expected \"canary\" in remote SharedWords")
	}
	got, err := sx.AppendList(i, nil)
	if err != nil || len(got) != rows/4 {
		t.Fatalf("AppendList(\"canary\") len=%d err=%v, want %d", len(got), err, rows/4)
	}
	if len(src.invalidations) == 0 {
		t.Fatal("expected RangeInvalidator to be called on transient corruption")
	}

	// Verify Recheck clears sound bits and re-validates shared words.
	p.Recheck()
	src.corruptAlways = func(off, length int64) bool {
		return off == dirAbsOff && length == int64(loc.dirLen)
	}
	b.Release()
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	if _, err := b.SharedWords(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt after persistent corruption + Recheck, got %v", err)
	}
}

func TestSmallWordIndexCorruptSection(t *testing.T) {
	t.Parallel()
	const rows = 4096
	batch := buildSmallEncodingsBatch(t, rows, 0)
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Level: LevelFast})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	// Clear IncompatSharedWordIndex while SEC_SHARED_WORDS is still present.
	corrupt := bytes.Clone(raw)
	rewriteV1Trailer(corrupt, func(tr *trailerV1) {
		tr.incompatFlags &^= IncompatSharedWordIndex
	})
	if _, err := Open(corrupt); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("clearing IncompatSharedWordIndex with SEC_SHARED_WORDS present: got %v, want ErrCorrupt", err)
	}
}
