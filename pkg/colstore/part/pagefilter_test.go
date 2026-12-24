package part

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestPageFilterWidthsAndProbing(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		pages     int
		wantWidth uint8
	}{
		{2, 1},
		{8, 1},
		{9, 2},
		{16, 2},
		{17, 4},
		{32, 4},
		{33, 8},
		{64, 8},
	} {
		t.Run(fmt.Sprintf("pages_%d", tc.pages), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewSource(7 + int64(tc.pages)))
			if got := pageFilterMaskBytes(tc.pages); got != tc.wantWidth {
				t.Fatalf("pageFilterMaskBytes(%d) = %d, want %d", tc.pages, got, tc.wantWidth)
			}
			// Build a synthetic writer state with 10 unlisted tokens per page,
			// including hash == 0 to verify zero-hash normalization.
			w := NewWriter(&bytes.Buffer{}, Options{})
			defer func() { _ = w.Close() }()
			const perPage = 10
			values := tc.pages * perPage
			w.ix.pageCuts = w.ix.pageCuts[:0]
			for range tc.pages {
				w.ix.pageCuts = append(w.ix.pageCuts, perPage)
			}
			w.ix.keyHashes = w.ix.keyHashes[:0]
			w.ix.pairTokens = w.ix.pairTokens[:0]
			w.ix.pairIDs = w.ix.pairIDs[:0]

			type pair struct {
				h    uint64
				page int
			}
			var inserted []pair
			for pg := range tc.pages {
				for j := range perPage {
					h := rng.Uint64()
					if pg == 0 && j == 0 {
						h = 0 // test zero-hash normalization
					}
					tokIdx := uint32(len(w.ix.keyHashes))
					w.ix.keyHashes = append(w.ix.keyHashes, h)
					w.ix.pairTokens = append(w.ix.pairTokens, tokIdx)
					w.ix.pairIDs = append(w.ix.pairIDs, uint32(pg*perPage+j))
					inserted = append(inserted, pair{h: h, page: pg})
				}
			}
			col := &indexColumn{
				from:        0,
				to:          len(w.ix.pairTokens),
				keysFrom:    0,
				keysTo:      len(w.ix.keyHashes),
				values:      values,
				cutsFrom:    0,
				cutsTo:      tc.pages,
				rawBytes:    max(values*256, 1<<20),
				pagesStored: max(values*128, 512<<10),
			}
			enc := w.buildPageFilter(col, nil, nil)
			if len(enc) == 0 {
				t.Fatalf("expected non-empty page filter for %d pages", tc.pages)
			}
			rest, n, ok := skipPageFilter(enc)
			if !ok || n != len(enc) || len(rest) != 0 {
				t.Fatalf("skipPageFilter failed: ok=%v n=%d len=%d rest=%d", ok, n, len(enc), len(rest))
			}
			pf, ok := parsePageFilterTail(append([]byte("front-prefix"), enc...))
			if !ok {
				t.Fatal("parsePageFilterTail failed")
			}
			if pf.maskBytes != tc.wantWidth || int(pf.pages) != tc.pages {
				t.Fatalf("header = (%dB, %d pages), want (%dB, %d pages)", pf.maskBytes, pf.pages, tc.wantWidth, tc.pages)
			}
			// Zero false negatives for every inserted (hash, page) pair.
			for _, p := range inserted {
				got := pf.probe([]uint64{p.h}, false)
				if got&(uint64(1)<<uint(p.page)) == 0 {
					t.Fatalf("false negative for hash=%#x on page %d (mask=%#x)", p.h, p.page, got)
				}
			}
			// OR probe must include both pages.
			pA, pB := inserted[0], inserted[len(inserted)-1]
			orMask := pf.probe([]uint64{pA.h, pB.h}, true)
			wantBits := (uint64(1) << uint(pA.page)) | (uint64(1) << uint(pB.page))
			if orMask&wantBits != wantBits {
				t.Fatalf("OR probe missing bits: got %#x want bits %#x", orMask, wantBits)
			}
			// Corrupt header/trailer rejection.
			for _, bad := range [][]byte{
				enc[:len(enc)-1],
				func() []byte { c := slices.Clone(enc); c[0] ^= 0x80; return c }(),
				func() []byte { c := slices.Clone(enc); c[len(c)-1] ^= 0x01; return c }(),
				func() []byte { c := slices.Clone(enc); c[1] = 1; c[len(c)-3] = 1; return c }(),
				func() []byte {
					c := slices.Clone(enc)
					binary.LittleEndian.PutUint16(c[2:4], 4)
					binary.LittleEndian.PutUint16(c[len(c)-2:], 4)
					return c
				}(),
			} {
				if _, _, ok := skipPageFilter(bad); ok {
					t.Errorf("skipPageFilter unexpectedly accepted corrupt filter")
				}
				if _, ok := parsePageFilterTail(bad); ok {
					t.Errorf("parsePageFilterTail unexpectedly accepted corrupt filter")
				}
			}
		})
	}
}

// TestPageFilterAllPagesUnlistedToken verifies that an unlisted token appearing
// on every single page (including 32 and 64 pages, where its bitmask equals
// all-ones) is not mistaken for a listed token and is preserved in the filter.
func TestPageFilterAllPagesUnlistedToken(t *testing.T) {
	t.Parallel()
	for _, pages := range []int{32, 64} {
		t.Run(fmt.Sprintf("pages=%d", pages), func(t *testing.T) {
			t.Parallel()
			w := NewWriter(new(bytes.Buffer), Options{})
			w.resetIndexes()
			const perPage = 4
			values := pages * perPage
			w.ix.pageCuts = make([]int, pages)
			for p := range pages {
				w.ix.pageCuts[p] = perPage
			}
			// Token 0 is listed on all pages; token 1 is unlisted on all pages;
			// tokens 2..N are unique unlisted tokens on single pages to keep
			// filter density low enough to emit.
			const listedHash = uint64(0x1111111111111111)
			const allPagesUnlistedHash = uint64(0x2222222222222222)
			w.ix.keyHashes = append(w.ix.keyHashes, listedHash, allPagesUnlistedHash)
			for p := range pages {
				w.ix.pairTokens = append(w.ix.pairTokens, 0, 1)
				w.ix.pairIDs = append(w.ix.pairIDs, uint32(p*perPage), uint32(p*perPage))
				h := uint64(0xabc0000 + p*17 + 1)
				tokIdx := uint32(len(w.ix.keyHashes))
				w.ix.keyHashes = append(w.ix.keyHashes, h)
				w.ix.pairTokens = append(w.ix.pairTokens, tokIdx)
				w.ix.pairIDs = append(w.ix.pairIDs, uint32(p*perPage+1))
			}
			listed := make(vec.Bitmap, vec.BitmapWords(len(w.ix.keyHashes)))
			listed.Set(0)
			col := &indexColumn{
				from:        0,
				to:          len(w.ix.pairTokens),
				keysFrom:    0,
				keysTo:      len(w.ix.keyHashes),
				values:      values,
				cutsFrom:    0,
				cutsTo:      pages,
				rawBytes:    1 << 20,
				pagesStored: 512 << 10,
			}
			enc := w.buildPageFilter(col, listed, nil)
			if len(enc) == 0 {
				t.Fatalf("expected non-empty page filter for %d pages", pages)
			}
			pf, ok := parsePageFilterTail(enc)
			if !ok {
				t.Fatal("parsePageFilterTail failed")
			}
			wantAll := ^uint64(0) >> (64 - uint(pages))
			if got := pf.probe([]uint64{allPagesUnlistedHash}, false); got != wantAll {
				t.Fatalf("all-pages unlisted token mask = %#x, want %#x", got, wantAll)
			}
		})
	}
}

// buildPageFilterTestPart builds a part containing dense flat string, sparse
// flat string (inline + shared presence), paged dict string, and paged variant
// columns, each with both frequent listed words and rare unlisted words.
func buildPageFilterTestPart(t *testing.T, opts Options, baseTime int64) []byte {
	t.Helper()
	const rows = 4096
	rng := rand.New(rand.NewSource(17))
	common := strings.Fields("alpha beta gamma delta epsilon zeta eta theta iota kappa common shared token")
	vocab := make([]string, 4000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("rare%04d", i)
	}
	// 700 distinct long dictionary entries (>pageValues and >200 KiB raw -> multi-page encDict)
	// with realistic text + rare words so WordIndex leaves rare tokens unlisted.
	dictEntries := make([]string, 700)
	for i := range dictEntries {
		var sb strings.Builder
		fmt.Fprintf(&sb, "dictentry %s ", common[i%len(common)])
		for range 3 {
			fmt.Fprintf(&sb, "%s ", vocab[rng.Intn(len(vocab))])
		}
		for range 35 {
			sb.WriteString(common[rng.Intn(len(common))])
			sb.WriteByte(' ')
		}
		if i == 10 {
			sb.WriteString("dictneedle ")
		}
		if i == 680 {
			sb.WriteString("dictother ")
		}
		dictEntries[i] = sb.String()
	}

	b := shred.NewBatch(shred.Options{})
	for r := range rows {
		var txt strings.Builder
		for k := range 12 {
			if k > 0 {
				txt.WriteByte(' ')
			}
			txt.WriteString(common[rng.Intn(len(common))])
		}
		for range 3 {
			txt.WriteByte(' ')
			txt.WriteString(vocab[rng.Intn(len(vocab))])
		}
		if r == 200 {
			txt.WriteString(" quasar")
		}
		if r == 3901 {
			txt.WriteString(" pulsar")
		}
		dictIdx := r % len(dictEntries)
		if r == rows/64 {
			dictIdx = 0
		}
		var doc strings.Builder
		fmt.Fprintf(&doc, `{"flat":%q,"dict":%q`, txt.String(), dictEntries[dictIdx])
		if r%2 == 0 {
			var sp strings.Builder
			sp.WriteString(txt.String())
			if r == 400 {
				sp.WriteString(" nebula")
			}
			// Two columns sharing identical even-row presence trigger flagSharedPresence.
			fmt.Fprintf(&doc, `,"sparse_shared":%q,"sparse_peer":%d`, sp.String(), r)
		}
		if r%3 != 0 {
			fmt.Fprintf(&doc, `,"sparse_inline":%q`, txt.String())
		}
		var vtxt strings.Builder
		vtxt.WriteString(txt.String())
		if r == 3500 {
			vtxt.WriteString(" magnetar")
		}
		fmt.Fprintf(&doc, `,"arr":[%q,%q]}`, common[r%len(common)], vtxt.String())
		if err := b.AddJSON([]byte(doc.String()), baseTime+int64(r)*1000); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	w.pageBytes = 32 << 10
	if err := w.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return bytes.Clone(buf.Bytes())
}

func TestScanFilteredPagesLocalAndRemote(t *testing.T) {
	t.Parallel()
	raw := buildPageFilterTestPart(t, Options{Level: LevelCompact}, int64(1700000000)*1e9)
	localPart, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	if localPart.IncompatFlags()&IncompatPageFilter == 0 {
		t.Fatalf("expected IncompatPageFilter set, got %#x", localPart.IncompatFlags())
	}

	// Verify Usage accounts for page.filter / dict.page.filter cleanly with zero unparsed bytes.
	var u Usage
	if err := localPart.AddUsage(&u, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	var sawFlatPF, sawDictPF bool
	for _, cu := range u.Columns {
		if cu.Sections["unparsed"] != nil && cu.Sections["unparsed"].Bytes > 0 {
			t.Fatalf("unexpected unparsed bytes in usage: %+v", cu.Sections["unparsed"])
		}
		if cu.Sections["page.filter"] != nil && cu.Sections["page.filter"].Bytes > 0 {
			sawFlatPF = true
		}
		if cu.Sections["dict.page.filter"] != nil && cu.Sections["dict.page.filter"].Bytes > 0 {
			sawDictPF = true
		}
	}
	if !sawFlatPF || !sawDictPF {
		t.Fatalf("expected both flat and dict page.filter sections in Usage, got flat=%v dict=%v", sawFlatPF, sawDictPF)
	}

	// Verify both local mmap and remote PartSource paths.
	src := newMockRemoteSource(raw, IOPolicy{MinReadSize: 4096, CoalesceGap: 32 << 10, MaxReadSize: 4 << 20})
	remotePart, err := OpenSource(context.Background(), src, localPart.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = remotePart.Close() }()

	for _, mode := range []struct {
		name string
		p    *Part
	}{
		{"local", localPart},
		{"remote", remotePart},
	} {
		t.Run(mode.name, func(t *testing.T) {
			var b Block
			if err := mode.p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			defer b.Release()

			for _, colCase := range []struct {
				path    string
				kind    vec.Kind
				needle  string
				other   string
				wantHit bool
			}{
				{"flat", vec.KindString, "quasar", "pulsar", true},
				{"sparse_shared", vec.KindString, "nebula", "pulsar", true},
				{"sparse_inline", vec.KindString, "pulsar", "quasar", true},
				{"dict", vec.KindString, "dictneedle", "dictother", true},
				{"arr", vec.KindVariant, "magnetar", "quasar", true},
			} {
				id, ok := mode.p.PathID(colCase.path)
				if !ok {
					t.Fatalf("missing path %q", colCase.path)
				}
				ref, ok := b.Column(id, colCase.kind)
				if !ok || !ref.Paged() || !ref.HasPageFilter() {
					t.Fatalf("%s/%s: expected Paged && HasPageFilter, got ok=%v paged=%v pf=%v",
						colCase.path, colCase.kind, ok, ref != nil && ref.Paged(), ref != nil && ref.HasPageFilter())
				}

				// Full decode ground truth.
				var full vec.Column
				if colCase.path == "dict" {
					if ok, err := b.DecodeEntries(ref, &full); err != nil || !ok {
						t.Fatalf("%s DecodeEntries: ok=%v err=%v", colCase.path, ok, err)
					}
				} else {
					if err := b.DecodeValues(ref, &full); err != nil {
						t.Fatalf("%s DecodeValues: %v", colCase.path, err)
					}
				}
				if colCase.kind == vec.KindString {
					var lensCol vec.Column
					if ok, err := b.DecodeLengths(ref, &lensCol); err != nil || !ok {
						t.Fatalf("%s DecodeLengths: ok=%v err=%v", colCase.path, ok, err)
					}
				}
				nVals := len(full.Offsets) - 1
				var wantHits []int
				for i := range nVals {
					if bytes.Contains(full.Bytes(i), []byte(colCase.needle)) {
						wantHits = append(wantHits, i)
					}
				}
				if colCase.wantHit && len(wantHits) == 0 {
					t.Fatalf("%s: expected ground truth hit for %q", colCase.path, colCase.needle)
				}

				// Single unlisted token scan: must find every hit and skip pages.
				h := tokenfilter.AppendHashes(nil, []byte(colCase.needle))
				var gotHits []int
				read, pages, _, err := b.ScanFilteredPages(ref, h, func(firstVal int, offsets []uint32, data []byte) {
					for i := 0; i+1 < len(offsets); i++ {
						if bytes.Contains(data[offsets[i]:offsets[i+1]], []byte(colCase.needle)) {
							gotHits = append(gotHits, firstVal+i)
						}
					}
				})
				if err != nil {
					t.Fatalf("%s ScanFilteredPages: %v", colCase.path, err)
				}
				if !slices.Equal(gotHits, wantHits) {
					t.Fatalf("%s hits = %v, want %v", colCase.path, gotHits, wantHits)
				}
				if pages < 2 || read >= pages {
					t.Fatalf("%s expected partial page read, got read=%d pages=%d", colCase.path, read, pages)
				}

				// Two-token AND on tokens placed on distant pages: must skip all pages (or read strictly fewer).
				both := append(tokenfilter.AppendHashes(nil, []byte(colCase.needle)), tokenfilter.AppendHashes(nil, []byte(colCase.other))...)
				bothRead, bothPages, _, err := b.ScanFilteredPages(ref, both, func(int, []uint32, []byte) {})
				if err != nil {
					t.Fatalf("%s ScanFilteredPages(AND): %v", colCase.path, err)
				}
				if bothRead > read || bothPages != pages {
					t.Fatalf("%s AND read=%d/%d should not exceed single-token read=%d/%d", colCase.path, bothRead, bothPages, read, pages)
				}

				// OR scan of two tokens must find hits of both.
				var wantOr []int
				for i := range nVals {
					v := full.Bytes(i)
					if bytes.Contains(v, []byte(colCase.needle)) || bytes.Contains(v, []byte(colCase.other)) {
						wantOr = append(wantOr, i)
					}
				}
				var gotOr []int
				orRead, orPages, _, err := b.ScanFilteredPagesAny(ref, both, func(firstVal int, offsets []uint32, data []byte) {
					for i := 0; i+1 < len(offsets); i++ {
						v := data[offsets[i]:offsets[i+1]]
						if bytes.Contains(v, []byte(colCase.needle)) || bytes.Contains(v, []byte(colCase.other)) {
							gotOr = append(gotOr, firstVal+i)
						}
					}
				})
				if err != nil {
					t.Fatalf("%s ScanFilteredPagesAny: %v", colCase.path, err)
				}
				if !slices.Equal(gotOr, wantOr) {
					t.Fatalf("%s OR hits = %v, want %v", colCase.path, gotOr, wantOr)
				}
				if orPages != pages || orRead == 0 {
					t.Fatalf("%s unexpected OR read=%d/%d", colCase.path, orRead, orPages)
				}
			}
		})
	}
	if src.doubleReleased != 0 || len(src.active) != 0 {
		t.Fatalf("remote source pin leak/double release: active=%d double=%d", len(src.active), src.doubleReleased)
	}
}

func TestPageFilterCopyBlockAndMergePreservesFlag(t *testing.T) {
	t.Parallel()
	raw1 := buildPageFilterTestPart(t, Options{Level: LevelFast, Ordered: true}, int64(1700000000)*1e9)
	raw2 := buildPageFilterTestPart(t, Options{Level: LevelFast, Ordered: true}, int64(1700000010)*1e9)
	p1, err := Open(raw1)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := Open(raw2)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		opts Options
	}{
		{"copy_with_filters", Options{Level: LevelFast, Ordered: true}},
		{"copy_no_token_filter", Options{Level: LevelFast, Ordered: true, NoTokenFilter: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			mw := NewWriter(&out, tc.opts)
			if err := Merge(mw, []*Part{p1, p2}, 4096); err != nil {
				t.Fatal(err)
			}
			if err := mw.Close(); err != nil {
				t.Fatal(err)
			}
			merged, err := Open(out.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			if merged.IncompatFlags()&IncompatPageFilter == 0 {
				t.Fatalf("merged part missing IncompatPageFilter: %#x", merged.IncompatFlags())
			}
			var b Block
			for bi := range merged.NumBlocks() {
				if err := merged.OpenBlock(bi, &b); err != nil {
					t.Fatal(err)
				}
				id, _ := merged.PathID("flat")
				ref, ok := b.Column(id, vec.KindString)
				if !ok || !ref.HasPageFilter() {
					t.Fatalf("block %d flat missing HasPageFilter", bi)
				}
				var col vec.Column
				if err := b.Decode(ref, &col); err != nil {
					t.Fatalf("block %d Decode: %v", bi, err)
				}
				h := tokenfilter.AppendHashes(nil, []byte("quasar"))
				hits := 0
				read, pages, _, err := b.ScanFilteredPages(ref, h, func(_ int, offsets []uint32, data []byte) {
					for i := 0; i+1 < len(offsets); i++ {
						if bytes.Contains(data[offsets[i]:offsets[i+1]], []byte("quasar")) {
							hits++
						}
					}
				})
				if err != nil || hits == 0 || read >= pages {
					t.Fatalf("block %d ScanFilteredPages: hits=%d read=%d/%d err=%v", bi, hits, read, pages, err)
				}
			}
		})
	}
}

func TestPageFilterCorruptionRejected(t *testing.T) {
	t.Parallel()
	raw := buildPageFilterTestPart(t, Options{Level: LevelCompact}, int64(1700000000)*1e9)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("flat")
	ref, ok := b.Column(id, vec.KindString)
	if !ok || !ref.HasPageFilter() {
		t.Fatal("expected flat column with flagPageFilter")
	}

	// Flip a byte inside the page filter (at end of front) and verify every
	// reader rejects it via frontCRC / chunk CRC.
	corrupt := slices.Clone(raw)
	corrupt[b.start+int(ref.off+ref.front)-1] ^= 0x01
	q, err := Open(corrupt)
	if err != nil {
		t.Fatal(err)
	}
	var qb Block
	if err := q.OpenBlock(0, &qb); err != nil {
		t.Fatal(err)
	}
	qref, _ := qb.Column(id, vec.KindString)
	h := tokenfilter.AppendHashes(nil, []byte("quasar"))
	if _, _, _, err := qb.ScanFilteredPages(qref, h, func(int, []uint32, []byte) {}); err != ErrCorrupt {
		t.Fatalf("ScanFilteredPages on corrupted page filter = %v, want ErrCorrupt", err)
	}
	if _, err := qb.DecodeLengths(qref, new(vec.Column)); err != ErrCorrupt {
		t.Fatalf("DecodeLengths on corrupted page filter = %v, want ErrCorrupt", err)
	}
	if err := qb.Decode(qref, new(vec.Column)); err != ErrCorrupt {
		t.Fatalf("Decode on corrupted page filter = %v, want ErrCorrupt", err)
	}
}
