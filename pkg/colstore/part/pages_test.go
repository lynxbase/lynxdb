package part

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestPageCutsFollowOneRule(t *testing.T) {
	t.Parallel()
	sum := func(cuts []int) int {
		n := 0
		for _, c := range cuts {
			n += c
		}

		return n
	}
	lens := func(n int, size int64) []int64 {
		out := make([]int64, n)
		for i := range out {
			out[i] = size
		}

		return out
	}
	cases := []struct {
		name  string
		lens  []int64
		pages int
	}{
		// 16,384 values of 100 bytes: 256 KiB takes 2,622 of them (6 full + 1 tail).
		{"short values", lens(16384, 100), 7},
		{"tiny values", lens(16384, 10), 1},
		// 64 MiB in values of 4 KiB: 1 MiB target takes 256 of them -> 64 pages.
		{"long values", lens(16384, 4096), 64},
		// 128 MiB in the most rows a block holds: pages of 2 MiB.
		{"many values", lens(1<<16, 2048), 64},
		// Pages close at four times the target before 256 values.
		{"values near the cap", lens(200, 300<<10), 17},
		{"one value", lens(1, 5), 1},
	}
	for _, c := range cases {
		cuts := pageCuts(nil, c.lens, pageBytes)
		if len(cuts) != c.pages || sum(cuts) != len(c.lens) {
			t.Errorf("%s: %d pages of %d values, want %d pages of %d", c.name, len(cuts), sum(cuts), c.pages, len(c.lens))
		}
	}
	r := rand.New(rand.NewSource(4))
	// The cuts are of one goroutine: under the race detector a quarter.
	random := 2000
	if raceDetector {
		random = 500
	}
	for range random {
		lens := make([]int64, 1+r.Intn(1<<16))
		for i := range lens {
			lens[i] = int64(r.ExpFloat64() * float64([]int{10, 100, 10000, 1 << 20}[r.Intn(4)]))
		}
		if cuts := pageCuts(nil, lens, pageBytes); len(cuts) > maxPages || sum(cuts) != len(lens) {
			t.Fatalf("%d values in %d pages holding %d", len(lens), len(cuts), sum(cuts))
		}
	}
	// A value far longer than a page is a page of its own.
	long := append(lens(3000, 50), 8<<20)
	long = append(long, lens(3000, 50)...)
	cuts := pageCuts(nil, long, pageBytes)
	found := false
	at := 0
	for _, c := range cuts {
		if at <= 3000 && 3000 < at+c {
			found = c == 1
		}
		at += c
	}
	if !found || at != len(long) {
		t.Errorf("a value of 8 MiB shares its page: %v", cuts)
	}
}

// pagedDocs returns documents whose text columns are paged: a flat column of
// free text, a sparse one, a dictionary of long entries, a variant and a
// value longer than a page.
func pagedDocs(n int) []string {
	r := rand.New(rand.NewSource(3))
	words := strings.Fields("the quick brown fox jumps over lazy dog error failed timeout payment order cache")
	// Few enough entries for a dictionary, long enough for pages of them.
	entries := make([]string, 300)
	for i := range entries {
		entries[i] = fmt.Sprintf("entry %d of a dictionary whose entries take more than a page %s %s", i,
			words[i%len(words)], strings.Repeat(words[i%7]+" "+words[i%5]+" ", 12))
	}
	docs := make([]string, n)
	for i := range docs {
		var b strings.Builder
		for k := 0; k < 8+r.Intn(20); k++ {
			b.WriteString(words[r.Intn(len(words))])
			b.WriteByte(' ')
		}
		doc := fmt.Sprintf(`{"text":%q,"dict":%q`, b.String(), entries[r.Intn(len(entries))])
		if i%3 == 0 {
			doc += fmt.Sprintf(`,"sparse":%q`, b.String())
		}
		if i%5 == 0 {
			doc += fmt.Sprintf(`,"arr":[%q,%q]`, words[i%len(words)], b.String())
		}
		if i == n/2 {
			doc += fmt.Sprintf(`,"huge":%q`, strings.Repeat("x", 3<<20))
		}
		docs[i] = doc + "}"
	}

	return docs
}

// smallPages has a writer cut pages of 64 KiB, so that test text fills many.
func smallPages(w *Writer) { w.pageBytes = 64 << 10 }

func TestPagedColumnsDecodeWhole(t *testing.T) {
	t.Parallel()
	docs := pagedDocs(20000)
	p := buildTuned(t, docs, 16384, Options{}, smallPages)
	got, _ := readAll(t, p)
	if len(got) != len(docs) {
		t.Fatalf("%d rows, want %d", len(got), len(docs))
	}
	for i := range docs {
		if !sameJSON(t, got[i], docs[i]) {
			t.Fatalf("row %d\n got  %s\n want %s", i, got[i], docs[i])
		}
	}
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	paged := map[string]bool{}
	for _, ref := range b.Columns() {
		if ref.flags&flagPaged == 0 {
			continue
		}
		// A page holds at least pageValues values, more than the entries.
		var pt pageTable
		if err := b.pages(&ref, &pt); err != nil || len(pt.values) < 2 && ref.enc != encDict {
			t.Fatalf("%s: %d pages, %v", p.Paths()[ref.PathID], len(pt.values), err)
		}
		paged[p.Paths()[ref.PathID]+"/"+ref.Kind.String()] = true
		var c vec.Column
		if err := b.Decode(&ref, &c); err != nil {
			t.Fatal(err)
		}
		if size := b.dataSize(&ref); int(size) != len(c.Data) {
			t.Errorf("%s: data size %d, decoded %d", p.Paths()[ref.PathID], size, len(c.Data))
		}
		if ref.enc == encDict {
			var e vec.Column
			if ok, err := b.DecodeEntries(&ref, &e); !ok || err != nil || e.Rows != c.DictLen() {
				t.Errorf("%s: entries %v %v, %d of %d", p.Paths()[ref.PathID], ok, err, e.Rows, c.DictLen())
			}
		}
	}
	for _, want := range []string{"text/string", "dict/string", "sparse/string", "arr/variant"} {
		if !paged[want] {
			t.Errorf("%s is not paged; paged: %v", want, paged)
		}
	}
}

// pages parses the table of the paged section of the column of ref, the
// values of a flat chunk or the entries of a dictionary, into t.
func (b *Block) pages(ref *ColumnRef, t *pageTable) error {
	if ref.bad || ref.flags&flagPaged == 0 {
		return ErrCorrupt
	}
	chunk := b.data[ref.off+ref.front : ref.off+ref.length]
	payload, _, stored, err := readBlob(chunk, nil)
	if err != nil || !stored {
		return ErrCorrupt
	}
	if _, ok := parsePages(payload, t); !ok {
		return ErrCorrupt
	}

	return nil
}

// TextOf gives the values of any rows or entries, reading their pages alone.
func TestTextOfReadsTheValuesOfItsPages(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	r := rand.New(rand.NewSource(5))
	seen := map[string]bool{}
	for i := 0; i < p.NumBlocks(); i++ {
		var b Block
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			if ref.flags&flagPaged == 0 || ref.Kind != vec.KindString {
				continue
			}
			var c vec.Column
			if err := b.Decode(&ref, &c); err != nil {
				t.Fatal(err)
			}
			var all []uint32
			value := c.Bytes
			if c.Layout == vec.Dict {
				for e := 0; e < c.DictLen(); e++ {
					all = append(all, uint32(e))
				}
				value = c.DictValue
			} else {
				for row := 0; row < b.Rows; row++ {
					if c.IsValid(row) {
						all = append(all, uint32(row))
					}
				}
			}
			for _, share := range []int{1, 3, 50, 1000} {
				b.d.clearPageCache()
				var ids []uint32
				for _, id := range all {
					if r.Intn(share) == 0 {
						ids = append(ids, id)
					}
				}
				var got vec.Column
				read, pages, err := b.TextOf(&ref, ids, &got)
				if err != nil || read > pages || len(ids) > 0 && read == 0 {
					t.Fatalf("%d of %d pages read: %v", read, pages, err)
				}
				for k, id := range ids {
					if string(got.Data[got.Offsets[k]:got.Offsets[k+1]]) != string(value(int(id))) {
						t.Fatalf("%s block %d: value %d of %d differs", p.Paths()[ref.PathID], i, id, len(ids))
					}
				}
			}
			seen[p.Paths()[ref.PathID]] = true
		}
	}
	for _, want := range []string{"text", "dict", "sparse"} {
		if !seen[want] {
			t.Errorf("%s was not read; read %v", want, seen)
		}
	}
}

// Damage to a page fails a read of its values and of no other page's.
func TestTextOfChecksTheTextOfItsPages(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, _ := p.PathID("text")
	ref, _ := b.Column(id, vec.KindString)
	var pt pageTable
	if err := b.pages(ref, &pt); err != nil || len(pt.values) < 3 {
		t.Fatalf("%d pages, %v", len(pt.values), err)
	}
	// The last byte of the second page's section.
	at := b.start + int(ref.off+ref.length) - len(pt.body) + int(pt.sizes[0]+pt.sizes[1]) - 1
	data := slices.Clone(p.data)
	data[at] ^= 0x01
	q, err := Open(data)
	if err != nil {
		t.Fatal(err)
	}
	var d Block
	if err := q.OpenBlock(0, &d); err != nil {
		t.Fatal(err)
	}
	ref, _ = d.Column(id, vec.KindString)
	var c vec.Column
	first, second := uint32(0), pt.values[0]
	if read, _, err := d.TextOf(ref, []uint32{first}, &c); err != nil || read != 1 {
		t.Errorf("the first page: %d read, %v", read, err)
	}
	if _, _, err := d.TextOf(ref, []uint32{second}, &c); err == nil {
		t.Error("the damaged second page read")
	}
}

// A paged section whose head names a compressed kind, as a flipped byte
// can make it, fails TextOf as corrupt: the section is read stored.
func TestTextOfRejectsAPageSectionHeadOfAnotherKind(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var b Block
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			if ref.flags&flagPaged == 0 || ref.enc != encFlat || ref.Kind != vec.KindString {
				continue
			}
			// The head lies after the front: a zstd section of no bytes
			// that decodes into none.
			at := b.start + int(ref.off+ref.front)
			data := slices.Clone(p.data)
			data[at], data[at+1] = blobZstd, 0
			q, err := Open(data)
			if err != nil {
				t.Fatal(err)
			}
			var c Block
			if err := q.OpenBlock(k, &c); err != nil {
				t.Fatal(err)
			}
			bad, _ := c.Column(ref.PathID, ref.Kind)
			if _, _, err := c.TextOf(bad, []uint32{0}, new(vec.Column)); err != ErrCorrupt {
				t.Fatalf("TextOf of a section head of another kind: %v", err)
			}

			return
		}
	}
	t.Fatal("no paged flat column")
}

// A paged section of more pages than a column holds is corrupt.
func TestPagedSectionsOfMorePagesThanAColumnHoldsAreCorrupt(t *testing.T) {
	t.Parallel()
	for _, pages := range []int{maxPages, maxPages + 1} {
		data, lens, cuts := make([]byte, pages), make([]int64, pages), make([]int, pages)
		for i := range pages {
			data[i], lens[i], cuts[i] = byte('a'+i%26), 1, 1
		}
		var bc blobCodec
		var s encodeScratch
		payload, _, stored, err := readBlob(bc.appendPages(nil, data, lens, cuts, &s), nil)
		if err != nil || !stored {
			t.Fatalf("%d pages: %v", pages, err)
		}
		if _, ok := parsePages(payload, new(pageTable)); ok != (pages <= maxPages) {
			t.Errorf("a section of %d pages parses %v", pages, ok)
		}
	}
}

// TestTextOfDisjointSliceOffsets verifies that TextOf and decodePagedRows
// compute exact block-relative read-ahead spans without relying on t.body
// sharing the backing array or capacity of b.data.
func TestTextOfDisjointSliceOffsets(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"text", "sparse", "dict"} {
		id, ok := p.PathID(name)
		if !ok {
			t.Fatalf("missing path %q", name)
		}
		ref, ok := b.Column(id, vec.KindString)
		if !ok || ref.flags&flagPaged == 0 {
			t.Fatalf("column %q not paged", name)
		}
		var pt pageTable
		if err := b.pages(ref, &pt); err != nil || (len(pt.values) < 2 && ref.enc != encDict) || len(pt.values) == 0 {
			t.Fatalf("%s: %d pages, err=%v", name, len(pt.values), err)
		}
		ids := []uint32{0}
		if len(pt.values) >= 2 {
			ids = append(ids, pt.values[0])
		}
		if ref.flags&flagSparse != 0 && ref.enc == encFlat {
			var pres vec.Column
			if err := b.DecodePresence(ref, &pres); err != nil {
				t.Fatal(err)
			}
			ids = ids[:0]
			seen := 0
			for r := 0; r < b.Rows; r++ {
				if !pres.IsValid(r) {
					continue
				}
				if seen == 0 || seen == int(pt.values[0]) {
					ids = append(ids, uint32(r))
				}
				seen++
			}
		}

		// Capture read-ahead spans using b.data directly.
		var directAsked [][2]int
		p.ForgetReadAhead()
		p.SetReadAhead(func(off, n int) { directAsked = append(directAsked, [2]int{off, off + n}) })
		directAsked = directAsked[:0]
		var wantCol vec.Column
		wantRead, wantPages, err := b.TextOf(ref, ids, &wantCol)
		if err != nil {
			t.Fatalf("%s direct TextOf: %v", name, err)
		}

		// Run textOfChunk with a freshly cloned chunk having a disjoint backing
		// array and larger capacity than b.data (which previously underflowed
		// uint32(cap(b.data) - cap(t.body))).
		orig := b.data[ref.off : ref.off+ref.length]
		disjoint := make([]byte, len(orig), len(b.data)+len(orig)+4096)
		copy(disjoint, orig)

		var disjointAsked [][2]int
		p.ForgetReadAhead()
		p.SetReadAhead(func(off, n int) { disjointAsked = append(disjointAsked, [2]int{off, off + n}) })
		disjointAsked = disjointAsked[:0]
		b.d.clearPageCache()
		var gotCol vec.Column
		gotRead, gotPages, err := b.textOfChunk(ref, disjoint, ids, &gotCol)
		if err != nil {
			t.Fatalf("%s disjoint textOfChunk: %v", name, err)
		}
		if gotRead != wantRead || gotPages != wantPages {
			t.Fatalf("%s: read/pages = %d/%d, want %d/%d", name, gotRead, gotPages, wantRead, wantPages)
		}
		if !bytes.Equal(gotCol.Data, wantCol.Data) || !slices.Equal(gotCol.Offsets, wantCol.Offsets) {
			t.Fatalf("%s: disjoint TextOf data differs from direct", name)
		}
		if len(disjointAsked) == 0 {
			t.Fatalf("%s: expected non-empty read-ahead spans", name)
		}
		// Compare the page spans (directAsked includes frontSpans from TextOf).
		directPageSpans := directAsked[len(directAsked)-len(disjointAsked):]
		if !slices.Equal(disjointAsked, directPageSpans) {
			t.Fatalf("%s: disjoint spans %v != direct page spans %v", name, disjointAsked, directPageSpans)
		}
		for _, sp := range disjointAsked {
			if sp[0] < b.start+int(ref.off) || sp[1] > b.start+int(ref.off+ref.length) {
				t.Fatalf("%s: span %v out of chunk bounds [%d, %d]", name, sp, b.start+int(ref.off), b.start+int(ref.off+ref.length))
			}
		}

		// Also verify decodePagedRows on flat paged columns.
		if ref.enc == encFlat {
			p.ForgetReadAhead()
			var pagedRows, fullCol vec.Column
			if err := b.Decode(ref, &fullCol); err != nil {
				t.Fatal(err)
			}
			if err := b.decodePagedRows(ref, ids, &pagedRows); err != nil {
				t.Fatalf("%s decodePagedRows: %v", name, err)
			}
			for _, r := range ids {
				if !bytes.Equal(pagedRows.Bytes(int(r)), fullCol.Bytes(int(r))) {
					t.Fatalf("%s row %d differs in decodePagedRows", name, r)
				}
			}
		}
	}
	p.SetReadAhead(nil)
}

func TestTextOfBlockPageCache(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	textID, ok := p.PathID("text")
	if !ok {
		t.Fatal("missing text path")
	}
	sparseID, ok := p.PathID("sparse")
	if !ok {
		t.Fatal("missing sparse path")
	}
	textRef, ok := b.Column(textID, vec.KindString)
	if !ok {
		t.Fatal("missing text column")
	}
	sparseRef, ok := b.Column(sparseID, vec.KindString)
	if !ok {
		t.Fatal("missing sparse column")
	}

	var fullText vec.Column
	if err := b.Decode(textRef, &fullText); err != nil {
		t.Fatal(err)
	}
	var idsA, idsB []uint32
	for r := 0; r < b.Rows; r += 7 {
		idsA = append(idsA, uint32(r))
	}
	for r := 3; r < b.Rows; r += 11 {
		idsB = append(idsB, uint32(r))
	}

	var gotA, gotB vec.Column
	readA, pagesA, err := b.TextOf(textRef, idsA, &gotA)
	if err != nil {
		t.Fatal(err)
	}
	if pagesA < 2 || readA != pagesA {
		t.Fatalf("first TextOf: read=%d pages=%d, want all pages >= 2", readA, pagesA)
	}
	for k, id := range idsA {
		if !bytes.Equal(gotA.Bytes(k), fullText.Bytes(int(id))) {
			t.Fatalf("first TextOf mismatch at row %d", id)
		}
	}

	// Second TextOf on the same open block and column must reuse cached pages.
	readB, pagesB, err := b.TextOf(textRef, idsB, &gotB)
	if err != nil {
		t.Fatal(err)
	}
	if pagesB != pagesA || readB != 0 {
		t.Fatalf("cached TextOf: read=%d pages=%d, want 0/%d", readB, pagesB, pagesA)
	}
	for k, id := range idsB {
		if !bytes.Equal(gotB.Bytes(k), fullText.Bytes(int(id))) {
			t.Fatalf("cached TextOf mismatch at row %d", id)
		}
	}

	// Switching columns within the same block retains the previous column's pages.
	var fullSparse vec.Column
	if err := b.Decode(sparseRef, &fullSparse); err != nil {
		t.Fatal(err)
	}
	var sparseIDs []uint32
	for r := 0; r < b.Rows; r++ {
		if fullSparse.IsValid(r) {
			sparseIDs = append(sparseIDs, uint32(r))
			if len(sparseIDs) == 64 {
				break
			}
		}
	}
	var gotSparse vec.Column
	readS, _, err := b.TextOf(sparseRef, sparseIDs, &gotSparse)
	if err != nil {
		t.Fatal(err)
	}
	if readS == 0 {
		t.Fatalf("expected column switch to read pages, got read=0")
	}
	for k, id := range sparseIDs {
		if !bytes.Equal(gotSparse.Bytes(k), fullSparse.Bytes(int(id))) {
			t.Fatalf("sparse TextOf mismatch at row %d", id)
		}
	}
	// Returning to the first column after reading sparse must still hit cache.
	readBack, _, err := b.TextOf(textRef, idsA, &gotA)
	if err != nil {
		t.Fatal(err)
	}
	if readBack != 0 {
		t.Fatalf("expected multi-column cache hit on text after sparse, got read=%d", readBack)
	}
	// Re-opening the same (part, block) preserves the page cache; Release clears it.
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	textRef, _ = b.Column(textID, vec.KindString)
	readSame, _, err := b.TextOf(textRef, idsB, &gotB)
	if err != nil {
		t.Fatal(err)
	}
	if readSame != 0 {
		t.Fatalf("expected same-block OpenBlock to retain page cache, got read=%d", readSame)
	}
	b.Release()
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	textRef, _ = b.Column(textID, vec.KindString)
	readAfterRelease, _, err := b.TextOf(textRef, idsA, &gotA)
	if err != nil {
		t.Fatal(err)
	}
	if readAfterRelease == 0 {
		t.Fatal("expected Release to clear page cache")
	}

	// Opening another block invalidates the previous block's cached pages.
	if p.NumBlocks() > 1 {
		if err := p.OpenBlock(1, &b); err != nil {
			t.Fatal(err)
		}
		ref1, ok := b.Column(textID, vec.KindString)
		if !ok {
			t.Fatal("missing text column in block 1")
		}
		var full1, got1 vec.Column
		if err := b.Decode(ref1, &full1); err != nil {
			t.Fatal(err)
		}
		read1, _, err := b.TextOf(ref1, []uint32{0, uint32(b.Rows - 1)}, &got1)
		if err != nil {
			t.Fatal(err)
		}
		if read1 == 0 {
			t.Fatalf("expected new block to read pages, got read=0")
		}
		if !bytes.Equal(got1.Bytes(0), full1.Bytes(0)) || !bytes.Equal(got1.Bytes(1), full1.Bytes(b.Rows-1)) {
			t.Fatal("block 1 TextOf mismatch")
		}
	}
}

func TestTextPageCacheInvalidatedByRecheck(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(6000), 4096, Options{}, smallPages)
	var b Block
	t.Cleanup(b.Release)
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	textID, ok := p.PathID("text")
	if !ok {
		t.Fatal("missing text path")
	}
	ref, ok := b.Column(textID, vec.KindString)
	if !ok || ref.flags&flagPaged == 0 {
		t.Fatal("expected paged text column")
	}
	var dst vec.Column
	if _, _, err := b.TextOf(ref, []uint32{0}, &dst); err != nil {
		t.Fatalf("initial TextOf: %v", err)
	}
	// Flip a byte near the end of the column's paged payload (inside compressed page bytes).
	corruptAt := int(ref.off+ref.length) - 8
	b.data[corruptAt] ^= 0xff
	defer func() { b.data[corruptAt] ^= 0xff }()

	p.Recheck()
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	// Request both page 0 (previously cached) and the last row (in the last page);
	// even when requesting only row 0 after corrupting page 0, Recheck must re-verify.
	b.data[corruptAt] ^= 0xff // restore tail first
	// Locate page 0's payload byte and corrupt page 0 specifically.
	chunk := b.data[ref.off+ref.front : ref.off+ref.length]
	payload, _, _, err := readBlob(chunk, nil)
	if err != nil {
		t.Fatal(err)
	}
	var pt pageTable
	bodyOff, ok := parsePages(payload, &pt)
	if !ok || len(pt.sizes) == 0 {
		t.Fatal("parsePages failed")
	}
	pg0Byte := &payload[bodyOff+pt.sizes[0]/2]
	*pg0Byte ^= 0xff
	defer func() { *pg0Byte ^= 0xff }()

	p.Recheck()
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.TextOf(ref, []uint32{0}, &dst); err == nil {
		t.Fatalf("expected ErrCorrupt after Recheck on corrupted cached page 0, got nil")
	}
}

func BenchmarkTextOfMultiTermSameBlock(b *testing.B) {
	p := buildTuned(b, pagedDocs(20000), 16384, Options{}, smallPages)
	var blk Block
	if err := p.OpenBlock(0, &blk); err != nil {
		b.Fatal(err)
	}
	textID, _ := p.PathID("text")
	ref, _ := blk.Column(textID, vec.KindString)
	var termIDs [6][]uint32
	for t := range termIDs {
		for r := t; r < blk.Rows; r += 19 {
			termIDs[t] = append(termIDs[t], uint32(r))
		}
	}

	for _, cacheOn := range []bool{false, true} {
		name := "CacheOff"
		if cacheOn {
			name = "CacheOn"
		}
		b.Run(name, func(b *testing.B) {
			var dst vec.Column
			b.ReportAllocs()
			b.ResetTimer()
			var totalReads int64
			for range b.N {
				blk.d.clearPageCache()
				for t := range termIDs {
					if !cacheOn {
						blk.d.clearPageCache()
					}
					read, _, err := blk.TextOf(ref, termIDs[t], &dst)
					if err != nil {
						b.Fatal(err)
					}
					totalReads += int64(read)
				}
			}
			b.ReportMetric(float64(totalReads)/float64(b.N), "pages-read/op")
		})
	}
}
