package part

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// TestAheadJoinsNearChunks requires Block.Ahead to ask for the chunks of the
// columns it is given in one request per run of near chunks, covering every
// byte of them, and a later read of those columns to ask for nothing.
func TestAheadJoinsNearChunks(t *testing.T) {
	t.Parallel()
	p := buildPart(t, sampleDocs(6000), 3000, Options{})
	type span struct{ off, n int }
	var asked []span
	p.SetReadAhead(func(off, n int) { asked = append(asked, span{off, n}) })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	refs := b.Columns()
	var ids []Want
	for i := range refs {
		if len(ids) == 0 || ids[len(ids)-1].ID != refs[i].PathID {
			ids = append(ids, Want{ID: refs[i].PathID})
		}
	}
	asked = asked[:0]
	b.Ahead(ids)
	if len(asked) == 0 || len(asked) >= len(refs) {
		t.Fatalf("the chunks of %d columns took %d requests", len(refs), len(asked))
	}
	for i := range refs {
		from, to := b.start+int(refs[i].off), b.start+int(refs[i].off+refs[i].length)
		covered := false
		for _, s := range asked {
			covered = covered || (s.off <= from && to <= s.off+s.n)
		}
		if refs[i].length > 0 && !covered {
			t.Fatalf("column %d, bytes %d to %d, was not asked for", i, from, to)
		}
	}
	asked = asked[:0]
	b.Ahead(ids)
	var col vec.Column
	for i := range refs {
		if err := b.Decode(&refs[i], &col); err != nil {
			t.Fatal(err)
		}
	}
	if len(asked) != 0 {
		t.Fatalf("columns asked for already took %d requests more", len(asked))
	}
}

// Block.Ahead asks for what each use reads of an indexed column, and the
// reads that follow ask for nothing more: the chunk for its values, the
// index alone for the counts of its words, the index with the codes of a
// dictionary for the lists, in one request each.
func TestAheadAsksForWhatIsRead(t *testing.T) {
	t.Parallel()
	p := buildTuned(t, pagedDocs(20000), 16384, Options{}, smallPages)
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	var b Block
	tried := map[bool]bool{}
	for k := 0; k < p.NumBlocks(); k++ {
		if err := p.OpenBlock(k, &b); err != nil {
			t.Fatal(err)
		}
		for _, ref := range b.Columns() {
			dict := ref.enc == encDict
			if ref.index == 0 || ref.flags&flagSparse != 0 || tried[dict] {
				continue
			}
			tried[dict] = true
			at := b.start + int(ref.off)
			chunk := at + int(ref.length)
			g := &p.groups[p.groupOf(k)]
			_, col := g.findWordCol(ref.PathID, ref.Kind)
			if col == nil || ref.indexDir == 0 {
				t.Fatalf("expected group word index col, got col=%v indexDir=%d", col, ref.indexDir)
			}
			colDir := [2]int{int(g.wordDirsOff + col.dirsOff), int(g.wordDirsOff + col.dirsOff + col.dirsLen)}
			colLists := [2]int{int(g.wordListsOff + col.listsOff), int(g.wordListsOff + col.listsOff + col.listsLen)}
			wantLists := [][2]int{colDir}
			if ref.wordListsLen <= aheadFullIndexListsMax {
				wantLists = append(wantLists, colLists)
			}
			if dict {
				wantLists = append(wantLists, [2]int{at + int(ref.head), chunk})
			}
			wantBoth := [][2]int{colDir}
			if ref.wordListsLen <= aheadFullIndexListsMax {
				wantBoth = append(wantBoth, colLists)
			}
			wantBoth = append(wantBoth, [2]int{at, chunk})
			for _, c := range []struct {
				use  Use
				want [][2]int
			}{
				{UseValues, [][2]int{{at, chunk}}},
				{UseCounts, [][2]int{colDir}},
				{UseLists, wantLists},
				{UseBoth, wantBoth},
			} {
				p.ForgetReadAhead()
				asked = asked[:0]
				b.Ahead([]Want{{ID: ref.PathID, Use: c.use}})
				if !slices.Equal(asked, c.want) {
					t.Fatalf("dictionary %v, use %d: asked for %v, want %v", dict, c.use, asked, c.want)
				}
			}
			// The reads of the lists ask for nothing that Ahead did not.
			p.ForgetReadAhead()
			b.Ahead([]Want{{ID: ref.PathID, Use: UseLists}})
			asked = asked[:0]
			b.wordCols = b.wordCols[:0]
			x, err := b.Words(&ref)
			if err != nil || x == nil {
				t.Fatal(err)
			}
			for w := range x.Words() {
				if _, err := x.AppendList(w, nil); err != nil {
					t.Fatal(err)
				}
			}
			var codes vec.Column
			if _, _, err := b.DecodeCodes(&ref, &codes); err != nil {
				t.Fatal(err)
			}
			if len(asked) != 0 {
				t.Fatalf("dictionary %v: the reads of the lists asked for %v more", dict, asked)
			}
		}
	}
	if !tried[true] || !tried[false] {
		t.Fatalf("indexed columns tried, by dictionary: %v", tried)
	}
}

// UseLists and UseCounts advise only string columns of a multi-kind path, so
// non-string sibling kinds are not read ahead or merged across aheadGap.
func TestAheadWordUsesSkipNonStringKinds(t *testing.T) {
	t.Parallel()
	words := []string{"error", "failed", "timeout", "order", "cache", "retry"}
	docs := make([]string, 8192)
	for i := range docs {
		switch i % 8 {
		case 0:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":null,"pad":"padding value %x"}`, 1_700_000_000_000_000+i, i)
		case 1:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":%d,"pad":"padding value %x"}`, 1_700_000_000_000_000+i, i%100, i)
		case 2:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":["%s","other"],"pad":"padding value %x"}`, 1_700_000_000_000_000+i, words[i%len(words)], i)
		default:
			docs[i] = fmt.Sprintf(`{"ts":%d,"msg":"%s %s request id%d payload text %x","pad":"padding value %x"}`,
				1_700_000_000_000_000+i, words[i%len(words)], words[(i*3)%len(words)], i, i*2654435761, i)
		}
	}
	p := buildTuned(t, docs, 8192, Options{}, smallPages)
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	id, ok := p.PathID("msg")
	if !ok {
		t.Fatal("missing msg path")
	}
	if len(b.Path(id)) < 4 {
		t.Fatalf("expected multi-kind msg path, got %d columns", len(b.Path(id)))
	}
	strRef, ok := b.Column(id, vec.KindString)
	if !ok || strRef.index == 0 {
		t.Fatalf("expected indexed string column for msg, ok=%v ref=%+v", ok, strRef)
	}
	g := &p.groups[p.groupOf(0)]
	_, col := g.findWordCol(id, vec.KindString)
	if col == nil {
		t.Fatal("missing group word index col for msg")
	}
	colDir := [2]int{int(g.wordDirsOff + col.dirsOff), int(g.wordDirsOff + col.dirsOff + col.dirsLen)}
	colLists := [2]int{int(g.wordListsOff + col.listsOff), int(g.wordListsOff + col.listsOff + col.listsLen)}
	wantLists := [][2]int{colDir}
	if strRef.wordListsLen <= aheadFullIndexListsMax {
		wantLists = append(wantLists, colLists)
	}
	for _, tc := range []struct {
		use  Use
		want [][2]int
	}{
		{UseLists, wantLists},
		{UseCounts, [][2]int{colDir}},
	} {
		p.ForgetReadAhead()
		asked = asked[:0]
		b.Ahead([]Want{{ID: id, Use: tc.use}})
		if !slices.Equal(asked, tc.want) {
			t.Fatalf("use %d advised %v, want %v", tc.use, asked, tc.want)
		}
	}
}

// TestAheadSearchCoalescesAndSelectsPerColumnSpans verifies that AheadSearch
// coalesces small (< 8 KiB) candidate spans across aheadGap, requests word
// indexes on indexed columns according to indexStrings/indexVariants, requests
// only head bytes on encDict columns, requests presence on sparse encConst
// columns, and prevents duplicate read-ahead on subsequent reads.
func TestAheadSearchCoalescesAndSelectsPerColumnSpans(t *testing.T) {
	t.Parallel()
	words := []string{"error", "failed", "timeout", "order", "cache", "retry", "alpha", "beta"}
	docs := make([]string, 8192)
	for i := range docs {
		var sb strings.Builder
		fmt.Fprintf(&sb, `{"ts":%d,"dense_const":"always"`, 1_700_000_000_000_000+i)
		if i%4 == 0 {
			sb.WriteString(`,"sparse_const":"sometimes"`)
		}
		for k := range 8 {
			fmt.Fprintf(&sb, `,"d%d":"v%d-%c"`, k, k, 'a'+(i+k)%6)
		}
		if i%32 == 0 {
			fmt.Fprintf(&sb, `,"small_flat":"row-%x"`, uint64(i)*2654435761)
		}
		h1, h2 := uint64(i)*0x9e3779b97f4a7c15, uint64(i+1)*0xbf58476d1ce4e5b9
		fmt.Fprintf(&sb, `,"body":"%s %s %s %s req %016x %016x"`,
			words[i%len(words)], words[(i*3)%len(words)], words[(i*5)%len(words)],
			words[(i*7)%len(words)], h1, h2)
		fmt.Fprintf(&sb, `,"tags":["%s","%s","%s","%016x %016x"]}`,
			words[i%len(words)], words[(i+1)%len(words)], words[(i+2)%len(words)], h2, h1^h2)
		docs[i] = sb.String()
	}
	p := buildTuned(t, docs, 8192, Options{}, smallPages)
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	col := func(name string, kind vec.Kind) *ColumnRef {
		id, ok := p.PathID(name)
		if !ok {
			t.Fatalf("missing path %q", name)
		}
		ref, ok := b.Column(id, kind)
		if !ok {
			t.Fatalf("missing column %q/%v", name, kind)
		}

		return ref
	}

	denseConst := col("dense_const", vec.KindString)
	sparseConst := col("sparse_const", vec.KindString)
	smallFlat := col("small_flat", vec.KindString)
	body := col("body", vec.KindString)
	tags := col("tags", vec.KindVariant)
	if !denseConst.Const() || !sparseConst.Const() || sparseConst.flags&flagSparse == 0 {
		t.Fatalf("unexpected const encodings: dense=%+v sparse=%+v", denseConst, sparseConst)
	}
	if body.index == 0 || tags.index == 0 {
		t.Fatalf("expected word indexes on body (%d) and tags (%d)", body.index, tags.index)
	}
	if smallFlat.enc != encFlat || smallFlat.index != 0 || smallFlat.length >= minReadAhead {
		t.Fatalf("expected small unindexed encFlat for small_flat, got enc=%d idx=%d len=%d",
			smallFlat.enc, smallFlat.index, smallFlat.length)
	}

	var dictRefs []*ColumnRef
	for k := range 8 {
		r := col(fmt.Sprintf("d%d", k), vec.KindString)
		if r.enc != encDict || r.length >= minReadAhead {
			t.Fatalf("d%d: want small (<8KiB) encDict, got enc=%d len=%d", k, r.enc, r.length)
		}
		dictRefs = append(dictRefs, r)
	}

	// 1. Coalescing 8 small (< 8 KiB) encDict columns produces fewer requests
	// than columns, advises every dict head, and subsequent DecodeEntries asks
	// for nothing more.
	p.ForgetReadAhead()
	asked = asked[:0]
	b.AheadSearch(dictRefs, true, true)
	if len(asked) == 0 || len(asked) >= len(dictRefs) {
		t.Fatalf("8 small dicts produced %d requests (%v), want coalesced", len(asked), asked)
	}
	for _, r := range dictRefs {
		from, to := b.start+int(r.off), b.start+int(r.off+r.head)
		covered := false
		for _, a := range asked {
			covered = covered || (a[0] <= from && to <= a[1])
		}
		if !covered {
			t.Fatalf("dict head [%d %d] not covered by %v", from, to, asked)
		}
	}
	asked = asked[:0]
	var dst vec.Column
	for _, r := range dictRefs {
		if ok, err := b.DecodeEntries(r, &dst); err != nil || !ok {
			t.Fatalf("DecodeEntries: ok=%v err=%v", ok, err)
		}
	}
	if len(asked) != 0 {
		t.Fatalf("DecodeEntries after AheadSearch asked for %v more", asked)
	}

	// 2. Single non-indexed encDict asks only for head, never codes; flat asks
	// for full chunk.
	p.ForgetReadAhead()
	asked = asked[:0]
	b.AheadSearch([]*ColumnRef{dictRefs[0]}, true, true)
	wantHead := [2]int{b.start + int(dictRefs[0].off), b.start + int(dictRefs[0].off+dictRefs[0].head)}
	if len(asked) != 1 || asked[0] != wantHead {
		t.Fatalf("single dict AheadSearch asked %v, want [%v]", asked, wantHead)
	}
	p.ForgetReadAhead()
	asked = asked[:0]
	b.AheadSearch([]*ColumnRef{smallFlat}, true, true)
	wantFlat := [2]int{b.start + int(smallFlat.off), b.start + int(smallFlat.off+smallFlat.length)}
	if len(asked) != 1 || asked[0] != wantFlat {
		t.Fatalf("flat AheadSearch asked %v, want [%v]", asked, wantFlat)
	}
	asked = asked[:0]
	if err := b.DecodeValues(smallFlat, &dst); err != nil {
		t.Fatalf("DecodeValues small_flat: %v", err)
	}
	if len(asked) != 0 {
		t.Fatalf("DecodeValues small_flat asked %v after AheadSearch", asked)
	}

	// 3. Dense const asks for nothing; sparse const asks for presence only.
	p.ForgetReadAhead()
	asked = asked[:0]
	b.AheadSearch([]*ColumnRef{denseConst}, true, true)
	if len(asked) != 0 {
		t.Fatalf("dense const asked %v, want none", asked)
	}
	b.AheadSearch([]*ColumnRef{sparseConst}, true, true)
	wantPres := [2]int{b.start + int(sparseConst.presenceOff), b.start + int(sparseConst.presenceOff+sparseConst.presence)}
	if len(asked) != 1 || asked[0] != wantPres {
		t.Fatalf("sparse const asked %v, want [%v]", asked, wantPres)
	}

	// 4. Indexed string and variant columns obey indexStrings / indexVariants.
	g := &p.groups[p.groupOf(0)]
	_, bodyCol := g.findWordCol(body.PathID, body.Kind)
	_, tagsCol := g.findWordCol(tags.PathID, tags.Kind)
	bodyIdx := [][2]int{{int(g.wordDirsOff + bodyCol.dirsOff), int(g.wordDirsOff + bodyCol.dirsOff + bodyCol.dirsLen)}}
	if body.wordListsLen <= aheadFullIndexListsMax {
		bodyIdx = append(bodyIdx, [2]int{int(g.wordListsOff + bodyCol.listsOff), int(g.wordListsOff + bodyCol.listsOff + bodyCol.listsLen)})
	}
	bodyChunk := [][2]int{{b.start + int(body.off), b.start + int(body.off+body.length)}}
	tagsIdx := [][2]int{{int(g.wordDirsOff + tagsCol.dirsOff), int(g.wordDirsOff + tagsCol.dirsOff + tagsCol.dirsLen)}}
	if tags.wordListsLen <= aheadFullIndexListsMax {
		tagsIdx = append(tagsIdx, [2]int{int(g.wordListsOff + tagsCol.listsOff), int(g.wordListsOff + tagsCol.listsOff + tagsCol.listsLen)})
	}
	tagsChunk := [][2]int{{b.start + int(tags.off), b.start + int(tags.off+tags.length)}}

	for _, tc := range []struct {
		name                        string
		ref                         *ColumnRef
		indexStrings, indexVariants bool
		want                        [][2]int
	}{
		{"string exact", body, true, true, bodyIdx},
		{"string multi-word", body, true, false, bodyIdx},
		{"string scanText", body, false, false, bodyChunk},
		{"variant exact", tags, true, true, tagsIdx},
		{"variant multi-word", tags, true, false, tagsChunk},
		{"variant scanText", tags, false, false, tagsChunk},
	} {
		p.ForgetReadAhead()
		asked = asked[:0]
		b.AheadSearch([]*ColumnRef{tc.ref}, tc.indexStrings, tc.indexVariants)
		if !slices.Equal(asked, tc.want) {
			t.Fatalf("%s: asked %v, want %v", tc.name, asked, tc.want)
		}
	}
}
