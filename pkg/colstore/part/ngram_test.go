package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func probeForPattern(p tokenfilter.Pattern) FilterProbe {
	return FilterProbe{
		Hashes:   p.Tokens(nil),
		Prefixes: p.PrefixHashes(nil),
		Ngrams:   p.NgramHashes(nil),
		Chars:    p.CharHashes(nil),
	}
}

func TestMayContainProbeAndOverflowCharsOnly(t *testing.T) {
	t.Parallel()
	// Block 0:
	//   - "body": large own-filter text column containing "deadlock" and "exhausted"
	//   - "trace_id": 2,500 random 32-char lowercase hex strings (>32,768 distinct
	//     4-grams -> overflows to filterCharsOnly with only [0-9a-f]!)
	//   - "svc": small shared-filter column containing "checkout-gateway"
	//   - "tags": variant array column containing ["serialization", "retry"]
	//   - "secret": NoWords column containing "unindexed_secret_substring"
	b0 := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	filler := strings.Repeat("alpha beta gamma delta epsilon ", 6)
	for i := range 2500 {
		trace := fmt.Sprintf("%016x%016x", uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+7)*0xbf58476d1ce4e5b9)
		msg := filler
		if i == 1234 {
			msg += "database deadlock detected while pool exhausted"
		}
		doc := fmt.Sprintf(`{"body":%q,"trace_id":%q,"svc":"checkout-gateway","tags":["serialization","retry"],"secret":"unindexed_secret_substring"}`,
			msg, trace)
		if err := b0.AddJSON([]byte(doc), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
	}

	// Block 1: normal rows without "deadlock", "exhausted", "checkout", or "serialization".
	b1 := shred.NewBatch(shred.Options{})
	for i := range 256 {
		doc := fmt.Sprintf(`{"body":"%s ok %d","trace_id":"%032x","svc":"billing-api","tags":["ok"],"secret":"none"}`,
			filler, i, i+1)
		if err := b1.AddJSON([]byte(doc), baseTime+100_000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}

	p, _ := buildPartFromBatches(t, Options{NoWords: []string{"secret"}}, b0, b1)
	if !p.HasNgrams() {
		t.Fatal("expected HasNgrams() == true on default v36 part")
	}
	if p.NgramBytes() <= 0 || p.NgramBytes() >= p.FilterBytes() {
		t.Fatalf("NgramBytes() = %d, FilterBytes() = %d; expected 0 < NgramBytes < FilterBytes", p.NgramBytes(), p.FilterBytes())
	}

	bodyID, _ := p.PathID("body")
	traceID, _ := p.PathID("trace_id")
	svcID, _ := p.PathID("svc")
	tagsID, _ := p.PathID("tags")
	secretID, _ := p.PathID("secret")

	// Verify trace_id in block 0 overflowed maxColumnNgrams and fell back to filterCharsOnly,
	// keeping its n-gram filter compact (< 4 KiB instead of > 60 KiB).
	_, first0, end0 := p.blockFilters(0)
	traceNg, own := p.columnNgramFilter(first0, end0, traceID, vec.KindString)
	if !own {
		t.Fatal("expected trace_id to have its own n-gram filter in block 0")
	}
	if p.filters[traceNg*filterEntrySize+6]&filterCharsOnly == 0 {
		t.Fatal("expected high-entropy trace_id n-gram filter to set filterCharsOnly")
	}
	g0, _, _ := p.blockFilters(0)
	if traceBytes := p.filterBlocks(g0, traceNg) * tokenfilter.BlockBytes; traceBytes > 4096 {
		t.Fatalf("overflowed trace_id char filter took %d bytes, want <= 4096", traceBytes)
	}

	// Substring probes hit block 0 and rule out block 1.
	for _, sub := range []string{"eadloc", "xhau", "eckout", "rializ"} {
		fp := probeForPattern(tokenfilter.Substring(sub).IgnoreCase())
		if fp.Empty() || len(fp.Ngrams) == 0 {
			t.Fatalf("expected non-empty n-gram probe for %q", sub)
		}
		if may, err := p.MayContainProbe(0, fp); err != nil || !may {
			t.Fatalf("block 0 MayContainProbe(%q) = %v, %v; want true", sub, may, err)
		}
		if may, err := p.MayContainProbe(1, fp); err != nil || may {
			t.Fatalf("block 1 MayContainProbe(%q) = %v, %v; want false", sub, may, err)
		}
	}

	// Per-column substring probes distinguish body, trace_id, svc, tags, and NoWords secret.
	eadloc := probeForPattern(tokenfilter.Substring("eadloc").IgnoreCase())
	if may, err := p.MayContainProbeIn(0, bodyID, vec.KindString, eadloc); err != nil || !may {
		t.Fatalf("body MayContainProbeIn(eadloc) = %v, %v; want true", may, err)
	}
	// trace_id is hex [0-9a-f], so 'l' and 'o' in "eadloc" are absent from its filterCharsOnly filter!
	if may, err := p.MayContainProbeIn(0, traceID, vec.KindString, eadloc); err != nil || may {
		t.Fatalf("trace_id MayContainProbeIn(eadloc) = %v, %v; want false (hex lacks 'l'/'o')", may, err)
	}
	if may, err := p.MayContainProbeIn(0, tagsID, vec.KindVariant, probeForPattern(tokenfilter.Substring("rializ"))); err != nil || !may {
		t.Fatalf("tags variant MayContainProbeIn(rializ) = %v, %v; want true", may, err)
	}
	if may, err := p.MayContainProbeIn(1, svcID, vec.KindString, probeForPattern(tokenfilter.Substring("eckout"))); err != nil || may {
		t.Fatalf("block 1 svc MayContainProbeIn(eckout) = %v, %v; want false", may, err)
	}
	// NoWords path always returns true even for absent substrings.
	if may, err := p.MayContainProbeIn(1, secretID, vec.KindString, probeForPattern(tokenfilter.Substring("unindexed_secret"))); err != nil || !may {
		t.Fatalf("NoWords secret MayContainProbeIn = %v, %v; want true", may, err)
	}

	// ColumnsMayContainProbe in block 0 for "eadloc" includes body and excludes trace_id!
	var blk0 Block
	if err := p.OpenBlock(0, &blk0); err != nil {
		t.Fatal(err)
	}
	bmap, err := blk0.ColumnsMayContainProbe(nil, eadloc)
	if err != nil {
		t.Fatal(err)
	}
	cols := blk0.Columns()
	for idx := range cols {
		switch cols[idx].PathID {
		case bodyID:
			if !bmap.Get(idx) {
				t.Fatal("ColumnsMayContainProbe(eadloc) excluded matching body column")
			}
		case traceID:
			if bmap.Get(idx) {
				t.Fatal("ColumnsMayContainProbe(eadloc) failed to prune overflowed hex trace_id column")
			}
		}
	}

	// Verify Usage accounts for column and shared NgramBytes to the exact byte.
	var u Usage
	if err := p.AddUsage(&u, nil); err != nil {
		t.Fatal(err)
	}
	sumNgrams := u.Regions["filters.ngrams"]
	for _, cu := range u.Columns {
		sumNgrams += cu.NgramBytes
	}
	if sumNgrams != p.NgramBytes() {
		t.Fatalf("Usage n-gram bytes sum = %d, Part.NgramBytes() = %d", sumNgrams, p.NgramBytes())
	}
}

func TestNoNgramFilterAndLegacyMergeUpgrade(t *testing.T) {
	t.Parallel()
	b0 := shred.NewBatch(shred.Options{})
	b1 := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	for i := range 256 {
		if err := b0.AddJSON([]byte(fmt.Sprintf(`{"k":"a","msg":"connection deadlock %d"}`, i)), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
		if err := b1.AddJSON([]byte(fmt.Sprintf(`{"k":"z","msg":"all healthy %d"}`, i)), baseTime+10_000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	b0.SortBy([]string{"k"})
	b1.SortBy([]string{"k"})

	// 1. Part written with NoNgramFilter: true omits n-gram filters (NgramBytes == 0)
	// and safely admits substring probes while keeping word/prefix pruning active.
	noNg, noNgRaw := buildPartFromBatches(t, Options{Ordered: true, SortKey: []string{"k"}, NoNgramFilter: true}, b0)
	if noNg.HasNgrams() || noNg.NgramBytes() != 0 {
		t.Fatalf("NoNgramFilter part: HasNgrams=%v, NgramBytes=%d; want false, 0", noNg.HasNgrams(), noNg.NgramBytes())
	}
	absentSub := probeForPattern(tokenfilter.Substring("zzzzzz"))
	if may, err := noNg.MayContainProbe(0, absentSub); err != nil || !may {
		t.Fatalf("NoNgramFilter MayContainProbe(absentSub) = %v, %v; want true", may, err)
	}
	absentWord := probeForPattern(tokenfilter.Word("zzzzzz").IgnoreCase())
	if may, err := noNg.MayContainProbe(0, absentWord); err != nil || may {
		t.Fatalf("NoNgramFilter MayContainProbe(absentWord) = %v, %v; want false", may, err)
	}

	// 2. Patch header and trailer version of noNgRaw to 34 to simulate a stored v34 part.
	v34Raw := bytes.Clone(noNgRaw)
	binary.LittleEndian.PutUint32(v34Raw[4:], 34)
	binary.LittleEndian.PutUint32(v34Raw[len(v34Raw)-8:], 34)
	v34Part, err := Open(v34Raw)
	if err != nil {
		t.Fatalf("Open(v34): %v", err)
	}
	if v34Part.HasNgrams() || v34Part.NgramBytes() != 0 {
		t.Fatalf("v34 part: HasNgrams=%v, NgramBytes=%d; want false, 0", v34Part.HasNgrams(), v34Part.NgramBytes())
	}
	if may, err := v34Part.MayContainProbe(0, absentSub); err != nil || !may {
		t.Fatalf("v34 MayContainProbe(absentSub) = %v, %v; want true", may, err)
	}

	// Also check v30 and v31 fixtures.
	for _, tc := range []struct {
		name string
		ver  uint32
	}{
		{"format30.part", prevPlainVersion},
		{"format31.part", prevFormatVersion},
	} {
		leg := openFixture(t, tc.name, tc.ver)
		if leg.HasNgrams() || leg.NgramBytes() != 0 {
			t.Fatalf("%s: HasNgrams=%v, NgramBytes=%d", tc.name, leg.HasNgrams(), leg.NgramBytes())
		}
		if may, err := leg.MayContainProbe(0, absentSub); err != nil || !may {
			t.Fatalf("%s: MayContainProbe = %v, %v; want true", tc.name, may, err)
		}
	}

	// 3. Merging a v34 part with a v36 part into a default (NoNgramFilter: false)
	// writer re-encodes the v34 block so it acquires n-gram filters, while copying
	// the v36 block directly!
	v36Part1, _ := buildPartFromBatches(t, Options{Ordered: true, SortKey: []string{"k"}}, b1)
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{Ordered: true, SortKey: []string{"k"}})
	if err := Merge(mw, []*Part{v34Part, v36Part1}, 256); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	if mw.copied != 1 {
		t.Fatalf("Merge(v34, v36): copied = %d, want 1 (v34 re-encoded, v36 copied)", mw.copied)
	}
	merged, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if !merged.HasNgrams() || merged.NgramBytes() <= 0 {
		t.Fatalf("merged part lacked n-grams: HasNgrams=%v, NgramBytes=%d", merged.HasNgrams(), merged.NgramBytes())
	}
	eadloc := probeForPattern(tokenfilter.Substring("eadloc"))
	if may, err := merged.MayContainProbe(0, eadloc); err != nil || !may {
		t.Fatalf("merged block 0 MayContainProbe(eadloc) = %v, %v; want true", may, err)
	}
	if may, err := merged.MayContainProbe(1, eadloc); err != nil || may {
		t.Fatalf("merged block 1 MayContainProbe(eadloc) = %v, %v; want false", may, err)
	}
}
