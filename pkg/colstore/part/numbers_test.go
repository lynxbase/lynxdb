package part

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func buildPartFromBatches(t *testing.T, opts Options, batches ...*shred.Batch) (*Part, []byte) {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriter(&buf, opts)
	for _, b := range batches {
		if err := w.WriteBatch(b); err != nil {
			t.Fatalf("WriteBatch: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw := buf.Bytes()
	p, err := Open(raw)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatalf("AddUsage: %v", err)
	}
	if u.Regions["footer.unparsed"] != 0 || u.Regions["blocks.unaccounted"] != 0 {
		t.Fatalf("unaccounted bytes: footer=%d blocks=%d", u.Regions["footer.unparsed"], u.Regions["blocks.unaccounted"])
	}

	return p, raw
}

func TestMayContainNumber(t *testing.T) {
	t.Parallel()
	// Block 0: sparse integers, negative int, zero, floats with fractional
	// parts, edge values (MinInt64, 2^53, 999_999_999_999_999_999, 1e18, NaN,
	// +/-Inf), low-cardinality status codes, and a NoWords numeric column.
	b0 := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000) // 19 digits (> maxSearchNumber)
	statuses := []int64{200, 201, 204, 301, 404, 500}
	for i := range 250 {
		doc := fmt.Sprintf(`{"k":"a%03d","status":%d,"ignored_num":%d}`, i, statuses[i%len(statuses)], 888_100+i)
		if err := b0.AddJSON([]byte(doc), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// Add rows exercising int/float corner values directly through the shredder.
	edgeInts := []int64{
		0, 7925976, -42, math.MinInt64, math.MaxInt64, maxSearchNumber, -maxSearchNumber,
	}
	for i, v := range edgeInts {
		doc := fmt.Sprintf(`{"k":"a9%02d","n":%d}`, i, v)
		if err := b0.AddJSON([]byte(doc), baseTime+1000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	// Inject float edge cases including -0.0, NaN, +Inf, -Inf, 2^53, 1e18.
	fField := b0.FieldOf([]byte("f"))
	for i, v := range []float64{42.7, -99.9, -0.5, math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1), float64(int64(1) << 53), 1e18, 1e20} {
		b0.PutFloat(fField, i, v)
	}

	// Block 1: dense sequential integer column (>= denseRangeMin) that should
	// use a fallback [lo, hi] range instead of hashing every element.
	b1 := shred.NewBatch(shred.Options{})
	for i := range 500 {
		doc := fmt.Sprintf(`{"k":"b%03d","seq":%d}`, i, 10_000+i)
		if err := b1.AddJSON([]byte(doc), baseTime+2000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}

	// Block 2: > maxNumRanges disjoint dense ranges so mergeNumRanges coalesces.
	b2 := shred.NewBatch(shred.Options{})
	for i := range 300 {
		doc := fmt.Sprintf(
			`{"k":"c%03d","r0":%d,"r1":%d,"r2":%d,"r3":%d,"r4":%d,"r5":%d}`,
			i, 1_000+i, 2_000+i, 50_000+i, 100_000+i, 500_000+i, 900_000+i,
		)
		if err := b2.AddJSON([]byte(doc), baseTime+3000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}

	opts := Options{
		Ordered: true,
		SortKey: []string{"k"},
		NoWords: []string{"ignored_num"},
	}
	p, _ := buildPartFromBatches(t, opts, b0, b1, b2)

	// Block 0: every present integer and truncated float must return true.
	mustMatch0 := []int64{
		0, 42, 99, 200, 204, 404, 500, 7925976,
		(int64(1) << 53) + 1, // float64(2^53+1) == 2^53, which f holds
		maxSearchNumber,      // matches both maxSearchNumber and float 1e18
	}
	for _, n := range mustMatch0 {
		if may, err := p.MayContainNumber(0, n); err != nil || !may {
			t.Fatalf("block 0: MayContainNumber(%d) = %v, %v; want true", n, may, err)
		}
	}
	// Block 0: values > maxSearchNumber return false (cannot match <= 18 digits).
	if may, err := p.MayContainNumber(0, maxSearchNumber+1); err != nil || may {
		t.Fatalf("block 0: MayContainNumber(maxSearchNumber+1) = %v, %v; want false", may, err)
	}
	// Block 0: low-cardinality status {200..500} must be hashed (not range-clamped),
	// so absent statuses like 403 and 418 are pruned; NoWords values are pruned too.
	pruned0 := 0
	for _, n := range []int64{403, 418, 429, 503, 123456, 888_105, 888_150, 9_999_999} {
		may, err := p.MayContainNumber(0, n)
		if err != nil {
			t.Fatalf("block 0: MayContainNumber(%d): %v", n, err)
		}
		if !may {
			pruned0++
		}
	}
	if pruned0 < 7 {
		t.Fatalf("block 0: pruned %d/8 absent numbers, want >= 7 (ranges=%v)", pruned0, p.blockNumRanges(0))
	}

	// Block 1: dense seq [10000, 10499] stored as a fallback range.
	if got := p.blockNumRanges(1); len(got) != 1 || got[0] != [2]uint64{10_000, 10_499} {
		t.Fatalf("block 1: ranges = %v, want [[10000 10499]]", got)
	}
	for _, n := range []int64{10_000, 10_250, 10_499} {
		if may, err := p.MayContainNumber(1, n); err != nil || !may {
			t.Fatalf("block 1: MayContainNumber(%d) = %v, %v; want true", n, may, err)
		}
	}
	for _, n := range []int64{0, 42, 9_999, 10_500, 7925976} {
		if may, err := p.MayContainNumber(1, n); err != nil || may {
			t.Fatalf("block 1: MayContainNumber(%d) = %v, %v; want false", n, may, err)
		}
	}

	// Block 2: 6 disjoint ranges coalesced to maxNumRanges (4), with zero false negatives.
	if got := p.blockNumRanges(2); len(got) != maxNumRanges {
		t.Fatalf("block 2: len(ranges) = %d, want %d (%v)", len(got), maxNumRanges, got)
	}
	for _, n := range []int64{1_000, 1_299, 2_000, 2_299, 50_000, 100_299, 500_100, 900_299} {
		if may, err := p.MayContainNumber(2, n); err != nil || !may {
			t.Fatalf("block 2: MayContainNumber(%d) = %v, %v; want true", n, may, err)
		}
	}
	for _, n := range []int64{500, 75_000, 300_000, 700_000, 1_000_000} {
		if may, err := p.MayContainNumber(2, n); err != nil || may {
			t.Fatalf("block 2: MayContainNumber(%d) = %v, %v; want false", n, may, err)
		}
	}

	// Merge copies v34/v35 blocks and preserves numeric filters and fallback ranges.
	var merged bytes.Buffer
	mw := NewWriter(&merged, opts)
	if err := Merge(mw, []*Part{p}, 500); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Merge Close: %v", err)
	}
	if mw.copied != 3 {
		t.Fatalf("Merge copied %d blocks, want 3", mw.copied)
	}
	mp, err := Open(merged.Bytes())
	if err != nil {
		t.Fatalf("Open merged: %v", err)
	}
	for _, n := range mustMatch0 {
		if may, err := mp.MayContainNumber(0, n); err != nil || !may {
			t.Fatalf("merged block 0: MayContainNumber(%d) = %v, %v; want true", n, may, err)
		}
	}
	if may, err := mp.MayContainNumber(1, 7925976); err != nil || may {
		t.Fatalf("merged block 1: MayContainNumber(7925976) = %v, %v; want false", may, err)
	}

	// NoTokenFilter parts must always admit numbers.
	noFilterOpts := opts
	noFilterOpts.NoTokenFilter = true
	pNoFilter, _ := buildPartFromBatches(t, noFilterOpts, b1)
	if may, err := pNoFilter.MayContainNumber(0, 7925976); err != nil || !may {
		t.Fatalf("NoTokenFilter: MayContainNumber = %v, %v; want true", may, err)
	}
}

func TestMayContainNumberOverflowFallsBackToRange(t *testing.T) {
	t.Parallel()
	// Exceed maxNumFilterTokens in a single block with sparse integers so the
	// column falls back to [lo, hi] without false negatives.
	b := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	const rows = maxNumFilterTokens + 200
	for i := range rows {
		// Step by 100 so density is 1% (not dense) while distinct count exceeds cap.
		v := 10_000_000 + int64(i)*100
		doc := fmt.Sprintf(`{"id":%d}`, v)
		if err := b.AddJSON([]byte(doc), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	p, _ := buildPartFromBatches(t, Options{}, b)
	if len(p.blockNumRanges(0)) != 1 {
		t.Fatalf("expected 1 fallback range on overflow, got %v", p.blockNumRanges(0))
	}
	for _, v := range []int64{10_000_000, 10_000_000 + int64(rows/2)*100, 10_000_000 + int64(rows-1)*100} {
		if may, err := p.MayContainNumber(0, v); err != nil || !may {
			t.Fatalf("MayContainNumber(%d) = %v, %v; want true", v, may, err)
		}
	}
	for _, v := range []int64{42, 9_999_999, 99_999_999} {
		if may, err := p.MayContainNumber(0, v); err != nil || may {
			t.Fatalf("MayContainNumber(%d) = %v, %v; want false", v, may, err)
		}
	}
}

func TestPrefixFilterPruningAndLegacyCompat(t *testing.T) {
	t.Parallel()
	// Build a part with both a large WordIndex-backed column (with a >255B
	// overflow word) and a small shared-filter column.
	longWord := "zylophone" + strings.Repeat("x", 270)
	b0 := shred.NewBatch(shred.Options{})
	b1 := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	for i := range 200 {
		big0 := fmt.Sprintf("connection timeout deadlock_event_%04d %s", i, strings.Repeat("padding_alpha ", 20))
		if i == 77 {
			big0 += " " + longWord
		}
		if err := b0.AddJSON([]byte(fmt.Sprintf(`{"k":"a%03d","body":%q,"svc":"checkout_api"}`, i, big0)), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
		big1 := fmt.Sprintf("heartbeat ok healthy_worker_%04d %s", i, strings.Repeat("padding_beta ", 20))
		if err := b1.AddJSON([]byte(fmt.Sprintf(`{"k":"b%03d","body":%q,"svc":"billing_srv"}`, i, big1)), baseTime+1000+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	opts := Options{Ordered: true, SortKey: []string{"k"}}
	p, _ := buildPartFromBatches(t, opts, b0, b1)
	bodyID, ok := p.PathID("body")
	if !ok {
		t.Fatal("missing body path")
	}
	svcID, ok := p.PathID("svc")
	if !ok {
		t.Fatal("missing svc path")
	}

	// Block 0 must admit prefixes of normal words, shared-filter words, and
	// the >255B overflow word.
	for _, pref := range []string{"dead", "conn", "chec", "zylo"} {
		ph := []uint64{tokenfilter.PrefixHash([]byte(pref))}
		if may, err := p.MayContainWithPrefixes(0, nil, ph); err != nil || !may {
			t.Fatalf("block 0: MayContainWithPrefixes(%q) = %v, %v; want true", pref, may, err)
		}
	}
	// Block 0's body column must admit "zylo" (>255B overflow) and prune "bill".
	if may, err := p.MayContainIn(0, bodyID, vec.KindString, nil, []uint64{tokenfilter.PrefixHash([]byte("zylo"))}); err != nil || !may {
		t.Fatalf("block 0 body: zylo = %v, %v; want true", may, err)
	}
	if may, err := p.MayContainIn(0, bodyID, vec.KindString, nil, []uint64{tokenfilter.PrefixHash([]byte("bill"))}); err != nil || may {
		t.Fatalf("block 0 body: bill = %v, %v; want false", may, err)
	}
	// Block 1 must prune prefixes that only occur in block 0.
	for _, pref := range []string{"dead", "chec", "zylo", "quar"} {
		ph := []uint64{tokenfilter.PrefixHash([]byte(pref))}
		if may, err := p.MayContainWithPrefixes(1, nil, ph); err != nil || may {
			t.Fatalf("block 1: MayContainWithPrefixes(%q) = %v, %v; want false", pref, may, err)
		}
	}
	// ColumnsMayContainWithPrefixes prunes unrelated own-filter column body when
	// searching for a prefix only present in svc ("chec").
	var blk0 Block
	if err := p.OpenBlock(0, &blk0); err != nil {
		t.Fatal(err)
	}
	bits, err := blk0.ColumnsMayContainWithPrefixes(nil, nil, []uint64{tokenfilter.PrefixHash([]byte("chec"))})
	if err != nil {
		t.Fatal(err)
	}
	cols := blk0.Columns()
	for i := range cols {
		switch cols[i].PathID {
		case bodyID:
			if p.OwnFilter(0, bodyID, vec.KindString) && bits.Get(i) {
				t.Fatalf("expected own-filter body column to be skipped for prefix %q", "chec")
			}
		case svcID:
			if !bits.Get(i) {
				t.Fatalf("expected svc column to match prefix %q", "chec")
			}
		}
	}

	// Golden LXPT v1 fixtures carry full prefix and numeric pruning metadata.
	for _, name := range []string{"format1_plain.part", "format1_dict.part"} {
		g := openFixture(t, name)
		ph := []uint64{tokenfilter.PrefixHash([]byte("zzzz"))}
		if may, err := g.MayContainWithPrefixes(0, nil, ph); err != nil || may {
			t.Fatalf("%s: MayContainWithPrefixes(absent) = %v, %v; want false", name, may, err)
		}
		if may, err := g.MayContainNumber(0, 7925976); err != nil || may {
			t.Fatalf("%s: MayContainNumber(absent) = %v, %v; want false", name, may, err)
		}
	}
}

func TestCorruptNumRangesAndFilterFlags(t *testing.T) {
	t.Parallel()
	b := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	for i := range 64 {
		doc := fmt.Sprintf(`{"msg":"alpha beta %d","n":%d}`, i, 100+i*10)
		if err := b.AddJSON([]byte(doc), baseTime+int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	p, raw := buildPartFromBatches(t, Options{}, b)

	rewriteFooterCRC := func(buf []byte) {
		tr := buf[len(buf)-trailerSize:]
		footOff := binary.LittleEndian.Uint64(tr[trailerFooterOffOffset:])
		footLen := binary.LittleEndian.Uint64(tr[trailerFooterLenOffset:])
		binary.LittleEndian.PutUint32(tr[trailerFooterCRCOffset:], crc32.Checksum(buf[footOff:footOff+footLen], castagnoli))
		binary.LittleEndian.PutUint32(tr[trailerCRCOffset:], trailerChecksum(tr))
	}

	// Mutate filter flags byte f[6] inside SEC_FILTERS: every filter entry has
	// strict flag expectations in LXPT v1 (filterPrefix4 for string/shared, 0 for
	// numeric). Flipping f[6] must fail Open with ErrCorrupt.
	tr := raw[len(raw)-trailerSize:]
	footOff := int(binary.LittleEndian.Uint64(tr[trailerFooterOffOffset:]))
	footLen := int(binary.LittleEndian.Uint64(tr[trailerFooterLenOffset:]))
	footer := raw[footOff : footOff+footLen]
	descs, err := parseSectionTable(footer, nil)
	if err != nil {
		t.Fatal(err)
	}
	var filtDesc, numDesc sectionDesc
	for _, d := range descs {
		switch d.id {
		case secFilters:
			filtDesc = d
		case secNumRanges:
			numDesc = d
		}
	}
	if filtDesc.storedLen == 0 || filtDesc.flags&secZstd != 0 {
		t.Fatalf("expected raw SEC_FILTERS, got %+v", filtDesc)
	}
	filtSec := footer[filtDesc.off : filtDesc.off+filtDesc.storedLen]
	filterPos := bytes.Index(filtSec, p.filters)
	if filterPos < 0 {
		t.Fatal("could not locate filter table in SEC_FILTERS")
	}
	for f := 0; f < len(p.filters)/filterEntrySize; f++ {
		mut := append([]byte(nil), raw...)
		mut[footOff+int(filtDesc.off)+filterPos+f*filterEntrySize+6] ^= filterPrefix4
		rewriteFooterCRC(mut)
		if _, err := Open(mut); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("filter %d flag flip: Open err = %v, want ErrCorrupt", f, err)
		}
	}

	// Corrupt the numRanges count byte in SEC_NUM_RANGES.
	if numDesc.storedLen == 0 || numDesc.flags&secZstd != 0 {
		t.Fatalf("expected raw SEC_NUM_RANGES, got %+v", numDesc)
	}
	mut := append([]byte(nil), raw...)
	mut[footOff+int(numDesc.off)] = maxNumRanges + 1
	rewriteFooterCRC(mut)
	if _, err := Open(mut); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("numRanges count overflow: Open err = %v, want ErrCorrupt", err)
	}
}

func BenchmarkMayContainNumber(b *testing.B) {
	batch := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	for i := range 4096 {
		doc := fmt.Sprintf(`{"order_id":%d,"seq":%d,"status":%d}`, 1_000_000+i*997, 50_000+i, 200+i%5)
		if err := batch.AddJSON([]byte(doc), baseTime+int64(i)); err != nil {
			b.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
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
	// Warm filter checksums.
	_, _ = p.MayContainNumber(0, 7925976)

	b.Run("RangeHit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if may, err := p.MayContainNumber(0, 52_000); err != nil || !may {
				b.Fatal(may, err)
			}
		}
	})
	b.Run("FilterHit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if may, err := p.MayContainNumber(0, 1_000_000+997*1234); err != nil || !may {
				b.Fatal(may, err)
			}
		}
	})
	b.Run("Miss", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if may, err := p.MayContainNumber(0, 7_925_976); err != nil || may {
				b.Fatal(may, err)
			}
		}
	})
}

func BenchmarkMayContainWithPrefixes(b *testing.B) {
	batch := shred.NewBatch(shred.Options{})
	baseTime := int64(1_700_000_000_000_000_000)
	for i := range 4096 {
		doc := fmt.Sprintf(`{"body":"connection refused timeout event_%04d","svc":"checkout_api"}`, i)
		if err := batch.AddJSON([]byte(doc), baseTime+int64(i)); err != nil {
			b.Fatal(err)
		}
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{})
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
	hitPref := []uint64{tokenfilter.PrefixHash([]byte("conn"))}
	missPref := []uint64{tokenfilter.PrefixHash([]byte("dead"))}
	_, _ = p.MayContainWithPrefixes(0, nil, hitPref)
	_, _ = p.MayContainWithPrefixes(0, nil, missPref)

	b.Run("Hit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if may, err := p.MayContainWithPrefixes(0, nil, hitPref); err != nil || !may {
				b.Fatal(may, err)
			}
		}
	})
	b.Run("Miss", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if may, err := p.MayContainWithPrefixes(0, nil, missPref); err != nil || may {
				b.Fatal(may, err)
			}
		}
	})
}
