package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestStrPrefixOrderAndExactness(t *testing.T) {
	t.Parallel()
	samples := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x01},
		[]byte("a"),
		[]byte("a\x00"),
		[]byte("a\x00\x00\x00\x00\x00\x00\x00"),
		[]byte("a\x00\x00\x00\x00\x00\x00\x00\x00"),
		[]byte("a\x00b"),
		[]byte("ab"),
		[]byte("abc"),
		[]byte("abc\x00"),
		[]byte("1234567"),
		[]byte("12345678"),
		[]byte("12345678\x00"),
		[]byte("12345678a"),
		[]byte("12345678b"),
		[]byte("12345679"),
		[]byte("3lb0000100001"),
		[]byte("3lb0000199999"),
		[]byte("3lb0000200000"),
		{0xFF},
		{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF},
		{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF},
		{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00},
		{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF},
	}

	rng := rand.New(rand.NewPCG(293, 1))
	for range 200 {
		n := rng.IntN(14)
		b := make([]byte, n)
		for i := range b {
			switch rng.IntN(6) {
			case 0:
				b[i] = 0x00
			case 1:
				b[i] = 0xFF
			default:
				b[i] = byte('a' + rng.IntN(4))
			}
		}
		samples = append(samples, b)
	}

	for _, a := range samples {
		pa := MakeStrPrefix(a)
		for _, b := range samples {
			pb := MakeStrPrefix(b)
			want := bytes.Compare(a, b)
			got, exact := CompareStrPrefix(pa, pb)
			if got < 0 && want >= 0 {
				t.Fatalf("CompareStrPrefix(%q, %q) = -1, bytes.Compare = %d", a, b, want)
			}
			if got > 0 && want <= 0 {
				t.Fatalf("CompareStrPrefix(%q, %q) = +1, bytes.Compare = %d", a, b, want)
			}
			if got == 0 && exact && want != 0 {
				t.Fatalf("CompareStrPrefix(%q, %q) = (0, exact), bytes.Compare = %d", a, b, want)
			}
			if want == 0 && (got != 0 || (len(a) <= 8 && !exact)) {
				t.Fatalf("CompareStrPrefix(%q, %q) = (%d, %v), want (0, exact=%v)", a, b, got, exact, len(a) <= 8)
			}
			if len(a) <= 8 && len(b) <= 8 && !exact {
				t.Fatalf("short strings %q and %q must always compare exact", a, b)
			}
		}
	}
}

func TestIsNumericText(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want bool
	}{
		{"", false},
		{"   ", false},
		{"\t\r\n", false},
		{"0", true},
		{"-0", true},
		{"+0", true},
		{"42", true},
		{" 42 ", true},
		{"\t-123\r\n", true},
		{"9223372036854775807", true},
		{"-9223372036854775808", true},
		{"9223372036854775808", true},
		{"123456789012345678901234567890", true},
		{"0.5", true},
		{".5", true},
		{"5.", true},
		{"-0.25", true},
		{"+.5", true},
		{"1e5", true},
		{"1E+5", true},
		{"1.5e-10", true},
		{"1e308", true},
		{"1e309", false},
		{"-1e309", false},
		{".", false},
		{"-", false},
		{"+", false},
		{"+.", false},
		{"-.", false},
		{"1e", false},
		{"1e+", false},
		{"1e-", false},
		{"e5", false},
		{".e5", false},
		{"1.2.3", false},
		{"1e2e3", false},
		{"1e2.5", false},
		{"1-2", false},
		{"1+2", false},
		{"--1", false},
		{"++1", false},
		{"2026-12-23", false},
		{"2026-12-23T13:30:46Z", false},
		{"192.168.1.1", false},
		{"3lb0000100001", false},
		{"did:plc:abc123", false},
		{"NaN", false},
		{"Inf", false},
		{"+Inf", false},
		{"-Inf", false},
		{"0x10", false},
		{"1_000", false},
		{"123abc", false},
		{"1 2", false},
		{"1234567890123456789012345678901234567890123456789012345678901234", true},   // 64 bytes
		{"12345678901234567890123456789012345678901234567890123456789012345", false}, // 65 bytes
		{"  1234567890123456789012345678901234567890123456789012345678901234  ", true},
	}
	for _, tc := range cases {
		if got := IsNumericText([]byte(tc.in)); got != tc.want {
			t.Errorf("IsNumericText(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func checkStringRefBounds(t *testing.T, label string, b *Block, ref *ColumnRef) {
	t.Helper()
	var col vec.Column
	if err := b.Decode(ref, &col); err != nil {
		t.Fatalf("%s: Decode: %v", label, err)
	}
	var acc strBoundsAcc
	for r := 0; r < b.Rows; r++ {
		if !col.IsValid(r) {
			continue
		}
		acc.add(col.Bytes(r))
	}
	if !acc.set {
		t.Fatalf("%s: empty decoded column", label)
	}
	if ref.Const() {
		if ref.HasStringBounds() {
			t.Fatalf("%s: encConst must not set flagStringBounds", label)
		}
	} else {
		if !ref.HasStringBounds() {
			t.Fatalf("%s (enc=%d): missing flagStringBounds", label, ref.enc)
		}
	}
	wantMin := StrPrefix{Prefix: acc.minPfx, Tag: acc.minTag}
	wantMax := StrPrefix{Prefix: acc.maxPfx, Tag: acc.maxTag}
	if got := ref.MinStrPrefix(); got != wantMin {
		t.Fatalf("%s (enc=%d): MinStrPrefix=%+v, want %+v", label, ref.enc, got, wantMin)
	}
	if got := ref.MaxStrPrefix(); got != wantMax {
		t.Fatalf("%s (enc=%d): MaxStrPrefix=%+v, want %+v", label, ref.enc, got, wantMax)
	}
	if got := ref.HasNumeric(); got != acc.hasNum {
		t.Fatalf("%s (enc=%d): HasNumeric=%v, want %v", label, ref.enc, got, acc.hasNum)
	}
	if got := ref.NonNumeric(); got != !acc.hasNum {
		t.Fatalf("%s (enc=%d): NonNumeric=%v, want %v", label, ref.enc, got, !acc.hasNum)
	}
}

func TestStringBoundsAcrossAllEncodingsAndMerge(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(293, 7))
	buildPart := func(partSeed int, opts Options) *Part {
		var buf bytes.Buffer
		w := NewWriter(&buf, opts)
		const rows = 512
		for blk := range 4 {
			batch := shred.NewBatch(shred.Options{})
			times := make([]int64, rows)
			baseT := int64(1_700_000_000_000_000_000) + int64(partSeed*10+blk)*int64(rows)*1_000_000
			for r := range rows {
				ts := baseT + int64(r)*1_000_000
				times[r] = ts
				// encConst non-numeric and numeric
				batch.Col("const_str", vec.KindString).AppendBytes(r, []byte("fixed-svc"))
				batch.Col("const_num", vec.KindString).AppendBytes(r, []byte(" 42 "))
				// encDict non-numeric (small dictionary)
				batch.Col("dict_str", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("svc-%02d", r%6)))
				// encDict mixed with one numeric string
				if r == rows-1 {
					batch.Col("dict_mixed", vec.KindString).AppendBytes(r, []byte("3.14"))
				} else {
					batch.Col("dict_mixed", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("tag-%02d", r%5)))
				}
				// encFlat high-cardinality non-numeric (rkey-like)
				batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("3lb%04d%05d", partSeed*10+blk, r)))
				// encFlat sparse with short strings including empty and null byte
				if r%3 == 0 {
					var s []byte
					switch r % 9 {
					case 0:
						s = []byte("")
					case 3:
						s = []byte("\x00a")
					default:
						s = []byte(fmt.Sprintf("sp%02d", r%30))
					}
					batch.Col("sparse_str", vec.KindString).AppendBytes(r, s)
				}
				// encTimed (integer timestamps as strings)
				batch.Col("ts_str", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%d", ts/1_000_000)))
				// Heavy-hitter + singleton residuals for encShared / encSharedResidual
				if r%5 == 0 {
					batch.Col("did", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("did:plc:heavy%02d", r%10)))
				} else {
					batch.Col("did", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("did:plc:u%016x", rng.Uint64())))
				}
				// Pure repeated across blocks for encShared
				batch.Col("host", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("host-%03d.prod.internal", (blk*17+r)%120)))
				// Long text to trigger paged + indexed
				batch.Col("msg", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("alpha-%04d beta-%04d %0128x", blk, r, rng.Uint64())))
			}
			batch.AppendRows(times, 0)
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := Open(bytes.Clone(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	p1 := buildPart(0, Options{Ordered: true})
	p2 := buildPart(1, Options{Ordered: true, NoTokenFilter: true})

	for pi, p := range []*Part{p1, p2} {
		if p.CompatFlags()&CompatStringBounds == 0 {
			t.Fatalf("part %d missing CompatStringBounds: %#x", pi, p.CompatFlags())
		}
		var u Usage
		if err := p.AddUsage(&u, anyPath); err != nil {
			t.Fatalf("part %d AddUsage: %v", pi, err)
		}
		if u.Regions["directories.unaccounted"] != 0 {
			t.Fatalf("part %d unaccounted dir bytes = %d", pi, u.Regions["directories.unaccounted"])
		}
		var b Block
		for bi := range p.NumBlocks() {
			if err := p.OpenBlock(bi, &b); err != nil {
				t.Fatal(err)
			}
			for _, ref := range b.Columns() {
				if ref.Kind == vec.KindString {
					checkStringRefBounds(t, fmt.Sprintf("part%d/blk%d/%s", pi, bi, p.Paths()[ref.PathID]), &b, &ref)
				}
			}
		}
		b.Release()
	}

	// Merge with Dictionary enabled to exercise encShared, encSharedResidual, and copyBlock.
	p3 := buildPart(2, Options{Ordered: true})
	var mergedBuf bytes.Buffer
	mw := NewWriter(&mergedBuf, Options{Ordered: true, Dictionary: true})
	if err := Merge(mw, []*Part{p1, p3}, 512); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	mp, err := Open(mergedBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if mp.CompatFlags()&CompatStringBounds == 0 {
		t.Fatalf("merged part missing CompatStringBounds: %#x", mp.CompatFlags())
	}
	var mu Usage
	if err := mp.AddUsage(&mu, anyPath); err != nil {
		t.Fatalf("merged AddUsage: %v", err)
	}
	if mu.Regions["directories.unaccounted"] != 0 || mu.Regions["blocks.unaccounted"] != 0 {
		t.Fatalf("merged unaccounted bytes: %+v", mu.Regions)
	}
	seenEnc := map[uint8]bool{}
	var mb Block
	defer mb.Release()
	for bi := range mp.NumBlocks() {
		if err := mp.OpenBlock(bi, &mb); err != nil {
			t.Fatal(err)
		}
		for _, ref := range mb.Columns() {
			if ref.Kind == vec.KindString {
				seenEnc[ref.enc] = true
				checkStringRefBounds(t, fmt.Sprintf("merged/blk%d/%s", bi, mp.Paths()[ref.PathID]), &mb, &ref)
			}
		}
	}
	for _, wantEnc := range []uint8{encConst, encDict, encFlat, encTimed} {
		if !seenEnc[wantEnc] {
			t.Errorf("expected encoding %d in merged part; seen=%v", wantEnc, seenEnc)
		}
	}

	// Explicitly exercise encShared and encSharedResidual via Share + Merge.
	sharedBatches := make([]*shred.Batch, 6)
	for blk := range sharedBatches {
		b := shred.NewBatch(shred.Options{})
		const n = 2048
		times := make([]int64, n)
		for r := range n {
			times[r] = int64(1_700_000_000_000_000_000) + int64(blk*n+r)*1000
			// Pure shared column (repeated across all blocks, high enough cardinality per block).
			b.Col("uri_shared", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("at://did:plc:user%04d/app.bsky.feed.post/3lb%05d", (blk*97+r)%1200, (blk*97+r)%1200)))
			// Heavy hitters + singletons -> encSharedResidual.
			if r%3 != 0 {
				b.Col("uri_res", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("at://did:plc:heavy%04d/app.bsky.feed.post/3lb%05d", r%900, r%900)))
			} else {
				b.Col("uri_res", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("at://did:plc:uniq%016x/app.bsky.feed.post/3lb%05d", rng.Uint64(), blk)))
			}
		}
		b.AppendRows(times, 0)
		sharedBatches[blk] = b
	}
	var shBuf bytes.Buffer
	shW := NewWriter(&shBuf, Options{Ordered: true, Dictionary: true})
	runs := make([]shred.Run, len(sharedBatches))
	for i, b := range sharedBatches {
		runs[i] = shred.Run{Batch: b, From: 0, To: b.Rows}
	}
	shW.Share(runs)
	for _, b := range sharedBatches {
		if err := shW.WriteBatch(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := shW.Close(); err != nil {
		t.Fatal(err)
	}
	shP, err := Open(bytes.Clone(shBuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var shU Usage
	if err := shP.AddUsage(&shU, anyPath); err != nil {
		t.Fatal(err)
	}
	if shU.Regions["directories.unaccounted"] != 0 {
		t.Fatalf("shared part unaccounted dir bytes = %d", shU.Regions["directories.unaccounted"])
	}
	seenShared := map[uint8]bool{}
	for bi := range shP.NumBlocks() {
		if err := shP.OpenBlock(bi, &mb); err != nil {
			t.Fatal(err)
		}
		for _, ref := range mb.Columns() {
			if ref.Kind == vec.KindString {
				seenShared[ref.enc] = true
				checkStringRefBounds(t, fmt.Sprintf("shared/blk%d/%s", bi, shP.Paths()[ref.PathID]), &mb, &ref)
			}
		}
	}
	// Explicitly exercise encSharedResidual via plannedPart + Merge.
	resDocs, _, _ := zipfURIDocs(293, 24000, 1800, 0.56, true, true, true, "k")
	resP := plannedPart(t, resDocs, 2048, Options{Ordered: true})
	if resP.IncompatFlags()&IncompatSharedResidual == 0 {
		t.Fatalf("expected IncompatSharedResidual on plannedPart, got %#x", resP.IncompatFlags())
	}
	for bi := range resP.NumBlocks() {
		if err := resP.OpenBlock(bi, &mb); err != nil {
			t.Fatal(err)
		}
		for _, ref := range mb.Columns() {
			if ref.Kind == vec.KindString {
				seenShared[ref.enc] = true
				checkStringRefBounds(t, fmt.Sprintf("resP/blk%d/%s", bi, resP.Paths()[ref.PathID]), &mb, &ref)
			}
		}
	}
	if !seenShared[encShared] || !seenShared[encSharedResidual] {
		t.Fatalf("expected both encShared and encSharedResidual, got %v", seenShared)
	}
	// Merge shared + residual parts (with smaller target block size to force
	// sp.merged in encodeShared).
	var shMerged bytes.Buffer
	shMW := NewWriter(&shMerged, Options{Ordered: true, Dictionary: true})
	if err := Merge(shMW, []*Part{shP, resP}, 1024); err != nil {
		t.Fatal(err)
	}
	if err := shMW.Close(); err != nil {
		t.Fatal(err)
	}
	shMP, err := Open(shMerged.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var shMU Usage
	if err := shMP.AddUsage(&shMU, anyPath); err != nil {
		t.Fatal(err)
	}
	if shMU.Regions["directories.unaccounted"] != 0 || shMU.Regions["blocks.unaccounted"] != 0 {
		t.Fatalf("merged shared+residual unaccounted bytes: %+v", shMU.Regions)
	}
	for bi := range shMP.NumBlocks() {
		if err := shMP.OpenBlock(bi, &mb); err != nil {
			t.Fatal(err)
		}
		for _, ref := range mb.Columns() {
			if ref.Kind == vec.KindString {
				checkStringRefBounds(t, fmt.Sprintf("shMerged/blk%d/%s", bi, shMP.Paths()[ref.PathID]), &mb, &ref)
			}
		}
	}

	// Merge a legacy fixture without string bounds alongside a new part.
	legacy := openFixture(t, "format1_plain.part")
	newSameOrder := buildPart(5, Options{Ordered: legacy.Ordered(), SortKey: legacy.SortKey()})
	var mixBuf bytes.Buffer
	mixW := NewWriter(&mixBuf, Options{Ordered: legacy.Ordered(), SortKey: legacy.SortKey()})
	if err := Merge(mixW, []*Part{legacy, newSameOrder}, 512); err != nil {
		t.Fatal(err)
	}
	if err := mixW.Close(); err != nil {
		t.Fatal(err)
	}
	mixP, err := Open(mixBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var mixU Usage
	if err := mixP.AddUsage(&mixU, anyPath); err != nil {
		t.Fatalf("mixed legacy+new merge AddUsage: %v", err)
	}
	if mixU.Regions["directories.unaccounted"] != 0 || mixU.Regions["blocks.unaccounted"] != 0 {
		t.Fatalf("mixed legacy+new merge unaccounted bytes: %+v", mixU.Regions)
	}
	for bi := range mixP.NumBlocks() {
		if err := mixP.OpenBlock(bi, &mb); err != nil {
			t.Fatal(err)
		}
		for _, ref := range mb.Columns() {
			if ref.Kind == vec.KindString && ref.HasStringBounds() {
				checkStringRefBounds(t, fmt.Sprintf("mixed/blk%d/%s", bi, mixP.Paths()[ref.PathID]), &mb, &ref)
			}
		}
	}
}

func TestStringBoundsLegacyCompatAndCorruptValidation(t *testing.T) {
	t.Parallel()

	// 1. Legacy v1 fixtures open cleanly, report HasStringBounds==false,
	// HasNumeric==true (conservative), NonNumeric==false.
	for _, name := range []string{"format1_plain.part", "format1_dict.part"} {
		p := openFixture(t, name)
		if p.CompatFlags()&CompatStringBounds != 0 {
			t.Fatalf("%s unexpectedly sets CompatStringBounds", name)
		}
		var b Block
		for bi := range p.NumBlocks() {
			if err := p.OpenBlock(bi, &b); err != nil {
				t.Fatal(err)
			}
			for _, ref := range b.Columns() {
				if ref.Kind != vec.KindString || ref.Const() {
					continue
				}
				if ref.HasStringBounds() {
					t.Fatalf("%s blk %d: legacy non-const string has HasStringBounds", name, bi)
				}
				if !ref.HasNumeric() || ref.NonNumeric() {
					t.Fatalf("%s blk %d: legacy non-const string must be conservatively numeric", name, bi)
				}
			}
		}
		b.Release()
	}

	// 2. Corrupt metadata cases in readStats mark ColumnRef bad.
	mkStats := func(minPfx, maxPfx uint64, meta uint8) []byte {
		var b [strBoundsSize]byte
		binary.LittleEndian.PutUint64(b[0:8], minPfx)
		binary.LittleEndian.PutUint64(b[8:16], maxPfx)
		b[16] = meta
		return b[:]
	}
	corruptCases := []struct {
		name  string
		kind  vec.Kind
		enc   uint8
		stats []byte
	}{
		{"wrong_kind", vec.KindInt, encFlat, mkStats(1, 2, packStrMeta(1, 1, false))},
		{"const_with_flag", vec.KindString, encConst, append([]byte{1, 'a'}, mkStats(1, 2, packStrMeta(1, 1, false))...)},
		{"truncated", vec.KindString, encFlat, make([]byte, strBoundsSize-1)},
		{"invalid_tags_100", vec.KindString, encFlat, mkStats(1, 2, 100)},
		{"invalid_tags_127", vec.KindString, encFlat, mkStats(1, 2, 0xFF)},
		{"inverted_prefix", vec.KindString, encFlat, mkStats(5, 4, packStrMeta(8, 8, false))},
		{"inverted_tag", vec.KindString, encFlat, mkStats(5, 5, packStrMeta(9, 8, false))},
	}
	for _, tc := range corruptCases {
		c := ColumnRef{Kind: tc.kind, enc: tc.enc, flags: flagStringBounds, length: 100}
		readStats(tc.stats, 0, &c, true, true)
		if !c.bad {
			t.Errorf("%s: expected bad ColumnRef, got valid", tc.name)
		}
	}
}
