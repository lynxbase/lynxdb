package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestHashSingleASCIITokenMatchesAppendHashesWithPrefixes(t *testing.T) {
	t.Parallel()
	const chars = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	rng := rand.New(rand.NewPCG(1, 2))
	for length := 1; length <= 96; length++ {
		buf := make([]byte, length)
		for i := range buf {
			buf[i] = chars[rng.IntN(len(chars))]
		}
		want := tokenfilter.AppendHashesWithPrefixes(nil, buf)
		tok, pfx, hasPfx := tokenfilter.HashSingleASCIIToken(buf)
		var got []uint64
		got = append(got, tok)
		if hasPfx {
			got = append(got, pfx)
		}
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("len=%d %q: got %v, want %v", length, buf, got, want)
		}
	}
}

func TestSingleTokenMetadataSkipsWordIndexAndPagedAndTightensFilters(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(77, 88))
	const rows = 4096

	batch := shred.NewBatch(shred.Options{})
	baseT := int64(1_700_000_000_000_000_000)
	for r := range rows {
		ts := baseT + int64(r)*1_000_000
		batch.Times = append(batch.Times, ts)
		// Single-token lowercase hex (16B SpanId, 32B TraceId)
		batch.Col("span_id", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%016x", rng.Uint64())))
		batch.Col("trace_id", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())))
		// Single-token variable-length lowercase (would have been flagPaged + WordIndex!)
		varLen := 20 + r%35
		batch.Col("var_tok", vec.KindString).AppendBytes(r, []byte(strings.ToLower(synthWord(uint64(r+1), varLen))))
		// Single-token with mixed case (SingleToken == true, SingleTokenLower == false)
		mixed := fmt.Sprintf("AbC%012x", rng.Uint64()&0xffffffffffff)
		batch.Col("mixed_tok", vec.KindString).AppendBytes(r, []byte(mixed))
		// Single-token with empty values mixed in
		if r%11 == 0 {
			batch.Col("with_empty", vec.KindString).AppendBytes(r, nil)
		} else {
			batch.Col("with_empty", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("k%09x", r)))
		}
		// Single-token dictionary (repeating)
		batch.Col("dict_tok", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("svc%03d", r%40)))
		// Multi-token text (must NOT be flagSingleToken; gets WordIndex + flagPaged)
		batch.Col("body", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("error processing request %08x on shard %d", r, r%16)))
		// Constant single-token (encConst must NOT set flagSingleToken)
		batch.Col("const_tok", vec.KindString).AppendBytes(r, []byte("constant"))
		// Non-ASCII single word (must NOT set flagSingleToken)
		batch.Col("unicode_tok", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("café%04d", r)))
	}
	batch.Rows = rows

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true})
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
	if p.CompatFlags()&CompatSingleToken == 0 {
		t.Fatalf("expected CompatSingleToken, got %#x", p.CompatFlags())
	}

	var u Usage
	if err := p.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	if u.Regions["directories.unaccounted"] != 0 {
		t.Fatalf("directories.unaccounted = %d, want 0", u.Regions["directories.unaccounted"])
	}

	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	getRef := func(name string) *ColumnRef {
		id, ok := p.PathID(name)
		if !ok {
			t.Fatalf("missing path %q", name)
		}
		ref, ok := b.Column(id, vec.KindString)
		if !ok {
			t.Fatalf("missing string column %q", name)
		}

		return ref
	}

	// span_id: SingleTokenLower, [16, 16], hex chars only
	spanRef := getRef("span_id")
	if !spanRef.SingleTokenLower() {
		t.Fatalf("span_id: expected SingleTokenLower")
	}
	if lo, hi, mask, ok := spanRef.SingleTokenBounds(); !ok || lo != 16 || hi != 16 || mask&^0xFFFF != 0 {
		t.Fatalf("span_id bounds = (%d, %d, %#x, %v)", lo, hi, mask, ok)
	}
	if spanRef.MayHoldWords([][]byte{[]byte("error")}, nil) {
		t.Fatal("span_id should reject 5-byte 'error'")
	}
	if spanRef.MayHoldWords([][]byte{[]byte("0123456789abcdefg"[:16])}, nil) != true {
		t.Fatal("span_id should admit 16-byte lowercase hex")
	}
	if spanRef.MayHoldWords([][]byte{[]byte("0123456789abcdez")}, nil) {
		t.Fatal("span_id should reject 16-byte word containing 'z'")
	}
	if spanRef.MayHoldWords([][]byte{[]byte("aaaa"), []byte("bbbb")}, nil) {
		t.Fatal("span_id should reject multi-token query")
	}
	if spanRef.MayHoldMatch(nil, nil, []byte("abc-def")) {
		t.Fatal("span_id should reject substring with separator '-'")
	}
	if spanRef.MayHoldMatch(nil, nil, []byte("ABCD")) {
		t.Fatal("span_id (exactLower) should reject uppercase ExactSubstring")
	}

	// var_tok: variable-length single-token skips WordIndex and flagPaged!
	varRef := getRef("var_tok")
	if !varRef.SingleTokenLower() {
		t.Fatal("var_tok: expected SingleTokenLower")
	}
	if varRef.Paged() || varRef.index != 0 {
		t.Fatalf("var_tok: expected unpaged & unindexed, paged=%v index=%d", varRef.Paged(), varRef.index)
	}
	if lo, hi, _, ok := varRef.SingleTokenBounds(); !ok || lo != 20 || hi != 54 {
		t.Fatalf("var_tok bounds = (%d, %d, %v), want (20, 54, true)", lo, hi, ok)
	}

	// mixed_tok: SingleToken == true, SingleTokenLower == false
	mixedRef := getRef("mixed_tok")
	if !mixedRef.SingleToken() || mixedRef.SingleTokenLower() {
		t.Fatalf("mixed_tok: SingleToken=%v SingleTokenLower=%v, want (true, false)", mixedRef.SingleToken(), mixedRef.SingleTokenLower())
	}
	if !mixedRef.MayHoldMatch(nil, nil, []byte("AbC")) {
		t.Fatal("mixed_tok should admit uppercase ExactSubstring 'AbC'")
	}

	// with_empty: empty values allowed, bounds cover non-empty values
	emptyRef := getRef("with_empty")
	if !emptyRef.SingleTokenLower() {
		t.Fatal("with_empty: expected SingleTokenLower")
	}
	if lo, hi, _, ok := emptyRef.SingleTokenBounds(); !ok || lo != 10 || hi != 10 {
		t.Fatalf("with_empty bounds = (%d, %d, %v), want (10, 10, true)", lo, hi, ok)
	}

	// dict_tok: single-token dictionary
	dictRef := getRef("dict_tok")
	if !dictRef.SingleTokenLower() || !dictRef.Dict() {
		t.Fatalf("dict_tok: SingleTokenLower=%v Dict=%v", dictRef.SingleTokenLower(), dictRef.Dict())
	}

	// body, const_tok, unicode_tok must NOT set flagSingleToken
	for _, name := range []string{"body", "const_tok", "unicode_tok"} {
		ref := getRef(name)
		if ref.SingleToken() {
			t.Fatalf("%s unexpectedly set SingleToken", name)
		}
	}
	if !getRef("body").Paged() {
		t.Fatal("body should stay paged")
	}
}

func TestFindEqualTimedAndNonPackedDict(t *testing.T) {
	t.Parallel()
	const rows = 2048
	baseT := int64(1_700_000_000_000_000_000)

	for _, sparse := range []bool{false, true} {
		t.Run(fmt.Sprintf("sparse=%v", sparse), func(t *testing.T) {
			batch := shred.NewBatch(shred.Options{})
			wantTimed := make([]string, rows)
			wantDict := make([]string, rows)
			present := make([]bool, rows)
			for r := range rows {
				ts := baseT + int64(r)*1_000_000
				batch.Times = append(batch.Times, ts)
				if sparse && r%5 == 0 {
					continue
				}
				present[r] = true
				// encTimed column with runs and exceptions.
				var tv string
				switch {
				case r == 11:
					tv = "outliervalue"
				case r == 12:
					tv = "outliervalue" // run on an exception!
				case r >= 100 && r < 110:
					tv = fmt.Sprintf("%019d", baseT+100*1_000_000) // run on a regular value
				default:
					tv = fmt.Sprintf("%019d", ts+int64(r%7))
				}
				wantTimed[r] = tv
				batch.Col("tid", vec.KindString).AppendBytes(r, []byte(tv))

				// Variable-length repeating dictionary (non-packed encDict).
				k := r % 30
				dv := fmt.Sprintf("service%d%s", k, strings.Repeat("x", k%17))
				wantDict[r] = dv
				batch.Col("svc", vec.KindString).AppendBytes(r, []byte(dv))
			}
			batch.Rows = rows

			var buf bytes.Buffer
			w := NewWriter(&buf, Options{Ordered: true, NoTokenFilter: true})
			if err := w.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			raw := buf.Bytes()
			p, err := Open(raw)
			if err != nil {
				t.Fatal(err)
			}

			var b Block
			if err := p.OpenBlock(0, &b); err != nil {
				t.Fatal(err)
			}
			defer b.Release()

			tidID, _ := p.PathID("tid")
			tidRef, _ := b.Column(tidID, vec.KindString)
			if !tidRef.Timed() {
				t.Fatalf("tid: expected encTimed, got enc=%d", tidRef.enc)
			}
			svcID, _ := p.PathID("svc")
			svcRef, _ := b.Column(svcID, vec.KindString)
			if !svcRef.Dict() {
				t.Fatalf("svc: expected encDict, got enc=%d", svcRef.enc)
			}

			// Local + remote differential verification.
			rp, err := OpenSource(t.Context(), newMockRemoteSource(raw, remoteS3Policy()), p.TailHint())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = rp.Close() }()
			var rb Block
			if err := rp.OpenBlock(0, &rb); err != nil {
				t.Fatal(err)
			}
			defer rb.Release()
			rtidRef, _ := rb.Column(tidID, vec.KindString)
			rsvcRef, _ := rb.Column(svcID, vec.KindString)

			check := func(name string, lref, rref *ColumnRef, vals []string, probes []string) {
				for _, want := range probes {
					var expect []uint32
					for r := range rows {
						if present[r] && vals[r] == want {
							expect = append(expect, uint32(r))
						}
					}
					lGot, lOK, lErr := b.FindEqual(lref, []byte(want), nil)
					if lErr != nil || !lOK || !slices.Equal(lGot, expect) {
						t.Fatalf("%s local FindEqual(%q) = (%v,%v,%v), want (%v,true,nil)", name, want, lGot, lOK, lErr, expect)
					}
					rGot, rOK, rErr := rb.FindEqual(rref, []byte(want), nil)
					if rErr != nil || !rOK || !slices.Equal(rGot, expect) {
						t.Fatalf("%s remote FindEqual(%q) = (%v,%v,%v), want (%v,true,nil)", name, want, rGot, rOK, rErr, expect)
					}
				}
			}

			firstValid := 0
			for !present[firstValid] {
				firstValid++
			}
			check("tid", tidRef, rtidRef, wantTimed, []string{
				wantTimed[firstValid],
				"outliervalue",
				fmt.Sprintf("%019d", baseT+100*1_000_000),
				fmt.Sprintf("%019d", baseT+999999999),
				"wrongshape",
				"",
			})
			check("svc", svcRef, rsvcRef, wantDict, []string{
				wantDict[firstValid],
				wantDict[17],
				"service999absent",
				"",
			})
		})
	}
}

func TestSingleTokenCopyBlockSharedMergeAndCorruptStats(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 6))
	const rows = 512

	// Build two parts with a repeating single-token column so Merge creates a
	// shared part dictionary and converts blocks via copyBlock / patchCopied.
	build := func(seed int) *Part {
		batch := shred.NewBatch(shred.Options{})
		for r := range rows {
			batch.Times = append(batch.Times, int64(seed*rows+r)*1000)
			batch.Col("acct", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("acct%04d", r%64)))
			batch.Col("cid", vec.KindString).AppendBytes(r, []byte(makeCIDv1(rng)))
		}
		batch.Rows = rows
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true})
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

		return p
	}

	p1, p2 := build(1), build(2)
	var merged bytes.Buffer
	mw := NewWriter(&merged, Options{Ordered: true, Dictionary: true})
	if err := Merge(mw, []*Part{p1, p2}, rows); err != nil {
		t.Fatal(err)
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	mp, err := Open(merged.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if mp.CompatFlags()&CompatSingleToken == 0 {
		t.Fatalf("merged part missing CompatSingleToken: %#x", mp.CompatFlags())
	}
	var u Usage
	if err := mp.AddUsage(&u, anyPath); err != nil {
		t.Fatal(err)
	}
	if u.Regions["directories.unaccounted"] != 0 {
		t.Fatalf("merged directories.unaccounted = %d", u.Regions["directories.unaccounted"])
	}
	var b Block
	for bi := range mp.NumBlocks() {
		if err := mp.OpenBlock(bi, &b); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"acct", "cid"} {
			id, _ := mp.PathID(name)
			ref, ok := b.Column(id, vec.KindString)
			if !ok || !ref.SingleTokenLower() {
				t.Fatalf("block %d %s: expected SingleTokenLower, ok=%v ref=%+v", bi, name, ok, ref)
			}
		}
	}

	// Corrupt single-token stats must mark ColumnRef bad.
	var valid8 [8]byte
	binary.LittleEndian.PutUint64(valid8[:], packSingleTokenMeta(1, 4, 8))
	var zeroMask [8]byte
	binary.LittleEndian.PutUint64(zeroMask[:], packSingleTokenMeta(0, 4, 8))
	var badRange [8]byte
	binary.LittleEndian.PutUint64(badRange[:], packSingleTokenMeta(1, 9, 4))

	corruptCases := []struct {
		name  string
		kind  vec.Kind
		enc   uint8
		ext   uint8
		stats []byte
	}{
		{"const_with_flag", vec.KindString, encConst, flagSingleToken, append([]byte{1, 'a'}, valid8[:]...)},
		{"int_with_flag", vec.KindInt, encFlat, flagSingleToken, append([]byte{0, 0}, valid8[:]...)},
		{"lower_without_flag", vec.KindString, encFlat, flagSingleTokenLower, nil},
		{"truncated_meta", vec.KindString, encFlat, flagSingleToken, valid8[:4]},
		{"zero_char_mask", vec.KindString, encFlat, flagSingleToken, zeroMask[:]},
		{"min_gt_max", vec.KindString, encFlat, flagSingleToken, badRange[:]},
	}
	for _, tc := range corruptCases {
		c := ColumnRef{Kind: tc.kind, enc: tc.enc, extFlags: tc.ext, length: 100}
		readStats(tc.stats, 0, &c, true, true)
		if !c.bad {
			t.Fatalf("%s: expected ColumnRef.bad == true", tc.name)
		}
	}
}

func TestSingleTokenSkipsTokenFilterProbeIO(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(99, 100))
	const rows = 2048

	batch := shred.NewBatch(shred.Options{})
	for r := range rows {
		batch.Times = append(batch.Times, int64(r)*1_000_000)
		batch.Col("cid", vec.KindString).AppendBytes(r, []byte(makeCIDv1(rng)))
		batch.Col("span", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("%016x", rng.Uint64())))
	}
	batch.Rows = rows

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	cidID, _ := p.PathID("cid")
	spanID, _ := p.PathID("span")
	if !p.OwnFilter(0, cidID, vec.KindString) || !p.OwnFilter(0, spanID, vec.KindString) {
		t.Fatalf("expected own filters for cid and span")
	}

	src := newMockRemoteSource(raw, remoteS3Policy())
	rp, err := OpenSource(t.Context(), src, p.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rp.Close() }()

	var b Block
	if err := rp.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	// Both cid (len 59) and span (len 16) have own token filters; probing for
	// "error" (len 5) must rule both out from SingleTokenMeta with zero filter IO.
	pat := tokenfilter.Word("error").IgnoreCase()
	fp := FilterProbe{
		Hashes: pat.Tokens(nil),
		Words:  pat.AppendTokenWords(nil),
	}

	src.resetStats()
	may, err := b.MayContainProbeIn(cidID, vec.KindString, fp)
	if err != nil || may {
		t.Fatalf("MayContainProbeIn(cid, error) = (%v, %v), want (false, nil)", may, err)
	}
	bm, err := b.ColumnsMayContainProbe(nil, fp)
	if err != nil {
		t.Fatalf("ColumnsMayContainProbe: %v", err)
	}
	for i := range b.Columns() {
		if bm.Get(i) {
			t.Fatalf("ColumnsMayContainProbe bit %d set, want all clear", i)
		}
	}
	if gets, _, _, bytesRead, _ := src.stats(); gets != 0 || bytesRead != 0 {
		t.Fatalf("filter probes performed %d remote reads (%d bytes), want 0", gets, bytesRead)
	}
}

func TestFindTimedBase32OverflowAndRemoteDictMissIO(t *testing.T) {
	t.Parallel()
	const rows = 512
	// Base32-sortable 13-char Bluesky TID alphabet (radixBits=5, headDigits=13 -> 65 bits, over=1).
	const b32 = "234567abcdefghijklmnopqrstuvwxyz"
	encodeTID := func(u uint64) string {
		var buf [13]byte
		for i := 12; i >= 0; i-- {
			buf[i] = b32[u&31]
			u >>= 5
		}

		return string(buf[:])
	}

	baseT := int64(1_700_000_000_000_000)
	batch := shred.NewBatch(shred.Options{})
	var sampleConforming string
	var overflowTID string
	for r := range rows {
		tsUs := baseT + int64(r)*1000
		batch.Times = append(batch.Times, tsUs*1000)
		// Real ATProto TID layout: (unix_micros << 10) | clockID -> 63 bits in 13 base32 chars (65 bits, over=1).
		tid := encodeTID((uint64(tsUs) << 10) | uint64((r*37)&1023))
		if r == 10 {
			sampleConforming = tid
			// Flip bit 4 of the first 5-bit digit (bit 64 -> +16 mod 32):
			// same low 60 bits, different top char so naive parsing wraps to identical uint64.
			b := []byte(tid)
			topIdx := strings.IndexByte(b32, b[0])
			b[0] = b32[topIdx^16]
			overflowTID = string(b)
		}
		if r == 20 {
			// Store one real overflow TID (must be encoded as an exception).
			tid = overflowTID
		}
		batch.Col("rkey", vec.KindString).AppendBytes(r, []byte(tid))
		// Variable-length repeating dict (non-packed encDict) + fixed-length dict (packed encDict).
		k := r % 20
		batch.Col("svc", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("service%02d%s", k, strings.Repeat("x", k%11))))
		batch.Col("code", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("code%012x", k)))
	}
	batch.Rows = rows

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true, NoTokenFilter: true})
	if err := w.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	rkeyID, _ := p.PathID("rkey")
	rkeyRef, _ := b.Column(rkeyID, vec.KindString)
	if !rkeyRef.Timed() {
		t.Fatalf("rkey: expected encTimed, got enc=%d", rkeyRef.enc)
	}
	// Searching for sampleConforming must match ONLY row 10, never row 20.
	got, ok, err := b.FindEqual(rkeyRef, []byte(sampleConforming), nil)
	if err != nil || !ok || !slices.Equal(got, []uint32{10}) {
		t.Fatalf("FindEqual(%q) = (%v,%v,%v), want ([10],true,nil)", sampleConforming, got, ok, err)
	}
	if int(b.d.timed.radixBits)*b.d.timed.headDigits <= 64 {
		t.Fatalf("expected radixBits*headDigits > 64, got %d*%d (from=%d to=%d)",
			b.d.timed.radixBits, b.d.timed.headDigits, b.d.timed.from, b.d.timed.to)
	}
	// Searching for overflowTID (which wraps mod 2^64 to sampleConforming's head)
	// must match ONLY row 20 (exception), NEVER row 10!
	got, ok, err = b.FindEqual(rkeyRef, []byte(overflowTID), nil)
	if err != nil || !ok || !slices.Equal(got, []uint32{20}) {
		t.Fatalf("FindEqual(overflow %q) = (%v,%v,%v), want ([20],true,nil)", overflowTID, got, ok, err)
	}
	// Searching for an absent overflow TID wrapping to row 11 must return empty!
	tid11 := []byte(encodeTID((uint64(baseT+11*1000) << 10) | uint64((11*37)&1023)))
	tid11[0] = b32[strings.IndexByte(b32, tid11[0])^16]
	got, ok, err = b.FindEqual(rkeyRef, tid11, nil)
	if err != nil || !ok || len(got) != 0 {
		t.Fatalf("FindEqual(absent overflow %q) = (%v,%v,%v), want ([],true,nil)", tid11, got, ok, err)
	}

	// Verify remote FindEqual on encDict (both non-packed and packed) reads only
	// headSpan (not codes) when want is absent.
	src := newMockRemoteSource(raw, remoteS3Policy())
	rp, err := OpenSource(t.Context(), src, p.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rp.Close() }()
	var rb Block
	if err := rp.OpenBlock(0, &rb); err != nil {
		t.Fatal(err)
	}
	defer rb.Release()

	for _, colName := range []string{"svc", "code"} {
		cid, _ := rp.PathID(colName)
		cref, _ := rb.Column(cid, vec.KindString)
		if !cref.Dict() {
			t.Fatalf("%s: expected encDict", colName)
		}
		src.resetStats()
		got, ok, err := rb.FindEqual(cref, []byte("absentvalue00000"), nil)
		if err != nil || !ok || len(got) != 0 {
			t.Fatalf("%s remote miss: got (%v,%v,%v)", colName, got, ok, err)
		}
		_, _, _, bytesRead, _ := src.stats()
		if bytesRead > int64(cref.head) {
			t.Fatalf("%s remote FindEqual miss read %d bytes > head %d (chunk %d); codes should not be fetched",
				colName, bytesRead, cref.head, cref.length)
		}
	}
}

func TestColumnRefMayEqualBytes(t *testing.T) {
	t.Parallel()
	const rows = 256
	batch := shred.NewBatch(shred.Options{})
	for r := range rows {
		batch.Times = append(batch.Times, int64(1_700_000_000_000_000+r*1000))
		// Lowercase hex 16-char single-token column (no empty strings).
		batch.Col("hex", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("a%015x", r)))
		// Lowercase hex with one empty string at row 0.
		if r == 0 {
			batch.Col("hex_empty", vec.KindString).AppendBytes(r, nil)
		} else {
			batch.Col("hex_empty", vec.KindString).AppendBytes(r, []byte(fmt.Sprintf("a%015x", r)))
		}
		// Constant column.
		batch.Col("cst", vec.KindString).AppendBytes(r, []byte("only-value"))
	}
	batch.Rows = rows

	var buf bytes.Buffer
	w := NewWriter(&buf, Options{NoTokenFilter: true})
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
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	defer b.Release()

	hexID, _ := p.PathID("hex")
	hexRef, _ := b.Column(hexID, vec.KindString)
	if hexRef.MayEqualBytes(nil) {
		t.Fatal("non-empty hex column must rule out empty string")
	}
	if hexRef.MayEqualBytes([]byte("a00000000000000z")) {
		t.Fatal("hex column must rule out char 'z'")
	}
	if hexRef.MayEqualBytes([]byte("A000000000000001")) {
		t.Fatal("lowercase hex column must rule out uppercase 'A'")
	}
	if hexRef.MayEqualBytes([]byte("a0000000000000")) {
		t.Fatal("16-char hex column must rule out 14-char string")
	}
	if hexRef.MayEqualBytes([]byte("a0000000-0000001")) {
		t.Fatal("single-token hex column must rule out separator '-'")
	}
	if !hexRef.MayEqualBytes([]byte("a000000000000001")) {
		t.Fatal("hex column must allow existing value")
	}

	hexEmptyID, _ := p.PathID("hex_empty")
	hexEmptyRef, _ := b.Column(hexEmptyID, vec.KindString)
	if !hexEmptyRef.MayEqualBytes(nil) {
		t.Fatal("hex_empty column must allow empty string")
	}
	if hexEmptyRef.MayEqualBytes([]byte("a00000000000000z")) {
		t.Fatal("hex_empty column must still rule out char 'z'")
	}

	cstID, _ := p.PathID("cst")
	cstRef, _ := b.Column(cstID, vec.KindString)
	if !cstRef.MayEqualBytes([]byte("only-value")) || cstRef.MayEqualBytes([]byte("other")) {
		t.Fatal("const column MayEqualBytes mismatch")
	}
}
