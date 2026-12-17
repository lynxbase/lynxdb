package part

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func synthWord(seed uint64, n int) string {
	const alpha = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKMNPQRSTUVWXYZ"
	b := make([]byte, n)
	x := seed + 1
	for i := range b {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		b[i] = alpha[x%uint64(len(alpha))]
	}

	return string(b)
}

func lengthsTestDocs(rows int) []string {
	docs := make([]string, rows)
	longPad := strings.Repeat("abcdefghij", 14)

	// Codes8 paged dictionary (~40 entries, >40 KiB raw -> encDict + flagPaged).
	dict8 := make([]string, 40)
	for i := range dict8 {
		dict8[i] = fmt.Sprintf("d8-%s-🚀-%s-%s", synthWord(uint64(i+10), 6), synthWord(uint64(i+100), 600+i%40), strings.Repeat("日", i%7))
	}
	// Codes16 paged dictionary (300 entries, variable lengths, ~75 KiB raw -> encDict + flagPaged + Codes16).
	dict16 := make([]string, 300)
	for i := range dict16 {
		dict16[i] = fmt.Sprintf("d16-%s-%s-%s", synthWord(uint64(i+500), 12), synthWord(uint64(i+1000), 220+i%60), strings.Repeat("é", i%9))
	}
	// Uniform-length paged dictionary (30 entries, all identical byte length, non-packable).
	dictUniform := make([]string, 30)
	for i := range dictUniform {
		dictUniform[i] = fmt.Sprintf("uni-%s-%s", synthWord(uint64(i+2000), 64), synthWord(uint64(i+3000), 560))
	}
	// Unpaged Codes8 dictionary with runs (for codesRuns coverage).
	dictRuns := []string{"alpha", "beta-longer", "γ", "delta-🚀-end"}

	for r := range docs {
		var b strings.Builder
		fmt.Fprintf(&b, `{"const_dense":"héllo🚀","const_empty":""`)
		if r%3 == 0 {
			b.WriteString(`,"const_sparse":"const-sparse-日本語"`)
		}
		// Unpaged flat variable-length (short non-numeric strings, <16 KiB raw).
		if r%11 == 0 {
			b.WriteString(`,"flat_unpaged_var":""`)
		} else {
			fmt.Fprintf(&b, `,"flat_unpaged_var":"%s"`, synthWord(uint64(r+1), 4+r%7))
		}
		// Paged flat dense variable-length with ASCII, multi-byte UTF-8, and "".
		switch {
		case r%13 == 0:
			b.WriteString(`,"flat_paged_dense":""`)
		case r%5 == 0:
			fmt.Fprintf(&b, `,"flat_paged_dense":"https://example.com/日本語/%s/%s"`, synthWord(uint64(r+5000), 8), longPad[:20+r%90])
		default:
			fmt.Fprintf(&b, `,"flat_paged_dense":"https://example.com/p/%s/%s"`, synthWord(uint64(r+7000), 8), longPad[:15+r%100])
		}
		// Paged flat dense uniform-length (intConst lengths, high-entropy non-packable UTF-8).
		fmt.Fprintf(&b, `,"flat_paged_uniform":"é%s"`, synthWord(uint64(r+9000), 48))
		// Paged flat inline sparse.
		if r%4 != 0 {
			fmt.Fprintf(&b, `,"flat_paged_sparse":"sp-%s-%s"`, synthWord(uint64(r+11000), 8), longPad[:25+r%70])
		}
		// Shared presence group: paged flat + unpaged flat + int.
		if r%3 == 1 {
			fmt.Fprintf(&b, `,"sh_paged":"sh-%s-%s","sh_unpaged":"%s","sh_int":%d`,
				synthWord(uint64(r+13000), 8), longPad[:30+r%60], synthWord(uint64(r+15000), 5+r%6), r*7)
		}
		// Paged dict Codes8 dense.
		fmt.Fprintf(&b, `,"dict8_paged":"%s"`, dict8[r%len(dict8)])
		// Paged dict Codes16 dense (repeat enough early to trigger encDict while using all 300 entries).
		d16Idx := r % len(dict16)
		if r < 256 && r%2 == 0 {
			d16Idx = (r / 2) % 32
		}
		fmt.Fprintf(&b, `,"dict16_paged":"%s"`, dict16[d16Idx])
		// Paged dict Codes16 sparse.
		if r%5 < 4 {
			fmt.Fprintf(&b, `,"dict16_paged_sparse":"%s"`, dict16[(r*7)%len(dict16)])
		}
		// Paged dict uniform length.
		fmt.Fprintf(&b, `,"dict_uniform_paged":"%s"`, dictUniform[r%len(dictUniform)])
		// Unpaged dict with runs (long runs of equal values -> codesRuns).
		fmt.Fprintf(&b, `,"dict_runs":"%s"`, dictRuns[(r/128)%len(dictRuns)])
		// Mixed-kind path: paged string on even rows, int on odd rows.
		if r%2 == 0 {
			fmt.Fprintf(&b, `,"mixed":"mx-%s-%s"`, synthWord(uint64(r+17000), 8), longPad[:35+r%50])
		} else {
			fmt.Fprintf(&b, `,"mixed":%d`, r*13)
		}
		b.WriteByte('}')
		docs[r] = b.String()
	}

	return docs
}

func assertDecodeLengthsMatchesDecode(t *testing.T, b *Block, ref *ColumnRef, dst *vec.Column) (ok bool) {
	t.Helper()
	var full vec.Column
	if err := b.Decode(ref, &full); err != nil {
		t.Fatalf("Decode(path=%d kind=%v): %v", ref.PathID, ref.Kind, err)
	}
	ok, err := b.DecodeLengths(ref, dst)
	if err != nil {
		t.Fatalf("DecodeLengths(path=%d kind=%v enc=%d): %v", ref.PathID, ref.Kind, ref.enc, err)
	}
	if !ok {
		return false
	}
	if dst.Kind != vec.KindInt || dst.Rows != b.Rows {
		t.Fatalf("DecodeLengths: Kind=%v Rows=%d, want KindInt Rows=%d", dst.Kind, dst.Rows, b.Rows)
	}
	if (dst.Valid != nil) != (full.Valid != nil) {
		t.Fatalf("DecodeLengths: Valid=%v, Decode Valid=%v", dst.Valid != nil, full.Valid != nil)
	}
	if dst.Layout != vec.Const && dst.Layout != vec.Flat {
		t.Fatalf("DecodeLengths: unexpected layout %v", dst.Layout)
	}
	for r := 0; r < b.Rows; r++ {
		if dst.IsValid(r) != full.IsValid(r) {
			t.Fatalf("row %d: valid=%v, want %v", r, dst.IsValid(r), full.IsValid(r))
		}
		if !full.IsValid(r) {
			continue
		}
		want := int64(len(full.Bytes(r)))
		if got := dst.Int(r); got != want {
			t.Fatalf("row %d: len=%d, want %d (val=%q)", r, got, want, full.Bytes(r))
		}
	}

	return true
}

func TestDecodeLengthsAllEncodings(t *testing.T) {
	t.Parallel()
	const rows = 1024
	p := batchPart(t, lengthsTestDocs(rows), rows, Options{}, false)
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}

	wantEnc := map[string]struct {
		enc       uint8
		paged     bool
		wantConst bool
	}{
		"const_dense":         {enc: encConst, wantConst: true},
		"const_empty":         {enc: encConst, wantConst: true},
		"const_sparse":        {enc: encConst, wantConst: true},
		"flat_unpaged_var":    {enc: encFlat, paged: false},
		"flat_paged_dense":    {enc: encFlat, paged: true},
		"flat_paged_uniform":  {enc: encFlat, paged: true, wantConst: true},
		"flat_paged_sparse":   {enc: encFlat, paged: true},
		"sh_paged":            {enc: encFlat, paged: true},
		"sh_unpaged":          {enc: encFlat, paged: false},
		"dict8_paged":         {enc: encDict, paged: true},
		"dict16_paged":        {enc: encDict, paged: true},
		"dict16_paged_sparse": {enc: encDict, paged: true},
		"dict_uniform_paged":  {enc: encDict, paged: true, wantConst: true},
		"dict_runs":           {enc: encDict, paged: false},
		"mixed":               {enc: encFlat, paged: true},
	}

	// Reuse a single destination column across every call to test state hygiene.
	var dst vec.Column
	for name, exp := range wantEnc {
		t.Run(name, func(t *testing.T) {
			id, ok := p.PathID(name)
			if !ok {
				t.Fatalf("missing path %s", name)
			}
			ref, ok := b.Column(id, vec.KindString)
			if !ok {
				t.Fatalf("missing string column %s", name)
			}
			if ref.enc != exp.enc {
				t.Fatalf("%s: enc=%d, want %d", name, ref.enc, exp.enc)
			}
			if gotPaged := ref.flags&flagPaged != 0; gotPaged != exp.paged {
				t.Fatalf("%s: paged=%v, want %v", name, gotPaged, exp.paged)
			}
			if !assertDecodeLengthsMatchesDecode(t, &b, ref, &dst) {
				t.Fatalf("%s: DecodeLengths returned ok=false, want true", name)
			}
			if exp.wantConst && dst.Layout != vec.Const {
				t.Fatalf("%s: layout=%v, want Const", name, dst.Layout)
			}
		})
	}

	// Non-string columns return (false, nil).
	t.Run("non_string", func(t *testing.T) {
		id, ok := p.PathID("sh_int")
		if !ok {
			t.Fatal("missing sh_int")
		}
		ref, ok := b.Column(id, vec.KindInt)
		if !ok {
			t.Fatal("missing sh_int KindInt")
		}
		if ok, err := b.DecodeLengths(ref, &dst); err != nil || ok {
			t.Fatalf("DecodeLengths(KindInt) = (%v, %v), want (false, nil)", ok, err)
		}
	})

	// encShared uniform (!d.Odd()) returns (true, nil) with vec.Const;
	// encShared with exceptions (d.Odd()) returns (false, nil).
	t.Run("shared_uniform", func(t *testing.T) {
		sp := plannedPart(t, sharedDictDocs(), 2048, Options{NoTokenFilter: true})
		var sb Block
		if err := sp.OpenBlock(0, &sb); err != nil {
			t.Fatal(err)
		}
		id, _ := sp.PathID("did")
		ref, ok := sb.Column(id, vec.KindString)
		if !ok || !ref.Shared() {
			t.Fatalf("did: expected encShared, got ok=%v enc=%v", ok, ref)
		}
		d, _ := sp.Dictionary(id)
		if d.Odd() {
			t.Fatal("expected uniform shared dictionary (!d.Odd())")
		}
		var out vec.Column
		if !assertDecodeLengthsMatchesDecode(t, &sb, ref, &out) {
			t.Fatal("DecodeLengths on uniform encShared returned false")
		}
		if out.Layout != vec.Const || out.Ints[0] != int64(d.reader.stride) {
			t.Fatalf("uniform encShared: layout=%v len=%v, want Const(%d)", out.Layout, out.Ints, d.reader.stride)
		}
	})

	t.Run("shared_odd_fallback", func(t *testing.T) {
		sp := plannedPart(t, accountDocs(12000, 1500, 40, 7), 2048, Options{NoTokenFilter: true})
		var sb Block
		if err := sp.OpenBlock(0, &sb); err != nil {
			t.Fatal(err)
		}
		id, _ := sp.PathID("did")
		ref, ok := sb.Column(id, vec.KindString)
		if !ok || !ref.Shared() {
			t.Fatalf("did: expected encShared, got ok=%v", ok)
		}
		d, _ := sp.Dictionary(id)
		if !d.Odd() {
			t.Fatal("expected odd shared dictionary (d.Odd())")
		}
		var out vec.Column
		if ok, err := sb.DecodeLengths(ref, &out); err != nil || ok {
			t.Fatalf("odd encShared: DecodeLengths = (%v, %v), want (false, nil)", ok, err)
		}
	})

	// encTimed returns (false, nil) for clean fallback.
	t.Run("timed_fallback", func(t *testing.T) {
		base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)
		tdocs := make([]string, 256)
		for i := range tdocs {
			ts := base.Add(time.Duration(i) * time.Millisecond)
			tdocs[i] = fmt.Sprintf(`{"stamp":%q}`, ts.Format("2006-01-02T15:04:05.000Z"))
		}
		tp := batchPart(t, tdocs, 256, Options{}, false)
		var tb Block
		if err := tp.OpenBlock(0, &tb); err != nil {
			t.Fatal(err)
		}
		id, _ := tp.PathID("stamp")
		ref, ok := tb.Column(id, vec.KindString)
		if !ok || ref.enc != encTimed {
			t.Fatalf("stamp: expected encTimed, got ok=%v enc=%v", ok, ref)
		}
		var out vec.Column
		if ok, err := tb.DecodeLengths(ref, &out); err != nil || ok {
			t.Fatalf("encTimed: DecodeLengths = (%v, %v), want (false, nil)", ok, err)
		}
	})

	// Legacy format30 and format31 fixtures.
	for name, ver := range map[string]uint32{"format30.part": prevPlainVersion, "format31.part": prevFormatVersion} {
		t.Run("legacy/"+name, func(t *testing.T) {
			lp := openFixture(t, name, ver)
			var lb Block
			if err := lp.OpenBlock(0, &lb); err != nil {
				t.Fatal(err)
			}
			var out vec.Column
			for _, ref := range lb.Columns() {
				if ref.Kind != vec.KindString {
					continue
				}
				assertDecodeLengthsMatchesDecode(t, &lb, &ref, &out)
			}
		})
	}
}

func spansOverlap(a, b [2]int) bool {
	return a[0] < b[1] && b[0] < a[1]
}

func TestAheadUseLengthsZeroTextPageIO(t *testing.T) {
	t.Parallel()
	// Use 2048 rows with variable-length high-entropy paged flat and dict
	// columns whose compressed text pages exceed aheadGap (32 KiB) so front and
	// codes stay distinct spans with zero overlap on compressed text pages.
	const rows = 2048
	docs := make([]string, rows)
	dictEntries := make([]string, 300)
	for i := range dictEntries {
		dictEntries[i] = fmt.Sprintf("e%03d-%s", i, synthWord(uint64(i+50000), 260+i%80))
	}
	for r := range docs {
		var b strings.Builder
		fmt.Fprintf(&b, `{"const_dense":"abc","flat_paged":"%s"`, synthWord(uint64(r+1), 40+r%37))
		if r%3 == 0 {
			b.WriteString(`,"const_sparse":"xyz"`)
		}
		if r%5 != 0 {
			fmt.Fprintf(&b, `,"flat_paged_inline":"%s"`, synthWord(uint64(r+10000), 40+r%31))
		}
		if r%3 == 1 {
			fmt.Fprintf(&b, `,"sh_paged_a":"%s","sh_paged_b":%d`, synthWord(uint64(r+20000), 50+r%29), r)
		}
		dIdx := r % len(dictEntries)
		if r < 256 && r%2 == 0 {
			dIdx = (r / 2) % 32
		}
		fmt.Fprintf(&b, `,"dict_paged":"%s"`, dictEntries[dIdx])
		if r%2 == 0 {
			fmt.Fprintf(&b, `,"mixed":"%s"`, synthWord(uint64(r+30000), 40+r%23))
		} else {
			fmt.Fprintf(&b, `,"mixed":%d`, r)
		}
		b.WriteByte('}')
		docs[r] = b.String()
	}

	p := batchPart(t, docs, rows, Options{}, false)
	var asked [][2]int
	p.SetReadAhead(func(off, n int) { asked = append(asked, [2]int{off, off + n}) })
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}

	checkNoOverlap := func(t *testing.T, name string, textSpan [2]int) {
		t.Helper()
		if textSpan[1] <= textSpan[0] {
			t.Fatalf("%s: empty text span %v", name, textSpan)
		}
		for _, s := range asked {
			if spansOverlap(s, textSpan) {
				t.Fatalf("%s: UseLengths readAhead span %v overlaps text pages %v", name, s, textSpan)
			}
		}
	}

	t.Run("const_dense", func(t *testing.T) {
		p.ForgetReadAhead()
		asked = asked[:0]
		id, _ := p.PathID("const_dense")
		b.Ahead([]Want{{ID: id, Use: UseLengths}})
		if len(asked) != 0 {
			t.Fatalf("const_dense: asked %v, want none", asked)
		}
	})

	t.Run("const_sparse", func(t *testing.T) {
		p.ForgetReadAhead()
		asked = asked[:0]
		id, _ := p.PathID("const_sparse")
		ref, _ := b.Column(id, vec.KindString)
		b.Ahead([]Want{{ID: id, Use: UseLengths}})
		want := [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
		if len(asked) != 1 || asked[0] != want {
			t.Fatalf("const_sparse: asked %v, want [%v]", asked, want)
		}
	})

	for _, name := range []string{"flat_paged", "flat_paged_inline"} {
		t.Run(name, func(t *testing.T) {
			p.ForgetReadAhead()
			asked = asked[:0]
			id, _ := p.PathID(name)
			ref, _ := b.Column(id, vec.KindString)
			if ref.enc != encFlat || ref.flags&flagPaged == 0 {
				t.Fatalf("%s: expected paged encFlat, enc=%d flags=%d", name, ref.enc, ref.flags)
			}
			b.Ahead([]Want{{ID: id, Use: UseLengths}})
			wantFront := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.front)}
			textSpan := [2]int{b.start + int(ref.off+ref.front), b.start + int(ref.off+ref.length)}
			if len(asked) != 1 || asked[0] != wantFront {
				t.Fatalf("%s: asked %v, want [%v]", name, asked, wantFront)
			}
			checkNoOverlap(t, name, textSpan)
			// Follow-up DecodeLengths issues zero additional readAhead calls.
			asked = asked[:0]
			var col vec.Column
			if ok, err := b.DecodeLengths(ref, &col); err != nil || !ok {
				t.Fatalf("%s: DecodeLengths=(%v, %v)", name, ok, err)
			}
			if len(asked) != 0 {
				t.Fatalf("%s: DecodeLengths asked %v after UseLengths", name, asked)
			}
		})
	}

	t.Run("sh_paged_a", func(t *testing.T) {
		p.ForgetReadAhead()
		asked = asked[:0]
		id, _ := p.PathID("sh_paged_a")
		ref, _ := b.Column(id, vec.KindString)
		if ref.enc != encFlat || ref.flags&flagPaged == 0 || ref.flags&flagSharedPresence == 0 {
			t.Fatalf("sh_paged_a: expected paged shared-presence encFlat, enc=%d flags=%d", ref.enc, ref.flags)
		}
		b.Ahead([]Want{{ID: id, Use: UseLengths}})
		textSpan := [2]int{b.start + int(ref.off+ref.front), b.start + int(ref.off+ref.length)}
		if len(asked) == 0 {
			t.Fatal("sh_paged_a: expected readAhead spans")
		}
		checkNoOverlap(t, "sh_paged_a", textSpan)
		asked = asked[:0]
		var col vec.Column
		if ok, err := b.DecodeLengths(ref, &col); err != nil || !ok {
			t.Fatalf("sh_paged_a: DecodeLengths=(%v, %v)", ok, err)
		}
		if len(asked) != 0 {
			t.Fatalf("sh_paged_a: DecodeLengths asked %v after UseLengths", asked)
		}
	})

	t.Run("dict_paged", func(t *testing.T) {
		p.ForgetReadAhead()
		asked = asked[:0]
		id, _ := p.PathID("dict_paged")
		ref, _ := b.Column(id, vec.KindString)
		if ref.enc != encDict || ref.flags&flagPaged == 0 {
			t.Fatalf("dict_paged: expected paged encDict, enc=%d flags=%d", ref.enc, ref.flags)
		}
		if ref.head-ref.front <= aheadGap {
			t.Fatalf("dict_paged: compressed text pages (%d B) must exceed aheadGap (%d B)", ref.head-ref.front, aheadGap)
		}
		b.Ahead([]Want{{ID: id, Use: UseLengths}})
		wantFront := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.front)}
		wantCodes := [2]int{b.start + int(ref.off+ref.head), b.start + int(ref.off+ref.length)}
		textSpan := [2]int{b.start + int(ref.off+ref.front), b.start + int(ref.off+ref.head)}
		if len(asked) != 2 || asked[0] != wantFront || asked[1] != wantCodes {
			t.Fatalf("dict_paged: asked %v, want [%v %v]", asked, wantFront, wantCodes)
		}
		checkNoOverlap(t, "dict_paged", textSpan)
		asked = asked[:0]
		var col vec.Column
		if ok, err := b.DecodeLengths(ref, &col); err != nil || !ok {
			t.Fatalf("dict_paged: DecodeLengths=(%v, %v)", ok, err)
		}
		if len(asked) != 0 {
			t.Fatalf("dict_paged: DecodeLengths asked %v after UseLengths", asked)
		}
	})

	t.Run("mixed_path_string_front_and_int_full", func(t *testing.T) {
		p.ForgetReadAhead()
		asked = asked[:0]
		id, _ := p.PathID("mixed")
		strRef, _ := b.Column(id, vec.KindString)
		intRef, _ := b.Column(id, vec.KindInt)
		if strRef.flags&flagPaged == 0 {
			t.Fatal("mixed string expected paged")
		}
		b.Ahead([]Want{{ID: id, Use: UseLengths}})
		strText := [2]int{b.start + int(strRef.off+strRef.front), b.start + int(strRef.off+strRef.length)}
		intSpan := [2]int{b.start + int(intRef.off), b.start + int(intRef.off+intRef.length)}
		checkNoOverlap(t, "mixed_str_text", strText)
		coveredInt := false
		for _, s := range asked {
			if s[0] <= intSpan[0] && s[1] >= intSpan[1] {
				coveredInt = true
			}
		}
		if !coveredInt {
			t.Fatalf("mixed int span %v not covered by asked %v", intSpan, asked)
		}
	})

	t.Run("shared_uniform_sparse", func(t *testing.T) {
		sp := plannedPart(t, sharedDictDocs(), 2048, Options{NoTokenFilter: true})
		var sAsked [][2]int
		sp.SetReadAhead(func(off, n int) { sAsked = append(sAsked, [2]int{off, off + n}) })
		var sb Block
		if err := sp.OpenBlock(0, &sb); err != nil {
			t.Fatal(err)
		}
		sp.ForgetReadAhead()
		sAsked = sAsked[:0]
		id, _ := sp.PathID("did")
		ref, _ := sb.Column(id, vec.KindString)
		sb.Ahead([]Want{{ID: id, Use: UseLengths}})
		want := [2]int{sb.start + int(ref.presenceOff), sb.start + int(ref.presenceOff+ref.presence)}
		if len(sAsked) != 1 || sAsked[0] != want {
			t.Fatalf("shared uniform sparse: asked %v, want [%v]", sAsked, want)
		}
	})
}

func TestDecodeLengthsBitFlips(t *testing.T) {
	t.Parallel()
	const rows = 1024
	p := batchPart(t, lengthsTestDocs(rows), rows, Options{}, false)
	var b Block
	if err := p.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}

	flipAndCheck := func(t *testing.T, path string, off int, wantErr error) {
		t.Helper()
		bad := slices.Clone(p.data)
		bad[off] ^= 0x40
		_, bb, bref := openBlockCol(t, bad, 0, path, vec.KindString)
		var col vec.Column
		ok, err := bb.DecodeLengths(bref, &col)
		if wantErr != nil {
			if err != wantErr {
				t.Fatalf("%s flip at %d: DecodeLengths=(%v, %v), want err=%v", path, off, ok, err, wantErr)
			}

			return
		}
		if err != nil || !ok {
			t.Fatalf("%s flip at %d: DecodeLengths=(%v, %v), want (true, nil)", path, off, ok, err)
		}
		if err := bb.Decode(bref, &col); err != ErrCorrupt {
			t.Fatalf("%s flip at %d: Decode=%v, want ErrCorrupt", path, off, err)
		}
	}

	// Paged flat: flip in front or presence -> ErrCorrupt; flip in text pages -> DecodeLengths succeeds.
	for _, path := range []string{"flat_paged_dense", "flat_paged_uniform", "flat_paged_sparse", "sh_paged"} {
		t.Run(path, func(t *testing.T) {
			id, _ := p.PathID(path)
			ref, _ := b.Column(id, vec.KindString)
			frontSpan := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.front)}
			textSpan := [2]int{b.start + int(ref.off+ref.front), b.start + int(ref.off+ref.length)}
			for _, off := range sampleOffsets(frontSpan) {
				flipAndCheck(t, path, off, ErrCorrupt)
			}
			if ref.flags&flagSharedPresence != 0 {
				presSpan := [2]int{b.start + int(ref.presenceOff), b.start + int(ref.presenceOff+ref.presence)}
				for _, off := range sampleOffsets(presSpan) {
					flipAndCheck(t, path, off, ErrCorrupt)
				}
			}
			for _, off := range sampleOffsets(textSpan) {
				flipAndCheck(t, path, off, nil)
			}
		})
	}

	// Paged dict non-uniform: flip in front or codes -> ErrCorrupt; flip in text pages -> DecodeLengths succeeds.
	for _, path := range []string{"dict8_paged", "dict16_paged", "dict16_paged_sparse"} {
		t.Run(path, func(t *testing.T) {
			id, _ := p.PathID(path)
			ref, _ := b.Column(id, vec.KindString)
			frontSpan := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.front)}
			textSpan := [2]int{b.start + int(ref.off+ref.front), b.start + int(ref.off+ref.head)}
			codesSpan := [2]int{b.start + int(ref.off+ref.head), b.start + int(ref.off+ref.length)}
			for _, off := range sampleOffsets(frontSpan) {
				flipAndCheck(t, path, off, ErrCorrupt)
			}
			for _, off := range sampleOffsets(codesSpan) {
				flipAndCheck(t, path, off, ErrCorrupt)
			}
			for _, off := range sampleOffsets(textSpan) {
				flipAndCheck(t, path, off, nil)
			}
		})
	}

	// Paged dict uniform: flip in front -> ErrCorrupt; flip in text pages OR codes -> DecodeLengths succeeds.
	t.Run("dict_uniform_paged", func(t *testing.T) {
		id, _ := p.PathID("dict_uniform_paged")
		ref, _ := b.Column(id, vec.KindString)
		frontSpan := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.front)}
		textSpan := [2]int{b.start + int(ref.off+ref.front), b.start + int(ref.off+ref.head)}
		codesSpan := [2]int{b.start + int(ref.off+ref.head), b.start + int(ref.off+ref.length)}
		for _, off := range sampleOffsets(frontSpan) {
			flipAndCheck(t, "dict_uniform_paged", off, ErrCorrupt)
		}
		for _, off := range sampleOffsets(textSpan) {
			flipAndCheck(t, "dict_uniform_paged", off, nil)
		}
		for _, off := range sampleOffsets(codesSpan) {
			flipAndCheck(t, "dict_uniform_paged", off, nil)
		}
	})

	// Unpaged dict: flip in head or codes -> ErrCorrupt.
	t.Run("dict_runs", func(t *testing.T) {
		id, _ := p.PathID("dict_runs")
		ref, _ := b.Column(id, vec.KindString)
		headSpan := [2]int{b.start + int(ref.off), b.start + int(ref.off+ref.head)}
		codesSpan := [2]int{b.start + int(ref.off+ref.head), b.start + int(ref.off+ref.length)}
		for _, off := range sampleOffsets(headSpan) {
			flipAndCheck(t, "dict_runs", off, ErrCorrupt)
		}
		for _, off := range sampleOffsets(codesSpan) {
			flipAndCheck(t, "dict_runs", off, ErrCorrupt)
		}
	})

	// Shared uniform (!d.Odd()): flip in presence -> ErrCorrupt; flip in codes -> DecodeLengths succeeds.
	t.Run("shared_uniform", func(t *testing.T) {
		sp := plannedPart(t, sharedDictDocs(), 2048, Options{NoTokenFilter: true})
		var sb Block
		if err := sp.OpenBlock(0, &sb); err != nil {
			t.Fatal(err)
		}
		id, _ := sp.PathID("did")
		ref, _ := sb.Column(id, vec.KindString)
		presSpan := [2]int{sb.start + int(ref.presenceOff), sb.start + int(ref.presenceOff+ref.presence)}
		codesSpan := [2]int{sb.start + int(ref.off+ref.presence), sb.start + int(ref.off+ref.length)}
		if ref.flags&flagSharedPresence != 0 {
			codesSpan = [2]int{sb.start + int(ref.off), sb.start + int(ref.off+ref.length)}
		}
		for _, off := range sampleOffsets(presSpan) {
			bad := slices.Clone(sp.data)
			bad[off] ^= 0x40
			_, bb, bref := openBlockCol(t, bad, 0, "did", vec.KindString)
			var col vec.Column
			if _, err := bb.DecodeLengths(bref, &col); err != ErrCorrupt {
				t.Fatalf("shared presence flip at %d: DecodeLengths=%v, want ErrCorrupt", off, err)
			}
		}
		for _, off := range sampleOffsets(codesSpan) {
			bad := slices.Clone(sp.data)
			bad[off] ^= 0x40
			_, bb, bref := openBlockCol(t, bad, 0, "did", vec.KindString)
			var col vec.Column
			if ok, err := bb.DecodeLengths(bref, &col); err != nil || !ok {
				t.Fatalf("shared codes flip at %d: DecodeLengths=(%v, %v), want (true, nil)", off, ok, err)
			}
			if err := bb.Decode(bref, &col); err != ErrCorrupt {
				t.Fatalf("shared codes flip at %d: Decode=%v, want ErrCorrupt", off, err)
			}
		}
	})

	// Recheck invalidates cached front/codes checksums.
	t.Run("recheck", func(t *testing.T) {
		buf := slices.Clone(p.data)
		rp, rb, rref := openBlockCol(t, buf, 0, "dict16_paged", vec.KindString)
		var col vec.Column
		if ok, err := rb.DecodeLengths(rref, &col); err != nil || !ok {
			t.Fatalf("initial DecodeLengths=(%v, %v)", ok, err)
		}
		buf[rb.start+int(rref.off)] ^= 0x01
		rp.Recheck()
		if _, err := rb.DecodeLengths(rref, &col); err != ErrCorrupt {
			t.Fatalf("after Recheck and front flip: DecodeLengths=%v, want ErrCorrupt", err)
		}
	})
}
