package exec

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestHasHighBit(t *testing.T) {
	t.Parallel()
	if hasHighBit(nil) || hasHighBit([]byte("")) {
		t.Fatal("empty slice must not have high bit")
	}
	for n := 1; n <= 72; n++ {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte('a' + (i % 26))
		}
		if hasHighBit(buf) {
			t.Fatalf("n=%d pure ASCII reported high bit", n)
		}
		for pos := 0; pos < n; pos++ {
			buf[pos] = 0x80
			if !hasHighBit(buf) {
				t.Fatalf("n=%d pos=%d 0x80 missed", n, pos)
			}
			buf[pos] = 0xFF
			if !hasHighBit(buf) {
				t.Fatalf("n=%d pos=%d 0xFF missed", n, pos)
			}
			buf[pos] = 'a'
		}
	}
}

func TestCountRunesExact(t *testing.T) {
	t.Parallel()
	check := func(label string, b []byte) {
		t.Helper()
		got := countRunes(b)
		want := int64(utf8.RuneCount(b))
		if got != want {
			t.Fatalf("%s (len=%d, bytes=%x): countRunes=%d, want %d", label, len(b), b, got, want)
		}
	}

	// Pure ASCII lengths covering 0..96.
	for n := 0; n <= 96; n++ {
		check(fmt.Sprintf("ascii_%d", n), []byte(strings.Repeat("x", n)))
	}

	// Valid multi-byte runes across all lengths and boundary values, placed at
	// every alignment offset 0..15 and surrounded by ASCII padding.
	validSeqs := [][]byte{
		[]byte("\u0080"),       // min 2-byte (C2 80)
		[]byte("\u07ff"),       // max 2-byte (DF BF)
		[]byte("\u0800"),       // min 3-byte (E0 A0 80)
		[]byte("\u0fff"),       // max E0 3-byte (E0 BF BF)
		[]byte("\u1000"),       // E1 80 80
		[]byte("\ud7ff"),       // max pre-surrogate (ED 9F BF)
		[]byte("\ue000"),       // min post-surrogate (EE 80 80)
		[]byte("\uffff"),       // max 3-byte (EF BF BF)
		[]byte("\U00010000"),   // min 4-byte (F0 90 80 80)
		[]byte("\U0001f680"),   // emoji rocket (F0 9F 9A 80)
		[]byte("\U0003ffff"),   // max F0 4-byte (F0 BF BF BF)
		[]byte("\U00040000"),   // F1 80 80 80
		[]byte("\U000fffff"),   // F3 BF BF BF
		[]byte("\U00100000"),   // min F4 4-byte (F4 80 80 80)
		[]byte("\U0010ffff"),   // max Unicode (F4 8F BF BF)
		[]byte("日本語テスト"),       // consecutive 3-byte CJK
		[]byte("Привет мир!"),  // consecutive 2-byte Cyrillic
		[]byte("🔥🚀🎉✨🌍"),        // consecutive 4-byte emojis
		[]byte("हिन्दी বাংলা"), // E0-heavy Devanagari & Bengali
		[]byte("한글 테스트"),       // ED-adjacent Hangul
	}

	// Invalid UTF-8 sequences covering every RFC 3629 failure class.
	invalidSeqs := [][]byte{
		{0x80},
		{0xBF},
		{0x80, 0x80},
		{0xC0, 0x80},             // overlong 2-byte
		{0xC0, 0xAF},             // overlong '/'
		{0xC1, 0xBF},             // overlong 2-byte
		{0xC2},                   // truncated 2-byte
		{0xC2, 'a'},              // 2-byte lead + ASCII
		{0xC2, 0xC2, 0x80},       // overlapping leads
		{0xC2, 0x80, 0x80},       // valid 2-byte + stray continuation
		{0xE0, 0x80, 0x80},       // overlong 3-byte (E0 + 80..9F)
		{0xE0, 0x9F, 0xBF},       // overlong 3-byte boundary
		{0xE0, 0xA0},             // truncated 3-byte
		{0xE1, 0x80},             // truncated 3-byte
		{0xE1, 0x80, 'a'},        // truncated 3-byte before ASCII
		{0xED, 0xA0, 0x80},       // surrogate U+D800 (ED + A0..BF)
		{0xED, 0xBF, 0xBF},       // surrogate U+DFFF
		{0xF0, 0x80, 0x80, 0x80}, // overlong 4-byte (F0 + 80..8F)
		{0xF0, 0x8F, 0xBF, 0xBF}, // overlong 4-byte boundary
		{0xF0, 0x90, 0x80},       // truncated 4-byte (3 bytes)
		{0xF0, 0x90},             // truncated 4-byte (2 bytes)
		{0xF0},                   // truncated 4-byte (1 byte)
		{0xF4, 0x90, 0x80, 0x80}, // > U+10FFFF (F4 + 90..BF)
		{0xF4, 0xBF, 0xBF, 0xBF}, // > U+10FFFF upper
		{0xF5, 0x80, 0x80, 0x80}, // invalid lead F5
		{0xF6, 0x80, 0x80, 0x80}, // invalid lead F6
		{0xF7, 0x80, 0x80, 0x80}, // invalid lead F7
		{0xF8, 0x80, 0x80, 0x80}, // invalid lead F8
		{0xFE},                   // invalid lead FE
		{0xFF},                   // invalid lead FF
		{0xFF, 0x80},             // invalid lead FF + cont
		{0xE0, 0xE1, 0x80, 0x80}, // adjacent E0 and E1 (tests borrow-free eqE0)
	}

	allSeqs := append(validSeqs, invalidSeqs...)
	for si, seq := range allSeqs {
		for pre := 0; pre <= 39; pre++ {
			for _, post := range []int{0, 1, 2, 3, 7, 8, 16, 33} {
				buf := make([]byte, 0, pre+len(seq)+post)
				buf = append(buf, bytesRepeat('a', pre)...)
				buf = append(buf, seq...)
				buf = append(buf, bytesRepeat('z', post)...)
				check(fmt.Sprintf("seq%d_pre%d_post%d", si, pre, post), buf)
			}
		}
	}

	// Randomized valid UTF-8, mixed ASCII+UTF-8, and arbitrary raw bytes.
	rng := rand.New(rand.NewPCG(101, 202))
	pool := []string{"a", "hello ", "é", "Ж", "漢", "🚀", "\u0800", "\ud7ff", "\U0010ffff"}
	for iter := 0; iter < 5000; iter++ {
		var buf []byte
		switch iter % 3 {
		case 0:
			// Valid UTF-8 mixture.
			parts := rng.IntN(40)
			for p := 0; p < parts; p++ {
				buf = append(buf, pool[rng.IntN(len(pool))]...)
			}
		case 1:
			// Valid UTF-8 with 1-3 mutated bytes.
			parts := 1 + rng.IntN(30)
			for p := 0; p < parts; p++ {
				buf = append(buf, pool[rng.IntN(len(pool))]...)
			}
			for m := 0; m < 1+rng.IntN(3); m++ {
				buf[rng.IntN(len(buf))] = byte(rng.IntN(256))
			}
		case 2:
			// Arbitrary raw bytes biased toward UTF-8 boundary bytes.
			n := rng.IntN(80)
			buf = make([]byte, n)
			boundary := []byte{0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xc1, 0xc2, 0xdf, 0xe0, 0xe1, 0xed, 0xee, 0xef, 0xf0, 0xf1, 0xf4, 0xf5, 0xf7, 0xf8, 0xff}
			for i := range buf {
				if rng.IntN(2) == 0 {
					buf[i] = boundary[rng.IntN(len(boundary))]
				} else {
					buf[i] = byte(rng.IntN(256))
				}
			}
		}
		check(fmt.Sprintf("rand_%d", iter), buf)
	}
}

func bytesRepeat(b byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}

	return out
}

func TestLengthValueEdgeCases(t *testing.T) {
	t.Parallel()
	var arr, obj, vnull, vstr, vint, vflt []byte
	arr, mark := variant.BeginArray(arr)
	arr = variant.AppendInt(arr, 1)
	arr = variant.AppendString(arr, []byte("é"))
	arr = variant.End(arr, mark)

	obj, mark = variant.BeginObject(obj)
	obj = variant.AppendKey(obj, []byte("a"))
	obj = variant.AppendString(obj, []byte("<x>"))
	obj = variant.End(obj, mark)

	vnull = variant.AppendNull(vnull)
	vstr = variant.AppendString(vstr, []byte("hello🚀"))
	vint = variant.AppendInt(vint, -42)
	vflt = variant.AppendFloat(vflt, 2.5)

	cases := []struct {
		name string
		v    Value
		want int64
		ok   bool
	}{
		{"missing", Value{}, 0, false},
		{"null", Value{Kind: vec.KindNull}, 0, false},
		{"empty_str", Value{Kind: vec.KindString}, 0, true},
		{"utf8_str", Value{Kind: vec.KindString, Bytes: []byte("héllo🚀")}, 6, true},
		{"int_zero", Value{Kind: vec.KindInt, Int: 0}, 1, true},
		{"int_neg", Value{Kind: vec.KindInt, Int: -12345}, 6, true},
		{"int_max", Value{Kind: vec.KindInt, Int: math.MaxInt64}, 19, true},
		{"int_min", Value{Kind: vec.KindInt, Int: math.MinInt64}, 20, true},
		{"float_whole", Value{Kind: vec.KindFloat, Float: 2.0}, 3, true},
		{"float_frac", Value{Kind: vec.KindFloat, Float: 2.5}, 3, true},
		{"float_nan", Value{Kind: vec.KindFloat, Float: math.NaN()}, 3, true},
		{"float_pos_inf", Value{Kind: vec.KindFloat, Float: math.Inf(1)}, 4, true},
		{"float_neg_inf", Value{Kind: vec.KindFloat, Float: math.Inf(-1)}, 4, true},
		{"bool_true", Value{Kind: vec.KindBool, Bool: true}, 4, true},
		{"bool_false", Value{Kind: vec.KindBool, Bool: false}, 5, true},
		{"variant_null", Value{Kind: vec.KindVariant, Bytes: vnull}, 0, false},
		{"variant_str", Value{Kind: vec.KindVariant, Bytes: vstr}, 6, true},
		{"variant_int", Value{Kind: vec.KindVariant, Bytes: vint}, 3, true},
		{"variant_float", Value{Kind: vec.KindVariant, Bytes: vflt}, 3, true},
		{"variant_arr", Value{Kind: vec.KindVariant, Bytes: arr}, int64(utf8.RuneCountInString(`[1,"é"]`)), true},
		// json.Marshal escapes '<' and '>' as \u003c / \u003e, matching irfunc.
		{"variant_obj", Value{Kind: vec.KindVariant, Bytes: obj}, int64(utf8.RuneCountInString(`{"a":"\u003cx\u003e"}`)), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := lengthValue(tc.v)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("lengthValue(%+v) = (%d, %v), want (%d, %v)", tc.v, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestByteLengthValueEdgeCases(t *testing.T) {
	t.Parallel()
	var arr, obj, objUTF8, vnull, vstr, vint, vflt []byte
	arr, mark := variant.BeginArray(arr)
	arr = variant.AppendInt(arr, 1)
	arr = variant.AppendString(arr, []byte("é"))
	arr = variant.End(arr, mark)

	obj, mark = variant.BeginObject(obj)
	obj = variant.AppendKey(obj, []byte("a"))
	obj = variant.AppendString(obj, []byte("<x>"))
	obj = variant.End(obj, mark)

	objUTF8, mark = variant.BeginObject(objUTF8)
	objUTF8 = variant.AppendKey(objUTF8, []byte("k"))
	objUTF8 = variant.AppendString(objUTF8, []byte("日本語🚀"))
	objUTF8 = variant.End(objUTF8, mark)

	vnull = variant.AppendNull(vnull)
	vstr = variant.AppendString(vstr, []byte("hello🚀"))
	vint = variant.AppendInt(vint, -42)
	vflt = variant.AppendFloat(vflt, 2.5)

	cases := []struct {
		name string
		v    Value
		want int64
		ok   bool
	}{
		{"missing", Value{}, 0, false},
		{"null", Value{Kind: vec.KindNull}, 0, false},
		{"empty_str", Value{Kind: vec.KindString}, 0, true},
		{"utf8_str", Value{Kind: vec.KindString, Bytes: []byte("héllo🚀")}, 10, true},
		{"invalid_utf8", Value{Kind: vec.KindString, Bytes: []byte{0xff, 0xfe, 0xe0, 0xa0, 'x'}}, 5, true},
		{"int_zero", Value{Kind: vec.KindInt, Int: 0}, 1, true},
		{"int_neg", Value{Kind: vec.KindInt, Int: -12345}, 6, true},
		{"int_max", Value{Kind: vec.KindInt, Int: math.MaxInt64}, 19, true},
		{"int_min", Value{Kind: vec.KindInt, Int: math.MinInt64}, 20, true},
		{"float_whole", Value{Kind: vec.KindFloat, Float: 2.0}, 3, true},
		{"float_frac", Value{Kind: vec.KindFloat, Float: 2.5}, 3, true},
		{"float_nan", Value{Kind: vec.KindFloat, Float: math.NaN()}, 3, true},
		{"float_pos_inf", Value{Kind: vec.KindFloat, Float: math.Inf(1)}, 4, true},
		{"float_neg_inf", Value{Kind: vec.KindFloat, Float: math.Inf(-1)}, 4, true},
		{"bool_true", Value{Kind: vec.KindBool, Bool: true}, 4, true},
		{"bool_false", Value{Kind: vec.KindBool, Bool: false}, 5, true},
		{"variant_null", Value{Kind: vec.KindVariant, Bytes: vnull}, 0, false},
		{"variant_str", Value{Kind: vec.KindVariant, Bytes: vstr}, 9, true},
		{"variant_int", Value{Kind: vec.KindVariant, Bytes: vint}, 3, true},
		{"variant_float", Value{Kind: vec.KindVariant, Bytes: vflt}, 3, true},
		{"variant_arr", Value{Kind: vec.KindVariant, Bytes: arr}, int64(len(`[1,"é"]`)), true},
		// json.Marshal escapes '<' and '>' as \u003c / \u003e, matching irfunc.
		{"variant_obj", Value{Kind: vec.KindVariant, Bytes: obj}, int64(len(`{"a":"\u003cx\u003e"}`)), true},
		{"variant_obj_utf8", Value{Kind: vec.KindVariant, Bytes: objUTF8}, int64(len(`{"k":"日本語🚀"}`)), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := byteLengthValue(tc.v)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("byteLengthValue(%+v) = (%d, %v), want (%d, %v)", tc.v, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestEvalLengthAndEvalLengthIntLayouts(t *testing.T) {
	t.Parallel()
	makeFlat := func(vals []string, valid []bool) vec.Column {
		var data []byte
		offs := make([]uint32, len(vals)+1)
		for i, s := range vals {
			if valid == nil || valid[i] {
				data = append(data, s...)
			}
			offs[i+1] = uint32(len(data))
		}
		c := vec.Column{Kind: vec.KindString, Layout: vec.Flat, Rows: len(vals), Offsets: offs, Data: data}
		if valid != nil {
			c.UseValid(len(vals))
			for i, ok := range valid {
				if ok {
					c.Valid.Set(i)
				}
			}
		}

		return c
	}

	makeConst := func(rows int, val string, valid []bool) vec.Column {
		c := vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Const,
			Rows:    rows,
			Offsets: []uint32{0, uint32(len(val))},
			Data:    []byte(val),
		}
		if valid != nil {
			c.UseValid(rows)
			for i, ok := range valid {
				if ok {
					c.Valid.Set(i)
				}
			}
		}

		return c
	}

	makeWorkerForCol := func(col vec.Column, op Op) (*worker, *sexpr) {
		slot := int(vec.KindString - 1)
		w := &worker{
			q:    &query{paths: []string{"s"}, slots: 1, depth: 4},
			rows: col.Rows,
			scratch: &scratch{
				refs:   make([]*part.ColumnRef, kindSlots),
				state:  make([]uint8, kindSlots),
				cols:   make([]vec.Column, kindSlots),
				used:   make([]bool, kindSlots),
				outs:   make([]scalarOut, 1),
				ints:   make([][]int64, 5),
				valids: make([][]uint8, 5),
			},
		}
		w.refs[slot] = &part.ColumnRef{Kind: vec.KindString, Count: col.Rows}
		w.state[slot] = slotDecoded
		w.cols[slot] = col
		arg := &sexpr{op: OpColumn, path: 0, kind: vec.KindString, kinds: kindBit(vec.KindString)}
		e := &sexpr{op: op, slot: 0, strict: true, ints: true, kinds: kindBit(vec.KindInt), args: []*sexpr{arg}}

		return w, e
	}

	const rows = 400
	valid := make([]bool, rows)
	for i := range valid {
		valid[i] = i%4 != 0
	}
	denseSel := make([]uint32, 0, 260)
	for i := 0; i < rows; i++ {
		if i%3 != 0 {
			denseSel = append(denseSel, uint32(i))
		}
	}
	sparseSel := []uint32{1, 4, 7, 12, 19, 100, 399}
	allValidSel := []uint32{1, 2, 3, 5, 6, 7, 9}
	allNullSel := []uint32{0, 4, 8, 12}

	// Dictionary setups: uniform-rune, uniform-byte, ASCII Codes8, UTF-8+invalid Codes8, Codes16.
	uniformRuneDict := []string{"aaaa", "bbbb", "éééé", "日本語!"}
	uniformByteDict := []string{"0123456789", "ééééé", "日本語a", "🚀🔥ab"}
	asciiDict8 := []string{"", "a", "hello", "longer ascii message 1234567890"}
	utf8Dict8 := []string{"", "ascii", "héllo", "🚀🎉✨", string([]byte{0xE0, 0x80, 0x80, 'x'})}
	dict16 := make([]string, 300)
	for i := range dict16 {
		if i%10 == 0 {
			dict16[i] = fmt.Sprintf("🔥%03d日本語", i)
		} else {
			dict16[i] = strings.Repeat("x", i%40)
		}
	}
	codesUniform := make([]int, rows)
	codes8 := make([]int, rows)
	codes16 := make([]int, rows)
	flatASCII := make([]string, rows)
	flatUTF8 := make([]string, rows)
	for i := 0; i < rows; i++ {
		codesUniform[i] = i % len(uniformRuneDict)
		codes8[i] = i % len(asciiDict8)
		codes16[i] = (i * 13) % len(dict16)
		flatASCII[i] = strings.Repeat("a", i%50)
		flatUTF8[i] = utf8Dict8[i%len(utf8Dict8)] + strings.Repeat("z", i%17)
	}

	cols := []struct {
		name          string
		col           vec.Column
		wantConstRune bool
		wantConstByte bool
		values        func(r int) (string, bool)
	}{
		{
			name: "Const/ASCII", col: makeConst(rows, "hello world", nil), wantConstRune: true, wantConstByte: true,
			values: func(int) (string, bool) { return "hello world", true },
		},
		{
			name: "Const/UTF8Nullable", col: makeConst(rows, "🚀日本語", valid), wantConstRune: true, wantConstByte: true,
			values: func(r int) (string, bool) { return "🚀日本語", valid[r] },
		},
		{
			name: "Dict8/UniformRuneConst", col: makeStringDictCol(rows, uniformRuneDict, codesUniform, nil), wantConstRune: true,
			values: func(r int) (string, bool) { return uniformRuneDict[codesUniform[r]], true },
		},
		{
			name: "Dict8/UniformRuneConstNullable", col: makeStringDictCol(rows, uniformRuneDict, codesUniform, valid), wantConstRune: true,
			values: func(r int) (string, bool) { return uniformRuneDict[codesUniform[r]], valid[r] },
		},
		{
			name: "Dict8/UniformByteConst", col: makeStringDictCol(rows, uniformByteDict, codesUniform, nil), wantConstByte: true,
			values: func(r int) (string, bool) { return uniformByteDict[codesUniform[r]], true },
		},
		{
			name: "Dict8/UniformByteConstNullable", col: makeStringDictCol(rows, uniformByteDict, codesUniform, valid), wantConstByte: true,
			values: func(r int) (string, bool) { return uniformByteDict[codesUniform[r]], valid[r] },
		},
		{
			name: "Dict8/ASCII", col: makeStringDictCol(rows, asciiDict8, codes8, nil),
			values: func(r int) (string, bool) { return asciiDict8[codes8[r]], true },
		},
		{
			name: "Dict8/UTF8Nullable", col: makeStringDictCol(rows, utf8Dict8, codes8, valid),
			values: func(r int) (string, bool) { return utf8Dict8[codes8[r]], valid[r] },
		},
		{
			name: "Dict16/Mixed", col: makeStringDictCol(rows, dict16, codes16, nil),
			values: func(r int) (string, bool) { return dict16[codes16[r]], true },
		},
		{
			name: "Dict16/MixedNullable", col: makeStringDictCol(rows, dict16, codes16, valid),
			values: func(r int) (string, bool) { return dict16[codes16[r]], valid[r] },
		},
		{
			name: "Flat/ASCII", col: makeFlat(flatASCII, nil),
			values: func(r int) (string, bool) { return flatASCII[r], true },
		},
		{
			name: "Flat/ASCIINullable", col: makeFlat(flatASCII, valid),
			values: func(r int) (string, bool) { return flatASCII[r], valid[r] },
		},
		{
			name: "Flat/UTF8", col: makeFlat(flatUTF8, nil),
			values: func(r int) (string, bool) { return flatUTF8[r], true },
		},
		{
			name: "Flat/UTF8Nullable", col: makeFlat(flatUTF8, valid),
			values: func(r int) (string, bool) { return flatUTF8[r], valid[r] },
		},
	}

	sels := []struct {
		name string
		idx  []uint32
		n    int
	}{
		{"full", nil, rows},
		{"denseSel", denseSel, len(denseSel)},
		{"sparseSel", sparseSel, len(sparseSel)},
		{"allValidSel", allValidSel, len(allValidSel)},
		{"allNullSel", allNullSel, len(allNullSel)},
	}

	ops := []struct {
		name    string
		op      Op
		byteLen bool
	}{
		{"length", OpLength, false},
		{"byte_length", OpByteLength, true},
	}

	for _, oc := range ops {
		for _, cc := range cols {
			for _, sc := range sels {
				t.Run(oc.name+"/"+cc.name+"/"+sc.name, func(t *testing.T) {
					w, e := makeWorkerForCol(cc.col, oc.op)

					// Check evalLength (operand path).
					o, err := w.evalLength(e, sc.n, sc.idx)
					if err != nil {
						t.Fatalf("evalLength: %v", err)
					}
					wantConst := cc.wantConstRune
					if oc.byteLen {
						wantConst = cc.wantConstByte
					}
					if wantConst && sc.n > cc.col.DictLen() {
						if c := o.cols[vec.KindInt]; c != nil && c.Layout != vec.Const {
							t.Fatalf("expected vec.Const layout, got %v", c.Layout)
						}
					}
					want := make([]Value, sc.n)
					for j := 0; j < sc.n; j++ {
						r := j
						if sc.idx != nil {
							r = int(sc.idx[j])
						}
						if s, ok := cc.values(r); ok {
							n := int64(utf8.RuneCountInString(s))
							if oc.byteLen {
								n = int64(len(s))
							}
							want[j] = Value{Kind: vec.KindInt, Int: n}
						}
					}
					assertOperandMatches(t, o, sc.n, sc.idx, want)

					// Check evalLengthInt (evalInt path).
					vals, vmask, err := w.evalInt(e, sc.n, sc.idx, 0)
					if err != nil {
						t.Fatalf("evalInt: %v", err)
					}
					for j := 0; j < sc.n; j++ {
						gotValid := vmask == nil || vmask[j] != 0
						if want[j].IsNull() {
							if gotValid {
								t.Fatalf("evalInt row %d: got valid (%d), want null", j, vals[j])
							}

							continue
						}
						if !gotValid || vals[j] != want[j].Int {
							t.Fatalf("evalInt row %d: got (%d, valid=%v), want %d", j, vals[j], gotValid, want[j].Int)
						}
					}
				})
			}
		}
	}
}

var benchCountRunesSink int64

func BenchmarkCountRunes(b *testing.B) {
	inputs := []struct {
		name string
		data []byte
	}{
		{"ASCII_64B", []byte(strings.Repeat("a", 64))},
		{"ASCII_256B", []byte(strings.Repeat("GET /api/v1/users/12345 HTTP/1.1 200 OK ", 6) + "1234567890123456")},
		{"MixedEmoji_128B", []byte("Hello Bluesky! Here is a post about databases 🚀🔥 and columnar storage engines ✨🌍 with some more English text to reach 128 bytes!")},
		{"Japanese_128B", []byte(strings.Repeat("日本語のテキスト長さ計測", 4))},
		{"Cyrillic_128B", []byte(strings.Repeat("Привет мир! Тест ", 4))},
	}
	for _, in := range inputs {
		b.Run("SWAR/"+in.name, func(b *testing.B) {
			b.SetBytes(int64(len(in.data)))
			for i := 0; i < b.N; i++ {
				benchCountRunesSink = countRunes(in.data)
			}
		})
		b.Run("Stdlib/"+in.name, func(b *testing.B) {
			b.SetBytes(int64(len(in.data)))
			for i := 0; i < b.N; i++ {
				benchCountRunesSink = int64(utf8.RuneCount(in.data))
			}
		})
	}
}
