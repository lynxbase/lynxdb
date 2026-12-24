package exec

import (
	"bytes"
	"fmt"
	"math"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeFlatStrCol(vals []string, valid []bool) *vec.Column {
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Flat,
		Rows:    len(vals),
		Offsets: make([]uint32, len(vals)+1),
	}
	var bm vec.Bitmap
	hasNull := false
	for i, s := range vals {
		c.Offsets[i] = uint32(len(c.Data))
		if valid != nil && !valid[i] {
			hasNull = true

			continue
		}
		c.Data = append(c.Data, s...)
	}
	c.Offsets[len(vals)] = uint32(len(c.Data))
	if hasNull {
		bm = make(vec.Bitmap, vec.BitmapWords(len(vals)))
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			}
		}
		c.Valid = bm
	}

	return c
}

func makeDict8Col(dict []string, codes []uint8, valid []bool) *vec.Column {
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    len(codes),
		Offsets: make([]uint32, len(dict)+1),
		Codes8:  append([]uint8(nil), codes...),
	}
	for i, s := range dict {
		c.Offsets[i] = uint32(len(c.Data))
		c.Data = append(c.Data, s...)
	}
	c.Offsets[len(dict)] = uint32(len(c.Data))
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(len(codes)))
		hasNull := false
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				hasNull = true
				c.Codes8[i] = 0
			}
		}
		if hasNull {
			c.Valid = bm
		}
	}

	return c
}

func makeDict16Col(dict []string, codes []uint16, valid []bool) *vec.Column {
	c := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    len(codes),
		Offsets: make([]uint32, len(dict)+1),
		Codes16: append([]uint16(nil), codes...),
	}
	for i, s := range dict {
		c.Offsets[i] = uint32(len(c.Data))
		c.Data = append(c.Data, s...)
	}
	c.Offsets[len(dict)] = uint32(len(c.Data))
	if valid != nil {
		bm := make(vec.Bitmap, vec.BitmapWords(len(codes)))
		hasNull := false
		for i, ok := range valid {
			if ok {
				bm.Set(i)
			} else {
				hasNull = true
				c.Codes16[i] = 0
			}
		}
		if hasNull {
			c.Valid = bm
		}
	}

	return c
}

func refLowerInvalidUTF8(b []byte, upper bool) []byte {
	f := unicode.ToLower
	if upper {
		f = unicode.ToUpper
	}
	var out []byte
	for _, r := range string(b) {
		out = utf8.AppendRune(out, f(r))
	}

	return out
}

func TestInvalidUTF8AndDualDictCardRanges(t *testing.T) {
	t.Parallel()

	// 1. Invalid UTF-8 bytes through OpLower, OpUpper, OpSubstr (Dict & Flat).
	badStrings := []string{
		"ASCII_OK_1234567890_LONG_ENOUGH_FOR_SIMD",
		"Bad\x80Byte\xffEnd",
		"Lead\xc3Trunc",
		"İSTANBUL\xfe\x80café",
		"\xed\xa0\x80surrogate",
		"pure_ascii_after_bad_strings_ABCDEFGHIJ",
	}
	const n = 300
	vals := make([]string, n)
	codes := make([]uint8, n)
	valid := make([]bool, n)
	for i := 0; i < n; i++ {
		vals[i] = badStrings[i%len(badStrings)]
		codes[i] = uint8(i % len(badStrings))
		valid[i] = i%7 != 0
	}

	for _, layoutName := range []string{"flat", "flat_null", "dict8", "dict8_null"} {
		t.Run("invalid_utf8/"+layoutName, func(t *testing.T) {
			w := makeTestWorker(8)
			defer w.release()
			var col *vec.Column
			switch layoutName {
			case "flat":
				col = makeFlatStrCol(vals, nil)
			case "flat_null":
				col = makeFlatStrCol(vals, valid)
			case "dict8":
				col = makeDict8Col(badStrings, codes, nil)
			case "dict8_null":
				col = makeDict8Col(badStrings, codes, valid)
			}
			for _, upper := range []bool{false, true} {
				s := &w.outs[0]
				var out operand
				var err error
				if col.Layout == vec.Dict {
					out, err = w.evalCaseDict(s, col, true, true, upper, n, nil)
				} else {
					out, err = w.evalCaseFlatContiguous(s, col, true, true, upper, n)
				}
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < n; i++ {
					got := out.at(i)
					if col.Valid != nil && !col.Valid.Get(i) {
						if !got.IsNull() {
							t.Fatalf("row %d: got %q, want null", i, got.Bytes)
						}

						continue
					}
					want := refLowerInvalidUTF8([]byte(vals[i]), upper)
					if got.Kind != vec.KindString || !bytes.Equal(got.Bytes, want) {
						t.Fatalf("row %d upper=%v: got %x, want %x", i, upper, got.Bytes, want)
					}
				}
			}

			// Substr slicing over invalid UTF-8 bytes must replace invalid bytes with U+FFFD.
			s := &w.outs[1]
			var subOut operand
			var err error
			if col.Layout == vec.Dict {
				subOut, err = w.evalSubstrDict(s, col, true, 2, true, 8, n, nil)
			} else {
				subOut, err = w.evalSubstrStringRows(s, col, true, 2, true, 8, n, nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < n; i++ {
				got := subOut.at(i)
				if col.Valid != nil && !col.Valid.Get(i) {
					if !got.IsNull() {
						t.Fatalf("substr row %d: got %q, want null", i, got.Bytes)
					}

					continue
				}
				wantVal, _ := evalSubstrValue([]Value{
					{Kind: vec.KindString, Bytes: []byte(vals[i])},
					{Kind: vec.KindInt, Int: 2},
					{Kind: vec.KindInt, Int: 8},
				}, nil)
				if got.Kind != wantVal.Kind || !bytes.Equal(got.Bytes, wantVal.Bytes) {
					t.Fatalf("substr row %d: got %x, want %x", i, got.Bytes, wantVal.Bytes)
				}
			}
		})
	}

	// 2. Dual-dict cardinality boundaries: D0*D1 <= 16, <= 64, <= 256, > 256, plus nullable.
	dualCases := []struct {
		d0, d1   int
		wantDict bool
	}{
		{3, 4, true},    // 12 <= 16
		{8, 8, true},    // 64 <= 64
		{16, 16, true},  // 256 <= 256
		{17, 16, false}, // 272 > 256 -> flat
	}
	const rows = 512
	for _, tc := range dualCases {
		for _, nullable := range []bool{false, true} {
			name := fmt.Sprintf("dual_%dx%d_null=%v", tc.d0, tc.d1, nullable)
			t.Run(name, func(t *testing.T) {
				w := makeTestWorker(4)
				defer w.release()
				dict0 := make([]string, tc.d0)
				for i := range dict0 {
					dict0[i] = fmt.Sprintf("a%d", i)
				}
				dict1 := make([]string, tc.d1)
				for i := range dict1 {
					dict1[i] = fmt.Sprintf("b%d", i)
				}
				c0 := make([]uint8, rows)
				c1 := make([]uint8, rows)
				var v0, v1 []bool
				if nullable {
					v0 = make([]bool, rows)
					v1 = make([]bool, rows)
				}
				for i := 0; i < rows; i++ {
					c0[i] = uint8(i % tc.d0)
					c1[i] = uint8((i / 3) % tc.d1)
					if nullable {
						v0[i] = i%5 != 0
						v1[i] = i%7 != 0
					}
				}
				col0 := makeDict8Col(dict0, c0, v0)
				col1 := makeDict8Col(dict1, c1, v1)
				s := &w.outs[0]
				constBuf := []byte(":")
				specs := []concatArg{
					{kind: concatDict, col: col0, dense: true},
					{kind: concatConst, dense: true, constStart: 0, constEnd: 1},
					{kind: concatDict, col: col1, dense: true},
				}
				var out operand
				var err error
				if tc.wantDict {
					out, err = w.evalConcatDualDict(s, specs, constBuf, 0, 2, false, rows, nil)
				} else {
					out, err = w.evalConcatFlat(s, specs, constBuf, rows, nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				sc := out.cols[vec.KindString]
				if sc == nil {
					t.Fatalf("expected non-nil string column")
				}
				if tc.wantDict && sc.Layout != vec.Dict {
					t.Fatalf("got layout %v, want vec.Dict", sc.Layout)
				}
				if tc.wantDict && sc.Valid != nil {
					// Verify agg.go invariant: invalid rows MUST have code 0.
					for i := 0; i < rows; i++ {
						if !sc.Valid.Get(i) && sc.Codes8[i] != 0 {
							t.Fatalf("invalid row %d has code %d, want 0", i, sc.Codes8[i])
						}
					}
				}
				for i := 0; i < rows; i++ {
					got := out.at(i)
					if nullable && (!v0[i] || !v1[i]) {
						if !got.IsNull() {
							t.Fatalf("row %d: got %q, want null", i, got.Bytes)
						}

						continue
					}
					want := dict0[c0[i]] + ":" + dict1[c1[i]]
					if got.Kind != vec.KindString || string(got.Bytes) != want {
						t.Fatalf("row %d: got %q, want %q", i, got.Bytes, want)
					}
				}
			})
		}
	}

	// 3. Codes16 dictionary (> 256 entries) through single-dict concat and case.
	t.Run("codes16_dict", func(t *testing.T) {
		const dLen = 300
		const rLen = 600
		dict := make([]string, dLen)
		for i := range dict {
			dict[i] = fmt.Sprintf("Item_%03d_XYZ", i)
		}
		codes16 := make([]uint16, rLen)
		for i := range codes16 {
			codes16[i] = uint16(i % dLen)
		}
		col := makeDict16Col(dict, codes16, nil)
		w := makeTestWorker(4)
		defer w.release()

		outLow, err := w.evalCaseDict(&w.outs[0], col, true, true, false, rLen, nil)
		if err != nil {
			t.Fatal(err)
		}
		if outLow.cols[vec.KindString].Layout != vec.Dict {
			t.Fatalf("expected Dict layout for Codes16 lower")
		}
		for i := 0; i < rLen; i++ {
			want := fmt.Sprintf("item_%03d_xyz", i%dLen)
			if got := string(outLow.at(i).Bytes); got != want {
				t.Fatalf("row %d: got %q, want %q", i, got, want)
			}
		}

		specs := []concatArg{
			{kind: concatConst, dense: true, constStart: 0, constEnd: 4},
			{kind: concatDict, col: col, dense: true},
		}
		outCat, err := w.evalConcatSingleDict(&w.outs[1], specs, []byte("pre-"), 1, false, rLen, nil)
		if err != nil {
			t.Fatal(err)
		}
		if outCat.cols[vec.KindString].Layout != vec.Dict {
			t.Fatalf("expected Dict layout for Codes16 concat")
		}
		for i := 0; i < rLen; i++ {
			want := "pre-" + dict[i%dLen]
			if got := string(outCat.at(i).Bytes); got != want {
				t.Fatalf("row %d: got %q, want %q", i, got, want)
			}
		}
	})

	// 4. Substr int64 overflow boundary with both short and long strings in same dict.
	t.Run("substr_overflow_mixed_lengths", func(t *testing.T) {
		dict := []string{"a", "abcdef"}
		codes := []uint8{0, 1, 0, 1, 0, 1, 0, 1}
		col := makeDict8Col(dict, codes, nil)
		w := makeTestWorker(4)
		defer w.release()
		out, err := w.evalSubstrDict(&w.outs[0], col, true, 2, true, math.MaxInt64, len(codes), nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := range codes {
			got := out.at(i)
			if i%2 == 0 {
				// "a" has length 1 < start=2 -> "" before overflow check.
				if got.Kind != vec.KindString || len(got.Bytes) != 0 {
					t.Fatalf("row %d: got %+v, want empty string", i, got)
				}
			} else {
				// "abcdef" has length 6 >= start=2 -> from+MaxInt64 overflows -> NULL.
				if !got.IsNull() {
					t.Fatalf("row %d: got %+v, want null", i, got)
				}
			}
		}
	})
}

func FuzzNativeStringOps(f *testing.F) {
	f.Add([]byte("Hello World 1234567890 ABCDEF"), []byte("Sep:"), int64(2), int64(5))
	f.Add([]byte("İSTANBUL café 🚀 \x80\xff"), []byte("|"), int64(-4), int64(3))
	f.Add([]byte(""), []byte(""), int64(0), int64(-1))
	f.Add([]byte("abcdef"), []byte("-"), int64(2), int64(math.MaxInt64))

	f.Fuzz(func(t *testing.T, a, b []byte, start, length int64) {
		va := Value{Kind: vec.KindString, Bytes: a}
		vb := Value{Kind: vec.KindString, Bytes: b}
		// Lower / Upper parity against rune-by-rune reference.
		for _, upper := range []bool{false, true} {
			got, _ := evalCaseValue(va, nil, upper)
			want := refLowerInvalidUTF8(a, upper)
			if got.Kind != vec.KindString || !bytes.Equal(got.Bytes, want) {
				t.Fatalf("case(upper=%v) mismatch for %x: got %x want %x", upper, a, got.Bytes, want)
			}
		}
		// Concat parity.
		gotCat, _ := evalConcatValue([]Value{va, vb}, nil)
		wantCat := append(append([]byte(nil), a...), b...)
		if gotCat.Kind != vec.KindString || !bytes.Equal(gotCat.Bytes, wantCat) {
			t.Fatalf("concat mismatch: got %x want %x", gotCat.Bytes, wantCat)
		}
		// Substr parity: ASCII fast path vs rune path.
		gotSub, _ := evalSubstrValue([]Value{va, {Kind: vec.KindInt, Int: start}, {Kind: vec.KindInt, Int: length}}, nil)
		runes := []rune(string(a))
		count := int64(len(runes))
		var from int64
		switch {
		case start > 0:
			from = start - 1
		case start < 0:
			from = count + start
		default:
			if gotSub.Kind != vec.KindString || len(gotSub.Bytes) != 0 {
				t.Fatalf("substr start=0 got %+v", gotSub)
			}

			return
		}
		if from < 0 || from >= count || length < 0 {
			if gotSub.Kind != vec.KindString || len(gotSub.Bytes) != 0 {
				t.Fatalf("substr oob/neg got %+v", gotSub)
			}

			return
		}
		to := count
		if from+length < to {
			to = from + length
		}
		if to < from {
			if !gotSub.IsNull() {
				t.Fatalf("substr overflow got %+v, want null", gotSub)
			}

			return
		}
		wantSub := []byte(string(runes[from:to]))
		if gotSub.Kind != vec.KindString || !bytes.Equal(gotSub.Bytes, wantSub) {
			t.Fatalf("substr(%x, %d, %d): got %x want %x", a, start, length, gotSub.Bytes, wantSub)
		}
	})
}

func BenchmarkKernelFlatLower(b *testing.B) {
	const n = 16384
	vals := make([]string, n)
	for i := range vals {
		vals[i] = fmt.Sprintf("Request Handled For User_%06d On Endpoint /API/V1/Orders/%05d Status=200 OK", i, i%100000)
	}
	col := makeFlatStrCol(vals, nil)
	w := makeTestWorker(4)
	defer w.release()
	s := &w.outs[0]
	// Warm worker buffers so steady-state allocations are measured.
	if _, err := w.evalCaseFlatContiguous(s, col, true, true, false, n); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(col.Data)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := w.evalCaseFlatContiguous(s, col, true, true, false, n); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKernelFlatSubstr(b *testing.B) {
	const n = 16384
	vals := make([]string, n)
	for i := range vals {
		vals[i] = fmt.Sprintf("%016x%016x", uint64(i)*0x9e3779b97f4a7c15, uint64(i)^0xbf58476d1ce4e5b9)
	}
	col := makeFlatStrCol(vals, nil)
	w := makeTestWorker(4)
	defer w.release()
	s := &w.outs[0]
	if _, err := w.evalSubstrStringRows(s, col, true, 1, true, 8, n, nil); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(col.Data)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := w.evalSubstrStringRows(s, col, true, 1, true, 8, n, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKernelFlatConcat(b *testing.B) {
	const n = 16384
	v0 := make([]string, n)
	v1 := make([]string, n)
	for i := range v0 {
		v0[i] = fmt.Sprintf("%016x%016x", uint64(i)*0x9e3779b97f4a7c15, uint64(i)^0xbf58476d1ce4e5b9)
		v1[i] = fmt.Sprintf("Request handled for user_%06d status=200 OK", i)
	}
	c0 := makeFlatStrCol(v0, nil)
	c1 := makeFlatStrCol(v1, nil)
	w := makeTestWorker(4)
	defer w.release()
	s := &w.outs[0]
	constBuf := []byte(":")
	specs := []concatArg{
		{kind: concatFlat, col: c0, dense: true},
		{kind: concatConst, dense: true, constStart: 0, constEnd: 1},
		{kind: concatFlat, col: c1, dense: true},
	}
	if _, err := w.evalConcatFlat(s, specs, constBuf, n, nil); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(c0.Data) + len(c1.Data) + n))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := w.evalConcatFlat(s, specs, constBuf, n, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKernelDualDictConcat(b *testing.B) {
	const n = 16384
	d0 := []string{"frontend", "checkout", "payment", "cart", "shipping", "currency", "product", "ad", "email", "auth"}
	d1 := []string{"info", "warn", "error", "debug", "trace"}
	c0 := make([]uint8, n)
	c1 := make([]uint8, n)
	for i := 0; i < n; i++ {
		c0[i] = uint8(i % len(d0))
		c1[i] = uint8((i / 7) % len(d1))
	}
	col0 := makeDict8Col(d0, c0, nil)
	col1 := makeDict8Col(d1, c1, nil)
	w := makeTestWorker(4)
	defer w.release()
	s := &w.outs[0]
	constBuf := []byte(":")
	specs := []concatArg{
		{kind: concatDict, col: col0, dense: true},
		{kind: concatConst, dense: true, constStart: 0, constEnd: 1},
		{kind: concatDict, col: col1, dense: true},
	}
	if _, err := w.evalConcatDualDict(s, specs, constBuf, 0, 2, false, n, nil); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(n)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := w.evalConcatDualDict(s, specs, constBuf, 0, 2, false, n, nil); err != nil {
			b.Fatal(err)
		}
	}
}
