package exec

import (
	"fmt"
	"math/bits"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeStringDictCol(rows int, dict []string, codes []int, valid []bool) vec.Column {
	var data []byte
	offs := make([]uint32, len(dict)+1)
	for i, s := range dict {
		data = append(data, s...)
		offs[i+1] = uint32(len(data))
	}
	c := vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    rows,
		Offsets: offs,
		Data:    data,
	}
	if len(dict) <= 256 {
		c.Codes8 = make([]uint8, rows)
		for r := 0; r < rows; r++ {
			if valid == nil || valid[r] {
				c.Codes8[r] = uint8(codes[r])
			}
		}
	} else {
		c.Codes16 = make([]uint16, rows)
		for r := 0; r < rows; r++ {
			if valid == nil || valid[r] {
				c.Codes16[r] = uint16(codes[r])
			}
		}
	}
	if valid != nil {
		c.UseValid(rows)
		for r, ok := range valid {
			if ok {
				c.Valid.Set(r)
			}
		}
	}

	return c
}

func assertDictInvariants(t *testing.T, c *vec.Column, wantRows int) {
	t.Helper()
	if c.Rows != wantRows {
		t.Fatalf("c.Rows = %d, want %d", c.Rows, wantRows)
	}
	if c.Valid != nil {
		wantWords := vec.BitmapWords(wantRows)
		if len(c.Valid) != wantWords {
			t.Fatalf("len(c.Valid) = %d, want %d", len(c.Valid), wantWords)
		}
		if rem := uint(wantRows) & 63; rem != 0 {
			if extra := c.Valid[wantWords-1] >> rem; extra != 0 {
				t.Fatalf("c.Valid has non-zero trailing bits %#x past row %d", extra, wantRows)
			}
		}
	}
	if c.Layout == vec.Dict {
		u := c.DictLen()
		if u <= 256 {
			if len(c.Codes8) != wantRows || len(c.Codes16) != 0 {
				t.Fatalf("u=%d: len(Codes8)=%d len(Codes16)=%d, want %d/0", u, len(c.Codes8), len(c.Codes16), wantRows)
			}
			for r := 0; r < wantRows; r++ {
				if c.Valid != nil && !c.Valid.Get(r) {
					if c.Codes8[r] != 0 {
						t.Fatalf("invalid row %d has Codes8=%d, want 0 for Histogram8 invariant", r, c.Codes8[r])
					}
				} else if int(c.Codes8[r]) >= u {
					t.Fatalf("row %d has out-of-range Codes8=%d >= %d", r, c.Codes8[r], u)
				}
			}
		} else {
			if len(c.Codes16) != wantRows || len(c.Codes8) != 0 {
				t.Fatalf("u=%d: len(Codes8)=%d len(Codes16)=%d, want 0/%d", u, len(c.Codes8), len(c.Codes16), wantRows)
			}
			for r := 0; r < wantRows; r++ {
				if c.Valid != nil && !c.Valid.Get(r) {
					if c.Codes16[r] != 0 {
						t.Fatalf("invalid row %d has Codes16=%d, want 0", r, c.Codes16[r])
					}
				} else if int(c.Codes16[r]) >= u {
					t.Fatalf("row %d has out-of-range Codes16=%d >= %d", r, c.Codes16[r], u)
				}
			}
		}
	}
}

func assertOperandMatches(t *testing.T, o operand, n int, idx []uint32, want []Value) {
	t.Helper()
	for j := 0; j < n; j++ {
		r := j
		if !o.dense && idx != nil {
			r = int(idx[j])
		}
		got := o.at(r)
		w := want[j]
		if w.IsNull() {
			if !got.IsNull() {
				t.Fatalf("row %d: got %v (%q), want null", j, got.Kind, got.Bytes)
			}
			continue
		}
		if got.Kind != w.Kind || string(got.Bytes) != string(w.Bytes) || got.Int != w.Int || got.Float != w.Float || got.Bool != w.Bool {
			t.Fatalf("row %d: got (%v, %q, %d, %v, %v), want (%v, %q, %d, %v, %v)",
				j, got.Kind, got.Bytes, got.Int, got.Float, got.Bool,
				w.Kind, w.Bytes, w.Int, w.Float, w.Bool)
		}
	}
}

func TestOverEntriesCompactStringDict(t *testing.T) {
	t.Parallel()
	// 1. Partial match on Codes8 Dict stays compact nullable Codes8 Dict and obeys Histogram8 invariant.
	for _, rows := range []int{1, 63, 64, 65, 137} {
		t.Run(fmt.Sprintf("partial_match_rows_%d", rows), func(t *testing.T) {
			dict := []string{"io.otel.http", "com.acme.auth", "no-dot", "io.otel.grpc", "bad", "org.cncf.prom"}
			codes := make([]int, rows)
			for r := range codes {
				codes[r] = r % len(dict)
			}
			col := makeStringDictCol(rows, dict, codes, nil)
			w := makeTestWorker(2)
			defer w.release()
			w.rows = rows

			e := &sexpr{
				op:     OpFunc,
				slot:   0,
				fn:     0,
				strict: true,
				args:   []*sexpr{{op: OpColumn}},
				newFunc: func() Func {
					return func(args []Value, buf []byte) (Value, []byte) {
						s := string(args[0].Bytes)
						prefix, _, ok := strings.Cut(s, ".")
						if !ok {
							return Value{Kind: vec.KindNull}, buf
						}
						return Value{Kind: vec.KindString, Bytes: append(buf[:0], prefix...)}, buf
					}
				},
			}
			w.q = &query{funcs: 1}
			arg := operand{}
			arg.cols[vec.KindString] = &col
			args := []operand{arg}

			o, err := w.overEntries(e, args, 0, rows, nil)
			if err != nil {
				t.Fatal(err)
			}
			c := o.cols[vec.KindString]
			if c == nil || c.Layout != vec.Dict || c.DictLen() != 3 {
				t.Fatalf("got col=%v, want compact Dict with 3 unique entries (io, com, org)", c)
			}
			assertDictInvariants(t, c, rows)

			// Verify Histogram8 + missing adjustment produces exact per-group counts.
			var hist [256]uint32
			vec.Histogram8(&hist, c.Codes8)
			if c.Valid != nil {
				missing := uint32(c.Rows - c.Valid.Count())
				hist[0] -= missing
				hist[c.DictLen()] += missing
			}
			wantCounts := map[string]uint32{}
			var wantVals []Value
			for r := 0; r < rows; r++ {
				if p, _, ok := strings.Cut(dict[codes[r]], "."); ok {
					wantCounts[p]++
					wantVals = append(wantVals, Value{Kind: vec.KindString, Bytes: []byte(p)})
				} else {
					wantCounts["<null>"]++
					wantVals = append(wantVals, Value{Kind: vec.KindNull})
				}
			}
			assertOperandMatches(t, o, rows, nil, wantVals)
			for code := 0; code < c.DictLen(); code++ {
				k := string(c.DictValue(code))
				if hist[code] != wantCounts[k] {
					t.Fatalf("hist[%q] = %d, want %d", k, hist[code], wantCounts[k])
				}
			}
			if hist[c.DictLen()] != wantCounts["<null>"] {
				t.Fatalf("hist[<null>] = %d, want %d", hist[c.DictLen()], wantCounts["<null>"])
			}
		})
	}

	// 2. Codes16 Dict (300 entries) collapses to Codes8 Dict when c.Valid == nil has duplicates (parse/grok style).
	t.Run("codes16_dedup_to_codes8", func(t *testing.T) {
		const rows = 600
		dict := make([]string, 300)
		for i := range dict {
			if i%3 == 0 {
				dict[i] = fmt.Sprintf("nomatch_%d", i)
			} else {
				dict[i] = fmt.Sprintf("tld%d.org%d.pkg%d", i%5, i%10, i)
			}
		}
		codes := make([]int, rows)
		for r := range codes {
			codes[r] = r % len(dict)
		}
		col := makeStringDictCol(rows, dict, codes, nil)
		if len(col.Codes16) != rows {
			t.Fatalf("expected Codes16 source")
		}
		w := makeTestWorker(2)
		defer w.release()
		w.rows = rows
		w.q = &query{funcs: 1}

		e := &sexpr{
			op:     OpFunc,
			slot:   0,
			fn:     0,
			strict: false,
			args:   []*sexpr{{op: OpColumn}},
			newFunc: func() Func {
				return func(args []Value, buf []byte) (Value, []byte) {
					if args[0].IsNull() {
						return Value{Kind: vec.KindString}, buf
					}
					prefix, _, ok := strings.Cut(string(args[0].Bytes), ".")
					if !ok {
						return Value{Kind: vec.KindString}, buf
					}
					return Value{Kind: vec.KindString, Bytes: append(buf[:0], prefix...)}, buf
				}
			},
		}
		arg := operand{}
		arg.cols[vec.KindString] = &col
		o, err := w.overEntries(e, []operand{arg}, 0, rows, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := o.cols[vec.KindString]
		if c == nil || c.Layout != vec.Dict || len(c.Codes8) != rows || c.Valid != nil || c.DictLen() != 6 {
			t.Fatalf("got layout=%v codes8=%d valid=%v dictLen=%d, want non-null Codes8 Dict with 6 entries",
				c.Layout, len(c.Codes8), c.Valid != nil, c.DictLen())
		}
		assertDictInvariants(t, c, rows)
	})

	// 3. Single unique valid string collapses to vec.Const (with and without nulls).
	t.Run("collapse_to_const", func(t *testing.T) {
		const rows = 130
		dict := []string{"io.a", "io.b", "miss"}
		codes := make([]int, rows)
		for r := range codes {
			codes[r] = r % len(dict)
		}
		col := makeStringDictCol(rows, dict, codes, nil)
		w := makeTestWorker(2)
		defer w.release()
		w.rows = rows
		w.q = &query{funcs: 1}

		e := &sexpr{
			op:     OpFunc,
			slot:   0,
			fn:     0,
			strict: true,
			args:   []*sexpr{{op: OpColumn}},
			newFunc: func() Func {
				return func(args []Value, buf []byte) (Value, []byte) {
					p, _, ok := strings.Cut(string(args[0].Bytes), ".")
					if !ok {
						return Value{Kind: vec.KindNull}, buf
					}
					return Value{Kind: vec.KindString, Bytes: append(buf[:0], p...)}, buf
				}
			},
		}
		arg := operand{}
		arg.cols[vec.KindString] = &col
		o, err := w.overEntries(e, []operand{arg}, 0, rows, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := o.cols[vec.KindString]
		if c == nil || c.Layout != vec.Const || c.Valid == nil || string(c.DictValue(0)) != "io" {
			t.Fatalf("got layout=%v valid=%v val=%q, want nullable Const \"io\"", c.Layout, c.Valid != nil, c.DictValue(0))
		}
		assertDictInvariants(t, c, rows)
	})

	// 4. Nullable source with valid entry 0 and strict function: invalid src rows MUST have Codes8[r] == 0.
	t.Run("nullable_src_strict_and_non_strict_absent", func(t *testing.T) {
		const rows = 135
		dict := []string{"com.a", "io.b", "nomatch", "org.c"}
		codes := make([]int, rows)
		valid := make([]bool, rows)
		for r := 0; r < rows; r++ {
			valid[r] = r%4 != 0
			codes[r] = r % len(dict)
		}
		col := makeStringDictCol(rows, dict, codes, valid)

		for _, tc := range []struct {
			name   string
			strict bool
			absent string
		}{
			{"strict_null_absent", true, ""},
			{"non_strict_empty_absent", false, ""},
			{"non_strict_custom_absent", false, "MISSING"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w := makeTestWorker(2)
				defer w.release()
				w.rows = rows
				w.q = &query{funcs: 1}
				e := &sexpr{
					op:     OpFunc,
					slot:   0,
					fn:     0,
					strict: tc.strict,
					args:   []*sexpr{{op: OpColumn}},
					newFunc: func() Func {
						return func(args []Value, buf []byte) (Value, []byte) {
							if args[0].IsNull() {
								if tc.strict {
									return Value{Kind: vec.KindNull}, buf
								}
								return Value{Kind: vec.KindString, Bytes: append(buf[:0], tc.absent...)}, buf
							}
							p, _, ok := strings.Cut(string(args[0].Bytes), ".")
							if !ok {
								return Value{Kind: vec.KindNull}, buf
							}
							return Value{Kind: vec.KindString, Bytes: append(buf[:0], p...)}, buf
						}
					},
				}
				// Test both full block (idx == nil) and filtered subset (idx != nil).
				for _, filtered := range []bool{false, true} {
					var idx []uint32
					n := rows
					if filtered {
						for r := 0; r < rows; r += 3 {
							idx = append(idx, uint32(r))
						}
						n = len(idx)
					}
					arg := operand{}
					arg.cols[vec.KindString] = &col
					o, err := w.overEntries(e, []operand{arg}, 0, n, idx)
					if err != nil {
						t.Fatal(err)
					}
					c := o.cols[vec.KindString]
					if c == nil || c.Layout != vec.Dict {
						t.Fatalf("filtered=%v: expected vec.Dict, got %v", filtered, c)
					}
					assertDictInvariants(t, c, n)

					want := make([]Value, n)
					for j := 0; j < n; j++ {
						r := j
						if idx != nil {
							r = int(idx[j])
						}
						if !valid[r] {
							if tc.strict {
								want[j] = Value{Kind: vec.KindNull}
							} else {
								want[j] = Value{Kind: vec.KindString, Bytes: []byte(tc.absent)}
							}
							continue
						}
						if p, _, ok := strings.Cut(dict[codes[r]], "."); ok {
							want[j] = Value{Kind: vec.KindString, Bytes: []byte(p)}
						} else {
							want[j] = Value{Kind: vec.KindNull}
						}
					}
					assertOperandMatches(t, o, n, idx, want)
				}
			})
		}
	})

	// 5. 256-entry Codes8 source with nullable rows and distinct non-null absent promotes cleanly to Codes16 (u == 257).
	t.Run("codes8_256_plus_absent_promotes_to_codes16", func(t *testing.T) {
		const rows = 520
		dict := make([]string, 256)
		for i := range dict {
			dict[i] = fmt.Sprintf("v%03d", i)
		}
		codes := make([]int, rows)
		valid := make([]bool, rows)
		for r := 0; r < rows; r++ {
			valid[r] = r%17 != 0
			codes[r] = r % 256
		}
		col := makeStringDictCol(rows, dict, codes, valid)
		w := makeTestWorker(2)
		defer w.release()
		w.rows = rows
		w.q = &query{funcs: 1}
		e := &sexpr{
			op:     OpFunc,
			slot:   0,
			fn:     0,
			strict: false,
			args:   []*sexpr{{op: OpColumn}},
			newFunc: func() Func {
				return func(args []Value, buf []byte) (Value, []byte) {
					if args[0].IsNull() {
						return Value{Kind: vec.KindString, Bytes: append(buf[:0], "ABSENT"...)}, buf
					}
					return Value{Kind: vec.KindString, Bytes: append(buf[:0], args[0].Bytes...)}, buf
				}
			},
		}
		arg := operand{}
		arg.cols[vec.KindString] = &col
		o, err := w.overEntries(e, []operand{arg}, 0, rows, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := o.cols[vec.KindString]
		if c == nil || c.Layout != vec.Dict || c.DictLen() != 257 || len(c.Codes16) != rows || c.Valid != nil {
			t.Fatalf("got layout=%v dictLen=%d codes16=%d valid=%v", c.Layout, c.DictLen(), len(c.Codes16), c.Valid != nil)
		}
		assertDictInvariants(t, c, rows)
		want := make([]Value, rows)
		for r := 0; r < rows; r++ {
			if !valid[r] {
				want[r] = Value{Kind: vec.KindString, Bytes: []byte("ABSENT")}
			} else {
				want[r] = Value{Kind: vec.KindString, Bytes: []byte(dict[codes[r]])}
			}
		}
		assertOperandMatches(t, o, rows, nil, want)
	})

	// 6. Nullable Const source with non-null absent (entry == absent, entry != absent, entry == null).
	t.Run("nullable_const_with_absent", func(t *testing.T) {
		const rows = 70
		valid := make([]bool, rows)
		for r := 0; r < rows; r++ {
			valid[r] = r%3 != 0
		}
		col := vec.Column{
			Kind:    vec.KindString,
			Layout:  vec.Const,
			Rows:    rows,
			Offsets: []uint32{0, 3},
			Data:    []byte("abc"),
		}
		col.UseValid(rows)
		for r, ok := range valid {
			if ok {
				col.Valid.Set(r)
			}
		}

		for _, tc := range []struct {
			name     string
			entryVal Value
			absent   string
			wantLay  vec.Layout
			wantNull bool
		}{
			{"same_as_absent", Value{Kind: vec.KindString, Bytes: []byte("")}, "", vec.Const, false},
			{"diff_from_absent", Value{Kind: vec.KindString, Bytes: []byte("X")}, "", vec.Dict, false},
			{"entry_null_absent_str", Value{Kind: vec.KindNull}, "MISS", vec.Const, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w := makeTestWorker(2)
				defer w.release()
				w.rows = rows
				w.q = &query{funcs: 1}
				e := &sexpr{
					op:     OpFunc,
					slot:   0,
					fn:     0,
					strict: false,
					args:   []*sexpr{{op: OpColumn}},
					newFunc: func() Func {
						return func(args []Value, buf []byte) (Value, []byte) {
							if args[0].IsNull() {
								return Value{Kind: vec.KindString, Bytes: append(buf[:0], tc.absent...)}, buf
							}
							return tc.entryVal, buf
						}
					},
				}
				arg := operand{}
				arg.cols[vec.KindString] = &col
				o, err := w.overEntries(e, []operand{arg}, 0, rows, nil)
				if err != nil {
					t.Fatal(err)
				}
				c := o.cols[vec.KindString]
				if c == nil || c.Layout != tc.wantLay || (c.Valid != nil) != tc.wantNull {
					t.Fatalf("got layout=%v valid=%v, want layout=%v valid=%v", c.Layout, c.Valid != nil, tc.wantLay, tc.wantNull)
				}
				assertDictInvariants(t, c, rows)
				want := make([]Value, rows)
				for r := 0; r < rows; r++ {
					if !valid[r] {
						want[r] = Value{Kind: vec.KindString, Bytes: []byte(tc.absent)}
					} else {
						want[r] = tc.entryVal
					}
				}
				assertOperandMatches(t, o, rows, nil, want)
				// Ensure trailing bits are clean for Bitmap.Count.
				if c.Valid != nil {
					pop := 0
					for _, word := range c.Valid {
						pop += bits.OnesCount64(word)
					}
					if pop != c.Valid.Count() {
						t.Fatalf("Count mismatch")
					}
				}
			})
		}
	})

	// 7. Multi-kind result (int + float, no string) must NOT enter compactStringDict.
	t.Run("multi_kind_non_string_falls_back", func(t *testing.T) {
		const rows = 20
		dict := []string{"1", "1.5"}
		codes := make([]int, rows)
		for r := range codes {
			codes[r] = r % 2
		}
		col := makeStringDictCol(rows, dict, codes, nil)
		w := makeTestWorker(2)
		defer w.release()
		w.rows = rows
		w.q = &query{funcs: 1}
		e := &sexpr{
			op:     OpFunc,
			slot:   0,
			fn:     0,
			strict: true,
			args:   []*sexpr{{op: OpColumn}},
			newFunc: func() Func {
				return func(args []Value, buf []byte) (Value, []byte) {
					if string(args[0].Bytes) == "1" {
						return Value{Kind: vec.KindInt, Int: 1}, buf
					}
					return Value{Kind: vec.KindFloat, Float: 1.5}, buf
				}
			},
		}
		arg := operand{}
		arg.cols[vec.KindString] = &col
		o, err := w.overEntries(e, []operand{arg}, 0, rows, nil)
		if err != nil {
			t.Fatal(err)
		}
		if o.cols[vec.KindInt] == nil || o.cols[vec.KindFloat] == nil || o.cols[vec.KindString] != nil {
			t.Fatalf("unexpected kinds: int=%v float=%v str=%v", o.cols[vec.KindInt] != nil, o.cols[vec.KindFloat] != nil, o.cols[vec.KindString] != nil)
		}
	})
}
