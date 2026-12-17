package exec

import (
	"fmt"
	"math"
	"strconv"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestOverEntriesNumericGather(t *testing.T) {
	t.Parallel()
	makeWorker := func(rows int, strict bool, fn Func) (*worker, *sexpr) {
		e := &sexpr{
			op:      OpFunc,
			strict:  strict,
			slot:    0,
			fn:      0,
			newFunc: func() Func { return fn },
			args:    []*sexpr{{op: OpColumn}},
		}
		w := &worker{
			q:    &query{slots: 1, funcs: 1},
			rows: rows,
			scratch: &scratch{
				outs: make([]scalarOut, 1),
			},
		}

		return w, e
	}

	assertIntCol := func(t *testing.T, o operand, wantLayout vec.Layout, n int, idx []uint32, want []Value) {
		t.Helper()
		c := o.cols[vec.KindInt]
		if c == nil {
			for j, w := range want {
				if !w.IsNull() {
					t.Fatalf("row %d: got nil KindInt column, want %d", j, w.Int)
				}
			}

			return
		}
		if o.only() != c {
			t.Fatalf("expected only KindInt column")
		}
		if c.Layout != wantLayout {
			t.Fatalf("layout = %v, want %v", c.Layout, wantLayout)
		}
		assertOperandMatches(t, o, n, idx, want)
	}

	assertFloatCol := func(t *testing.T, o operand, wantLayout vec.Layout, n int, idx []uint32, want []Value) {
		t.Helper()
		c := o.cols[vec.KindFloat]
		if c == nil {
			for j, w := range want {
				if !w.IsNull() {
					t.Fatalf("row %d: got nil KindFloat column, want %v", j, w.Float)
				}
			}

			return
		}
		if o.only() != c {
			t.Fatalf("expected only KindFloat column")
		}
		if c.Layout != wantLayout {
			t.Fatalf("layout = %v, want %v", c.Layout, wantLayout)
		}
		for j := 0; j < n; j++ {
			r := j
			if !o.dense && idx != nil {
				r = int(idx[j])
			}
			got := o.at(r)
			w := want[j]
			if w.IsNull() {
				if !got.IsNull() {
					t.Fatalf("row %d: got %v (%v), want null", j, got.Kind, got.Float)
				}

				continue
			}
			if got.Kind != vec.KindFloat || math.Float64bits(got.Float) != math.Float64bits(w.Float) {
				t.Fatalf("row %d: got (%v, %v bits=%x), want (float, %v bits=%x)",
					j, got.Kind, got.Float, math.Float64bits(got.Float), w.Float, math.Float64bits(w.Float))
			}
		}
	}

	for _, wide := range []bool{false, true} {
		dictSize := 10
		name := "Codes8"
		if wide {
			dictSize = 300
			name = "Codes16"
		}
		dict := make([]string, dictSize)
		for i := range dict {
			dict[i] = fmt.Sprintf("v%03d", i)
		}
		rows := dictSize*3 + 17
		codes := make([]int, rows)
		valid := make([]bool, rows)
		for r := 0; r < rows; r++ {
			codes[r] = (r * 7) % dictSize
			valid[r] = r%5 != 0
		}
		sel := make([]uint32, 0, rows/2)
		for r := 1; r < rows; r += 2 {
			sel = append(sel, uint32(r))
		}

		// Parse integer suffix, returning null for odd indices when nullableEnt is true.
		parseIntFn := func(nullableEnt bool, absentInt *int64) Func {
			return func(args []Value, buf []byte) (Value, []byte) {
				if args[0].IsNull() {
					if absentInt != nil {
						return Value{Kind: vec.KindInt, Int: *absentInt}, buf
					}

					return Value{Kind: vec.KindNull}, buf
				}
				n, _ := strconv.ParseInt(string(args[0].Bytes[1:]), 10, 64)
				if nullableEnt && n%2 == 1 {
					return Value{Kind: vec.KindNull}, buf
				}

				return Value{Kind: vec.KindInt, Int: n*10 - 3}, buf
			}
		}

		parseFloatFn := func(nullableEnt bool, absentFloat *float64) Func {
			return func(args []Value, buf []byte) (Value, []byte) {
				if args[0].IsNull() {
					if absentFloat != nil {
						return Value{Kind: vec.KindFloat, Float: *absentFloat}, buf
					}

					return Value{Kind: vec.KindNull}, buf
				}
				n, _ := strconv.ParseInt(string(args[0].Bytes[1:]), 10, 64)
				if nullableEnt && n%3 == 0 {
					return Value{Kind: vec.KindNull}, buf
				}

				return Value{Kind: vec.KindFloat, Float: float64(n) + 0.25}, buf
			}
		}

		for _, nullableSrc := range []bool{false, true} {
			for _, nullableEnt := range []bool{false, true} {
				for _, indexed := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/Int/srcNull=%v/entNull=%v/idx=%v", name, nullableSrc, nullableEnt, indexed), func(t *testing.T) {
						var v []bool
						if nullableSrc {
							v = valid
						}
						col := makeStringDictCol(rows, dict, codes, v)
						fn := parseIntFn(nullableEnt, nil)
						w, e := makeWorker(rows, true, fn)
						args := []operand{{cols: [kindSlots + 1]*vec.Column{vec.KindString: &col}}}
						var idx []uint32
						n := rows
						if indexed {
							idx, n = sel, len(sel)
						}
						o, err := w.overEntries(e, args, 0, n, idx)
						if err != nil {
							t.Fatal(err)
						}
						want := make([]Value, n)
						for j := 0; j < n; j++ {
							r := j
							if idx != nil {
								r = int(idx[j])
							}
							if nullableSrc && !valid[r] {
								want[j] = Value{Kind: vec.KindNull}
							} else {
								want[j], _ = fn([]Value{{Kind: vec.KindString, Bytes: []byte(dict[codes[r]])}}, nil)
							}
						}
						assertIntCol(t, o, vec.Flat, n, idx, want)
					})

					t.Run(fmt.Sprintf("%s/Float/srcNull=%v/entNull=%v/idx=%v", name, nullableSrc, nullableEnt, indexed), func(t *testing.T) {
						var v []bool
						if nullableSrc {
							v = valid
						}
						col := makeStringDictCol(rows, dict, codes, v)
						fn := parseFloatFn(nullableEnt, nil)
						w, e := makeWorker(rows, true, fn)
						args := []operand{{cols: [kindSlots + 1]*vec.Column{vec.KindString: &col}}}
						var idx []uint32
						n := rows
						if indexed {
							idx, n = sel, len(sel)
						}
						o, err := w.overEntries(e, args, 0, n, idx)
						if err != nil {
							t.Fatal(err)
						}
						want := make([]Value, n)
						for j := 0; j < n; j++ {
							r := j
							if idx != nil {
								r = int(idx[j])
							}
							if nullableSrc && !valid[r] {
								want[j] = Value{Kind: vec.KindNull}
							} else {
								want[j], _ = fn([]Value{{Kind: vec.KindString, Bytes: []byte(dict[codes[r]])}}, nil)
							}
						}
						assertFloatCol(t, o, vec.Flat, n, idx, want)
					})
				}
			}
		}

		// Non-strict function producing a non-null int/float for absent rows.
		t.Run(name+"/NonStrictAbsentInt", func(t *testing.T) {
			col := makeStringDictCol(rows, dict, codes, valid)
			abs := int64(-999)
			fn := parseIntFn(true, &abs)
			w, e := makeWorker(rows, false, fn)
			args := []operand{{cols: [kindSlots + 1]*vec.Column{vec.KindString: &col}}}
			o, err := w.overEntries(e, args, 0, len(sel), sel)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]Value, len(sel))
			for j, r := range sel {
				if !valid[r] {
					want[j] = Value{Kind: vec.KindInt, Int: abs}
				} else {
					want[j], _ = fn([]Value{{Kind: vec.KindString, Bytes: []byte(dict[codes[r]])}}, nil)
				}
			}
			assertIntCol(t, o, vec.Flat, len(sel), sel, want)
		})

		t.Run(name+"/UniformConstInt", func(t *testing.T) {
			col := makeStringDictCol(rows, dict, codes, valid)
			fn := func(args []Value, buf []byte) (Value, []byte) {
				if args[0].IsNull() {
					return Value{Kind: vec.KindNull}, buf
				}

				return Value{Kind: vec.KindInt, Int: 42}, buf
			}
			w, e := makeWorker(rows, true, fn)
			args := []operand{{cols: [kindSlots + 1]*vec.Column{vec.KindString: &col}}}
			o, err := w.overEntries(e, args, 0, len(sel), sel)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]Value, len(sel))
			for j, r := range sel {
				if valid[r] {
					want[j] = Value{Kind: vec.KindInt, Int: 42}
				}
			}
			assertIntCol(t, o, vec.Const, len(sel), sel, want)
		})

		// Non-strict constant matching absent value collapses to non-null vec.Const.
		t.Run(name+"/UniformConstIntWithMatchingAbsent", func(t *testing.T) {
			col := makeStringDictCol(rows, dict, codes, valid)
			fn := func(_ []Value, buf []byte) (Value, []byte) {
				return Value{Kind: vec.KindInt, Int: 7}, buf
			}
			w, e := makeWorker(rows, false, fn)
			args := []operand{{cols: [kindSlots + 1]*vec.Column{vec.KindString: &col}}}
			o, err := w.overEntries(e, args, 0, rows, nil)
			if err != nil {
				t.Fatal(err)
			}
			if c := o.cols[vec.KindInt]; c == nil || c.Layout != vec.Const || c.Valid != nil || c.Ints[0] != 7 {
				t.Fatalf("expected non-null Const(7), got %+v", c)
			}
		})

		// -0.0 and +0.0 have different bit patterns so they must not collapse to Const.
		t.Run(name+"/SignedZeroFloatsStayFlat", func(t *testing.T) {
			col := makeStringDictCol(rows, dict, codes, nil)
			negZero := math.Copysign(0, -1)
			fn := func(args []Value, buf []byte) (Value, []byte) {
				if args[0].Bytes[len(args[0].Bytes)-1]%2 == 0 {
					return Value{Kind: vec.KindFloat, Float: 0}, buf
				}

				return Value{Kind: vec.KindFloat, Float: negZero}, buf
			}
			w, e := makeWorker(rows, true, fn)
			args := []operand{{cols: [kindSlots + 1]*vec.Column{vec.KindString: &col}}}
			o, err := w.overEntries(e, args, 0, rows, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]Value, rows)
			for r := 0; r < rows; r++ {
				want[r], _ = fn([]Value{{Kind: vec.KindString, Bytes: []byte(dict[codes[r]])}}, nil)
			}
			assertFloatCol(t, o, vec.Flat, rows, nil, want)
		})
	}
}
