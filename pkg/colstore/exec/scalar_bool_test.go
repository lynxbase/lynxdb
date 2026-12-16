package exec

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func makeTestWorker(slots int) *worker {
	q := &query{slots: slots}
	return newWorker(&execution{q: q})
}

func makeBoolCol(layout vec.Layout, rows int, vals, valid []bool) *vec.Column {
	c := &vec.Column{Kind: vec.KindBool, Layout: layout, Rows: rows}
	if layout == vec.Const {
		var b [1]uint64
		if len(vals) > 0 && vals[0] {
			b[0] = 1
		}
		c.Bools = b[:]
	} else {
		c.Bools = make(vec.Bitmap, vec.BitmapWords(rows))
		for i, v := range vals {
			if v {
				c.Bools.Set(i)
			}
		}
	}
	if valid != nil {
		v := make(vec.Bitmap, vec.BitmapWords(rows))
		all := true
		for i, ok := range valid {
			if ok {
				v.Set(i)
			} else {
				all = false
			}
		}
		if !all {
			c.Valid = v
		}
	}

	return c
}

func randomBoolOperand(rng *rand.Rand, rows int, dense bool, allowMixed, allowNull bool) operand {
	o := operand{dense: dense, computed: rng.Intn(2) == 0}
	shape := rng.Intn(9)
	switch shape {
	case 0:
		// Empty (all null/missing).
		return o
	case 1, 2:
		// Const true/false, dense.
		v := shape == 1
		o.cols[vec.KindBool] = makeBoolCol(vec.Const, rows, []bool{v}, nil)
		return o
	case 3, 4:
		// Const true/false, sparse valid.
		v := shape == 3
		valid := make([]bool, rows)
		p := rng.Intn(5) + 1
		for i := range valid {
			valid[i] = rng.Intn(p) == 0
		}
		o.cols[vec.KindBool] = makeBoolCol(vec.Const, rows, []bool{v}, valid)
	case 5:
		// Flat dense.
		vals := make([]bool, rows)
		for i := range vals {
			vals[i] = rng.Intn(2) == 0
		}
		o.cols[vec.KindBool] = makeBoolCol(vec.Flat, rows, vals, nil)
		return o
	case 6, 7:
		// Flat sparse (varying density).
		vals := make([]bool, rows)
		valid := make([]bool, rows)
		p := rng.Intn(4) + 2
		for i := range vals {
			valid[i] = rng.Intn(p) != 0
			vals[i] = rng.Intn(2) == 0
		}
		o.cols[vec.KindBool] = makeBoolCol(vec.Flat, rows, vals, valid)
	case 8:
		// Non-bool column only (int or string) to exercise mixed/unknown rows.
		if allowMixed && rows > 0 {
			ints := make([]int64, rows)
			valid := make(vec.Bitmap, vec.BitmapWords(rows))
			for i := range ints {
				if rng.Intn(2) == 0 {
					ints[i] = int64(rng.Intn(5))
					valid.Set(i)
				}
			}
			o.cols[vec.KindInt] = &vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: rows, Ints: ints, Valid: valid}
		}
		return o
	}
	// Optionally add a disjoint non-bool column (int, string, or null) on rows
	// where KindBool is not valid.
	if allowMixed && rows > 0 && o.cols[vec.KindBool] != nil && o.cols[vec.KindBool].Valid != nil && rng.Intn(3) == 0 {
		bv := o.cols[vec.KindBool].Valid
		switch rng.Intn(3) {
		case 0:
			ints := make([]int64, rows)
			iv := make(vec.Bitmap, vec.BitmapWords(rows))
			any := false
			for i := 0; i < rows; i++ {
				if !bv.Get(i) && rng.Intn(2) == 0 {
					ints[i] = int64(rng.Intn(4))
					iv.Set(i)
					any = true
				}
			}
			if any {
				o.cols[vec.KindInt] = &vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: rows, Ints: ints, Valid: iv}
			}
		case 1:
			offs := make([]uint32, rows+1)
			var data []byte
			sv := make(vec.Bitmap, vec.BitmapWords(rows))
			any := false
			for i := 0; i < rows; i++ {
				offs[i] = uint32(len(data))
				if !bv.Get(i) && rng.Intn(2) == 0 {
					data = append(data, 'a'+byte(rng.Intn(3)))
					sv.Set(i)
					any = true
				}
			}
			offs[rows] = uint32(len(data))
			if any {
				o.cols[vec.KindString] = &vec.Column{Kind: vec.KindString, Layout: vec.Flat, Rows: rows, Offsets: offs, Data: data, Valid: sv}
			}
		case 2:
			if allowNull {
				nv := make(vec.Bitmap, vec.BitmapWords(rows))
				any := false
				for i := 0; i < rows; i++ {
					if !bv.Get(i) && rng.Intn(2) == 0 {
						nv.Set(i)
						any = true
					}
				}
				if any {
					o.cols[vec.KindNull] = &vec.Column{Kind: vec.KindNull, Layout: vec.Flat, Rows: rows, Valid: nv}
				}
			}
		}
	}

	return o
}

func equalScalarValues(a, b Value) bool {
	if a.IsNull() && b.IsNull() {
		return true
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case vec.KindBool:
		return a.Bool == b.Bool
	case vec.KindInt:
		return a.Int == b.Int
	case vec.KindFloat:
		return a.Float == b.Float
	default:
		return string(a.Bytes) == string(b.Bytes)
	}
}

func TestBooleanThreeValuedTruthTables(t *testing.T) {
	t.Parallel()
	// Six distinct row states:
	// 0: true, 1: false, 2: explicit null (KindNull absent, !Valid), 3: missing,
	// 4: int(1), 5: string("true")
	const n = 6
	makeStateOp := func(states [n]int) operand {
		o := operand{dense: true}
		bvals := make([]bool, n)
		bvalid := make([]bool, n)
		hasBool := false
		ints := make([]int64, n)
		ivalid := make(vec.Bitmap, 1)
		hasInt := false
		offs := make([]uint32, n+1)
		var data []byte
		svalid := make(vec.Bitmap, 1)
		hasStr := false
		for i, st := range states {
			offs[i] = uint32(len(data))
			switch st {
			case 0:
				bvals[i], bvalid[i], hasBool = true, true, true
			case 1:
				bvals[i], bvalid[i], hasBool = false, true, true
			case 2, 3:
				// null or missing: invalid in all value columns
			case 4:
				ints[i] = 1
				ivalid.Set(i)
				hasInt = true
			case 5:
				data = append(data, "true"...)
				svalid.Set(i)
				hasStr = true
			}
		}
		offs[n] = uint32(len(data))
		if hasBool {
			o.cols[vec.KindBool] = makeBoolCol(vec.Flat, n, bvals, bvalid)
		}
		if hasInt {
			o.cols[vec.KindInt] = &vec.Column{Kind: vec.KindInt, Layout: vec.Flat, Rows: n, Ints: ints, Valid: ivalid}
		}
		if hasStr {
			o.cols[vec.KindString] = &vec.Column{Kind: vec.KindString, Layout: vec.Flat, Rows: n, Offsets: offs, Data: data, Valid: svalid}
		}
		return o
	}

	w := makeTestWorker(2)
	defer w.release()

	a := makeStateOp([n]int{0, 1, 2, 3, 4, 5})
	// Check Not on all 6 states.
	{
		e := &sexpr{op: OpNot, slot: 0}
		got, ok := w.boolean(e, []operand{a}, n, nil)
		if !ok {
			t.Fatal("OpNot did not vectorize")
		}
		want, err := w.byRow(e, []operand{a}, n, nil, &w.outs[1].row)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			if !equalScalarValues(got.at(i), want.at(i)) {
				t.Fatalf("OpNot row %d: got %+v, want %+v", i, got.at(i), want.at(i))
			}
		}
	}

	// Check every pair of states across And, Or, Eq, Ne.
	for _, op := range []Op{OpAnd, OpOr, OpEq, OpNe} {
		for s2 := 0; s2 < 6; s2++ {
			b := makeStateOp([n]int{s2, s2, s2, s2, s2, s2})
			e := &sexpr{op: op, slot: 0}
			got, ok := w.boolean(e, []operand{a, b}, n, nil)
			want, err := w.byRow(e, []operand{a, b}, n, nil, &w.outs[1].row)
			if err != nil {
				t.Fatal(err)
			}
			if (op == OpAnd || op == OpOr) && !ok {
				t.Fatalf("op=%v s2=%d: expected vectorized path", op, s2)
			}
			if !ok {
				continue
			}
			for i := 0; i < n; i++ {
				if !equalScalarValues(got.at(i), want.at(i)) {
					t.Fatalf("op=%v s2=%d row=%d: got %+v, want %+v", op, s2, i, got.at(i), want.at(i))
				}
			}
		}
	}
}

func TestBooleanVectorizedMatchesByRow(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(18803))
	w := makeTestWorker(2)
	defer w.release()

	sizes := []int{0, 1, 2, 7, 63, 64, 65, 127, 128, 129, 513}
	ops := []Op{OpNot, OpAnd, OpOr, OpEq, OpNe}

	for _, op := range ops {
		for _, n := range sizes {
			for trial := 0; trial < 25; trial++ {
				blockRows := n
				var idx []uint32
				if n > 0 && rng.Intn(2) == 0 {
					blockRows = n + rng.Intn(n+65)
					perm := rng.Perm(blockRows)[:n]
					idx = make([]uint32, n)
					for i, r := range perm {
						idx[i] = uint32(r)
					}
				}
				argc := 2
				switch op {
				case OpNot:
					argc = 1
				case OpAnd, OpOr:
					argc = 1 + rng.Intn(4)
				}
				args := make([]operand, argc)
				for i := range args {
					dense := rng.Intn(2) == 0
					rows := blockRows
					if dense {
						rows = n
					}
					allowMixed := rng.Intn(2) == 0
					allowNull := rng.Intn(5) == 0
					args[i] = randomBoolOperand(rng, rows, dense, allowMixed, allowNull)
				}
				e := &sexpr{op: op, slot: 0}
				got, ok := w.boolean(e, args, n, idx)
				want, err := w.byRow(e, args, n, idx, &w.outs[1].row)
				if err != nil {
					t.Fatalf("byRow failed: %v", err)
				}
				// Verify vectorization happens whenever no KindNull is present
				// and (for Eq/Ne) at least one side is bool-only.
				hasNull := false
				for i := range args {
					if args[i].cols[vec.KindNull] != nil {
						hasNull = true
					}
				}
				expectOK := !hasNull && (op != OpEq && op != OpNe || boolOnly(&args[0]) || boolOnly(&args[1]))
				if ok != expectOK {
					t.Fatalf("op=%v n=%d trial=%d: ok=%v, want %v", op, n, trial, ok, expectOK)
				}
				if !ok {
					continue
				}
				for j := 0; j < n; j++ {
					gv, wv := got.at(j), want.at(j)
					if !equalScalarValues(gv, wv) {
						t.Fatalf("op=%v n=%d trial=%d row=%d: got %+v, want %+v", op, n, trial, j, gv, wv)
					}
				}
			}
		}
	}
}

func BenchmarkBooleanOperators(b *testing.B) {
	const n = 16384
	rng := rand.New(rand.NewSource(42))
	mkFlat := func(validProb float64) operand {
		vals := make([]bool, n)
		valid := make([]bool, n)
		for i := range vals {
			vals[i] = rng.Intn(2) == 0
			valid[i] = validProb >= 1.0 || rng.Float64() < validProb
		}
		var v []bool
		if validProb < 1.0 {
			v = valid
		}
		return operand{cols: [kindSlots + 1]*vec.Column{vec.KindBool: makeBoolCol(vec.Flat, n, vals, v)}, dense: true}
	}
	aDense := mkFlat(1.0)
	bDense := mkFlat(1.0)
	aSparse := mkFlat(0.7)
	bSparse := mkFlat(0.7)
	cFalse := operand{cols: [kindSlots + 1]*vec.Column{vec.KindBool: makeBoolCol(vec.Const, n, []bool{false}, nil)}, dense: true}

	idx := make([]uint32, n/4)
	for i := range idx {
		idx[i] = uint32(i * 4)
	}
	aBlock := aSparse
	aBlock.dense = false
	bBlock := bSparse
	bBlock.dense = false

	cases := []struct {
		name string
		op   Op
		args []operand
		n    int
		idx  []uint32
	}{
		{"And/Dense", OpAnd, []operand{aDense, bDense}, n, nil},
		{"And/Sparse", OpAnd, []operand{aSparse, bSparse}, n, nil},
		{"Or/Dense", OpOr, []operand{aDense, bDense}, n, nil},
		{"Or/Sparse", OpOr, []operand{aSparse, bSparse}, n, nil},
		{"Not/Dense", OpNot, []operand{aDense}, n, nil},
		{"Not/Sparse", OpNot, []operand{aSparse}, n, nil},
		{"Eq/ConstFalse", OpEq, []operand{aSparse, cFalse}, n, nil},
		{"Eq/Sparse", OpEq, []operand{aSparse, bSparse}, n, nil},
		{"Ne/Sparse", OpNe, []operand{aSparse, bSparse}, n, nil},
		{"And/Indexed", OpAnd, []operand{aBlock, bBlock}, len(idx), idx},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			w := makeTestWorker(2)
			defer w.release()
			e := &sexpr{op: tc.op, slot: 0}
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, ok := w.boolean(e, tc.args, tc.n, tc.idx); !ok {
					b.Fatal("not vectorized")
				}
			}
			b.ReportMetric(float64(tc.n)/float64(b.Elapsed().Nanoseconds())*float64(b.N), "rows/ns")
		})
		b.Run(fmt.Sprintf("%s/ByRow", tc.name), func(b *testing.B) {
			w := makeTestWorker(2)
			defer w.release()
			e := &sexpr{op: tc.op, slot: 0}
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := w.byRow(e, tc.args, tc.n, tc.idx, &w.outs[0].row); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
