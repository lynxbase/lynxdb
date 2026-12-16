package exec

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestStrictFuncSkipsAbsentAndSparseRows(t *testing.T) {
	t.Parallel()
	// Build a table with:
	// - absent: never present
	// - only_null: explicit JSON null in all rows
	// - sparse_flat: distinct strings in 10% of rows, null in 10%, missing in 80%
	// - sparse_const: single constant string in 15% of rows, missing in 85%
	// - sparse_dict: 3 repeated strings in 30% of rows, null in 10%, missing in 60%
	// - dense_flat: distinct strings in all rows
	// - dense_const: single constant string in all rows
	// - dense_dict: 4 repeated strings in all rows
	const totalRows = 200
	batch := shred.NewBatch(shred.Options{})
	for i := 0; i < totalRows; i++ {
		doc := fmt.Sprintf(`{"id":%d,"only_null":null,"dense_flat":"df_%d","dense_const":"same","dense_dict":"dd_%d"`,
			i, i, i%4)
		switch {
		case i%10 == 0:
			doc += fmt.Sprintf(`,"sparse_flat":"sf_%d"`, i)
		case i%10 == 1:
			doc += `,"sparse_flat":null`
		}
		if i%7 == 0 {
			doc += `,"sparse_const":"only_one"`
		}
		switch {
		case i%10 < 3:
			doc += fmt.Sprintf(`,"sparse_dict":"sd_%d"`, i%3)
		case i%10 == 3:
			doc += `,"sparse_dict":null`
		}
		doc += "}"
		if err := batch.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
	}
	var buf []byte
	var bb bytesWriter
	pw := part.NewWriter(&bb, part.Options{})
	if err := pw.WriteBatch(batch); err != nil {
		t.Fatal(err)
	}
	if err := pw.Close(); err != nil {
		t.Fatal(err)
	}
	buf = bb.buf
	p, err := part.Open(buf)
	if err != nil {
		t.Fatal(err)
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()

	cases := []struct {
		col        string
		maxCalls   int64
		wantNonNil int64
	}{
		{"absent", 0, 0},
		{"only_null", 0, 0},
		{"sparse_flat", 20, 20},
		{"sparse_const", 1, 29},
		{"sparse_dict", 3, 60},
		{"dense_flat", totalRows, totalRows},
		{"dense_const", 1, totalRows},
		{"dense_dict", 4, totalRows},
	}

	for _, tc := range cases {
		t.Run(tc.col, func(t *testing.T) {
			var calls atomic.Int64
			mkLen := func() Func {
				return func(args []Value, b []byte) (Value, []byte) {
					calls.Add(1)
					if args[0].Kind != vec.KindString {
						return Value{Kind: vec.KindNull}, b
					}

					return Value{Kind: vec.KindInt, Int: int64(len(args[0].Bytes))}, b
				}
			}
			callExpr := Call(mkLen, Col(tc.col, KindAny))
			callExpr.Strict = true

			// Verify count of non-null outputs, isnull, and ismissing.
			plan := &Aggregate{
				Input: &Scan{},
				Aggs: []Agg{
					{Name: "cnt", Func: Count, Arg: callExpr},
				},
			}
			res, err := Run(context.Background(), snap, plan, Options{Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			gotCnt := res.Row(0, nil)[0].Int
			if gotCnt != tc.wantNonNil {
				t.Fatalf("count(%s): got %d, want %d", tc.col, gotCnt, tc.wantNonNil)
			}
			if gotCalls := calls.Load(); gotCalls > tc.maxCalls {
				t.Fatalf("calls(%s): got %d, want <= %d", tc.col, gotCalls, tc.maxCalls)
			}

			// Verify IsNull vs IsMissing on the computed output: missing rows
			// must become null (IsNull=true, IsMissing=false).
			nullPlan := &Aggregate{
				Input: &Scan{Filter: IsNull(callExpr)},
				Aggs:  []Agg{{Name: "n", Func: Count}},
			}
			nullRes, err := Run(context.Background(), snap, nullPlan, Options{Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			if got := nullRes.Row(0, nil)[0].Int; got != totalRows-tc.wantNonNil {
				t.Fatalf("IsNull(%s): got %d, want %d", tc.col, got, totalRows-tc.wantNonNil)
			}
			missPlan := &Aggregate{
				Input: &Scan{Filter: IsMissing(callExpr)},
				Aggs:  []Agg{{Name: "n", Func: Count}},
			}
			missRes, err := Run(context.Background(), snap, missPlan, Options{Workers: 1})
			if err != nil {
				t.Fatal(err)
			}
			if got := missRes.Row(0, nil)[0].Int; got != 0 {
				t.Fatalf("IsMissing(%s): got %d, want 0", tc.col, got)
			}
		})
	}
}

type bytesWriter struct{ buf []byte }

func (w *bytesWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)

	return len(p), nil
}

func TestLoneDictionaryConstAndOverEntriesO1(t *testing.T) {
	t.Parallel()
	w := makeTestWorker(4)
	defer w.release()

	// Const string column with n == 1 must be accepted by loneDictionary.
	constCol := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    1,
		Offsets: []uint32{0, 5},
		Data:    []byte("hello"),
	}
	arg := operand{dense: true}
	arg.cols[vec.KindString] = constCol
	lit := operand{dense: true, computed: true}
	lit.cols[vec.KindString] = &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    1,
		Offsets: []uint32{0, 5},
		Data:    []byte("hello"),
	}
	e := &sexpr{
		op:     OpEq,
		strict: true,
		slot:   0,
		args:   []*sexpr{{op: OpColumn}, {op: OpLiteral}},
	}
	if got := loneDictionary(e, []operand{arg, lit}, 1); got != 0 {
		t.Fatalf("loneDictionary(Const, n=1) = %d, want 0", got)
	}
	if got := loneDictionary(e, []operand{arg, lit}, 100); got != 0 {
		t.Fatalf("loneDictionary(Const, n=100) = %d, want 0", got)
	}

	// overEntries on Const returning Bool must yield vec.Const Bool in O(1).
	out, err := w.overEntries(e, []operand{arg, lit}, 0, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	bc := out.cols[vec.KindBool]
	if bc == nil || bc.Layout != vec.Const || !bc.Bool(0) {
		t.Fatalf("overEntries(Const Eq) = %+v, want Const true", bc)
	}

	// overEntries on Const returning Int (e.g. strict length) must yield vec.Const Int.
	var lenCalls int
	eLen := &sexpr{
		op:     OpFunc,
		strict: true,
		slot:   1,
		fn:     0,
		args:   []*sexpr{{op: OpColumn}},
		newFunc: func() Func {
			return func(args []Value, b []byte) (Value, []byte) {
				lenCalls++

				return Value{Kind: vec.KindInt, Int: int64(len(args[0].Bytes))}, b
			}
		},
	}
	w.q.funcs = 2
	constBig := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Const,
		Rows:    500,
		Offsets: []uint32{0, 5},
		Data:    []byte("hello"),
	}
	argBig := operand{dense: false}
	argBig.cols[vec.KindString] = constBig
	outInt, err := w.overEntries(eLen, []operand{argBig}, 0, 500, nil)
	if err != nil {
		t.Fatal(err)
	}
	ic := outInt.cols[vec.KindInt]
	if ic == nil || ic.Layout != vec.Const || ic.Int(0) != 5 || lenCalls != 1 {
		t.Fatalf("overEntries(Const Int) = %+v calls=%d, want Const 5 with 1 call", ic, lenCalls)
	}

	// overEntries on Dict where all entries return null yields empty in O(1).
	eNull := &sexpr{
		op:     OpFunc,
		strict: true,
		slot:   2,
		fn:     1,
		args:   []*sexpr{{op: OpColumn}},
		newFunc: func() Func {
			return func(_ []Value, b []byte) (Value, []byte) {
				return Value{Kind: vec.KindNull}, b
			}
		},
	}
	dictCol := &vec.Column{
		Kind:    vec.KindString,
		Layout:  vec.Dict,
		Rows:    100,
		Offsets: []uint32{0, 1, 2},
		Data:    []byte("ab"),
		Codes8:  make([]uint8, 100),
	}
	argDict := operand{dense: false}
	argDict.cols[vec.KindString] = dictCol
	outEmpty, err := w.overEntries(eNull, []operand{argDict}, 0, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !outEmpty.empty() || !outEmpty.computed {
		t.Fatalf("overEntries(all-null Dict) = %+v, want empty computed operand", outEmpty)
	}
}
