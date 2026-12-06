package irplan

import (
	"fmt"
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// oneField is a row of the field x.
type oneField exec.Value

func (r oneField) Field(path string) exec.Value {
	if path == "x" {
		return exec.Value(r)
	}

	return exec.Value{}
}

func (r oneField) Values(fn func(exec.Value) bool) { fn(exec.Value(r)) }

// TestListsAsSets requires a long list of constants to give what the
// comparisons with each of them give.
func TestListsAsSets(t *testing.T) {
	lits := map[string][]ir.Expr{
		"numbers": {ir.IntLit(1), ir.IntLit(2), ir.FloatLit(2.5), ir.IntLit(10)},
		"texts":   {ir.StringLit("10"), ir.StringLit(" 7"), ir.StringLit("abc"), ir.StringLit("2.5")},
		"mixed":   {ir.IntLit(1), ir.StringLit("x"), ir.BoolLit(true), ir.StringLit("10")},
		"nulls":   {ir.IntLit(1), ir.NullLit()},
		"bools":   {ir.BoolLit(false)},
		"strings": {ir.StringLit("abc"), ir.StringLit("x"), ir.StringLit("déf"), ir.StringLit("y z")},
	}
	values := []exec.Value{
		{}, {Kind: vec.KindNull}, {Kind: vec.KindInt, Int: 1}, {Kind: vec.KindInt, Int: 10}, {Kind: vec.KindInt, Int: 7},
		{Kind: vec.KindFloat, Float: 2.5}, {Kind: vec.KindFloat, Float: 10}, {Kind: vec.KindBool, Bool: true}, {Kind: vec.KindBool},
		{Kind: vec.KindString, Bytes: []byte("10")}, {Kind: vec.KindString, Bytes: []byte("10.0")}, {Kind: vec.KindString, Bytes: []byte("abc")},
		{Kind: vec.KindString, Bytes: []byte("x")}, {Kind: vec.KindString, Bytes: []byte("1")}, {Kind: vec.KindString, Bytes: []byte(" 2.5 ")},
		{Kind: vec.KindVariant, Bytes: []byte{0}},
	}
	x := &ir.FieldRef{Name: "x", T: ir.Any}
	for name, some := range lits {
		// Enough constants for a set, the same ones repeated.
		var list []ir.Expr
		for len(list) <= listedComparisons {
			list = append(list, some...)
		}
		for _, not := range []bool{false, true} {
			tr := newTranslator(Options{})
			set, err := tr.inList(x, list, not, false)
			if err != nil || set == nil {
				t.Fatalf("%s: %v", name, err)
			}
			// Only strings that hold no number become a list the scan can
			// look up in the token filters.
			if want := name == "strings" && !not; (set.Op == exec.OpIn) != want {
				t.Errorf("%s, not %v: list as %v", name, not, set.Op)
			}
			op := ir.OpEq
			if not {
				op = ir.OpNe
			}
			var each []*exec.Expr
			for _, lit := range list {
				e, err := tr.operations(&ir.Binary{Op: op, L: x, R: lit, T: ir.Bool})
				if err != nil {
					t.Fatal(err)
				}
				each = append(each, e)
			}
			compared := exec.Or(each...)
			if not {
				compared = exec.And(each...)
			}
			setRow, compareRow := exec.NewRowExpr(set), exec.NewRowExpr(compared)
			for _, v := range values {
				got, want := setRow.Value(oneField(v)), compareRow.Value(oneField(v))
				if fmt.Sprint(got.Kind, got.Bool) != fmt.Sprint(want.Kind, want.Bool) {
					t.Errorf("%s, not %v, x = %v %q: set %v %v, comparisons %v %v", name, not, v.Kind, v.Bytes, got.Kind, got.Bool, want.Kind, want.Bool)
				}
			}
		}
	}
}

func TestStringInListTwoValuedSplitAndEdgeCases(t *testing.T) {
	x := &ir.FieldRef{Name: "x", T: ir.Any}
	padStrings := func(base ...string) []ir.Expr {
		out := make([]ir.Expr, 0, max(len(base), listedComparisons+2))
		for _, s := range base {
			out = append(out, ir.StringLit(s))
		}
		for i := 0; len(out) <= listedComparisons; i++ {
			out = append(out, ir.StringLit(fmt.Sprintf("plain-%02d", i)))
		}

		return out
	}

	// Out-of-range scientific notation ("12e308") does not parse as a finite
	// number, so the list stays plain OpIn even in 2-valued mode.
	tr := newTranslator(Options{})
	outOfRange := padStrings("12e308", "abc")
	expr, err := tr.inList(x, outOfRange, false, true)
	if err != nil || expr == nil || expr.Op != exec.OpIn {
		t.Fatalf("12e308 list: got op=%v err=%v, want OpIn", expr, err)
	}

	// Numeric-looking strings in 2-valued filter context emit Or(OpIn, OpInNum...)
	// without OpFunc, while 3-valued context stays on OpFunc.
	numericStrs := padStrings(
		"123", "0123", "1e3", "1E3", "12e308", "1e308",
		"-42", "-0.0", "2.5", " 7 ", "12345678901234567890123456789012",
	)
	twoVal, err := tr.inList(x, numericStrs, false, true)
	if err != nil || twoVal == nil || twoVal.Op != exec.OpOr {
		t.Fatalf("2-valued numeric string list: got op=%v err=%v, want OpOr", twoVal, err)
	}
	hasIn, hasInt, hasFloat := false, false, false
	for _, a := range twoVal.Args {
		switch a.Op {
		case exec.OpIn:
			hasIn = true
		case exec.OpInNum:
			switch a.Args[0].Kind {
			case vec.KindInt:
				hasInt = true
			case vec.KindFloat:
				hasFloat = true
			default:
				t.Fatalf("unexpected OpInNum kind %v", a.Args[0].Kind)
			}
		default:
			t.Fatalf("unexpected branch op %v in 2-valued split", a.Op)
		}
	}
	if !hasIn || !hasInt || !hasFloat {
		t.Fatalf("2-valued split branches: in=%v int=%v float=%v, want all true", hasIn, hasInt, hasFloat)
	}

	// 3-valued scalar context must remain on OpFunc so string misses stay false
	// (not null) and int misses stay null.
	threeVal, err := tr.inList(x, numericStrs, false, false)
	if err != nil || threeVal == nil || threeVal.Op != exec.OpFunc {
		t.Fatalf("3-valued numeric string list: got op=%v err=%v, want OpFunc", threeVal, err)
	}

	// NOT IN must stay on OpFunc even in 2-valued context.
	negated, err := tr.inList(x, numericStrs, true, true)
	if err != nil || negated == nil || negated.Op != exec.OpFunc {
		t.Fatalf("NOT IN numeric string list: got op=%v err=%v, want OpFunc", negated, err)
	}

	// A 32-digit all-digit TraceId parses only as a float >= 2^63, so only
	// KindString + KindFloat branches are emitted (no KindInt branch).
	traceList := padStrings("12345678901234567890123456789012")
	traceExpr, err := tr.inList(x, traceList, false, true)
	if err != nil || traceExpr == nil || traceExpr.Op != exec.OpOr || len(traceExpr.Args) != 2 {
		t.Fatalf("32-digit trace list: got %v (args=%d) err=%v, want 2-arg OpOr", traceExpr, len(traceExpr.Args), err)
	}

	// All-numeric string list (no plain strings at all) also stays columnar in
	// 2-valued context.
	allNum := make([]ir.Expr, 20)
	for i := range allNum {
		allNum[i] = ir.StringLit(fmt.Sprintf("%d", i+1))
	}
	allNumExpr, err := tr.inList(x, allNum, false, true)
	if err != nil || allNumExpr == nil || allNumExpr.Op != exec.OpOr {
		t.Fatalf("all-numeric string list: got %v err=%v, want OpOr", allNumExpr, err)
	}

	// Verify 2-valued truth of twoVal matches 3-valued truth of threeVal for
	// every scalar value kind, including NaN, -0.0, leading zeros, sci-notation.
	values := []exec.Value{
		{},
		{Kind: vec.KindNull},
		{Kind: vec.KindBool, Bool: true},
		{Kind: vec.KindBool, Bool: false},
		{Kind: vec.KindInt, Int: 0},
		{Kind: vec.KindInt, Int: 7},
		{Kind: vec.KindInt, Int: 123},
		{Kind: vec.KindInt, Int: 1000},
		{Kind: vec.KindInt, Int: -42},
		{Kind: vec.KindInt, Int: 999},
		{Kind: vec.KindFloat, Float: 0},
		{Kind: vec.KindFloat, Float: math.Copysign(0, -1)},
		{Kind: vec.KindFloat, Float: 2.5},
		{Kind: vec.KindFloat, Float: 1000.0},
		{Kind: vec.KindFloat, Float: 1e308},
		{Kind: vec.KindFloat, Float: 1.2345678901234568e+31},
		{Kind: vec.KindFloat, Float: math.NaN()},
		{Kind: vec.KindFloat, Float: math.Inf(1)},
		{Kind: vec.KindString, Bytes: []byte("123")},
		{Kind: vec.KindString, Bytes: []byte("0123")},
		{Kind: vec.KindString, Bytes: []byte("00123")},
		{Kind: vec.KindString, Bytes: []byte("1000")},
		{Kind: vec.KindString, Bytes: []byte("1e3")},
		{Kind: vec.KindString, Bytes: []byte("12e308")},
		{Kind: vec.KindString, Bytes: []byte("12345678901234567890123456789012")},
		{Kind: vec.KindString, Bytes: []byte("plain-00")},
		{Kind: vec.KindString, Bytes: []byte("absent")},
		{Kind: vec.KindVariant, Bytes: []byte{0}},
	}
	twoRow, threeRow := exec.NewRowExpr(twoVal), exec.NewRowExpr(threeVal)
	for _, v := range values {
		if got, want := twoRow.True(oneField(v)), threeRow.True(oneField(v)); got != want {
			t.Errorf("v=%+v (%q): 2-valued=%v != 3-valued=%v", v, v.Bytes, got, want)
		}
	}

	// Verify 3-valued eval/if inside Plan keeps OpFunc while where below agg
	// uses 2-valued split.
	for _, tc := range []struct {
		name     string
		plan     *ir.Plan
		wantFunc bool
	}{
		{
			name: "where_below_agg",
			plan: &ir.Plan{Root: &ir.Filter{
				Input: &ir.Scan{Sources: []ir.Source{{Name: "t"}}},
				Cond:  &ir.InList{X: x, List: numericStrs},
			}},
			wantFunc: false,
		},
		{
			name: "eval_if_inside_where",
			plan: &ir.Plan{Root: &ir.Filter{
				Input: &ir.Scan{Sources: []ir.Source{{Name: "t"}}},
				Cond: &ir.Binary{
					Op: ir.OpEq,
					L:  &ir.Case{Whens: []ir.When{{Cond: &ir.InList{X: x, List: numericStrs}, Then: ir.IntLit(1)}}, Else: ir.IntLit(0)},
					R:  ir.IntLit(1),
					T:  ir.Bool,
				},
			}},
			wantFunc: true,
		},
	} {
		node, err := Plan(tc.plan, Options{})
		if err != nil {
			t.Fatalf("%s: Plan: %v", tc.name, err)
		}
		var filter *exec.Expr
		for n := node; n != nil; {
			switch cur := n.(type) {
			case *exec.Project:
				n = cur.Input
			case *exec.Scan:
				filter = cur.Filter
				n = nil
			default:
				n = nil
			}
		}
		if hasOp(filter, exec.OpFunc) != tc.wantFunc {
			t.Errorf("%s: hasOp(OpFunc)=%v, want %v", tc.name, hasOp(filter, exec.OpFunc), tc.wantFunc)
		}
	}
}

func hasOp(e *exec.Expr, op exec.Op) bool {
	if e == nil {
		return false
	}
	if e.Op == op {
		return true
	}
	for _, a := range e.Args {
		if hasOp(a, op) {
			return true
		}
	}

	return false
}
