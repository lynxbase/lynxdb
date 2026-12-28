package exec

import (
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestCompareNumbersTransitive(t *testing.T) {
	t.Parallel()
	vals := []Value{
		{Kind: vec.KindFloat, Float: math.Inf(-1)},
		{Kind: vec.KindFloat, Float: math.Nextafter(-9223372036854775808.0, math.Inf(-1))},
		{Kind: vec.KindInt, Int: math.MinInt64},
		{Kind: vec.KindFloat, Float: -9223372036854775808.0},
		{Kind: vec.KindInt, Int: math.MinInt64 + 1},
		{Kind: vec.KindInt, Int: -(1 << 53) - 1},
		{Kind: vec.KindInt, Int: -(1 << 53)},
		{Kind: vec.KindFloat, Float: -float64(1 << 53)},
		{Kind: vec.KindFloat, Float: -0.5},
		{Kind: vec.KindFloat, Float: math.Copysign(0, -1)},
		{Kind: vec.KindInt, Int: 0},
		{Kind: vec.KindFloat, Float: 0.0},
		{Kind: vec.KindFloat, Float: 0.5},
		{Kind: vec.KindInt, Int: 1 << 53},
		{Kind: vec.KindFloat, Float: float64(1 << 53)},
		{Kind: vec.KindInt, Int: (1 << 53) + 1},
		{Kind: vec.KindInt, Int: (1 << 53) + 2},
		{Kind: vec.KindFloat, Float: float64((1 << 53) + 2)},
		{Kind: vec.KindInt, Int: math.MaxInt64 - 1},
		{Kind: vec.KindInt, Int: math.MaxInt64},
		{Kind: vec.KindFloat, Float: 9223372036854775808.0},
		{Kind: vec.KindFloat, Float: math.Inf(1)},
		{Kind: vec.KindFloat, Float: math.NaN()},
	}

	// Verify antisymmetry and transitivity across all triples.
	for i, a := range vals {
		if c := compareNumbers(a, a); c != 0 {
			t.Fatalf("compareNumbers(vals[%d], vals[%d]) = %d, want 0", i, i, c)
		}
		for j, b := range vals {
			ab := compareNumbers(a, b)
			ba := compareNumbers(b, a)
			if ab != -ba {
				t.Fatalf("antisymmetry violated for (%d,%d): %d vs %d", i, j, ab, ba)
			}
			for k, c := range vals {
				bc := compareNumbers(b, c)
				ac := compareNumbers(a, c)
				if ab <= 0 && bc <= 0 && ac > 0 {
					t.Fatalf("transitivity violated for (%d,%d,%d): %d, %d, %d", i, j, k, ab, bc, ac)
				}
				if ab == 0 && bc == 0 && ac != 0 {
					t.Fatalf("equivalence transitivity violated for (%d,%d,%d)", i, j, k)
				}
			}
		}
	}

	// Specifically check the N11 witness: 2^53 == 2^53.0 < 2^53+1.
	int53 := Value{Kind: vec.KindInt, Int: 9007199254740992}
	flt53 := Value{Kind: vec.KindFloat, Float: 9007199254740992.0}
	int53p1 := Value{Kind: vec.KindInt, Int: 9007199254740993}
	if compareNumbers(int53, flt53) != 0 {
		t.Fatalf("expected 2^53 == 2^53.0")
	}
	if compareNumbers(flt53, int53p1) >= 0 {
		t.Fatalf("expected 2^53.0 < 2^53+1")
	}
	if c, ok := compareScalar(int53p1, flt53); !ok || c <= 0 {
		t.Fatalf("compareScalar(2^53+1, 2^53.0) = (%d, %v), want (>0, true)", c, ok)
	}
}

func TestNumberSetMinInt64Float(t *testing.T) {
	t.Parallel()
	minFloat := Value{Kind: vec.KindFloat, Float: -9223372036854775808.0}
	minInt := Value{Kind: vec.KindInt, Int: math.MinInt64}

	kf, ok := KeyOf(minFloat)
	if !ok {
		t.Fatalf("KeyOf(-2^63 float) failed")
	}
	ki, ok := KeyOf(minInt)
	if !ok {
		t.Fatalf("KeyOf(MinInt64) failed")
	}
	if kf != ki {
		t.Fatalf("KeyOf(-2^63 float) = %+v, want %+v", kf, ki)
	}

	ns := NewNumberSet()
	ns.Add(minFloat)
	if !ns.HasInt(math.MinInt64) {
		t.Fatalf("NumberSet with -2^63.0 should match MinInt64")
	}
	if !ns.HasFloat(-9223372036854775808.0) {
		t.Fatalf("NumberSet with -2^63.0 should match -2^63.0")
	}

	ns2 := NewNumberSet()
	ns2.Add(minInt)
	if !ns2.HasFloat(-9223372036854775808.0) {
		t.Fatalf("NumberSet with MinInt64 should match -2^63.0")
	}
}

func TestPredFloatFromIntExact(t *testing.T) {
	t.Parallel()
	ints := []int64{
		math.MinInt64,
		math.MinInt64 + 1,
		-(1 << 53) - 1,
		-(1 << 53),
		0,
		1 << 53,
		(1 << 53) + 1,
		(1 << 53) + 3,
		math.MaxInt64 - 1,
		math.MaxInt64,
	}
	floats := []float64{
		math.Inf(-1),
		math.Nextafter(-9223372036854775808.0, math.Inf(-1)),
		-9223372036854775808.0,
		math.Nextafter(-9223372036854775808.0, 0),
		-float64((1 << 53) + 2),
		-float64(1 << 53),
		0.0,
		float64(1 << 53),
		float64((1 << 53) + 2),
		float64((1 << 53) + 4),
		math.Nextafter(9223372036854775808.0, 0),
		9223372036854775808.0,
		math.Inf(1),
	}
	ops := []Op{OpEq, OpNe, OpLt, OpLe, OpGt, OpGe}
	for _, v := range ints {
		for _, op := range ops {
			p := &pred{kind: predNum, op: op, onFloat: true}
			p.floatFromInt(op, v)
			for _, f := range floats {
				got := p.onFloat && compareFloat(p.op, f, p.f)
				cmp := -compareIntFloat(v, f) // compare(f, v)
				var want bool
				switch op {
				case OpEq:
					want = cmp == 0
				case OpNe:
					want = cmp != 0
				case OpLt:
					want = cmp < 0
				case OpLe:
					want = cmp <= 0
				case OpGt:
					want = cmp > 0
				case OpGe:
					want = cmp >= 0
				}
				if got != want {
					t.Fatalf("v=%d op=%v f=%g: pred(onFloat=%v op=%v f=%g) gave %v, want %v",
						v, op, f, p.onFloat, p.op, p.f, got, want)
				}
			}
		}
	}
}

type testRow map[string]Value

func (r testRow) Field(path string) Value { return r[path] }
func (r testRow) Values(fn func(Value) bool) {
	for _, v := range r {
		if !fn(v) {
			return
		}
	}
}

func TestUnaryNegPreservesNegativeZero(t *testing.T) {
	t.Parallel()
	// Constant evaluation
	v, ok := EvalConst(Neg(Float(0.0)))
	if !ok || v.Kind != vec.KindFloat || v.Float != 0 || !math.Signbit(v.Float) {
		t.Fatalf("EvalConst(Neg(0.0)) = (%+v, %v), want -0.0", v, ok)
	}
	v, ok = EvalConst(Neg(Float(math.Copysign(0, -1))))
	if !ok || v.Kind != vec.KindFloat || v.Float != 0 || math.Signbit(v.Float) {
		t.Fatalf("EvalConst(Neg(-0.0)) = (%+v, %v), want +0.0", v, ok)
	}
	v, ok = EvalConst(Neg(Int(42)))
	if !ok || v.Kind != vec.KindInt || v.Int != -42 {
		t.Fatalf("EvalConst(Neg(42)) = (%+v, %v), want -42", v, ok)
	}

	// Row evaluation
	re := NewRowExpr(Neg(Col("x", KindAny)))
	rowVal := re.Value(testRow{"x": {Kind: vec.KindFloat, Float: 0.0}})
	if rowVal.Kind != vec.KindFloat || rowVal.Float != 0 || !math.Signbit(rowVal.Float) {
		t.Fatalf("RowExpr(Neg(0.0)) = %+v, want -0.0", rowVal)
	}
}

func TestPerGroupIntPrecisionInMixedAggregate(t *testing.T) {
	t.Parallel()
	acc, err := NewAccumulator([]RowAgg{
		{Func: Max},
		{Func: Min},
		{Func: Sum},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer acc.Release()

	const bigInt int64 = 9007199254740993 // 2^53 + 1
	// Group 0 has only int64; group 1 has a float64.
	acc.Add(0, []Value{{Kind: vec.KindInt, Int: bigInt}, {Kind: vec.KindInt, Int: bigInt}, {Kind: vec.KindInt, Int: bigInt}}, 1)
	acc.Add(1, []Value{{Kind: vec.KindFloat, Float: 0.5}, {Kind: vec.KindFloat, Float: 0.5}, {Kind: vec.KindFloat, Float: 0.5}}, 2)

	got0 := acc.Result(0, nil)
	for i, name := range []string{"max", "min", "sum"} {
		if got0[i].Kind != vec.KindInt || got0[i].Int != bigInt {
			t.Fatalf("group 0 %s = %+v, want KindInt(%d)", name, got0[i], bigInt)
		}
	}
	got1 := acc.Result(1, nil)
	for i, name := range []string{"max", "min", "sum"} {
		if got1[i].Kind != vec.KindFloat || got1[i].Float != 0.5 {
			t.Fatalf("group 1 %s = %+v, want KindFloat(0.5)", name, got1[i])
		}
	}

	// Single group mixing an unrepresentable int64 (>2^53) and a float64 keeps exact int64 MAX/MIN.
	acc.Add(2, []Value{{Kind: vec.KindInt, Int: bigInt}, {Kind: vec.KindInt, Int: -bigInt}, {Kind: vec.KindInt, Int: 1}}, 3)
	acc.Add(2, []Value{{Kind: vec.KindFloat, Float: 0.5}, {Kind: vec.KindFloat, Float: 0.5}, {Kind: vec.KindFloat, Float: 0.5}}, 4)
	got2 := acc.Result(2, nil)
	if got2[0].Kind != vec.KindInt || got2[0].Int != bigInt {
		t.Fatalf("single mixed group max = %+v, want KindInt(%d)", got2[0], bigInt)
	}
	if got2[1].Kind != vec.KindInt || got2[1].Int != -bigInt {
		t.Fatalf("single mixed group min = %+v, want KindInt(%d)", got2[1], -bigInt)
	}
}
