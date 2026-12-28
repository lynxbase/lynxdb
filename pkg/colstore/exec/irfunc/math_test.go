package irfunc

import (
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestRoundFloat64Exact(t *testing.T) {
	t.Parallel()
	cases := []struct {
		x    float64
		d    int64
		want float64
		ok   bool
	}{
		{4503599627370497.0, 0, 4503599627370497.0, true},
		{-4503599627370497.0, 0, -4503599627370497.0, true},
		{math.Nextafter(0.5, 0), 0, 0, true},
		{-math.Nextafter(0.5, 0), 0, 0, true},
		{0.5, 0, 1, true},
		{-0.5, 0, -1, true},
		{1.25, 1, 1.3, true},
		{-1.25, 1, -1.3, true},
		{1234.5, -2, 1200, true},
		{1250.0, -2, 1300, true},
		{4503599627370495.5, 1, 4503599627370495.5, true},
		{1000000000000000.5, 1, 1000000000000000.5, true},
		{1000000000000000.25, 2, 1000000000000000.25, true},
		{0.5, 309, 0.5, true},
		{0.5, 320, 0.5, true},
		{math.SmallestNonzeroFloat64, 320, 0, true},
		{1e10, 300, 1e10, true},
		{1.5, 400, 1.5, true},
		{1.5, -400, 0, true},
		{math.NaN(), 0, 0, false},
		{math.Inf(1), 0, 0, false},
		{math.Inf(-1), 0, 0, false},
	}
	for _, tc := range cases {
		got, ok := roundFloat64(tc.x, tc.d)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Fatalf("roundFloat64(%g, %d) = (%g, %v), want (%g, %v)", tc.x, tc.d, got, ok, tc.want, tc.ok)
		}
	}
}

func TestRoundInt64Exact(t *testing.T) {
	t.Parallel()
	cases := []struct {
		n    int64
		d    int64
		want int64
		ok   bool
	}{
		{100000000000000007, -1, 100000000000000010, true},
		{100000000000000004, -1, 100000000000000000, true},
		{100000000000000005, -1, 100000000000000010, true},
		{-100000000000000007, -1, -100000000000000010, true},
		{-100000000000000005, -1, -100000000000000010, true},
		{9223372036854775800, -1, 9223372036854775800, true},
		{math.MaxInt64, -1, 0, false},
		{math.MinInt64, -1, 0, false},
		{math.MinInt64 + 4, -1, -9223372036854775800, true},
		{4_999_999_999_999_999_999, -19, 0, true},
		{5_000_000_000_000_000_000, -19, 0, false},
		{math.MinInt64, -20, 0, true},
		{math.MaxInt64, math.MinInt64, 0, true},
		{12345, 2, 12345, true},
	}
	for _, tc := range cases {
		got, ok := roundInt64(tc.n, tc.d)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Fatalf("roundInt64(%d, %d) = (%d, %v), want (%d, %v)", tc.n, tc.d, got, ok, tc.want, tc.ok)
		}
	}
}

func TestAbsMinInt64ReturnsNull(t *testing.T) {
	t.Parallel()
	builder, ok := Lookup("abs")
	if !ok {
		t.Fatal("abs not registered")
	}
	mk, err := builder(&ir.Call{Func: ir.MustFunc("abs"), Args: []ir.Expr{ir.IntLit(0)}, T: ir.Int}, Env{})
	if err != nil {
		t.Fatal(err)
	}
	fn := mk()
	if got, _ := fn([]exec.Value{{Kind: vec.KindInt, Int: math.MinInt64}}, nil); got.Kind != vec.KindNull {
		t.Fatalf("abs(MinInt64) = %+v, want null", got)
	}
	if got, _ := fn([]exec.Value{{Kind: vec.KindInt, Int: math.MinInt64 + 1}}, nil); got.Kind != vec.KindInt || got.Int != math.MaxInt64 {
		t.Fatalf("abs(MinInt64+1) = %+v, want MaxInt64", got)
	}
}

func TestGreatestLeastNumericWidening(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"greatest", "least"} {
		builder, ok := Lookup(name)
		if !ok {
			t.Fatalf("%s not registered", name)
		}
		var args []ir.Expr
		var vals []exec.Value
		if name == "greatest" {
			args = []ir.Expr{ir.IntLit(1), ir.FloatLit(0.0)}
			vals = []exec.Value{{Kind: vec.KindInt, Int: 1}, {Kind: vec.KindFloat, Float: 0.0}}
		} else {
			args = []ir.Expr{ir.IntLit(1), ir.FloatLit(2.0)}
			vals = []exec.Value{{Kind: vec.KindInt, Int: 1}, {Kind: vec.KindFloat, Float: 2.0}}
		}
		mk, err := builder(&ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.Float}, Env{})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := mk()(vals, nil)
		if got.Kind != vec.KindFloat || got.Float != 1.0 {
			t.Fatalf("%s(1, float) = %+v, want KindFloat(1.0)", name, got)
		}
	}
}
