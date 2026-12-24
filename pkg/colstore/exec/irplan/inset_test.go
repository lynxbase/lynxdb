package irplan

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestInSetMatchesComparisons(t *testing.T) {
	sets := map[string][]exec.Value{
		"empty":         nil,
		"hex_only":      {{Kind: vec.KindString, Bytes: []byte("0123456789abcdef0123456789abcdef")}, {Kind: vec.KindString, Bytes: []byte("fedcba9876543210fedcba9876543210")}},
		"hex_with_num":  {{Kind: vec.KindString, Bytes: []byte("0123456789abcdef0123456789abcdef")}, {Kind: vec.KindString, Bytes: []byte("00000000000000000000000000000042")}, {Kind: vec.KindString, Bytes: []byte("00000000000000000000000000001e02")}},
		"num_str_only":  {{Kind: vec.KindString, Bytes: []byte("10")}, {Kind: vec.KindString, Bytes: []byte("2.5")}, {Kind: vec.KindString, Bytes: []byte(" 7 ")}},
		"float_str":     {{Kind: vec.KindString, Bytes: []byte("1.5")}, {Kind: vec.KindString, Bytes: []byte("2.5")}},
		"str_with_null": {{Kind: vec.KindString, Bytes: []byte("abc")}, {Kind: vec.KindNull}},
		"only_null":     {{Kind: vec.KindNull}},
		"numbers":       {{Kind: vec.KindInt, Int: 1}, {Kind: vec.KindFloat, Float: 2.5}, {Kind: vec.KindInt, Int: 10}},
		"numbers_nan":   {{Kind: vec.KindInt, Int: 1}, {Kind: vec.KindFloat, Float: math.NaN()}},
		"mixed":         {{Kind: vec.KindInt, Int: 1}, {Kind: vec.KindString, Bytes: []byte("x")}, {Kind: vec.KindBool, Bool: true}, {Kind: vec.KindString, Bytes: []byte("10")}},
		"bools":         {{Kind: vec.KindBool, Bool: false}},
		"strings":       {{Kind: vec.KindString, Bytes: []byte("abc")}, {Kind: vec.KindString, Bytes: []byte("")}, {Kind: vec.KindString, Bytes: []byte("déf")}},
	}
	probes := []exec.Value{
		{}, {Kind: vec.KindNull},
		{Kind: vec.KindInt, Int: 1}, {Kind: vec.KindInt, Int: 10}, {Kind: vec.KindInt, Int: 42}, {Kind: vec.KindInt, Int: 100}, {Kind: vec.KindInt, Int: 7}, {Kind: vec.KindInt, Int: 999},
		{Kind: vec.KindFloat, Float: 1.5}, {Kind: vec.KindFloat, Float: 2.5}, {Kind: vec.KindFloat, Float: 10.0}, {Kind: vec.KindFloat, Float: 42.0}, {Kind: vec.KindFloat, Float: 100.0}, {Kind: vec.KindFloat, Float: math.NaN()},
		{Kind: vec.KindBool, Bool: true}, {Kind: vec.KindBool, Bool: false},
		{Kind: vec.KindString, Bytes: []byte("0123456789abcdef0123456789abcdef")},
		{Kind: vec.KindString, Bytes: []byte("0123456789ABCDEF0123456789ABCDEF")},
		{Kind: vec.KindString, Bytes: []byte("00000000000000000000000000000042")},
		{Kind: vec.KindString, Bytes: []byte("00000000000000000000000000001e02")},
		{Kind: vec.KindString, Bytes: []byte("10")}, {Kind: vec.KindString, Bytes: []byte("10.0")}, {Kind: vec.KindString, Bytes: []byte("abc")},
		{Kind: vec.KindString, Bytes: []byte("")}, {Kind: vec.KindString, Bytes: []byte("x")}, {Kind: vec.KindString, Bytes: []byte("1")},
		{Kind: vec.KindString, Bytes: []byte(" 2.5 ")}, {Kind: vec.KindVariant, Bytes: []byte{0}},
	}
	x := &ir.FieldRef{Name: "x", T: ir.Any}
	toLit := func(v exec.Value) *ir.Literal {
		switch v.Kind {
		case vec.KindInt:
			return ir.IntLit(v.Int)
		case vec.KindFloat:
			return ir.FloatLit(v.Float)
		case vec.KindBool:
			return ir.BoolLit(v.Bool)
		case vec.KindString:
			return ir.StringLit(string(v.Bytes))
		default:
			return ir.NullLit()
		}
	}
	for name, vals := range sets {
		vs := exec.NewValueSet(nil, "test")
		for _, v := range vals {
			if err := vs.AddValue(v); err != nil {
				t.Fatalf("%s: AddValue: %v", name, err)
			}
		}
		if err := vs.Freeze(context.Background()); err != nil {
			t.Fatalf("%s: Freeze: %v", name, err)
		}
		defer vs.Release()

		for _, not := range []bool{false, true} {
			for _, twoValued := range []bool{false, true} {
				tr := newTranslator(Options{})
				gotExpr, err := tr.inSet(x, vs, not, ir.InSetSQL, twoValued)
				if err != nil {
					t.Fatalf("%s not=%v tv=%v: %v", name, not, twoValued, err)
				}
				var refExpr *exec.Expr
				if len(vals) == 0 {
					refExpr = exec.Bool(not)
				} else {
					op := ir.OpEq
					if not {
						op = ir.OpNe
					}
					each := make([]*exec.Expr, 0, len(vals))
					for _, v := range vals {
						e, err := tr.operations(&ir.Binary{Op: op, L: x, R: toLit(v), T: ir.Bool})
						if err != nil {
							t.Fatal(err)
						}
						each = append(each, e)
					}
					if not {
						refExpr = exec.And(each...)
					} else {
						refExpr = exec.Or(each...)
					}
				}
				gotRow, refRow := exec.NewRowExpr(gotExpr), exec.NewRowExpr(refExpr)
				for _, p := range probes {
					if twoValued {
						got, want := gotRow.True(oneField(p)), refRow.True(oneField(p))
						if got != want {
							t.Errorf("%s not=%v tv=true probe=(%v %q %v %v): got %v, want %v", name, not, p.Kind, p.Bytes, p.Int, p.Float, got, want)
						}
					} else {
						got, want := gotRow.Value(oneField(p)), refRow.Value(oneField(p))
						if fmt.Sprint(got.Kind, got.Bool) != fmt.Sprint(want.Kind, want.Bool) {
							t.Errorf("%s not=%v tv=false probe=(%v %q %v %v): got (%v %v), want (%v %v)", name, not, p.Kind, p.Bytes, p.Int, p.Float, got.Kind, got.Bool, want.Kind, want.Bool)
						}
					}
				}
			}
		}

		// Also verify InSetExists (two-valued IR =) and InSetKey (exec.AppendKey).
		for _, mode := range []ir.InSetMode{ir.InSetExists, ir.InSetKey} {
			for _, not := range []bool{false, true} {
				for _, twoValued := range []bool{false, true} {
					tr := newTranslator(Options{})
					gotExpr, err := tr.inSet(x, vs, not, mode, twoValued)
					if err != nil {
						t.Fatalf("%s mode=%v not=%v tv=%v: %v", name, mode, not, twoValued, err)
					}
					gotRow := exec.NewRowExpr(gotExpr)
					for _, p := range probes {
						var wantHit bool
						if mode == ir.InSetExists {
							wantHit, _ = vs.Holds(p)
						} else {
							wantHit = vs.HoldsKey(p)
						}
						want := wantHit != not
						if twoValued {
							if got := gotRow.True(oneField(p)); got != want {
								t.Errorf("%s mode=%v not=%v tv=true probe=(%v %q %v %v): got %v, want %v", name, mode, not, p.Kind, p.Bytes, p.Int, p.Float, got, want)
							}
						} else {
							got := gotRow.Value(oneField(p))
							if got.Kind != vec.KindBool || got.Bool != want {
								t.Errorf("%s mode=%v not=%v tv=false probe=(%v %q %v %v): got (%v %v), want (bool %v)", name, mode, not, p.Kind, p.Bytes, p.Int, p.Float, got.Kind, got.Bool, want)
							}
						}
					}
				}
			}
		}
	}
}
