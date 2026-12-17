package exec

import (
	"math"
	"testing"
)

func TestPredFloatsEdgeCases(t *testing.T) {
	t.Parallel()
	posZero := 0.0
	negZero := math.Copysign(0, -1)
	posInf := math.Inf(1)
	negInf := math.Inf(-1)
	nan := math.NaN()

	cases := []struct {
		name  string
		op    Op
		lit   float64
		lo    float64
		hi    float64
		noNaN bool
		want  verdict
	}{
		// NaN literal
		{"lit_nan_eq", OpEq, nan, 1, 2, true, none},
		{"lit_nan_ne", OpNe, nan, 1, 2, true, all},
		{"lit_nan_lt", OpLt, nan, 1, 2, true, none},
		{"lit_nan_le", OpLe, nan, 1, 2, true, none},
		{"lit_nan_gt", OpGt, nan, 1, 2, true, none},
		{"lit_nan_ge", OpGe, nan, 1, 2, true, none},
		{"lit_nan_ne_all_nan", OpNe, nan, posInf, negInf, false, all},

		// All-NaN block (lo > hi)
		{"all_nan_eq", OpEq, 1, posInf, negInf, false, none},
		{"all_nan_ne", OpNe, 1, posInf, negInf, false, all},
		{"all_nan_lt", OpLt, 1, posInf, negInf, false, none},
		{"all_nan_gt", OpGt, 1, posInf, negInf, false, none},

		// Block without flagNoNaN (old parts or mixed NaN+finite): pruning (none)
		// and disjoint != (all) stay exact; NaN-sensitive all/none stay some.
		{"may_nan_gt_none", OpGt, 5, 1, 2, false, none},
		{"may_nan_lt_none", OpLt, 1, 1, 2, false, none},
		{"may_nan_eq_none", OpEq, 3, 1, 2, false, none},
		{"may_nan_ne_all", OpNe, 3, 1, 2, false, all},
		{"may_nan_gt_some", OpGt, 0, 1, 2, false, some},
		{"may_nan_eq_const_range_some", OpEq, 1, 1, 1, false, some},
		{"may_nan_ne_const_range_some", OpNe, 1, 1, 1, false, some},

		// Block with flagNoNaN: full all/none settlement
		{"no_nan_gt_all", OpGt, 0, 1, 2, true, all},
		{"no_nan_ge_all", OpGe, 1, 1, 2, true, all},
		{"no_nan_lt_all", OpLt, 3, 1, 2, true, all},
		{"no_nan_le_all", OpLe, 2, 1, 2, true, all},
		{"no_nan_eq_all", OpEq, 1, 1, 1, true, all},
		{"no_nan_ne_none", OpNe, 1, 1, 1, true, none},

		// -0.0 and +0.0 compare equal under IEEE-754
		{"zero_eq_all", OpEq, posZero, negZero, negZero, true, all},
		{"zero_ne_none", OpNe, negZero, posZero, posZero, true, none},
		{"zero_lt_none", OpLt, posZero, negZero, 1, false, none},
		{"zero_gt_none", OpGt, negZero, -1, posZero, false, none},

		// +-Inf bounds
		{"pos_inf_gt_none", OpGt, posInf, negInf, posInf, true, none},
		{"pos_inf_ge_none", OpGe, posInf, -1, 100, false, none},
		{"pos_inf_lt_all", OpLt, posInf, -1, 100, true, all},
		{"pos_inf_lt_may_nan", OpLt, posInf, -1, 100, false, some},
		{"neg_inf_lt_none", OpLt, negInf, negInf, posInf, true, none},
		{"neg_inf_le_all", OpLe, negInf, negInf, negInf, true, all},
		{"neg_inf_gt_all", OpGt, negInf, 0, 10, true, all},
		{"neg_inf_gt_may_nan", OpGt, negInf, 0, 10, false, some},

		// Corrupt NaN bounds stay conservative
		{"corrupt_nan_lo", OpGt, 5, nan, 2, false, some},
		{"corrupt_nan_hi", OpGt, 5, 1, nan, false, some},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &pred{kind: predNum, op: tc.op, f: tc.lit}
			if got := p.floats(tc.lo, tc.hi, tc.noNaN); got != tc.want {
				t.Fatalf("floats(op=%v, lit=%v, lo=%v, hi=%v, noNaN=%v) = %v, want %v",
					tc.op, tc.lit, tc.lo, tc.hi, tc.noNaN, got, tc.want)
			}
		})
	}
}
