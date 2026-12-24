package irplan

import (
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// inSet translates an ir.InSet into columnar OpInSet / OpInNum filters in
// two-valued scan contexts, or falls back to ValueSet.Holds / HoldsKey in
// three-valued, scalar, or mixed-type contexts.
func (t *translator) inSet(x ir.Expr, set ir.ValueSet, not bool, mode ir.InSetMode, twoValued bool) (*exec.Expr, error) {
	vs, ok := set.(*exec.ValueSet)
	if !ok || vs == nil {
		return nil, unsupported("value set")
	}
	if mode == ir.InSetSQL {
		if vs.IsEmpty() {
			return exec.Bool(not), nil
		}
	} else if vs.Len() == 0 && !(mode == ir.InSetKey && vs.HasNaN()) {
		return exec.Bool(not), nil
	}
	arg, err := t.expr(x)
	if err != nil {
		return nil, err
	}

	switch mode {
	case ir.InSetExists:
		if twoValued && arg.Op == exec.OpColumn {
			if !vs.HasNumber() && !vs.HasBool() && !vs.HasOther() {
				var strIn *exec.Expr
				if vs.HasStrings() {
					strIn = exec.InSet(arg, vs)
				}
				pos := exec.StringInFilter(arg, strIn, vs.NumericTexts())
				if not {
					return exec.Not(pos), nil
				}

				return pos, nil
			}
		}
		call := exec.Call(func() exec.Func {
			return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
				is, _ := vs.Holds(args[0])

				return exec.Value{Kind: vec.KindBool, Bool: is != not}, buf
			}
		}, arg)
		call.Kind = vec.KindBool

		return call, nil

	case ir.InSetKey:
		if twoValued && arg.Op == exec.OpColumn {
			if vs.HasStrings() && !vs.HasNumber() && !vs.HasBool() && !vs.HasOther() && !vs.HasNaN() {
				pos := exec.InSet(arg, vs)
				if not {
					return exec.Not(pos), nil
				}

				return pos, nil
			}
			if vs.HasNumber() && !vs.HasStrings() && !vs.HasBool() && !vs.HasOther() && !vs.HasNaN() {
				pos := exec.InNum(arg, vs.Numbers())
				if not {
					return exec.Not(pos), nil
				}

				return pos, nil
			}
		}
		call := exec.Call(func() exec.Func {
			return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
				return exec.Value{Kind: vec.KindBool, Bool: vs.HoldsKey(args[0]) != not}, buf
			}
		}, arg)
		call.Kind = vec.KindBool

		return call, nil
	}

	if arg.Op == exec.OpColumn {
		if !not {
			if !vs.HasNumber() && !vs.HasBool() && !vs.HasOther() {
				if !vs.HasNull() && vs.NumericTexts().Empty() && vs.HasStrings() {
					return exec.InSet(arg, vs), nil
				}
				if twoValued {
					var strIn *exec.Expr
					if vs.HasStrings() {
						strIn = exec.InSet(arg, vs)
					}
					if strIn == nil && vs.NumericTexts().Empty() {
						return exec.Bool(false), nil
					}

					return exec.StringInFilter(arg, strIn, vs.NumericTexts()), nil
				}
			}
		} else if twoValued {
			if vs.HasNull() || vs.HasOther() {
				return exec.Bool(false), nil
			}
			if !vs.HasNumber() && !vs.HasBool() {
				return exec.StringNotInFilter(arg, exec.NotInSet(arg, vs), vs.NumericTexts(), vs.HasNonNumericText()), nil
			}
		}
	}

	call := exec.Call(func() exec.Func {
		return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
			is, known := vs.Holds(args[0])
			if !known {
				return exec.Value{Kind: vec.KindNull}, buf
			}

			return exec.Value{Kind: vec.KindBool, Bool: is != not}, buf
		}
	}, arg)
	call.Strict = true

	return call, nil
}
