package irplan

import (
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// inSet translates an ir.InSet into columnar OpInSet (plus OpInNum side checks
// when numeric-looking string keys are present) in two-valued scan filters, or
// falls back to ValueSet.Holds in three-valued/scalar/mixed-type contexts.
func (t *translator) inSet(x ir.Expr, set ir.ValueSet, not, twoValued bool) (*exec.Expr, error) {
	vs, ok := set.(*exec.ValueSet)
	if !ok || vs == nil {
		return nil, unsupported("value set")
	}
	if vs.IsEmpty() {
		return exec.Bool(not), nil
	}
	arg, err := t.expr(x)
	if err != nil {
		return nil, err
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
