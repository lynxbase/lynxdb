package irplan

import (
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// listedComparisons is the most constants of a test for membership that
// become one comparison each; a longer list is looked up in sets.
const listedComparisons = 16

// listed holds the constants of a test for membership as sets, which give
// what the comparisons of a value with each would: a number equals the
// numbers and the strings that hold it, a string equals its bytes and,
// when it holds a number, the numbers equal to that.
type listed struct {
	strs    map[string]struct{}
	numbers map[exec.NumberKey]struct{}
	// texts holds the numbers that strings of the list hold.
	texts *exec.NumberSet
	bools [2]bool
	// What a value compares with as unknown: a null, a string that holds
	// no number, a number, a boolean, an array or an object.
	null, text, number, string, boolean, other bool
}

// inList returns the test of x for membership among the literals of list,
// or nil for a list that is short or holds more than literals.
func (t *translator) inList(x ir.Expr, list []ir.Expr, not, twoValued bool) (res *exec.Expr, err error) {
	if len(list) <= listedComparisons {
		return nil, nil
	}
	var before int64
	if t.acct != nil {
		before = t.acct.Held()
		defer func() {
			if err != nil || res == nil {
				_ = t.acct.Set(before)
			}
		}()
	}
	l := &listed{}
	for i, e := range list {
		if i&4095 == 0 && t.ctx != nil {
			if err := t.ctx.Err(); err != nil {
				return nil, err
			}
		}
		lit, ok := e.(*ir.Literal)
		if !ok {
			return nil, nil
		}
		if s, ok := lit.V.(string); ok {
			if l.strs == nil {
				if t.acct != nil {
					if err := t.acct.ReserveNow(int64(len(list)) * 32); err != nil {
						return nil, err
					}
				}
				l.strs = make(map[string]struct{}, len(list))
			}
			if _, dup := l.strs[s]; !dup {
				l.strs[s] = struct{}{}
				if t.acct != nil {
					if err := t.acct.Add(int64(len(s))); err != nil {
						return nil, err
					}
				}
			}
			l.string = true
			if l.texts == nil {
				if n, ok := exec.NumberTextString(s); ok {
					l.texts = exec.NewNumberSet()
					l.texts.Add(n)
					if t.acct != nil {
						if err := t.acct.Add(32); err != nil {
							return nil, err
						}
					}
				} else {
					l.text = true
				}
			} else {
				prev := l.texts.Len()
				if !l.texts.AddString(s) {
					l.text = true
				} else if t.acct != nil && l.texts.Len() > prev {
					if err := t.acct.Add(32); err != nil {
						return nil, err
					}
				}
			}

			continue
		}
		c, err := literal(lit)
		if err != nil {
			return nil, nil
		}
		switch v := c.Value; v.Kind {
		case vec.KindNull, exec.KindAny:
			l.null = true
		case vec.KindBool:
			l.bools[btoi(v.Bool)], l.boolean = true, true
		case vec.KindInt, vec.KindFloat:
			if k, ok := exec.KeyOf(v); ok {
				if l.numbers == nil {
					if t.acct != nil {
						if err := t.acct.ReserveNow(int64(len(list)) * 32); err != nil {
							return nil, err
						}
					}
					l.numbers = make(map[exec.NumberKey]struct{}, len(list))
				}
				l.numbers[k] = struct{}{}
			} else {
				// NaN compares as unknown against every value.
				l.null = true
			}
			l.number = true
		default:
			l.other = true
		}
	}
	if t.acct != nil {
		if err := t.acct.Flush(); err != nil {
			return nil, err
		}
	}
	arg, err := t.expr(x)
	if err != nil {
		return nil, err
	}
	// A list of strings without numbers, booleans or nulls stays on OpIn. When
	// no string parses as a number, OpIn is exact in both two-valued and
	// three-valued contexts. When some strings parse as numbers, a two-valued
	// scan filter splits onto OpIn plus numeric checks on KindInt/KindFloat so
	// string-only blocks settle the numeric branches in O(1) via decide.
	if !not && arg.Op == exec.OpColumn && l.string && !l.number && !l.boolean && !l.null && !l.other {
		if l.texts.Empty() {
			if l.text {
				return exec.In(arg, l.strs), nil
			}
		} else if twoValued {
			return exec.StringInFilter(arg, exec.In(arg, l.strs), l.texts), nil
		}
	}

	call := exec.Call(func() exec.Func {
		return func(args []exec.Value, buf []byte) (exec.Value, []byte) {
			is, known := l.holds(args[0])
			if !known {
				return exec.Value{Kind: vec.KindNull}, buf
			}

			return exec.Value{Kind: vec.KindBool, Bool: is != not}, buf
		}
	}, arg)
	call.Strict = true

	return call, nil
}

func btoi(b bool) int {
	if b {
		return 1
	}

	return 0
}

// holds reports whether the list holds v, and false for known where the
// outcome is unknown: no constant equals v and one compares with it as
// unknown.
func (l *listed) holds(v exec.Value) (is, known bool) {
	unknown := l.null || l.other
	switch v.Kind {
	case vec.KindInt, vec.KindFloat:
		k, ok := exec.KeyOf(v)
		if !ok {
			return false, false
		}
		if _, hit := l.numbers[k]; hit {
			return true, true
		}
		if l.texts.HasValue(v) {
			return true, true
		}
		unknown = unknown || l.text || l.boolean
	case vec.KindString:
		if _, hit := l.strs[string(v.Bytes)]; hit {
			return true, true
		}
		if l.number {
			n, number := exec.NumberText(v.Bytes)
			if k, ok := exec.KeyOf(n); number && ok {
				if _, hit := l.numbers[k]; hit {
					return true, true
				}
			}
			unknown = unknown || !number
		}
		unknown = unknown || l.boolean
	case vec.KindBool:
		if l.bools[btoi(v.Bool)] {
			return true, true
		}
		unknown = unknown || l.number || l.string
	default:
		return false, false
	}

	return false, !unknown
}
