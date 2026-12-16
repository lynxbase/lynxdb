package ppl

import "testing"

func TestCompileCondition(t *testing.T) {
	for _, src := range []string{"", "1", "card", "a =", "a=1 | head 1", "unknown_fn(a)=0", "exists [source=x]", "a in [source=x | fields a]", "a = [source=x | fields a]"} {
		if _, err := CompileCondition(src); err == nil {
			t.Errorf("accepted %q", src)
		}
	}
	for _, src := range []string{"card != '1'", "not (a=1)", "a not in (2,3)", "team like 'a%'"} {
		if _, err := CompileCondition(src); err != nil {
			t.Errorf("%q: %v", src, err)
		}
	}
}
