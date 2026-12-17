package exec_test

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// someOf returns the filter that holds where at least n of args do, spelled
// as the alternatives that an AtLeast stands for: every choice of n of them.
func someOf(n int, args []*exec.Expr) *exec.Expr {
	switch {
	case n <= 0:
		return exec.Bool(true)
	case n > len(args):
		return exec.Bool(false)
	}
	var any []*exec.Expr
	var choose func(from int, taken []*exec.Expr)
	choose = func(from int, taken []*exec.Expr) {
		if len(taken) == n {
			any = append(any, exec.And(slices.Clone(taken)...))

			return
		}
		for i := from; i < len(args); i++ {
			choose(i+1, append(taken, args[i]))
		}
	}
	choose(0, nil)

	return exec.Or(any...)
}

func TestAtLeastAgreesWithItsAlternatives(t *testing.T) {
	t.Parallel()
	if raceDetector {
		t.Skip("it checks answers, and takes minutes under the race detector")
	}
	r := rand.New(rand.NewSource(41))
	docs := make([][]byte, 32768)
	for i := range docs {
		docs[i] = agreeDoc(r, i)
	}
	w := func(path, word string) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.Word(word).IgnoreCase())
	}
	ph := func(path, s string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Phrase(s, 1)) }
	not := func(e *exec.Expr) *exec.Expr { return exec.Eq(e, exec.Bool(false)) }
	lo := exec.Ge(exec.Time(), exec.Int((1_700_000_000_000_000+20000*1000)*1000))
	sets := [][]*exec.Expr{
		{w("msg", "error"), w("msg", "failed"), w("msg", "beta"), w("msg", "gamma")},
		{w("msg", "error"), w("msg", "alpha"), w("msg", "absent"), w("msg", "span1"), w("msg", "delta")},
		{w("body", "omni"), w("body", "error"), w("body", "the"), w("body", "absent")},
		{w("msg", "error"), w("body", "error"), w("line", "error"), w("tmpl", "error"), w("attrs", "error")},
		{w("line", "error"), w("line", "failed"), w("line", "alpha"), ph("line", "error failed"), not(w("line", "beta"))},
		{w("msg", "error"), lo, exec.Eq(anyOf("kind"), exec.Str("k1")), exec.Not(w("msg", "failed")), ph("msg", "alpha error")},
		{exec.MatchAny(tokenfilter.Word("error").IgnoreCase()), exec.MatchAny(tokenfilter.Word("42").IgnoreCase()), w("msg", "the")},
		{exec.And(w("msg", "error"), w("msg", "failed")), exec.Or(w("msg", "beta"), w("msg", "gamma")), w("msg", "delta"),
			exec.AtLeast(2, w("body", "error"), w("body", "the"), w("body", "failed"))},
		{w("msg", "absent"), w("msg", "missing"), w("msg", "nowhere")},
		{w("body", "omni"), exec.Bool(true), w("msg", "error")},
	}
	for _, st := range []struct {
		name, steps string
		sortKey     []string
		rows        int
	}{{"merged16k", "asasasc", nil, 16384}, {"flushed8k", "asasas", nil, 8192}, {"keyed8k", "asasasc", []string{"kind"}, 8192}} {
		snap := diffStore(t, docs, st.sortKey, st.steps, false, st.rows)
		t.Run(st.name, func(t *testing.T) {
			matched := 0
			for k, args := range sets {
				for n := 0; n <= len(args)+1; n++ {
					f := exec.AtLeast(n, args...)
					rows := sameRows(t, snap, f, someOf(n, args), fmt.Sprintf("at least %d of set %d", n, k))
					if n > 1 && n < len(args) {
						matched += rows
					}
					sameRows(t, snap, exec.Not(f), exec.Not(someOf(n, args)), fmt.Sprintf("not at least %d of set %d", n, k))
					sameRows(t, snap, exec.And(f, w("msg", "alpha")), exec.And(someOf(n, args), w("msg", "alpha")), fmt.Sprintf("alpha and at least %d of set %d", n, k))
				}
			}
			if matched == 0 {
				t.Error("no count of alternatives matched a row")
			}
		})
	}
}

// A count of alternatives passes a row as a filter of rows does, one row
// at a time.
func TestAtLeastTestsRows(t *testing.T) {
	t.Parallel()
	word := func(s string) *exec.Expr {
		return exec.Match(exec.Col("msg", exec.KindAny), tokenfilter.Word(s).IgnoreCase())
	}
	args := []*exec.Expr{word("error"), word("failed"), word("charge"), exec.Eq(exec.Col("n", exec.KindAny), exec.Int(7))}
	for _, c := range []struct {
		msg  string
		n    int64
		want int
	}{
		{"error failed charge", 7, 4},
		{"Error: charge", 1, 2},
		{"failed", 7, 2},
		{"nothing", 0, 0},
	} {
		row := fields{"msg": {Kind: vec.KindString, Bytes: []byte(c.msg)}, "n": {Kind: vec.KindInt, Int: c.n}}
		for n := 0; n <= len(args)+1; n++ {
			x := exec.NewRowExpr(exec.AtLeast(n, args...))
			if got := x.True(row); got != (c.want >= n) {
				t.Errorf("at least %d of %q, %d: %v", n, c.msg, c.n, got)
			}
			if v := x.Value(row); v.Kind != vec.KindBool || v.Bool != (c.want >= n) {
				t.Errorf("at least %d of %q, %d as a value: %+v", n, c.msg, c.n, v)
			}
		}
	}
}

// fields is a row of a few named values.
type fields map[string]exec.Value

func (f fields) Field(name string) exec.Value { return f[name] }

func (f fields) Values(fn func(exec.Value) bool) {
	for _, v := range f {
		if !fn(v) {
			return
		}
	}
}
