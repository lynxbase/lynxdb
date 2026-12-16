package exec_test

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// sameRows fails when two filters give other rows of snap, as a count, as
// the rows themselves and as the newest of them.
func sameRows(t *testing.T, snap *colstore.Snapshot, got, want *exec.Expr, label string) int {
	t.Helper()
	plans := func(f *exec.Expr) []exec.Node {
		ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}

		return []exec.Node{
			&exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}},
			ids,
			&exec.Sort{Input: ids, By: []exec.Order{{Column: "ts", Desc: true}}, Limit: 25},
		}
	}
	a, b := plans(got), plans(want)
	rows := 0
	for i := range a {
		ra, rb := agreeRun(t, snap, a[i], false, 3), agreeRun(t, snap, b[i], false, 3)
		ga, gb := resultRows(ra), resultRows(rb)
		if i == 1 {
			slices.Sort(ga)
			slices.Sort(gb)
			rows = len(ga)
		}
		if !slices.Equal(ga, gb) {
			t.Errorf("%s, plan %d: %d rows %s, want %d rows %s", label, i, len(ga), head(ga), len(gb), head(gb))
		}
	}

	return rows
}

// The tests of one token, wildcards, expressions and words within a few
// edits, select the rows that a regular expression over the whole text or
// the words they stand for select, in every layout of a column and beside
// other conditions.
func TestTokenTestsAgreeWithWhatTheyStandFor(t *testing.T) {
	t.Parallel()
	if raceDetector {
		t.Skip("it checks answers, and takes minutes under the race detector")
	}
	r := rand.New(rand.NewSource(43))
	docs := make([][]byte, 32768)
	for i := range docs {
		docs[i] = agreeDoc(r, i)
	}
	must := func(p tokenfilter.Pattern, err error) tokenfilter.Pattern {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}

		return p
	}
	// over is the expression that finds a token matching expr in a text.
	over := func(expr string) tokenfilter.Pattern {
		return must(tokenfilter.Regexp(`(?i)(?:^|[^\pL\pN])(?:` + expr + `)(?:$|[^\pL\pN])`))
	}
	word := func(s string) tokenfilter.Pattern { return tokenfilter.Word(s).IgnoreCase() }
	const rune1 = `[\pL\pN]`
	pairs := []struct {
		name      string
		got, want tokenfilter.Pattern
	}{
		{"g?mm?", must(tokenfilter.Glob("g?mm?")), over("g" + rune1 + "mm" + rune1)},
		{"*lph*", must(tokenfilter.Glob("*lph*")), over(rune1 + "*lph" + rune1 + "*")},
		{"*rror", must(tokenfilter.Glob("*rror")), over(rune1 + "*rror")},
		{"f*l?d", must(tokenfilter.Glob("f*l?d")), over("f" + rune1 + "*l" + rune1 + "d")},
		{"??", must(tokenfilter.Glob("??")), over(rune1 + rune1)},
		{"omn?", must(tokenfilter.Glob("omn?")), over("omn" + rune1)},
		{"/g.mm./", must(tokenfilter.TokenRegexp("g.mm.")), over("g" + rune1 + "mm" + rune1)},
		{"/(alph|bet)a/", must(tokenfilter.TokenRegexp("(alph|bet)a")), over("alpha|beta")},
		{"/[0-9]+/", must(tokenfilter.TokenRegexp("[0-9]+")), over("[0-9]+")},
		{"gamna~1", tokenfilter.Fuzzy("gamna", 1, 0, true), word("gamma")},
		{"dleta~1", tokenfilter.Fuzzy("dleta", 1, 0, true), word("delta")},
		{"eror~1", tokenfilter.Fuzzy("eror", 1, 2, false), word("error")},
		{"omnibus~2", tokenfilter.Fuzzy("omnib", 2, 3, true), word("omni")},
	}
	lo := exec.Ge(exec.Time(), exec.Int((1_700_000_000_000_000+20000*1000)*1000))
	for _, st := range []struct {
		name, steps string
		sortKey     []string
		rows        int
	}{{"merged16k", "asasasc", nil, 16384}, {"flushed8k", "asasas", nil, 8192}, {"keyed8k", "asasasc", []string{"kind"}, 8192}} {
		snap := diffStore(t, docs, st.sortKey, st.steps, false, st.rows)
		t.Run(st.name, func(t *testing.T) {
			for _, c := range pairs {
				matched := 0
				for _, path := range []string{"msg", "body", "tmpl", "line", "attrs"} {
					got, want := exec.Match(anyOf(path), c.got), exec.Match(anyOf(path), c.want)
					label := fmt.Sprintf("%s in %s", c.name, path)
					matched += sameRows(t, snap, got, want, label)
					sameRows(t, snap, exec.Eq(got, exec.Bool(false)), exec.Eq(want, exec.Bool(false)), "not "+label)
					alpha := exec.Match(anyOf(path), word("alpha"))
					sameRows(t, snap, exec.And(alpha, lo, got), exec.And(alpha, lo, want), "alpha and "+label)
					sameRows(t, snap, exec.Or(alpha, got), exec.Or(alpha, want), "alpha or "+label)
				}
				sameRows(t, snap, exec.MatchAny(c.got), exec.MatchAny(c.want), c.name+" in any field")
				if matched == 0 {
					t.Errorf("%s matched no row", c.name)
				}
			}
		})
	}
}
