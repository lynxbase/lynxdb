package exec_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func TestWordConjunctionsAgreeWithText(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	docs := conjunctionDocs(blockRows)
	word := func(col, w string) *exec.Expr {
		return exec.Match(anyOf(col), tokenfilter.Word(w).IgnoreCase())
	}
	red, conn := word("msg", "red"), word("msg", "connection")
	failed, logErr := word("msg", "failed"), word("msg", "error")
	detail := word("detail", "failed")
	empty := exec.Eq(word("detail", "task"), exec.Bool(false))
	for _, unindexed := range []bool{false, true} {
		snap := diffStoreWith(t, docs, nil, "asasasc", part.Options{NoWordIndex: unindexed}, blockRows)
		for _, tc := range []struct {
			name      string
			filter    *exec.Expr
			listsOnly bool
		}{
			{"sparse", exec.And(conn, red), true},
			{"dense", exec.And(logErr, failed), true},
			{"sparse exclusion", exec.And(red, exec.Not(logErr)), true},
			{"dense exclusion", exec.And(logErr, exec.Not(failed)), true},
			{"empty", exec.And(conn, exec.Not(conn)), true},
			{"empty field complement", empty, false},
			{"field exclusion", exec.And(word("detail", "task"), exec.Eq(detail, exec.Bool(false))), true},
			{"cross column", exec.And(logErr, failed, exec.Not(detail)), true},
			{"cross field exclusion", exec.And(logErr, failed, exec.Eq(detail, exec.Bool(false))), true},
			{"phrase", exec.And(logErr, failed, word("msg", "connection error")), false},
			{"dictionary", exec.And(logErr, failed, word("template", "failed")), false},
			{"numeric", exec.And(logErr, failed, exec.Ge(num("ts"), exec.Int(1_700_000_002_000_000))), true},
		} {
			t.Run(fmt.Sprintf("%s/unindexed=%v", tc.name, unindexed), func(t *testing.T) {
				scan := &exec.Scan{Filter: tc.filter}
				count := &exec.Aggregate{Input: scan, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				for _, plan := range []exec.Node{
					count,
					&exec.Project{Input: scan, Exprs: []exec.Named{named("ts", num("ts"))}},
				} {
					run := func(text bool) *exec.Result {
						t.Helper()
						res, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: text})
						if err != nil {
							t.Fatal(err)
						}
						return res
					}
					indexed := run(false)
					got, want := resultRows(indexed), resultRows(run(true))
					if !slices.Equal(got, want) {
						t.Fatalf("%T got %d rows %v, text scan %d rows %v", plan, len(got), got[:min(5, len(got))], len(want), want[:min(5, len(want))])
					}
					if !unindexed && plan == count && tc.filter == empty {
						if st := indexed.Stats; st.CountedByDirectory != 2 || st.BlocksMatched != 0 || st.RowsMatched != 0 || st.WordsByList != 0 {
							t.Fatalf("expected no matches from the directory, got %+v", st)
						}
					}
					if !unindexed && tc.listsOnly && (indexed.Stats.WordsByText != 0 || indexed.Stats.WordsByList < 2) {
						t.Fatalf("%T expected listed words, got %+v", plan, indexed.Stats)
					}
				}
			})
		}
	}
}
