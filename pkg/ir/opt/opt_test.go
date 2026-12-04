package opt

import (
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestPruneScanFieldSearches(t *testing.T) {
	cases := []struct {
		name      string
		cond      ir.Expr
		wantPrune []string
	}{
		{
			name:      "field word",
			cond:      &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "payment"},
			wantPrune: []string{`SEARCH_WORD(Body, "payment")`},
		},
		{
			name:      "field phrase",
			cond:      &ir.Search{Mode: ir.SearchPhrase, Field: "Body", Pattern: "failed order"},
			wantPrune: []string{`SEARCH_PHRASE(Body, "failed order")`},
		},
		{
			name: "field word disjunction on same field",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "WARN"},
				R:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "ERROR"},
				T:  ir.Bool,
			},
			wantPrune: []string{`SEARCH_WORD(level, "WARN") OR SEARCH_WORD(level, "ERROR")`},
		},
		{
			name: "field word disjunction across different fields is not pruned",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchWord, Field: "level", Pattern: "WARN"},
				R:  &ir.Search{Mode: ir.SearchWord, Field: "host", Pattern: "web"},
				T:  ir.Bool,
			},
		},
		{
			name: "field fuzzy and token regex are not pruned",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchFuzzy, Field: "Body", Pattern: "payment", Edits: 1},
				&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "pay.*"},
			),
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plan := &ir.Plan{
				Root: &ir.Filter{
					Input: &ir.Scan{Out: ir.OpenSchema(ir.Column{Name: "_raw", Type: ir.String})},
					Cond:  c.cond,
				},
			}
			optPlan, _ := Optimize(plan, Options{})
			f := optPlan.Root.(*ir.Filter)
			scan := f.Input.(*ir.Scan)
			var got []string
			for _, p := range scan.Prune {
				got = append(got, p.String())
			}
			if !slices.Equal(got, c.wantPrune) {
				t.Fatalf("prune = %v, want %v", got, c.wantPrune)
			}
		})
	}
}
