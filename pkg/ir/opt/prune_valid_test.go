package opt

import (
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

// TestPruningKeepsPlansValid optimizes queries whose intermediate projections
// and fills name columns an aggregate or join could otherwise drop, and checks
// the result still validates. Each query failed with an unknown-column error
// before the pruning kept the names those nodes read.
func TestPruningKeepsPlansValid(t *testing.T) {
	queries := []string{
		"source=logs | stats count() as n by host | fields n | eventstats count() as c | fields c",
		"source=logs | stats count() as n by host | fields - n | join host hosts | fields host",
		"source=logs | fillnull with status in dur | fields host",
	}
	for _, q := range queries {
		res, err := ppl.Compile(q)
		if err != nil {
			t.Fatalf("Compile(%q): %v", q, err)
		}
		optPlan, _ := Optimize(res.Plan, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Errorf("%q: Validate after pruning: %v", q, err)
		}
	}
}

// TestPruningKeepsJoinedRightAggregate checks that `fields b` over a join with
// an aggregated right input still reads that input's aggregate, which the
// projection names only by its qualifier.
func TestPruningKeepsJoinedRightAggregate(t *testing.T) {
	const q = "source=logs | inner join left=a right=b ON a.host = b.host [ source=hosts | stats count() as n by host ] | fields b"
	res, err := ppl.Compile(q)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	optPlan, _ := Optimize(res.Plan, Options{})
	found := false
	ir.WalkPlan(optPlan.Root, func(n ir.Node) bool {
		if a, ok := n.(*ir.Aggregate); ok {
			for _, agg := range a.Aggs {
				if agg.Name == "n" {
					found = true
				}
			}
		}
		return true
	})
	if !found {
		t.Errorf("aggregate n was pruned from the right input of %q", q)
	}
}
