package exec

import (
	"math"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestBM25TimeBounds(t *testing.T) {
	scan := &Scan{Filter: Ge(Time(), Int(42))}
	if lo, _ := scanTimeBounds(scan); lo != 42 {
		t.Fatalf("ordinary scan lost time pruning: %d", lo)
	}
	s := ir.NewBM25()
	s.Clauses = []ir.BM25Clause{{Search: &ir.Search{Field: "body", Pattern: "error", Mode: ir.SearchWord}, Boost: 1}}
	score, err := BM25Expr(s)
	if err != nil {
		t.Fatal(err)
	}
	for _, plan := range []Node{
		&Scan{Filter: And(scan.Filter, Gt(score, Float(0)))},
		&Sort{Input: &Project{Input: scan, Exprs: []Named{{Name: "s", Expr: score}}}},
		&Aggregate{Input: scan, Aggs: []Agg{{Name: "s", Func: Sum, Arg: score}}},
	} {
		if lo, hi := scanTimeBounds(plan); lo != math.MinInt64 || hi != math.MaxInt64 {
			t.Fatalf("%T restricted the scoring corpus to %d..%d", plan, lo, hi)
		}
	}
}
