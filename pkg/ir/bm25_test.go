package ir

import (
	"math"
	"slices"
	"strings"
	"testing"
)

func TestBM25Expression(t *testing.T) {
	a := &Search{Field: "body", Mode: SearchWord, Pattern: "err"}
	b := &Search{Field: "msg", Mode: SearchPhrase, Pattern: "disk full", Slop: 2}
	score, exact := ScoreSearch(And(a, b))
	if !exact || score.Op != BM25And || !score.Type().Equal(Float) || !slices.Equal(ColumnsRead(score), []string{"body", "msg"}) {
		t.Fatal(score)
	}
	mapped := RewriteExpr(score, func(e Expr) Expr {
		if e == a {
			c := *a
			c.Field = "renamed"
			return &c
		}
		return e
	})
	if !strings.Contains(mapped.String(), "renamed") || score.Clauses[0].Search.Field != "body" {
		t.Fatalf("rewrite %s -> %s", score, mapped)
	}
	plan := &Plan{Root: &Compute{Input: scan(), Assigns: []Assign{{Name: "_score", Expr: score}}}}
	if err := Validate(plan); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []float64{-1, 0, math.NaN(), math.Inf(1)} {
		score.Clauses[0].Boost = bad
		if err := Validate(plan); err == nil {
			t.Fatalf("accepted boost %g", bad)
		}
	}
	score.Clauses[0].Search = nil
	if err := Validate(plan); err == nil {
		t.Fatal("accepted nil search")
	}
}
