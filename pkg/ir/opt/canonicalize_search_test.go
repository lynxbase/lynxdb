package opt

import (
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestCanonicalizeSearchOpt(t *testing.T) {
	strScan := func() *ir.Scan {
		return &ir.Scan{
			Out: ir.OpenSchema(
				ir.Column{Name: "_raw", Type: ir.String},
				ir.Column{Name: "Body", Type: ir.Any},
				ir.Column{Name: "ServiceName", Type: ir.String},
			),
		}
	}

	call := func(name string, args ...ir.Expr) *ir.Call {
		return &ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.Bool}
	}
	strCall := func(name string, args ...ir.Expr) *ir.Call {
		return &ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.String}
	}

	cases := []struct {
		name      string
		cond      ir.Expr
		opts      Options
		wantCond  string
		wantPrune []string
	}{
		{
			name:      "token regex prefix",
			cond:      &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"},
			wantCond:  `SEARCH_PREFIX(Body, "conn")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn")`},
		},
		{
			name:      "token regex alternation expands and prunes",
			cond:      &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "^(?:conn.*|charg.*)$"},
			wantCond:  `SEARCH_PREFIX(Body, "conn") OR SEARCH_PREFIX(Body, "charg")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn") OR SEARCH_PREFIX(Body, "charg")`},
		},
		{
			name:      "token regex alternation subsumes word under prefix",
			cond:      &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*|connection"},
			wantCond:  `SEARCH_PREFIX(Body, "conn")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn")`},
		},
		{
			name:      "dedup identical search leaves in OR",
			cond:      joinOr([]ir.Expr{&ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "error"}, &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "failed"}, &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "ERROR"}}),
			wantCond:  `SEARCH_WORD(Body, "error") OR SEARCH_WORD(Body, "failed")`,
			wantPrune: []string{`SEARCH_WORD(Body, "error") OR SEARCH_WORD(Body, "failed")`},
		},
		{
			name:      "non-ASCII Turkish dotted I and Kelvin sign do not collide with ASCII in OR",
			cond:      joinOr([]ir.Expr{&ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "İzmir"}, &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "izmir"}, &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "\u212aelvin"}, &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "kelvin"}}),
			wantCond:  `((SEARCH_WORD(Body, "İzmir") OR SEARCH_WORD(Body, "izmir")) OR SEARCH_WORD(Body, "Kelvin")) OR SEARCH_WORD(Body, "kelvin")`,
			wantPrune: []string{`((SEARCH_WORD(Body, "İzmir") OR SEARCH_WORD(Body, "izmir")) OR SEARCH_WORD(Body, "Kelvin")) OR SEARCH_WORD(Body, "kelvin")`},
		},
		{
			name: "prefix absorbs word in OR",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "conn"},
				R:  &ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "connection"},
				T:  ir.Bool,
			},
			wantCond:  `SEARCH_PREFIX(Body, "conn")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn")`},
		},
		{
			name: "word absorbs prefix in AND",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "conn"},
				&ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "connection"},
			),
			wantCond:  `SEARCH_WORD(Body, "connection")`,
			wantPrune: []string{`SEARCH_WORD(Body, "connection")`},
		},
		{
			name: "longer prefix absorbs shorter prefix in AND",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "co"},
				&ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "conn"},
			),
			wantCond:  `SEARCH_PREFIX(Body, "conn")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn")`},
		},
		{
			name: "shorter prefix absorbs longer prefix in OR",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "co"},
				R:  &ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "conn"},
				T:  ir.Bool,
			},
			wantCond:  `SEARCH_PREFIX(Body, "co")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "co")`},
		},
		{
			name: "cross-field prefix and word do not subsume",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchPrefix, Field: "Body", Pattern: "conn"},
				&ir.Search{Mode: ir.SearchWord, Field: "Title", Pattern: "connection"},
			),
			wantCond:  `SEARCH_PREFIX(Body, "conn") AND SEARCH_WORD(Title, "connection")`,
			wantPrune: []string{`SEARCH_PREFIX(Body, "conn")`, `SEARCH_WORD(Title, "connection")`},
		},
		{
			name: "whole-event digit word does not subsume with prefix in OR",
			cond: &ir.Binary{
				Op: ir.OpOr,
				L:  &ir.Search{Mode: ir.SearchPrefix, Pattern: "50"},
				R:  &ir.Search{Mode: ir.SearchWord, Pattern: "500"},
				T:  ir.Bool,
			},
			wantCond:  `SEARCH_PREFIX(_raw, "50") OR SEARCH_WORD(_raw, "500")`,
			wantPrune: []string{`SEARCH_PREFIX(_raw, "50") OR SEARCH_WORD(_raw, "500")`},
		},
		{
			name: "multi-token SearchWord splits and deduplicates across AND",
			cond: ir.And(
				&ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "failed order"},
				&ir.Search{Mode: ir.SearchWord, Field: "Body", Pattern: "failed"},
			),
			wantCond:  `SEARCH_WORD(Body, "failed") AND SEARCH_WORD(Body, "order")`,
			wantPrune: []string{`SEARCH_WORD(Body, "failed")`, `SEARCH_WORD(Body, "order")`},
		},
		{
			name:      "like literal rewrites to equality on non-numeric string",
			cond:      call("like", ir.Field("Body"), ir.StringLit(`frontend\_1`), ir.BoolLit(true)),
			wantCond:  `Body = "frontend_1"`,
			wantPrune: []string{`Body = "frontend_1"`},
		},
		{
			name:     "like numeric literal stays like on KindAny without PureString",
			cond:     call("like", ir.Field("Body"), ir.StringLit("500"), ir.BoolLit(true)),
			wantCond: `like(Body, "500", TRUE)`,
		},
		{
			name: "like numeric literal rewrites to equality on PureString column",
			cond: call("like", ir.Field("Body"), ir.StringLit("500"), ir.BoolLit(true)),
			opts: Options{
				ColumnStats: func(_ *ir.Scan, col string) (ColumnStats, bool) {
					return ColumnStats{PureString: col == "Body"}, col == "Body"
				},
			},
			wantCond:  `Body = "500"`,
			wantPrune: []string{`Body = "500"`},
		},
		{
			name:     "like collapses repeated percents",
			cond:     call("like", ir.Field("Body"), ir.StringLit("%%conn%%"), ir.BoolLit(false)),
			wantCond: `like(Body, "%conn%", FALSE)`,
		},
		{
			name:     "lower like rewrites to case-insensitive like on static string",
			cond:     call("like", strCall("lower", &ir.FieldRef{Name: "ServiceName", T: ir.String}), ir.StringLit("%conn%"), ir.BoolLit(true)),
			wantCond: `like(ServiceName, "%conn%", FALSE)`,
		},
		{
			name: "lower like rewrites to case-insensitive like on snapshot PureString",
			cond: call("like", strCall("lower", ir.Field("Body")), ir.StringLit("conn%"), ir.BoolLit(true)),
			opts: Options{
				ColumnStats: func(_ *ir.Scan, col string) (ColumnStats, bool) {
					return ColumnStats{PureString: col == "Body"}, col == "Body"
				},
			},
			wantCond: `like(Body, "conn%", FALSE)`,
		},
		{
			name:     "lower like rejects unsafe i/k/s or uppercase",
			cond:     call("like", strCall("lower", &ir.FieldRef{Name: "ServiceName", T: ir.String}), ir.StringLit("%fail%"), ir.BoolLit(true)),
			wantCond: `like(lower(ServiceName), "%fail%", TRUE)`,
		},
		{
			name:     "lower like stays on KindAny without PureString",
			cond:     call("like", strCall("lower", ir.Field("Body")), ir.StringLit("%conn%"), ir.BoolLit(true)),
			wantCond: `like(lower(Body), "%conn%", TRUE)`,
		},
		{
			name:     "upper like rewrites to case-insensitive like on static string",
			cond:     call("like", strCall("upper", &ir.FieldRef{Name: "ServiceName", T: ir.String}), ir.StringLit("%CONN%"), ir.BoolLit(true)),
			wantCond: `like(ServiceName, "%CONN%", FALSE)`,
		},
		{
			name:     "regexp_match unanchored literal rewrites to contains",
			cond:     call("regexp_match", ir.Field("Body"), ir.StringLit("timeout")),
			wantCond: `contains(Body, "timeout")`,
		},
		{
			name:     "regexp_match unanchored dot-star literal rewrites to contains",
			cond:     call("regexp_match", ir.Field("Body"), ir.StringLit(".*timeout.*")),
			wantCond: `contains(Body, "timeout")`,
		},
		{
			name:     "regexp_match anchored dot-star without (?s) stays regexp_match",
			cond:     call("regexp_match", ir.Field("Body"), ir.StringLit("^.*timeout.*$")),
			wantCond: `regexp_match(Body, "^.*timeout.*$")`,
		},
		{
			name:     "regexp_match case-insensitive safe literal rewrites to like",
			cond:     call("regexp_match", ir.Field("Body"), ir.StringLit("(?i)timeout")),
			wantCond: `like(Body, "%timeout%", FALSE)`,
		},
		{
			name:     "regexp_match case-insensitive with s stays regexp_match",
			cond:     call("regexp_match", ir.Field("Body"), ir.StringLit("(?i)status")),
			wantCond: `regexp_match(Body, "(?i)status")`,
		},
		{
			name:      "regexp_match anchored exact literal rewrites to equality",
			cond:      call("regexp_match", ir.Field("Body"), ir.StringLit("^frontend$")),
			wantCond:  `Body = "frontend"`,
			wantPrune: []string{`Body = "frontend"`},
		},
		{
			name:     "regexp_match multiline anchored literal stays regexp_match",
			cond:     call("regexp_match", ir.Field("Body"), ir.StringLit("(?m)^frontend$")),
			wantCond: `regexp_match(Body, "(?m)^frontend$")`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := &ir.Plan{Root: &ir.Filter{Input: strScan(), Cond: tc.cond}}
			optPlan, _ := Optimize(plan, tc.opts)
			if err := ir.Validate(optPlan); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			f := optPlan.Root.(*ir.Filter)
			if got := f.Cond.String(); got != tc.wantCond {
				t.Fatalf("cond = %s, want %s", got, tc.wantCond)
			}
			scan := f.Input.(*ir.Scan)
			if len(scan.Prune) != len(tc.wantPrune) {
				t.Fatalf("prune = %v, want %v", scan.Prune, tc.wantPrune)
			}
			for i, w := range tc.wantPrune {
				if scan.Prune[i].String() != w {
					t.Fatalf("prune[%d] = %s, want %s", i, scan.Prune[i], w)
				}
			}
		})
	}
}

func TestCanonicalizeSearchPreservesBM25Fusion(t *testing.T) {
	scan := &ir.Scan{Out: ir.OpenSchema(ir.Column{Name: "Body", Type: ir.Any})}

	t.Run("single token regex canonicalizes in both filter and BM25 and fuses", func(t *testing.T) {
		s := &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}
		bm := ir.NewBM25()
		bm.Clauses = []ir.BM25Clause{{Search: s, Boost: 1}}
		plan := &ir.Plan{
			Root: &ir.Limit{
				Count: 10,
				Input: &ir.Sort{
					Keys: []ir.SortKey{{Expr: &ir.FieldRef{Name: "score", T: ir.Float}, Desc: true}},
					Input: &ir.Compute{
						Assigns: []ir.Assign{{Name: "score", Expr: bm}},
						Input:   &ir.Filter{Input: scan, Cond: s},
					},
				},
			},
		}
		optPlan, applied := Optimize(plan, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		fused := false
		for _, a := range applied {
			if a.Rule == "bm25-filter-and-topn-fusion" {
				fused = true
			}
		}
		if !fused {
			t.Fatalf("expected bm25-filter-and-topn-fusion, got %v\n%s", applied, ir.Render(optPlan))
		}
		rendered := ir.Render(optPlan)
		if !containsAll(rendered, `SEARCH_PREFIX(Body, "conn")`, `BM25(`) {
			t.Fatalf("expected canonicalized SEARCH_PREFIX inside BM25:\n%s", rendered)
		}
	})

	t.Run("alternation token regex fuses before expansion and keeps single BM25 clause", func(t *testing.T) {
		s := &ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*|charg.*"}
		bm := ir.NewBM25()
		bm.Clauses = []ir.BM25Clause{{Search: s, Boost: 1}}
		plan := &ir.Plan{
			Root: &ir.Limit{
				Count: 10,
				Input: &ir.Sort{
					Keys: []ir.SortKey{{Expr: &ir.FieldRef{Name: "score", T: ir.Float}, Desc: true}},
					Input: &ir.Compute{
						Assigns: []ir.Assign{{Name: "score", Expr: bm}},
						Input:   &ir.Filter{Input: scan, Cond: s},
					},
				},
			},
		}
		optPlan, applied := Optimize(plan, Options{})
		if err := ir.Validate(optPlan); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		fused := false
		for _, a := range applied {
			if a.Rule == "bm25-filter-and-topn-fusion" {
				fused = true
			}
		}
		if !fused {
			t.Fatalf("expected bm25-filter-and-topn-fusion, got %v\n%s", applied, ir.Render(optPlan))
		}
		rendered := ir.Render(optPlan)
		if !containsAll(rendered, `SEARCH_TOKEN_REGEX(Body, "conn.*|charg.*")`) {
			t.Fatalf("expected single BM25 alternation clause to remain intact:\n%s", rendered)
		}
	})
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}
