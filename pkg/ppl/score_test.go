package ppl

import (
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestRelevanceMaterializesScoreOnDemand(t *testing.T) {
	for _, tc := range []struct{ predicate, tail, want string }{
		{"match(Body,'error failed',boost=2)", "sort - _score | head 10", "SEARCH_WORD(Body, \"error\")^2"},
		{"match_phrase(Body,'disk full',slop=2)", "eval r=_score * 2", "slop=2"},
		{"match_phrase_prefix(Body,'disk fu')", "fields Body, _score", "SEARCH_PHRASE_PREFIX"},
		{"match_bool_prefix(Body,'disk fu')", "where _score > 0", "SEARCH_PREFIX"},
		{"multi_match(['Body^2','msg'],'disk',boost=3,tie_breaker=0.25)", "fields _score", "SEARCH_WORD(Body, \"disk\")^6"},
		{"multi_match(['Body','msg'],'disk',tie_breaker=0.25)", "fields _score", "tie_breaker=0.25"},
		{"query_string(['Body'],'+error failed^3', boost=2)", "fields _score", "SEARCH_WORD(Body, \"failed\")^6"},
		{"query_string(['Body'],'+error -cache')", "fields _score", "-SEARCH_WORD(Body, \"cache\")"},
		{"simple_query_string(['Body'],'failed | error')", "fields _score", "SEARCH_WORD(Body, \"failed\")"},
		{"match(Body,'failed error order',minimum_should_match=2)", "fields _score", "minimum_should_match=2"},
	} {
		prefix := "source=logs | where " + tc.predicate
		plain, err := Compile(prefix)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(ir.Render(plain.Plan), "BM25(") {
			t.Fatalf("scored boolean filter %s", prefix)
		}
		scored, err := Compile(prefix + " | " + tc.tail)
		if err != nil {
			t.Fatal(err)
		}
		plan := ir.Render(scored.Plan)
		if strings.Count(plan, "_score = BM25(") != 1 || !strings.Contains(plan, tc.want) {
			t.Errorf("want %s in %s", tc.want, plan)
		}
	}
	res, err := Compile("source=logs | where match(Body,'error') and _score > 1 | fields _score | sort - _score")
	if err != nil || strings.Count(ir.Render(res.Plan), "BM25(") != 1 {
		t.Fatalf("score reuse: %v, %v", res, err)
	}
}

func TestScoreErrors(t *testing.T) {
	for _, cmd := range []string{"sort - _score", "where match(Body,'a',boost=0)", "where multi_match(['Body'],'a',tie_breaker=2)"} {
		if _, err := Compile("source=logs | " + cmd); err == nil {
			t.Errorf("accepted %s", cmd)
		}
	}
}
