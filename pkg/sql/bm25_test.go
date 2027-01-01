package sql_test

import (
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

func TestBM25TopN(t *testing.T) {
	for _, tc := range []struct {
		q, want string
		fused   bool
	}{
		{"SELECT id FROM logs ORDER BY BM25(Body,'err',2,0) DESC LIMIT 10", "k1=2, b=0", false},
		{"SELECT id, SCORE() AS ranking FROM logs WHERE MATCH(Body,'a b') ORDER BY ranking DESC LIMIT 10", "BM25(AND", true},
		{"SELECT id, SCORE() AS ranking FROM logs WHERE SCORE()>0 AND MATCH(Body,'a b') ORDER BY ranking DESC LIMIT 10", "BM25(AND", true},
		{"SELECT id FROM logs WHERE status=400 AND MATCH(Body,'a') ORDER BY BM25(Body,'a') DESC LIMIT 10", "status = 400", true},
		{"SELECT id FROM logs WHERE MATCH(Body,'a b') ORDER BY BM25(Body,'a b') DESC LIMIT 10", "BM25(AND", true},
		{"SELECT id FROM logs WHERE MATCH(Body,'a') OR status=400 ORDER BY BM25(Body,'a') DESC LIMIT 10", "OR", false},
		{"SELECT id FROM logs WHERE MATCH(Body,'a') ORDER BY BM25(Body,'b') DESC LIMIT 10", "Filter(SEARCH_WORD", false},
		{"SELECT id FROM logs WHERE Body @@ ts_any(['a','b','c'],2) ORDER BY BM25(logs.tableoid) DESC LIMIT 10", "minimum_should_match=2", true},
		{"SELECT id FROM logs WHERE Body @@ ts_regexp('conn.*') ORDER BY BM25(logs.tableoid) DESC LIMIT 10", `SEARCH_PREFIX(Body, "conn")`, true},
		{"SELECT id FROM logs WHERE Body @@ ts_like('conn%') ORDER BY BM25(logs.tableoid) DESC LIMIT 10", `SEARCH_PREFIX(Body, "conn")`, true},
		{"SELECT id FROM logs WHERE id @@@ paradedb.regex('Body', 'payment') ORDER BY pdb.score(id) DESC LIMIT 10", `SEARCH_WORD(Body, "payment")`, true},
		{"SELECT id FROM logs WHERE Body @@ ts_regexp('conn.*|charg.*') ORDER BY BM25(logs.tableoid) DESC LIMIT 10", `SEARCH_TOKEN_REGEX(Body, "conn.*|charg.*")`, true},
		{"SELECT BM25(Body,'a') AS relevance, count(*) FROM logs GROUP BY BM25(Body,'a')", "BM25(OR", false},
	} {
		r, err := sql.Compile(tc.q)
		if err != nil {
			t.Errorf("%s: %v", tc.q, err)
			continue
		}
		plan, rules := opt.Optimize(r.Plan, opt.Options{})
		if err := ir.Validate(plan); err != nil {
			t.Fatal(err)
		}
		fused := false
		for _, rule := range rules {
			if rule.Rule == "bm25-filter-and-topn-fusion" {
				fused = true
			}
		}
		got := ir.Render(plan)
		if !strings.Contains(got, tc.want) || fused != tc.fused || !strings.Contains(got, "BM25(") {
			t.Errorf("%s: want %q, fused=%v, got %v\n%s", tc.q, tc.want, tc.fused, rules, got)
		}
	}
}

func TestBM25ArgumentErrors(t *testing.T) {
	for _, expr := range []string{"SCORE()", "SCORE(1)", "BM25(Body)", "BM25(Body,query)", "BM25(Body,'q',0)", "BM25(Body,'q',1.2,2)", "BM25(Body,'q',1,1,1)"} {
		if _, err := sql.Compile("SELECT " + expr + " FROM logs"); err == nil {
			t.Errorf("accepted %s", expr)
		}
	}
}
