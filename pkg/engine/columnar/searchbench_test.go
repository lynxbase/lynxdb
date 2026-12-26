package columnar

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// Use unique messages so a change in tie order is visible in the output.
func TestSearchBenchScanText(t *testing.T) {
	bodies := []string{
		"failed to place order failed charge card cache",
		"connection refused during conversion request",
		"payment charge card cache failed order",
		"error processing payment charge",
		"post to email service expected 200 got 500 deadline exception",
		"error cache send confirmation email",
		"failed send order confirmation email service expected post",
	}
	services := []string{"frontend", "payment", "checkout", "cart"}
	docs := make([]string, 16384)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"Timestamp":1758586200000000000,"ServiceName":"%s","SeverityText":"ERROR","SeverityNumber":17,"ScopeName":"app","TraceId":"trace%d","Body":"%s request%016x"}`, services[i%len(services)], i%10, bodies[i%len(bodies)], uint64(i)*0x9e3779b97f4a7c15)
	}
	db := testTables{"otel_logs_idx": tableOf(t, docs...)}
	corpus, err := os.ReadFile("../../sql/parser/testdata/searchbench_serenedb.sql")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for line := range strings.Lines(string(corpus)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		n++
		c, err := query.CompileWith(line, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			t.Fatal(err)
		}
		run := func(scan bool) []string {
			res, err := Run(t.Context(), c.Plan, db, Options{Now: testNow, Workers: 1, scanText: scan})
			if err != nil {
				t.Fatalf("Q%02d scan=%t: %v", n, scan, err)
			}
			if !scan && (n >= 33 && n <= 45 || n == 53) {
				st, ok := res.Stats()
				if !ok || st.WordsByList == 0 || res.Len() != 100 {
					t.Fatalf("Q%02d: expected indexed top 100, got %d lists and %d rows", n, st.WordsByList, res.Len())
				}
			}
			out := shownRows(res.Maps())
			if n < 33 || n > 53 {
				slices.Sort(out)
			}
			return out
		}
		got, want := run(false), run(true)
		if !slices.Equal(got, want) {
			t.Errorf("Q%02d: indexed %d rows, ScanText %d rows, first rows %v vs %v", n, len(got), len(want), got[:min(1, len(got))], want[:min(1, len(want))])
		}
	}
	if n != 92 {
		t.Fatalf("ran %d queries", n)
	}
}
