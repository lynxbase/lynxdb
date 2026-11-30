package columnar

import (
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

// An IN subquery of more strings than a filter takes as alternatives, in a
// where above stats, runs in the columnar plan.
func TestLongInSubqueriesAboveStatsRunColumnar(t *testing.T) {
	var docs []string
	for i := range 400 {
		status := 200
		if i%40%2 == 0 {
			status = 500
		}
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"host":"h%02d","status":%d}`, testNow.Add(-1e9).UnixMicro()+int64(i), i%40, status))
	}
	tables := testTables{"events": tableOf(t, docs...)}
	compiled, err := query.Compile(`source=events | stats count() as n by host | where host IN [ source=events | where status = 500 | fields host ]`)
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Columnar || res.Len() != 20 {
		t.Fatalf("%d groups, columnar %v; want the 20 hosts of status 500, columnar", res.Len(), res.Columnar)
	}
	for _, row := range res.Maps() {
		var h int
		if _, err := fmt.Sscanf(row["host"].AsString(), "h%d", &h); err != nil || h%2 != 0 || row["n"].AsInt() != 10 {
			t.Errorf("row %v", row)
		}
	}
}
