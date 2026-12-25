package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestColumnarListAndTakeMatchesRowOracle(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("logs", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("empty_logs", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}

	// Append multiple parts so multi-worker scanning exercises out-of-order
	// block merges and deterministic snapshot-order preservation.
	for partIdx := range 4 {
		var sb strings.Builder
		for i := range 200 {
			n := partIdx*200 + i
			ts := 1_700_000_000_000_000 + int64(n)*1000
			svc := fmt.Sprintf("svc-%02d", n%5)
			switch n % 11 {
			case 0:
				// Explicit null level and missing val.
				fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"level":null,"num":%d}`+"\n", ts, svc, n)
			case 1:
				// Missing service (null group) and float val.
				fmt.Fprintf(&sb, `{"ts":%d,"level":"WARN","num":%d.5}`+"\n", ts, n)
			case 2:
				// Mixed types in mix field.
				fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"level":"ERROR","num":%d,"mix":true,"obj":{"k":%d}}`+"\n", ts, svc, n, n)
			default:
				lvl := []string{"INFO", "WARN", "ERROR", "DEBUG"}[n%4]
				fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"level":%q,"num":%d,"mix":"v%d","tags":["t%d","u%d"]}`+"\n", ts, svc, lvl, n, n%17, n%3, n%5)
			}
		}
		if rejected, err := appendTo(db, "logs", []byte(sb.String())); err != nil || rejected != 0 {
			t.Fatalf("append part %d: rejected=%d err=%v", partIdx, rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	queries := []struct {
		src            string
		expectColumnar bool
	}{
		{`source=logs | stats list(level) as lv by service`, true},
		{`source=logs | stats list(level) as lv, take(level, 5) as tk by service`, true},
		{`source=logs | stats take(level, 0) as tk by service`, true},
		{`source=logs | stats list(num) as nums, take(num, 3) as top3 by service`, true},
		{`source=logs | stats list(mix) as mx by service`, true},
		{`source=logs | stats list(tags) as tgs by service`, true},
		{`source=logs | stats list(obj) as objs by service`, false},
		{`source=logs | eval doubled = num * 2 | stats list(doubled) as d by service`, true},
		{`source=logs | stats list(level) as lv`, true},
		{`source=logs | where level = 'ERROR' | stats list(num) as nums by service`, true},
		{`source=logs | stats list(level) as lv, count() as c, avg(num) as a by service`, true},
		{`source=empty_logs | stats list(level) as lv`, true},
		{`source=empty_logs | stats list(level) as lv by service`, true},
	}

	ctx := context.Background()
	for _, tc := range queries {
		c, err := query.Compile(tc.src)
		if err != nil {
			t.Fatalf("compile %q: %v", tc.src, err)
		}
		wantRes, err := Run(ctx, c.Plan, db, Options{Workers: 1, rows: true})
		if err != nil {
			t.Fatalf("rows oracle %q: %v", tc.src, err)
		}
		want := canonicalResultJSON(t, wantRes, false)

		workerCounts := []int{1, 8}
		if !tc.expectColumnar {
			// Row fallback streams blocks in worker arrival order via exec.Each.
			workerCounts = []int{1}
		}
		for _, workers := range workerCounts {
			gotRes, err := Run(ctx, c.Plan, db, Options{Workers: workers})
			if err != nil {
				t.Fatalf("columnar %q (workers=%d): %v", tc.src, workers, err)
			}
			if tc.expectColumnar && !gotRes.Columnar {
				t.Fatalf("query %q (workers=%d) did not run columnar", tc.src, workers)
			}
			got := canonicalResultJSON(t, gotRes, false)
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("query %q (workers=%d) mismatch:\n  got:  %v\n  want: %v", tc.src, workers, got, want)
			}
		}
	}
}
