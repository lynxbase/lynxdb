package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestSortNumCastRunsColumnarAndPageTotalNotExactOnSkip(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, _, err := db.Create("metrics", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}
	// Write multiple flushed parts so multiple blocks exist and top-N bound skips blocks.
	for p := 0; p < 12; p++ {
		var sb strings.Builder
		for r := 0; r < 64; r++ {
			sev := 9 + (r % 8)
			if p == 0 && r < 20 {
				sev = 21
			}
			strNum := fmt.Sprintf("%d", 10+(p*64+r)%50)
			if r%7 == 0 {
				strNum = "invalid"
			}
			ts := 1700000000000000 + int64(p*64+r)*1000
			fmt.Fprintf(&sb, `{"ts":%d,"sev":%d,"lat":%g,"str_num":%q,"body":"msg-%d-%d"}`+"\n",
				ts, sev, float64(sev)+0.5, strNum, p, r)
		}
		if rejected, err := appendTo(db, "metrics", []byte(sb.String())); err != nil || rejected != 0 {
			t.Fatalf("append part %d: rejected=%d err=%v", p, rejected, err)
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	ctx := context.Background()
	for _, q := range []string{
		`source=metrics | sort - num(sev) | head 10 | fields sev, body`,
		`source=metrics | sort num(lat) | head 10 | fields lat, body`,
		`source=metrics | sort - num(str_num) | head 10 | fields str_num, body`,
		`source=metrics | sort num(str_num) | head 10 | fields str_num, body`,
	} {
		t.Run(q, func(t *testing.T) {
			compiled, err := query.Compile(q)
			if err != nil {
				t.Fatal(err)
			}
			colRes, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 4})
			if err != nil {
				t.Fatal(err)
			}
			if !colRes.Columnar {
				t.Fatalf("expected %q to execute in columnar executor, fell back to row operators", q)
			}
			rowRes, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1, rows: true})
			if err != nil {
				t.Fatal(err)
			}
			got := shownRows(colRes.Maps())
			want := shownRows(rowRes.Maps())
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("mismatch for %q:\ngot:\n%s\nwant:\n%s", q, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}

	// Verify QueryPage on sort without head marks total_exact=false when blocks are skipped.
	compiled, err := query.Compile(`source=metrics | sort - sev | fields sev, body`)
	if err != nil {
		t.Fatal(err)
	}
	pageRes, err := db.QueryPage(ctx, compiled.Plan, Options{Now: testNow, Workers: 4}, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if pageRes.Len() != 10 {
		t.Fatalf("got %d rows, want 10", pageRes.Len())
	}
	if pageRes.table == nil || pageRes.table.Stats.SkippedByStats == 0 {
		t.Fatalf("expected skipped_by_stats > 0, got table=%v", pageRes.table)
	}
	if total, exact := pageRes.Total(); exact || total < 11 {
		t.Fatalf("expected partial total >= 11 with exact=false when blocks skipped (skipped=%d), got total=%d exact=%v",
			pageRes.table.Stats.SkippedByStats, total, exact)
	}
	fullRes, err := db.Query(ctx, compiled.Plan, Options{Now: testNow, Workers: 1, rows: true})
	if err != nil {
		t.Fatal(err)
	}
	gotPage := shownRows(pageRes.Maps())
	wantPage := shownRows(fullRes.Maps()[:10])
	if strings.Join(gotPage, "\n") != strings.Join(wantPage, "\n") {
		t.Fatalf("QueryPage mismatch:\ngot:\n%s\nwant:\n%s", strings.Join(gotPage, "\n"), strings.Join(wantPage, "\n"))
	}
}
