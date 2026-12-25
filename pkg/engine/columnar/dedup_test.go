package columnar

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestDefaultEventOrderDedupPlanShape(t *testing.T) {
	t.Parallel()
	c, err := query.Compile(`source=logs | dedup 2 service, trace keepempty=true | head 25 | fields _time, service, body`)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := irplan.Plan(c.Plan, irplan.Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	srt, ok := plan.(*exec.Sort)
	if !ok || srt.Dedup == nil {
		t.Fatalf("got %T, want *exec.Sort with Dedup", plan)
	}
	if len(srt.By) != 1 || srt.By[0].Column != "_time" || !srt.By[0].Desc ||
		srt.Limit != 25 || srt.Dedup.Count != 2 || !srt.Dedup.KeepNull || len(srt.Dedup.Keys) != 2 {
		t.Fatalf("unexpected plan: sort=%+v limit=%d dedup=%+v", srt.By, srt.Limit, srt.Dedup)
	}
}

func TestDedupHeadMatchesRowPipelineOracle(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	if _, _, err := db.Create("logs", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("logs_sorted", Settings{TimeFields: []string{"ts"}, SortKey: []string{"service", "trace"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("logs_svc", Settings{TimeFields: []string{"ts"}, SortKey: []string{"service"}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.Create("empty_logs", Settings{TimeFields: []string{"ts"}}); err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewPCG(253, 99))
	// Append several separate batches and sync between them so the index spans
	// multiple parts with overlapping time ranges and equal-timestamp ties.
	for batchIdx := range 4 {
		var sb strings.Builder
		for i := range 350 {
			ts := 1_700_000_000_000_000 + int64((i+batchIdx*40)/7)*1_000_000
			svc := fmt.Sprintf("svc-%02d", rng.IntN(18))
			trace := fmt.Sprintf("tr-%02d", rng.IntN(45))
			switch (batchIdx*350 + i) % 13 {
			case 0:
				trace = ""
			case 1:
				fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"trace":null,"code":1,"body":"null-trace-%d-%d"}`+"\n", ts, svc, batchIdx, i)

				continue
			case 2:
				fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"code":1.0,"body":"missing-trace-%d-%d"}`+"\n", ts, svc, batchIdx, i)

				continue
			case 3:
				fmt.Fprintf(&sb, `{"ts":%d,"service":null,"trace":%q,"code":"1","body":"null-service-%d-%d"}`+"\n", ts, trace, batchIdx, i)

				continue
			}
			codes := []string{"1", "1.0", `"1"`, "2", "2.5"}
			code := codes[(batchIdx+i)%len(codes)]
			fmt.Fprintf(&sb, `{"ts":%d,"service":%q,"trace":%q,"code":%s,"body":"msg-%d-%d","meta":{"region":"r%d"}}`+"\n",
				ts, svc, trace, code, batchIdx, i, i%3)
		}
		payload := []byte(sb.String())
		for _, idx := range []string{"logs", "logs_sorted", "logs_svc"} {
			if rejected, err := appendTo(db, idx, payload); err != nil || rejected != 0 {
				t.Fatalf("append %s batch %d: %d rejected, %v", idx, batchIdx, rejected, err)
			}
		}
		if err := db.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	queries := []string{
		// Default newest-first event order (query.Compile injects Sort(_time DESC) below Dedup).
		`source=logs | dedup 1 trace | head 20 | fields _time, service, trace, body`,
		`source=logs | dedup 1 trace | head 12`,
		`source=logs | dedup 3 service | head 25 | fields _time, service, trace, body`,
		`source=logs | dedup 2 service, trace | head 30 | fields _time, service, trace, body`,
		`source=logs | dedup 2 service, trace keepempty=true | head 30 | fields _time, service, trace, body`,
		`source=logs | dedup 1 trace keepempty=true | head 25 | fields _time, service, trace, body`,
		`source=logs | dedup 2 code | head 20 | fields _time, code, body`,
		`source=logs | dedup 1 service | head 500 | fields _time, service, body`,
		// Explicit _time DESC and _time ASC.
		`source=logs | sort - _time | dedup 1 trace | head 20 | fields service, trace, body`,
		`source=logs | sort _time | dedup 1 trace | head 20 | fields _time, service, trace, body`,
		`source=logs | sort _time | dedup 3 service | head 22 | fields _time, service, body`,
		`source=logs | sort _time | dedup 2 service, trace keepempty=true | head 28 | fields _time, service, trace, body`,
		`source=logs | sort _time | dedup 1 service | head 500 | fields _time, service, body`,
		// Filtered & empty cases.
		`source=logs | where service = 'svc-01' | dedup 1 trace | head 10 | fields _time, trace, body`,
		`source=logs | where service = 'missing' | dedup 1 trace | head 10 | fields _time, trace, body`,
		// Sort-key-ordered parts (prefix FirstRow and full sort-key time-ordered dedup).
		`source=logs_sorted | dedup 1 service | sort - _time | fields _time, service, trace, body`,
		`source=logs_sorted | dedup 1 service, trace | head 20 | fields _time, service, trace, body`,
		`source=logs_sorted | sort _time | dedup 1 service, trace | head 20 | fields _time, service, trace, body`,
		`source=logs_svc | dedup 1 service | head 10 | fields _time, service, body`,
		`source=logs_svc | sort _time | dedup 1 service | head 10 | fields _time, service, body`,
		`source=logs_svc | dedup 1 service | sort - _time | fields _time, service, body`,
		`source=empty_logs | dedup 1 trace | head 10 | fields _time, trace, body`,
		`source=empty_logs | sort _time | dedup 2 service keepempty=true | head 10`,
		// Unbounded dedup N (no head/limit) and dedup N | stats count().
		`source=logs | dedup 2 service | fields _time, service, body`,
		`source=logs | dedup 3 service keepempty=true | fields _time, service, body`,
		`source=logs | dedup 2 service, trace | fields _time, service, trace, body`,
		`source=logs | dedup 2 code | fields _time, code, body`,
		`source=logs | sort _time | dedup 2 service | fields _time, service, body`,
		`source=logs | dedup 2 service | stats count() as c`,
		`source=logs | dedup 2 service keepempty=true | stats count() as c`,
		`source=logs | dedup 2 service, trace | stats count() as c`,
		`source=logs | dedup 2 service, trace keepempty=true | stats count() as c`,
		`source=logs | where service = 'svc-01' | dedup 2 trace | stats count() as c`,
		`source=logs | where service != '' | dedup 2 service | stats count() as c, avg(code) as m by service | sort service`,
		`source=empty_logs | dedup 2 service | stats count() as c`,
		// Shredded object key fallback check (meta is an object, must agree via row fallback).
		`source=logs | dedup 1 meta | head 5 | fields _time, service`,
	}

	ctx := context.Background()
	for _, q := range queries {
		compiled, err := query.Compile(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		want, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1, rows: true})
		if err != nil {
			t.Fatalf("%s row oracle: %v", q, err)
		}
		wantLines := shownRows(want.Maps())
		for _, workers := range []int{1, 8} {
			got, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: workers})
			if err != nil {
				t.Fatalf("%s (workers=%d): %v", q, workers, err)
			}
			// Ensure every query except shredded-object fallback and downstream
			// stats-above-dedup actually returned a columnar table at the root.
			if !strings.Contains(q, "dedup 1 meta") && !strings.Contains(q, "avg(code)") && got.table == nil {
				t.Fatalf("%s: fell back to row operators instead of columnar executor", q)
			}
			gotLines := shownRows(got.Maps())
			if strings.Join(gotLines, "\n") != strings.Join(wantLines, "\n") {
				t.Fatalf("%s (workers=%d) mismatch:\ngot (%d rows):\n%s\nwant (%d rows):\n%s",
					q, workers, len(gotLines), strings.Join(gotLines, "\n"), len(wantLines), strings.Join(wantLines, "\n"))
			}
		}
	}
}
