package exec_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func benchBlueskyTables(b *testing.B, rows int) (arrival, sorted *colstore.Table) {
	b.Helper()
	gen := benchdata.New(1, max(rows/16, 256)).Posts(1024)
	raw := gen.Append(nil, rows)
	docs := bytes.Split(bytes.TrimSpace(raw), []byte{'\n'})
	arrival = buildTable(b, docs, "time_us", layout{name: "arrival", blockRows: 16384, parts: 1})
	sorted = buildTable(b, docs, "time_us", layout{
		name:      "sorted",
		blockRows: 16384,
		parts:     1,
		sortKey:   []string{"kind", "commit.operation", "commit.collection", "did"},
	})

	return arrival, sorted
}

func benchLogsTables(b *testing.B, rows int) (arrival, sorted *colstore.Table) {
	b.Helper()
	raw := benchdata.AppendJSONLogs(nil, rows)
	docs := bytes.Split(bytes.TrimSpace(raw), []byte{'\n'})
	arrival = buildTable(b, docs, "timestamp", layout{name: "arrival", blockRows: 16384, parts: 1})
	sorted = buildTable(b, docs, "timestamp", layout{
		name:      "sorted",
		blockRows: 16384,
		parts:     1,
		sortKey:   []string{"source"},
	})

	return arrival, sorted
}

func runPPLBench(b *testing.B, tbl *colstore.Table, ppl string) {
	b.Helper()
	plan, err := pplPlan(ppl, time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC))
	if err != nil {
		b.Fatalf("plan %q: %v", ppl, err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	opts := exec.Options{Workers: 1}
	// Warm once so pooled worker scratch is established before measuring hot runs.
	if _, err := exec.Run(context.Background(), snap, plan, opts); err != nil {
		b.Fatalf("warm %q: %v", ppl, err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := exec.Run(context.Background(), snap, plan, opts); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStrictFuncSparse(b *testing.B) {
	const rows = 65536
	bskyArrival, bskySorted := benchBlueskyTables(b, rows)
	logsArrival, _ := benchLogsTables(b, rows)

	cases := []struct {
		name string
		tbl  *colstore.Table
		ppl  string
	}{
		{
			name: "BlueskySorted/Absent",
			tbl:  bskySorted,
			ppl:  `source=bluesky | stats avg(length(no_such_field)) as avg_len`,
		},
		{
			name: "BlueskySorted/SparseTextLen",
			tbl:  bskySorted,
			ppl:  `source=bluesky | stats avg(length(commit.record.text)) as avg_len, max(length(commit.record.text)) as max_len`,
		},
		{
			name: "BlueskyArrival/SparseTextLen",
			tbl:  bskyArrival,
			ppl:  `source=bluesky | stats avg(length(commit.record.text)) as avg_len, max(length(commit.record.text)) as max_len`,
		},
		{
			name: "LogsArrival/DenseTextLen",
			tbl:  logsArrival,
			ppl:  `source=logs | stats avg(length(msg)) as avg_len, max(length(msg)) as max_len`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBench(b, tc.tbl, tc.ppl)
		})
	}
}

func BenchmarkLazyConditionals(b *testing.B) {
	const rows = 65536
	bskyArrival, bskySorted := benchBlueskyTables(b, rows)
	logsArrival, logsSorted := benchLogsTables(b, rows)

	cases := []struct {
		name string
		tbl  *colstore.Table
		ppl  string
	}{
		{
			name: "BlueskySorted/CaseGroupBy",
			tbl:  bskySorted,
			ppl:  `source=bluesky | eval bucket = case(commit.collection = 'app.bsky.feed.post', 'post', commit.collection = 'app.bsky.feed.like', 'like', commit.collection = 'app.bsky.graph.follow', 'follow', true, 'other') | stats count() as n by bucket | sort - n`,
		},
		{
			name: "BlueskyArrival/CaseGroupBy",
			tbl:  bskyArrival,
			ppl:  `source=bluesky | eval bucket = case(commit.collection = 'app.bsky.feed.post', 'post', commit.collection = 'app.bsky.feed.like', 'like', commit.collection = 'app.bsky.graph.follow', 'follow', true, 'other') | stats count() as n by bucket | sort - n`,
		},
		{
			name: "LogsSorted/CaseGroupBy",
			tbl:  logsSorted,
			ppl:  `source=logs | eval sev_group = case(level == 'error' OR level == 'fatal', 'err', level == 'warn', 'warn', true, source) | stats count() as cnt by sev_group | sort - cnt`,
		},
		{
			name: "LogsArrival/CaseGroupBy",
			tbl:  logsArrival,
			ppl:  `source=logs | eval sev_group = case(level == 'error' OR level == 'fatal', 'err', level == 'warn', 'warn', true, source) | stats count() as cnt by sev_group | sort - cnt`,
		},
		{
			name: "LogsSorted/ComplexEval",
			tbl:  logsSorted,
			ppl:  `source=logs | eval label = coalesce(if(status >= 500, concat(lower(source), ':', substr(level, 1, 3)), null), case(level == 'warn', concat('w:', lower(source)), status == 400, concat('c:', substr(method, 1, 3)), true, lower(source))) | stats count() as cnt by label | sort - cnt`,
		},
		{
			name: "LogsArrival/ComplexEval",
			tbl:  logsArrival,
			ppl:  `source=logs | eval label = coalesce(if(status >= 500, concat(lower(source), ':', substr(level, 1, 3)), null), case(level == 'warn', concat('w:', lower(source)), status == 400, concat('c:', substr(method, 1, 3)), true, lower(source))) | stats count() as cnt by label | sort - cnt`,
		},
		{
			name: "BlueskyArrival/CoalesceChain",
			tbl:  bskyArrival,
			ppl:  `source=bluesky | eval label = coalesce(commit.collection, kind) | stats count() as n by label | sort - n`,
		},
		{
			name: "LogsArrival/DenseNonStrict",
			tbl:  logsArrival,
			ppl:  `source=logs | where status >= 400 and level != 'info' | eval tag = concat_ws(':', source, level) | stats count() as cnt by tag | sort - cnt`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBench(b, tc.tbl, tc.ppl)
		})
	}
}
