package exec_test

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func runPPLBenchWithHeld(b *testing.B, tbl *colstore.Table, ppl string) {
	b.Helper()
	plan, err := pplPlan(ppl, time.Date(2026, 2, 15, 0, 0, 0, 0, time.UTC))
	if err != nil {
		b.Fatalf("plan %q: %v", ppl, err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	opts := exec.Options{Workers: 1}
	if _, err := exec.Run(context.Background(), snap, plan, opts); err != nil {
		b.Fatalf("warm %q: %v", ppl, err)
	}
	var held int64
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		res, err := exec.Run(context.Background(), snap, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		held = res.Stats.HeldBytes
	}
	b.ReportMetric(float64(held), "held-B")
}

func BenchmarkRegexExtract(b *testing.B) {
	const rows = 65536
	logsArrival, _ := benchLogsTables(b, rows)

	cases := []struct {
		name string
		ppl  string
	}{
		{
			name: "Dict/Rex3GroupsStats",
			ppl:  `source=logs | rex field=msg "(?<w1>\w+) (?<w2>\w+) (?<w3>\w+)" | stats count() as n by w1, w2, w3`,
		},
		{
			name: "Dict/Rex3GroupsPartialStats",
			ppl:  `source=logs | rex field=msg "(?<kind>connection|timeout|failed) .+/(?<svc>user_\w+)/(?<ep>\w+)" | stats count() as n by kind, svc, ep`,
		},
		{
			name: "Dict/Parse3GroupsStats",
			ppl:  `source=logs | parse msg '(?<w1>\w+) (?<w2>\w+) (?<w3>\w+)' | stats count() as n by w1, w2, w3`,
		},
		{
			name: "Dict/Parse3GroupsPartialStats",
			ppl:  `source=logs | parse msg '(?<kind>connection|timeout|failed) .+/(?<svc>user_\w+)/(?<ep>\w+)' | stats count() as n by kind, svc, ep`,
		},
		{
			name: "Dict/Grok3GroupsWhereStats",
			ppl:  `source=logs | grok path '/%{WORD:root}/%{WORD:ver}/%{WORD:res}' | where res != 'health' | stats count() as n by root, ver, res`,
		},
		{
			name: "Flat/Rex3GroupsStats",
			ppl:  `source=logs | rex field=trace_id "(?<pfx>[a-z]+)-(?<hi>[0-9a-f]{2})(?<mid>[0-9a-f]{2})" | stats count() as n by pfx, hi, mid`,
		},
		{
			name: "Flat/Parse3GroupsWhereStats",
			ppl:  `source=logs | parse trace_id '(?<pfx>[a-z]+)-(?<hi>[0-9a-f]{2})(?<mid>[0-9a-f]{2})' | where hi != '00' | stats count() as n by pfx, hi, mid`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBenchWithHeld(b, logsArrival, tc.ppl)
		})
	}
}

func BenchmarkScalarCSE(b *testing.B) {
	const rows = 65536
	logsArrival, _ := benchLogsTables(b, rows)

	cases := []struct {
		name string
		ppl  string
	}{
		{
			name: "Flat/WhereAndStats",
			ppl:  `source=logs | eval bucket = concat(substr(trace_id, 1, 8), ':', lower(level)) | where bucket != 'trace-00:error' | stats count() as n by bucket`,
		},
		{
			name: "Flat/ReplaceWhereAndStats",
			ppl:  `source=logs | eval r = replace(substr(trace_id, 1, 8), 'trace', 'tr') | where r != 'tr-00' | stats count() as n by r`,
		},
		{
			name: "Flat/AliasedEvalStats",
			ppl:  `source=logs | eval k = concat(substr(trace_id, 1, 7), ':', level) | eval k2 = k | stats count() as n by k, k2`,
		},
		{
			name: "Flat/RepeatedSubexpr",
			ppl:  `source=logs | eval s = concat(upper(substr(trace_id, 1, 7)), '-', upper(substr(trace_id, 1, 7))) | stats count() as n by s`,
		},
		{
			name: "Dict/WhereAndStats",
			ppl:  `source=logs | eval tag = concat(lower(source), ':', substr(msg, 1, 8)) | where tag != 'api-gw:request ' | stats count() as n by tag`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBenchWithHeld(b, logsArrival, tc.ppl)
		})
	}
}
