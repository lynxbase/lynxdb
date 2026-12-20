package columnar

import (
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

// An IN subquery of more strings than a filter takes as alternatives, in a
// where above stats, runs in the columnar plan.
func TestLongInSubqueriesAboveStatsRunColumnar(t *testing.T) {
	t.Parallel()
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

// Subsearch IN and NOT IN lists containing all-digit and scientific-notation
// hex TraceIds stay on the columnar path and match exact row counts across
// list sizes below 16, above 16, and above 256.
func TestSubqueryInWithNumericTraceIds(t *testing.T) {
	t.Parallel()
	var docs []string
	// Build 320 distinct TraceIds including an all-digit 32-char ID, a
	// scientific-notation hex ID, and an out-of-range sci-notation ID.
	traces := make([]string, 320)
	traces[0] = "12345678901234567890123456789012"
	traces[1] = "1234567890123456789012345678e012"
	traces[2] = "1234567890123456789012345678e308"
	traces[3] = "00000000000000000000000000000123"
	for i := 4; i < len(traces); i++ {
		traces[i] = fmt.Sprintf("abcdef0123456789abcdef012345%04x", i)
	}
	baseMicro := testNow.Add(-1e9).UnixMicro()
	idx := 0
	for i, tid := range traces {
		// payment holds all 320 TraceIds; frontend holds even-indexed TraceIds,
		// half with "failed" in Body.
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":"payment","TraceId":%q,"Body":"payment ok","n":%d}`, baseMicro+int64(idx), tid, i))
		idx++
		if i%2 == 0 {
			body := "frontend ok"
			if i%4 == 0 {
				body = "frontend request failed"
			}
			docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":"frontend","TraceId":%q,"Body":%q,"n":%d}`, baseMicro+int64(idx), tid, body, i))
			idx++
		}
	}
	// Also add empty TraceId rows in frontend to exercise TraceId != ''.
	for range 10 {
		docs = append(docs, fmt.Sprintf(`{"ts":%d,"ServiceName":"frontend","TraceId":"","Body":"frontend request failed","n":999}`, baseMicro+int64(idx)))
		idx++
	}
	tables := testTables{"otel_logs": tableOf(t, docs...)}

	cases := []struct {
		name string
		ppl  string
		want int64
	}{
		{
			name: "subsearch_small_10_with_numeric_ids",
			ppl:  `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' AND n < 10 | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as c`,
			want: 3, // n = 0, 4, 8
		},
		{
			name: "subsearch_30_with_numeric_ids",
			ppl:  `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' AND n < 30 | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as c`,
			want: 8, // n = 0, 4, 8, 12, 16, 20, 24, 28
		},
		{
			name: "subsearch_320_with_numeric_ids",
			ppl:  `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId IN [ source=otel_logs | where TraceId != '' AND ServiceName = 'payment' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as c`,
			want: 80, // 320 / 4
		},
		{
			name: "subsearch_not_in_30_with_numeric_ids",
			ppl:  `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId NOT IN [ source=otel_logs | where ServiceName = 'payment' AND n < 30 | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as c`,
			want: 72, // 80 - 8
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			compiled, err := query.Compile(tc.ppl)
			if err != nil {
				t.Fatal(err)
			}
			res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
			if err != nil {
				t.Fatal(err)
			}
			if !res.Columnar {
				t.Fatalf("expected columnar execution")
			}
			rows := res.Maps()
			if len(rows) != 1 || rows[0]["c"].AsInt() != tc.want {
				t.Fatalf("got %v, want %d", rows, tc.want)
			}
		})
	}
}

type panicTables struct {
	testTables
}

func (p panicTables) Snapshot(name string) (*colstore.Snapshot, bool) {
	if name == "broken" {
		panic("subquery")
	}
	return p.testTables.Snapshot(name)
}

func TestSubqueryPanicReleasesMemory(t *testing.T) {
	t.Parallel()
	c, err := query.Compile(`source=logs | where host IN [source=hosts | fields host] AND host IN [source=broken | fields host]`)
	if err != nil {
		t.Fatal(err)
	}
	for _, noSet := range []bool{false, true} {
		budget := mem.NewBudget(0, nil)
		ctx := mem.WithBudget(t.Context(), budget)
		func() {
			defer func() {
				if v := recover(); v != "subquery" {
					t.Fatalf("expected subquery panic, got %v", v)
				}
			}()
			_, _ = Run(ctx, c.Plan, panicTables{testData(t)}, Options{Now: testNow, noValueSet: noSet})
		}()
		if budget.Used() != 0 || budget.Peak() == 0 {
			t.Fatalf("noValueSet %t: memory after panic %d bytes, peak %d", noSet, budget.Used(), budget.Peak())
		}
	}
}
