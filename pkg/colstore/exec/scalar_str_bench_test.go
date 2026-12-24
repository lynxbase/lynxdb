package exec_test

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func benchOTelTable(b *testing.B, rows int) *colstore.Table {
	b.Helper()
	services := []string{"frontend", "checkout", "payment", "cart", "shipping", "currency", "product", "ad", "email", "auth"}
	severities := []string{"INFO", "WARN", "ERROR", "DEBUG", "TRACE"}
	var buf bytes.Buffer
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&buf,
			`{"ts":%d,"ServiceName":%q,"SeverityText":%q,"TraceId":"%016x%016x","Body":"Request handled for user_%d on endpoint /api/v1/orders/%d status=200 OK"}`+"\n",
			1_700_000_000_000_000_000+int64(i)*1000,
			services[i%len(services)],
			severities[(i/7)%len(severities)],
			uint64(i)*0x9e3779b97f4a7c15, uint64(i)^0xbf58476d1ce4e5b9,
			i, i%100000,
		)
	}
	docs := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte{'\n'})

	return buildTable(b, docs, "ts", layout{name: "otel", blockRows: 16384, parts: 1})
}

func BenchmarkNativeStringOps(b *testing.B) {
	const rows = 65536
	otel := benchOTelTable(b, rows)
	bskyArrival, bskySorted := benchBlueskyTables(b, rows)

	cases := []struct {
		name string
		tbl  *colstore.Table
		ppl  string
	}{
		{
			name: "OTel/ConcatDualDictLower",
			tbl:  otel,
			ppl:  `source=otel | eval k = concat(ServiceName, ':', lower(SeverityText)) | stats count() as n by k`,
		},
		{
			name: "BlueskySorted/Concat3Cols",
			tbl:  bskySorted,
			ppl:  `source=bluesky | eval k = concat(kind, ':', commit.operation, ':', commit.collection) | stats count() as n by k`,
		},
		{
			name: "BlueskyArrival/Concat3Cols",
			tbl:  bskyArrival,
			ppl:  `source=bluesky | eval k = concat(kind, ':', commit.operation, ':', commit.collection) | stats count() as n by k`,
		},
		{
			name: "OTel/FlatLowerBody",
			tbl:  otel,
			ppl:  `source=otel | eval lb = lower(Body) | stats count(lb) as n`,
		},
		{
			name: "OTel/FlatUpperBody",
			tbl:  otel,
			ppl:  `source=otel | eval ub = upper(Body) | stats count(ub) as n`,
		},
		{
			name: "OTel/FlatSubstrTraceId",
			tbl:  otel,
			ppl:  `source=otel | eval pfx = substr(TraceId, 1, 8) | stats count(pfx) as n`,
		},
		{
			name: "OTel/FlatConcatTraceBody",
			tbl:  otel,
			ppl:  `source=otel | eval tb = concat(TraceId, ':', Body) | stats count(tb) as n`,
		},
		{
			name: "OTel/CombinedEval",
			tbl:  otel,
			ppl:  `source=otel | eval label = coalesce(if(SeverityText == 'ERROR', concat(ServiceName, ':', lower(SeverityText)), null), case(SeverityText == 'WARN', concat('w:', substr(TraceId, 1, 8)), true, lower(ServiceName))) | stats count() as n by label`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			runPPLBenchWithHeld(b, tc.tbl, tc.ppl)
		})
	}
}

func BenchmarkNativeStringOpsVsLegacy(b *testing.B) {
	const rows = 65536
	otel := benchOTelTable(b, rows)
	snap := otel.Snapshot()
	defer snap.Release()
	opts := exec.Options{Workers: 1}

	runPlan := func(b *testing.B, plan exec.Node) {
		b.Helper()
		if _, err := exec.Run(context.Background(), snap, plan, opts); err != nil {
			b.Fatal(err)
		}
		var held int64
		b.ResetTimer()
		b.ReportAllocs()
		for b.Loop() {
			res, err := exec.Run(context.Background(), snap, plan, opts)
			if err != nil {
				b.Fatal(err)
			}
			held = res.Stats.HeldBytes
		}
		b.ReportMetric(float64(held), "held-B")
	}

	b.Run("FlatLower/Native", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count, Arg: exec.Lower(anyOf("Body"))}},
		})
	})
	b.Run("FlatLower/Legacy", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count, Arg: fn("lower", anyOf("Body"))}},
		})
	})
	b.Run("FlatSubstr/Native", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count, Arg: exec.Substr(anyOf("TraceId"), exec.Int(1), exec.Int(8))}},
		})
	})
	b.Run("FlatSubstr/Legacy", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count, Arg: fn("substring", anyOf("TraceId"), exec.Int(1), exec.Int(8))}},
		})
	})
	b.Run("FlatConcat/Native", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count, Arg: exec.Concat(anyOf("TraceId"), exec.Str(":"), anyOf("Body"))}},
		})
	})
	b.Run("FlatConcat/Legacy", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count, Arg: fn("concat", anyOf("TraceId"), exec.Str(":"), anyOf("Body"))}},
		})
	})
	b.Run("DualDictConcatLower/Native", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{named("k", exec.Concat(anyOf("ServiceName"), exec.Str(":"), exec.Lower(anyOf("SeverityText"))))},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		})
	})
	b.Run("DualDictConcatLower/Legacy", func(b *testing.B) {
		runPlan(b, &exec.Aggregate{
			Input: &exec.Scan{},
			Keys:  []exec.Named{named("k", fn("concat", anyOf("ServiceName"), exec.Str(":"), fn("lower", anyOf("SeverityText"))))},
			Aggs:  []exec.Agg{{Name: "n", Func: exec.Count}},
		})
	})
}
