package columnar

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func buildSemiJoinDCBenchTables(b *testing.B, rows int) testTables {
	b.Helper()
	rng := rand.New(rand.NewPCG(28401, 28402))
	base := testNow.Add(-1e9).UnixMicro()

	const digits = "0123456789abcdef"
	distinctTraces := rows / 2
	traces := make([]string, distinctTraces)
	var hbuf [32]byte
	for i := range traces {
		for j := range hbuf {
			hbuf[j] = digits[rng.IntN(16)]
		}
		traces[i] = string(hbuf[:])
	}

	const blockRows = 16384
	const numParts = 4
	perPart := (rows + numParts - 1) / numParts
	// Services in ascending sort order so Ordered: true parts are validly keyed.
	type svcSpec struct {
		name  string
		share int
		pool  int
	}
	specs := []svcSpec{
		{"cart", 65, distinctTraces},
		{"frontend", 25, distinctTraces / 2},
		{"payment", 10, distinctTraces / 5},
	}

	var handles []*colstore.Handle
	rowID := 0
	for partIdx := 0; partIdx < numParts; partIdx++ {
		partN := min(perPart, rows-partIdx*perPart)
		if partN <= 0 {
			break
		}
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{
			SortKey: []string{"ServiceName"},
			Ordered: true,
		})
		block := shred.NewBatch(shred.Options{TimeField: "ts"})
		flushBlock := func() {
			if block.Rows == 0 {
				return
			}
			if err := w.WriteBatch(block); err != nil {
				b.Fatal(err)
			}
			block.Reset()
		}
		for _, sp := range specs {
			n := partN * sp.share / 100
			for j := 0; j < n; j++ {
				var traceID string
				if j%5 != 0 {
					traceID = traces[rng.IntN(sp.pool)]
				}
				var body string
				switch r := rowID % 100; {
				case r < 3:
					body = "checkout payment failed while authorizing order transaction timeout"
				case r < 15:
					body = "order failed during inventory reservation retry exhausted"
				case r < 20:
					body = "payment settled successfully for customer checkout invoice"
				case r < 45:
					body = "cart order item updated in session cache store"
				default:
					body = "service healthcheck heartbeat completed with status ok"
				}
				doc := fmt.Appendf(nil, `{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`,
					base+int64(rowID), sp.name, traceID, body)
				if err := block.AddJSON(doc, 0); err != nil {
					b.Fatal(err)
				}
				rowID++
				if block.Rows == blockRows {
					flushBlock()
				}
			}
		}
		flushBlock()
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			b.Fatal(err)
		}
		handles = append(handles, colstore.NewHandle(p, nil))
	}
	tbl := colstore.NewTable()
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(tbl.Close)

	return testTables{"otel_logs": tbl}
}

func BenchmarkSemiJoinExistsDistinctCount(b *testing.B) {
	const rows = 400_000
	tables := buildSemiJoinDCBenchTables(b, rows)

	cases := []struct {
		name      string
		dialect   query.Dialect
		ppl       string
		threshold int
	}{
		{
			name:      "PPL_FusedAndSelected",
			dialect:   query.DialectPPL,
			ppl:       `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId IN [ source=otel_logs | where TraceId != '' AND ServiceName = 'payment' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as d`,
			threshold: 40_000_000,
		},
		{
			name:      "PPL_RowsSelected",
			dialect:   query.DialectPPL,
			ppl:       `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match(Body, 'failed') AND TraceId IN [ source=otel_logs | where TraceId != '' AND ServiceName = 'payment' | stats count() by TraceId | fields TraceId ] | stats count() as c`,
			threshold: 40_000_000,
		},
		{
			name:      "PPL_PhraseAndInSet",
			dialect:   query.DialectPPL,
			ppl:       `source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' AND match_phrase(Body, 'payment failed') AND TraceId IN [ source=otel_logs | where TraceId != '' AND ServiceName = 'payment' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as d`,
			threshold: 40_000_000,
		},
		{
			name:      "PPL_PartitionedIntersect",
			dialect:   query.DialectPPL,
			ppl:       `source=otel_logs | where TraceId != '' AND match(Body, 'failed') AND match(Body, 'order') AND TraceId IN [ source=otel_logs | where ServiceName = 'cart' | fields TraceId ] | stats dc(TraceId) as d`,
			threshold: 25_000,
		},
		{
			name:      "SQL_Exists_PartitionedIntersect",
			dialect:   query.DialectSQL,
			ppl:       `SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_all(['failed', 'order'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'cart')`,
			threshold: 25_000,
		},
		{
			name:      "SQL_Exists_BelowThreshold",
			dialect:   query.DialectSQL,
			ppl:       `SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_any(['error', 'failed'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
			threshold: 40_000_000,
		},
		{
			name:      "PPL_SwapSelective",
			dialect:   query.DialectPPL,
			ppl:       `source=otel_logs | where TraceId != '' AND ServiceName = 'payment' AND TraceId IN [ source=otel_logs | where TraceId != '' AND ServiceName = 'cart' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as d`,
			threshold: 40_000_000,
		},
		{
			name:      "PPL_SwapTextFilter",
			dialect:   query.DialectPPL,
			ppl:       `source=otel_logs | where TraceId != '' AND match(Body, 'payment') AND TraceId IN [ source=otel_logs | where TraceId != '' AND ServiceName = 'frontend' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as d`,
			threshold: 40_000_000,
		},
	}

	oldThresh := valueSetCardinalityThreshold
	b.Cleanup(func() { valueSetCardinalityThreshold = oldThresh })

	for _, tc := range cases {
		compiled, err := query.CompileWith(tc.ppl, query.Options{Dialect: tc.dialect})
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			valueSetCardinalityThreshold = tc.threshold
			b.ReportAllocs()
			for b.Loop() {
				res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() != 1 {
					b.Fatalf("rows = %d, want 1", res.Len())
				}
			}
		})
	}
}
