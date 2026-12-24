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

func buildSemiJoinBenchTables(b *testing.B, totalRows int) Tables {
	b.Helper()
	rng := rand.New(rand.NewPCG(201, 2026))
	const numTraces = 120_000
	traces := make([]string, numTraces)
	for i := range traces {
		traces[i] = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
	}

	const blockRows = 32_768
	const partBlocks = 4
	const partRows = blockRows * partBlocks
	tbl := colstore.NewTable()
	b.Cleanup(tbl.Close)

	baseMicro := testNow.Add(-1e9).UnixMicro()
	var handles []*colstore.Handle
	for offset := 0; offset < totalRows; offset += partRows {
		partEnd := min(offset+partRows, totalRows)
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{})
		for bOff := offset; bOff < partEnd; bOff += blockRows {
			bEnd := min(bOff+blockRows, partEnd)
			batch := shred.NewBatch(shred.Options{TimeField: "ts"})
			for i := bOff; i < bEnd; i++ {
				r := rng.IntN(100)
				var svc string
				var tid string
				switch {
				case r < 43:
					svc = "cart"
					// cart spans a large share of traces.
					tid = traces[rng.IntN(numTraces)]
				case r < 51:
					svc = "payment"
					// payment spans a smaller subset of traces (~15k).
					tid = traces[rng.IntN(15_000)]
				case r < 71:
					svc = "frontend"
					tid = traces[rng.IntN(numTraces)]
				case r < 86:
					svc = "auth"
					tid = traces[rng.IntN(numTraces)]
				default:
					svc = "shipping"
					tid = traces[rng.IntN(numTraces)]
				}
				body := "request completed ok"
				switch rng.IntN(40) {
				case 0:
					body = "request error talking to backend"
				case 1:
					body = "operation failed with timeout"
				}
				doc := fmt.Sprintf(`{"ts":%d,"ServiceName":%q,"TraceId":%q,"Body":%q}`, baseMicro+int64(i), svc, tid, body)
				if err := batch.AddJSON([]byte(doc), 0); err != nil {
					b.Fatal(err)
				}
			}
			if err := w.WriteBatch(batch); err != nil {
				b.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			b.Fatal(err)
		}
		handles = append(handles, colstore.NewHandle(p, nil))
	}
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	return testTables{"otel_logs": tbl}
}

func BenchmarkSemiJoinForms(b *testing.B) {
	tables := buildSemiJoinBenchTables(b, 500_000)

	cases := []struct {
		name string
		ppl  string
	}{
		{
			name: "IN_stats_by_fields",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' | stats count() by TraceId | fields TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "IN_fields_only",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' | fields TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "IN_dedup_fields",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'payment' | dedup TraceId | fields TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "IN_swapped_big_subquery_dc",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'cart' | fields TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "IN_unswapped_small_subquery_dc",
			ppl:  `source=otel_logs | where TraceId != '' AND ServiceName = 'cart' AND TraceId IN [ source=otel_logs | where match(Body, 'error failed') | fields TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "IN_swapped_big_subquery_count",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId IN [ source=otel_logs | where ServiceName = 'cart' | fields TraceId ] | stats count() as c`,
		},
		{
			name: "Dedup_IN_count",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | dedup TraceId | where TraceId IN [ source=otel_logs | where ServiceName = 'payment' | fields TraceId ] | stats count() as c`,
		},
		{
			name: "LeftSemiJoin_dc",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left semi join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'payment' ] | stats dc(TraceId) as c`,
		},
		{
			name: "LeftAntiJoin_dc",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left anti join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'payment' ] | stats dc(TraceId) as c`,
		},
		{
			name: "NotIn_dc",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') AND TraceId NOT IN [ source=otel_logs | where ServiceName = 'payment' | dedup TraceId | fields TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "Exists_dc",
			ppl:  `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "Exists_swapped_big_subquery_dc",
			ppl:  `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where exists [ source=otel_logs as b | where b.ServiceName = 'cart' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "Exists_unswapped_small_subquery_dc",
			ppl:  `source=otel_logs as a | where a.TraceId != '' AND a.ServiceName = 'cart' | where exists [ source=otel_logs as b | where match(b.Body, 'error failed') AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "NotExists_dc",
			ppl:  `source=otel_logs as a | where a.TraceId != '' AND match(a.Body, 'error failed') | where not exists [ source=otel_logs as b | where b.ServiceName = 'payment' AND a.TraceId = b.TraceId ] | stats dc(TraceId) as c`,
		},
		{
			name: "LeftSemiJoin_swapped_big_subquery_dc",
			ppl:  `source=otel_logs | where TraceId != '' AND match(Body, 'error failed') | left semi join left=a right=b on a.TraceId = b.TraceId [ source=otel_logs | where ServiceName = 'cart' ] | stats dc(TraceId) as c`,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		compiled, err := query.Compile(tc.ppl)
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := Run(ctx, compiled.Plan, tables, Options{Now: testNow})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() != 1 {
					b.Fatalf("unexpected len %d", res.Len())
				}
			}
		})
	}
}
