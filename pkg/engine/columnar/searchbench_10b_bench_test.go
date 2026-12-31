package columnar

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func buildSearchBench10BMicroTables(b *testing.B) (testTables, []*part.Part) {
	b.Helper()
	rng := rand.New(rand.NewPCG(91054, 91088))
	base := testNow.Add(-1e9).UnixMicro()

	const (
		rows      = 393_216 // 24 full 16,384-row blocks across 4 parts
		numParts  = 4
		blockRows = 16_384
		digits    = "0123456789abcdef"
	)

	distinctTraces := rows / 8
	traces := make([]string, distinctTraces)
	var hbuf [32]byte
	for i := range traces {
		for j := range hbuf {
			hbuf[j] = digits[rng.IntN(16)]
		}
		traces[i] = string(hbuf[:])
	}

	// Extra background words ensure Body's grouped WordIndex exceeds 8 KiB
	// (multi-section secCount > 1) just like real 10B otel_logs blocks.
	vocab := make([]string, 512)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok%03d_%04x", i, rng.Uint32()&0xffff)
	}

	type svcSpec struct {
		name   string
		blocks int // per part (total 6 blocks/part * 4 parts = 24 blocks)
		scopes []string
		pool   int
	}
	// Ascending ServiceName order so Ordered: true parts have valid sort keys.
	specs := []svcSpec{
		{"cart", 2, []string{"otel.cart.service"}, distinctTraces},
		{"checkout", 1, []string{"otel.checkout.order", "otel.checkout.grpc"}, distinctTraces / 2},
		{"frontend", 2, []string{"otel.frontend.http", "otel.frontend.router", "otel.frontend.rpc"}, distinctTraces},
		{"payment", 1, []string{"otel.payment.processor"}, distinctTraces / 5},
	}
	sevs := [4]string{"INFO", "INFO", "WARN", "ERROR"}

	var handles []*colstore.Handle
	var rawParts []*part.Part
	rowID := 0
	for pIdx := 0; pIdx < numParts; pIdx++ {
		var buf bytes.Buffer
		pw := part.NewWriter(&buf, part.Options{
			SortKey: []string{"ServiceName"},
			Ordered: true,
		})
		batch := shred.NewBatch(shred.Options{TimeField: "Timestamp"})
		for _, sp := range specs {
			for blk := 0; blk < sp.blocks; blk++ {
				for r := 0; r < blockRows; r++ {
					var traceID string
					if r%7 != 0 {
						// Cluster 4 adjacent logs on the same trace within a service.
						traceID = traces[(rng.IntN(sp.pool/4)*4+(r&3))%sp.pool]
					}
					scope := sp.scopes[0]
					if len(sp.scopes) > 1 {
						scope = sp.scopes[r%len(sp.scopes)]
					}
					sev := sevs[(r+blk)&3]
					w1 := vocab[(r*7+blk*13)&511]
					w2 := vocab[(r*19+pIdx*31)&511]
					var body string
					switch m := (rowID + r*3) % 100; {
					case m == 0:
						body = fmt.Sprintf("checkout failed to place order for item %s %s", w1, w2)
					case m < 6 && (sp.name == "checkout" || sp.name == "frontend"):
						body = fmt.Sprintf("upstream connection reset while calling %s %s", w1, w2)
					case m == 6 && (sp.name == "checkout" || sp.name == "frontend"):
						body = fmt.Sprintf("upstream conection timeout on %s %s", w1, w2)
					case m < 16:
						body = fmt.Sprintf("request failed during order validation %s %s", w1, w2)
					case m < 28:
						body = fmt.Sprintf("handler returned error status to caller %s %s", w1, w2)
					case m < 45:
						body = fmt.Sprintf("try to place reservation in cache %s %s", w1, w2)
					case m < 62:
						body = fmt.Sprintf("order status sent to client %s %s", w1, w2)
					default:
						body = fmt.Sprintf("healthcheck completed ok %s %s", w1, w2)
					}
					doc := fmt.Appendf(nil,
						`{"Timestamp":%d,"ServiceName":%q,"SeverityText":%q,"ScopeName":%q,"TraceId":%q,"Body":%q}`,
						base+int64(rowID)*1000, sp.name, sev, scope, traceID, body)
					if err := batch.AddJSON(doc, 0); err != nil {
						b.Fatal(err)
					}
					rowID++
				}
				if err := pw.WriteBatch(batch); err != nil {
					b.Fatal(err)
				}
				batch.Reset()
			}
		}
		if err := pw.Close(); err != nil {
			b.Fatal(err)
		}
		p, err := part.Open(buf.Bytes())
		if err != nil {
			b.Fatal(err)
		}
		rawParts = append(rawParts, p)
		handles = append(handles, colstore.NewHandle(p, nil))
	}

	tbl := colstore.NewTable()
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(tbl.Close)

	return testTables{"otel_logs": tbl}, rawParts
}

var searchBench10BQueries = []struct {
	name string
	sql  string
}{
	{
		name: "Q06_Count_Any",
		sql:  `SELECT count(*) FROM otel_logs WHERE Body @@ ts_any(['error', 'failed'])`,
	},
	{
		name: "Q54_GroupBySev_Any",
		sql:  `SELECT SeverityText, count(*) AS cnt FROM otel_logs WHERE Body @@ ts_any(['error', 'failed']) GROUP BY SeverityText ORDER BY cnt DESC`,
	},
	{
		name: "Q57_GroupByScope_Any_Top20",
		sql:  `SELECT ScopeName, count(*) AS cnt FROM otel_logs WHERE Body @@ ts_any(['error', 'failed']) GROUP BY ScopeName ORDER BY cnt DESC LIMIT 20`,
	},
	{
		name: "Q59_GroupByScope_Lev1",
		sql:  `SELECT ScopeName, count(*) AS cnt FROM otel_logs WHERE Body @@ ts_levenshtein('connection', 1) GROUP BY ScopeName ORDER BY cnt DESC LIMIT 20`,
	},
	{
		name: "Q60_GroupByScope_Any",
		sql:  `SELECT ScopeName, count(*) AS cnt FROM otel_logs WHERE Body @@ ts_any(['error', 'failed']) GROUP BY ScopeName`,
	},
	{
		name: "Q67_GroupBySevScope_Any_Top20",
		sql:  `SELECT SeverityText, ScopeName, count(*) AS cnt FROM otel_logs WHERE Body @@ ts_any(['error', 'failed']) GROUP BY SeverityText, ScopeName ORDER BY cnt DESC LIMIT 20`,
	},
	{
		name: "Q85_Exists_Any_Payment",
		sql:  `SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_any(['error', 'failed'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
	},
	{
		name: "Q86_Exists_Phrase_Payment",
		sql:  `SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_phrase('failed', 'to', 'place', 'order')) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`,
	},
	{
		name: "Q88_Exists_All_Cart",
		sql:  `SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs WHERE TraceId <> '' AND Body @@ ts_all(['failed', 'order'])) a WHERE EXISTS (SELECT 1 FROM otel_logs b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'cart')`,
	},
}

func BenchmarkSearchBench10BQueries(b *testing.B) {
	tables, parts := buildSearchBench10BMicroTables(b)

	for _, tc := range searchBench10BQueries {
		compiled, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}
		b.Run("Hot/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() == 0 {
					b.Fatalf("%s returned 0 rows", tc.name)
				}
			}
		})
	}

	var aheadBytes, aheadCalls atomic.Int64
	for _, p := range parts {
		p.SetReadAhead(func(_, n int) {
			aheadBytes.Add(int64(n))
			aheadCalls.Add(1)
		})
	}
	b.Cleanup(func() {
		for _, p := range parts {
			p.SetReadAhead(nil)
		}
	})

	for _, tc := range searchBench10BQueries {
		compiled, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}
		b.Run("ColdAhead/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var totalBytes, totalCalls int64
			iters := 0
			for b.Loop() {
				for _, p := range parts {
					p.ForgetReadAhead()
				}
				aheadBytes.Store(0)
				aheadCalls.Store(0)
				res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, Workers: 4})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() == 0 {
					b.Fatalf("%s returned 0 rows", tc.name)
				}
				totalBytes += aheadBytes.Load()
				totalCalls += aheadCalls.Load()
				iters++
			}
			if iters > 0 {
				b.ReportMetric(float64(totalBytes)/float64(iters), "ahead-B/op")
				b.ReportMetric(float64(totalCalls)/float64(iters), "ahead-ops/op")
			}
		})
	}
}
