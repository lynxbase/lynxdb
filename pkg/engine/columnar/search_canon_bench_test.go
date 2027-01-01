package columnar

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/ir/opt"
)

// buildSearchCanonBenchTable builds a multi-part table with 24 full 16,384-row
// blocks (393,216 rows) including substring false-positive tokens ("disconnect",
// "recharging") in non-matching blocks to reflect real SearchBench 10B behavior.
func buildSearchCanonBenchTable(b *testing.B) (*colstore.Table, []*part.Part, int64) {
	b.Helper()
	rng := rand.New(rand.NewPCG(77113, 77119))
	base := testNow.Add(-1e9).UnixMicro()

	const (
		numParts  = 4
		blockRows = 16_384
	)

	vocab := make([]string, 512)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("tok%03d_%04x", i, rng.Uint32()&0xffff)
	}

	type svcSpec struct {
		name   string
		blocks int
		scopes []string
	}
	specs := []svcSpec{
		{"cart", 2, []string{"otel.cart.service"}},
		{"checkout", 1, []string{"otel.checkout.order", "otel.checkout.grpc"}},
		{"frontend", 2, []string{"otel.frontend.http", "otel.frontend.router", "otel.frontend.rpc"}},
		{"payment", 1, []string{"otel.payment.processor"}},
	}

	var handles []*colstore.Handle
	var rawParts []*part.Part
	var totalBytes int64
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
					scope := sp.scopes[r%len(sp.scopes)]
					w1 := vocab[(r*7+blk*13)&511]
					w2 := vocab[(r*19+pIdx*31)&511]
					var body string
					switch m := (rowID + r*3) % 100; {
					case m < 4 && sp.name == "checkout":
						if r%16 == 0 {
							body = fmt.Sprintf("connexión reset while calling %s %s", w1, w2)
						} else {
							body = fmt.Sprintf("connection reset while calling %s %s", w1, w2)
						}
					case m == 4 && sp.name == "payment":
						body = fmt.Sprintf("chargeback payment failed for order %s %s", w1, w2)
					case m == 8 && sp.name == "frontend":
						body = fmt.Sprintf("upstream timeout reached on %s %s", w1, w2)
					case m == 12:
						// Realistic UTF-8 token in log blocks (e.g. customer/locale names).
						body = fmt.Sprintf("disconnecting café session after recharging %s %s", w1, w2)
					case m < 28:
						// Contains "conn" and "charg" as interior substrings (not prefixes),
						// which match 4-gram filters but are skipped by 4-byte prefix filters.
						body = fmt.Sprintf("disconnecting after recharging session %s %s", w1, w2)
					default:
						body = fmt.Sprintf("healthcheck completed ok %s %s", w1, w2)
					}
					doc := fmt.Appendf(nil,
						`{"Timestamp":%d,"ServiceName":%q,"ScopeName":%q,"Body":%q}`,
						base+int64(rowID)*1000, sp.name, scope, body)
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
		totalBytes += int64(buf.Len())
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
	return tbl, rawParts, totalBytes
}

func BenchmarkSearchCanonicalization(b *testing.B) {
	tbl, parts, totalPartBytes := buildSearchCanonBenchTable(b)
	snap := tbl.Snapshot()
	b.Cleanup(snap.Release)

	pureStringOpts := opt.Options{
		ColumnStats: func(_ *ir.Scan, col string) (opt.ColumnStats, bool) {
			switch col {
			case "Body", "ServiceName", "ScopeName":
				return opt.ColumnStats{PureString: true}, true
			}
			return opt.ColumnStats{}, false
		},
	}

	makeCountPlan := func(cond ir.Expr, optimize bool) exec.Node {
		p := &ir.Plan{
			Root: &ir.Aggregate{
				Input: &ir.Filter{
					Input: &ir.Scan{
						Sources: []ir.Source{{Name: "otel_logs"}},
						Out: ir.OpenSchema(
							ir.Column{Name: "_time", Type: ir.Timestamp},
							ir.Column{Name: "_raw", Type: ir.String},
						),
					},
					Cond: cond,
				},
				Aggs: []ir.NamedAgg{{Name: "cnt", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
			},
		}
		if optimize {
			p, _ = opt.Optimize(p, pureStringOpts)
		}
		node, err := irplan.Plan(p, irplan.Options{Now: testNow})
		if err != nil {
			b.Fatalf("irplan.Plan count (opt=%v): %v\n%s", optimize, err, ir.Render(p))
		}
		return node
	}

	makeGroupByPlan := func(cond ir.Expr, optimize bool) exec.Node {
		p := &ir.Plan{
			Root: &ir.Aggregate{
				Input: &ir.Filter{
					Input: &ir.Scan{
						Sources: []ir.Source{{Name: "otel_logs"}},
						Out: ir.OpenSchema(
							ir.Column{Name: "_time", Type: ir.Timestamp},
							ir.Column{Name: "_raw", Type: ir.String},
						),
					},
					Cond: cond,
				},
				Groups: []ir.NamedExpr{{Name: "ScopeName", Expr: ir.Field("ScopeName")}},
				Aggs:   []ir.NamedAgg{{Name: "cnt", Agg: &ir.AggCall{Func: ir.MustFunc("count"), T: ir.Int}}},
			},
		}
		if optimize {
			p, _ = opt.Optimize(p, pureStringOpts)
		}
		node, err := irplan.Plan(p, irplan.Options{Now: testNow})
		if err != nil {
			b.Fatalf("irplan.Plan (opt=%v): %v\n%s", optimize, err, ir.Render(p))
		}
		return node
	}

	makeBM25Plan := func(cond *ir.Search, optimize bool) exec.Node {
		bm := ir.NewBM25()
		bm.Clauses = []ir.BM25Clause{{Search: cond, Boost: 1}}
		p := &ir.Plan{
			Root: &ir.Limit{
				Count: 100,
				Input: &ir.Sort{
					Keys: []ir.SortKey{{Expr: &ir.FieldRef{Name: "score", T: ir.Float}, Desc: true}},
					Input: &ir.Compute{
						Assigns: []ir.Assign{{Name: "score", Expr: bm}},
						Input: &ir.Filter{
							Input: &ir.Scan{
								Sources: []ir.Source{{Name: "otel_logs"}},
								Out:     ir.OpenSchema(ir.Column{Name: "_time", Type: ir.Timestamp}),
							},
							Cond: cond,
						},
					},
				},
			},
		}
		if optimize {
			p, _ = opt.Optimize(p, pureStringOpts)
		}
		node, err := irplan.Plan(p, irplan.Options{Now: testNow})
		if err != nil {
			b.Fatalf("irplan.Plan BM25 (opt=%v): %v\n%s", optimize, err, ir.Render(p))
		}
		return node
	}

	call := func(name string, args ...ir.Expr) *ir.Call {
		return &ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.Bool}
	}
	strCall := func(name string, args ...ir.Expr) *ir.Call {
		return &ir.Call{Func: ir.MustFunc(name), Args: args, T: ir.String}
	}

	type benchCase struct {
		name   string
		before exec.Node
		after  exec.Node
	}

	cases := []benchCase{
		{
			name:   "Q18_TokenRegex_ConnPrefix_Count",
			before: makeCountPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}, false),
			after:  makeCountPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}, true),
		},
		{
			name:   "Q18_TokenRegex_ConnPrefix_GroupBy",
			before: makeGroupByPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}, false),
			after:  makeGroupByPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}, true),
		},
		{
			name:   "Q18_TokenRegex_ConnPrefix_BM25_Top100",
			before: makeBM25Plan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}, false),
			after:  makeBM25Plan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*"}, true),
		},
		{
			name:   "TokenRegex_PaymentWord_GroupBy",
			before: makeGroupByPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "payment"}, false),
			after:  makeGroupByPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "payment"}, true),
		},
		{
			name:   "TokenRegex_Alternation_GroupBy",
			before: makeGroupByPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*|charg.*"}, false),
			after:  makeGroupByPlan(&ir.Search{Mode: ir.SearchTokenRegex, Field: "Body", Pattern: "conn.*|charg.*"}, true),
		},
		{
			name:   "RegexpMatch_CI_Timeout_GroupBy",
			before: makeGroupByPlan(call("regexp_match", ir.Field("Body"), ir.StringLit("(?i)timeout")), false),
			after:  makeGroupByPlan(call("regexp_match", ir.Field("Body"), ir.StringLit("(?i)timeout")), true),
		},
		{
			name:   "LowerLike_ConnPrefix_GroupBy",
			before: makeGroupByPlan(call("like", strCall("lower", ir.Field("Body")), ir.StringLit("conn%"), ir.BoolLit(true)), false),
			after:  makeGroupByPlan(call("like", strCall("lower", ir.Field("Body")), ir.StringLit("conn%"), ir.BoolLit(true)), true),
		},
		{
			name:   "Like_ExactServiceName_GroupBy",
			before: makeGroupByPlan(call("like", ir.Field("ServiceName"), ir.StringLit("frontend"), ir.BoolLit(true)), false),
			after:  makeGroupByPlan(call("like", ir.Field("ServiceName"), ir.StringLit("frontend"), ir.BoolLit(true)), true),
		},
	}

	for _, tc := range cases {
		for _, mode := range []struct {
			label string
			node  exec.Node
		}{
			{"Before", tc.before},
			{"After", tc.after},
		} {
			b.Run("Hot/"+tc.name+"/"+mode.label, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					res, err := exec.Run(context.Background(), snap, mode.node, exec.Options{Workers: 1})
					if err != nil {
						b.Fatal(err)
					}
					if res.Rows == 0 {
						b.Fatal("empty result")
					}
				}
				b.ReportMetric(float64(totalPartBytes), "part-B")
			})
		}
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

	for _, tc := range cases {
		for _, mode := range []struct {
			label string
			node  exec.Node
		}{
			{"Before", tc.before},
			{"After", tc.after},
		} {
			b.Run("ColdAhead/"+tc.name+"/"+mode.label, func(b *testing.B) {
				b.ReportAllocs()
				var sumBytes, sumCalls int64
				iters := 0
				for b.Loop() {
					for _, p := range parts {
						p.ForgetReadAhead()
					}
					aheadBytes.Store(0)
					aheadCalls.Store(0)
					res, err := exec.Run(context.Background(), snap, mode.node, exec.Options{Workers: 4})
					if err != nil {
						b.Fatal(err)
					}
					if res.Rows == 0 {
						b.Fatal("empty result")
					}
					sumBytes += aheadBytes.Load()
					sumCalls += aheadCalls.Load()
					iters++
				}
				if iters > 0 {
					b.ReportMetric(float64(sumBytes)/float64(iters), "ahead-B/op")
					b.ReportMetric(float64(sumCalls)/float64(iters), "ahead-ops/op")
				}
			})
		}
	}
}
