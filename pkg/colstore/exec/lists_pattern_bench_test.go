package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// BenchmarkWordIndexPatternQueries measures end-to-end query latency,
// allocations, and held memory for single-token glob, suffix, substring,
// fuzzy, token-regex, and prefix predicates over an 8-block OTel-like log store.
func BenchmarkWordIndexPatternQueries(b *testing.B) {
	r := rand.New(rand.NewSource(280))
	const numDocs = 65536 // 8 blocks of 8,192 rows
	docs := make([][]byte, numDocs)
	templates := []string{
		"request handled cleanly with status 200 latency 12ms",
		"worker poll batch completed without errors in 4ms",
		"cache miss on user session key fetching from upstream",
		"database connection reset by peer during query execution",
		"upstream connections pool saturated waiting for slot",
		"health check probe succeeded for checkout service",
		"operation timed out waiting for downstream response",
		"authentication failed for token signature verification",
		"payment processing completed for order batch summary",
		"grpc stream closed cleanly after response delivery",
	}
	for i := range docs {
		blk := i / 8192
		var tpl string
		if blk%2 == 0 {
			tpl = templates[r.Intn(len(templates))]
		} else {
			tpl = templates[r.Intn(2)]
			if r.Intn(4) == 0 {
				tpl = templates[5]
			}
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"service":"svc-%d","body":"%s trace=%016x span=%016x"}`,
			1_700_000_000_000_000+int64(i)*1000, blk%4, tpl, r.Uint64(), r.Uint64())
	}
	snap := buildTable(b, docs, "ts", layout{blockRows: 8192, parts: 1}).Snapshot()
	defer snap.Release()

	mustGlob := func(s string) tokenfilter.Pattern {
		p, err := tokenfilter.Glob(s)
		if err != nil {
			b.Fatal(err)
		}

		return p
	}
	mustTokenRe := func(s string) tokenfilter.Pattern {
		p, err := tokenfilter.TokenRegexp(s)
		if err != nil {
			b.Fatal(err)
		}

		return p
	}
	countOf := func(f *exec.Expr) exec.Node {
		return &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
	}
	body := anyOf("body")

	queries := []struct {
		name string
		plan exec.Node
	}{
		{"Q18_prefix_conn", countOf(exec.Match(body, tokenfilter.Prefix("conn").IgnoreCase()))},
		{"Q19_c?che", countOf(exec.Match(body, mustGlob("c?che")))},
		{"Q22_fuzzy1", countOf(exec.Match(body, tokenfilter.Fuzzy("connection", 1, 0, true)))},
		{"Q23_fuzzy2", countOf(exec.Match(body, tokenfilter.Fuzzy("connection", 2, 0, true)))},
		{"Q24_fuzzy2_and_pfx", countOf(exec.And(
			exec.Match(body, tokenfilter.Fuzzy("connection", 2, 0, true)),
			exec.Match(body, tokenfilter.Prefix("conn").IgnoreCase()),
		))},
		{"Q26_suffix_tion", countOf(exec.Match(body, mustGlob("*tion")))},
		{"Q27_inside_nnec", countOf(exec.Match(body, mustGlob("*nnec*")))},
		{"Q28_suffix_failed", countOf(exec.Match(body, mustGlob("*failed")))},
		{"Q29_token_re_cche", countOf(exec.Match(body, mustTokenRe("c.che")))},
	}

	ctx := context.Background()
	for _, q := range queries {
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			var lastStats exec.Stats
			for b.Loop() {
				res, err := exec.Run(ctx, snap, q.plan, exec.Options{Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Rows != 1 {
					b.Fatalf("rows=%d", res.Rows)
				}
				lastStats = res.Stats
			}
			b.ReportMetric(float64(lastStats.HeldBytes), "held-B/op")
			b.ReportMetric(float64(lastStats.WordsByText), "text-blks")
		})
	}
}
