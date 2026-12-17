package columnar

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestConstantGroupKeys(t *testing.T) {
	t.Parallel()
	tables := testData(t)

	queries := []struct {
		name string
		ppl  string
	}{
		{"q35 shape", `source=logs | eval one = 1 | stats count() as c by one, host | sort - c, host | head 2 | fields one, host, c`},
		{"const key last", `source=logs | eval one = 1 | stats count() as c by host, one | sort host | fields one, host, c`},
		{"shadow existing column mixed", `source=logs | eval host = 'fixed' | stats count() as c by host, level | sort level`},
		{"shadow existing column alone", `source=logs | eval host = 'fixed' | stats count() as c by host`},
		{"const only non-empty", `source=logs | eval one = 1 | stats count() as c by one`},
		{"const only filtered empty", `source=logs | where status < 0 | eval one = 1 | stats count() as c by one`},
		{"const only empty table", `source=main | eval one = 1 | stats count() as c by one`},
		{"mixed empty table", `source=main | eval one = 1 | stats count() as c by one, host`},
		{"multiple const keys", `source=logs | eval a = 1, b = 'x', f = true | stats count() as c by a, host, b, f | sort host`},
		{"chained eval", `source=logs | eval a = 1 | eval b = a + 2 | stats count() as c by b, host | sort host`},
		{"string const expression", `source=logs | eval tag = upper('ok') | stats count() as c by tag, host | sort host`},
		{"bucket_nullable=false non-null", `source=logs | eval one = 1 | stats bucket_nullable=false count() as c by one, host | sort host`},
		{"bucket_nullable=false null", `source=logs | eval one = null | stats bucket_nullable=false count() as c by one, host | sort host`},
		{"bucket_nullable=true null", `source=logs | eval one = null | stats count() as c by one, host | sort host`},
		{"float const key fractional", `source=logs | eval f = 1.5 | stats count() as c by f, host | sort host`},
		{"now as key", `source=logs | eval t = now() | stats count() as c by t, host | sort host`},
		{"json array as key", `source=logs | eval a = json_array(1, 2) | stats count() as c by a, host | sort host`},
		{"having on const key match", `source=logs | eval one = 1 | stats count() as c by one, host | where one = 1 and c >= 2 | sort host`},
		{"having on const key mismatch", `source=logs | eval one = 1 | stats count() as c by one, host | where one = 2`},
		{"eval above stats", `source=logs | eval one = 1 | stats count() as c by one, host | eval x = one + c | sort host`},
		{"eventstats sum of count", `source=logs | eval one = 1 | stats count() as c by one, host | eventstats sum(c) as all | sort host`},
		{"eventstats sum of const key", `source=logs | eval one = 2 | stats count() as c by one, host | eventstats sum(one) as all | sort host`},
		{"top with const key", `source=logs | eval one = 1 | top 2 one, host`},
		{"rare with const key", `source=logs | eval one = 1 | rare 1 one, level`},
		{"chart const row key", `source=logs | eval one = 1 | chart count() as c by one, level`},
		{"chart const series int", `source=logs | eval one = 1 | chart count() as c by host, one`},
		{"chart const series float", `source=logs | eval one = 1.0 | chart count() as c by host, one`},
		{"chart const series null usenull=true", `source=logs | eval s = null | chart usenull=true count() as c by host, s`},
		{"chart const series null usenull=false", `source=logs | eval s = null | chart usenull=false count() as c by host, s`},
		{"chart both keys const", `source=logs | eval a = 1, b = 's' | chart count() as c by a, b`},
		{"timechart const series", `source=logs | eval one = 1 | timechart span=1h limit=1 count() as c by one`},
		{"dedup const key", `source=logs | eval one = 1 | dedup one | sort one | fields one`},
		{"dedup const and host", `source=logs | eval one = 1 | dedup one, host | sort host | fields one, host`},
		{"sorted dedup const and host", `source=logs | eval one = 1 | sort - _time | dedup one, host | head 2 | fields one, host, status`},
	}

	ctx := context.Background()
	for _, c := range queries {
		t.Run(c.name, func(t *testing.T) {
			compiled, err := query.Compile(c.ppl)
			if err != nil {
				t.Fatalf("%s: compile: %v", c.ppl, err)
			}
			for mode, plan := range map[string]*ir.Plan{"stated": compiled.Logical, "optimized": compiled.Plan} {
				got, err := Run(ctx, plan, tables, Options{Now: testNow, Workers: 2})
				if err != nil {
					t.Fatalf("%s (%s): columnar: %v", c.ppl, mode, err)
				}
				if !got.Columnar {
					t.Fatalf("%s (%s): expected Columnar=true, fell back to row operators", c.ppl, mode)
				}
				want, err := Run(ctx, plan, tables, Options{Now: testNow, Workers: 1, rows: true})
				if err != nil {
					t.Fatalf("%s (%s): row operators: %v", c.ppl, mode, err)
				}
				a, b := shownRows(got.Maps()), shownRows(want.Maps())
				if !ordered(plan.Root) {
					sort.Strings(a)
					sort.Strings(b)
				}
				if strings.Join(a, "\n") != strings.Join(b, "\n") {
					t.Fatalf("%s (%s)\n columnar:\n%s\n row operators:\n%s",
						c.ppl, mode, strings.Join(a, "\n"), strings.Join(b, "\n"))
				}
			}
		})
	}
}

func TestConstantWholeFloatGroupKey(t *testing.T) {
	t.Parallel()
	tables := testData(t)
	compiled, err := query.Compile(`source=logs | eval one = 1.0 | stats count() as c by one, host | sort host | fields one, host, c`)
	if err != nil {
		t.Fatal(err)
	}
	res, err := Run(context.Background(), compiled.Plan, tables, Options{Now: testNow, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Columnar {
		t.Fatal("expected Columnar=true")
	}
	want := "c=3 host=a one=1; c=2 host=b one=1"
	if got := render(res.Maps()); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// benchHitsTable builds a synthetic high-cardinality hits table matching the
// shape of ClickBench Q34/Q35 (1M rows, 100k distinct URLs).
func benchHitsTable(b *testing.B, rows, distinctURLs int) testTables {
	b.Helper()
	rng := rand.New(rand.NewPCG(35, 311))
	urls := make([]string, distinctURLs)
	for i := range urls {
		urls[i] = fmt.Sprintf("https://example.com/articles/2026/item-%06d?ref=bench", i)
	}
	const blockRows = 16384
	const numParts = 4
	perPart := (rows + numParts - 1) / numParts
	var handles []*colstore.Handle
	for partIdx := 0; partIdx < numParts; partIdx++ {
		from := partIdx * perPart
		to := min(from+perPart, rows)
		if from >= to {
			break
		}
		var buf bytes.Buffer
		w := part.NewWriter(&buf, part.Options{Dictionary: true})
		all := shred.NewBatch(shred.Options{TimeField: "ts"})
		for i := from; i < to; i++ {
			// Skewed distribution so top-10 URLs stand out cleanly.
			var u int
			if i%4 == 0 {
				u = rng.IntN(min(distinctURLs, 1000))
			} else {
				u = rng.IntN(distinctURLs)
			}
			doc := fmt.Appendf(nil, `{"ts":%d,"URL":%q}`, 1_700_000_000_000_000+int64(i)*1000, urls[u])
			if err := all.AddJSON(doc, 0); err != nil {
				b.Fatal(err)
			}
		}
		w.Share([]shred.Run{{Batch: all, From: 0, To: all.Rows}})
		block := shred.NewBatch(shred.Options{})
		for row := 0; row < all.Rows; row += blockRows {
			block.Reset()
			all.CopyRows(block, row, min(row+blockRows, all.Rows))
			if err := w.WriteBatch(block); err != nil {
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
	tbl := colstore.NewTable()
	if err := tbl.Apply(handles, nil); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(tbl.Close)

	return testTables{"hits": tbl}
}

func BenchmarkConstantGroupKey(b *testing.B) {
	tables := benchHitsTable(b, 1_000_000, 100_000)
	ctx := context.Background()

	cases := []struct {
		name string
		ppl  string
	}{
		{"Q34_by_URL", `source=hits | stats count() as c by URL | sort - c | head 10 | fields URL, c`},
		{"Q35_by_one_URL", `source=hits | eval one = 1 | stats count() as c by one, URL | sort - c | head 10 | fields one, URL, c`},
		{"Q35_manual_eval_after_head", `source=hits | stats count() as c by URL | sort - c | head 10 | eval one = 1 | fields one, URL, c`},
		{"const_only_by_one", `source=hits | eval one = 1 | stats count() as c by one`},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			compiled, err := query.Compile(tc.ppl)
			if err != nil {
				b.Fatal(err)
			}
			// Warm once and assert columnar execution.
			res, err := Run(ctx, compiled.Plan, tables, Options{Now: testNow})
			if err != nil {
				b.Fatal(err)
			}
			if !res.Columnar {
				b.Fatalf("%s fell back to row operators", tc.name)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := Run(ctx, compiled.Plan, tables, Options{Now: testNow}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
