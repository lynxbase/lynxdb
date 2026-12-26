package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func BenchmarkAffineAggregateFold(b *testing.B) {
	db, err := Open(Config{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("events", Settings{TimeFields: []string{"_time"}}); err != nil {
		b.Fatal(err)
	}
	const totalRows = 262144
	const batchRows = 16384
	var sb strings.Builder
	sb.Grow(batchRows * 64)
	for base := 0; base < totalRows; base += batchRows {
		sb.Reset()
		for i := range batchRows {
			r := base + i
			fmt.Fprintf(&sb, `{"_time":%d,"metric":%d}`+"\n", 1700000000000000000+int64(r)*1000, 1024+(r%1024))
		}
		if rejected, err := appendTo(db, "events", []byte(sb.String())); err != nil || rejected != 0 {
			b.Fatalf("append: %d rejected, %v", rejected, err)
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}

	var sqlTerms, pplTerms []string
	sqlTerms = append(sqlTerms, "SUM(metric)")
	pplTerms = append(pplTerms, "sum(metric) as s0")
	for k := 1; k < 90; k++ {
		sqlTerms = append(sqlTerms, fmt.Sprintf("SUM(metric + %d)", k))
		pplTerms = append(pplTerms, fmt.Sprintf("sum(metric + %d) as s%d", k, k))
	}
	sqlQuery := "SELECT " + strings.Join(sqlTerms, ", ") + " FROM events"
	pplQuery := "source=events | stats " + strings.Join(pplTerms, ", ")

	cases := []struct {
		name    string
		src     string
		dialect query.Dialect
	}{
		{"sql_90_terms", sqlQuery, query.DialectSQL},
		{"ppl_90_terms", pplQuery, query.DialectPPL},
	}

	ctx := context.Background()
	for _, tc := range cases {
		compiled, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}

		// Sanity-check parity before timing.
		beforeRes, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 1})
		if err != nil {
			b.Fatal(err)
		}
		afterRes, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1})
		if err != nil {
			b.Fatal(err)
		}
		if got, want := strings.Join(shownRows(afterRes.Maps()), "\n"), strings.Join(shownRows(beforeRes.Maps()), "\n"); got != want {
			b.Fatalf("%s mismatch:\ngot:\n%s\nwant:\n%s", tc.name, got, want)
		}

		b.Run(tc.name+"/before_unoptimized", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Run(ctx, compiled.Logical, db, Options{Now: testNow, Workers: 1}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(tc.name+"/after_folded", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
