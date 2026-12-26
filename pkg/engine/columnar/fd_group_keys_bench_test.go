package columnar

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func BenchmarkFunctionalDepGroupPruning(b *testing.B) {
	db, err := Open(Config{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("events", Settings{TimeFields: []string{"_time"}}); err != nil {
		b.Fatal(err)
	}
	// Span entity_id across a >65536 distinct range with clustered runs
	// (~25 rows per key across 10k distinct keys).
	const totalRows = 262144
	const batchRows = 16384
	rng := rand.New(rand.NewPCG(36, 99))
	var sb strings.Builder
	sb.Grow(batchRows * 56)
	var curID int64
	runLeft := 0
	for base := 0; base < totalRows; base += batchRows {
		sb.Reset()
		for i := range batchRows {
			r := base + i
			if runLeft <= 0 {
				if r%20 == 0 {
					curID = 10_000_000 + int64((r/20)%10)
				} else {
					curID = 100_000_000 + rng.Int64N(10_000)*17
				}
				runLeft = 4 + int(rng.Int64N(12))
			}
			runLeft--
			fmt.Fprintf(&sb, `{"_time":%d,"entity_id":%d}`+"\n", 1700000000000000000+int64(r)*1000, curID)
		}
		if rejected, err := appendTo(db, "events", []byte(sb.String())); err != nil || rejected != 0 {
			b.Fatalf("append: %d rejected, %v", rejected, err)
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name    string
		src     string
		dialect query.Dialect
	}{
		{
			name:    "sql_fd_group",
			src:     `SELECT entity_id, entity_id - 1, entity_id - 2, entity_id - 3, COUNT(*) AS c FROM events GROUP BY entity_id, entity_id - 1, entity_id - 2, entity_id - 3 ORDER BY c DESC LIMIT 10`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_fd_group",
			src:     `source=events | eval x1 = entity_id - 1, x2 = entity_id - 2, x3 = entity_id - 3 | stats count() as c by entity_id, x1, x2, x3 | sort - c | head 10 | fields entity_id, x1, x2, x3, c`,
			dialect: query.DialectPPL,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		compiled, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}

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
		b.Run(tc.name+"/after_pruned", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Run(ctx, compiled.Plan, db, Options{Now: testNow, Workers: 1}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
