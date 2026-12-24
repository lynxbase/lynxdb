package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func buildWideLookupBenchDB(b *testing.B, factRows, dimRows int) *DB {
	b.Helper()
	cfg := testConfig(b.TempDir())
	cfg.Store.MergeFanIn = -1
	db, err := Open(cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	for _, name := range []string{"otel_logs", "service_tiers"} {
		if _, _, err := db.Create(name, Settings{TimeFields: []string{"ts"}}); err != nil {
			b.Fatal(err)
		}
	}

	var sb strings.Builder
	const chunk = 5000
	for i := 0; i < factRows; i++ {
		svc := fmt.Sprintf("svc-%04d", i%max(dimRows, 20))
		fmt.Fprintf(&sb, `{"ts":%d,"ServiceName":%q,"SeverityNumber":%d,"Body":"log message payload number %d with extra text for wide row"`, 1700000000000000+int64(i)*1000, svc, (i%24)+1, i)
		for f := 0; f < 36; f++ {
			fmt.Fprintf(&sb, `,"attr_%02d":"val-%02d-%d"`, f, f, i%64)
		}
		sb.WriteString("}\n")
		if (i+1)%chunk == 0 || i == factRows-1 {
			if rejected, err := appendTo(db, "otel_logs", []byte(sb.String())); err != nil || rejected != 0 {
				b.Fatalf("append otel_logs: rejected=%d err=%v", rejected, err)
			}
			sb.Reset()
		}
	}

	for i := 0; i < dimRows; i++ {
		fmt.Fprintf(&sb, `{"ts":%d,"ServiceName":"svc-%04d","tier":"tier-%d","owner":"team-%d","priority":%d}`+"\n",
			1700000000000000+int64(i), i, i%4, i%8, i%5)
		if (i+1)%chunk == 0 || i == dimRows-1 {
			if rejected, err := appendTo(db, "service_tiers", []byte(sb.String())); err != nil || rejected != 0 {
				b.Fatalf("append service_tiers: rejected=%d err=%v", rejected, err)
			}
			sb.Reset()
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}

	return db
}

func BenchmarkVectorizedLookup(b *testing.B) {
	db20 := buildWideLookupBenchDB(b, 100_000, 20)
	db10k := buildWideLookupBenchDB(b, 100_000, 10_000)

	cases := []struct {
		name    string
		db      *DB
		src     string
		dialect query.Dialect
	}{
		{
			name:    "ppl_replace_20dim_unfiltered",
			db:      db20,
			src:     `source=otel_logs | lookup service_tiers ServiceName replace tier | stats count() as cnt by tier | sort - cnt`,
			dialect: query.DialectPPL,
		},
		{
			name:    "ppl_replace_20dim_filtered",
			db:      db20,
			src:     `source=otel_logs SeverityNumber >= 17 | lookup service_tiers ServiceName replace tier | stats count() as cnt by tier | sort - cnt`,
			dialect: query.DialectPPL,
		},
		{
			name:    "ppl_append_20dim_filtered",
			db:      db20,
			src:     `source=otel_logs SeverityNumber >= 17 | lookup service_tiers ServiceName append owner | stats count() as cnt by owner | sort - cnt`,
			dialect: query.DialectPPL,
		},
		{
			name:    "sql_left_join_20dim_filtered",
			db:      db20,
			src:     `SELECT t.tier, count(*) AS cnt FROM otel_logs l LEFT JOIN service_tiers t ON l.ServiceName = t.ServiceName WHERE l.SeverityNumber >= 17 GROUP BY t.tier ORDER BY cnt DESC`,
			dialect: query.DialectSQL,
		},
		{
			name:    "ppl_replace_10kdim_filtered",
			db:      db10k,
			src:     `source=otel_logs SeverityNumber >= 17 | lookup service_tiers ServiceName replace tier | stats count() as cnt by tier | sort - cnt`,
			dialect: query.DialectPPL,
		},
		{
			name:    "sql_cte_filter_pushdown",
			db:      db20,
			src:     `WITH e AS (SELECT _time, ServiceName AS svc, Body, attr_00 FROM otel_logs) SELECT count(*) AS cnt FROM e WHERE svc = 'svc-0001'`,
			dialect: query.DialectSQL,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			c, err := query.CompileWith(tc.src, query.Options{Dialect: tc.dialect})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				res, err := Run(ctx, c.Plan, tc.db, Options{})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() == 0 {
					b.Fatal("empty result")
				}
			}
		})
	}
}
