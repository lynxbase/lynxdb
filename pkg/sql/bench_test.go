package sql_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/sql"
)

func BenchmarkCompileSQL(b *testing.B) {
	queries := []struct {
		name string
		sql  string
	}{
		{"SimpleFilterLimit", `SELECT id, host, msg FROM logs WHERE status >= 500 LIMIT 100`},
		{"DottedGroupAll", `SELECT http.method, http.status, COUNT(*) AS c, quantile(0.99)(latency) AS p99 FROM logs WHERE status >= 400 GROUP BY ALL ORDER BY c DESC LIMIT 10`},
		{"ClickBenchQ23", `SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10`},
		{"ClickBenchQ29", `SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY k HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25`},
		{"ClickBenchQ43", `SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 1000`},
		{"SearchBenchQ84", `SELECT count(*) FROM (SELECT DISTINCT TraceId FROM otel_logs_idx WHERE TraceId <> '' AND ServiceName = 'frontend' AND Body @@ 'failed') a WHERE EXISTS (SELECT 1 FROM otel_logs_idx b WHERE b.TraceId = a.TraceId AND b.ServiceName = 'payment')`},
		{"WindowQualify", `SELECT host, latency, row_number() OVER (PARTITION BY host ORDER BY latency DESC) AS rn, SUM(bytes) OVER (PARTITION BY host ORDER BY _time ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS run_b FROM logs QUALIFY rn <= 5`},
	}

	for _, tc := range queries {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := sql.Compile(tc.sql); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func buildBenchDataset(b *testing.B, n int) (*memTables, time.Time) {
	b.Helper()
	base := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)
	hosts := []string{"web-1", "web-2", "api-1", "api-2", "worker-1", "worker-2", "edge-1", "edge-2"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	statuses := []int{200, 200, 200, 201, 400, 404, 500, 503}

	docs := make([]string, n)
	times := make([]time.Time, n)
	for i := 0; i < n; i++ {
		ts := base.Add(time.Duration(i) * time.Millisecond)
		docs[i] = fmt.Sprintf(
			`{"id":%d,"host":%q,"status":%d,"latency":%.1f,"bytes":%d,"uid":%d,"http":{"method":%q,"status":%d}}`,
			i, hosts[i%len(hosts)], statuses[i%len(statuses)], float64((i%500)+1)*0.5, (i%100+1)*64, i%1000, methods[i%len(methods)], statuses[i%len(statuses)],
		)
		times[i] = ts
	}
	return &memTables{tables: map[string]*colstore.Table{"logs": buildTableFromJSON(b, docs, times)}}, base.Add(time.Hour)
}

func BenchmarkSQLvsPPLExec(b *testing.B) {
	tables, now := buildBenchDataset(b, 20000)
	defer tables.Close()

	pairs := []struct {
		name string
		ppl  string
		sql  string
	}{
		{
			name: "FilterGroupAgg",
			ppl:  `source=logs | where status >= 400 | stats count() as c, sum(bytes) as s, avg(latency) as a by host | sort - c`,
			sql:  `SELECT host, COUNT(*) AS c, SUM(bytes) AS s, AVG(latency) AS a FROM logs WHERE status >= 400 GROUP BY host ORDER BY c DESC`,
		},
		{
			name: "DottedGroupAllQuantile",
			ppl:  `source=logs | stats count() as c, percentile(latency, 99) as p99 by http.method, http.status | sort - c`,
			sql:  `SELECT http.method, http.status, COUNT(*) AS c, quantile(0.99)(latency) AS p99 FROM logs GROUP BY ALL ORDER BY c DESC`,
		},
		{
			name: "UnorderedLimit100",
			ppl:  `source=logs | fields id, host | head 100`,
			sql:  `SELECT id, host FROM logs LIMIT 100`,
		},
	}

	for _, tc := range pairs {
		cPPL, err := query.CompileWith(tc.ppl, query.Options{Dialect: query.DialectPPL})
		if err != nil {
			b.Fatal(err)
		}
		cSQL, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			b.Fatal(err)
		}

		b.Run(tc.name+"/PPL", func(b *testing.B) {
			b.ReportAllocs()
			var peakMax int64
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				budget := mem.NewBudget(64<<20, cancel)
				ctx = mem.WithBudget(ctx, budget)
				if _, err := columnar.Run(ctx, cPPL.Plan, tables, columnar.Options{Now: now, Workers: 2}); err != nil {
					cancel()
					b.Fatal(err)
				}
				if p := budget.Peak(); p > peakMax {
					peakMax = p
				}
				cancel()
			}
			b.ReportMetric(float64(peakMax), "peak-mem-B")
		})

		b.Run(tc.name+"/SQL", func(b *testing.B) {
			b.ReportAllocs()
			var peakMax int64
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				budget := mem.NewBudget(64<<20, cancel)
				ctx = mem.WithBudget(ctx, budget)
				if _, err := columnar.Run(ctx, cSQL.Plan, tables, columnar.Options{Now: now, Workers: 2}); err != nil {
					cancel()
					b.Fatal(err)
				}
				if p := budget.Peak(); p > peakMax {
					peakMax = p
				}
				cancel()
			}
			b.ReportMetric(float64(peakMax), "peak-mem-B")
		})
	}
}

func BenchmarkSQLWindowExec(b *testing.B) {
	tables, now := buildBenchDataset(b, 10000)
	defer tables.Close()

	cases := []struct {
		name string
		sql  string
	}{
		{"RowNumberRankLag", `SELECT host, id, row_number() OVER (PARTITION BY host ORDER BY id), rank() OVER (PARTITION BY host ORDER BY latency), lag(bytes, 1, 0) OVER (PARTITION BY host ORDER BY id) FROM logs`},
		{"RunningSumRows", `SELECT host, id, SUM(bytes) OVER (PARTITION BY host ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM logs`},
		{"SlidingRows10", `SELECT host, id, SUM(bytes) OVER (PARTITION BY host ORDER BY id ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) FROM logs`},
	}

	for _, tc := range cases {
		c, err := query.CompileWith(tc.sql, query.Options{Dialect: query.DialectSQL})
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := columnar.Run(context.Background(), c.Plan, tables, columnar.Options{Now: now, Workers: 2}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
