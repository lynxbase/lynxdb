package columnar

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func BenchmarkUnionPushdown(b *testing.B) {
	const (
		bigRows   = 200_000
		smallRows = 50_000
	)
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	span := 24 * time.Hour
	start := now.Add(-span)
	services := [8]string{"payment", "checkout", "cart", "auth", "search", "catalog", "shipping", "billing"}
	severities := [5]int{5, 9, 13, 17, 21}
	sevTexts := [5]string{"DEBUG", "INFO", "WARN", "ERROR", "FATAL"}

	buildNDJSON := func(n int, seedOffset int) []byte {
		var buf bytes.Buffer
		buf.Grow(n * 200)
		step := span / time.Duration(n)
		for i := range n {
			ts := start.Add(time.Duration(i) * step)
			svc := services[(i+seedOffset)%len(services)]
			// Make severity 21 rare (~0.5%) so top-N numeric bound prunes blocks.
			sevIdx := (i + seedOffset) % 4
			if (i+seedOffset)%200 == 0 {
				sevIdx = 4
			}
			fmt.Fprintf(&buf, `{"Timestamp":%q,"ServiceName":%q,"SeverityNumber":%d,"SeverityText":%q,"DurationMs":%d,"TraceId":"trace-%08d","SpanId":"span-%08d","Host":"node-%02d","Body":"processed request id=%d status=200 payload=abcdefghijklmnopqrstuvwxyz0123456789"}`+"\n",
				ts.Format(time.RFC3339Nano),
				svc,
				severities[sevIdx],
				sevTexts[sevIdx],
				10+(i*7)%500,
				i+seedOffset,
				(i+seedOffset)*3,
				i%16,
				i+seedOffset,
			)
		}
		return buf.Bytes()
	}

	db, err := Open(Config{
		Dir: b.TempDir(),
		Store: colstore.StoreOptions{
			TimeField:     "Timestamp",
			SortKey:       []string{"ServiceName"},
			Partition:     24 * time.Hour,
			BlockRows:     8192,
			BufferBytes:   4 << 20,
			MergeFanIn:    -1,
			FlushInterval: -1,
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	if _, err := db.AppendRows("otel_logs", buildNDJSON(bigRows, 0), colstore.Intake{}); err != nil {
		b.Fatal(err)
	}
	if _, err := db.AppendRows("otel_small", buildNDJSON(smallRows, 17), colstore.Intake{}); err != nil {
		b.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}

	queries := []struct {
		name string
		ppl  string
	}{
		{
			"single_scan_sort_time_head10",
			`source=otel_logs,otel_small ServiceName=payment | sort - _time | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"append_sort_time_head10",
			`source=otel_logs ServiceName=payment | append [search source=otel_small ServiceName=payment] | sort - _time | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"append_sort_sev_head10",
			`source=otel_logs ServiceName=payment | append [search source=otel_small ServiceName=payment] | sort - SeverityNumber | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"multisearch_sort_time_head10",
			`| multisearch [search source=otel_logs ServiceName=payment] [search source=otel_small ServiceName=payment] | sort - _time | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"multisearch_sort_sev_head10",
			`| multisearch [search source=otel_logs ServiceName=payment] [search source=otel_small ServiceName=payment] | sort - SeverityNumber | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"append_head10",
			`source=otel_logs ServiceName=payment | append [search source=otel_small ServiceName=payment] | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"multisearch_head10",
			`| multisearch [search source=otel_logs ServiceName=payment] [search source=otel_small ServiceName=payment] | head 10 | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"union_maxout10",
			`| union maxout=10 [search source=otel_logs ServiceName=payment] [search source=otel_small ServiceName=payment] | fields _time, ServiceName, SeverityNumber`,
		},
		{
			"append_stats_ungrouped",
			`source=otel_logs ServiceName=payment | append [search source=otel_small ServiceName=payment] | stats count() as c, sum(DurationMs) as total, min(SeverityNumber) as lo, max(SeverityNumber) as hi`,
		},
		{
			"append_stats_grouped",
			`source=otel_logs | append [search source=otel_small] | stats count() as c, sum(DurationMs) as total, min(SeverityNumber) as lo, max(SeverityNumber) as hi by ServiceName`,
		},
		{
			"multisearch_stats_grouped",
			`| multisearch [search source=otel_logs] [search source=otel_small] | stats count() as c, sum(DurationMs) as total, min(SeverityNumber) as lo, max(SeverityNumber) as hi by ServiceName`,
		},
	}

	ctx := context.Background()
	for _, q := range queries {
		c, err := query.Compile(q.ppl)
		if err != nil {
			b.Fatalf("compile %s: %v", q.name, err)
		}
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			var blocks, hasStats int64
			for b.Loop() {
				res, err := Run(ctx, c.Plan, db, Options{Now: now, Workers: 4})
				if err != nil {
					b.Fatal(err)
				}
				if res.Len() == 0 {
					b.Fatal("empty result")
				}
				if st, ok := res.Stats(); ok {
					blocks = st.Blocks
					hasStats = 1
				}
			}
			b.ReportMetric(float64(blocks), "blks/op")
			b.ReportMetric(float64(hasStats), "stats/op")
		})
	}
}
