package columnar

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func buildDedupBenchDB(b *testing.B) *DB {
	b.Helper()
	db, err := Open(Config{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	if _, _, err := db.Create("logs", Settings{
		TimeFields: []string{"ts"},
		SortKey:    []string{"service", "level"},
	}); err != nil {
		b.Fatal(err)
	}
	if _, _, err := db.Create("events", Settings{
		TimeFields: []string{"ts"},
	}); err != nil {
		b.Fatal(err)
	}

	pad := strings.Repeat("payload-segment-", 16)
	const rows = 131072
	var logsBuf, eventsBuf strings.Builder
	for i := range rows {
		ts := 1_700_000_000_000_000 + int64(i)*1000
		svc := fmt.Sprintf("svc-%02d", i%4)
		lvl := "INFO"
		trace := fmt.Sprintf("trace-%04d", i%2048)
		if i%5 == 0 {
			lvl = "ERROR"
			trace = ""
		}
		fmt.Fprintf(&logsBuf, `{"ts":%d,"service":%q,"level":%q,"trace_id":%q,"body":"%s-%06d"}`+"\n",
			ts, svc, lvl, trace, pad, i)
		fmt.Fprintf(&eventsBuf, `{"ts":%d,"service":%q,"level":%q,"trace_id":%q,"body":"%s-%06d"}`+"\n",
			ts, svc, lvl, fmt.Sprintf("trace-%04d", i%2048), pad, i)
	}
	if _, err := appendTo(db, "logs", []byte(logsBuf.String())); err != nil {
		b.Fatal(err)
	}
	if _, err := appendTo(db, "events", []byte(eventsBuf.String())); err != nil {
		b.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	if _, _, err := db.Compact("logs"); err != nil {
		b.Fatal(err)
	}

	return db
}

func BenchmarkDedupHeadLatest(b *testing.B) {
	db := buildDedupBenchDB(b)
	c, err := query.Compile(`source=events | dedup 1 trace_id | head 50 | fields _time, service, level, trace_id, body`)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		res, err := Run(ctx, c.Plan, db, Options{Workers: 4})
		if err != nil || res.Len() != 50 {
			b.Fatalf("rows=%d err=%v", res.Len(), err)
		}
	}
}

func BenchmarkDedupHeadConstantKey(b *testing.B) {
	db := buildDedupBenchDB(b)
	c, err := query.Compile(`source=logs | where level = 'ERROR' | dedup 1 trace_id | head 50 | fields _time, level, service, body`)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		res, err := Run(ctx, c.Plan, db, Options{Workers: 4})
		if err != nil || res.Len() != 1 {
			b.Fatalf("rows=%d err=%v", res.Len(), err)
		}
	}
}

func BenchmarkDedupSortKeyFirstRow(b *testing.B) {
	db := buildDedupBenchDB(b)
	c, err := query.Compile(`source=logs | dedup 1 service | sort - _time | fields _time, service, level, body`)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for b.Loop() {
		res, err := Run(ctx, c.Plan, db, Options{Workers: 4})
		if err != nil || res.Len() != 4 {
			b.Fatalf("rows=%d err=%v", res.Len(), err)
		}
	}
}
