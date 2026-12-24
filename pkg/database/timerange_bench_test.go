package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/query"
)

func BenchmarkCheckTimeRange(b *testing.B) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	compile := func(q string) *query.Compiled {
		b.Helper()
		c, err := query.Compile(q)
		if err != nil {
			b.Fatalf("Compile(%q): %v", q, err)
		}
		return c
	}

	cEarliest1h := compile(`source=logs earliest=-1h | stats count()`)
	cNowFilter := compile(`source=logs | where _time >= now() - interval 1 hour and level = "ERROR" | stats count() by host`)
	cPlain := compile(`source=logs | stats count()`)
	cSubsearch := compile(`source=logs earliest=-1h | where host IN [source=audit earliest=-2h | fields host] | stats count()`)
	cWide30d := compile(`source=logs earliest=-30d | stats count()`)
	cAudit30d := compile(`source=audit earliest=-30d | stats count()`)

	b.Run("disabled_fast_path", func(b *testing.B) {
		db, err := Open(Config{Dir: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if db.timeRangeLimitActive(opts) {
				b.Fatal("expected inactive")
			}
		}
	})

	db, err := Open(Config{Dir: b.TempDir(), MaxTimeRange: 7 * 24 * time.Hour})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	b.Run("permitted_earliest", func(b *testing.B) {
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cEarliest1h, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("permitted_now_filter", func(b *testing.B) {
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cNowFilter, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("permitted_request_bounds", func(b *testing.B) {
		opts := QueryOptions{From: now.Add(-24 * time.Hour), To: now, Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cPlain, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("permitted_subsearch", func(b *testing.B) {
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cSubsearch, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("rejected_wide", func(b *testing.B) {
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cWide30d, opts); err == nil {
				b.Fatal("expected rejection")
			}
		}
	})

	b.Run("rejected_unbounded", func(b *testing.B) {
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cPlain, opts); err == nil {
				b.Fatal("expected rejection")
			}
		}
	})

	b.Run("permitted_index_override", func(b *testing.B) {
		if _, err := db.AppendObjects("audit", []byte(fmt.Sprintf(`{"_time":%q,"host":"a"}`+"\n", now.Format(time.RFC3339)))); err != nil {
			b.Fatal(err)
		}
		if err := db.Sync(); err != nil {
			b.Fatal(err)
		}
		auditLimit := 90 * 24 * time.Hour
		if ok, err := db.SetIndexMaxTimeRange("audit", &auditLimit); !ok || err != nil {
			b.Fatalf("SetIndexMaxTimeRange: ok=%v err=%v", ok, err)
		}
		opts := QueryOptions{Now: now}
		b.ReportAllocs()
		for b.Loop() {
			if err := db.checkTimeRange(cAudit30d, opts); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkDBQueryMixedTimeRanges models a multi-partition workload mixing
// permitted 1h queries with accidental 30d and unbounded scans.
func BenchmarkDBQueryMixedTimeRanges(b *testing.B) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	db, err := Open(Config{Dir: b.TempDir(), MaxConcurrent: 32})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	// Seed 30 daily partitions x 1000 events = 30,000 events.
	for day := range 30 {
		var buf bytes.Buffer
		dayBase := now.Add(-time.Duration(day)*24*time.Hour - time.Minute)
		for i := range 1000 {
			ts := dayBase.Add(-time.Duration(i) * time.Second).Format(time.RFC3339)
			fmt.Fprintf(&buf, `{"_time":%q,"host":"h-%d","level":"info","status":%d,"msg":"request completed ok"}`+"\n", ts, i%16, 200+(i%5)*100)
		}
		if _, err := db.AppendObjects("logs", buf.Bytes()); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}

	cPermitted, err := query.Compile(`source=logs earliest=-1h | stats count() by host`)
	if err != nil {
		b.Fatal(err)
	}
	cWide, err := query.Compile(`source=logs earliest=-30d | stats count() by host`)
	if err != nil {
		b.Fatal(err)
	}
	cUnbounded, err := query.Compile(`source=logs | stats count() by host`)
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	opts := QueryOptions{Now: now, NoCache: true}

	b.Run("permitted_only_limit_off", func(b *testing.B) {
		db.SetMaxTimeRange(0)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := db.Query(ctx, cPermitted, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("permitted_only_limit_7d", func(b *testing.B) {
		db.SetMaxTimeRange(7 * 24 * time.Hour)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := db.Query(ctx, cPermitted, opts); err != nil {
				b.Fatal(err)
			}
		}
	})

	// 80% permitted (1h), 10% excessive (30d), 10% unbounded.
	workload := [10]*query.Compiled{
		cPermitted, cPermitted, cPermitted, cPermitted, cPermitted,
		cPermitted, cPermitted, cPermitted, cWide, cUnbounded,
	}

	b.Run("mixed_limit_off", func(b *testing.B) {
		db.SetMaxTimeRange(0)
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if _, err := db.Query(ctx, workload[i%len(workload)], opts); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})

	b.Run("mixed_limit_7d", func(b *testing.B) {
		db.SetMaxTimeRange(7 * 24 * time.Hour)
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			_, err := db.Query(ctx, workload[i%len(workload)], opts)
			if err != nil && !errors.Is(err, ErrTimeRangeTooWide) {
				b.Fatal(err)
			}
			i++
		}
	})
}
