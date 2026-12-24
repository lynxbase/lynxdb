package database

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func openTimeRangeDB(t *testing.T, maxTimeRange time.Duration) (*DB, time.Time) {
	t.Helper()
	db, err := Open(Config{
		Dir:          t.TempDir(),
		MaxTimeRange: maxTimeRange,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	var lines strings.Builder
	for _, off := range []time.Duration{
		-30 * 24 * time.Hour,
		-10 * 24 * time.Hour,
		-2 * 24 * time.Hour,
		-30 * time.Minute,
	} {
		fmt.Fprintf(&lines, `{"_time":%q,"host":"h1","msg":"hello"}`+"\n", now.Add(off).Format(time.RFC3339))
	}
	if _, err := db.AppendObjects("logs", []byte(lines.String())); err != nil {
		t.Fatalf("AppendObjects logs: %v", err)
	}
	if _, err := db.AppendObjects("audit", []byte(lines.String())); err != nil {
		t.Fatalf("AppendObjects audit: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	return db, now
}

func mustCompile(t *testing.T, ppl string) *query.Compiled {
	t.Helper()
	c, err := query.Compile(ppl)
	if err != nil {
		t.Fatalf("Compile(%q): %v", ppl, err)
	}
	return c
}

func TestMaxTimeRangeDisabledByDefault(t *testing.T) {
	t.Parallel()
	db, now := openTimeRangeDB(t, 0)
	c := mustCompile(t, `source=logs | stats count() as n`)
	res, err := db.Query(t.Context(), c, QueryOptions{Now: now})
	if err != nil {
		t.Fatalf("unbounded query with limit=0 failed: %v", err)
	}
	if got := res.Maps()[0]["n"].AsInt(); got != 4 {
		t.Fatalf("count = %d, want 4", got)
	}
}

func TestMaxTimeRangeEnforcement(t *testing.T) {
	t.Parallel()
	const limit = 7 * 24 * time.Hour
	db, now := openTimeRangeDB(t, limit)

	parseRFC := func(s string) time.Time {
		tm, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatalf("parse %q: %v", s, err)
		}
		return tm
	}

	tests := []struct {
		name          string
		ppl           string
		from, to      time.Time
		wantErr       bool
		wantUnbounded bool
		wantSubsearch bool
		wantContains  string
	}{
		{
			name:          "unbounded scan refused",
			ppl:           `source=logs | stats count()`,
			wantErr:       true,
			wantUnbounded: true,
			wantContains:  "no lower time bound, exceeding the 7d allowed by query.max_time_range",
		},
		{
			name:          "only latest bound refused",
			ppl:           `source=logs latest=-1h | stats count()`,
			wantErr:       true,
			wantUnbounded: true,
		},
		{
			name:          "only request to bound refused",
			ppl:           `source=logs | stats count()`,
			to:            now,
			wantErr:       true,
			wantUnbounded: true,
		},
		{
			name:          "only upper where filter refused",
			ppl:           `source=logs | where _time < now() | stats count()`,
			wantErr:       true,
			wantUnbounded: true,
		},
		{
			name:         "earliest 30d open latest refused with exact message",
			ppl:          `source=logs earliest=-30d | stats count()`,
			wantErr:      true,
			wantContains: "the query covers 30d, more than the 7d allowed by query.max_time_range; narrow it with from and to, or earliest=",
		},
		{
			name:    "earliest 7d exact boundary allowed",
			ppl:     `source=logs earliest=-7d | stats count()`,
			wantErr: false,
		},
		{
			name:    "earliest 7d latest now exact boundary allowed",
			ppl:     `source=logs earliest=-7d latest=now | stats count()`,
			wantErr: false,
		},
		{
			name:         "earliest 7d plus 1s refused",
			ppl:          `source=logs earliest=-7d-1s | stats count()`,
			wantErr:      true,
			wantContains: "7d1s",
		},
		{
			name:    "request from to exact 7d allowed",
			ppl:     `source=logs | stats count()`,
			from:    now.Add(-limit),
			to:      now,
			wantErr: false,
		},
		{
			name:         "request from to 7d plus 1ns refused",
			ppl:          `source=logs | stats count()`,
			from:         now.Add(-limit - time.Nanosecond),
			to:           now,
			wantErr:      true,
			wantContains: "7d1ns",
		},
		{
			name:    "timezone offset exact 7d allowed",
			ppl:     `source=logs | stats count()`,
			from:    parseRFC("2026-06-01T02:00:00+02:00"),
			to:      parseRFC("2026-06-08T00:00:00Z"),
			wantErr: false,
		},
		{
			name:         "timezone offset 7d2h refused",
			ppl:          `source=logs | stats count()`,
			from:         parseRFC("2026-06-01T00:00:00+02:00"),
			to:           parseRFC("2026-06-08T00:00:00Z"),
			wantErr:      true,
			wantContains: "7d2h",
		},
		{
			name:    "timezone offset 6d22h allowed",
			ppl:     `source=logs | stats count()`,
			from:    parseRFC("2026-06-01T00:00:00-02:00"),
			to:      parseRFC("2026-06-08T00:00:00Z"),
			wantErr: false,
		},
		{
			name:         "ppl absolute timezone offset 7d2h refused",
			ppl:          `source=logs earliest='2026-06-01T00:00:00+02:00' latest='2026-06-08T00:00:00Z' | stats count()`,
			wantErr:      true,
			wantContains: "7d2h",
		},
		{
			name:    "now relative where filter within limit allowed",
			ppl:     `source=logs | where _time >= now() - interval 7 day | stats count()`,
			wantErr: false,
		},
		{
			name:         "now relative where filter over limit refused",
			ppl:          `source=logs | where _time >= now() - interval 8 day | stats count()`,
			wantErr:      true,
			wantContains: "8d",
		},
		{
			name:    "wide request narrowed by ppl earliest allowed",
			ppl:     `source=logs earliest=-1h | stats count()`,
			from:    now.Add(-30 * 24 * time.Hour),
			to:      now,
			wantErr: false,
		},
		{
			name:    "wide ppl earliest narrowed by request from allowed",
			ppl:     `source=logs earliest=-30d | stats count()`,
			from:    now.Add(-1 * time.Hour),
			to:      now,
			wantErr: false,
		},
		{
			name:    "wide request narrowed by now filter allowed",
			ppl:     `source=logs | where _time >= now() - interval 2 hour | stats count()`,
			from:    now.Add(-30 * 24 * time.Hour),
			to:      now,
			wantErr: false,
		},
		{
			name:    "disjoint range is empty and allowed",
			ppl:     `source=logs earliest=-30d latest=-29d | stats count()`,
			from:    now.Add(-1 * time.Hour),
			to:      now,
			wantErr: false,
		},
		{
			name:          "subquery IN wide range refused",
			ppl:           `source=logs earliest=-1h | where host IN [source=audit earliest=-30d | fields host] | stats count()`,
			wantErr:       true,
			wantSubsearch: true,
			wantContains:  "a subsearch in the query covers 30d",
		},
		{
			name:          "subquery IN unbounded refused",
			ppl:           `source=logs earliest=-1h | where host IN [source=audit | fields host] | stats count()`,
			wantErr:       true,
			wantUnbounded: true,
			wantSubsearch: true,
			wantContains:  "a subsearch in the query has no lower time bound",
		},
		{
			name:    "subquery IN narrowed by request from allowed",
			ppl:     `source=logs | where host IN [source=audit | fields host] | stats count()`,
			from:    now.Add(-1 * time.Hour),
			to:      now,
			wantErr: false,
		},
		{
			name:    "subquery IN narrowed by now filter allowed",
			ppl:     `source=logs earliest=-1h | where host IN [source=audit | where _time >= now() - interval 2 hour | fields host] | stats count()`,
			wantErr: false,
		},
		{
			name:          "join right side unbounded refused",
			ppl:           `source=logs earliest=-1h | join host [source=audit] | stats count()`,
			wantErr:       true,
			wantUnbounded: true,
			wantSubsearch: true,
		},
		{
			name:          "join right side wide refused",
			ppl:           `source=logs earliest=-1h | join host [source=audit earliest=-20d] | stats count()`,
			wantErr:       true,
			wantSubsearch: true,
			wantContains:  "20d",
		},
		{
			name:    "join both sides bounded allowed",
			ppl:     `source=logs earliest=-1h | join host [source=audit earliest=-2h] | stats count()`,
			wantErr: false,
		},
		{
			name:          "append unbounded branch refused",
			ppl:           `source=logs earliest=-1h | append [source=audit] | stats count()`,
			wantErr:       true,
			wantUnbounded: true,
			wantSubsearch: true,
		},
		{
			name:    "append both bounded allowed",
			ppl:     `source=logs earliest=-1h | append [source=audit earliest=-2h] | stats count()`,
			wantErr: false,
		},
		{
			name:    "non-scan makeresults allowed",
			ppl:     `makeresults count=2`,
			wantErr: false,
		},
		{
			name:    "non-scan describe allowed",
			ppl:     `describe logs`,
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := mustCompile(t, tc.ppl)
			_, err := db.Query(t.Context(), c, QueryOptions{From: tc.from, To: tc.to, Now: now})
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrTimeRangeTooWide) {
				t.Fatalf("err = %v, want ErrTimeRangeTooWide", err)
			}
			var tre *TimeRangeError
			if !errors.As(err, &tre) {
				t.Fatalf("expected *TimeRangeError, got %T", err)
			}
			if tre.Unbounded != tc.wantUnbounded {
				t.Errorf("Unbounded = %v, want %v (msg=%q)", tre.Unbounded, tc.wantUnbounded, err.Error())
			}
			if tre.Subsearch != tc.wantSubsearch {
				t.Errorf("Subsearch = %v, want %v (msg=%q)", tre.Subsearch, tc.wantSubsearch, err.Error())
			}
			if tc.wantContains != "" && !strings.Contains(err.Error(), tc.wantContains) {
				t.Errorf("error %q missing %q", err.Error(), tc.wantContains)
			}
		})
	}
}

func TestMaxTimeRangePerIndexOverrides(t *testing.T) {
	t.Parallel()
	db, now := openTimeRangeDB(t, 7*24*time.Hour)

	auditLimit := 90 * 24 * time.Hour
	if ok, err := db.SetIndexMaxTimeRange("audit", &auditLimit); !ok || err != nil {
		t.Fatalf("SetIndexMaxTimeRange audit: ok=%v err=%v", ok, err)
	}

	// audit allows 30d (under its 90d override), logs still refuses 30d (inherits 7d).
	if _, err := db.Query(t.Context(), mustCompile(t, `source=audit earliest=-30d | stats count()`), QueryOptions{Now: now}); err != nil {
		t.Fatalf("audit 30d should succeed: %v", err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=audit earliest=-100d | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) || !strings.Contains(err.Error(), `index "audit" max_time_range`) {
		t.Fatalf("audit 100d err = %v, want index override error", err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=logs earliest=-30d | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) || !strings.Contains(err.Error(), `query.max_time_range`) {
		t.Fatalf("logs 30d err = %v, want server limit error", err)
	}

	// Multi-source scan uses the strictest limit across its sources (min(7d, 90d) = 7d).
	if _, err := db.Query(t.Context(), mustCompile(t, `source=logs,audit earliest=-30d | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) {
		t.Fatalf("logs,audit 30d should fail against logs 7d limit, got %v", err)
	}
	// Wildcard scan also enforces strictest limit.
	if _, err := db.Query(t.Context(), mustCompile(t, `source=* earliest=-30d | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) {
		t.Fatalf("source=* 30d should fail, got %v", err)
	}

	// Explicit 0 override disables the limit for that index even when server limit is set.
	zero := time.Duration(0)
	if ok, err := db.SetIndexMaxTimeRange("audit", &zero); !ok || err != nil {
		t.Fatalf("SetIndexMaxTimeRange audit 0: ok=%v err=%v", ok, err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=audit | stats count()`), QueryOptions{Now: now}); err != nil {
		t.Fatalf("audit unbounded with 0 override should succeed: %v", err)
	}

	// Server limit 0 with a positive per-index override still enforces that index's cap.
	db.SetMaxTimeRange(0)
	narrow := 6 * time.Hour
	if ok, err := db.SetIndexMaxTimeRange("logs", &narrow); !ok || err != nil {
		t.Fatalf("SetIndexMaxTimeRange logs 6h: ok=%v err=%v", ok, err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=audit | stats count()`), QueryOptions{Now: now}); err != nil {
		t.Fatalf("audit unbounded with server=0 should succeed: %v", err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=logs earliest=-12h | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) || !strings.Contains(err.Error(), `index "logs" max_time_range`) {
		t.Fatalf("logs 12h with 6h override err = %v", err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=* earliest=-12h | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) || !strings.Contains(err.Error(), `index "logs" max_time_range`) {
		t.Fatalf("source=* 12h with logs 6h override err = %v", err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=logs earliest=-2h | stats count()`), QueryOptions{Now: now}); err != nil {
		t.Fatalf("logs 2h within 6h override failed: %v", err)
	}

	// Clearing override with nil restores server inheritance (now 0 = unlimited).
	if ok, err := db.SetIndexMaxTimeRange("logs", nil); !ok || err != nil {
		t.Fatalf("SetIndexMaxTimeRange logs nil: ok=%v err=%v", ok, err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=logs | stats count()`), QueryOptions{Now: now}); err != nil {
		t.Fatalf("logs unbounded after clearing override failed: %v", err)
	}
}

func TestMaxTimeRangeReopenPreservesIndexOverrideGate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	db, err := Open(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	limit := 6 * time.Hour
	if _, _, err := db.CreateIndex("firehose", columnar.Settings{MaxTimeRange: &limit}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with server MaxTimeRange = 0; persisted per-index override must still activate the gate.
	db, err = Open(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, err := db.Query(t.Context(), mustCompile(t, `source=firehose earliest=-12h | stats count()`), QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) {
		t.Fatalf("reopened firehose 12h: got %v, want ErrTimeRangeTooWide", err)
	}
	if _, err := db.Query(t.Context(), mustCompile(t, `source=firehose earliest=-2h | stats count()`), QueryOptions{Now: now}); err != nil {
		t.Fatalf("reopened firehose 2h: %v", err)
	}
}

func TestMaxTimeRangeRejectsBeforeAdmissionSlotOrJob(t *testing.T) {
	t.Parallel()
	db, err := Open(Config{
		Dir:           t.TempDir(),
		MaxConcurrent: 1,
		MaxQueued:     0,
		QueueTimeout:  0,
		MaxTimeRange:  24 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	if _, err := db.AppendObjects("logs", []byte(fmt.Sprintf(`{"_time":%q,"msg":"ok"}`+"\n", now.Add(-time.Minute).Format(time.RFC3339)))); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	permitted := mustCompile(t, `source=logs earliest=-1h | stats count()`)
	tooWide := mustCompile(t, `source=logs earliest=-30d | stats count()`)

	// Hold the single concurrency slot so any query attempting admission gets ErrTooManyQueries.
	err = db.QueryInto(t.Context(), permitted, QueryOptions{Now: now}, func(*columnar.Result) {
		jobsBefore := len(db.Jobs())
		if _, err := db.Query(context.Background(), tooWide, QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) {
			t.Errorf("Query while slot full: got %v, want ErrTimeRangeTooWide", err)
		}
		if _, err := db.Submit(tooWide, `source=logs earliest=-30d | stats count()`, QueryOptions{Now: now}); !errors.Is(err, ErrTimeRangeTooWide) {
			t.Errorf("Submit while slot full: got %v, want ErrTimeRangeTooWide", err)
		}
		if got := len(db.Jobs()); got != jobsBefore {
			t.Errorf("rejected Submit registered a job: got %d, want %d", got, jobsBefore)
		}
		// Per-query negative override bypasses time range check and reaches admission (ErrTooManyQueries).
		if _, err := db.Query(context.Background(), tooWide, QueryOptions{Now: now, MaxTimeRange: -1}); !errors.Is(err, ErrTooManyQueries) {
			t.Errorf("exempt query while slot full: got %v, want ErrTooManyQueries", err)
		}
	})
	if err != nil {
		t.Fatalf("permitted QueryInto failed: %v", err)
	}
}
