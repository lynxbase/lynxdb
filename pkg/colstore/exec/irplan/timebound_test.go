package irplan_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestBindScanTimeAndFoldNow(t *testing.T) {
	base := time.Date(2024, 3, 31, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name         string
		q            string
		now          time.Time
		wantEarliest time.Time
		wantLatest   time.Time
		wantBounded  bool
	}{
		{
			name:         "now minus interval hour",
			q:            `source=logs | where _time > now() - interval 3 hour | stats count()`,
			now:          base,
			wantEarliest: base.Add(-3*time.Hour + time.Nanosecond),
			wantBounded:  true,
		},
		{
			name:         "date_sub interval hour",
			q:            `source=logs | where _time > date_sub(now(), interval 3 hour) | stats count()`,
			now:          base,
			wantEarliest: base.Add(-3*time.Hour + time.Nanosecond),
			wantBounded:  true,
		},
		{
			name:         "date_add negative interval hour",
			q:            `source=logs | where _time >= date_add(now(), interval -3 hour) | stats count()`,
			now:          base,
			wantEarliest: base.Add(-3 * time.Hour),
			wantBounded:  true,
		},
		{
			name:         "reversed comparison",
			q:            `source=logs | where now() - interval 3 hour < _time | stats count()`,
			now:          base,
			wantEarliest: base.Add(-3*time.Hour + time.Nanosecond),
			wantBounded:  true,
		},
		{
			name:         "both ends and field predicate",
			q:            `source=logs | where _time >= now() - interval 3 hour and _time <= now() - interval 1 hour and level = "ERROR" | stats count()`,
			now:          base,
			wantEarliest: base.Add(-3 * time.Hour),
			wantLatest:   base.Add(-time.Hour + time.Nanosecond),
			wantBounded:  true,
		},
		{
			name:         "calendar leap-year month clamp",
			q:            `source=logs | where _time >= date_sub(now(), interval 1 month) | stats count()`,
			now:          base, // 2024-03-31 -> 2024-02-29
			wantEarliest: time.Date(2024, 2, 29, 12, 0, 0, 0, time.UTC),
			wantBounded:  true,
		},
		{
			name:         "calendar non-leap month clamp",
			q:            `source=logs | where _time >= date_sub(now(), interval 1 month) | stats count()`,
			now:          time.Date(2025, 3, 31, 12, 0, 0, 0, time.UTC),
			wantEarliest: time.Date(2025, 2, 28, 12, 0, 0, 0, time.UTC),
			wantBounded:  true,
		},
		{
			name:         "calendar year boundary",
			q:            `source=logs | where _time >= date_sub(now(), interval 1 month) | stats count()`,
			now:          time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC),
			wantEarliest: time.Date(2025, 12, 15, 0, 0, 0, 0, time.UTC),
			wantBounded:  true,
		},
		{
			name:         "non-UTC clock uses UTC consistently",
			q:            `source=logs | where _time >= curdate() and _time < now() | stats count()`,
			now:          time.Date(2024, 3, 31, 2, 30, 0, 0, time.FixedZone("CET+2", 2*3600)), // 00:30 UTC
			wantEarliest: time.Date(2024, 3, 31, 0, 0, 0, 0, time.UTC),
			wantLatest:   time.Date(2024, 3, 31, 0, 30, 0, 0, time.UTC),
			wantBounded:  true,
		},
		{
			name:         "curdate minus interval day",
			q:            `source=logs | where _time >= curdate() - interval 7 day | stats count()`,
			now:          base,
			wantEarliest: time.Date(2024, 3, 24, 0, 0, 0, 0, time.UTC),
			wantBounded:  true,
		},
		{
			name:         "timestampadd",
			q:            `source=logs | where _time >= timestampadd(HOUR, -2, now()) | stats count()`,
			now:          base,
			wantEarliest: base.Add(-2 * time.Hour),
			wantBounded:  true,
		},
		{
			name:         "subtime",
			q:            `source=logs | where _time >= subtime(now(), '01:30:00') | stats count()`,
			now:          base,
			wantEarliest: base.Add(-90 * time.Minute),
			wantBounded:  true,
		},
		{
			name:         "date of now",
			q:            `source=logs | where _time >= date(now()) | stats count()`,
			now:          base,
			wantEarliest: time.Date(2024, 3, 31, 0, 0, 0, 0, time.UTC),
			wantBounded:  true,
		},
		{
			name:         "from_unixtime unix_timestamp",
			q:            `source=logs | where _time >= from_unixtime(unix_timestamp() - 3600) | stats count()`,
			now:          base,
			wantEarliest: base.Add(-time.Hour),
			wantBounded:  true,
		},
		{
			name:         "negated comparison",
			q:            `source=logs | where not (_time <= now() - interval 1 hour) | stats count()`,
			now:          base,
			wantEarliest: base.Add(-time.Hour + time.Nanosecond),
			wantBounded:  true,
		},
		{
			name:         "equality bound",
			q:            `source=logs | where _time = now() | stats count()`,
			now:          base,
			wantEarliest: base,
			wantLatest:   base.Add(time.Nanosecond),
			wantBounded:  true,
		},
		{
			name:         "intersects with wider earliest",
			q:            `source=logs earliest=-6h | where _time >= now() - interval 2 hour | stats count()`,
			now:          base,
			wantEarliest: base.Add(-2 * time.Hour),
			wantBounded:  true,
		},
		{
			name:         "keeps tighter earliest and adds upper bound",
			q:            `source=logs earliest=-1h | where _time >= now() - interval 6 hour and _time < now() - interval 10 minute | stats count()`,
			now:          base,
			wantEarliest: base.Add(-time.Hour),
			wantLatest:   base.Add(-10 * time.Minute),
			wantBounded:  true,
		},
		{
			name:        "field comparison stays unbounded",
			q:           `source=logs | where _time > other_ts | stats count()`,
			now:         base,
			wantBounded: false,
		},
		{
			name:        "field arithmetic stays unbounded",
			q:           `source=logs | where _time > other_ts - interval 1 hour | stats count()`,
			now:         base,
			wantBounded: false,
		},
		{
			name:        "volatile sysdate stays unbounded",
			q:           `source=logs | where _time > sysdate() - interval 1 hour | stats count()`,
			now:         base,
			wantBounded: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := query.Compile(tc.q)
			if err != nil {
				t.Fatalf("compile %q: %v", tc.q, err)
			}
			before := ir.Render(c.Plan)
			bound := irplan.BindScanTime(c.Plan.Root, tc.now)
			if after := ir.Render(c.Plan); after != before {
				t.Fatalf("BindScanTime mutated compiled plan:\nbefore:\n%s\nafter:\n%s", before, after)
			}
			var scan *ir.Scan
			ir.WalkPlan(bound, func(n ir.Node) bool {
				if s, ok := n.(*ir.Scan); ok {
					scan = s
				}

				return true
			})
			if scan == nil {
				t.Fatal("missing scan")
			}
			if !tc.wantBounded {
				if !scan.Time.IsZero() {
					t.Fatalf("got scan.Time = %s, want unbounded", scan.Time)
				}

				return
			}
			gotLo, gotHi := scan.Time.Resolve(tc.now)
			if !gotLo.Equal(tc.wantEarliest) || !gotHi.Equal(tc.wantLatest) {
				t.Fatalf("resolved = [%v, %v), want [%v, %v)", gotLo, gotHi, tc.wantEarliest, tc.wantLatest)
			}
		})
	}
}

func TestCachedPlanResolvesDifferentNowConcurrently(t *testing.T) {
	const src = `source=logs | where _time > now() - interval 1 hour | stats count()`
	c, err := query.Compile(src)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	store, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		TimeField: "ts", Partition: time.Hour, MergeFanIn: -1, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var lines bytes.Buffer
	for _, ago := range []time.Duration{10 * time.Minute, 2 * time.Hour, 3*time.Hour + 10*time.Minute, 5 * time.Hour} {
		fmt.Fprintf(&lines, `{"ts":%q}`+"\n", base.Add(-ago).Format(time.RFC3339Nano))
	}
	if _, err := store.AppendRows(lines.Bytes(), base.UnixNano(), colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
	if err := store.Sync(); err != nil {
		t.Fatal(err)
	}
	snap := store.Table().Snapshot()
	defer snap.Release()
	t1 := base
	t2 := base.Add(-3 * time.Hour)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range 25 {
				now := t1
				want := int64(1)
				if (g+i)%2 == 1 {
					now = t2
					want = 3
				}
				bound := &ir.Plan{Root: irplan.BindScanTime(c.Plan.Root, now)}
				plan, err := irplan.Plan(bound, irplan.Options{Now: now})
				if err != nil {
					t.Errorf("plan: %v", err)

					return
				}
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
				if err != nil {
					t.Errorf("run: %v", err)

					return
				}
				if got := res.Value(0, 0).Int; got != want {
					t.Errorf("now=%v: got %d, want %d", now, got, want)

					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestScanTimeRangeZeroAlloc(t *testing.T) {
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	cases := []struct {
		name         string
		q            string
		wantEarliest time.Time
		wantLatest   time.Time
		wantEmpty    bool
	}{
		{
			name:         "earliest_and_latest",
			q:            `source=logs earliest=-3h latest=now | stats count()`,
			wantEarliest: now.Add(-3 * time.Hour),
			wantLatest:   now,
		},
		{
			name:         "now_sub_interval",
			q:            `source=logs | where _time >= now() - interval 3 hour | stats count()`,
			wantEarliest: now.Add(-3 * time.Hour),
		},
		{
			name:         "now_window_and_extra_filter",
			q:            `source=logs | where _time >= now() - interval 3 hour and _time < now() - interval 1 hour and level = "ERROR" | stats count()`,
			wantEarliest: now.Add(-3 * time.Hour),
			wantLatest:   now.Add(-1 * time.Hour),
		},
		{
			name:      "inverted_window_empty",
			q:         `source=logs | where _time >= now() - interval 1 hour and _time < now() - interval 3 hour | stats count()`,
			wantEmpty: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := query.Compile(tc.q)
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			var scan *ir.Scan
			var cond ir.Expr
			ir.WalkPlan(c.Plan.Root, func(n ir.Node) bool {
				if f, ok := n.(*ir.Filter); ok {
					if s, ok := f.Input.(*ir.Scan); ok {
						scan, cond = s, f.Cond
						return false
					}
				}
				if s, ok := n.(*ir.Scan); ok && scan == nil {
					scan = s
					return false
				}
				return true
			})
			if scan == nil {
				t.Fatalf("no scan found in plan for %q", tc.q)
			}
			earliest, latest, empty := irplan.ScanTimeRange(scan, cond, now)
			if empty != tc.wantEmpty {
				t.Fatalf("empty = %v, want %v", empty, tc.wantEmpty)
			}
			if !tc.wantEmpty {
				if !earliest.Equal(tc.wantEarliest) || !latest.Equal(tc.wantLatest) {
					t.Fatalf("got [%v, %v), want [%v, %v)", earliest, latest, tc.wantEarliest, tc.wantLatest)
				}
			}
			if allocs := testing.AllocsPerRun(100, func() {
				_, _, _ = irplan.ScanTimeRange(scan, cond, now)
			}); allocs != 0 {
				t.Errorf("ScanTimeRange allocated %.1f times/op, want 0", allocs)
			}
		})
	}
}

func TestMaxNanoTimeRangePushdown(t *testing.T) {
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)
	for _, q := range []string{
		`source=logs | where _time = timestamp('2262-04-11T23:47:16.854775807Z')`,
		`source=logs | where _time <= timestamp('2262-04-11T23:47:16.854775807Z')`,
	} {
		c, err := query.Compile(q)
		if err != nil {
			t.Fatalf("compile %q: %v", q, err)
		}
		plan, err := irplan.Plan(c.Plan, irplan.Options{Now: now})
		if err != nil {
			t.Fatalf("irplan.Plan(%q): %v", q, err)
		}
		var scan *exec.Scan
		for n := plan; n != nil; {
			switch x := n.(type) {
			case *exec.Scan:
				scan = x
				n = nil
			case *exec.Sort:
				n = x.Input
			case *exec.Project:
				n = x.Input
			case *exec.Filter:
				n = x.Input
			default:
				n = nil
			}
		}
		if scan == nil || scan.Filter == nil {
			t.Fatalf("%q: expected scan with filter", q)
		}
		re := exec.NewRowExpr(scan.Filter)
		if !re.True(maxTimeRow(math.MaxInt64)) {
			t.Fatalf("%q: filter rejected MaxInt64 timestamp", q)
		}
	}

	// Out-of-range RFC3339 timestamp() must evaluate to null, not wrap to 1715.
	tsCall := &ir.Call{
		Func: ir.MustFunc("timestamp"),
		Args: []ir.Expr{ir.StringLit("2300-01-01T00:00:00Z")},
		T:    ir.Timestamp,
	}
	e, err := irplan.Expr(tsCall, irplan.Options{Now: now})
	if err != nil {
		t.Fatalf("irplan.Expr(timestamp(2300)): %v", err)
	}
	if v := exec.NewRowExpr(e).Value(maxTimeRow(0)); v.Kind != vec.KindNull && v.Kind != exec.KindAny {
		t.Fatalf("timestamp('2300-01-01T00:00:00Z') = %+v, want null", v)
	}

	// Out-of-range time literal comparisons must not wrap UnixNano.
	cmpLow := &ir.Binary{
		Op: ir.OpGe,
		L:  &ir.FieldRef{Name: "_time", T: ir.Timestamp},
		R:  ir.TimestampLit(time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC)),
		T:  ir.Bool,
	}
	eLow, err := irplan.Expr(cmpLow, irplan.Options{Now: now})
	if err != nil {
		t.Fatalf("irplan.Expr(_time >= 1600): %v", err)
	}
	if !exec.NewRowExpr(eLow).True(maxTimeRow(now.UnixNano())) {
		t.Fatalf("_time >= 1600-01-01 rejected modern timestamp")
	}

	// ScanTimeRange must report empty for _time > MaxNanoTime.
	scan := &ir.Scan{Time: &ir.TimeRange{Earliest: ir.AbsoluteBound(ir.MaxNanoTime.Add(1))}}
	if _, _, empty := irplan.ScanTimeRange(scan, nil, now); !empty {
		t.Fatalf("ScanTimeRange(earliest > MaxNanoTime) expected empty=true")
	}
}

type maxTimeRow int64

func (r maxTimeRow) Field(path string) exec.Value {
	if path == "_time" {
		return exec.Value{Kind: vec.KindInt, Int: int64(r)}
	}
	return exec.Value{}
}

func (r maxTimeRow) Values(fn func(exec.Value) bool) {
	fn(exec.Value{Kind: vec.KindInt, Int: int64(r)})
}
