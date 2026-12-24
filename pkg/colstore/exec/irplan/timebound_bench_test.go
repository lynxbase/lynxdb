package irplan_test

import (
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec/irplan"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func BenchmarkBindScanTimeAndPlan(b *testing.B) {
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		q    string
	}{
		{"now_sub_3h", `source=logs | where _time > now() - interval 3 hour | stats count()`},
		{"date_sub_1mon", `source=logs | where _time > date_sub(now(), interval 1 month) | stats count()`},
		{"now_window_and_level", `source=logs | where _time > now() - interval 3 hour and _time <= now() - interval 1 hour and level = "ERROR" | stats count() by host`},
		{"control_no_time", `source=logs | where level = "ERROR" | stats count() by host`},
	}
	for _, tc := range cases {
		c, err := query.Compile(tc.q)
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
		}
		b.Run("bind/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = irplan.BindScanTime(c.Plan.Root, now)
			}
		})
		b.Run("plan/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bound := irplan.BindScanTime(c.Plan.Root, now)
				if _, err := irplan.Plan(&ir.Plan{Root: bound}, irplan.Options{Now: now}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkScanTimeRange(b *testing.B) {
	now := time.Date(2026, 6, 15, 16, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		q    string
	}{
		{"earliest_3h", `source=logs earliest=-3h | stats count()`},
		{"now_sub_3h", `source=logs | where _time >= now() - interval 3 hour | stats count()`},
		{"now_window_and_level", `source=logs | where _time >= now() - interval 3 hour and _time <= now() - interval 1 hour and level = "ERROR" | stats count() by host`},
		{"control_no_time", `source=logs | where level = "ERROR" | stats count() by host`},
	}
	for _, tc := range cases {
		c, err := query.Compile(tc.q)
		if err != nil {
			b.Fatalf("compile %s: %v", tc.name, err)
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
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _, _ = irplan.ScanTimeRange(scan, cond, now)
			}
		})
	}
}
