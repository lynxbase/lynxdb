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
