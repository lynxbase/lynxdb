package lakeexec

import (
	"math"
	"testing"
)

func TestPlainEpochNanosBounds(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		lo, hi, wantLo, wantHi int64
		ok                     bool
	}{
		{"seconds", 1798185300, 1798185599, 1798185300000000000, 1798185599000000000, true},
		{"millis", 1798185300000, 1798185599000, 1798185300000000000, 1798185599000000000, true},
		{"micros", 1798185300000000, 1798185599000000, 1798185300000000000, 1798185599000000000, true},
		{"nanos", 1798185300000000000, 1798185599000000000, 1798185300000000000, 1798185599000000000, true},
		{"negative", -1001, -1000, -1001000000000, -1000000000000, true},
		{"mixed_units", 1798185300, 1798185599000, 0, 0, false},
		{"cross_zero", -1798185300000000000, 1798185599000000000, 0, 0, false},
		{"overflow", 10000000000, 10000000001, 0, 0, false},
		{"reversed", math.MaxInt64, math.MinInt64, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lo, hi, ok := plainEpochNanosBounds(tc.lo, tc.hi)
			if ok != tc.ok || lo != tc.wantLo || hi != tc.wantHi {
				t.Fatalf("got (%d,%d,%t), want (%d,%d,%t)", lo, hi, ok, tc.wantLo, tc.wantHi, tc.ok)
			}
		})
	}
}
