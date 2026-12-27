package exec

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func TestTimePartsMatchGoTimeUTC(t *testing.T) {
	edges := []int64{
		math.MinInt64,
		math.MinInt64 + 1,
		-86400*1_000_000_000 - 1,
		-86400 * 1_000_000_000,
		-3600 * 1_000_000_000,
		-60 * 1_000_000_000,
		-1_000_000_000,
		-1,
		0,
		1,
		1_000_000_000 - 1,
		1_000_000_000,
		60*1_000_000_000 - 1,
		60 * 1_000_000_000,
		3600*1_000_000_000 - 1,
		3600 * 1_000_000_000,
		86400*1_000_000_000 - 1,
		86400 * 1_000_000_000,
		math.MaxInt64 - 1,
		math.MaxInt64,
	}
	// Leap years, non-leap centuries, 400-year leap centuries, month boundaries.
	dates := []time.Time{
		time.Date(1678, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1900, 2, 28, 23, 59, 59, 999999999, time.UTC),
		time.Date(1900, 3, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 999999999, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1999, 12, 31, 23, 59, 59, 0, time.UTC),
		time.Date(2000, 2, 29, 12, 34, 56, 789, time.UTC),
		time.Date(2000, 3, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 2, 29, 23, 59, 59, 999999999, time.UTC),
		time.Date(2100, 2, 28, 23, 59, 59, 999999999, time.UTC),
		time.Date(2100, 3, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2261, 12, 31, 23, 59, 59, 999999999, time.UTC),
	}
	for _, dt := range dates {
		edges = append(edges, dt.UnixNano())
	}
	rng := rand.New(rand.NewPCG(2026, 42))
	for range 50_000 {
		edges = append(edges, int64(rng.Uint64()))
	}

	for _, ns := range edges {
		tm := time.Unix(0, ns).UTC()
		if got, want := hourOfDay(ns), int64(tm.Hour()); got != want {
			t.Fatalf("hourOfDay(%d) = %d, want %d (%v)", ns, got, want, tm)
		}
		if got, want := minuteOfHour(ns), int64(tm.Minute()); got != want {
			t.Fatalf("minuteOfHour(%d) = %d, want %d (%v)", ns, got, want, tm)
		}
		if got, want := secondOfMinute(ns), int64(tm.Second()); got != want {
			t.Fatalf("secondOfMinute(%d) = %d, want %d (%v)", ns, got, want, tm)
		}
		y, m, d := civilFromUnixNanos(ns)
		if y != int64(tm.Year()) || m != int64(tm.Month()) || d != int64(tm.Day()) {
			t.Fatalf("civilFromUnixNanos(%d) = (%d,%d,%d), want (%d,%d,%d) (%v)",
				ns, y, m, d, tm.Year(), tm.Month(), tm.Day(), tm)
		}
	}
}
