package columnar

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/ir"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func buildMultiBlockTimeDB(t *testing.T, sortKey []string) (*DB, time.Time) {
	t.Helper()
	db, err := Open(Config{
		Dir: t.TempDir(),
		Store: colstore.StoreOptions{
			TimeField:     "ts",
			SortKey:       sortKey,
			Partition:     2 * time.Hour,
			BlockRows:     512,
			BufferBytes:   1 << 20,
			MergeFanIn:    -1,
			FlushInterval: -1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	// 16 hours of events spanning midnight UTC (8 partitions, >14 blocks total),
	// 1 event every 6s = 9,600 events.
	now := time.Date(2026, 6, 15, 8, 0, 0, 0, time.UTC)
	start := now.Add(-16 * time.Hour)
	levels := [4]string{"INFO", "WARN", "ERROR", "DEBUG"}
	hosts := [4]string{"web-1", "web-2", "api-1", "api-2"}
	var buf bytes.Buffer
	for i := range 9600 {
		ts := start.Add(time.Duration(i) * 6 * time.Second)
		other := ts.Add(-30 * time.Minute)
		if i%5 == 0 {
			other = ts.Add(30 * time.Minute)
		}
		fmt.Fprintf(&buf, `{"ts":%q,"other_ts":%q,"level":%q,"host":%q,"id":%d}`+"\n",
			ts.Format(time.RFC3339Nano),
			other.Format(time.RFC3339Nano),
			levels[i%len(levels)],
			hosts[(i/3)%len(hosts)],
			i,
		)
	}
	if _, err := db.AppendRows("logs", buf.Bytes(), colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	return db, now
}

func runColumnarQuery(t *testing.T, db *DB, q string, now time.Time, rowsOnly bool) *Result {
	t.Helper()
	c, err := query.Compile(q)
	if err != nil {
		t.Fatalf("compile %q: %v", q, err)
	}
	res, err := Run(context.Background(), c.Plan, db, Options{Now: now, Workers: 2, rows: rowsOnly})
	if err != nil {
		t.Fatalf("run %q (rows=%v): %v", q, rowsOnly, err)
	}

	return res
}

func resultJSON(t *testing.T, res *Result) string {
	t.Helper()
	var buf bytes.Buffer
	for i := range res.Len() {
		buf.Write(res.AppendJSON(nil, i))
		buf.WriteByte('\n')
	}

	return buf.String()
}

func TestNowTimeFiltersSkipBlocksAndMatchEarliest(t *testing.T) {
	layouts := []struct {
		name    string
		sortKey []string
	}{
		{"default", nil},
		{"keyed", []string{"host"}},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			db, now := buildMultiBlockTimeDB(t, layout.sortKey)

			// Baseline: earliest=-3h skips blocks outside the 3h window.
			baseRes := runColumnarQuery(t, db, `source=logs earliest=-3h | stats count()`, now, false)
			baseStats, ok := baseRes.Stats()
			if !ok || baseStats.SkippedByTime == 0 {
				t.Fatalf("earliest=-3h expected SkippedByTime > 0, got ok=%v stats=%+v", ok, baseStats)
			}
			baseOut := resultJSON(t, baseRes)

			equiv := []string{
				`source=logs | where _time >= now() - interval 3 hour | stats count()`,
				`source=logs | where _time >= date_sub(now(), interval 3 hour) | stats count()`,
				`source=logs | where _time >= date_add(now(), interval -3 hour) | stats count()`,
				`source=logs | where now() - interval 3 hour <= _time | stats count()`,
				`source=logs | where _time >= timestampadd(HOUR, -3, now()) | stats count()`,
				`source=logs | where _time >= subtime(now(), '03:00:00') | stats count()`,
				`source=logs | where _time >= from_unixtime(unix_timestamp() - 10800) | stats count()`,
				`source=logs | where not (_time < now() - interval 3 hour) | stats count()`,
				`source=logs | eval cutoff = now() - interval 3 hour | where _time >= cutoff | stats count()`,
			}
			for _, q := range equiv {
				res := runColumnarQuery(t, db, q, now, false)
				if got := resultJSON(t, res); got != baseOut {
					t.Errorf("%s:\ngot:  %s\nwant: %s", q, got, baseOut)
				}
				st, ok := res.Stats()
				if !ok {
					t.Errorf("%s: missing columnar stats", q)

					continue
				}
				if st.SkippedByTime != baseStats.SkippedByTime || st.Blocks != baseStats.Blocks {
					t.Errorf("%s: stats blocks=%d skipped_by_time=%d, want blocks=%d skipped_by_time=%d",
						q, st.Blocks, st.SkippedByTime, baseStats.Blocks, baseStats.SkippedByTime)
				}
				// Verify exact agreement with row-operator execution path.
				rowRes := runColumnarQuery(t, db, q, now, true)
				if got := resultJSON(t, rowRes); got != baseOut {
					t.Errorf("%s (rows path):\ngot:  %s\nwant: %s", q, got, baseOut)
				}
			}

			// Strict > skips the same blocks and matches row-operator reference.
			for _, q := range []string{
				`source=logs | where _time > now() - interval 3 hour | stats count()`,
				`source=logs | where _time > date_sub(now(), interval 3 hour) | stats count()`,
				`source=logs | where _time > now() - interval 3 hour and level = "ERROR" | stats count() by host | sort host`,
				`source=logs | where _time >= now() - interval 5 hour and _time < now() - interval 2 hour | stats count()`,
				`source=logs | where _time > now() - interval 5 hour and _time <= now() - interval 2 hour and level = "ERROR" | stats count() by host | sort host`,
				`source=logs | where _time > now() - interval 2 hour | fields _time, host, level`,
				`source=logs | where _time >= curdate() | stats count()`,
			} {
				colRes := runColumnarQuery(t, db, q, now, false)
				rowRes := runColumnarQuery(t, db, q, now, true)
				if got, want := resultJSON(t, colRes), resultJSON(t, rowRes); got != want {
					t.Errorf("%s: columnar vs rows mismatch:\ngot:\n%s\nwant:\n%s", q, got, want)
				}
				st, ok := colRes.Stats()
				if !ok || st.SkippedByTime == 0 {
					t.Errorf("%s: expected SkippedByTime > 0, got ok=%v stats=%+v", q, ok, st)
				}
			}

			// Both ends match earliest/latest exactly in blocks skipped and rows.
			windowBase := runColumnarQuery(t, db, `source=logs earliest=-5h latest=-2h | stats count()`, now, false)
			windowNow := runColumnarQuery(t, db, `source=logs | where _time >= now() - interval 5 hour and _time < now() - interval 2 hour | stats count()`, now, false)
			wbSt, _ := windowBase.Stats()
			wnSt, _ := windowNow.Stats()
			if resultJSON(t, windowBase) != resultJSON(t, windowNow) {
				t.Errorf("window mismatch: earliest/latest=%s now=%s", resultJSON(t, windowBase), resultJSON(t, windowNow))
			}
			if wnSt.SkippedByTime != wbSt.SkippedByTime || wnSt.Blocks != wbSt.Blocks {
				t.Errorf("window stats: got blocks=%d skipped=%d, want blocks=%d skipped=%d",
					wnSt.Blocks, wnSt.SkippedByTime, wbSt.Blocks, wbSt.SkippedByTime)
			}

			// Event order preserved identically between earliest and now().
			evBase := runColumnarQuery(t, db, `source=logs earliest=-1h | fields _time, host, id`, now, false)
			evNow := runColumnarQuery(t, db, `source=logs | where _time >= now() - interval 1 hour | fields _time, host, id`, now, false)
			if resultJSON(t, evBase) != resultJSON(t, evNow) {
				t.Errorf("event rows/order differ between earliest=-1h and now() - interval 1 hour")
			}

			// Empty window skips all blocks and returns 0.
			emptyRes := runColumnarQuery(t, db, `source=logs | where _time > now() and _time < now() - interval 1 hour | stats count()`, now, false)
			emptySt, ok := emptyRes.Stats()
			if !ok || emptySt.Blocks != 0 || emptySt.SkippedByTime == 0 {
				t.Errorf("empty window: got ok=%v stats=%+v, want blocks=0 skipped_by_time>0", ok, emptySt)
			}
			if got := resultJSON(t, emptyRes); got != "{\"count()\":0}\n" {
				t.Errorf("empty window count: got %q", got)
			}

			// Non-constant field comparison reads all blocks and matches row reference.
			fieldCol := runColumnarQuery(t, db, `source=logs | where _time > other_ts | stats count()`, now, false)
			fieldRow := runColumnarQuery(t, db, `source=logs | where _time > other_ts | stats count()`, now, true)
			if got, want := resultJSON(t, fieldCol), resultJSON(t, fieldRow); got != want {
				t.Errorf("field comparison mismatch: got %s want %s", got, want)
			}
			if st, ok := fieldCol.Stats(); !ok || st.SkippedByTime != 0 {
				t.Errorf("field comparison unexpectedly skipped blocks by time: ok=%v stats=%+v", ok, st)
			}

			// Row fallback with volatile conjunct still skips blocks via BindScanTime.
			volCol := runColumnarQuery(t, db, `source=logs | where _time >= now() - interval 3 hour and rand() >= 0 | stats count()`, now, false)
			if got := resultJSON(t, volCol); got != baseOut {
				t.Errorf("volatile conjunct: got %s want %s", got, baseOut)
			}
		})
	}
}

func TestCachedNowQueryExecutesAtDifferentTimes(t *testing.T) {
	db, now := buildMultiBlockTimeDB(t, nil)
	const q = `source=logs | where _time >= now() - interval 2 hour and _time < now() | stats count()`
	c, err := query.Compile(q)
	if err != nil {
		t.Fatal(err)
	}
	before := ir.Render(c.Plan)

	// Run the same compiled plan at two distinct times and concurrently.
	t1 := now
	t2 := now.Add(-15 * time.Hour) // only 1 hour of data falls in [start, t2)
	r1, err := Run(context.Background(), c.Plan, db, Options{Now: t1, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := Run(context.Background(), c.Plan, db, Options{Now: t2, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	out1, out2 := resultJSON(t, r1), resultJSON(t, r2)
	if out1 == out2 {
		t.Fatalf("cached plan returned identical counts for shifted clocks: %s", out1)
	}
	if after := ir.Render(c.Plan); after != before {
		t.Fatalf("compiled plan mutated across runs:\nbefore:\n%s\nafter:\n%s", before, after)
	}

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range 10 {
				clock, want := t1, out1
				if (g+i)%2 == 1 {
					clock, want = t2, out2
				}
				res, err := Run(context.Background(), c.Plan, db, Options{Now: clock, Workers: 1})
				if err != nil {
					t.Errorf("concurrent run: %v", err)

					return
				}
				if got := resultJSON(t, res); got != want {
					t.Errorf("clock=%v: got %s want %s", clock, got, want)

					return
				}
			}
		}(g)
	}
	wg.Wait()
}
