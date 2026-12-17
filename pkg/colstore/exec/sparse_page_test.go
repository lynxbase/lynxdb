package exec_test

import (
	"fmt"
	"testing"
	"time"
)

// A small page can examine only the newest rows of a block. Reusing a
// filter for a larger page must still find its older matches.
func TestNewestPageReusesOnlyCompleteSelections(t *testing.T) {
	t.Parallel()
	const rows = 8192
	docs := make([][]byte, rows)
	for i := range docs {
		text := "other"
		if i%21 == 0 {
			text = "rare message"
		} else if i%13 == 0 {
			text = "another message"
		}
		ts := 1_700_000_000_000_000 + (i*499%rows)/4
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"id":%d,"msg":%q}`, ts, i, text)
	}
	full := referenceRows(t, docs, "ts")
	snap := buildTable(t, docs, "ts", layout{blockRows: 128, parts: 3, sortKey: []string{"id"}}).Snapshot()
	t.Cleanup(snap.Release)
	page := func(t *testing.T, word string, n, workers int) {
		t.Helper()
		q := fmt.Sprintf("source=bluesky | where match(msg, '%s') | fields _time, id | sort - _time, id | head %d", word, n)
		plan, err := pplPlan(q, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		check(t, snap, full, plan, true, workers)
	}
	for _, n := range []int{1, 20, 221, 4096, 20} {
		for _, word := range []string{"rare", "another"} {
			page(t, word, n, 1)
		}
	}
	for _, workers := range []int{1, 2, 4, 8} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			t.Parallel()
			page(t, "rare", 373, workers)
		})
	}
}
