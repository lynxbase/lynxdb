package exec_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
)

func TestProjectedPagesKeepTheirStrings(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 2600)
	for i := range docs {
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"id":%d,"account":"user-%03d","msg":"message %d"}`,
			1_700_000_000_000_000+i/4, i, i%203, i)
	}
	full := referenceRows(t, docs, "ts")
	snap := buildTable(t, docs, "ts", layout{blockRows: 128, parts: 3, sortKey: []string{"account"}}).Snapshot()
	t.Cleanup(snap.Release)
	page := func(t *testing.T, n, workers int) *exec.Result {
		t.Helper()
		q := fmt.Sprintf("source=bluesky | fields _time, id, account, msg | sort - _time, id | head %d", n)
		plan, err := pplPlan(q, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		return check(t, snap, full, plan, true, workers)
	}
	first := page(t, 1001, 32)
	want := resultRows(first)
	t.Run("read other pages", func(t *testing.T) {
		for _, n := range []int{1, 2, 20, 256, 257, 521, 1001} {
			t.Run(fmt.Sprint(n), func(t *testing.T) {
				t.Parallel()
				page(t, n, 32)
				page(t, n, 1)
			})
		}
	})
	if !slices.Equal(resultRows(first), want) {
		t.Fatal("another page changed the earlier result")
	}
}
