package exec_test

import (
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

func TestMatchAnyHiddenCondition(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 1024)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"card":"4111","user.n":4111,"tags":["4111"]}`, 1700000000000000+i))
	}
	tbl := buildTable(t, docs, "ts", layout{blockRows: 256, parts: 1, shared: true})
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()
	for _, tc := range []struct {
		hide []string
		want int64
	}{
		{[]string{"card", "user.*", "tags"}, 0}, {[]string{"card", "tags"}, 1024}, {nil, 1024}, {[]string{"user", "tags"}, 1024}, {[]string{"user", "card"}, 1024},
	} {
		for _, text := range []bool{false, true} {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: exec.MatchAny(tokenfilter.Word("4111")), Hidden: tc.hide}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
			res, err := exec.Run(t.Context(), snap, plan, exec.Options{ScanText: text})
			if err != nil {
				t.Fatal(err)
			}
			if got := res.Value(0, 0).Int; got != tc.want {
				t.Fatalf("hide %v text %t: got %d want %d", tc.hide, text, got, tc.want)
			}
		}
	}
}

func BenchmarkRestrictedCount(b *testing.B) {
	tbl := buildTable(b, presenceCountDocs(), "ts", layout{blockRows: 64, parts: 1, sortKey: []string{"coll"}})
	defer tbl.Close()
	snap := tbl.Snapshot()
	defer snap.Release()
	for _, hide := range [][]string{nil, {"coll", "reply.*"}} {
		b.Run(fmt.Sprintf("hidden=%d", len(hide)), func(b *testing.B) {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: exec.Eq(anyOf("coll"), exec.Str("feed.post")), Hidden: hide}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
			b.ReportAllocs()
			for b.Loop() {
				res, err := exec.Run(b.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					b.Fatal(err)
				}
				if res.Value(0, 0).Int != 256 || res.Stats.SkippedByKey+res.Stats.SkippedByStats+res.Stats.SkippedByToken == 0 {
					b.Fatal(res.Stats)
				}
			}
		})
	}
}
