package exec_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func atURITest(rng *rand.Rand, collection string) string {
	const alpha = "abcdefghijklmnopqrstuvwxyz234567"
	var did [24]byte
	for i := range did {
		did[i] = alpha[rng.IntN(len(alpha))]
	}
	var rkey [13]byte
	for i := range rkey {
		rkey[i] = alpha[rng.IntN(len(alpha))]
	}

	return "at://did:plc:" + string(did[:]) + "/" + collection + "/" + string(rkey[:])
}

// TestSharedResidualExecParity verifies every executor query shape (equality
// on heavy hitters & singletons, full-column group-by stats count() by uri,
// count-distinct, token match, and top-N DecodeRows) on a multi-collection
// Zipfian AT-URI table stored with encSharedResidual + compact dictionary
// exceptions against an identical plain table.
func TestSharedResidualExecParity(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(286, 42))
	excCols := []string{"app.bsky.feed.repost", "app.bsky.graph.follow", "app.bsky.graph.list"}
	const nHeavy = 1800
	heavy := make([]string, nHeavy)
	for i := range heavy {
		col := "app.bsky.feed.post"
		if i%4 == 0 {
			col = excCols[i%len(excCols)]
		}
		heavy[i] = atURITest(rng, col)
	}

	const nDocs = 28000
	docs := make([][]byte, nDocs)
	var singles []string
	for i := range docs {
		var b strings.Builder
		fmt.Fprintf(&b, `{"id":%d,"ts":%d,"k":"k%02d","n":%d`, i, 1_700_000_000_000_000+int64(i)*1000, rng.IntN(8), rng.IntN(50))
		if rng.IntN(6) != 0 {
			var u string
			if rng.Float64() < 0.56 {
				col := "app.bsky.feed.post"
				if i%3 == 0 {
					col = excCols[i%len(excCols)]
				}
				u = atURITest(rng, col)
				singles = append(singles, u)
			} else {
				u = heavy[rng.IntN(nHeavy)]
			}
			fmt.Fprintf(&b, `,"uri":%q`, u)
		}
		b.WriteString("}")
		docs[i] = []byte(b.String())
	}

	plain := buildTable(t, docs, "ts", layout{name: "plain", blockRows: 2048, parts: 1, sortKey: []string{"k"}})
	shared := buildTable(t, docs, "ts", layout{name: "shared", blockRows: 2048, parts: 1, sortKey: []string{"k"}, shared: true})

	plainSnap, sharedSnap := plain.Snapshot(), shared.Snapshot()
	defer plainSnap.Release()
	defer sharedSnap.Release()

	// Confirm the shared table actually uses encSharedResidual with compact exceptions.
	resBlocks := 0
	var blk part.Block
	hasExc := false
	for _, h := range sharedSnap.Parts() {
		id, ok := h.PathID("uri")
		if !ok {
			continue
		}
		if d, ok := h.Dictionary(id); ok && d.Odd() {
			hasExc = true
		}
		for i := 0; i < h.NumBlocks(); i++ {
			if err := h.OpenBlock(i, &blk); err != nil {
				t.Fatal(err)
			}
			if ref, ok := blk.Column(id, vec.KindString); ok && ref.SharedResidual() {
				resBlocks++
			}
		}
	}
	if resBlocks == 0 || !hasExc {
		t.Fatalf("expected encSharedResidual blocks (%d) with dictionary exceptions (%v)", resBlocks, hasExc)
	}

	hotHeavy := heavy[0]
	hotExcHeavy := heavy[4] // index%4 == 0 => exception-length collection!
	someSingle := singles[len(singles)/2]
	wordToken := hotHeavy[len("at://did:plc:") : len("at://did:plc:")+24]
	countAgg := []exec.Agg{{Name: "n", Func: exec.Count}}

	plans := map[string]exec.Node{
		"eq_heavy_modal":     &exec.Aggregate{Input: &exec.Scan{Filter: exec.Eq(str("uri"), exec.Str(hotHeavy))}, Aggs: countAgg},
		"eq_heavy_exception": &exec.Aggregate{Input: &exec.Scan{Filter: exec.Eq(str("uri"), exec.Str(hotExcHeavy))}, Aggs: countAgg},
		"eq_singleton":       &exec.Aggregate{Input: &exec.Scan{Filter: exec.Eq(str("uri"), exec.Str(someSingle))}, Aggs: countAgg},
		"eq_absent":          &exec.Aggregate{Input: &exec.Scan{Filter: exec.Eq(str("uri"), exec.Str("at://did:plc:absentabsentabsentabsent/app.bsky.feed.post/0000000000000"))}, Aggs: countAgg},
		"group_by_uri":       &exec.Aggregate{Input: &exec.Scan{}, Keys: keys("uri"), Aggs: countAgg},
		"group_by_k_uri":     &exec.Aggregate{Input: &exec.Scan{Filter: exec.Lt(num("n"), exec.Int(20))}, Keys: keys("k", "uri"), Aggs: countAgg},
		"distinct_uri":       &exec.Aggregate{Input: &exec.Scan{}, Aggs: []exec.Agg{{Name: "dc", Func: exec.CountDistinct, Arg: str("uri")}, {Name: "cnt", Func: exec.Count, Arg: str("uri")}}},
		"match_uri_token":    &exec.Aggregate{Input: &exec.Scan{Filter: exec.Match(str("uri"), tokenfilter.Word(wordToken))}, Aggs: countAgg},
		"match_any_token":    &exec.Aggregate{Input: &exec.Scan{Filter: exec.MatchAny(tokenfilter.Word(wordToken))}, Aggs: countAgg},
		"top_rows_decode":    &exec.Sort{Input: &exec.Project{Input: &exec.Scan{}, Exprs: []exec.Named{named("id", num("id")), named("uri", str("uri"))}}, By: []exec.Order{{Column: "id"}}, Limit: 50},
		"top_rest_rows":      &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: exec.Gt(num("n"), exec.Int(42))}, Rest: true}, Limit: 30},
	}

	for name, plan := range plans {
		for _, workers := range []int{1, 4} {
			if sorted, ok := plan.(*exec.Sort); ok && len(sorted.By) == 0 && workers > 1 {
				continue
			}
			answer := func(snap *colstore.Snapshot) []string {
				res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers})
				if err != nil {
					t.Fatalf("%s (workers=%d): %v", name, workers, err)
				}
				rows := namedRows(res)
				if _, sorted := plan.(*exec.Sort); !sorted {
					slices.Sort(rows)
				}

				return rows
			}
			want, got := answer(plainSnap), answer(sharedSnap)
			if !slices.Equal(got, want) {
				t.Fatalf("%s (workers=%d): got %d rows, want %d; first got=%v want=%v",
					name, workers, len(got), len(want), first(got), first(want))
			}
		}
	}
}
