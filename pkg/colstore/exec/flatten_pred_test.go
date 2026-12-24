package exec_test

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// TestFlattenedTimeAndWordCounts verifies that PPL queries combining scan time
// bounds (earliest/latest or _time BETWEEN) with multi-clause where filters
// keep UseCounts read-ahead and WordIndex directory counting with zero list or
// text reads, and agree with ScanText across full, time-cut, nested AND, and
// nested OR predicates.
func TestFlattenedTimeAndWordCounts(t *testing.T) {
	t.Parallel()
	const (
		blockRows = 4096
		numBlocks = 4
	)
	r := rand.New(rand.NewSource(249))
	filler := []string{"alpha", "beta", "gamma", "delta", "service", "worker", "status", "handler"}
	baseTime := time.Date(2025, 9, 23, 0, 0, 0, 0, time.UTC)
	docs := make([][]byte, numBlocks*blockRows)
	for i := range docs {
		blk := i / blockRows
		svc := "frontend"
		if blk == 2 || blk == 3 {
			svc = []string{"frontend", "checkout", "payment", "auth"}[i%4]
		}
		extra := ""
		if i%8 == 0 {
			extra += " error"
		}
		if i%12 == 0 {
			extra += " timeout"
		}
		if i%20 == 0 {
			extra += " failed"
		}
		ts := baseTime.Add(time.Duration(i) * time.Second).UnixMicro()
		docs[i] = []byte(fmt.Sprintf(
			`{"ts":%d,"ServiceName":%q,"Body":"%s %s %s %s %s %s request %016x payload %08x%s"}`,
			ts, svc,
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			r.Uint64(), r.Uint32(), extra,
		))
	}

	indexedSnap := diffStore(t, docs, nil, "asasasc", false, blockRows)
	unindexedSnap := diffStoreWith(t, docs, nil, "asasasc", part.Options{NoWordIndex: true}, blockRows)

	for _, tc := range []struct {
		name     string
		ppl      string
		wantDirs int64
		wantList int64
	}{
		{
			name:     "q30_between_full_range",
			ppl:      `source=x | where match(Body, 'error') AND _time BETWEEN '2025-09-23 00:00:00' AND '2025-09-23 06:00:00' | stats count()`,
			wantDirs: numBlocks,
			wantList: 0,
		},
		{
			name:     "earliest_latest_service_and_word",
			ppl:      `source=x earliest='2025-09-23 00:00:00' latest='2025-09-23 06:00:00' | where ServiceName = 'frontend' AND match(Body, 'error') | stats count()`,
			wantDirs: 2, // blocks 0 and 1 have constant ServiceName='frontend'
			wantList: 2, // blocks 2 and 3 have mixed ServiceName
		},
		{
			name:     "q30_time_cut_mid_block",
			ppl:      `source=x | where match(Body, 'error') AND _time BETWEEN '2025-09-23 00:30:00' AND '2025-09-23 03:30:00' | stats count()`,
			wantDirs: 2, // interior blocks counted by directory
			wantList: 2, // boundary blocks cut by _time
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := pplPlan(tc.ppl, baseTime.Add(6*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			uses, err := exec.FilterUses(indexedSnap, plan)
			if err != nil {
				t.Fatal(err)
			}
			if uses["Body"] != part.UseCounts {
				t.Fatalf("FilterUses[Body] = %v, want UseCounts (all=%v)", uses["Body"], uses)
			}
			got, err := exec.Run(t.Context(), indexedSnap, plan, exec.Options{Workers: 1, Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			want, err := exec.Run(t.Context(), indexedSnap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(got), resultRows(want)) {
				t.Fatalf("got %v, want %v", resultRows(got), resultRows(want))
			}
			if got.Stats.CountedByDirectory != tc.wantDirs || got.Stats.WordsByList != tc.wantList || got.Stats.WordsByText != 0 {
				t.Fatalf("stats = %+v, want CountedByDirectory=%d WordsByList=%d WordsByText=0", got.Stats, tc.wantDirs, tc.wantList)
			}
		})
	}

	// Verify nested AND of two listed words and nested OR of three words agree
	// with ScanText on both indexed and unindexed snapshots.
	word := func(w string) *exec.Expr { return exec.Match(anyOf("Body"), tokenfilter.Word(w).IgnoreCase()) }
	tLo := exec.Ge(exec.Time(), exec.Int(baseTime.UnixNano()))
	tHi := exec.Lt(exec.Time(), exec.Int(baseTime.Add(6*time.Hour).UnixNano()))
	nestedPlans := []struct {
		name   string
		filter *exec.Expr
	}{
		{"nested_and_two_words", exec.And(tLo, tHi, word("error"), exec.And(word("timeout"), exec.Eq(anyOf("ServiceName"), exec.Str("frontend"))))},
		{"nested_or_three_words", exec.Or(exec.Or(word("error"), word("timeout")), word("failed"))},
		{"nested_or_under_time_and", exec.And(tLo, tHi, exec.And(exec.Or(exec.Or(word("error"), word("timeout")), word("failed")), exec.Eq(anyOf("ServiceName"), exec.Str("frontend"))))},
	}
	for _, tc := range nestedPlans {
		plan := &exec.Aggregate{Input: &exec.Scan{Filter: tc.filter}, Aggs: []exec.Agg{{Name: "n", Func: exec.Count}}}
		for _, s := range []struct {
			name string
			snap *colstore.Snapshot
		}{
			{"indexed", indexedSnap},
			{"unindexed", unindexedSnap},
		} {
			t.Run(tc.name+"/"+s.name, func(t *testing.T) {
				agreeCompare(t, s.snap, plan, false, tc.name+"/"+s.name)
			})
		}
	}
}
