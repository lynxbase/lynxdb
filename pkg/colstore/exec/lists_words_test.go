package exec_test

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// Two words of one token hash, made by cancelling the second eight bytes of
// the hash of one against the other.
const collideA, collideB = "collidea00a04aa0", "9j2fjxoz16zw9ruj"

// A search for a word whose token hash another word of the block has gives
// the rows that hold the word, with both words answered from directories when
// both fit the block budget, and the frequent word still answered from the
// directory when a rare colliding word appears in the same block.
func TestWordsOfOneHashAgreeWithText(t *testing.T) {
	t.Parallel()
	if a, b := tokenfilter.AppendHashes(nil, []byte(collideA)), tokenfilter.AppendHashes(nil, []byte(collideB)); a[0] != b[0] {
		t.Fatal("the words hash apart")
	}
	w := func(path, word string) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.Word(word).IgnoreCase())
	}
	anyField := func(word string) *exec.Expr { return exec.MatchAny(tokenfilter.Word(word).IgnoreCase()) }
	words := []string{"error", "failed", "order", "cache", "user", "retry", "timeout", "payment"}
	for _, c := range []struct {
		name     string
		extra    func(i int) string
		wantDirA bool
		wantDirB bool
	}{
		{"one word", func(i int) string {
			if i%3 == 0 {
				return collideB
			}

			return ""
		}, true, true},
		{"both words", func(i int) string {
			switch {
			case i%3 == 0:
				return collideA
			case i%3 == 1:
				return collideB
			}

			return ""
		}, true, true},
		{"frequent and rare", func(i int) string {
			switch {
			case i == 4000 || i == 8000:
				return collideB
			case i%3 == 0:
				return collideA
			}

			return ""
		}, true, false},
	} {
		r := rand.New(rand.NewSource(5))
		docs := make([][]byte, 8192)
		for i := range docs {
			docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"%s %s %s request %x %s","note":"%s %s"}`,
				1_700_000_000_000_000+int64(i)*1000, words[r.Intn(len(words))], words[r.Intn(len(words))],
				words[r.Intn(len(words))], r.Uint64(), c.extra(i), words[r.Intn(len(words))], c.extra(i+1)))
		}
		snap := diffStore(t, docs, nil, "asasasc", false, 4096)
		t.Run(c.name, func(t *testing.T) {
			for _, tc := range []struct {
				word    string
				wantDir bool
			}{
				{collideA, c.wantDirA},
				{collideB, c.wantDirB},
			} {
				word := tc.word
				filters := []*exec.Expr{w("msg", word), anyField(word), w("note", word), exec.And(w("msg", word), w("msg", "error")),
					w("msg", "request "+word), exec.Match(anyOf("msg"), tokenfilter.Prefix(word[:8]).IgnoreCase())}
				for k, f := range filters {
					count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
					s := agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
					if k == 0 && tc.wantDir && s.CountedByDirectory == 0 {
						t.Errorf("%s: expected directory counts, got %d", word, s.CountedByDirectory)
					}
					ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
					agreeCompare(t, snap, ids, false, fmt.Sprintf("ids %v", f))
				}
			}
			for _, f := range []*exec.Expr{w("msg", "error"), w("note", "error"), anyField("error"), exec.And(w("msg", "error"), w("note", "error"))} {
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
			}
		})
	}
}

// TestCollidingListedAndUnlistedPageFilter verifies that in a multi-page column
// where collideA is listed and collideB (same token hash) is unlisted on a
// single page, queries for collideA settle from the WordIndex without reading
// text pages while queries for collideB prune non-matching pages via the
// unlisted-token page-mask filter and agree with a full text scan.
func TestCollidingListedAndUnlistedPageFilter(t *testing.T) {
	t.Parallel()
	const nRows = 8192
	r := rand.New(rand.NewSource(17))
	docs := make([][]byte, nRows)
	for i := range docs {
		extra := ""
		switch {
		case i == 7000:
			extra = collideB
		case i%4 == 0:
			extra = collideA
		}
		docs[i] = []byte(fmt.Sprintf(
			`{"ts":%d,"msg":"service gateway request processed cluster=prod-eu shard=%02d a=%016x b=%016x c=%016x d=%016x %s"}`,
			1_700_000_000_000_000+int64(i)*1000, i%16, r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64(), extra,
		))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, nRows)
	w := func(word string) *exec.Expr {
		return exec.Match(anyOf("msg"), tokenfilter.Word(word).IgnoreCase())
	}

	// Frequent colliding word A is answered from the WordIndex with zero text pages read.
	countA := &exec.Aggregate{Input: &exec.Scan{Filter: w(collideA)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
	sA := agreeCompare(t, snap, countA, false, "count collideA")
	if sA.CountedByDirectory == 0 || sA.TextPagesRead != 0 {
		t.Fatalf("collideA count: expected directory count and 0 text pages read, got %+v", sA)
	}
	idsA := &exec.Project{Input: &exec.Scan{Filter: w(collideA)}, Exprs: []exec.Named{named("ts", num("ts"))}}
	agreeCompare(t, snap, idsA, false, "ids collideA")

	// Rare colliding word B is unlisted, uses page filter to skip non-matching pages, and finds exact row.
	idsB := &exec.Project{Input: &exec.Scan{Filter: w(collideB)}, Exprs: []exec.Named{named("ts", num("ts"))}}
	sB := agreeCompare(t, snap, idsB, false, "ids collideB")
	if sB.TextPagesSkipped == 0 {
		t.Fatalf("collideB ids: expected page filter to skip non-matching pages, got %+v", sB)
	}
	countB := &exec.Aggregate{Input: &exec.Scan{Filter: w(collideB)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
	agreeCompare(t, snap, countB, false, "count collideB")
}
