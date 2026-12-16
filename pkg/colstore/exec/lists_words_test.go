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
// the rows that hold the word, whether the block lists the other word or
// lists neither; and a word in two columns gives the rows of the column
// searched.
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
		name  string
		extra func(i int) string
		// listed is the word whose count the directory gives.
		listed string
	}{
		{"one word", func(i int) string {
			if i%3 == 0 {
				return collideB
			}

			return ""
		}, collideB},
		{"both words", func(i int) string {
			switch {
			case i%3 == 0:
				return collideA
			case i%5 == 0:
				return collideB
			}

			return ""
		}, ""},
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
			for _, word := range []string{collideA, collideB} {
				filters := []*exec.Expr{w("msg", word), anyField(word), w("note", word), exec.And(w("msg", word), w("msg", "error")),
					w("msg", "request "+word), exec.Match(anyOf("msg"), tokenfilter.Prefix(word[:8]).IgnoreCase())}
				for k, f := range filters {
					count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
					s := agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
					if k == 0 && (s.CountedByDirectory > 0) != (word == c.listed) {
						t.Errorf("%s: %d counts from directories", word, s.CountedByDirectory)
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
