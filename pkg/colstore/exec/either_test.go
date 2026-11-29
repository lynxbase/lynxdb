package exec_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// eitherDocs returns 64 blocks of 64 documents in which each word lies in
// known blocks: alpha in blocks 0 to 3, beta in 40 and 41, common in all,
// and the field extra only in the first part, with xray in 8 rows of blocks
// 5 and 6 and yak in 8 rows of block 7.
func eitherDocs() [][]byte {
	var docs [][]byte
	for i := 0; i < 64*64; i++ {
		b := i / 64
		words := []string{"common", fmt.Sprintf("w%d", b%8)}
		switch {
		case b < 4:
			words = append(words, "alpha")
		case b == 40 || b == 41:
			words = append(words, "beta")
		}
		doc := fmt.Sprintf(`{"ts":%d,"n":%d,"msg":%q`, 1_700_000_000_000_000+int64(i)*1000, i%10, strings.Join(words, " "))
		switch {
		case (b == 5 || b == 6) && i%64 < 8:
			doc += `,"extra":"xray"`
		case b == 7 && i%64 < 8:
			doc += `,"extra":"yak"`
		case b < 32:
			doc += `,"extra":"zebra"`
		}
		docs = append(docs, []byte(doc+"}"))
	}

	return docs
}

// An alternative skips the blocks that hold none of its sides, before any
// is opened, and one side that cannot skip makes it read every block.
func TestAlternativesSkipBlocks(t *testing.T) {
	docs := eitherDocs()
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{blockRows: 64, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()

	word := func(w string) *exec.Expr { return exec.Match(str("msg"), tokenfilter.Word(w).IgnoreCase()) }
	eq := func(path, v string) *exec.Expr { return exec.Eq(anyOf(path), exec.Str(v)) }
	re, err := tokenfilter.Regexp("z+")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		filter *exec.Expr
		// blocks is the number of blocks that hold a match of a side that
		// can skip, or 64 when one side cannot.
		blocks int
	}{
		{"two words", exec.Or(word("alpha"), word("beta")), 6},
		{"an absent word", exec.Or(word("delta"), word("beta")), 2},
		{"a field one part lacks", exec.Or(exec.Match(str("extra"), tokenfilter.Word("xray").IgnoreCase()), word("beta")), 4},
		{"a number", exec.Or(exec.Eq(num("n"), exec.Int(5)), word("beta")), 64},
		{"nested", exec.Or(exec.And(word("alpha"), word("common")), exec.And(word("beta"), word("delta"))), 4},
		{"a frequent side", exec.Or(word("common"), word("beta")), 64},
		{"a side without tokens", exec.Or(word("beta"), exec.Match(str("msg"), re)), 64},
		{"a short list", exec.Or(eq("extra", "xray"), eq("extra", "yak")), 3},
		{"under and", exec.And(exec.Or(word("alpha"), word("beta")), word("common")), 6},
		{"under not", exec.Or(word("beta"), exec.Not(word("alpha"))), 64},
		{"an or of ors", exec.Or(exec.Or(word("alpha"), word("delta")), exec.Or(word("beta"), eq("extra", "yak"))), 7},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: c.filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			res := check(t, snap, rows, plan, false, 2)
			// Filters admit a few blocks they should not, at about 1/200
			// per probe; the reference check above catches a block left out.
			if st := res.Stats; st.Blocks < int64(c.blocks) || st.Blocks > int64(c.blocks)+2 || st.Blocks+st.SkippedByToken != 64 {
				t.Errorf("read %d blocks and skipped %d by token, want %d read", st.Blocks, st.SkippedByToken, c.blocks)
			}
		})
	}
}
