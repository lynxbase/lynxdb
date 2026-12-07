package exec_test

import (
	"fmt"
	"math/rand"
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
// is opened, and one side that cannot skip makes it read every block. A
// count of alternatives skips the blocks that hold too few of them, and a
// side that cannot skip counts as held.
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
		{"two of three words", exec.AtLeast(2, word("alpha"), word("beta"), word("common")), 6},
		{"two of words apart", exec.AtLeast(2, word("alpha"), word("beta"), word("delta")), 0},
		{"two of words in few blocks", exec.AtLeast(2, word("alpha"), word("w0"), word("beta")), 2},
		{"three of four words", exec.AtLeast(3, word("alpha"), word("w1"), word("common"), word("beta")), 2},
		{"two with a number", exec.AtLeast(2, word("alpha"), word("beta"), exec.Eq(num("n"), exec.Int(5))), 6},
		{"two with two sides without tokens", exec.AtLeast(2, word("alpha"), exec.Eq(num("n"), exec.Int(5)), exec.Match(str("msg"), re)), 64},
		{"two of an or and words", exec.AtLeast(2, exec.Or(word("alpha"), word("beta")), word("w0"), word("delta")), 2},
		{"an or of a count", exec.Or(exec.AtLeast(2, word("alpha"), word("w0"), word("delta")), word("beta")), 3},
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

	t.Run("same-column OR collapses into Any leaf", func(t *testing.T) {
		f := exec.Or(word("alpha"), word("beta"), word("delta"), word("gamma"))
		opts := exec.Pushdown(snap, f)
		if len(opts.Either) != 1 || len(opts.Either[0].Args) != 0 || !opts.Either[0].Set.Any ||
			opts.Either[0].Set.Path != "msg" || len(opts.Either[0].Set.Hashes) != 4 || opts.Either[0].Set.Match == nil {
			t.Fatalf("unexpected pushed down Either: %+v", opts.Either)
		}
		// Counted column part pruning must still reject parts holding none of the words.
		absent := exec.Or(
			exec.Match(str("extra"), tokenfilter.Word("noone1").IgnoreCase()),
			exec.Match(str("extra"), tokenfilter.Word("noone2").IgnoreCase()),
		)
		plan := &exec.Aggregate{Input: &exec.Scan{Filter: absent}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		res := check(t, snap, rows, plan, false, 2)
		if res.Stats.Blocks != 0 || res.Stats.SkippedByToken != 64 {
			t.Fatalf("counted OR should skip all 64 blocks, got %+v", res.Stats)
		}
	})
}

// A field search under NOT holds where the field holds a string without the
// word: not where it is missing, null, a number or an array.
func TestFalseMatchHoldsWhereTheFieldHoldsAString(t *testing.T) {
	var docs [][]byte
	for i := 0; i < 3000; i++ {
		doc := fmt.Sprintf(`{"ts":%d`, 1_700_000_000_000_000+int64(i)*1000)
		switch i % 7 {
		case 0:
		case 1:
			doc += `,"f":null`
		case 2:
			doc += fmt.Sprintf(`,"f":%d`, i)
		case 3:
			doc += `,"f":["word","other"]`
		case 4:
			doc += `,"f":"a word here"`
		default:
			doc += fmt.Sprintf(`,"f":"text %d"`, i%5)
		}
		// Whole blocks without the word let the token filters decide.
		if i >= 2048 && i%7 == 4 {
			doc = fmt.Sprintf(`{"ts":%d,"f":"no such thing"`, 1_700_000_000_000_000+int64(i)*1000)
		}
		docs = append(docs, []byte(doc+"}"))
	}
	rows := referenceRows(t, docs, "ts")
	word := tokenfilter.Word("word").IgnoreCase()
	for _, l := range []layout{{name: "blocks", blockRows: 512, parts: 2}, {name: "one block", blockRows: 1 << 16, parts: 1}} {
		tbl := buildTable(t, docs, "ts", l)
		snap := tbl.Snapshot()
		for _, filter := range []*exec.Expr{
			exec.Eq(exec.Match(anyOf("f"), word), exec.Bool(false)),
			exec.Eq(exec.Match(str("f"), word), exec.Bool(false)),
			exec.And(exec.Eq(exec.Match(anyOf("f"), word), exec.Bool(false)), exec.Match(anyOf("f"), tokenfilter.Word("text").IgnoreCase())),
			exec.Or(exec.Eq(exec.Match(anyOf("f"), word), exec.Bool(false)), exec.Eq(num("f"), exec.Int(9))),
			exec.Not(exec.Eq(exec.Match(anyOf("f"), word), exec.Bool(false))),
		} {
			count := &exec.Aggregate{Input: &exec.Scan{Filter: filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			check(t, snap, rows, count, false, 2)
			ids := &exec.Project{Input: &exec.Scan{Filter: filter}, Exprs: []exec.Named{named("ts", num("ts"))}}
			check(t, snap, rows, ids, false, 2)
		}
		snap.Release()
	}
}

// A list of strings longer than the comparisons a short one becomes skips
// the blocks that hold none of them, and tells a string that holds a number
// apart as before.
func TestLongListsSkipBlocks(t *testing.T) {
	docs := eitherDocs()
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{blockRows: 64, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()
	list := func(values ...string) map[string]struct{} {
		out := map[string]struct{}{}
		for _, v := range values {
			out[v] = struct{}{}
		}
		for i := 0; len(out) < 40; i++ {
			out[fmt.Sprintf("nothing%d", i)] = struct{}{}
		}

		return out
	}
	cases := []struct {
		name   string
		filter *exec.Expr
		blocks int
	}{
		{"two values", exec.In(anyOf("extra"), list("xray", "yak")), 3},
		{"no value", exec.In(anyOf("extra"), list()), 0},
		{"a value most blocks hold", exec.In(anyOf("extra"), list("zebra", "yak")), 32},
		{"under and", exec.And(exec.In(anyOf("extra"), list("xray")), exec.Match(str("msg"), tokenfilter.Word("common"))), 2},
		{"under or", exec.Or(exec.In(anyOf("extra"), list("yak")), exec.Match(str("msg"), tokenfilter.Word("beta"))), 3},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			count := &exec.Aggregate{Input: &exec.Scan{Filter: c.filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			res := check(t, snap, rows, count, false, 2)
			if st := res.Stats; st.Blocks < int64(c.blocks) || st.Blocks > int64(c.blocks)+2 {
				t.Errorf("read %d blocks and skipped %d by token, want %d read", st.Blocks, st.SkippedByToken, c.blocks)
			}
			ids := &exec.Project{Input: &exec.Scan{Filter: c.filter}, Exprs: []exec.Named{named("ts", num("ts"))}}
			check(t, snap, rows, ids, false, 2)
		})
	}
}

// An Or of four words or more of one column, which a block may search in
// one pass, answers as a pass per word does: over flat values and over a
// dictionary, with rows that hold no string, a null or a number.
func TestOrsOfManyWordsAnswerAsTheirWords(t *testing.T) {
	words := []string{"error", "failed", "to", "order", "cache", "payment", "user", "timeout", "rare"}
	var docs [][]byte
	r := rand.New(rand.NewSource(31))
	for i := 0; i < 8192; i++ {
		var text strings.Builder
		for k := 0; k < 3+r.Intn(8); k++ {
			fmt.Fprintf(&text, "%s%d ", words[r.Intn(8)], r.Intn(3)*r.Intn(2))
			text.WriteString(words[r.Intn(8)] + " ")
		}
		doc := fmt.Sprintf(`{"ts":%d,"flat":%q,"dict":%q`, 1_700_000_000_000_000+int64(i)*1000, text.String(),
			words[i%5]+" "+words[(i/5)%4]+" to "+words[i%3])
		switch i % 11 {
		case 0:
			doc = fmt.Sprintf(`{"ts":%d,"flat":null,"dict":7`, 1_700_000_000_000_000+int64(i)*1000)
		case 1:
			doc = fmt.Sprintf(`{"ts":%d`, 1_700_000_000_000_000+int64(i)*1000)
		}
		docs = append(docs, []byte(doc+"}"))
	}
	rows := referenceRows(t, docs, "ts")
	for _, l := range []layout{{name: "blocks", blockRows: 2048, parts: 2}, {name: "one block", blockRows: 1 << 16, parts: 1}} {
		tbl := buildTable(t, docs, "ts", l)
		snap := tbl.Snapshot()
		for _, col := range []string{"flat", "dict"} {
			for n := 4; n <= 9; n++ {
				args := make([]*exec.Expr, n)
				for i := range args {
					args[i] = exec.Match(anyOf(col), tokenfilter.Word(words[(i*3)%len(words)]).IgnoreCase())
				}
				count := &exec.Aggregate{Input: &exec.Scan{Filter: exec.Or(args...)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				check(t, snap, rows, count, false, 2)
				ids := &exec.Project{Input: &exec.Scan{Filter: exec.And(exec.Or(args...), exec.Ge(num("ts"), exec.Int(0)))},
					Exprs: []exec.Named{named("ts", num("ts"))}}
				check(t, snap, rows, ids, false, 2)
			}
		}
		snap.Release()
	}
}
