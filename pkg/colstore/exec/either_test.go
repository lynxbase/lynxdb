package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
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
	t.Parallel()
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
	t.Parallel()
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
	t.Parallel()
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

// An Or of two words or more of one column, which a block may search in
// one pass, answers as a pass per word does: over flat values and over a
// dictionary, with rows that hold no string, a null or a number.
func TestOrsOfManyWordsAnswerAsTheirWords(t *testing.T) {
	t.Parallel()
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
			for n := 2; n <= 9; n++ {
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

// An Or of two or more case-folded ASCII substrings (LIKE '%...%' or *...*
// globs) on one column scans in a single TeddySubstrings pass and matches
// per-substring evaluation across flat, dict, null, missing, and mixed-type rows.
func TestOrsOfManySubstringsAnswerAsTheirSubstrings(t *testing.T) {
	t.Parallel()
	subs := []string{"err_to", "stat=503", "post /", "nnec", "ware", "a_b", "deadl", "servi", "rare_sub"}
	var docs [][]byte
	r := rand.New(rand.NewSource(41))
	for i := 0; i < 4096; i++ {
		var text strings.Builder
		for k := 0; k < 2+r.Intn(5); k++ {
			s := subs[r.Intn(len(subs)-1)]
			if (i+k)%2 == 0 {
				s = strings.ToUpper(s)
			}
			text.WriteString("xx")
			text.WriteString(s)
			text.WriteString("yy ")
		}
		doc := fmt.Sprintf(`{"ts":%d,"flat":%q,"dict":%q`, 1_700_000_000_000_000+int64(i)*1000, text.String(),
			"p_"+subs[i%5]+"_"+subs[(i/5)%4])
		switch i % 11 {
		case 0:
			doc = fmt.Sprintf(`{"ts":%d,"flat":null,"dict":7`, 1_700_000_000_000_000+int64(i)*1000)
		case 1:
			doc = fmt.Sprintf(`{"ts":%d`, 1_700_000_000_000_000+int64(i)*1000)
		}
		docs = append(docs, []byte(doc+"}"))
	}
	rows := referenceRows(t, docs, "ts")
	tbl := buildTable(t, docs, "ts", layout{name: "blocks", blockRows: 2048, parts: 2})
	snap := tbl.Snapshot()
	defer snap.Release()
	for _, col := range []string{"flat", "dict"} {
		for _, n := range []int{2, 5, 9, 18} {
			args := make([]*exec.Expr, n)
			for i := range args {
				if i < len(subs) {
					args[i] = exec.Match(anyOf(col), tokenfilter.Substring(subs[i]).IgnoreCase())
				} else {
					args[i] = exec.Match(anyOf(col), tokenfilter.Substring(fmt.Sprintf("absent_%02d", i)).IgnoreCase())
				}
			}
			count := &exec.Aggregate{Input: &exec.Scan{Filter: exec.Or(args...)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			check(t, snap, rows, count, false, 2)
			ids := &exec.Project{Input: &exec.Scan{Filter: exec.And(exec.Or(args...), exec.Ge(num("ts"), exec.Int(0)))},
				Exprs: []exec.Named{named("ts", num("ts"))}}
			check(t, snap, rows, ids, false, 2)
		}
		// Mix words, substrings, and *literal* globs in one Or.
		gp, err := tokenfilter.Glob("*nnec*")
		if err != nil {
			t.Fatal(err)
		}
		mixed := exec.Or(
			exec.Match(anyOf(col), tokenfilter.Substring("stat=503").IgnoreCase()),
			exec.Match(anyOf(col), gp),
			exec.Match(anyOf(col), tokenfilter.Word("rare").IgnoreCase()),
			exec.Match(anyOf(col), tokenfilter.Word("other").IgnoreCase()),
		)
		count := &exec.Aggregate{Input: &exec.Scan{Filter: mixed}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		check(t, snap, rows, count, false, 2)
	}
}

func TestOrWordGroupListedFirstAndLiveMask(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	filler := []string{"alpha", "beta", "gamma", "delta", "service", "worker", "status", "handler"}
	word := func(col, w string) *exec.Expr {
		return exec.Match(anyOf(col), tokenfilter.Word(w).IgnoreCase())
	}

	// 1. Paged encDict with WordIndex:
	// - Block 0: "payment" (even entries) and "exception" (odd entries) are both
	//   listed and together cover every dictionary entry; "rare1" (digit-bearing)
	//   appears in 1 entry and ties with the 1-entry hex tokens so it stays
	//   unlisted. Listed-first must short-circuit without scanning text for
	//   "rare1".
	// - Block 1: "payment" is listed (1/4 of entries), "rare1" and "rare2"
	//   appear in 1 entry each (unlisted), "absentword" is absent.
	dictDocs := make([][]byte, 2*blockRows)
	for i := range dictDocs {
		b := i / blockRows
		entry := i % 1500
		tpl := fmt.Sprintf("template %04d %s %s service payload details entry %08x %08x",
			entry, filler[entry%len(filler)], filler[(entry/3)%len(filler)], entry*2654435761, entry*2246822519)
		if b == 0 {
			if entry%2 == 0 {
				tpl += " payment"
			} else {
				tpl += " exception"
			}
			if entry == 1 {
				tpl += " rare1"
			}
		} else {
			if entry%4 == 0 {
				tpl += " payment"
			}
			if entry == 3 {
				tpl += " rare1"
			}
			if entry == 5 {
				tpl += " rare2"
			}
		}
		if i%17 == 0 {
			dictDocs[i] = []byte(fmt.Sprintf(`{"ts":%d,"other":"hit"}`, 1_700_000_000_000_000+int64(i)*1000))
		} else {
			dictDocs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":%q,"other":"miss"}`, 1_700_000_000_000_000+int64(i)*1000, tpl))
		}
	}
	dictSnap := diffStore(t, dictDocs, nil, "asasasc", false, blockRows)

	t.Run("encDict mixed listed and unlisted", func(t *testing.T) {
		f := exec.Or(
			word("msg", "payment"),
			word("msg", "exception"),
			word("msg", "rare1"),
			word("msg", "rare2"),
			word("msg", "absentword"),
		)
		// Count only over block 0 (first half timestamps): payment + exception cover
		// all 1500 dictionary entries, so rareone must not trigger text scanning.
		midTS := (1_700_000_000_000_000 + int64(blockRows-1)*1000) * 1000
		b0Plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.And(exec.Le(exec.Time(), exec.Int(midTS)), f)},
			Aggs:  []exec.Agg{{Name: "count", Func: exec.Count}},
		}
		got0, err := exec.Run(context.Background(), dictSnap, b0Plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		want0, err := exec.Run(context.Background(), dictSnap, b0Plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(resultRows(got0), resultRows(want0)) {
			t.Fatalf("block 0 count got %v, want %v", resultRows(got0), resultRows(want0))
		}
		if got0.Stats.WordsByList != 2 || got0.Stats.WordsByText != 0 {
			t.Fatalf("block 0 expected WordsByList=2 WordsByText=0 (full-dict listed early exit), got %+v", got0.Stats)
		}

		// Block 1: payment is listed (1), rareone and raretwo are unlisted (2),
		// exception and absentword are ruled out by token filters.
		b1Plan := &exec.Aggregate{
			Input: &exec.Scan{Filter: exec.And(exec.Gt(exec.Time(), exec.Int(midTS)), f)},
			Aggs:  []exec.Agg{{Name: "count", Func: exec.Count}},
		}
		got1, err := exec.Run(context.Background(), dictSnap, b1Plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		want1, err := exec.Run(context.Background(), dictSnap, b1Plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(resultRows(got1), resultRows(want1)) {
			t.Fatalf("block 1 count got %v, want %v", resultRows(got1), resultRows(want1))
		}
		if got1.Stats.WordsByList != 1 || got1.Stats.WordsByText != 2 {
			t.Fatalf("block 1 expected WordsByList=1 WordsByText=2 (live unlisted only), got %+v", got1.Stats)
		}

		// Verify parity across Project, Not, And, Or, AtLeast.
		for _, tc := range []struct {
			name string
			plan exec.Node
		}{
			{"project", &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}},
			{"not", &exec.Aggregate{Input: &exec.Scan{Filter: exec.Not(f)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
			{"and_other", &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(f, exec.Eq(str("other"), exec.Str("miss")))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
			{"or_other", &exec.Aggregate{Input: &exec.Scan{Filter: exec.Or(f, exec.Eq(str("other"), exec.Str("hit")))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
			{"atleast", &exec.Aggregate{Input: &exec.Scan{Filter: exec.AtLeast(2, f, exec.Eq(str("other"), exec.Str("miss")), word("msg", "service"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
		} {
			got, err := exec.Run(context.Background(), dictSnap, tc.plan, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			want, err := exec.Run(context.Background(), dictSnap, tc.plan, exec.Options{Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatalf("%s scanText: %v", tc.name, err)
			}
			gotRows, wantRows := resultRows(got), resultRows(want)
			slices.Sort(gotRows)
			slices.Sort(wantRows)
			if !slices.Equal(gotRows, wantRows) {
				t.Fatalf("%s mismatch: got %d rows, want %d", tc.name, len(gotRows), len(wantRows))
			}
		}
	})

	// 2. Flat column with WordIndex + nulls, and unindexed store (NoWordIndex)
	// with rare ~1% selectivity OR well below rows/8.
	r := rand.New(rand.NewSource(47))
	flatDocs := make([][]byte, 2*blockRows)
	rareWords := []string{"rarealpha", "rarebeta", "raregamma", "raredelta", "rareeps", "rarezeta", "rareeta", "raretheta"}
	for i := range flatDocs {
		var extra strings.Builder
		if i%5 == 0 {
			extra.WriteString(" commonlisted")
		}
		if i%7 == 0 {
			extra.WriteString(" secondlisted")
		}
		if i%100 < 8 {
			extra.WriteByte(' ')
			extra.WriteString(rareWords[i%len(rareWords)])
		}
		if i%19 == 0 {
			flatDocs[i] = []byte(fmt.Sprintf(`{"ts":%d,"other":"hit"}`, 1_700_000_000_000_000+int64(i)*1000))
		} else {
			flatDocs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"%s %s %s request %x%s","other":"miss"}`,
				1_700_000_000_000_000+int64(i)*1000,
				filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
				r.Uint64(), extra.String()))
		}
	}
	flatIndexed := diffStore(t, flatDocs, nil, "asasasc", false, blockRows)
	flatUnindexed := diffStoreWith(t, flatDocs, nil, "asasasc", part.Options{NoWordIndex: true}, blockRows)

	for _, tc := range []struct {
		name string
		snap *colstore.Snapshot
	}{
		{"flat indexed", flatIndexed},
		{"flat unindexed", flatUnindexed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []*exec.Expr{word("msg", "commonlisted"), word("msg", "secondlisted")}
			for _, rw := range rareWords {
				args = append(args, word("msg", rw))
			}
			args = append(args, word("msg", "neverpresent"))
			f := exec.Or(args...)
			rareOnly := make([]*exec.Expr, 0, len(rareWords)+1)
			for _, rw := range rareWords {
				rareOnly = append(rareOnly, word("msg", rw))
			}
			rareOnly = append(rareOnly, word("msg", "neverpresent"))
			fRare := exec.Or(rareOnly...)

			for _, sub := range []struct {
				name string
				plan exec.Node
			}{
				{"mixed_count", &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
				{"rare_count", &exec.Aggregate{Input: &exec.Scan{Filter: fRare}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
				{"rare_project", &exec.Project{Input: &exec.Scan{Filter: fRare}, Exprs: []exec.Named{named("ts", num("ts"))}}},
				{"rare_and_time", &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(exec.Ge(exec.Time(), exec.Int((1_700_000_000_000_000+int64(blockRows/2)*1000)*1000)), fRare)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
				{"rare_or_other", &exec.Aggregate{Input: &exec.Scan{Filter: exec.Or(fRare, exec.Eq(str("other"), exec.Str("hit")))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
				{"rare_not", &exec.Aggregate{Input: &exec.Scan{Filter: exec.Not(fRare)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
				{"rare_atleast", &exec.Aggregate{Input: &exec.Scan{Filter: exec.AtLeast(2, fRare, exec.Eq(str("other"), exec.Str("miss")), word("msg", "request"))}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}},
			} {
				got, err := exec.Run(context.Background(), tc.snap, sub.plan, exec.Options{Workers: 1, Forgetful: true})
				if err != nil {
					t.Fatalf("%s: %v", sub.name, err)
				}
				want, err := exec.Run(context.Background(), tc.snap, sub.plan, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
				if err != nil {
					t.Fatalf("%s scanText: %v", sub.name, err)
				}
				gotRows, wantRows := resultRows(got), resultRows(want)
				slices.Sort(gotRows)
				slices.Sort(wantRows)
				if !slices.Equal(gotRows, wantRows) {
					t.Fatalf("%s mismatch: got %v, want %v", sub.name, gotRows, wantRows)
				}
				if sub.name == "rare_count" && tc.name == "flat unindexed" {
					// 8 live rare words per block (2 blocks) = 16; "neverpresent" ruled out by token filter.
					if got.Stats.WordsByText != 16 {
						t.Fatalf("expected WordsByText=16 (excluding ruled-out neverpresent), got %+v", got.Stats)
					}
				}
			}
		})
	}
}
