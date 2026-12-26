package exec_test

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// A query that the lists answer asks for the indexes of the blocks it opens
// and not for their text; one that searches the text asks for the text.
func TestListedBlocksAskForTheirIndexAlone(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(23))
	// Two full blocks of 4,096 rows, both with lists.
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	// asks holds the offset and the bytes of each range asked for.
	var mu sync.Mutex
	var asks [][2]int
	text := int64(0)
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(off, n int) {
			mu.Lock()
			asks = append(asks, [2]int{off, n})
			mu.Unlock()
		})
		var u part.Usage
		if err := h.Part.AddUsage(&u, func(path string) bool { return path == "msg" }); err != nil {
			t.Fatal(err)
		}
		for k, c := range u.Columns {
			if k.Path == "msg" {
				text += c.ChunkBytes
				if a := c.Sections["index.directory"]; a != nil {
					text -= a.Bytes
				}
				if a := c.Sections["index.lists"]; a != nil {
					text -= a.Bytes
				}
			}
		}
	}
	count := func(ps ...tokenfilter.Pattern) (int64, [][2]int, exec.Stats) {
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		mu.Lock()
		asks = nil
		mu.Unlock()
		var args []*exec.Expr
		for _, p := range ps {
			args = append(args, exec.Match(anyOf("msg"), p))
		}
		plan := &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(args...)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		// One goroutine: which of several first reads a filter group's
		// pages decides how many of its pages are asked for together.
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1})
		if err != nil {
			t.Fatal(err)
		}

		mu.Lock()
		defer mu.Unlock()
		n := int64(0)
		for _, a := range asks {
			n += int64(a[1])
		}

		return n, asks, res.Stats
	}
	// "error" and "failed" are in many rows: every block lists them, and
	// their rows are some of a block's, which a count takes from the lists.
	listed, listedAsks, stats := count(tokenfilter.Word("error").IgnoreCase(), tokenfilter.Word("failed").IgnoreCase())
	if stats.WordsByList == 0 || stats.WordsByText != 0 || stats.CountedByDirectory != 0 {
		t.Fatalf("the words were not answered from their lists: %+v", stats)
	}
	// "erro*" matches only "error" in every block: settled from the directory
	// alone without reading lists or text.
	prefixed, prefixedAsks, stats := count(tokenfilter.Prefix("erro").IgnoreCase())
	if stats.WordsByList != 0 || stats.WordsByText != 0 || stats.CountedByDirectory == 0 {
		t.Fatalf("the prefix was not answered from the directory: %+v", stats)
	}
	// A single-token substring ("erro") is settled from the WordIndex directory
	// when the unlisted summary rules out omitted matches; a substring spanning
	// a separator ("or ") must read the text.
	subDir, _, stats := count(tokenfilter.Substring("erro").IgnoreCase())
	if stats.WordsByText != 0 || stats.CountedByDirectory == 0 {
		t.Fatalf("the single-token substring was not answered from the directory: %+v", stats)
	}
	searched, searchedAsks, stats := count(tokenfilter.Substring("or ").IgnoreCase())
	if stats.WordsByText == 0 {
		t.Fatalf("the multi-token substring was not searched in the text: %+v", stats)
	}
	// The order of a block's chunks follows the order in which its batch
	// met the columns, which a batch from the pool keeps from earlier rows,
	// and a block asks for nearby ranges together: the bytes asked depend on
	// that order, and the listed words' stay a small share of a search's.
	if listed*2 > searched || prefixed*2 > searched || subDir*2 > searched || searched < text {
		t.Errorf("asked for %d bytes for listed words, %d for a prefix, %d for a directory substring, and %d for a text search, of %d bytes of text; asks %v, %v, %v",
			listed, prefixed, subDir, searched, text, listedAsks, prefixedAsks, searchedAsks)
	}
	t.Logf("asked for %d bytes for listed words, %d for a prefix, and %d for a substring, of %d bytes of text", listed, prefixed, searched, text)
}

// A plan asks for what it reads of the paths of its filter: the counts of a
// word that it counts the rows of, the lists of words it combines, the
// values of a path it tests otherwise, and both of a word's path whose
// values it returns.
func TestPlansAskForWhatTheyRead(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(29))
	docs := make([][]byte, 4096)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "a", false, 4096)
	for _, c := range []struct {
		text string
		want map[string]part.Use
	}{
		{`source=x | where match(msg, 'error') | stats count()`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where match(msg, 'error') AND kind = 'k1' | stats count()`, map[string]part.Use{"msg": part.UseCounts, "kind": part.UseValues}},
		{`source=x | where match(msg, 'error') OR match(msg, 'failed') | stats count()`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where (match(msg, 'error') OR match(msg, 'failed')) AND kind = 'k1' | stats count()`, map[string]part.Use{"msg": part.UseCounts, "kind": part.UseValues}},
		{`source=x | where match(msg, 'error failed', operator='AND') | stats count()`, map[string]part.Use{"msg": part.UseLists}},
		{`source=x | where match(msg, 'error') AND NOT match(msg, 'failed') | stats count()`, map[string]part.Use{"msg": part.UseLists}},
		{`source=x | where match(msg, 'error') | stats count() by kind`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where match(msg, 'error') | stats count() by span(_time, 1m)`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where match(msg, 'error') | stats count(), sum(n) by kind`, map[string]part.Use{"msg": part.UseLists}},
		{`source=x | where match_phrase_prefix(msg, 'erro') | stats count()`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where match_phrase_prefix(msg, 'erro') | stats count() by kind`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where match_phrase_prefix(msg, 'erro') | fields msg`, map[string]part.Use{"msg": part.UseBoth}},
		{`source=x | where like(msg, '%erro%') | stats count()`, map[string]part.Use{"msg": part.UseValues}},
		{`source=x | where match(msg, 'error') | fields msg`, map[string]part.Use{"msg": part.UseBoth}},
		{`source=x | where match_phrase(msg, 'error failed') | stats count()`, map[string]part.Use{"msg": part.UseBoth}},
	} {
		plan, err := pplPlan(c.text, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := exec.FilterUses(snap, plan)
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(got, c.want) {
			t.Errorf("%s: uses %v, want %v", c.text, got, c.want)
		}
	}
}

// A block asks for no column of a leaf of the filter that it settles: a
// time window that holds every block asks for nothing more than the same
// count without it.
func TestBlocksAskForNoSettledLeaf(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(31))
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	var asked atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) { asked.Add(int64(n)) })
	}
	count := func(text string) (int64, []string) {
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		asked.Store(0)
		plan, err := pplPlan(text, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		// One goroutine: which of several first reads a filter group's
		// pages decides how many of its pages are asked for together.
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}

		return asked.Load(), resultRows(res)
	}
	alone, want := count(`source=x | where match(msg, 'error failed') | stats count()`)
	windowed, got := count(`source=x | where match(msg, 'error failed') AND _time BETWEEN '2000-01-01 00:00:00' AND '2100-01-01 00:00:00' | stats count()`)
	if !slices.Equal(got, want) {
		t.Fatalf("counted %v in the window, %v without it", got, want)
	}
	if windowed != alone {
		t.Errorf("asked for %d bytes with a window that holds every block, %d without it", windowed, alone)
	}
}

// A phrase whose listed words leave most rows to test searches the decoded
// column, not the values picked from their pages, and answers as a search
// of the text alone does.
func TestPhrasesOfAWordInEveryRowDecodeTheColumn(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(37))
	words := []string{"error", "failed", "order", "cache", "user", "retry", "timeout", "payment"}
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"labsz %s %s %s request %x"}`, 1_700_000_000_000_000+int64(i)*1000,
			words[r.Intn(len(words))], words[r.Intn(len(words))], words[r.Intn(len(words))], r.Uint64()))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	plan, err := pplPlan(`source=x | where match_phrase(msg, 'labsz request') | stats count()`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	text, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true, ScanText: true})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := resultRows(res), resultRows(text); !slices.Equal(got, want) || len(got) == 0 {
		t.Fatalf("counted %v, the text alone %v", got, want)
	}
	if res.Stats.WordsByText == 0 || res.Stats.TextPagesRead != 0 {
		t.Errorf("searched the text of %d words in %d pages picked by value: %+v", res.Stats.WordsByText, res.Stats.TextPagesRead, res.Stats)
	}
}

// A disjunction of words whose token filters leave a single listed word in a
// block (even under nested AND time bounds) is counted from the WordIndex
// directory without reading posting lists, dictionary codes, or text.
func TestDirectoryCountPeelsOrAndNestedAnd(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(41))
	filler := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta"}
	// 4 blocks of 4,096 rows:
	// - block 0: only "payment" (listed, ~25% of rows)
	// - block 1: only "exception" (listed, ~25% of rows)
	// - block 2: both "payment" and "exception" (listed, multi-survivor -> lists)
	// - block 3: "alwaysword" in every row (listed, x.Rows == w.rows -> all by directory)
	const blockRows = 4096
	docs := make([][]byte, 4*blockRows)
	for i := range docs {
		b := i / blockRows
		extra := ""
		switch b {
		case 0:
			if i%4 == 0 {
				extra = " payment"
			}
		case 1:
			if i%4 == 0 {
				extra = " exception"
			}
		case 2:
			if i%4 == 0 {
				extra = " payment"
			}
			if i%5 == 0 {
				extra += " exception"
			}
		case 3:
			extra = " alwaysword"
		}
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":"%s %s %s request %x%s"}`,
			1_700_000_000_000_000+int64(i)*1000,
			filler[r.Intn(len(filler))], filler[r.Intn(len(filler))], filler[r.Intn(len(filler))],
			r.Uint64(), extra))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, blockRows)
	word := func(w string) *exec.Expr { return exec.Match(anyOf("msg"), tokenfilter.Word(w).IgnoreCase()) }

	tLo := exec.Ge(exec.Time(), exec.Int(0))
	tHi := exec.Le(exec.Time(), exec.Int(1_900_000_000_000_000_000))
	orWords := exec.Or(word("payment"), word("exception"), word("refused"), word("deadline"), word("alwaysword"))
	nested := exec.And(exec.And(tLo, tHi), orWords)

	for _, tc := range []struct {
		name   string
		filter *exec.Expr
	}{
		{"plain or", orWords},
		{"nested and+or", nested},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: tc.filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			got, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true})
			if err != nil {
				t.Fatal(err)
			}
			want, err := exec.Run(context.Background(), snap, plan, exec.Options{Forgetful: true, ScanText: true})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(resultRows(got), resultRows(want)) {
				t.Fatalf("got %v, want %v", resultRows(got), resultRows(want))
			}
			// Blocks 0, 1 (single-survivor) and block 3 (alwaysword == all)
			// must be counted by directory; block 2 has 2 survivors -> lists.
			if got.Stats.CountedByDirectory != 3 || got.Stats.WordsByText != 0 {
				t.Fatalf("expected CountedByDirectory=3 WordsByText=0, got %+v", got.Stats)
			}
		})
	}

	// Verify read-ahead advises only WordIndex on single-survivor encDict blocks
	// and coalesces Codes16 + WordIndex on multi-survivor blocks.
	dictDocs := make([][]byte, 2*blockRows)
	for i := range dictDocs {
		b := i / blockRows
		tpl := fmt.Sprintf("template %04d %s %s service payload details entry %08x %08x",
			i%1500, filler[i%len(filler)], filler[(i/3)%len(filler)], (i%1500)*2654435761, (i%1500)*2246822519)
		switch b {
		case 0:
			if i%4 == 0 {
				tpl += " payment"
			}
		case 1:
			if i%4 == 0 {
				tpl += " payment"
			}
			if i%5 == 0 {
				tpl += " exception"
			}
		}
		dictDocs[i] = []byte(fmt.Sprintf(`{"ts":%d,"msg":%q}`, 1_700_000_000_000_000+int64(i)*1000, tpl))
	}
	dictSnap := diffStore(t, dictDocs, nil, "asasasc", false, blockRows)
	var mu sync.Mutex
	var asks [][2]int
	for _, h := range dictSnap.Parts() {
		h.Part.SetReadAhead(func(off, n int) {
			mu.Lock()
			asks = append(asks, [2]int{off, n})
			mu.Unlock()
		})
	}
	runCount := func(f *exec.Expr) (int64, exec.Stats) {
		for _, h := range dictSnap.Parts() {
			h.Part.ForgetReadAhead()
		}
		mu.Lock()
		asks = nil
		mu.Unlock()
		plan := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		res, err := exec.Run(context.Background(), dictSnap, plan, exec.Options{Workers: 1, Forgetful: true})
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		var total int64
		for _, a := range asks {
			total += int64(a[1])
		}

		return total, res.Stats
	}
	// Single-survivor block 0 + multi-survivor block 1 vs reading both lists (by kind):
	orBytes, orStats := runCount(exec.Or(word("payment"), word("exception"), word("refused")))
	if orStats.CountedByDirectory != 1 || orStats.WordsByList != 2 {
		t.Fatalf("expected 1 directory count and 2 list words on encDict OR, got %+v", orStats)
	}
	// Comparing against AND of payment and exception forces UseLists on block 1;
	// OR on single-word "payment" counts both blocks by directory without Codes16.
	oneBytes, oneStats := runCount(exec.Or(word("payment"), word("refused")))
	if oneStats.CountedByDirectory != 2 || oneStats.WordsByList != 0 {
		t.Fatalf("expected 2 directory counts and 0 list words, got %+v", oneStats)
	}
	notBytes, notStats := runCount(exec.Not(exec.Or(word("payment"), word("refused"))))
	if notBytes != oneBytes || notStats.CountedByDirectory != 2 || notStats.WordsByList != 0 ||
		notStats.RowsMatched+oneStats.RowsMatched != int64(len(dictDocs)) {
		t.Fatalf("negation advised %d bytes, positive %d bytes, stats %+v", notBytes, oneBytes, notStats)
	}
	if oneBytes >= orBytes {
		t.Errorf("expected single-survivor UseCounts (%d B) to advise fewer bytes than multi-survivor UseLists (%d B)", oneBytes, orBytes)
	}
}

func TestDirectoryCountNegation(t *testing.T) {
	t.Parallel()
	docs := make([][]byte, 8192)
	r := rand.New(rand.NewSource(23))
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	word := exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase())
	not := exec.Not(word)
	field := exec.Eq(word, exec.Bool(false))
	prefix := exec.Match(anyOf("msg"), tokenfilter.Prefix("erro").IgnoreCase())
	// One full block and half the other. The cut block needs row IDs.
	cut := exec.Ge(exec.Time(), exec.Int(1_700_000_002_048_000_000))
	for _, tc := range []struct {
		name   string
		filter *exec.Expr
		blocks int64
	}{
		{"ordinary", not, 2},
		{"strings only", field, 2},
		{"prefix", exec.Not(prefix), 2},
		{"peeled", exec.Not(exec.And(exec.Ge(exec.Time(), exec.Int(0)), word)), 2},
		{"partial time range", exec.And(cut, not), 1},
		{"residual", exec.And(not, exec.Eq(str("kind"), exec.Str("k1"))), 0},
		{"negated intersection", exec.Not(exec.And(word, exec.Eq(str("kind"), exec.Str("k1")))), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &exec.Aggregate{Input: &exec.Scan{Filter: tc.filter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			run := func(text bool) *exec.Result {
				t.Helper()
				res, err := exec.Run(t.Context(), snap, plan, exec.Options{Workers: 1, Forgetful: true, ScanText: text})
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			got, want := run(false), run(true)
			if !slices.Equal(resultRows(got), resultRows(want)) || got.Stats.RowsMatched != want.Stats.RowsMatched {
				t.Fatalf("got %v, text scan %v", resultRows(got), resultRows(want))
			}
			if st := got.Stats; st.CountedByDirectory != tc.blocks || st.WordsByList != 2-tc.blocks || st.WordsByText != 0 {
				t.Fatalf("want %d directory counts, got %+v", tc.blocks, st)
			}
		})
	}
}

// TestUnpagedDictWordIndexAndFilterIsolation verifies that compact (< 16 KiB
// dict text) and uniform-length packed encDict columns keep both their own
// token filters and WordIndexes, preventing SeverityText cross-column bleed,
// answering stats count() from WordIndex directories, and handling phrase
// candidates without TextOf failing on unpaged columns.
func TestUnpagedDictWordIndexAndFilterIsolation(t *testing.T) {
	t.Parallel()
	const blockRows = 4096
	docs := make([][]byte, 3*blockRows)
	for i := range docs {
		blk := i / blockRows
		tpl := i % 40
		var body string
		switch blk {
		case 0:
			// Unpaged encDict (< 16 KiB distinct templates) WITHOUT "error",
			// while SeverityText has "ERROR" in this block.
			body = fmt.Sprintf("request processed cleanly on worker node template %02d status ok path /api/v1/items/%02d", tpl, tpl)
		case 1:
			// Unpaged encDict (< 16 KiB distinct templates) WITH "error" and
			// phrase "payment failed" on a subset of templates.
			if tpl < 4 {
				body = fmt.Sprintf("payment failed with error on gateway worker template %02d retry scheduled /api/v1/pay/%02d", tpl, tpl)
			} else if tpl < 8 {
				body = fmt.Sprintf("failed to record payment notice on gateway template %02d status ok /api/v1/pay/%02d", tpl, tpl)
			} else {
				body = fmt.Sprintf("payment completed cleanly on gateway worker template %02d status ok /api/v1/pay/%02d", tpl, tpl)
			}
		default:
			// Uniform-length packed encDict (all strings identical length ->
			// blobPacked, flagPaged == 0) WITH "error" on a subset of entries.
			if tpl < 5 {
				body = fmt.Sprintf("evt-error-payment-failed-worker-%02d-region-eu-west-01-shard-%02d", tpl, tpl%8)
			} else {
				body = fmt.Sprintf("evt-okmsg-payment-normal-worker-%02d-region-eu-west-01-shard-%02d", tpl, tpl%8)
			}
		}
		sev := []string{"INFO", "INFO", "WARN", "ERROR"}[i%4]
		docs[i] = []byte(fmt.Sprintf(`{"ts":%d,"TraceId":"%016x%016x","SeverityText":"%s","Body":%q}`,
			1_700_000_000_000_000+int64(i)*1000, uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+7)*0xbf58476d1ce4e5b9, sev, body))
	}

	snap := diffStore(t, docs, nil, "asasasc", false, blockRows)
	p := snap.Parts()[0].Part
	bodyID, ok := p.PathID("Body")
	if !ok {
		t.Fatal("missing Body path")
	}
	sevID, ok := p.PathID("SeverityText")
	if !ok {
		t.Fatal("missing SeverityText path")
	}
	var b part.Block
	for bi := range p.NumBlocks() {
		if err := p.OpenBlock(bi, &b); err != nil {
			t.Fatal(err)
		}
		bref, ok := b.Column(bodyID, vec.KindString)
		if !ok || !bref.Dict() || bref.Paged() {
			t.Fatalf("block %d Body: want unpaged encDict, got ok=%v dict=%v paged=%v", bi, ok, bref.Dict(), bref.Paged())
		}
		var x part.WordIndex
		if hasWI, err := b.WordIndex(bref, &x); err != nil || !hasWI {
			t.Fatalf("block %d Body: want WordIndex on unpaged encDict, got hasWI=%v err=%v", bi, hasWI, err)
		}
		if !p.OwnFilter(bi, bodyID, vec.KindString) {
			t.Fatalf("block %d Body: expected its own token filter", bi)
		}
		// Tiny 4-value SeverityText stays in the shared noPath filter.
		if p.OwnFilter(bi, sevID, vec.KindString) {
			t.Fatalf("block %d SeverityText: tiny 4-value enum should stay in shared filter", bi)
		}
	}

	// Single-word count: block 0 skipped by Body's own token filter despite
	// SeverityText="ERROR"; blocks 1 and 2 counted from WordIndex directories.
	errFilter := exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase())
	errCount := &exec.Aggregate{Input: &exec.Scan{Filter: errFilter}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
	got, err := exec.Run(t.Context(), snap, errCount, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	want, err := exec.Run(t.Context(), snap, errCount, exec.Options{Workers: 1, Forgetful: true, ScanText: true})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(resultRows(got), resultRows(want)) {
		t.Fatalf("error count got %v, want %v", resultRows(got), resultRows(want))
	}
	if st := got.Stats; st.SkippedByToken != 1 || st.CountedByDirectory != 2 || st.WordsByText != 0 {
		t.Fatalf("error count stats = %+v, want SkippedByToken=1 CountedByDirectory=2 WordsByText=0", st)
	}

	// Phrase and MatchAny candidate searches on unpaged indexed dicts (both
	// Zstd and blobPacked) must agree with full text scan without errors.
	for _, f := range []*exec.Expr{
		exec.Match(anyOf("Body"), tokenfilter.Word("payment failed").IgnoreCase()),
		exec.MatchAny(tokenfilter.Word("payment failed").IgnoreCase()),
		exec.Match(anyOf("Body"), tokenfilter.Word("error").IgnoreCase()),
		exec.MatchAny(tokenfilter.Word("error").IgnoreCase()),
	} {
		count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		agreeCompare(t, snap, count, false, "unpaged dict count")
		proj := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
		agreeCompare(t, snap, proj, false, "unpaged dict project")
	}
}
