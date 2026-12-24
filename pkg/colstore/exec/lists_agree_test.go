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
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// The lists of words, their directories and the pages they lead to give
// the rows and counts that a search of the text gives, over sparse and
// mixed-kind columns, a word in every row, dictionaries with and without
// the word, variants, lists over groups, case folding outside ASCII, and
// time windows; on large, merged, flushed and key-sorted blocks.

func agreeRun(t *testing.T, snap *colstore.Snapshot, plan exec.Node, scanText bool, workers int) *exec.Result {
	t.Helper()
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: workers, Forgetful: true, ScanText: scanText})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

// agreeCompare runs plan with lists and with text, and reports a difference.
func agreeCompare(t *testing.T, snap *colstore.Snapshot, plan exec.Node, ordered bool, label string) exec.Stats {
	t.Helper()
	a := agreeRun(t, snap, plan, false, 3)
	b := agreeRun(t, snap, plan, true, 3)
	ga, gb := resultRows(a), resultRows(b)
	if !ordered {
		slices.Sort(ga)
		slices.Sort(gb)
	}
	if !slices.Equal(ga, gb) {
		t.Errorf("%s: lists give %d rows %s, text %d rows %s; stats %+v", label, len(ga), head(ga), len(gb), head(gb), a.Stats)
	}

	return a.Stats
}

var agreeWords = []string{"error", "failed", "alpha", "beta", "gamma", "delta", "omni", "İstanbul", "istanbul", "Kx", "kx",
	"straße", "café", "café", "foo_bar", "id12345", "x1y", "ǅemal", "džemal", "ΣΑΣ", "σας", "Ⱥb", "ⱥb", "42", "007", "the"}

func agreeDoc(r *rand.Rand, i int) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, `{"ts":%d,"kind":"k%d"`, 1_700_000_000_000_000+int64(i)*1000, r.Intn(3))
	words := make([]string, 6+r.Intn(14))
	for w := range words {
		k := int(r.ExpFloat64() * 5)
		if k >= len(agreeWords) {
			k = r.Intn(len(agreeWords))
		}
		words[w] = agreeWords[k]
		if r.Intn(6) == 0 {
			words[w] = strings.ToUpper(words[w])
		}
	}
	span := ""
	if r.Intn(8) != 0 {
		span = fmt.Sprintf("span%d ", i/8000)
	}
	msg := "alpha " + span + strings.Join(words, []string{" ", "-", ", ", "_", "/"}[r.Intn(5)]) + fmt.Sprintf(" req%x %x %x", r.Uint64(), r.Uint64(), r.Uint64())
	switch r.Intn(40) {
	case 0:
	case 1:
		b.WriteString(`,"msg":7`)
	case 2:
		fmt.Fprintf(&b, `,"msg":[%q,"alpha"]`, words[0])
	case 3:
		b.WriteString(`,"msg":""`)
	case 4:
		b.WriteString(`,"msg":{"a":"error"}`)
	default:
		fmt.Fprintf(&b, `,"msg":%q`, msg)
	}
	// body holds omni in every row.
	fmt.Fprintf(&b, `,"body":"omni %s %s pad%d"`, agreeWords[r.Intn(len(agreeWords))], agreeWords[r.Intn(len(agreeWords))], r.Intn(1000))
	// tmpl repeats templates: a dictionary chunk, with rows without it.
	if k := r.Intn(30); k > 0 {
		fmt.Fprintf(&b, `,"tmpl":"%s %s user%d did %s"`, agreeWords[k%7], agreeWords[(k*3)%len(agreeWords)], k%11, agreeWords[k%5])
	}
	// line repeats 700 long lines, a dictionary large enough for an index,
	// absent in some rows and a number in others.
	switch k := r.Intn(700); {
	case k < 20:
	case k < 25:
		b.WriteString(`,"line":5`)
	default:
		fmt.Fprintf(&b, `,"line":"%s %s %s line%d of %s and %s %x"`, agreeWords[k%len(agreeWords)], agreeWords[(k/3)%len(agreeWords)], agreeWords[(k/7)%10], k,
			agreeWords[(k/11)%len(agreeWords)], agreeWords[(k/13)%5], uint64(k)*0x9e3779b97f4a7c15)
	}
	// attrs is an array of strings in most rows: a variant column.
	if r.Intn(10) != 0 {
		fmt.Fprintf(&b, `,"attrs":[%q,%q,{"k":%q,"error":1}]`, agreeWords[r.Intn(len(agreeWords))], agreeWords[r.Intn(8)]+fmt.Sprintf(" %x", r.Uint64()), agreeWords[r.Intn(len(agreeWords))])
	}
	b.WriteString("}")

	return []byte(b.String())
}

func agreeFilters() []*exec.Expr {
	w := func(path, word string) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.Word(word).IgnoreCase())
	}
	ws := func(path, word string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Word(word)) }
	pre := func(path, s string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Prefix(s).IgnoreCase()) }
	sub := func(path, s string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Substring(s).IgnoreCase()) }
	not := func(e *exec.Expr) *exec.Expr { return exec.Eq(e, exec.Bool(false)) }
	re, _ := tokenfilter.Regexp(`alpha.*error`)
	lo := exec.Ge(exec.Time(), exec.Int((1_700_000_000_000_000+20000*1000)*1000))
	hi := exec.Lt(exec.Time(), exec.Int((1_700_000_000_000_000+50000*1000)*1000))
	var fs []*exec.Expr
	for _, word := range agreeWords {
		for _, path := range []string{"msg", "body", "tmpl", "line", "attrs"} {
			fs = append(fs, w(path, word), ws(path, word), not(w(path, word)), exec.Not(w(path, word)))
			fs = append(fs, exec.And(w(path, word), lo, hi), exec.And(w(path, word), w(path, "alpha")))
			fs = append(fs, exec.And(w(path, word), not(w(path, "error"))), exec.And(w(path, word), exec.Not(w(path, "beta"))))
		}
		fs = append(fs, exec.MatchAny(tokenfilter.Word(word).IgnoreCase()), exec.Not(exec.MatchAny(tokenfilter.Word(word).IgnoreCase())))
	}
	for _, k := range []int{0, 1, 3, 5, 7} {
		sp := fmt.Sprintf("span%d", k)
		fs = append(fs, w("msg", sp), w("msg", "alpha "+sp), pre("msg", sp+" e"), sub("msg", "a "+sp),
			exec.And(w("msg", sp), pre("msg", "err")), exec.And(w("msg", sp), w("msg", "error"), sub("msg", "rror")),
			exec.And(w("msg", sp), exec.Match(anyOf("msg"), re)), exec.And(w("msg", sp), not(w("msg", "alpha "+sp))))
	}
	for _, path := range []string{"msg", "body", "tmpl", "line"} {
		fs = append(fs,
			w(path, "alpha error"), w(path, "error alpha"), w(path, "omni error"), pre(path, "erro"), pre(path, "alpha err"),
			sub(path, "lpha"), sub(path, "pha err"), exec.Match(anyOf(path), re),
			exec.And(w(path, "alpha"), pre(path, "fail")), exec.And(w(path, "omni"), w(path, "error"), pre(path, "gam")),
			exec.And(w(path, "error"), w(path, "failed"), w(path, "beta"), w(path, "gamma")),
			exec.Or(w(path, "error"), w(path, "failed"), w(path, "beta"), w(path, "gamma"), w(path, "delta")),
			exec.And(w(path, "error"), exec.Or(w(path, "beta"), w(path, "the"))),
			exec.And(w(path, "error"), exec.Match(anyOf(path), re)),
			exec.And(w(path, "omni"), lo), exec.And(w(path, "alpha"), hi),
			exec.And(w(path, "error"), exec.Eq(anyOf("kind"), exec.Str("k1"))),
			exec.Or(exec.And(w(path, "error"), lo), exec.And(w(path, "failed"), hi)),
			not(exec.Or(w(path, "error"), w(path, "omni"))),
		)
	}
	return fs
}

func TestListsAgreeWithTextOnLargeBlocks(t *testing.T) {
	t.Parallel()
	if raceDetector {
		t.Skip("it checks answers, and takes minutes under the race detector")
	}
	r := rand.New(rand.NewSource(17))
	docs := make([][]byte, 32768)
	for i := range docs {
		docs[i] = agreeDoc(r, i)
	}
	for _, st := range []struct {
		name, steps string
		rows        int
	}{{"merged16k", "asasasc", 16384}, {"merged8k", "asasasc", 8192}, {"flushed8k", "asasas", 8192}} {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()
			snap := diffStore(t, docs, nil, st.steps, false, st.rows)
			var used exec.Stats
			for k, f := range agreeFilters() {
				if k%2 != 0 {
					continue
				}
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				s := agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
				used.WordsByList += s.WordsByList
				used.CountedByDirectory += s.CountedByDirectory
				used.TextPagesRead += s.TextPagesRead
				used.TextPagesSkipped += s.TextPagesSkipped
				byKind := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Keys: keys("kind"), Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				agreeCompare(t, snap, byKind, false, fmt.Sprintf("by kind %v", f))
				ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
				agreeCompare(t, snap, ids, false, fmt.Sprintf("ids %v", f))
				newest := &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
					By: []exec.Order{{Column: "ts", Desc: true}}, Limit: 25}
				agreeCompare(t, snap, newest, true, fmt.Sprintf("newest %v", f))
			}
			// Flushed runs carry no lists; merged ones answer words from theirs.
			merged := strings.HasSuffix(st.steps, "c")
			if merged != (used.WordsByList > 0 && used.CountedByDirectory > 0) {
				t.Errorf("merged %v: %d words from lists, %d counts from directories", merged, used.WordsByList, used.CountedByDirectory)
			}
		})
	}
}

func TestListsAgreeWithTextOnDecodedAndKeyedBlocks(t *testing.T) {
	t.Parallel()
	if raceDetector {
		t.Skip("it checks answers, and takes minutes under the race detector")
	}
	r := rand.New(rand.NewSource(19))
	docs := make([][]byte, 65536)
	for i := range docs {
		docs[i] = agreeDoc(r, i)
	}
	// Lines of the dictionary that half the rows hold, and a msg nobody has.
	lines := map[string]struct{}{}
	for k := 25; k < 700; k += 2 {
		lines[fmt.Sprintf("%s %s %s line%d of %s and %s %x", agreeWords[k%len(agreeWords)], agreeWords[(k/3)%len(agreeWords)], agreeWords[(k/7)%10], k,
			agreeWords[(k/11)%len(agreeWords)], agreeWords[(k/13)%5], uint64(k)*0x9e3779b97f4a7c15)] = struct{}{}
	}
	w := func(path, word string) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.Word(word).IgnoreCase())
	}
	fs := []*exec.Expr{
		exec.And(exec.In(anyOf("line"), lines), w("line", "error alpha")),
		exec.And(exec.In(anyOf("line"), lines), w("line", "error the")),
		exec.And(exec.In(anyOf("line"), lines), w("line", "omni line101")),
		exec.And(exec.Not(exec.In(anyOf("msg"), map[string]struct{}{"nothing": {}})), w("msg", "alpha span1")),
		exec.And(exec.Not(exec.In(anyOf("msg"), map[string]struct{}{"nothing": {}})), w("msg", "span3 error")),
	}
	for _, word := range []string{"error", "span1", "span5", "omni", "kx", "the", "alpha"} {
		fs = append(fs, w("msg", word), w("line", word), exec.MatchAny(tokenfilter.Word(word).IgnoreCase()),
			exec.And(w("msg", word), w("msg", "alpha")), exec.And(w("msg", word), exec.Match(anyOf("msg"), tokenfilter.Prefix("er").IgnoreCase())),
			exec.And(w("msg", word), w("msg", "error failed")))
	}
	for _, st := range []struct {
		name    string
		sortKey []string
		rows    int
	}{{"time 32k", nil, 32768}, {"keyed 32k", []string{"kind"}, 32768}, {"keyed 8k", []string{"kind"}, 8192}} {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()
			snap := diffStore(t, docs, st.sortKey, "asasasc", false, st.rows)
			for _, f := range fs {
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
				ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
				agreeCompare(t, snap, ids, false, fmt.Sprintf("ids %v", f))
				for _, limit := range []int{1, 25, 3000} {
					newest := &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("t", exec.Time()), named("k", anyOf("kind"))}},
						By: []exec.Order{{Column: "t", Desc: true}}, Limit: limit}
					agreeCompare(t, snap, newest, true, fmt.Sprintf("newest %d %v", limit, f))
				}
			}
		})
	}
}

func TestInListsOnSortKeysAgreeWithTheRows(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(43))
	const n = 6000
	docs := make([][]byte, n)
	for i := range docs {
		docs[i] = diffDoc(r, i, n)
	}
	rows := referenceRows(t, docs, "ts")
	for _, st := range []struct {
		name, steps string
		sortKey     []string
	}{{"by user merged", "asasasc", []string{"user"}}, {"by user flushed", "asasa", []string{"user"}}, {"by kind,user", "asasasc", []string{"kind", "user"}}} {
		snap := diffStore(t, docs, st.sortKey, st.steps, false, 256)
		t.Run(st.name, func(t *testing.T) {
			for _, size := range []int{1, 17, 255, 256, 257, 300} {
				for _, empty := range []bool{false, true} {
					set := map[string]struct{}{}
					if empty {
						set[""] = struct{}{}
					}
					for len(set) < size {
						set[fmt.Sprintf("u%d", r.Intn(400))] = struct{}{}
					}
					for _, f := range []*exec.Expr{exec.In(anyOf("user"), set), exec.And(exec.In(anyOf("user"), set), exec.Eq(anyOf("kind"), exec.Str("k1"))),
						exec.Or(exec.In(anyOf("user"), set), exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase())),
						exec.Not(exec.In(anyOf("user"), set))} {
						count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
						check(t, snap, rows, count, false, 3)
						ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
						check(t, snap, rows, ids, false, 3)
					}
				}
			}
		})
	}
}

// agreePhrases returns searches for phrases of words: in order and with
// slop, with a word outside ASCII, a word twice, a last word as a prefix,
// alone and beside other conditions.
func agreePhrases() []*exec.Expr {
	w := func(path, word string) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.Word(word).IgnoreCase())
	}
	ph := func(path, s string, slop int) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Phrase(s, slop)) }
	pre := func(path, s string, slop int) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.PhrasePrefix(s, slop))
	}
	not := func(e *exec.Expr) *exec.Expr { return exec.Eq(e, exec.Bool(false)) }
	lo := exec.Ge(exec.Time(), exec.Int((1_700_000_000_000_000+20000*1000)*1000))
	var fs []*exec.Expr
	for _, k := range []int{0, 1, 3} {
		sp := fmt.Sprintf("span%d", k)
		fs = append(fs, ph("msg", "alpha "+sp, 0), ph("msg", sp+" alpha", 2), ph("msg", sp+" error", 0), ph("msg", sp+" error", 3),
			pre("msg", "alpha "+sp[:len(sp)-1], 0), exec.And(w("msg", sp), ph("msg", "error failed", 1)),
			exec.And(ph("msg", "alpha "+sp, 0), not(ph("msg", "error error", 0))))
	}
	for _, path := range []string{"msg", "body", "tmpl", "line", "attrs"} {
		fs = append(fs,
			ph(path, "alpha error", 0), ph(path, "error alpha", 0), ph(path, "Error, ALPHA", 2), ph(path, "omni error", 0),
			ph(path, "error failed beta", 0), ph(path, "error failed beta", 3), ph(path, "straße café", 1), ph(path, "İstanbul kx", 2),
			ph(path, "kx ΣΑΣ", 4), ph(path, "the the", 0), ph(path, "the the", 2), ph(path, "error 42", 1), ph(path, "error error error", 40),
			ph(path, "alpha gamma", 100), pre(path, "alpha err", 0), pre(path, "error fai", 2), pre(path, "omni stra", 0), pre(path, "error σα", 1),
			exec.And(w(path, "error"), ph(path, "alpha error", 0)), exec.And(ph(path, "error failed", 0), lo),
			exec.Or(ph(path, "error failed", 0), ph(path, "beta gamma", 1)), not(ph(path, "alpha error", 0)), exec.Not(ph(path, "alpha error", 2)),
			exec.And(w(path, "error"), not(ph(path, "error failed", 1))),
		)
	}
	fs = append(fs, exec.MatchAny(tokenfilter.Phrase("alpha error", 0)), exec.MatchAny(tokenfilter.Phrase("omni error", 1)),
		exec.MatchAny(tokenfilter.PhrasePrefix("omni fai", 0)), exec.Not(exec.MatchAny(tokenfilter.Phrase("error failed", 2))),
		exec.MatchAny(tokenfilter.Phrase("user3 did", 0)), exec.MatchAny(tokenfilter.Phrase("42 007", 3)))

	return fs
}

func TestPhrasesAgreeWithTextOnLargeBlocks(t *testing.T) {
	t.Parallel()
	if raceDetector {
		t.Skip("it checks answers, and takes minutes under the race detector")
	}
	r := rand.New(rand.NewSource(23))
	docs := make([][]byte, 32768)
	for i := range docs {
		docs[i] = agreeDoc(r, i)
	}
	for _, st := range []struct {
		name, steps string
		sortKey     []string
		rows        int
	}{{"merged16k", "asasasc", nil, 16384}, {"flushed8k", "asasas", nil, 8192}, {"keyed8k", "asasasc", []string{"kind"}, 8192}} {
		snap := diffStore(t, docs, st.sortKey, st.steps, false, st.rows)
		t.Run(st.name, func(t *testing.T) {
			matched := 0
			for _, f := range agreePhrases() {
				count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
				s := agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
				matched += int(s.RowsMatched)
				ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
				agreeCompare(t, snap, ids, false, fmt.Sprintf("ids %v", f))
				newest := &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
					By: []exec.Order{{Column: "ts", Desc: true}}, Limit: 25}
				agreeCompare(t, snap, newest, true, fmt.Sprintf("newest %v", f))
			}
			if matched == 0 {
				t.Error("no phrase matched a row")
			}
		})
	}
}
