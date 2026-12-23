package exec_test

import (
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// diffWords holds words of every frequency: a few in most rows, many in
// few, some only in a span of the documents, and words whose letters fold
// in ways that differ between scripts.
var diffWords = func() []string {
	words := []string{"error", "failed", "the", "to", "order", "cache", "payment", "user", "id", "timeout",
		"Straße", "istanbul", "key", "café", "東京", "ok"}
	for i := 0; i < 60; i++ {
		words = append(words, fmt.Sprintf("w%d", i))
	}

	return words
}()

// diffLines holds the lines that documents repeat, as many as large blocks
// keep as a dictionary large enough for an index of its words.
var diffLines = func() []string {
	r := rand.New(rand.NewSource(29))
	lines := make([]string, 600)
	for i := range lines {
		words := make([]string, 8+r.Intn(8))
		for w := range words {
			words[w] = diffWords[int(r.ExpFloat64()*8)%len(diffWords)]
		}
		lines[i] = fmt.Sprintf("line%d %x %s", i, r.Uint64(), strings.Join(words, " "))
	}

	return lines
}()

// diffDoc returns document i of n: the span of its index picks the words that
// only some blocks hold.
func diffDoc(r *rand.Rand, i, n int) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, `{"ts":%d,"kind":"k%d"`, 1_700_000_000_000_000+int64(i)*1000, r.Intn(4))
	words := make([]string, 3+r.Intn(10))
	for w := range words {
		k := int(r.ExpFloat64() * 6)
		if k >= len(diffWords) {
			k = len(diffWords) - 1
		}
		words[w] = diffWords[k]
		if r.Intn(8) == 0 {
			words[w] = strings.ToUpper(words[w])
		}
	}
	// A span word lies in about one block in eight.
	words = append(words, fmt.Sprintf("span%d", i*8/n))
	switch r.Intn(40) {
	case 0:
		words = append(words, "Key")
	case 1:
		words = append(words, "İstanbul")
	case 2:
		words = append(words, "İstanbulé")
	}
	sep := []string{" ", " ", ", ", "-", "_", ": "}
	var msg strings.Builder
	for w, word := range words {
		if w > 0 {
			msg.WriteString(sep[r.Intn(len(sep))])
		}
		msg.WriteString(word)
	}
	switch r.Intn(12) {
	case 0:
	case 1:
		b.WriteString(`,"msg":null`)
	case 2:
		fmt.Fprintf(&b, `,"msg":%d`, r.Intn(100))
	case 3:
		fmt.Fprintf(&b, `,"msg":[%q,"other"]`, words[0])
	default:
		fmt.Fprintf(&b, `,"msg":%q`, msg.String())
	}
	if r.Intn(3) != 0 {
		fmt.Fprintf(&b, `,"note":%q`, diffWords[r.Intn(len(diffWords))])
	}
	// tmpl repeats a few templates, which blocks keep as dictionaries.
	switch k := r.Intn(40); {
	case k == 0:
		b.WriteString(`,"tmpl":null`)
	case k == 1:
		fmt.Fprintf(&b, `,"tmpl":%d`, r.Intn(9))
	default:
		fmt.Fprintf(&b, `,"tmpl":"%s %s to %s %d"`, diffWords[k%7], diffWords[(k/7)%5], diffWords[k%10], k%3)
	}
	// user holds too many values for a part to count, code numbers and the
	// strings of numbers, and an empty string now and then.
	switch u := int(r.ExpFloat64() * 300); {
	case u%97 == 0:
		b.WriteString(`,"user":""`)
	default:
		fmt.Fprintf(&b, `,"user":"u%d"`, u)
	}
	if r.Intn(2) == 0 {
		fmt.Fprintf(&b, `,"code":%d`, r.Intn(60))
	} else {
		fmt.Fprintf(&b, `,"code":"%d"`, r.Intn(60))
	}
	fmt.Fprintf(&b, `,"n":%d`, r.Intn(50))
	// Lines go to documents at random, as a dictionary needs repeats among
	// the values the writer samples.
	h := uint64(i) * 0xff51afd7ed558ccd
	h ^= h >> 33
	fmt.Fprintf(&b, `,"line":%q`, diffLines[h*0xc4ceb9fe1a85ec53>>33%uint64(len(diffLines))])
	// event repeats a few templates with numbers of each row, which large
	// blocks list over groups of rows.
	t := h >> 40 % 7
	fmt.Fprintf(&b, `,"event":"%s %s from %s port %d id%d"}`, diffWords[t], diffWords[t*3%10], diffWords[16+t*5], h>>20%5000, i)

	return []byte(b.String())
}

// diffFilter returns a random filter tree of depth at most d over the
// documents of diffDoc.
func diffFilter(r *rand.Rand, d int) *exec.Expr {
	word := func() string {
		switch r.Intn(10) {
		case 0:
			return "absentword"
		case 1:
			return fmt.Sprintf("span%d", r.Intn(9))
		}

		return diffWords[r.Intn(len(diffWords))]
	}
	field := func() *exec.Expr {
		switch r.Intn(7) {
		case 0:
			return anyOf("note")
		case 1:
			return anyOf("line")
		case 2:
			return anyOf("event")
		}

		return anyOf("msg")
	}
	if d > 0 && r.Intn(3) != 0 {
		args := make([]*exec.Expr, 2+r.Intn(3))
		for i := range args {
			args[i] = diffFilter(r, d-1)
		}
		switch r.Intn(5) {
		case 0:
			return exec.Not(args[0])
		case 1, 2:
			return exec.And(args...)
		}

		return exec.Or(args...)
	}
	switch r.Intn(13) {
	case 9:
		// An Or of 4 to 9 words of one column, frequent ones mostly, which
		// blocks may search in one pass.
		args := make([]*exec.Expr, 4+r.Intn(6))
		col := field()
		if r.Intn(2) == 0 {
			col = anyOf("tmpl")
		}
		for i := range args {
			w := diffWords[r.Intn(10)]
			if r.Intn(4) == 0 {
				w = word()
			}
			args[i] = exec.Match(col, tokenfilter.Word(w).IgnoreCase())
		}

		return exec.Or(args...)
	case 10:
		// A list of users of one of the lengths that change its form, with
		// the empty string and users that do not occur.
		set := map[string]struct{}{}
		for n := []int{1, 16, 17, 40, 300, 1000}[r.Intn(6)]; len(set) < n; {
			switch k := r.Intn(20); k {
			case 0:
				set[""] = struct{}{}
			case 1:
				set[fmt.Sprintf("nobody%d", r.Intn(1<<20))] = struct{}{}
			default:
				set[fmt.Sprintf("u%d", int(r.ExpFloat64()*300))] = struct{}{}
			}
		}

		return exec.In(anyOf("user"), set)
	case 11:
		// A word of digits, which numbers match too.
		return exec.MatchAny(tokenfilter.Word(fmt.Sprintf("%d", r.Intn(60))).IgnoreCase())
	case 12:
		return exec.Eq(anyOf("user"), exec.Str(fmt.Sprintf("u%d", r.Intn(400))))
	case 0:
		return exec.MatchAny(tokenfilter.Word(word()).IgnoreCase())
	case 1:
		return exec.Match(field(), tokenfilter.Word(word()+" "+word()).IgnoreCase())
	case 2:
		return exec.Match(field(), tokenfilter.Prefix(word()[:1+r.Intn(2)]).IgnoreCase())
	case 3:
		return exec.Eq(exec.Match(field(), tokenfilter.Word(word()).IgnoreCase()), exec.Bool(false))
	case 4:
		return exec.Eq(anyOf("kind"), exec.Str(fmt.Sprintf("k%d", r.Intn(5))))
	case 5:
		return exec.Eq(num("n"), exec.Int(int64(r.Intn(60))))
	}

	return exec.Match(field(), tokenfilter.Word(word()).IgnoreCase())
}

// diffStore writes docs into a store by steps: a appends the next third of
// them, s writes what is appended as a run of parts, and c merges the runs.
func diffStore(t *testing.T, docs [][]byte, sortKey []string, steps string, dict bool, blockRows int) *colstore.Snapshot {
	t.Helper()

	return diffStoreWith(t, docs, sortKey, steps, part.Options{Dictionary: dict}, blockRows)
}

// diffStoreWith is diffStore with the part options of the store.
func diffStoreWith(t *testing.T, docs [][]byte, sortKey []string, steps string, opts part.Options, blockRows int) *colstore.Snapshot {
	t.Helper()
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		SortKey:       sortKey,
		TimeFields:    []string{"ts"},
		BlockRows:     blockRows,
		MergeFanIn:    -1,
		FlushInterval: -1,
		FlushLevel:    part.LevelFastest,
		Part:          opts,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	third := (len(docs) + 2) / 3
	from := 0
	for _, step := range steps {
		switch step {
		case 'a':
			var lines []byte
			for _, doc := range docs[from:min(from+third, len(docs))] {
				lines = append(append(lines, doc...), '\n')
			}
			from += third
			if _, err := s.Append(lines); err != nil {
				t.Fatal(err)
			}
		case 's':
			err = s.Sync()
		case 'c':
			err = s.Compact()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(snap.Release)

	return snap
}

// The same documents give the reference evaluator's rows and counts as
// flushed parts, merged parts and rows still in memory, each with and
// without token filters, and with and without the lists of large blocks,
// which a store without word index leaves out of its merges too.
func TestFiltersAgreeAcrossStoreStates(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(23))
	const n = 6000
	docs := make([][]byte, n)
	for i := range docs {
		docs[i] = diffDoc(r, i, n)
	}
	rows := referenceRows(t, docs, "ts")
	// The first merge re-encodes the blocks it reads, written at the flush
	// level; the second copies those of the merged part.
	// Blocks of 4,096 rows give the text columns indexes of their words.
	states := []struct {
		name, steps string
		sortKey     []string
		dict        bool
		blockRows   int
		noLists     bool
	}{
		{name: "in memory", steps: "aaa"},
		{name: "flushed and in memory", steps: "asasa"},
		{name: "merged", steps: "asasasc"},
		{name: "merged and copied", steps: "asascasc"},
		{name: "merged by kind", steps: "asasasc", sortKey: []string{"kind"}},
		{name: "part dictionaries", steps: "asasasc", sortKey: []string{"kind"}, dict: true},
		{name: "large blocks flushed", steps: "asasas", blockRows: 4096},
		{name: "large blocks merged", steps: "asasasc", blockRows: 4096},
		{name: "large blocks merged and copied", steps: "asascasc", blockRows: 4096},
		{name: "large blocks merged without lists", steps: "asasasc", blockRows: 4096, noLists: true},
		{name: "large blocks merged and copied without lists", steps: "asascasc", blockRows: 4096, noLists: true},
		{name: "large blocks keyed without lists", steps: "asasasc", sortKey: []string{"kind"}, blockRows: 4096, noLists: true},
	}
	filters := make([]*exec.Expr, 300)
	for i := range filters {
		filters[i] = diffFilter(r, 3)
	}
	// The race detector watches the goroutines of a scan, which every filter
	// starts alike: a third of the filters there, and a count of a frequent
	// word that the directories of merged large blocks give, as a few of
	// the others do.
	if raceDetector {
		filters = append(filters[:100], exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase()))
	}
	type query struct {
		plan  exec.Node
		want  referenceResult
		count bool
	}
	var queries []query
	add := func(plan exec.Node, ordered bool) {
		agg, ok := plan.(*exec.Aggregate)
		queries = append(queries, query{plan, reference(rows, plan, ordered), ok && len(agg.Keys) == 0})
	}
	for i, f := range filters {
		add(&exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}, false)
		switch i % 4 {
		case 0:
			ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
			add(ids, false)
		case 1:
			// The newest rows, which a scan takes latest first.
			newest := &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}},
				By: []exec.Order{{Column: "ts", Desc: true}}, Limit: 25}
			add(newest, true)
		case 2:
			byKind := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Keys: keys("kind"), Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
			add(byKind, false)
		}
	}

	for _, st := range states {
		t.Run(st.name, func(t *testing.T) {
			t.Parallel()
			snap := diffStoreWith(t, docs, st.sortKey, st.steps, part.Options{Dictionary: st.dict, NoWordIndex: st.noLists}, cmp.Or(st.blockRows, 512))
			var skipped int64
			var used exec.Stats
			for _, q := range queries {
				stats := q.want.run(t, snap, q.plan, 3, exec.DefaultLimits()).Stats
				if !q.count {
					continue
				}
				skipped += stats.SkippedByToken
				used.WordsByList += stats.WordsByList
				used.CountedByDirectory += stats.CountedByDirectory
				used.TextPagesRead += stats.TextPagesRead
			}
			// Rows in memory have no token filters; parts on disk do.
			filtered := 0
			for _, h := range snap.Parts() {
				if h.Part.FilterBytes() > 0 {
					filtered++
				}
			}
			memory := strings.Count(st.steps, "a") > strings.Count(st.steps, "s")
			if parts := len(snap.Parts()); (filtered == 0) != !strings.Contains(st.steps, "s") || (filtered == parts) == memory {
				t.Errorf("%d of %d parts have token filters", filtered, parts)
			}
			// Flushed runs and stores without word lists answer from their text
			// (using paged reads for sparse selections) until a merge lists their
			// words.
			if listed := strings.Contains(st.steps, "c") && !st.noLists; (used.WordsByList > 0) != listed ||
				(used.CountedByDirectory > 0) != listed || (listed && used.TextPagesRead == 0) {
				t.Errorf("%d words settled by lists, %d blocks counted by directory, %d pages read for some values",
					used.WordsByList, used.CountedByDirectory, used.TextPagesRead)
			}
			t.Logf("%d of %d parts with token filters, %d blocks skipped by token, %d words by lists, %d counts by directory, %d pages read for some values",
				filtered, len(snap.Parts()), skipped, used.WordsByList, used.CountedByDirectory, used.TextPagesRead)
		})
	}
}
