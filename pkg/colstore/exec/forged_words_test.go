package exec_test

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"unicode"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// forgedSets are sets of words of one token hash each, forged against the
// unkeyed hash: five 16-byte words; pairs of 16-byte words; an 8-byte word
// and a 16-byte one; a 7-byte word and a 15-byte one; and pairs that share
// the hash's state after their first 16 bytes, or after 8 and 16, given the
// same bytes after: 17 bytes, 9 and 17, 255, 256, and folded bytes outside
// ASCII.
var forgedSets = func() [][]string {
	sets := [][]string{
		{"collidea00a04aa0", "9j2fjxoz16zw9ruj", "2jix1cyp0y44fgze", "gdc0bl6d1jla7zl5", "nurqf18t9ivr8jeg"},
		{"s4kfn2ppd404fhmf", "vjpb5a9o6xbysc8f"},
		{"awc2bm8b5vqj8zbg", "6d9w6crkm5iwums6"},
		{"owtvdrdv098lli5g", "1jx42snqik1p1bfx"},
		{"ija8p7hz", "549v9aqycixi7u6w"},
		{"78tmvnpq", "o86yk0yazzzy1ao1"},
		{"c9a7suz", "bdh49bexspnyyzb"},
		{"9mxhmq3", "f9pxfwlo7ljqh86"},
	}
	suffixed := func(set []string, suffix string) []string {
		out := make([]string, len(set))
		for i, w := range set {
			out[i] = w + suffix
		}

		return out
	}
	return append(sets,
		suffixed(sets[1], "x"), suffixed(sets[4], "q"),
		suffixed(sets[2], strings.Repeat("y", 239)), suffixed(sets[2], strings.Repeat("z", 240)),
		suffixed(sets[3], "é"), suffixed(sets[3], "İ"), suffixed(sets[3], "İé"), suffixed(sets[0][:2], "ǅ"),
		suffixed(sets[5], "Straße"))
}()

// anyCase writes w with its letters in a case picked at random.
func anyCase(r *rand.Rand, w string) string {
	switch r.Intn(4) {
	case 0:
		return strings.ToUpper(w)
	case 1:
		var b strings.Builder
		for _, c := range w {
			if r.Intn(2) == 0 {
				c = unicode.ToUpper(c)
			}
			b.WriteRune(c)
		}

		return b.String()
	}

	return w
}

var plainWords = []string{"error", "failed", "order", "cache", "user", "retry", "timeout", "payment"}

// forgedDoc returns event i of n, whose msg, note, line (a dictionary) and tmpl
// (templated lines) columns hold forged words as mode lays them out:
// together puts every word of a set in every block, late the first word of
// a set in many rows and the others once in each block, near its end,
// split the first words in the first half and the others in the second,
// and columns the first words in msg and the others in note.
func forgedDoc(r *rand.Rand, i, n, blockRows int, mode string, entries []string) []byte {
	pick := func(member int) string {
		set := forgedSets[r.Intn(len(forgedSets))]
		return anyCase(r, set[min(member, len(set)-1)])
	}
	var msgWords, noteWords []string
	switch mode {
	case "together":
		for range 1 + r.Intn(3) {
			set := forgedSets[r.Intn(len(forgedSets))]
			msgWords = append(msgWords, anyCase(r, set[r.Intn(len(set))]))
		}
		noteWords = append(noteWords, pick(r.Intn(5)))
	case "late":
		if r.Intn(5) < 2 {
			msgWords = append(msgWords, pick(0), pick(0))
			noteWords = append(noteWords, pick(0))
		}
		if i%blockRows == blockRows-96 {
			for _, set := range forgedSets {
				msgWords = append(msgWords, set[1:]...)
				noteWords = append(noteWords, set[len(set)-1])
			}
		}
	case "split":
		member := 0
		if i >= n/2 {
			member = 1 + r.Intn(4)
		}
		msgWords = append(msgWords, pick(member), pick(member))
		noteWords = append(noteWords, pick(member))
	case "columns":
		msgWords = append(msgWords, pick(0), pick(0))
		noteWords = append(noteWords, pick(1+r.Intn(4)), pick(1+r.Intn(4)))
	}
	msg := fmt.Sprintf("%s %s %s request %s %x", plainWords[r.Intn(len(plainWords))], plainWords[r.Intn(len(plainWords))],
		plainWords[r.Intn(len(plainWords))], strings.Join(msgWords, " "), r.Uint64())
	note := fmt.Sprintf("%s %s %x", plainWords[r.Intn(len(plainWords))], strings.Join(noteWords, " "), r.Uint64())
	tmpl := []string{
		"Failed password for %s user admin from host %d port %d",
		"Accepted publickey for %s from host %d port %d",
		"Connection closed by %s host %d port %d preauth",
	}[min(int(r.ExpFloat64()), 2)]
	member := 0
	if mode == "together" || mode == "split" && i >= n/2 {
		member = r.Intn(2)
	}
	line := fmt.Sprintf(tmpl, forgedSets[(i/7)%len(forgedSets)][member], r.Intn(1<<20), r.Intn(1<<16))

	return fmt.Appendf(nil, `{"ts":%d,"kind":"k%d","msg":%q,"note":%q,"line":%q,"entry":%q}`, 1_700_000_000_000_000+int64(i)*1000,
		r.Intn(3), msg, note, line, entries[r.Intn(len(entries))])
}

// forgedEntries returns the entries of a dictionary column whose entries hold
// forged words, every word of each set, so that their lists range over
// entries.
func forgedEntries(r *rand.Rand, together bool) []string {
	entries := make([]string, 300)
	for e := range entries {
		set := forgedSets[e%len(forgedSets)]
		word := set[0]
		if together {
			word = set[(e/len(forgedSets))%len(set)]
		}
		entries[e] = fmt.Sprintf("entry %d of %s a dictionary %s %x %x %x", e, word, plainWords[e%len(plainWords)], r.Uint64(), r.Uint64(), r.Uint64())
	}

	return entries
}

// listedBlocks returns the blocks whose column at path has an index, and those
// of them that list word.
func listedBlocks(t *testing.T, snap *colstore.Snapshot, path, word string) (indexed, listed int) {
	t.Helper()
	folded := tokenfilter.AppendFolded(nil, []byte(word))
	for _, h := range snap.Parts() {
		id, ok := h.Part.PathID(path)
		if !ok {
			continue
		}
		for i := 0; i < h.Part.NumBlocks(); i++ {
			var b part.Block
			if err := h.Part.OpenBlock(i, &b); err != nil {
				t.Fatal(err)
			}
			ref, ok := b.Column(id, vec.KindString)
			if !ok {
				continue
			}
			x, err := b.Words(ref)
			if err != nil {
				t.Fatal(err)
			}
			if x == nil {
				continue
			}
			indexed++
			if _, ok := x.Find(folded); ok {
				listed++
			}
		}
	}

	return indexed, listed
}

// Words forged to share a token hash, in a block, in one column, in two
// columns or in blocks apart, in every case, give the rows and counts that
// a search of the text gives: whole words, words of one case, phrases,
// prefixes, NOT and OR of them, any field, newest first, over flat, paged
// dictionary and templated columns.
func TestForgedHashesAgreeWithText(t *testing.T) {
	t.Parallel()
	for _, set := range forgedSets {
		h := tokenfilter.AppendHashes(nil, []byte(strings.ToUpper(set[0])))
		for _, w := range set[1:] {
			if g := tokenfilter.AppendHashes(nil, []byte(w)); len(g) != 1 || len(h) != 1 || g[0] != h[0] {
				t.Fatalf("%q and %q hash apart", set[0], w)
			}
		}
	}
	w := func(path, word string) *exec.Expr {
		return exec.Match(anyOf(path), tokenfilter.Word(word).IgnoreCase())
	}
	ws := func(path, word string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Word(word)) }
	pre := func(path, s string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Prefix(s).IgnoreCase()) }
	sub := func(path, s string) *exec.Expr { return exec.Match(anyOf(path), tokenfilter.Substring(s).IgnoreCase()) }
	not := func(e *exec.Expr) *exec.Expr { return exec.Eq(e, exec.Bool(false)) }
	anyw := func(word string) *exec.Expr { return exec.MatchAny(tokenfilter.Word(word).IgnoreCase()) }
	type store struct {
		mode, steps string
		sortKey     []string
		rows        int
	}
	stores := []store{{"together", "asasasc", nil, 4096}, {"late", "asasasc", nil, 4096}, {"split", "asasasc", nil, 4096},
		{"columns", "asasasc", nil, 4096},
		// The blocks of the first merge are copied as stored by the second.
		{"late", "asascasc", nil, 4096}, {"columns", "asascasc", nil, 4096},
		// Sorted by a key, newest first reads the lists to narrow rows.
		{"late", "asasasc", []string{"kind"}, 4096}, {"split", "asasasc", []string{"kind"}, 4096},
		{"late", "asasasc", nil, 16384}}
	// Under the race detector: words late in a block with blocks copied as
	// stored, and rows sorted by a key, searched for every fourth set.
	every := 1
	if raceDetector {
		stores, every = []store{stores[4], stores[7]}, 4
	}
	for _, st := range stores {
		mode := st.mode
		t.Run(fmt.Sprintf("%s %s %v %d", mode, st.steps, st.sortKey, st.rows), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewSource(int64(len(mode))))
			entries := forgedEntries(r, mode == "together")
			n := 3 * st.rows
			docs := make([][]byte, n)
			for i := range docs {
				docs[i] = forgedDoc(r, i, n, st.rows, mode, entries)
			}
			snap := diffStore(t, docs, st.sortKey, st.steps, false, st.rows)

			var used exec.Stats
			listedFirst, listedOther := 0, 0
			for i, set := range forgedSets {
				if i%every != 0 {
					continue
				}
				for k, word := range set {
					_, listed := listedBlocks(t, snap, "msg", word)
					if k == 0 {
						listedFirst += listed
					} else {
						listedOther += listed
					}
					other := set[(k+1)%len(set)]
					head := word[:min(len(word), 6)]
					filters := []*exec.Expr{
						w("msg", word), w("note", word), w("line", word), w("entry", word), anyw(word),
						w("msg", strings.ToUpper(word)), ws("msg", strings.ToUpper(word)), ws("msg", word),
						w("msg", "request "+word), pre("msg", "request "+head), pre("msg", head), sub("msg", word),
						not(w("msg", word)), exec.Not(w("msg", word)), exec.Not(anyw(word)),
						exec.Or(w("msg", word), w("msg", other)), exec.And(w("msg", word), w("msg", "error")),
						exec.And(w("msg", word), exec.Not(w("msg", other))), exec.And(w("note", word), w("msg", other)),
						exec.Or(w("line", word), w("note", other)), exec.And(w("entry", word), w("entry", "dictionary")),
						w("entry", "of "+word),
					}
					for _, f := range filters {
						count := &exec.Aggregate{Input: &exec.Scan{Filter: f}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
						s := agreeCompare(t, snap, count, false, fmt.Sprintf("count %v", f))
						used.WordsByList += s.WordsByList
						used.CountedByDirectory += s.CountedByDirectory
						ids := &exec.Project{Input: &exec.Scan{Filter: f}, Exprs: []exec.Named{named("ts", num("ts"))}}
						agreeCompare(t, snap, ids, false, fmt.Sprintf("ids %v", f))
					}
					for _, f := range []*exec.Expr{w("msg", word), exec.And(w("msg", word), w("msg", "request")), w("msg", "request "+word),
						exec.And(w("msg", word), pre("msg", head))} {
						for _, limit := range []int{1, 25, 3000} {
							newest := &exec.Sort{Input: &exec.Project{Input: &exec.Scan{Filter: f},
								Exprs: []exec.Named{named("t", exec.Time()), named("k", anyOf("kind"))}},
								By: []exec.Order{{Column: "t", Desc: true}}, Limit: limit}
							agreeCompare(t, snap, newest, true, fmt.Sprintf("newest %d %v", limit, f))
						}
					}
				}
			}
			t.Logf("%s: first words listed in %d blocks of msg, others in %d; stats %+v", mode, listedFirst, listedOther, used)
			if mode == "together" && (listedFirst == 0 || listedOther == 0) {
				t.Errorf("words of one hash in every block were not listed: first=%d other=%d", listedFirst, listedOther)
			}
			if (mode == "columns" || mode == "late") && listedFirst == 0 {
				t.Errorf("%s: the frequent words of msg were not listed in it", mode)
			}
		})
	}
}
