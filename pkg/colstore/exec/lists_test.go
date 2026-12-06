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
)

// A query that the lists answer asks for the indexes of the blocks it opens
// and not for their text; one that searches the text asks for the text.
func TestListedBlocksAskForTheirIndexAlone(t *testing.T) {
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
	if stats.WordsByList == 0 || stats.WordsByText != 0 || stats.CountedByDirectory == 0 {
		t.Fatalf("the prefix was not answered from the directory: %+v", stats)
	}
	searched, searchedAsks, stats := count(tokenfilter.Substring("erro").IgnoreCase())
	if stats.WordsByText == 0 {
		t.Fatalf("the substring was not searched in the text: %+v", stats)
	}
	// The order of a block's chunks follows the order in which its batch
	// met the columns, which a batch from the pool keeps from earlier rows,
	// and a block asks for nearby ranges together: the bytes asked depend on
	// that order, and the listed words' stay a small share of a search's.
	if listed*2 > searched || prefixed*2 > searched || searched < text {
		t.Errorf("asked for %d bytes for listed words, %d for a prefix, and %d for a substring, of %d bytes of text; asks %v, %v, %v",
			listed, prefixed, searched, text, listedAsks, prefixedAsks, searchedAsks)
	}
	t.Logf("asked for %d bytes for listed words, %d for a prefix, and %d for a substring, of %d bytes of text", listed, prefixed, searched, text)
}

// A plan asks for what it reads of the paths of its filter: the counts of a
// word that it counts the rows of, the lists of words it combines, the
// values of a path it tests otherwise, and both of a word's path whose
// values it returns.
func TestPlansAskForWhatTheyRead(t *testing.T) {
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
		{`source=x | where match(msg, 'error failed', operator='AND') | stats count()`, map[string]part.Use{"msg": part.UseLists}},
		{`source=x | where match(msg, 'error') AND NOT match(msg, 'failed') | stats count()`, map[string]part.Use{"msg": part.UseLists}},
		{`source=x | where match(msg, 'error') | stats count() by kind`, map[string]part.Use{"msg": part.UseLists}},
		{`source=x | where match_phrase_prefix(msg, 'erro') | stats count()`, map[string]part.Use{"msg": part.UseCounts}},
		{`source=x | where match_phrase_prefix(msg, 'erro') | stats count() by kind`, map[string]part.Use{"msg": part.UseLists}},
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
