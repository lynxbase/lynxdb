package exec_test

import (
	"context"
	"math/rand"
	"sync/atomic"
	"testing"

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
	var asked atomic.Int64
	text := int64(0)
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) { asked.Add(int64(n)) })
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
	count := func(ps ...tokenfilter.Pattern) (int64, exec.Stats) {
		for _, h := range snap.Parts() {
			h.Part.ForgetReadAhead()
		}
		asked.Store(0)
		var args []*exec.Expr
		for _, p := range ps {
			args = append(args, exec.Match(anyOf("msg"), p))
		}
		plan := &exec.Aggregate{Input: &exec.Scan{Filter: exec.And(args...)}, Aggs: []exec.Agg{{Name: "count", Func: exec.Count}}}
		res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 2})
		if err != nil {
			t.Fatal(err)
		}

		return asked.Load(), res.Stats
	}
	// "error" and "failed" are in many rows: every block lists them, and
	// their rows are some of a block's, which a count takes from the lists.
	listed, stats := count(tokenfilter.Word("error").IgnoreCase(), tokenfilter.Word("failed").IgnoreCase())
	if stats.WordsByList == 0 || stats.WordsByText != 0 || stats.CountedByDirectory != 0 {
		t.Fatalf("the words were not answered from their lists: %+v", stats)
	}
	searched, stats := count(tokenfilter.Prefix("erro").IgnoreCase())
	if stats.WordsByText == 0 {
		t.Fatalf("the prefix was not searched in the text: %+v", stats)
	}
	if listed*4 > text || searched < text {
		t.Errorf("asked for %d bytes for listed words and %d for a prefix, of %d bytes of text", listed, searched, text)
	}
	t.Logf("asked for %d bytes for listed words and %d for a prefix, of %d bytes of text", listed, searched, text)
}
