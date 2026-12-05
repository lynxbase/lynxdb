package exec_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

// Whole rows are read with the fields of their block asked for together,
// in one request for each run of nearby chunks rather than one or two for
// each field.
func TestWholeRowsAskForTheirFieldsTogether(t *testing.T) {
	r := rand.New(rand.NewSource(41))
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	var asked atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, _ int) { asked.Add(1) })
		h.Part.ForgetReadAhead()
	}
	asked.Store(0)
	plan, err := pplPlan(`source=x | where kind = 'k1' | sort - _time | head 20`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 20 || res.Stats.Blocks != 1 {
		t.Fatalf("%d rows from %d blocks, want 20 rows of the newest block", res.Rows, res.Stats.Blocks)
	}
	if n := asked.Load(); 2*n >= int64(len(res.Columns)) {
		t.Errorf("%d requests for the rows of one block of %d fields", n, len(res.Columns))
	}
}

// A scan that takes the first rows as they come opens blocks in waves that
// grow with the blocks it opened, not with those that the tokens ruled out:
// when only the last blocks hold the word, it opens no more of them than
// the rows ask for.
func TestFirstRowsGrowWavesByOpenedBlocks(t *testing.T) {
	docs := make([][]byte, 16384)
	for i := range docs {
		word := "plain"
		if i >= 8192 {
			word = "zebra"
		}
		docs[i] = fmt.Appendf(nil, `{"ts":%d,"msg":"%s line %d"}`, 1_700_000_000_000_000+int64(i)*1000, word, i)
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 1024)
	plan, err := pplPlan(`source=x | where match(msg, 'zebra') | head 10 | fields msg`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 8, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 10 || res.Stats.Blocks > 2 {
		t.Errorf("%d rows from %d blocks opened, %d ruled out by tokens; want 10 rows from one or two", res.Rows, res.Stats.Blocks, res.Stats.SkippedByToken)
	}
}

// A plan that returns rows asks for the columns of its rows as each block
// opens, with the columns of its filter: one request for each run of
// nearby chunks, not one for the filter and another after a match.
func TestRowPlansAskForTheirColumnsAsBlocksOpen(t *testing.T) {
	r := rand.New(rand.NewSource(43))
	docs := make([][]byte, 8192)
	for i := range docs {
		docs[i] = diffDoc(r, i, len(docs))
	}
	snap := diffStore(t, docs, nil, "asasasc", false, 4096)
	var asked atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, _ int) { asked.Add(1) })
		h.Part.ForgetReadAhead()
	}
	// The fewest requests for those columns of the first block: their
	// chunks asked for in one call.
	first := snap.Parts()[0].Part
	var b part.Block
	if err := first.OpenBlock(0, &b); err != nil {
		t.Fatal(err)
	}
	var wants []part.Want
	for _, path := range []string{"kind", "msg", "user", "tmpl"} {
		id, ok := first.PathID(path)
		if !ok {
			t.Fatalf("no path %s", path)
		}
		wants = append(wants, part.Want{ID: id})
	}
	opened := asked.Load()
	b.Ahead(wants)
	least := asked.Load() - opened
	first.ForgetReadAhead()
	asked.Store(0)
	plan, err := pplPlan(`source=x | where kind = 'k1' | head 20 | fields kind, msg, user, tmpl`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 20 || res.Stats.Blocks != 1 {
		t.Fatalf("%d rows from %d blocks, want 20 rows of one block", res.Rows, res.Stats.Blocks)
	}
	if n := asked.Load(); n != least {
		t.Errorf("%d requests for the rows of one block, whose columns take %d", n, least)
	}
}

// Whole rows on a wide block skip value read-ahead for sparse fields absent
// from the picked rows, advising only their presence bytes.
func TestWholeRowsSkipUnheldSparseValues(t *testing.T) {
	const rows = 4096
	docs := make([][]byte, rows)
	r := rand.New(rand.NewSource(71))
	for i := range docs {
		if i < 10 {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"k":"hit","keep":"row-%d"}`, 1_700_000_000_000_000+int64(i)*1000, i)
			continue
		}
		if i%3 == 0 {
			// Large inline sparse field and large shared sparse fields, all absent in the "hit" rows.
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"k":"miss","shared_a":"%016x%016x%016x%016x","shared_b":"%016x%016x%016x%016x"}`,
				1_700_000_000_000_000+int64(i)*1000,
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64(),
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		} else if i%2 == 1 {
			docs[i] = fmt.Appendf(nil,
				`{"ts":%d,"k":"miss","inline_big":"%016x%016x%016x%016x"}`,
				1_700_000_000_000_000+int64(i)*1000,
				r.Uint64(), r.Uint64(), r.Uint64(), r.Uint64())
		} else {
			docs[i] = fmt.Appendf(nil, `{"ts":%d,"k":"miss"}`, 1_700_000_000_000_000+int64(i)*1000)
		}
	}
	snap := diffStore(t, docs, nil, "a", false, rows)
	var advisedBytes atomic.Int64
	for _, h := range snap.Parts() {
		h.Part.SetReadAhead(func(_, n int) { advisedBytes.Add(int64(n)) })
		h.Part.ForgetReadAhead()
	}
	advisedBytes.Store(0)

	// Measure total size of the three unheld sparse value chunks.
	var unheldBytes int64
	for _, h := range snap.Parts() {
		var b part.Block
		if err := h.Part.OpenBlock(0, &b); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"shared_a", "shared_b", "inline_big"} {
			id, ok := h.Part.PathID(name)
			if !ok {
				t.Fatalf("missing %s", name)
			}
			for _, ref := range b.Path(id) {
				unheldBytes += int64(ref.Size())
			}
		}
	}
	if unheldBytes < 64<<10 {
		t.Fatalf("unheld sparse chunks are only %d bytes, want >= 64 KiB", unheldBytes)
	}

	plan, err := pplPlan(`source=x | where k = 'hit' | head 5`, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Run(context.Background(), snap, plan, exec.Options{Workers: 1, Forgetful: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Rows != 5 {
		t.Fatalf("got %d rows, want 5", res.Rows)
	}
	if got := advisedBytes.Load(); got >= unheldBytes/2 {
		t.Errorf("advised %d bytes for 5 rows whose unheld sparse chunks total %d bytes", got, unheldBytes)
	}
}
