package exec

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// TestAnyColumnsMayContainCachesPerBlockAndProbe verifies that decide and
// evalAny share one ColumnsMayContain result per (block, probe), that multiple
// predAny probes do not overwrite each other, and that opening a new block
// invalidates the cache.
func TestAnyColumnsMayContainCachesPerBlockAndProbe(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	for blk := range 2 {
		batch := shred.NewBatch(shred.Options{TimeField: "ts"})
		for i := range 64 {
			word := "alpha"
			if blk == 1 {
				word = "beta"
			}
			doc := fmt.Sprintf(`{"ts":%d,"msg":"%s row %d","other":"val-%d"}`,
				1_700_000_000_000_000+int64(blk*64+i)*1000, word, i, i%4)
			if err := batch.AddJSON([]byte(doc), 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	tbl := colstore.NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*colstore.Handle{colstore.NewHandle(p, nil)}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	filter := And(
		MatchAny(tokenfilter.Word("alpha").IgnoreCase()),
		MatchAny(tokenfilter.Word("beta").IgnoreCase()),
		MatchAny(tokenfilter.Word("42").IgnoreCase()),
		MatchAny(tokenfilter.Prefix("ab").IgnoreCase()),
	)
	q, err := compile(snap, &Aggregate{Input: &Scan{Filter: filter}, Aggs: []Agg{{Name: "n", Func: Count}}})
	if err != nil {
		t.Fatal(err)
	}
	if q.filter.kind != predAnd || len(q.filter.args) != 4 {
		t.Fatalf("unexpected compiled filter: %+v", q.filter)
	}
	var pAlpha, pBeta, pNum, pShort *pred
	for _, a := range q.filter.args {
		switch {
		case a.numbered:
			pNum = a
		case a.prefixed:
			pShort = a
		case string(a.word) == "alpha":
			pAlpha = a
		case string(a.word) == "beta":
			pBeta = a
		}
	}
	if pAlpha == nil || pBeta == nil || pNum == nil || pShort == nil ||
		pAlpha.probe == 0 || pBeta.probe == 0 || pNum.probe == 0 ||
		pAlpha.probe == pBeta.probe || pAlpha.probe == pNum.probe || pBeta.probe == pNum.probe ||
		pShort.probe != 0 {
		t.Fatalf("unexpected probe assignments: alpha=%+v beta=%+v num=%+v short=%+v", pAlpha, pBeta, pNum, pShort)
	}
	if len(pAlpha.tokenWords) != 1 || string(pAlpha.tokenWords[0]) != "alpha" {
		t.Fatalf("expected tokenWords populated on OpMatchAny, got %q", pAlpha.tokenWords)
	}

	x := &execution{q: q}
	wk := newWorker(x)
	defer wk.release()

	var blk part.Block
	if err := p.OpenBlock(0, &blk); err != nil {
		t.Fatal(err)
	}
	wk.open(p, &blk)

	// Decide populates both probes independently.
	if v := wk.decide(pAlpha); v != some {
		t.Fatalf("block 0 decide(alpha) = %v, want some", v)
	}
	if v := wk.decide(pBeta); v != none {
		t.Fatalf("block 0 decide(beta) = %v, want none", v)
	}
	if !wk.anyMayOK[pAlpha.probe] || !wk.anyMayOK[pBeta.probe] {
		t.Fatalf("expected both probes cached: %v", wk.anyMayOK)
	}
	if wk.anyMayOK[0] {
		t.Fatalf("probe 0 must remain uncached")
	}

	// Numbered predicate caches under its own probe, while unprobed short
	// prefix uses slot 0 without clobbering cached probes or marking slot 0 valid.
	if _, err := wk.anyColumnsMayContain(pNum); err != nil {
		t.Fatal(err)
	}
	if !wk.anyMayOK[pNum.probe] {
		t.Fatalf("expected numbered probe cached: %v", wk.anyMayOK)
	}
	if _, err := wk.anyColumnsMayContain(pShort); err != nil {
		t.Fatal(err)
	}
	if wk.anyMayOK[0] || !wk.anyMayOK[pAlpha.probe] || !wk.anyMayOK[pBeta.probe] || !wk.anyMayOK[pNum.probe] {
		t.Fatalf("slot 0 polluted cache state: %v", wk.anyMayOK)
	}

	// Opening block 1 clears the cache so decide(beta) sees block 1's filters.
	if err := p.OpenBlock(1, &blk); err != nil {
		t.Fatal(err)
	}
	wk.open(p, &blk)
	if wk.anyMayOK[pAlpha.probe] || wk.anyMayOK[pBeta.probe] {
		t.Fatalf("open did not clear anyMayOK: %v", wk.anyMayOK)
	}
	if v := wk.decide(pAlpha); v != none {
		t.Fatalf("block 1 decide(alpha) = %v, want none", v)
	}
	if v := wk.decide(pBeta); v != some {
		t.Fatalf("block 1 decide(beta) = %v, want some", v)
	}
}
