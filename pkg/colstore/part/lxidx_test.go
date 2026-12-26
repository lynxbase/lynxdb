package part

import (
	"context"
	"errors"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type testImpactSource struct {
	*MockRemoteSource
	sidecar *MockRemoteSource
	tail    int64
}

func (s *testImpactSource) OpenImpactSource() (PartSource, int64, error) {
	return s.sidecar, s.tail, nil
}

func TestLXIXDirectory(t *testing.T) {
	raw := buildMultiSectionOTelPart(t, 16384)
	p, err := Open(raw)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx := t.Context()
	local, err := p.OpenImpacts(ctx)
	if err != nil || local != nil {
		t.Fatalf("local directory %v %v", local, err)
	}
	side, tail, err := p.BuildImpacts(ctx)
	if err != nil || len(side) == 0 {
		t.Fatalf("build %d %v", len(side), err)
	}
	t.Logf("LXIX %d bytes (%.3f%% of %d-byte LXPT), hot tail %d", len(side), 100*float64(len(side))/float64(len(raw)), len(raw), tail)
	src := &testImpactSource{newMockRemoteSource(raw, remoteS3Policy()), newMockRemoteSource(side, remoteS3Policy()), int64(tail)}
	rp, err := OpenSource(ctx, src, p.TailHint())
	if err != nil {
		t.Fatal(err)
	}
	defer rp.Close()
	if gets, _, _, _, _ := src.sidecar.stats(); gets != 0 {
		t.Fatal("eager sidecar read")
	}
	src.resetStats()
	idx, err := rp.OpenImpacts(ctx)
	if err != nil || idx == nil {
		t.Fatalf("open %v", err)
	}
	var block Block
	if err := p.OpenBlock(0, &block); err != nil {
		t.Fatal(err)
	}
	defer block.Release()
	id, _ := p.PathID("body")
	ref, _ := block.Column(id, vec.KindString)
	words, err := block.Words(ref)
	if err != nil || words == nil {
		t.Fatalf("words %v", err)
	}
	m, err := block.BM25(ref, words)
	if err != nil || m == nil {
		t.Fatalf("BM25 %v", err)
	}
	keys := make([]string, words.Words())
	for i := range keys {
		keys[i] = string(words.AppendWord(i, nil))
	}
	runs, err := idx.LookupMany(ctx, "body", keys)
	if err != nil {
		t.Fatal(err)
	}
	for i, word := range keys {
		hits := runs[i]
		tf, norm := m.Impact(i)
		if len(hits) != p.NumBlocks() || !hits[0].Known || int(hits[0].DF) != words.Rows(i) || hits[0].MaxTF != tf || hits[0].MinNorm != norm {
			t.Fatalf("wrong impact for %q: %+v", word, hits)
		}
	}
	rp.PrefetchImpacts(ctx, runs[:2], 0)
	if len(src.prefetches) == 0 {
		t.Fatal("expected ranges for listed words")
	}
	for _, field := range []string{"unknown", "body"} {
		absent, err := idx.LookupMany(ctx, field, []string{"absent"})
		if err != nil {
			t.Fatal(err)
		}
		hits := absent[0]
		if hits[0].DF != 0 || hits[0].Known != (field == "unknown" || words.Complete()) {
			t.Fatalf("absent word: %+v %v", hits, err)
		}
	}
	idx.Close()
	if gets, _, _, _, _ := src.stats(); gets != 0 {
		t.Fatalf("lookup fetched %d LXPT ranges", gets)
	}
	if gets, _, _, _, _ := src.sidecar.stats(); gets != 1 {
		t.Fatalf("lookup fetched %d LXIX ranges", gets)
	}
	if n := src.sidecar.CheckNoLeakedPins(); n != 0 {
		t.Fatalf("leaked %d pins", n)
	}
	for _, at := range []int{0, 8, 16, len(side) / 2, len(side) - 9, len(side) - 1} {
		src.sidecar.raw[at] ^= 1
		if _, err := rp.OpenImpacts(ctx); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("bit flip at %d: %v", at, err)
		}
		src.sidecar.raw[at] ^= 1
	}
	budget := mem.NewBudget(1, nil)
	var limit *mem.LimitError
	if _, err := rp.OpenImpacts(mem.WithBudget(ctx, budget)); !errors.As(err, &limit) {
		t.Fatalf("budget: %v", err)
	}
	if budget.Used() != 0 {
		t.Fatal("leaked memory reservation")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := rp.OpenImpacts(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	slow := errors.New("503 SlowDown")
	src.sidecar.failRange = func(context.Context, int64, int64) error { return slow }
	if _, err := rp.OpenImpacts(ctx); !errors.Is(err, slow) {
		t.Fatalf("failed range: %v", err)
	}
	if n := src.sidecar.CheckNoLeakedPins(); n != 0 {
		t.Fatalf("leaked %d pins after failure", n)
	}

	// Force out-of-line runs. Query order (including repeated words)
	// must survive sorting by byte offset and coalescing into one range.
	side, tail, err = p.buildImpacts(ctx, 0)
	if err != nil || len(side) <= tail {
		t.Fatalf("split sidecar: %d bytes, tail=%d %v", len(side), tail, err)
	}
	src.sidecar = newMockRemoteSource(side, remoteS3Policy())
	src.tail = int64(tail)
	split, err := rp.OpenImpacts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	order := []int{len(keys) - 1, 0, 1, 1}
	query := []string{keys[order[0]], keys[0], keys[1], keys[1]}
	got, err := split.LookupMany(ctx, "body", query)
	if err != nil {
		t.Fatal(err)
	}
	for i, k := range order {
		if got[i][0] != runs[k][0] {
			t.Fatalf("split run %d: %+v want %+v", i, got[i][0], runs[k][0])
		}
	}
	if gets, _, _, _, _ := src.sidecar.stats(); gets != 2 {
		t.Fatalf("expected tail and one coalesced run GET, got %d", gets)
	}
	src.sidecar.raw[0] ^= 1
	if _, err := split.LookupMany(ctx, "body", query); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("run CRC: %v", err)
	}
	split.Close()
	if n := src.sidecar.CheckNoLeakedPins(); n != 0 {
		t.Fatalf("leaked %d split pins", n)
	}
}
