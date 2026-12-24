package colstore_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

func TestStoreSetWordIndexToggleAndCompact(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := colstore.OpenStore(dir, colstore.StoreOptions{
		FlushInterval: -1,
		MergeFanIn:    2,
		BlockRows:     2048,
		Part:          part.Options{NoWordIndex: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.WordIndex() {
		t.Fatal("initial WordIndex: got true, want false")
	}

	writeBatch := func(start int) {
		var sb strings.Builder
		base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		terms := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
		for i := range 2500 {
			n := start + i
			fmt.Fprintf(&sb, `{"_time":%q,"msg":"request %s %s trace-%06x-%06x user-%d detail payload text %08x"}`+"\n",
				base.Add(time.Duration(n)*time.Second).Format(time.RFC3339),
				terms[n%len(terms)], terms[(n/7)%len(terms)], n*2654435761, n*40503, n%997, n*1597334677)
		}
		if _, err := s.Append([]byte(sb.String())); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	// Start with word_index=false: Compact produces a tier-1 part without word lists.
	writeBatch(0)
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	checkParts := func(wantWordIndex, wantNoWordIndex bool) (partCount int) {
		snap := s.Table().Snapshot()
		defer snap.Release()
		for _, h := range snap.Parts() {
			if h.Part.HasWordIndex() != wantWordIndex {
				t.Fatalf("part %d: HasWordIndex=%v, want %v", h.CacheID(), h.Part.HasWordIndex(), wantWordIndex)
			}
			if h.Part.NoWordIndex() != wantNoWordIndex {
				t.Fatalf("part %d: NoWordIndex=%v, want %v", h.CacheID(), h.Part.NoWordIndex(), wantNoWordIndex)
			}
			partCount++
		}
		return partCount
	}
	if n := checkParts(false, true); n == 0 {
		t.Fatal("expected at least one part after initial compact")
	}

	// Toggle word_index=true: existing parts stay readable as-is until compacted or merged.
	s.SetWordIndex(true)
	if !s.WordIndex() {
		t.Fatal("WordIndex after enable: got false, want true")
	}
	// Explicit Compact rewrites the lone mismatched tier-1 run to build word lists.
	writesBefore := len(s.Writes())
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if n := checkParts(true, false); n == 0 {
		t.Fatal("expected compacted parts with word index")
	}
	// A second Compact is a no-op because all parts now match word_index=true.
	snap1 := s.Table().Snapshot()
	ids1 := make([]uint64, len(snap1.Parts()))
	for i, h := range snap1.Parts() {
		ids1[i] = h.CacheID()
	}
	snap1.Release()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	snap2 := s.Table().Snapshot()
	if len(snap2.Parts()) != len(ids1) {
		snap2.Release()
		t.Fatalf("second compact changed part count: %d -> %d", len(ids1), len(snap2.Parts()))
	}
	for i, h := range snap2.Parts() {
		if h.CacheID() != ids1[i] {
			snap2.Release()
			t.Fatalf("second compact unexpectedly rewrote part %d -> %d (writesBefore=%d)", ids1[i], h.CacheID(), writesBefore)
		}
	}
	snap2.Release()

	// Toggle word_index=false: new merges and Compact omit word lists.
	s.SetWordIndex(false)
	if s.WordIndex() {
		t.Fatal("WordIndex after disable: got true, want false")
	}
	writeBatch(1000)
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if n := checkParts(false, true); n == 0 {
		t.Fatal("expected compacted parts without word index")
	}
	// Idempotent second Compact with word_index=false.
	snap3 := s.Table().Snapshot()
	ids3 := make([]uint64, len(snap3.Parts()))
	for i, h := range snap3.Parts() {
		ids3[i] = h.CacheID()
	}
	snap3.Release()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	snap4 := s.Table().Snapshot()
	for i, h := range snap4.Parts() {
		if h.CacheID() != ids3[i] {
			snap4.Release()
			t.Fatalf("second compact with word_index=false unexpectedly rewrote %d -> %d", ids3[i], h.CacheID())
		}
	}
	snap4.Release()
}
