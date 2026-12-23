package colstore

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/internal/benchdata"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

func TestCompactWritesRecentSectionForSmallKeyedParts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := OpenStore(dir, StoreOptions{
		SortKey:    []string{"kind", "commit.operation", "commit.collection", "did"},
		TimeFields: []string{"time_us"},
		BlockRows:  4096,
		Partition:  24 * time.Hour,
		FlushLevel: part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Write two small flushed runs (~16K rows total, ~1.5 MB compacted, well
	// below the old 64 MiB threshold) and compact them via range merge.
	g := benchdata.New(3, 4096)
	for range 2 {
		if _, err := s.Append(g.Append(nil, 8192)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}

	snap := s.Table().Snapshot()
	defer snap.Release()
	if len(snap.Parts()) == 0 {
		t.Fatal("expected compacted parts")
	}
	for i, h := range snap.Parts() {
		if h.Size() >= 64<<20 {
			t.Fatalf("part %d unexpectedly >= 64 MiB: %d", i, h.Size())
		}
		if h.RecentCount() != 256 {
			t.Fatalf("small compacted keyed part %d (%d rows, %d bytes) has RecentCount=%d, want 256",
				i, h.Rows, h.Size(), h.RecentCount())
		}
	}

	view, _, err := snap.Recent(context.Background(), 100)
	if err != nil {
		t.Fatal(err)
	}
	if view == nil {
		t.Fatal("Snapshot.Recent returned nil view for compacted keyed parts")
	}
	defer view.Release()
	for i, h := range view.Parts() {
		if h.Rows != 256 {
			t.Fatalf("recent view part %d has %d rows, want 256", i, h.Rows)
		}
	}
}

func TestCompactSkipsRecentSectionForUnkeyedParts(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := OpenStore(dir, StoreOptions{
		TimeFields: []string{"time_us"},
		BlockRows:  4096,
		Partition:  24 * time.Hour,
		FlushLevel: part.LevelFastest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	g := benchdata.New(5, 4096)
	for range 2 {
		if _, err := s.Append(g.Append(nil, 8192)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}

	snap := s.Table().Snapshot()
	defer snap.Release()
	for i, h := range snap.Parts() {
		if h.RecentCount() != 0 {
			t.Fatalf("unkeyed part %d unexpectedly got RecentCount=%d", i, h.RecentCount())
		}
	}
}
