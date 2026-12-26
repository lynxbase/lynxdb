package colstore

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestIndexTimeFoldsFollowVisibleRows(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	opts := StoreOptions{TimeField: "ts", Partition: time.Hour, FlushInterval: -1, MergeFanIn: -1}
	open := func() *Store {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	defer func() { s.Close() }()
	check := func(want ...string) {
		t.Helper()
		snap, _, got := s.IndexSnapshot()
		snap.Release()
		if !slices.Equal(got, want) {
			t.Fatalf("folded %v, want %v", got, want)
		}
		if len(got) > 0 {
			got[0] = "mutated"
		}
	}
	appendRows := func(lines string) {
		t.Helper()
		if _, err := s.Append([]byte(lines)); err != nil {
			t.Fatal(err)
		}
	}
	syncRows := func() {
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	check()
	appendRows(`{"ts":"2025-01-01T00:00:01.123456789Z","day":"2025-01-01T00:00:00Z","copy":"2025-01-01T00:00:01Z","mixed":"2025-01-01T00:00:01Z"}`)
	check("copy", "day", "mixed", "ts")
	syncRows()
	check("copy", "day", "mixed", "ts")
	check("copy", "day", "mixed", "ts")
	appendRows(`{"ts":"2025-01-01T00:00:02.321Z","day":null,"copy":"2025-01-01T01:00:02+01:00","other":"2025-01-01T00:00:02.321Z"}`)
	check("copy", "day", "mixed", "other", "ts")
	syncRows()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	check("copy", "day", "mixed", "other", "ts")
	// Independently valid, but no unit works for both copies.
	appendRows(`{"ts":"2025-01-01T01:00:01.234567891Z","copy":"2025-01-01T01:00:01.234Z","mixed":4}`)
	check("day", "other", "ts")
	syncRows()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	check("day", "other", "ts")
	archive := filepath.Join(t.TempDir(), "hour")
	if _, err := s.DetachPartition(t.Context(), time.Date(2025, 1, 1, 1, 0, 0, 0, time.UTC), archive); err != nil {
		t.Fatal(err)
	}
	check("copy", "day", "mixed", "other", "ts")
	if _, err := s.AttachPartition(t.Context(), archive); err != nil {
		t.Fatal(err)
	}
	check("day", "other", "ts")
	b := shred.NewBatch(shred.Options{})
	b.Col("day", vec.KindString).AppendBytes(0, []byte("different"))
	b.AppendRows([]int64{time.Date(2025, 1, 1, 2, 0, 0, 0, time.UTC).UnixNano()}, 10)
	if _, err := s.AppendBatch(b, 0); err != nil {
		t.Fatal(err)
	}
	check("other", "ts")
	syncRows()
	check("other", "ts")
}

func TestRemoteTimeFoldsNeedNoPartReads(t *testing.T) {
	t.Parallel()
	var entries []manifest.PartEntry
	for i, doc := range []string{
		`{"ts":"2025-01-01T00:00:01Z","sparse":"2025-01-01T00:00:01Z","bad":"2025-01-01T00:00:01Z"}`,
		`{"ts":"2025-01-01T00:00:02Z","bad":"no"}`,
	} {
		b := shred.NewBatch(shred.Options{TimeField: "ts"})
		if err := b.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
		h, err := memoryBlock(b, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, buildPartEntry(doc, manifest.LocationS3, PartMeta{Run: uint64(i + 1)}, h.Part, h.MetaSize()))
	}
	raw, err := manifest.EncodeRecord(nil, &manifest.DeltaRecord{Add: entries}, true)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := manifest.DecodeRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	table, err := OpenRemoteTable(manifest.Snapshot{Parts: rec.Add}, func(context.Context, manifest.PartEntry) (*part.Part, error) {
		t.Fatal("opened a remote part")
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	snap := table.Snapshot()
	defer snap.Release()
	if got := snap.v.foldedNames(nil); !slices.Equal(got, []string{"sparse", "ts"}) {
		t.Fatal(got)
	}
}
