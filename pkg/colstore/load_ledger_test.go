package colstore

import (
	"errors"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

func TestStoreLoadWithLedgerPersistenceRewriteAndPrune(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenStore(dir, StoreOptions{LedgerRetention: 30 * 24 * time.Hour})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}

	now := time.Now().UTC().UnixNano()
	entry1 := manifest.LoadLedgerEntry{
		URI:             "s3://bucket/part_000.parquet",
		ETag:            "etag-1",
		Size:            41_000_000_000,
		RGStart:         0,
		RGEnd:           15,
		CommittedUnixNS: now - int64(48*time.Hour),
	}
	err = s.LoadWithLedger(t.Context(), 0, 2, &entry1, func(l *Loader) error {
		b := l.Batch()
		b.AddNDJSON([]byte(`{"_time":1700000000000000000,"msg":"hello"}`+"\n"), l.At, shred.Intake{}, nil)
		entry1.Rows = uint64(b.Rows)
		return l.Put(b)
	})
	if err != nil {
		t.Fatalf("LoadWithLedger entry1: %v", err)
	}

	// Failed load must commit neither rows nor ledger entry.
	badEntry := manifest.LoadLedgerEntry{
		URI:     "s3://bucket/part_bad.parquet",
		ETag:    "etag-bad",
		Size:    1234,
		RGStart: manifest.WholeFileRG,
		RGEnd:   manifest.WholeFileRG,
	}
	sentinel := errors.New("injected load error")
	err = s.LoadWithLedger(t.Context(), 0, 2, &badEntry, func(l *Loader) error {
		b := l.Batch()
		b.AddNDJSON([]byte(`{"_time":1700000001000000000,"msg":"uncommitted"}`+"\n"), l.At, shred.Intake{}, nil)
		if perr := l.Put(b); perr != nil {
			return perr
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}

	// Zero-row (all expired) load with a ledger entry should still persist the ledger entry.
	entry2 := manifest.LoadLedgerEntry{
		URI:             "s3://bucket/part_empty.parquet",
		ETag:            "etag-2",
		Size:            512,
		RGStart:         manifest.WholeFileRG,
		RGEnd:           manifest.WholeFileRG,
		Rows:            0,
		Expired:         10,
		CommittedUnixNS: now,
	}
	if err := s.LoadWithLedger(t.Context(), 0, 1, &entry2, func(l *Loader) error { return nil }); err != nil {
		t.Fatalf("LoadWithLedger empty entry2: %v", err)
	}

	// Trigger manifest checkpoint rewrite and verify both ledger entries survive.
	s.dir.mu.Lock()
	if err := s.dir.rewrite(); err != nil {
		s.dir.mu.Unlock()
		t.Fatalf("rewrite: %v", err)
	}
	s.dir.mu.Unlock()

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Re-open store and verify ledger and row count.
	s2, err := OpenStore(dir, StoreOptions{LedgerRetention: 30 * 24 * time.Hour})
	if err != nil {
		t.Fatalf("re-OpenStore: %v", err)
	}
	defer s2.Close()

	entries := s2.LoadedEntries()
	if len(entries) != 2 {
		t.Fatalf("LoadedEntries len = %d, want 2: %+v", len(entries), entries)
	}
	if entries[0].URI != entry1.URI || entries[0].RGStart != 0 || entries[0].RGEnd != 15 || entries[0].Rows != 1 {
		t.Fatalf("entry[0] mismatch: %+v", entries[0])
	}
	if entries[1].URI != entry2.URI || !entries[1].IsWholeFile() || entries[1].Expired != 10 {
		t.Fatalf("entry[1] mismatch: %+v", entries[1])
	}

	// Prune entries older than 24h -> removes entry1, keeps entry2 across restart.
	pruned, err := s2.PruneLoadLedger(24 * time.Hour)
	if err != nil {
		t.Fatalf("PruneLoadLedger: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("pruned = %d, want 1", pruned)
	}
	if err := s2.Close(); err != nil {
		t.Fatalf("Close s2: %v", err)
	}

	s3, err := OpenStore(dir, StoreOptions{})
	if err != nil {
		t.Fatalf("OpenStore s3: %v", err)
	}
	defer s3.Close()
	remaining := s3.LoadedEntries()
	if len(remaining) != 1 || remaining[0].URI != entry2.URI {
		t.Fatalf("remaining after prune + restart = %+v, want only entry2", remaining)
	}
}
