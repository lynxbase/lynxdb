package manifest

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestLoadLedgerEncodeDecodeRoundTrip(t *testing.T) {
	now := time.Now().UTC().UnixNano()
	want := []LoadLedgerEntry{
		{
			URI:             "s3://bucket/prefix/part_000.parquet",
			ETag:            "d41d8cd98f00b204e9800998ecf8427e-10",
			Size:            41_020_000_000,
			RGStart:         0,
			RGEnd:           15,
			Rows:            100_000_000,
			Expired:         42,
			CommittedUnixNS: now,
		},
		{
			URI:             "file:///data/app.ndjson.zst",
			ETag:            "local:1234:5678:9abc",
			Size:            1024 * 1024,
			RGStart:         WholeFileRG,
			RGEnd:           WholeFileRG,
			Rows:            5000,
			Expired:         0,
			CommittedUnixNS: now + 1000,
		},
	}

	ext := EncodeLoadLedgerEntries(want)
	if ext.Tag != ExtTagLoadLedgerEntry {
		t.Fatalf("tag = %d, want %d", ext.Tag, ExtTagLoadLedgerEntry)
	}

	// Round-trip through full LXMF v1 record encoding + decoding.
	rec := DeltaRecord{
		Seq:           1,
		WriterEpoch:   1,
		WriterID:      NewUUIDv7(),
		CommitNonce:   NewUUIDv7(),
		CommittedAtMs: time.Now().UTC().UnixMilli(),
		NextRunID:     2,
		Extensions:    []Extension{ext},
	}
	wire, err := EncodeRecord(nil, &rec, false)
	if err != nil {
		t.Fatalf("EncodeRecord: %v", err)
	}
	decodedRec, err := DecodeRecord(wire)
	if err != nil {
		t.Fatalf("DecodeRecord: %v", err)
	}
	got, err := DecodeLoadLedgerEntries(decodedRec.Extensions)
	if err != nil {
		t.Fatalf("DecodeLoadLedgerEntries: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip mismatch:\ngot  %+v\nwant %+v", got, want)
	}
}

func TestLoadLedgerDecodeCorrupt(t *testing.T) {
	ext := EncodeLoadLedgerEntry(LoadLedgerEntry{
		URI:             "s3://b/k.parquet",
		ETag:            "e1",
		Size:            100,
		RGStart:         0,
		RGEnd:           1,
		Rows:            10,
		CommittedUnixNS: 12345,
	})
	for cut := 1; cut < len(ext.Value); cut++ {
		_, err := DecodeLoadLedgerEntries([]Extension{{Tag: ExtTagLoadLedgerEntry, Value: ext.Value[:cut]}})
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("cut=%d: expected ErrCorrupt, got %v", cut, err)
		}
	}
	// Trailing byte should also fail.
	extra := append(append([]byte(nil), ext.Value...), 0x00)
	if _, err := DecodeLoadLedgerEntries([]Extension{{Tag: ExtTagLoadLedgerEntry, Value: extra}}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing byte: expected ErrCorrupt, got %v", err)
	}
}

func TestLoadLedgerPruneAndLocalStoreRewrite(t *testing.T) {
	dir := t.TempDir()
	st := NewLocalStore(LocalOptions{Dir: dir, RewriteAfter: 2})
	if _, err := st.Open(t.Context()); err != nil {
		t.Fatalf("Open: %v", err)
	}

	now := time.Now().UTC().UnixNano()
	e1 := LoadLedgerEntry{URI: "s3://b/1.parquet", ETag: "e1", Size: 10, RGStart: WholeFileRG, RGEnd: WholeFileRG, Rows: 5, CommittedUnixNS: now - int64(48*time.Hour)}
	e2 := LoadLedgerEntry{URI: "s3://b/2.parquet", ETag: "e2", Size: 20, RGStart: 0, RGEnd: 15, Rows: 9, CommittedUnixNS: now}

	for _, e := range []LoadLedgerEntry{e1, e2, e2} {
		if _, err := st.Commit(t.Context(), CommitDelta{
			Extensions: []Extension{EncodeLoadLedgerEntry(e)},
		}); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Re-open after checkpoint rewrite and verify entries survived deduplicated.
	st2 := NewLocalStore(LocalOptions{Dir: dir})
	snap, err := st2.Open(t.Context())
	if err != nil {
		t.Fatalf("re-Open: %v", err)
	}
	defer st2.Close()

	got, err := DecodeLoadLedgerEntries(snap.Extensions)
	if err != nil {
		t.Fatalf("DecodeLoadLedgerEntries: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2 (%+v)", len(got), got)
	}

	kept, removed := PruneLoadLedgerEntries(got, now-int64(24*time.Hour))
	if removed != 1 || len(kept) != 1 || kept[0].URI != e2.URI {
		t.Fatalf("prune = (%+v, %d), want only e2", kept, removed)
	}
}
