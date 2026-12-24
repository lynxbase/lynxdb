package colstore

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestOpenRemoteTableZeroPartGetsAndLazyOpen(t *testing.T) {
	t.Parallel()
	const numParts = 4000
	parts := make([]manifest.PartEntry, numParts)
	for i := range numParts {
		parts[i] = manifest.PartEntry{
			PartID:    uint64(i + 1),
			Key:       fmt.Sprintf("parts/%s.part", manifest.NewULIDAt(1735000000000+uint64(i))),
			ETag:      fmt.Sprintf("etag-%d", i),
			Location:  manifest.LocationS3,
			Size:      1 << 20,
			Run:       uint64(i + 1),
			Tier:      1,
			Partition: int64(i / 100),
			Rows:      10000,
			RawBytes:  4 << 20,
			MinTime:   int64(i) * 1000,
			MaxTime:   int64(i+1) * 1000,
			Tail: manifest.TailHint{
				FooterOff: 900000,
				FooterLen: 16384,
				DirsOff:   850000,
				DirsLen:   50000,
			},
		}
	}
	snap := manifest.Snapshot{
		Seq:         100,
		WriterEpoch: 3,
		NextRunID:   numParts + 1,
		Parts:       parts,
	}

	var openCalls atomic.Int64
	tbl, err := OpenRemoteTable(snap, func(_ context.Context, _ manifest.PartEntry) (*part.Part, error) {
		openCalls.Add(1)

		return nil, part.ErrCorrupt
	})
	if err != nil {
		t.Fatalf("OpenRemoteTable: %v", err)
	}
	defer tbl.Close()

	// Zero .part GETs at cold boot.
	if openCalls.Load() != 0 {
		t.Fatalf("OpenRemoteTable triggered %d part opens, want 0", openCalls.Load())
	}

	s := tbl.Snapshot()
	defer s.Release()
	if len(s.Parts()) != numParts {
		t.Fatalf("Table has %d handles, want %d", len(s.Parts()), numParts)
	}
	h := s.Parts()[1234]
	if h.IsOpen() {
		t.Fatal("cold handle unexpectedly marked open")
	}
	minT, maxT := h.MetaTimeBounds()
	if h.MetaRows() != 10000 || h.MetaSize() != 1<<20 || minT != 1234000 || maxT != 1235000 {
		t.Fatalf("unexpected lazy metadata: rows=%d size=%d time=[%d,%d]", h.MetaRows(), h.MetaSize(), minT, maxT)
	}
	if _, err := h.EnsureOpen(context.Background()); !errors.Is(err, part.ErrCorrupt) {
		t.Fatalf("EnsureOpen = %v, want ErrCorrupt", err)
	}
	if openCalls.Load() != 1 {
		t.Fatalf("EnsureOpen called opener %d times, want 1", openCalls.Load())
	}
}

func TestDirAndStoreFenceOnHigherEpoch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()
	prefix := "indexes/01JSTOREFENCE0000000000000"

	mA := manifest.NewS3Store(manifest.S3Options{Store: ms, Prefix: prefix})
	if _, err := mA.Open(ctx); err != nil {
		t.Fatalf("mA Open: %v", err)
	}
	defer mA.Close()

	s, err := OpenStore(t.TempDir(), StoreOptions{FlushInterval: -1, MergeFanIn: -1})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer s.Close()
	s.dir.SetManifestStore(mA)

	// Writer B opens on the same S3 prefix, fencing Writer A's epoch.
	mB := manifest.NewS3Store(manifest.S3Options{Store: ms, Prefix: prefix})
	if _, err := mB.Open(ctx); err != nil {
		t.Fatalf("mB Open: %v", err)
	}
	defer mB.Close()

	// Next commit through Store/Dir hits ErrFenced and transitions Store into fenced state.
	pf := writePartFile(t, s.dir, 0, 10, "fenced")
	if _, err := s.dir.Commit([]*PartFile{pf}, nil); !errors.Is(err, manifest.ErrFenced) {
		t.Fatalf("fenced Commit = %v, want manifest.ErrFenced", err)
	}
	if !s.Fenced() || !s.dir.Fenced() {
		t.Fatalf("Fenced state: store=%v dir=%v, want both true", s.Fenced(), s.dir.Fenced())
	}
}
