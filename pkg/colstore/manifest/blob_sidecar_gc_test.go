package manifest

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestLXMFCodecBlobSidecarRoundTrip(t *testing.T) {
	t.Parallel()
	shaPfx := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

	for _, tc := range []struct {
		name     string
		count    int
		compress bool
	}{
		{"row_major_uncompressed", 3, false},
		{"row_major_zstd", 4, true},
		{"columnar_checkpoint_zstd", columnarThreshold + 8, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			parts := make([]PartEntry, tc.count)
			for i := range parts {
				parts[i] = PartEntry{
					PartID:   uint64(i + 1),
					Key:      FormatPartKey("idx/parts/"),
					Location: LocationS3,
					Size:     uint64(4096 + i),
					Run:      1,
					Rows:     1000,
					MinTime:  int64(i * 100),
					MaxTime:  int64(i*100 + 99),
				}
				if i%2 == 0 {
					parts[i].BlobSidecar = &BlobSidecarRef{
						Name:         "idx/parts/shared_sidecar.lxblob",
						Size:         512 << 20,
						SHA256Prefix: shaPfx,
					}
				}
			}
			rec := &DeltaRecord{
				Seq:          1,
				WriterEpoch:  1,
				IsCheckpoint: tc.count >= columnarThreshold,
				Add:          parts,
			}
			enc, err := EncodeRecord(nil, rec, tc.compress)
			if err != nil {
				t.Fatalf("EncodeRecord: %v", err)
			}
			dec, err := DecodeRecord(enc)
			if err != nil {
				t.Fatalf("DecodeRecord: %v", err)
			}
			if len(dec.Add) != len(parts) {
				t.Fatalf("Add len=%d want %d", len(dec.Add), len(parts))
			}
			for i := range parts {
				want := parts[i].BlobSidecar
				got := dec.Add[i].BlobSidecar
				if want == nil {
					if got != nil {
						t.Fatalf("part %d expected nil BlobSidecar, got %+v", i, got)
					}
					continue
				}
				if got == nil || *got != *want {
					t.Fatalf("part %d BlobSidecar = %+v, want %+v", i, got, want)
				}
			}
		})
	}
}

func TestS3ManifestBlobSidecarRefCountedGCAndCrashRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	memStore := objstore.NewMemStore()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	memStore.SetClock(clock)
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	// Inject transient 503 SlowDown on 1 PutIfNoneMatch to verify atomic retry.
	fault := objstore.NewFaultStore(memStore)
	var slowOnce sync.Once
	fault.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if op == objstore.OpPut && bytes.Contains([]byte(key), []byte("/manifest/")) {
			var inject bool
			slowOnce.Do(func() { inject = true })
			if inject {
				return objstore.FaultAction{Err: objstore.ErrThrottled}
			}
		}

		return objstore.FaultAction{}
	})

	store := NewS3Store(S3Options{
		Store:             fault,
		Prefix:            "idx",
		GCGracePeriod:     10 * time.Minute,
		OrphanGracePeriod: 1 * time.Hour,
		Clock:             clock,
	})
	if _, err := store.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	sidecarKey := "idx/parts/shared.lxblob"
	orphanSidecar := "idx/parts/crashed_orphan.lxblob"
	partAKey := "idx/parts/partA.part"
	partBKey := "idx/parts/partB.part"
	for _, k := range []string{sidecarKey, orphanSidecar, partAKey, partBKey} {
		if _, err := memStore.Put(ctx, k, bytes.NewReader([]byte("payload-"+k)), objstore.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	// Commit two parts referencing the SAME immutable .lxblob sidecar (compaction passthrough).
	shaPfx := [16]byte{0xAA, 0xBB}
	scRef := &BlobSidecarRef{Name: sidecarKey, Size: 100, SHA256Prefix: shaPfx}
	_, err := store.Commit(ctx, CommitDelta{
		Add: []PartEntry{
			{PartID: 1, Key: partAKey, Location: LocationS3, Size: 64, BlobSidecar: scRef},
			{PartID: 2, Key: partBKey, Location: LocationS3, Size: 64, BlobSidecar: scRef},
		},
	})
	if err != nil {
		t.Fatalf("Commit add A+B (with 503 SlowDown retry): %v", err)
	}

	// Crash recovery orphan sweep: orphanSidecar must be deleted, shared sidecar must survive!
	advance(2 * time.Hour)
	orphansDeleted, err := store.SweepOrphans(ctx)
	if err != nil {
		t.Fatalf("SweepOrphans: %v", err)
	}
	if orphansDeleted != 1 {
		t.Fatalf("SweepOrphans deleted=%d, want 1", orphansDeleted)
	}
	if _, err := memStore.Head(ctx, orphanSidecar); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected orphan sidecar deleted, Head err=%v", err)
	}
	if _, err := memStore.Head(ctx, sidecarKey); err != nil {
		t.Fatalf("referenced shared sidecar was deleted prematurely: %v", err)
	}

	// Retire partA only: sidecar refcount drops 2 -> 1, so sidecar MUST NOT enter pendingGC.
	_, err = store.Commit(ctx, CommitDelta{
		Remove: []RetiredEntry{
			{Key: partAKey, Location: LocationS3, Size: 64, RetiredAtMs: clock().UnixMilli(), RetiredAtSeq: 2},
		},
	})
	if err != nil {
		t.Fatalf("Commit remove partA: %v", err)
	}
	advance(30 * time.Minute)
	purged, err := store.SweepGC(ctx)
	if err != nil {
		t.Fatalf("SweepGC after removing partA: %v", err)
	}
	if purged != 1 {
		t.Fatalf("SweepGC purged=%d want 1 (only partA)", purged)
	}
	if _, err := memStore.Head(ctx, sidecarKey); err != nil {
		t.Fatalf("shared sidecar still referenced by partB must survive GC: %v", err)
	}

	// Retire partB (last referencing part): sidecar refcount drops 1 -> 0 and enters pendingGC!
	_, err = store.Commit(ctx, CommitDelta{
		Remove: []RetiredEntry{
			{Key: partBKey, Location: LocationS3, Size: 64, RetiredAtMs: clock().UnixMilli(), RetiredAtSeq: 4},
		},
	})
	if err != nil {
		t.Fatalf("Commit remove partB: %v", err)
	}
	advance(30 * time.Minute)
	purged, err = store.SweepGC(ctx)
	if err != nil {
		t.Fatalf("SweepGC after removing partB: %v", err)
	}
	if purged != 2 {
		t.Fatalf("SweepGC purged=%d want 2 (partB + shared.lxblob)", purged)
	}
	if _, err := memStore.Head(ctx, sidecarKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected shared sidecar deleted after last ref retired, Head err=%v", err)
	}
}
