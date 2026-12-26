package manifest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestS3StoreLifecycleCheckpointingAndColdBootBudget(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()
	fs := objstore.NewFaultStore(ms)

	now := time.Unix(1735000000, 0).UTC()
	var nowUnix atomic.Int64
	nowUnix.Store(now.UnixNano())
	clock := func() time.Time { return time.Unix(0, nowUnix.Load()).UTC() }
	ms.SetClock(clock)

	writer := NewS3Store(S3Options{
		Store:              fs,
		Prefix:             "indexes/01JTESTINDEX00000000000000",
		CheckpointInterval: 4,
		GCGracePeriod:      time.Hour,
		Clock:              clock,
	})
	snap, err := writer.Open(ctx)
	if err != nil {
		t.Fatalf("Open empty writer: %v", err)
	}
	// Open committed IsFenceOnly at seq=1 with epoch=1.
	if snap.Seq != 1 || snap.WriterEpoch != 1 {
		t.Fatalf("Open empty = %+v, want seq=1 epoch=1", snap)
	}

	// Commit 8 deltas (triggering Zstd checkpoints at seq=4 and seq=8).
	for i := range 8 {
		p := makeTestPartEntry(i)
		p.Location = LocationS3
		p.Key = "indexes/01JTESTINDEX00000000000000/" + p.Key
		seq, cerr := writer.Commit(ctx, CommitDelta{
			Add:             []PartEntry{p},
			WALWatermarkSeq: uint64(i + 1),
			NextRunID:       uint64(i + 2),
		})
		if cerr != nil {
			t.Fatalf("Commit %d: %v", i, cerr)
		}
		if seq != uint64(i+2) {
			t.Fatalf("seq = %d, want %d", seq, i+2)
		}
	}
	// Write final checkpoint at head seq=9 so cold boot reads 1 checkpoint + 0 deltas.
	if _, err := writer.WriteCheckpoint(ctx); err != nil {
		t.Fatalf("WriteCheckpoint: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	// Measure S3 metadata requests on a cold stateless reader DiscoverHead.
	getsBefore, putsBefore, headsBefore, listsBefore, deletesBefore := fs.Counts()
	reader := NewS3Store(S3Options{
		Store:    fs,
		Prefix:   "indexes/01JTESTINDEX00000000000000",
		ReadOnly: true,
	})
	coldSnap, err := reader.Open(ctx)
	if err != nil {
		t.Fatalf("cold reader Open: %v", err)
	}
	defer reader.Close()
	getsAfter, putsAfter, headsAfter, listsAfter, deletesAfter := fs.Counts()

	totalMetaReqs := (getsAfter - getsBefore) + (headsAfter - headsBefore) + (listsAfter - listsBefore)
	if totalMetaReqs > 6 {
		t.Fatalf("cold boot issued %d metadata requests (gets=%d heads=%d lists=%d), want <= 6",
			totalMetaReqs, getsAfter-getsBefore, headsAfter-headsBefore, listsAfter-listsBefore)
	}
	if putsAfter != putsBefore || deletesAfter != deletesBefore {
		t.Fatalf("cold read-only boot issued mutating calls: puts=%d deletes=%d",
			putsAfter-putsBefore, deletesAfter-deletesBefore)
	}
	if coldSnap.Seq != 9 || len(coldSnap.Parts) != 8 || coldSnap.WALWatermarkSeq != 8 {
		t.Fatalf("coldSnap = %+v, want seq=9 parts=8 wal=8", coldSnap)
	}
	if _, err := reader.Commit(ctx, CommitDelta{}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only Commit: got %v, want ErrReadOnly", err)
	}
}

func TestS3StoreBoundaryFirstGCAndOrphanSweep(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()

	curTime := time.Unix(1735000000, 0).UTC()
	var curNano atomic.Int64
	curNano.Store(curTime.UnixNano())
	clock := func() time.Time { return time.Unix(0, curNano.Load()).UTC() }
	ms.SetClock(clock)

	prefix := "indexes/01JGCTEST00000000000000000"
	partKey := prefix + "/parts/01JPART0000000000000000001.part"
	orphanKey := prefix + "/parts/01JORPHAN00000000000000001.part"
	if _, err := ms.Put(ctx, partKey, bytes.NewReader([]byte("part-data")), objstore.PutOptions{}); err != nil {
		t.Fatalf("Put part: %v", err)
	}
	if _, err := ms.Put(ctx, orphanKey, bytes.NewReader([]byte("orphan-data")), objstore.PutOptions{}); err != nil {
		t.Fatalf("Put orphan: %v", err)
	}

	w := NewS3Store(S3Options{
		Store:             ms,
		Prefix:            prefix,
		GCGracePeriod:     15 * time.Minute,
		OrphanGracePeriod: 24 * time.Hour,
		Clock:             clock,
	})
	if _, err := w.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	// Add then retire partKey.
	if _, err := w.Commit(ctx, CommitDelta{
		Add: []PartEntry{{PartID: 1, Key: partKey, Location: LocationS3, Size: 9}},
	}); err != nil {
		t.Fatalf("Commit add: %v", err)
	}
	retireSeq, err := w.Commit(ctx, CommitDelta{
		Remove: []RetiredEntry{{
			Key:          partKey,
			Location:     LocationS3,
			Size:         9,
			RetiredAtMs:  clock().UnixMilli(),
			RetiredAtSeq: 3,
		}},
	})
	if err != nil {
		t.Fatalf("Commit remove: %v", err)
	}

	// Before grace period elapses, SweepGC deletes nothing.
	if n, err := w.SweepGC(ctx); err != nil || n != 0 {
		t.Fatalf("early SweepGC = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := ms.Head(ctx, partKey); err != nil {
		t.Fatalf("part deleted before grace period: %v", err)
	}

	// Advance clock past GCGracePeriod; SweepGC must commit GCWatermarkSeq then DeleteBatch.
	curNano.Store(curTime.Add(20 * time.Minute).UnixNano())
	n, err := w.SweepGC(ctx)
	if err != nil || n != 1 {
		t.Fatalf("SweepGC = (%d, %v), want (1, nil)", n, err)
	}
	if _, err := ms.Head(ctx, partKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("part still exists after SweepGC: %v", err)
	}

	// Verify boundary-first manifest record recorded GCWatermarkSeq and purged_gc.
	snap, _, err := w.DiscoverHead(ctx)
	if err != nil {
		t.Fatalf("DiscoverHead after GC: %v", err)
	}
	if snap.GCWatermarkSeq < retireSeq || len(snap.PendingGC) != 0 {
		t.Fatalf("unexpected GC state in manifest: gcWatermark=%d pending=%d", snap.GCWatermarkSeq, len(snap.PendingGC))
	}

	// Orphan sweep does not delete before OrphanGracePeriod (24h).
	if deleted, err := w.SweepOrphans(ctx); err != nil || deleted != 0 {
		t.Fatalf("early SweepOrphans = (%d, %v), want (0, nil)", deleted, err)
	}
	curNano.Store(curTime.Add(25 * time.Hour).UnixNano())
	if deleted, err := w.SweepOrphans(ctx); err != nil || deleted != 1 {
		t.Fatalf("SweepOrphans = (%d, %v), want (1, nil)", deleted, err)
	}
	if _, err := ms.Head(ctx, orphanKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("orphan still exists after SweepOrphans: %v", err)
	}
}

func TestValidateGCGracePeriod(t *testing.T) {
	t.Parallel()
	if err := ValidateGCGracePeriod(5*time.Minute, time.Minute, 10*time.Second); err == nil {
		t.Fatal("accepted gc_grace_period < 10m")
	}
	if err := ValidateGCGracePeriod(10*time.Minute, 10*time.Minute, time.Minute); err == nil {
		t.Fatal("accepted gc_grace_period < query.timeout + 2*poll")
	}
	if err := ValidateGCGracePeriod(time.Hour, 5*time.Minute, 10*time.Second); err != nil {
		t.Fatalf("rejected valid gc_grace_period: %v", err)
	}
}

func TestS3CatalogULIDNameReuseIsolationAndCheckpoints(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()

	cat := NewS3Catalog(S3CatalogOptions{
		Store:              ms,
		CheckpointInterval: 3,
	})
	if entries, err := cat.Open(ctx); err != nil || len(entries) != 0 {
		t.Fatalf("Open empty catalog: (%v, %v)", entries, err)
	}

	e1, created, err := cat.CreateIndex(ctx, "logs", json.RawMessage(`{"partition":"1h"}`))
	if err != nil || !created || !IsValidULID(e1.IndexID) {
		t.Fatalf("CreateIndex logs: (%+v, %v, %v)", e1, created, err)
	}
	// Verify settings.json exists at indexes/<index_id>/settings.json.
	if _, err := ms.Head(ctx, cat.IndexSettingsKey(e1.IndexID)); err != nil {
		t.Fatalf("Head settings.json: %v", err)
	}

	if _, err := cat.UpdateIndexSettings(ctx, "logs", json.RawMessage(`{"partition":"1h","retention":"24h"}`)); err != nil {
		t.Fatalf("UpdateIndexSettings: %v", err)
	}
	if _, deleted, err := cat.DeleteIndex(ctx, "logs"); err != nil || !deleted {
		t.Fatalf("DeleteIndex: (%v, %v)", deleted, err)
	}

	// Recreating "logs" must allocate a brand-new ULID index_id.
	e2, created, err := cat.CreateIndex(ctx, "logs", json.RawMessage(`{"partition":"24h"}`))
	if err != nil || !created || !IsValidULID(e2.IndexID) || e2.IndexID == e1.IndexID {
		t.Fatalf("recreated logs ULID collision: e1=%s e2=%s err=%v", e1.IndexID, e2.IndexID, err)
	}
	if err := cat.Close(); err != nil {
		t.Fatalf("Close catalog: %v", err)
	}

	// Reopen read-only catalog and confirm checkpoint + active/deleted entries survive.
	catRO := NewS3Catalog(S3CatalogOptions{Store: ms, ReadOnly: true})
	entries, err := catRO.Open(ctx)
	if err != nil {
		t.Fatalf("reopen RO catalog: %v", err)
	}
	defer catRO.Close()
	if len(entries) != 1 || entries[0].IndexID != e2.IndexID {
		t.Fatalf("reopened active entries = %+v, want [%s]", entries, e2.IndexID)
	}
	if del := catRO.Deleted(); len(del) != 1 || del[0].IndexID != e1.IndexID {
		t.Fatalf("reopened deleted entries = %+v, want [%s]", del, e1.IndexID)
	}
}

func TestS3StoreZeroGoroutineLeaks(t *testing.T) {
	ctx := context.Background()
	ms := objstore.NewMemStore()

	base := runtime.NumGoroutine()
	lease := NewLeaseManager(LeaseOptions{
		Store:           ms,
		TTL:             time.Second,
		RefreshInterval: 20 * time.Millisecond,
	})
	w := NewS3Store(S3Options{
		Store:               ms,
		Prefix:              "indexes/01JLEAKTEST000000000000000",
		Lease:               lease,
		GCSweepInterval:     20 * time.Millisecond,
		OrphanSweepInterval: 50 * time.Millisecond,
		StartBackgroundGC:   true,
	})
	if _, err := w.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	time.Sleep(60 * time.Millisecond)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > base+2 {
		t.Fatalf("goroutine leak: before=%d after=%d", base, after)
	}
}

func TestImpactSidecarLifecycle(t *testing.T) {
	ctx := t.Context()
	ms := objstore.NewMemStore()
	now := time.Unix(1735000000, 0).UTC()
	clock := func() time.Time { return now }
	ms.SetClock(clock)
	prefix := "indexes/impact"
	key := FormatPartKey(prefix + "/parts/")
	for _, k := range []string{key, ImpactKey(key)} {
		if _, err := ms.Put(ctx, k, bytes.NewReader([]byte("data")), objstore.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	w := NewS3Store(S3Options{Store: ms, Prefix: prefix, GCGracePeriod: 15 * time.Minute, OrphanGracePeriod: 24 * time.Hour, Clock: clock})
	if _, err := w.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, err := w.Commit(ctx, CommitDelta{Add: []PartEntry{{Key: key, Location: LocationS3, Size: 4, Impacts: &ImpactRef{Size: 4, Tail: 4, ETag: "x"}}}}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(25 * time.Hour)
	if n, err := w.SweepOrphans(ctx); err != nil || n != 0 {
		t.Fatalf("swept live objects: %d %v", n, err)
	}
	if _, err := w.Commit(ctx, CommitDelta{Remove: []RetiredEntry{{Key: key, Location: LocationS3, RetiredAtMs: now.UnixMilli(), RetiredAtSeq: 3}}}); err != nil {
		t.Fatal(err)
	}
	snap, _, err := w.DiscoverHead(ctx)
	if err != nil || len(snap.PendingGC) != 2 {
		t.Fatalf("retired objects: %v %v", snap.PendingGC, err)
	}
	if n, err := w.SweepGC(ctx); err != nil || n != 0 {
		t.Fatalf("early deletion: %d %v", n, err)
	}
	now = now.Add(time.Hour)
	if n, err := w.SweepGC(ctx); err != nil || n != 2 {
		t.Fatalf("retired objects deleted: %d %v", n, err)
	}
}
