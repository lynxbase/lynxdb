package tier_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

func newHybridStoreForTierTest(t *testing.T, obj objstore.Store, l1 *cache.L1Cache, l2 *cache.NVMeCache) *colstore.Store {
	t.Helper()
	s3m := manifest.NewS3Store(manifest.S3Options{
		Store:  obj,
		Prefix: "indexes/t1",
	})
	s, err := colstore.OpenStore(t.TempDir(), colstore.StoreOptions{
		Mode:          colstore.StorageModeHybrid,
		StoreID:       "logs",
		TimeField:     "_time",
		Partition:     24 * time.Hour,
		FlushInterval: -1,
		MergeFanIn:    -1,
		ObjStore:      obj,
		ObjPrefix:     "indexes/t1",
		S3Manifest:    s3m,
		OpenRemoteSource: func(entry manifest.PartEntry) part.PartSource {
			return cache.NewTieredReader(obj, l1, l2, objstore.ObjectMeta{
				Key:  entry.Key,
				Size: int64(entry.Size),
				ETag: entry.ETag,
			})
		},
		WarmCache: func(ctx context.Context, meta objstore.ObjectMeta, localPath string) {
			cache.AdmitLocalFile(ctx, l1, l2, meta, localPath, nil)
		},
	})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func ingestPartition(t *testing.T, s *colstore.Store, start time.Time, count int) {
	t.Helper()
	var buf []byte
	for i := range count {
		ts := start.Add(time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano)
		buf = fmt.Appendf(buf, `{"_time":%q,"seq":%d,"msg":"row-%d"}`+"\n", ts, i, i)
	}
	if _, err := s.Append(buf); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func TestS3TierManager_AgeCapacityAndEmergencyOffload(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mem := objstore.NewMemStore()
	fault := objstore.NewFaultStore(mem)
	s := newHybridStoreForTierTest(t, fault, nil, nil)

	base := time.Now().UTC().Truncate(24 * time.Hour)
	day1 := base.Add(-4 * 24 * time.Hour)
	day2 := base.Add(-3 * 24 * time.Hour)
	day3 := base.Add(-2 * 24 * time.Hour)
	day4 := base
	ingestPartition(t, s, day1, 200)
	ingestPartition(t, s, day2, 200)
	ingestPartition(t, s, day3, 200)
	ingestPartition(t, s, day4, 200)

	// Immediately after ingest (within closedQuiet, Tier==0), normal age offload waits.
	earlyNow := time.Now().UTC()
	mgrEarly := tier.NewS3TierManager(tier.S3TierConfig{
		Provider: staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		Policy:   tier.S3OffloadPolicy{ColdAfter: 48 * time.Hour},
		Clock:    func() time.Time { return earlyNow },
	})
	if earlyMoved, err := mgrEarly.RunOnce(ctx); err != nil || len(earlyMoved) != 0 {
		t.Fatalf("expected 0 moved before closedQuiet, got moved=%+v err=%v", earlyMoved, err)
	}

	// Clock is past closedQuiet while day4 is still open (day4.End == base+24h).
	now := time.Now().UTC().Add(time.Minute)

	// 1. Age offload: cold_after=72h should offload only day1 (End=base-3d <= now-72h).
	mgrAge := tier.NewS3TierManager(tier.S3TierConfig{
		Provider: staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		Policy: tier.S3OffloadPolicy{
			ColdAfter: 72 * time.Hour,
		},
		Clock: func() time.Time { return now },
	})
	moved, err := mgrAge.RunOnce(ctx)
	if err != nil {
		t.Fatalf("age RunOnce: %v", err)
	}
	if len(moved) != 1 || !moved[0].Stats.Start.Equal(day1) || moved[0].Reason != "age" {
		t.Fatalf("age moved = %+v, want [day1 age]", moved)
	}

	// 2. Capacity offload: set hot_max_bytes so day2 must offload to bring
	// remaining hot bytes under hot_max_bytes * (1 - move_factor).
	parts := s.StoredPartitions()
	day2Bytes := parts[1].LocalHotBytes
	day3Bytes := parts[2].LocalHotBytes
	day4Bytes := parts[3].LocalHotBytes
	// highWater = (day3 + day4) + 1 => day2 gets offloaded, day3 stays hot!
	hotMax := int64(float64(day3Bytes+day4Bytes+1) / 0.8)
	mgrCap := tier.NewS3TierManager(tier.S3TierConfig{
		Provider: staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		Policy: tier.S3OffloadPolicy{
			HotMaxBytes: hotMax,
			MoveFactor:  0.2,
		},
		Clock: func() time.Time { return now },
	})
	moved, err = mgrCap.RunOnce(ctx)
	if err != nil {
		t.Fatalf("capacity RunOnce: %v", err)
	}
	if len(moved) != 1 || !moved[0].Stats.Start.Equal(day2) || moved[0].Reason != "hot_max_bytes" {
		t.Fatalf("capacity moved = %+v, want [day2 hot_max_bytes] (day2Bytes=%d)", moved, day2Bytes)
	}

	// 3. Emergency low-space offload: hotLowSpace=true must immediately offload
	// closed day3 (while leaving open day4 untouched!) and increment EmergencyOffloads.
	var lowSpace atomic.Bool
	lowSpace.Store(true)
	var freedCalled atomic.Bool
	mgrEmerg := tier.NewS3TierManager(tier.S3TierConfig{
		Provider:    staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		HotLowSpace: lowSpace.Load,
		OnSpaceFreed: func() {
			freedCalled.Store(true)
			lowSpace.Store(false)
		},
		Clock: func() time.Time { return now },
	})
	moved, err = mgrEmerg.RunOnce(ctx)
	if err != nil {
		t.Fatalf("emergency RunOnce: %v", err)
	}
	if len(moved) != 1 || !moved[0].Stats.Start.Equal(day3) || moved[0].Reason != "low_space" {
		t.Fatalf("emergency moved = %+v, want [day3 low_space]", moved)
	}
	if mgrEmerg.EmergencyOffloads() != 1 || !freedCalled.Load() {
		t.Fatalf("emergencyOffloads=%d freedCalled=%v", mgrEmerg.EmergencyOffloads(), freedCalled.Load())
	}

	// Verify day1..day3 are on S3 and day4 stays hot.
	final := s.StoredPartitions()
	for i := range 3 {
		if final[i].Tier != "s3" || final[i].LocalHotBytes != 0 || final[i].S3Bytes == 0 {
			t.Fatalf("partition[%d] = %+v, want s3", i, final[i])
		}
	}
	if final[3].Tier != "hot" || final[3].LocalHotBytes == 0 || final[3].S3Bytes != 0 {
		t.Fatalf("partition[3] (open) = %+v, want hot", final[3])
	}
}

func TestS3TierManager_PausesOnS3Outage(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mem := objstore.NewMemStore()
	fault := objstore.NewFaultStore(mem)
	s := newHybridStoreForTierTest(t, fault, nil, nil)

	day1 := time.Now().UTC().Truncate(24 * time.Hour).Add(-48 * time.Hour)
	ingestPartition(t, s, day1, 100)

	fault.SetHook(func(_ objstore.Op, _ string, _ int64) objstore.FaultAction {
		return objstore.FaultAction{Err: errors.New("s3 outage")}
	})

	mgr := tier.NewS3TierManager(tier.S3TierConfig{
		Provider: staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		Policy:   tier.S3OffloadPolicy{ColdAfter: time.Hour},
		Clock:    func() time.Time { return time.Now().UTC().Add(time.Minute) },
	})
	moved, err := mgr.RunOnce(ctx)
	if err == nil || len(moved) != 0 {
		t.Fatalf("expected error and 0 moved during S3 outage, got moved=%+v err=%v", moved, err)
	}
	// Partition must remain safely on local hot volume.
	parts := s.StoredPartitions()
	if len(parts) != 1 || parts[0].Tier != "hot" {
		t.Fatalf("partition after failed offload = %+v, want hot", parts)
	}
}

func TestHybridRestartReservesOffloadedS3PartIDs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	dir := t.TempDir()
	mem := objstore.NewMemStore()
	openHybrid := func() *colstore.Store {
		t.Helper()
		s3m := manifest.NewS3Store(manifest.S3Options{Store: mem, Prefix: "indexes/t1"})
		s, err := colstore.OpenStore(dir, colstore.StoreOptions{
			Mode:          colstore.StorageModeHybrid,
			StoreID:       "logs",
			TimeField:     "_time",
			Partition:     24 * time.Hour,
			FlushInterval: -1,
			MergeFanIn:    -1,
			ObjStore:      mem,
			ObjPrefix:     "indexes/t1",
			S3Manifest:    s3m,
			OpenRemoteSource: func(entry manifest.PartEntry) part.PartSource {
				return cache.NewTieredReader(mem, nil, nil, objstore.ObjectMeta{
					Key:  entry.Key,
					Size: int64(entry.Size),
					ETag: entry.ETag,
				})
			},
		})
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		return s
	}

	base := time.Now().UTC().Truncate(24 * time.Hour)
	day1 := base.Add(-48 * time.Hour)
	day2 := base.Add(-24 * time.Hour)

	s := openHybrid()
	// Flush day2 before day1 so the offloaded S3 part owns the highest PartID.
	ingestPartition(t, s, day2, 40)
	ingestPartition(t, s, day1, 50)
	if _, err := s.MovePartition(ctx, day1, manifest.LocationS3); err != nil {
		t.Fatalf("MovePartition: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := openHybrid()
	ingestPartition(t, reopened, day2.Add(time.Hour), 10)
	snap := reopened.Table().Snapshot()
	seenIDs := make(map[uint64]string, len(snap.Parts()))
	var totalRows uint64
	for _, h := range snap.Parts() {
		if prev, dup := seenIDs[h.Entry.PartID]; dup {
			t.Fatalf("duplicate PartID %d reused across %s and %s", h.Entry.PartID, prev, h.Entry.Key)
		}
		seenIDs[h.Entry.PartID] = h.Entry.Key
		totalRows += h.MetaRows()
	}
	snap.Release()
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	if totalRows != 100 {
		t.Fatalf("totalRows = %d, want 100", totalRows)
	}
}
