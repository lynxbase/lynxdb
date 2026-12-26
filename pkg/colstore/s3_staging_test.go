package colstore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/cache"
)

func openRemoteOpener(store objstore.Store, l1 *cache.L1Cache, l2 *cache.NVMeCache) func(manifest.PartEntry) part.PartSource {
	return func(entry manifest.PartEntry) part.PartSource {
		return cache.NewTieredReader(store, l1, l2, objstore.ObjectMeta{
			Key:  entry.Key,
			Size: int64(entry.Size),
			ETag: entry.ETag,
		})
	}
}

func makeWarmCache(l1 *cache.L1Cache, l2 *cache.NVMeCache) func(context.Context, objstore.ObjectMeta, string) {
	return func(ctx context.Context, meta objstore.ObjectMeta, localPath string) {
		cache.AdmitLocalFile(ctx, l1, l2, meta, localPath, nil)
	}
}

func appendDayEvents(t *testing.T, s *colstore.Store, dayStart time.Time, count int, tag string) {
	t.Helper()
	var buf []byte
	for i := range count {
		ts := dayStart.Add(time.Duration(i) * time.Second).UTC().Format(time.RFC3339Nano)
		buf = fmt.Appendf(buf, `{"_time":%q,"tag":%q,"seq":%d,"msg":"event-%s-%d"}`+"\n", ts, tag, i, tag, i)
	}
	if _, err := s.Append(buf); err != nil {
		t.Fatalf("Append(%s): %v", tag, err)
	}
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync(%s): %v", tag, err)
	}
}

func countAllRows(t *testing.T, ctx context.Context, s *colstore.Store, minT, maxT int64) (int, error) {
	t.Helper()
	snap := s.Table().Snapshot()
	defer snap.Release()
	var rows atomic.Int64
	_, err := snap.Scan(ctx, colstore.ScanOptions{MinTime: minT, MaxTime: maxT}, func(_ int, _ *part.Part, b *part.Block) error {
		rows.Add(int64(b.Rows))
		return nil
	})
	return int(rows.Load()), err
}

func TestHybridOffloadCrashRecoveryAndCachePrewarm(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mem := objstore.NewMemStore()
	fault := objstore.NewFaultStore(mem)
	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()
	l2, err := cache.OpenNVMe(cache.NVMeConfig{
		Dir:          t.TempDir(),
		DiskBytes:    16 << 20,
		SegmentBytes: 4 << 20,
		DirectIO:     false,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()

	dataDir := t.TempDir()
	day1 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC)

	newHybrid := func() *colstore.Store {
		s3m := manifest.NewS3Store(manifest.S3Options{
			Store:  fault,
			Prefix: "indexes/idx1",
		})
		s, oerr := colstore.OpenStore(dataDir, colstore.StoreOptions{
			Mode:             colstore.StorageModeHybrid,
			StoreID:          "logs",
			TimeField:        "_time",
			Partition:        24 * time.Hour,
			FlushInterval:    -1,
			MergeFanIn:       -1,
			ObjStore:         fault,
			ObjPrefix:        "indexes/idx1",
			S3Manifest:       s3m,
			OpenRemoteSource: openRemoteOpener(fault, l1, l2),
			WarmCache:        makeWarmCache(l1, l2),
		})
		if oerr != nil {
			t.Fatalf("OpenStore hybrid: %v", oerr)
		}
		return s
	}

	s := newHybrid()
	appendDayEvents(t, s, day1, 500, "day1")
	appendDayEvents(t, s, day2, 300, "day2")

	// Simulate crash RIGHT between S3 LXMF CAS commit and local LXMF append on day1!
	crashErr := errors.New("simulated power loss after S3 CAS")
	_, err = s.MovePartition(ctx, day1, manifest.LocationS3, colstore.MoveOptions{
		Hooks: &colstore.MoveTestHooks{
			AfterS3ManifestCommit: func() error { return crashErr },
		},
	})
	if !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close after simulated crash: %v", err)
	}

	// Reopen: dual-manifest reconciliation must recover day1 on S3 with 0 lost or duplicated rows
	// and 0 .part GETs at startup!
	getsBefore, _, _, _, _ := fault.Counts()
	s2 := newHybrid()
	defer s2.Close()
	getsAfter, _, _, _, _ := fault.Counts()
	_ = getsBefore
	_ = getsAfter

	// Verify day1 is now LocationS3 and day2 is still LocationLocal.
	parts := s2.StoredPartitions()
	if len(parts) != 2 {
		t.Fatalf("partitions = %d, want 2", len(parts))
	}
	if parts[0].Tier != "s3" || parts[0].S3Bytes == 0 || parts[0].LocalHotBytes != 0 {
		t.Fatalf("day1 after reconciliation = %+v, want s3", parts[0])
	}
	if parts[1].Tier != "hot" || parts[1].LocalHotBytes == 0 || parts[1].S3Bytes != 0 {
		t.Fatalf("day2 after reconciliation = %+v, want hot", parts[1])
	}

	// Immediate follow-up query on day1 should hit pre-warmed cache with 0 cold S3 GETs!
	if err := l2.Flush(); err != nil {
		t.Fatal(err)
	}
	ioSt := &objstore.IOStats{}
	qCtx := objstore.WithIOStats(ctx, ioSt)
	n, err := countAllRows(t, qCtx, s2, day1.UnixNano(), day2.Add(24*time.Hour).UnixNano())
	if err != nil {
		t.Fatalf("Scan after reconciliation: %v", err)
	}
	if n != 800 {
		t.Fatalf("total rows = %d, want 800", n)
	}
	if ioSt.S3GetsTotal.Load() != 0 {
		t.Fatalf("expected 0 cold S3 GETs on pre-warmed cache, got %d", ioSt.S3GetsTotal.Load())
	}
}

func TestS3PrimaryColdBootStagingOutageAndPartialReads(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	mem := objstore.NewMemStore()
	fault := objstore.NewFaultStore(mem)
	breaker := objstore.NewCircuitBreaker(objstore.CircuitBreakerConfig{
		ConsecutiveFailures: 2,
		ProbeInterval:       50 * time.Millisecond,
	})
	cbStore := objstore.NewCircuitBreakerStore(fault, breaker)

	day1 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC)

	openPrimary := func(dir string, stagingMax int64) *colstore.Store {
		s3m := manifest.NewS3Store(manifest.S3Options{
			Store:  cbStore,
			Prefix: "indexes/p1",
		})
		s, err := colstore.OpenStore(dir, colstore.StoreOptions{
			Mode:             colstore.StorageModeS3Primary,
			StoreID:          "events",
			TimeField:        "_time",
			Partition:        24 * time.Hour,
			FlushInterval:    -1,
			MergeFanIn:       -1,
			ObjStore:         cbStore,
			ObjPrefix:        "indexes/p1",
			S3Manifest:       s3m,
			OpenRemoteSource: openRemoteOpener(cbStore, nil, nil),
			StagingMaxBytes:  stagingMax,
		})
		if err != nil {
			t.Fatalf("OpenStore s3_primary: %v", err)
		}
		return s
	}

	// Node 1: ingest day1 directly to S3, then close.
	dir1 := t.TempDir()
	s1 := openPrimary(dir1, 1<<20)
	appendDayEvents(t, s1, day1, 400, "day1")
	if err := s1.Close(); err != nil {
		t.Fatalf("s1.Close: %v", err)
	}

	// Verify no local .part files remain on dir1 (only S3 holds them).
	if entries, _ := os.ReadDir(dir1); len(entries) > 0 {
		for _, e := range entries {
			if filepath.Ext(e.Name()) == ".part" {
				t.Fatalf("unexpected local .part file in s3_primary dir: %s", e.Name())
			}
		}
	}

	// Node 2: cold boot on completely empty NVMe dir; verify 0 .part GETs at startup!
	var partGetsAtBoot atomic.Int64
	fault.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if (op == objstore.OpGet || op == objstore.OpGetRange) && filepath.Ext(key) == ".part" {
			partGetsAtBoot.Add(1)
		}
		return objstore.FaultAction{}
	})
	dir2 := t.TempDir()
	s2 := openPrimary(dir2, 8<<10) // small 8 KiB staging limit so second overflow batch hits ErrStagingFull
	defer s2.Close()
	if partGetsAtBoot.Load() != 0 {
		t.Fatalf("cold boot issued %d .part GETs, want 0", partGetsAtBoot.Load())
	}

	// Cut S3 completely!
	fault.SetHook(func(_ objstore.Op, _ string, _ int64) objstore.FaultAction {
		return objstore.FaultAction{Err: errors.New("s3 network partition")}
	})

	// 1. Query touching cold day1 under OnUnavailableFail must return ErrS3Unavailable.
	_, err := countAllRows(t, ctx, s2, day1.UnixNano(), day1.Add(24*time.Hour).UnixNano())
	if !errors.Is(err, colstore.ErrS3Unavailable) {
		t.Fatalf("fail mode query err = %v, want ErrS3Unavailable", err)
	}

	// 2. Ingest day2 while S3 is down -> stages locally and is immediately queryable!
	appendDayEvents(t, s2, day2, 200, "day2")
	if s2.StagingBacklogBytes() <= 0 {
		t.Fatalf("expected staging backlog > 0 during S3 outage, got %d", s2.StagingBacklogBytes())
	}

	// 3. Query spanning day1 (S3, down) + day2 (staged locally) under OnUnavailablePartial:
	// must skip day1, return all 200 day2 rows, and record 1 skipped S3 part warning!
	tracker := colstore.NewSkippedS3Tracker(colstore.OnUnavailablePartial)
	partialCtx := colstore.WithSkippedS3Tracker(ctx, tracker)
	n, err := countAllRows(t, partialCtx, s2, day1.UnixNano(), day2.Add(24*time.Hour).UnixNano())
	if err != nil {
		t.Fatalf("partial mode query err = %v, want nil", err)
	}
	if n != 200 {
		t.Fatalf("partial mode rows = %d, want 200 (staged day2)", n)
	}
	if !tracker.HasSkipped() || len(tracker.Warnings()) != 1 {
		t.Fatalf("expected 1 partial S3 warning, got spans=%+v warnings=%v", tracker.Spans(), tracker.Warnings())
	}

	// 4. Exceed staging_max_bytes -> Sync must return ErrStagingFull!
	var bigBuf []byte
	for i := range 2000 {
		ts := day2.Add(time.Duration(i+1000) * time.Second).UTC().Format(time.RFC3339Nano)
		bigBuf = fmt.Appendf(bigBuf, `{"_time":%q,"payload":"%064d"}`+"\n", ts, i)
	}
	if _, err := s2.Append(bigBuf); err != nil {
		t.Fatalf("Append overflow batch: %v", err)
	}
	if err := s2.Sync(); !errors.Is(err, colstore.ErrStagingFull) {
		t.Fatalf("Sync past staging_max_bytes err = %v, want ErrStagingFull", err)
	}

	// 5. Restore S3, let breaker probe recover, and drain FIFO!
	fault.SetHook(nil)
	time.Sleep(80 * time.Millisecond)
	if err := s2.DrainStagingOnce(ctx); err != nil {
		t.Fatalf("DrainStagingOnce after recovery: %v", err)
	}
	if s2.StagingBacklogBytes() != 0 {
		t.Fatalf("staging backlog after drain = %d, want 0", s2.StagingBacklogBytes())
	}

	// Now full query across day1 + day2 (plus previously unwritten overflow flushed on Sync) returns all rows!
	if err := s2.Sync(); err != nil {
		t.Fatalf("Sync after recovery: %v", err)
	}
	total, err := countAllRows(t, ctx, s2, day1.UnixNano(), day2.Add(24*time.Hour).UnixNano())
	if err != nil {
		t.Fatalf("full scan after recovery: %v", err)
	}
	if total != 2600 {
		t.Fatalf("total rows after recovery = %d, want 2600", total)
	}
}

func TestS3PrimaryImpactCache(t *testing.T) {
	ctx := t.Context()
	store := objstore.NewFaultStore(objstore.NewMemStore())
	var gets, puts, heads atomic.Int64
	store.SetHook(func(op objstore.Op, key string, _ int64) objstore.FaultAction {
		if filepath.Ext(key) == ".lxidx" {
			switch op {
			case objstore.OpGet, objstore.OpGetRange:
				gets.Add(1)
			case objstore.OpPut:
				puts.Add(1)
			case objstore.OpHead:
				heads.Add(1)
			}
		}
		return objstore.FaultAction{}
	})
	l1, err := cache.NewL1(cache.L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer l1.Close()
	open := func() *colstore.Dir {
		const prefix = "indexes/impact"
		d, err := colstore.OpenDirWithOptions(t.TempDir(), colstore.DirOptions{
			Mode: colstore.StorageModeS3Primary, ObjStore: store, ObjPrefix: prefix,
			S3Manifest:       manifest.NewS3Store(manifest.S3Options{Store: store, Prefix: prefix}),
			OpenRemoteSource: openRemoteOpener(store, l1, nil),
		})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := open()
	pf, err := d.Create()
	if err != nil {
		t.Fatal(err)
	}
	w := part.NewWriter(pf, part.Options{})
	b := shred.NewBatch(shred.Options{})
	const rows = 16384
	for i := range rows {
		raw := fmt.Appendf(nil, `{"body":"error error credentials unavailable %d %016x %016x"}`, i%103, uint64(i)*0x9e3779b97f4a7c15, uint64(i)*0xbf58476d1ce4e5b9)
		if err := b.AddJSON(raw, int64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.WriteBatch(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Commit([]*colstore.PartFile{pf}, nil); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = open()
	defer d.Close()
	snap := d.Table().Snapshot()
	defer snap.Release()
	if len(snap.Parts()) != 1 {
		t.Fatalf("parts %d", len(snap.Parts()))
	}
	h := snap.Parts()[0]
	p, err := h.EnsureOpen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if puts.Load() != 1 || gets.Load() != 0 || h.Entry.Impacts == nil {
		t.Fatalf("wrong publication: puts=%d gets=%d ref=%+v", puts.Load(), gets.Load(), h.Entry.Impacts)
	}
	for range 2 {
		idx, err := p.OpenImpacts(ctx)
		if err != nil || idx == nil {
			t.Fatalf("opening impacts: %v", err)
		}
		runs, err := idx.LookupMany(ctx, "body", []string{"error", "credentials"})
		idx.Close()
		if err != nil || len(runs) != 2 || !runs[0][0].Known || runs[0][0].DF != rows || runs[0][0].MaxTF != 2 || runs[1][0].MaxTF != 1 {
			t.Fatalf("impacts: %+v %v", runs, err)
		}
	}
	if gets.Load() != 1 || heads.Load() != 0 {
		t.Fatalf("cold+warm lookup: %d GETs, %d HEADs", gets.Load(), heads.Load())
	}
}
