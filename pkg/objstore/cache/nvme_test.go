package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestNVMeLocalModeZeroCostDisabled(t *testing.T) {
	if got := ResolveNVMeDir("", "/var/lib/lynxdb", ""); got != "" {
		t.Fatalf("ResolveNVMeDir local mode = %q, want empty", got)
	}
	wantS3Dir := filepath.Join("/var/lib/lynxdb", "cache")
	if got := ResolveNVMeDir("", "/var/lib/lynxdb", "s3://lynx-prod/logs"); got != wantS3Dir {
		t.Fatalf("ResolveNVMeDir S3 mode = %q, want %q", got, wantS3Dir)
	}
	if got := ResolveNVMeDir("/mnt/nvme0/cache", "/var/lib/lynxdb", ""); got != "/mnt/nvme0/cache" {
		t.Fatalf("ResolveNVMeDir explicit = %q, want /mnt/nvme0/cache", got)
	}

	baseGoroutines := runtime.NumGoroutine()
	allocs := testing.AllocsPerRun(100, func() {
		c, err := OpenNVMe(NVMeConfig{DataDir: "/nonexistent/local/path"})
		if err != nil || c != nil {
			t.Fatalf("OpenNVMe(local) = (%v, %v), want (nil, nil)", c, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("disabled OpenNVMe allocated %.1f objects, want 0", allocs)
	}
	if g := runtime.NumGoroutine(); g > baseGoroutines {
		t.Fatalf("goroutine count grew from %d to %d in disabled mode", baseGoroutines, g)
	}

	// Nil *NVMeCache operations must be safe no-ops with 0 allocations on Get.
	var nilCache *NVMeCache
	key := NewBlockKey(11, 22, 0, 64, objstore.ClassMetadata)
	dst := make([]byte, 64)
	getAllocs := testing.AllocsPerRun(100, func() {
		n, hit, err := nilCache.Get(context.Background(), key, dst)
		if err != nil || hit || n != 0 {
			t.Fatalf("nil NVMeCache.Get = (%d, %v, %v)", n, hit, err)
		}
	})
	if getAllocs != 0 {
		t.Fatalf("nil NVMeCache.Get allocated %.1f objects, want 0", getAllocs)
	}
	if nilCache.Admit(key, dst) {
		t.Fatal("nil NVMeCache.Admit returned promoted=true")
	}
	if ok, _ := nilCache.TryAdmitWriteThrough(key, dst); ok {
		t.Fatal("nil NVMeCache.TryAdmitWriteThrough returned admitted=true")
	}
	nilCache.Delete(key)
	nilCache.InvalidateObject(11, 22)
	nilCache.CheckSpace()
	if err := nilCache.Flush(); err != nil {
		t.Fatalf("nil Flush: %v", err)
	}
	if err := nilCache.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
}

func TestNVMeFlockStagingPreadAndInvalidate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := NVMeConfig{
		Dir:               dir,
		DiskBytes:         8 << 20,
		SegmentBytes:      1 << 20,
		DirectIO:          true,
		HeadroomBytes:     -1,
		IdleFlushInterval: 10 * time.Second, // keep blocks in RAM staging until explicit Flush
	}
	c, err := OpenNVMe(cfg)
	if err != nil || c == nil {
		t.Fatalf("OpenNVMe: (%v, %v)", c, err)
	}
	defer c.Close()

	// Concurrent OpenNVMe on the same directory must fail with ErrCacheLocked.
	if c2, err2 := OpenNVMe(cfg); !errors.Is(err2, ErrCacheLocked) {
		if c2 != nil {
			c2.Close()
		}
		t.Fatalf("second OpenNVMe = (%v, %v), want ErrCacheLocked", c2, err2)
	}

	ctx := context.Background()
	classes := []struct {
		cls  objstore.PriorityClass
		size uint32
	}{
		{objstore.ClassMetadata, 16 << 10},
		{objstore.ClassIndex, 64 << 10},
		{objstore.ClassColumnar, 128 << 10},
		{objstore.ClassTextBlob, 256 << 10},
	}

	keys := make([]BlockKey, len(classes))
	for i, tc := range classes {
		k := NewBlockKey(100+uint64(i), 200, uint64(i)*65536, tc.size, tc.cls)
		keys[i] = k
		buf := make([]byte, tc.size)
		stampBlockPayload(buf, k, 1)
		c.Admit(k, buf)

		// Immediate read before Flush hits RAM staging buffer (~2 us, 0 disk pread).
		got := make([]byte, tc.size)
		n, hit, err := c.Get(ctx, k, got)
		if err != nil || !hit || uint32(n) != tc.size {
			t.Fatalf("staging Get(%v) = (%d, %v, %v)", tc.cls, n, hit, err)
		}
		verifyBlockPayload(t, got[:n], k)
	}

	if st := c.Stats(); st.StagingHits != int64(len(classes)) {
		t.Fatalf("StagingHits = %d, want %d", st.StagingHits, len(classes))
	}

	// Flush staging to segment files and verify pread + CRC32C path.
	if err := c.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for _, k := range keys {
		got := make([]byte, k.Length)
		n, hit, err := c.Get(ctx, k, got)
		if err != nil || !hit || uint32(n) != k.Length {
			t.Fatalf("disk pread Get(%v) = (%d, %v, %v)", k.Class, n, hit, err)
		}
		verifyBlockPayload(t, got[:n], k)
	}
	if st := c.Stats(); st.StagingHits != int64(len(classes)) {
		t.Fatalf("expected disk reads after Flush, StagingHits grew to %d", st.StagingHits)
	}

	// InvalidateObject removes only the target object's blocks.
	c.InvalidateObject(keys[0].ObjIDLo, keys[0].ObjIDHi)
	got := make([]byte, keys[0].Length)
	if _, hit, err := c.Get(ctx, keys[0], got); err != nil || hit {
		t.Fatalf("Get after InvalidateObject = (hit=%v, err=%v), want miss", hit, err)
	}
	got1 := make([]byte, keys[1].Length)
	if n, hit, err := c.Get(ctx, keys[1], got1); err != nil || !hit || uint32(n) != keys[1].Length {
		t.Fatalf("sibling object missing after InvalidateObject: (%d, %v, %v)", n, hit, err)
	}
}

func TestNVMeBitflipCorruptionRecovery(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, err := OpenNVMe(NVMeConfig{
		Dir:           dir,
		DiskBytes:     8 << 20,
		SegmentBytes:  1 << 20,
		DirectIO:      true,
		HeadroomBytes: -1,
	})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer c.Close()

	kPayload := NewBlockKey(1, 1, 0, 64<<10, objstore.ClassMetadata)
	kHeader := NewBlockKey(2, 1, 0, 64<<10, objstore.ClassColumnar)

	p1 := make([]byte, kPayload.Length)
	p2 := make([]byte, kHeader.Length)
	stampBlockPayload(p1, kPayload, 1)
	stampBlockPayload(p2, kHeader, 1)
	c.Admit(kPayload, p1)
	c.Admit(kHeader, p2)
	if err := c.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Locate the two allocated segment files (Stream A and Stream B) and corrupt:
	// - payload byte (offset 64 + 512) in Stream A's segment
	// - SlotHeader byte (offset 20) in Stream B's segment
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var segPaths []string
	for _, ent := range entries {
		if _, ok := parseSegFileName(ent.Name()); ok {
			segPaths = append(segPaths, filepath.Join(dir, ent.Name()))
		}
	}
	if len(segPaths) != 2 {
		t.Fatalf("expected 2 segment files (Stream A + Stream B), got %d", len(segPaths))
	}

	flipByteAt := func(path string, off int64) {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		var b [1]byte
		if _, err := f.ReadAt(b[:], off); err != nil {
			t.Fatal(err)
		}
		b[0] ^= 0x5A
		if _, err := f.WriteAt(b[:], off); err != nil {
			t.Fatal(err)
		}
	}

	// Determine which file holds kPayload vs kHeader by checking SlotHeader ObjIDLo at offset 12.
	for _, sp := range segPaths {
		var idBuf [8]byte
		f, err := os.Open(sp)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.ReadAt(idBuf[:], 12)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if idBuf[0] == 1 {
			flipByteAt(sp, slotHeaderSize+512) // corrupt payload byte
		} else {
			flipByteAt(sp, 20) // corrupt SlotHeader byte
		}
	}

	ctx := context.Background()
	dst := make([]byte, 64<<10)
	if _, hit, err := c.Get(ctx, kPayload, dst); err != nil || hit {
		t.Fatalf("corrupt payload Get = (hit=%v, err=%v), want clean miss", hit, err)
	}
	if _, hit, err := c.Get(ctx, kHeader, dst); err != nil || hit {
		t.Fatalf("corrupt header Get = (hit=%v, err=%v), want clean miss", hit, err)
	}

	st := c.Stats()
	if st.CorruptTotal != 2 {
		t.Fatalf("CorruptTotal = %d, want 2", st.CorruptTotal)
	}
	if st.ResidentBlocks != 0 {
		t.Fatalf("ResidentBlocks = %d, want 0 (stale entries deleted)", st.ResidentBlocks)
	}

	// Repeat Get must miss directly in L2Index without incrementing CorruptTotal again.
	if _, hit, err := c.Get(ctx, kPayload, dst); err != nil || hit {
		t.Fatalf("repeat Get = (%v, %v)", hit, err)
	}
	if got := c.Stats().CorruptTotal; got != 2 {
		t.Fatalf("CorruptTotal after index delete = %d, want 2", got)
	}
}

func TestNVMeConcurrentRecycleRaceSafety(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, err := OpenNVMe(NVMeConfig{
		Dir:                dir,
		DiskBytes:          6 << 20, // 6 x 1 MiB segments to force continuous generation rollover
		SegmentBytes:       1 << 20,
		StagingBufferBytes: 256 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer c.Close()

	const keyUniverse = 256
	keys := make([]BlockKey, keyUniverse)
	for i := range keyUniverse {
		cls := objstore.ClassColumnar
		size := uint32(64 << 10)
		if i%3 == 0 {
			cls = objstore.ClassIndex
			size = 16 << 10
		}
		keys[i] = NewBlockKey(uint64(i+1), 99, uint64(i)*65536, size, cls)
	}

	// Advance readers and writers together. On a slow filesystem, a timed
	// read loop can finish before the first block becomes visible.
	const writers, readers, perWave = 4, 12, 15
	var buffers [writers + readers][64 << 10]byte
	var verifiedHits atomic.Int64
	ctx := t.Context()
	for first := 0; first < 120; first += perWave {
		var wg sync.WaitGroup
		for worker := range writers {
			wg.Go(func() {
				buf := buffers[worker][:]
				for iter := first; iter < first+perWave; iter++ {
					k := keys[(worker*(keyUniverse/writers)+iter)%keyUniverse]
					payload := buf[:k.Length]
					stampBlockPayload(payload, k, uint64(iter+1))
					c.Admit(k, payload)
				}
			})
		}
		// Probe every key once per wave, including the previous wave's
		// blocks. A recycled block may miss, but a hit must be intact.
		for reader := range readers {
			wg.Go(func() {
				dst := buffers[writers+reader][:]
				for i := reader; i < keyUniverse; i += readers {
					k := keys[(first+i)%keyUniverse]
					n, hit, err := c.Get(ctx, k, dst[:k.Length])
					if err != nil {
						t.Errorf("unexpected Get error: %v", err)
						return
					}
					if hit {
						if err := checkBlockPayload(dst[:n], k); err != nil {
							t.Error(err)
							return
						}
						verifiedHits.Add(1)
					}
				}
			})
		}
		wg.Wait()
	}

	st := c.Stats()
	if st.CorruptTotal != 0 {
		t.Fatalf("CorruptTotal = %d during concurrent generation rollover, want 0 (RaceMisses=%d)",
			st.CorruptTotal, st.RaceMisses)
	}
	if st.Evictions == ([numNVMeStreams][2]int64{}) {
		t.Fatal("expected segment recycling to evict blocks")
	}
	if verifiedHits.Load() == 0 {
		t.Fatal("expected verified concurrent hits > 0")
	}
}

func TestNVMeCrashHelperProcess(t *testing.T) {
	dir := os.Getenv("LYNXDB_TEST_NVME_CRASH_DIR")
	if dir == "" {
		return
	}
	c, err := OpenNVMe(NVMeConfig{
		Dir:                dir,
		DiskBytes:          8 << 20,
		SegmentBytes:       1 << 20,
		StagingBufferBytes: 256 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "helper OpenNVMe: %v\n", err)
		os.Exit(2)
	}

	// Write 40 x 64 KiB Stream A blocks (~2.7 MiB -> seals at least 2 x 1 MiB segments,
	// leaving the 3rd segment partially written and unsealed without index.snap!).
	buf := make([]byte, 64<<10)
	for i := range 40 {
		k := NewBlockKey(5000+uint64(i), 77, uint64(i)*65536, 64<<10, objstore.ClassIndex)
		stampBlockPayload(buf, k, 1)
		c.Admit(k, buf)
	}
	_ = c.Flush()

	// Exit abruptly without calling c.Close() (no index.snap written, active segment left unsealed).
	os.Exit(0)
}

func TestNVMeCrashRebuildAndCleanSnapshotRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	cmd := exec.Command(os.Args[0], "-test.run=^TestNVMeCrashHelperProcess$")
	cmd.Env = append(os.Environ(), "LYNXDB_TEST_NVME_CRASH_DIR="+dir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("crash helper failed: %v\n%s", err, out)
	}

	// Verify no index.snap exists after abrupt exit.
	if _, err := os.Stat(filepath.Join(dir, "index.snap")); !os.IsNotExist(err) {
		t.Fatalf("expected missing index.snap after crash, got err=%v", err)
	}

	cfg := NVMeConfig{
		Dir:                dir,
		DiskBytes:          8 << 20,
		SegmentBytes:       1 << 20,
		StagingBufferBytes: 256 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	}

	// 1. Restart after crash -> parallel SegmentIndex trailer rebuild.
	c1, err := OpenNVMe(cfg)
	if err != nil {
		t.Fatalf("OpenNVMe crash rebuild: %v", err)
	}
	st1 := c1.Stats()
	if !st1.RebuiltFromCrash || st1.LoadedFromSnapshot {
		t.Fatalf("expected RebuiltFromCrash=true LoadedFromSnapshot=false, got (%v, %v)",
			st1.RebuiltFromCrash, st1.LoadedFromSnapshot)
	}

	ctx := context.Background()
	dst := make([]byte, 64<<10)
	recovered := 0
	for i := range 40 {
		k := NewBlockKey(5000+uint64(i), 77, uint64(i)*65536, 64<<10, objstore.ClassIndex)
		n, hit, err := c1.Get(ctx, k, dst)
		if err != nil {
			t.Fatalf("Get(%d) after crash rebuild: %v", i, err)
		}
		if hit {
			verifyBlockPayload(t, dst[:n], k)
			recovered++
		}
	}
	// Each 1 MiB segment (960 KiB payload) holds 14 x 68 KiB padded slots -> 2 sealed segments = 28 blocks.
	if recovered < 24 {
		t.Fatalf("recovered %d blocks from sealed segments, want >= 24", recovered)
	}
	if c1.Stats().CorruptTotal != 0 {
		t.Fatalf("CorruptTotal after crash rebuild = %d, want 0", c1.Stats().CorruptTotal)
	}

	// 2. Clean Close() writes atomic index.snap -> next OpenNVMe loads index.snap.
	if err := c1.Close(); err != nil {
		t.Fatalf("c1.Close: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "index.snap")); err != nil {
		t.Fatalf("expected index.snap after clean Close: %v", err)
	}

	c2, err := OpenNVMe(cfg)
	if err != nil {
		t.Fatalf("OpenNVMe snapshot restart: %v", err)
	}
	st2 := c2.Stats()
	if !st2.LoadedFromSnapshot || st2.RebuiltFromCrash {
		t.Fatalf("expected LoadedFromSnapshot=true RebuiltFromCrash=false, got (%v, %v)",
			st2.LoadedFromSnapshot, st2.RebuiltFromCrash)
	}
	if st2.ResidentBlocks != int64(recovered) {
		t.Fatalf("snapshot ResidentBlocks = %d, want %d", st2.ResidentBlocks, recovered)
	}

	// index.snap must be unlinked immediately on open so a subsequent crash cannot load stale state.
	if _, err := os.Stat(filepath.Join(dir, "index.snap")); !os.IsNotExist(err) {
		t.Fatalf("expected index.snap unlinked while open, stat err=%v", err)
	}

	afterSnapHits := 0
	for i := range 40 {
		k := NewBlockKey(5000+uint64(i), 77, uint64(i)*65536, 64<<10, objstore.ClassIndex)
		n, hit, err := c2.Get(ctx, k, dst)
		if err != nil {
			t.Fatal(err)
		}
		if hit {
			verifyBlockPayload(t, dst[:n], k)
			afterSnapHits++
		}
	}
	if afterSnapHits != recovered {
		t.Fatalf("afterSnapHits = %d, want %d", afterSnapHits, recovered)
	}
	if err := c2.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Corrupt index.snap -> verify automatic fallback to SegmentIndex crash rebuild.
	snapPath := filepath.Join(dir, "index.snap")
	snapRaw, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatal(err)
	}
	snapRaw[len(snapRaw)/2] ^= 0xFF
	if err := os.WriteFile(snapPath, snapRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	c3, err := OpenNVMe(cfg)
	if err != nil {
		t.Fatalf("OpenNVMe with corrupt index.snap: %v", err)
	}
	defer c3.Close()
	if !c3.Stats().RebuiltFromCrash || c3.Stats().LoadedFromSnapshot {
		t.Fatalf("expected fallback to crash rebuild on corrupt index.snap, got %+v", c3.Stats())
	}
	if c3.Stats().ResidentBlocks != int64(recovered) {
		t.Fatalf("rebuilt ResidentBlocks = %d, want %d", c3.Stats().ResidentBlocks, recovered)
	}
}

func TestNVMeDiskSpaceGovernanceAndENOSPC(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	var (
		simFreeBytes  atomic.Uint64
		simTotalBytes uint64 = 100 << 20 // 100 MiB simulated shared volume
		nowMu         sync.Mutex
		nowTime       = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	)
	simFreeBytes.Store(60 << 20) // 60 MiB free initially

	const (
		minFreeSpace  = 10 << 20 // 10 MiB database.ErrLowSpace threshold
		headroomBytes = 10 << 20 // 10 MiB headroom -> required free = 20 MiB
		segBytes      = 1 << 20  // 1 MiB segments
	)

	c, err := OpenNVMe(NVMeConfig{
		Dir:                    dir,
		DiskBytes:              20 << 20, // 20 x 1 MiB segments max
		SegmentBytes:           segBytes,
		StagingBufferBytes:     256 << 10,
		DirectIO:               true,
		MinFreeSpace:           minFreeSpace,
		HeadroomBytes:          headroomBytes,
		AdmissionPauseDuration: 30 * time.Second,
		SpaceCheckInterval:     1 * time.Hour,
		NowFn: func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return nowTime
		},
		StatFSFn: func(_ string) (uint64, uint64, error) {
			return simFreeBytes.Load(), simTotalBytes, nil
		},
	})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer c.Close()

	// Populate 10 segments of Stream B Data blocks (~10 MiB).
	payload := make([]byte, 128<<10)
	for i := range 90 {
		k := NewBlockKey(9000+uint64(i), 1, uint64(i)*131072, 128<<10, objstore.ClassColumnar)
		stampBlockPayload(payload, k, 1)
		c.Admit(k, payload)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	allocBefore := c.Stats().AllocatedSegments
	if allocBefore < 8 {
		t.Fatalf("AllocatedSegments = %d, want >= 8", allocBefore)
	}

	// 1. Simulate external WAL/ingest growth dropping free space to 15 MiB
	// (below MinFreeSpace + headroom = 20 MiB, while still above MinFreeSpace = 10 MiB!).
	simFreeBytes.Store(15 << 20)
	c.CheckSpace()

	stAfterShrink := c.Stats()
	if stAfterShrink.ShrunkSegments < 5 {
		t.Fatalf("expected >= 5 segments proactively unlinked to restore 5 MiB deficit, ShrunkSegments=%d",
			stAfterShrink.ShrunkSegments)
	}
	if stAfterShrink.AllocatedSegments != allocBefore-stAfterShrink.ShrunkSegments {
		t.Fatalf("AllocatedSegments = %d, want %d",
			stAfterShrink.AllocatedSegments, allocBefore-stAfterShrink.ShrunkSegments)
	}

	// Restore simulated free space to 50 MiB and repopulate 10 segments.
	simFreeBytes.Store(50 << 20)
	c.CheckSpace()
	for i := range 100 {
		k := NewBlockKey(9500+uint64(i), 1, uint64(i)*131072, 128<<10, objstore.ClassColumnar)
		stampBlockPayload(payload, k, 2)
		c.Admit(k, payload)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	allocPreENOSPC := c.Stats().AllocatedSegments
	shrunkPreENOSPC := c.Stats().ShrunkSegments
	if allocPreENOSPC < 8 {
		t.Fatalf("allocPreENOSPC = %d, want >= 8", allocPreENOSPC)
	}

	// 2. Inject ENOSPC on pwrite -> verify 10% segment drop, 30s admission pause, and 0 query errors.
	enospcErr := diskFullTestError()
	if !colstore.IsDiskFull(enospcErr) {
		t.Fatalf("test error %v is not recognized by colstore.IsDiskFull", enospcErr)
	}
	c.SetPwriteHook(func(_ uint16, _ int64, _ int) error {
		return enospcErr
	})

	kFail := NewBlockKey(99999, 1, 0, 128<<10, objstore.ClassColumnar)
	stampBlockPayload(payload, kFail, 3)
	c.Admit(kFail, payload)
	_ = c.Flush()

	stENOSPC := c.Stats()
	if !stENOSPC.AdmissionPaused {
		t.Fatal("expected AdmissionPaused=true after ENOSPC")
	}
	wantDropped := max(int64(1), (allocPreENOSPC+9)/10)
	if got := stENOSPC.ShrunkSegments - shrunkPreENOSPC; got < wantDropped {
		t.Fatalf("ENOSPC dropped %d segments, want >= %d (10%% of %d)", got, wantDropped, allocPreENOSPC)
	}

	// Failed staging batch's key must be rolled back cleanly (miss, 0 corrupt reads, 0 errors).
	dst := make([]byte, 128<<10)
	if _, hit, err := c.Get(context.Background(), kFail, dst); err != nil || hit {
		t.Fatalf("Get(kFail) after ENOSPC = (hit=%v, err=%v), want clean miss", hit, err)
	}
	if stENOSPC.CorruptTotal != 0 {
		t.Fatalf("CorruptTotal after ENOSPC = %d, want 0", stENOSPC.CorruptTotal)
	}

	// Admissions during the 30s pause are dropped immediately without blocking.
	if ok, _ := c.TryAdmitWriteThrough(NewBlockKey(88888, 1, 0, 128<<10, objstore.ClassColumnar), payload); ok {
		t.Fatal("expected TryAdmitWriteThrough drop while AdmissionPaused")
	}

	// Advance clock past 30s pause and clear fault hook -> admissions resume cleanly.
	c.SetPwriteHook(nil)
	nowMu.Lock()
	nowTime = nowTime.Add(31 * time.Second)
	nowMu.Unlock()

	kResume := NewBlockKey(77777, 1, 0, 128<<10, objstore.ClassColumnar)
	stampBlockPayload(payload, kResume, 4)
	c.Admit(kResume, payload)
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if n, hit, err := c.Get(context.Background(), kResume, dst); err != nil || !hit || n != len(payload) {
		t.Fatalf("Get(kResume) after 30s cooldown = (%d, %v, %v)", n, hit, err)
	}
}

func TestNVMeScanResistance10kStreamAVs10xColdStreamB(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Each 4 KiB slot (64B header + 4032B payload = 4096B = 1 page) packs 240 slots
	// per 1 MiB segment (960 KiB payload + 64 KiB trailer). 10,000 Stream A blocks
	// take 42 segments; configure 64 x 1 MiB segments (64 MiB total) and stream
	// 10x total L2 capacity (640 MiB) of one-hit cold Stream B blocks (3x under -race).
	const (
		totalBytes = 64 << 20
		segBytes   = 1 << 20
		hotCount   = 10_000
		hotPayload = 4032 // 64B SlotHeader + 4032B = exact 4 KiB slot
	)

	c, err := OpenNVMe(NVMeConfig{
		Dir:                dir,
		DiskBytes:          totalBytes,
		SegmentBytes:       segBytes,
		StagingBufferBytes: 1 << 20,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer c.Close()

	ctx := context.Background()
	hotKeys := make([]BlockKey, hotCount)
	hotBuf := make([]byte, hotPayload)
	readBuf := make([]byte, hotPayload)

	for i := range hotCount {
		cls := objstore.ClassIndex
		if i%5 == 0 {
			cls = objstore.ClassMetadata
		}
		k := NewBlockKey(10_000+uint64(i), 1, uint64(i)*4096, hotPayload, cls)
		hotKeys[i] = k
		stampBlockPayload(hotBuf, k, 1)
		c.Admit(k, hotBuf)
		// Warm each Stream A block with a hit so S3-FIFO marks freq > 0.
		if _, hit, err := c.Get(ctx, k, readBuf); err != nil || !hit {
			t.Fatalf("initial warm Get(%d) failed: hit=%v err=%v", i, hit, err)
		}
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// Stream 10x L2 capacity of one-hit cold Stream B data (3x under -race).
	const coldBlockSize = 256 << 10
	coldMult := int64(10)
	if raceDetectorEnabled {
		coldMult = 3
	}
	coldBytes := coldMult * totalBytes
	coldCount := coldBytes / coldBlockSize
	coldBuf := bytes.Repeat([]byte{0xAB}, coldBlockSize)
	for i := range coldCount {
		cls := objstore.ClassColumnar
		if i%3 == 0 {
			cls = objstore.ClassTextBlob
		}
		k := NewBlockKey(900_000+uint64(i), 2, uint64(i)*coldBlockSize, coldBlockSize, cls)
		c.Admit(k, coldBuf)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}

	// Verify >= 98% hit rate across all 10,000 warmed Stream A blocks.
	hits := 0
	for _, k := range hotKeys {
		n, hit, err := c.Get(ctx, k, readBuf)
		if err != nil {
			t.Fatalf("post-scan Get error: %v", err)
		}
		if hit {
			verifyBlockPayload(t, readBuf[:n], k)
			hits++
		}
	}
	hitRate := float64(hits) / float64(hotCount)
	if hitRate < 0.98 {
		t.Fatalf("Stream A hit rate after 10x Stream B scan = %.4f (%d/%d), want >= 0.98",
			hitRate, hits, hotCount)
	}
}

func TestNVMeGhostPromotionFastTrack(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, err := OpenNVMe(NVMeConfig{
		Dir:                dir,
		DiskBytes:          5 << 20, // 5 x 1 MiB segments
		SegmentBytes:       1 << 20,
		StagingBufferBytes: 256 << 10,
		DirectIO:           true,
		HeadroomBytes:      -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Admit a cold block (freq == 0), then evict its Small segment by admitting
	// enough cold blocks -> its fingerprint enters Ghost.
	target := NewBlockKey(4242, 1, 0, 128<<10, objstore.ClassColumnar)
	buf := make([]byte, 128<<10)
	stampBlockPayload(buf, target, 1)
	if promoted := c.Admit(target, buf); promoted {
		t.Fatal("first Admit unexpectedly reported promotedFromGhost=true")
	}

	for i := range 60 {
		k := NewBlockKey(5000+uint64(i), 1, uint64(i)*131072, 128<<10, objstore.ClassColumnar)
		stampBlockPayload(buf, k, 1)
		c.Admit(k, buf)
	}
	_ = c.Flush()

	// Target should have been evicted from Small into Ghost; re-admitting it
	// must fast-track directly to Main and return promotedFromGhost == true.
	var dst [128 << 10]byte
	if _, hit, _ := c.Get(context.Background(), target, dst[:]); hit {
		t.Fatal("expected target evicted from Small before ghost re-admit")
	}
	stampBlockPayload(buf, target, 2)
	if promoted := c.Admit(target, buf); !promoted {
		t.Fatal("re-admitting ghost-resident key returned promotedFromGhost=false, want true")
	}
}

func TestNVMeGCScanOverhead1MEntriesAnd512MiBL1(t *testing.T) {
	if raceDetectorEnabled && mem.PhysicalMemory() < 8<<30 {
		t.Skip("skipping 512 MiB + 1M L2Index GC scan test under race detector on < 8 GiB host")
	}
	if mem.PhysicalMemory() < 2<<30 {
		t.Skip("skipping 512 MiB + 1M L2Index GC scan test on < 2 GiB host")
	}

	readScannedHeap := func() uint64 {
		runtime.GC()
		runtime.GC()
		s := []metrics.Sample{{Name: "/gc/scan/heap:bytes"}}
		metrics.Read(s)
		if s[0].Value.Kind() == metrics.KindUint64 {
			return s[0].Value.Uint64()
		}
		return 0
	}

	baseScan := readScannedHeap()

	// 1. Allocate 512 MiB L1Cache and touch every 4 MiB noscan slab.
	l1, err := NewL1(L1Config{MaxBytes: 512 << 20})
	if err != nil {
		t.Fatalf("NewL1(512 MiB): %v", err)
	}
	defer l1.Close()

	l1Payload := make([]byte, DataSlotBytes)
	const l1Blocks = (512 << 20) / DataSlotBytes // 2,048 x 256 KiB blocks = full 512 MiB slabs
	for i := range l1Blocks {
		k := NewBlockKey(uint64(i+1), 1, uint64(i)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		h, _ := l1.Admit(k, l1Payload, false)
		h.Release()
	}

	// 2. Open NVMeCache and populate 1,000,000 L2Index entries across all 64 shards.
	c, err := OpenNVMe(NVMeConfig{
		Dir:           t.TempDir(),
		DiskBytes:     256 << 30, // 256 GiB logical ring (4,096 segFileSlots, lazily allocated on disk)
		SegmentBytes:  64 << 20,
		DirectIO:      true,
		HeadroomBytes: -1,
	})
	if err != nil {
		t.Fatalf("OpenNVMe: %v", err)
	}
	defer c.Close()

	const numL2Entries = 1_000_000
	for i := range numL2Entries {
		k := NewBlockKey(uint64(i>>4)+1, 7, uint64(i&15)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		c.indexPut(k, uint16(i%4096), uint16((i*65)%16000), DataSlotBytes, 1, uint8(i&3))
	}
	if got := c.Stats().ResidentBlocks; got != numL2Entries {
		t.Fatalf("ResidentBlocks = %d, want %d", got, numL2Entries)
	}

	afterScan := readScannedHeap()
	var delta uint64
	if afterScan > baseScan {
		delta = afterScan - baseScan
	}
	const maxAllowedScanDelta = 5 << 20 // < 5 MiB hard acceptance gate
	if delta >= maxAllowedScanDelta {
		t.Fatalf("/gc/scan/heap:bytes delta = %d bytes (%.2f MiB), want < 5 MiB (base=%d after=%d)",
			delta, float64(delta)/(1<<20), baseScan, afterScan)
	}

	runtime.KeepAlive(l1)
	runtime.KeepAlive(c)
}

func TestNVMe1TiBL2IndexAnd4GiBL1ConcurrentGCGate(t *testing.T) {
	if os.Getenv("LYNXDB_TEST_4GIB") == "" || testing.Short() || raceDetectorEnabled || mem.PhysicalMemory() < 24<<30 {
		t.Skip("skipping dedicated 1 TiB L2Index + 4 GiB L1 GC scan and STW gate (set LYNXDB_TEST_4GIB=1 on an isolated >=24 GiB host)")
	}

	readScannedHeap := func() uint64 {
		s := []metrics.Sample{{Name: "/gc/scan/heap:bytes"}}
		metrics.Read(s)
		if s[0].Value.Kind() == metrics.KindUint64 {
			return s[0].Value.Uint64()
		}
		return 0
	}

	runtime.GC()
	runtime.GC()
	baseScan := readScannedHeap()

	// 1. Allocate 4 GiB L1Cache and touch all 4 GiB of 4 MiB noscan slabs.
	l1, err := NewL1(L1Config{MaxBytes: 4 << 30})
	if err != nil {
		t.Fatalf("NewL1(4 GiB): %v", err)
	}
	defer func() {
		l1.Close()
		runtime.GC()
		debug.FreeOSMemory()
	}()

	l1Buf := make([]byte, DataSlotBytes)
	const warmL1Blocks = (4 << 30) / DataSlotBytes
	for i := range warmL1Blocks {
		k := NewBlockKey(uint64(i+1), 1, uint64(i)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		h, _ := l1.Admit(k, l1Buf, false)
		h.Release()
	}

	// 2. Open 1 TiB (16,384 x 64 MiB segments) NVMeCache and populate 4,194,304 L2Index entries.
	c, err := OpenNVMe(NVMeConfig{
		Dir:           t.TempDir(),
		DiskBytes:     1 << 40, // 1 TiB = 16,384 x 64 MiB segments
		SegmentBytes:  DefaultSegmentBytes,
		DirectIO:      true,
		HeadroomBytes: -1,
	})
	if err != nil {
		t.Fatalf("OpenNVMe(1 TiB): %v", err)
	}
	defer c.Close()

	const entries1TiB = 4_194_304
	var popWG sync.WaitGroup
	const popWorkers = 8
	popWG.Add(popWorkers)
	for w := range popWorkers {
		go func(workerID int) {
			defer popWG.Done()
			startShard := workerID * (NumShards / popWorkers)
			endShard := startShard + (NumShards / popWorkers)
			perShard := entries1TiB / NumShards
			for sh := startShard; sh < endShard; sh++ {
				s := &c.shards[sh]
				wantCap := nextPow2((perShard*l2MaxLoadDen)/l2MaxLoadNum + 1)
				s.table = make([]l2Entry, wantCap)
				s.growAt = (wantCap * l2MaxLoadNum) / l2MaxLoadDen
				for j := range perShard {
					k := NewBlockKey(uint64(sh)+uint64(j)*64+1, 9, 0, DataSlotBytes, objstore.ClassColumnar)
					c.replayInsertSingleThread(s, k, uint16(j&16383), uint16((j*65)&16383), DataSlotBytes, 1)
				}
			}
		}(w)
	}
	popWG.Wait()

	if got := c.Stats().ResidentBlocks; got != entries1TiB {
		t.Fatalf("ResidentBlocks = %d, want %d", got, entries1TiB)
	}

	// Settle initial 2.5 GiB setup page-zeroing GC before measuring steady-state query STW.
	runtime.GC()
	var gcBefore debug.GCStats
	debug.ReadGCStats(&gcBefore)

	// 3. Drive 32 concurrent query goroutines (including realistic per-query
	// scratch allocations) across 10 steady-state GC cycles.
	var stop atomic.Bool
	var qWG sync.WaitGroup
	for g := range 32 {
		qWG.Add(1)
		go func(id int) {
			defer qWG.Done()
			i := id * 1024
			for !stop.Load() {
				kL1 := NewBlockKey(uint64((i%warmL1Blocks)+1), 1, uint64(i%warmL1Blocks)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
				if h, ok := l1.Get(kL1); ok {
					h.Release()
				}
				sh := i & shardMask
				kL2 := NewBlockKey(uint64(sh)+uint64((i>>6)&65535)*64+1, 9, 0, DataSlotBytes, objstore.ClassColumnar)
				_, _, _, _, _ = c.shards[sh].lookupAndTouch(kL2.Hash(), objectFingerprint(kL2.ObjIDLo, kL2.ObjIDHi), DataSlotBytes, objstore.ClassColumnar)
				if i&1023 == 0 {
					runtime.Gosched()
				}
				i++
			}
		}(g)
	}

	for range 10 {
		runtime.GC()
		time.Sleep(2 * time.Millisecond)
	}
	stop.Store(true)
	qWG.Wait()

	afterScan := readScannedHeap()
	var scanDelta uint64
	if afterScan > baseScan {
		scanDelta = afterScan - baseScan
	}
	if scanDelta > 5<<20 {
		t.Fatalf("1 TiB L2Index + 4 GiB L1 /gc/scan/heap:bytes delta = %d B (%.2f MiB), want <= 5 MiB",
			scanDelta, float64(scanDelta)/(1<<20))
	}

	var gcAfter debug.GCStats
	gcAfter.PauseQuantiles = make([]time.Duration, 101)
	debug.ReadGCStats(&gcAfter)
	newCycles := int(gcAfter.NumGC - gcBefore.NumGC)
	if newCycles <= 0 || len(gcAfter.Pause) == 0 {
		t.Fatalf("expected steady-state GC cycles > 0, got %d", newCycles)
	}
	recent := min(newCycles, len(gcAfter.Pause))
	pauses := make([]time.Duration, recent)
	copy(pauses, gcAfter.Pause[:recent])
	for i := 1; i < len(pauses); i++ {
		v := pauses[i]
		j := i
		for j > 0 && pauses[j-1] > v {
			pauses[j] = pauses[j-1]
			j--
		}
		pauses[j] = v
	}
	p99Idx := min(len(pauses)-1, int(float64(len(pauses))*0.99))
	p99Pause := pauses[p99Idx]
	if p99Pause >= 2*time.Millisecond {
		t.Fatalf("steady-state p99 GC STW pause = %v across %d cycles, want < 2ms", p99Pause, recent)
	}
	t.Logf("1 TiB L2Index (4,194,304 entries) + 4 GiB L1: /gc/scan/heap:bytes delta = %d B (%.1f KiB), steady-state p99 GC STW = %v (%d cycles)",
		scanDelta, float64(scanDelta)/1024.0, p99Pause, recent)

	runtime.KeepAlive(l1)
	runtime.KeepAlive(c)
}

func FuzzNVMeDecodeCorruptBytes(f *testing.F) {
	key := NewBlockKey(123, 456, 65536, 128, objstore.ClassIndex)
	validSlot := make([]byte, nvmePageSize)
	encodeSlot(validSlot, 7, key, bytes.Repeat([]byte{0xAB}, 128))
	f.Add(validSlot)

	validTrailer := make([]byte, segTrailerBytes)
	encodeSegTrailer(validTrailer, segTrailerHeader{
		SegID:      0,
		Generation: 3,
		Stream:     StreamHotControl,
		Queue:      QueueSmall,
		Count:      1,
	}, []slotDesc{{Key: key, PageOffset: 0, DataLen: 128, PayloadCRC: 1}})
	f.Add(validTrailer)

	f.Fuzz(func(_ *testing.T, raw []byte) {
		_ = verifySlot(raw, 7, key, 128)
		_, _, _ = decodeSegTrailer(raw, 0, 16368, nil)
		_, _ = ExtractLXPTSections(raw, 0, int64(len(raw)))
	})
}
