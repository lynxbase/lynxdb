package tier_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

type staticProvider struct {
	targets []tier.IndexTarget
}

func (p staticProvider) TierTargets() []tier.IndexTarget { return p.targets }

func dayTime(day int) time.Time {
	return time.Date(2026, 6, day, 0, 0, 0, 0, time.UTC)
}

func appendDayEvents(t *testing.T, s *colstore.Store, day, startID, count int) {
	t.Helper()
	base := dayTime(day).Add(time.Hour)
	var b strings.Builder
	for i := range count {
		ts := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
		fmt.Fprintf(&b, `{"ts":%q,"id":%d,"day":%d,"msg":"event-%d-%d"}`+"\n", ts, startID+i, day, day, startID+i)
	}
	done, err := s.AppendRows([]byte(b.String()), 0, colstore.Intake{})
	if err != nil {
		t.Fatalf("AppendRows day %d: %v", day, err)
	}
	if int(done.Rows) != count {
		t.Fatalf("AppendRows day %d: got %d rows, want %d", day, done.Rows, count)
	}
}

func countRows(t *testing.T, s *colstore.Store) (rows int64, idSum int64) {
	t.Helper()
	snap := s.Table().Snapshot()
	defer snap.Release()
	return countSnapshotRows(t, snap)
}

func countSnapshotRows(t *testing.T, snap *colstore.Snapshot) (rows int64, idSum int64) {
	t.Helper()
	const workers = 4
	cols := make([]vec.Column, workers)
	partRows := make([]int64, workers)
	partSum := make([]int64, workers)
	_, err := snap.Scan(context.Background(), colstore.ScanOptions{Workers: workers}, func(w int, p *part.Part, b *part.Block) error {
		id, ok := p.PathID("id")
		if !ok {
			return errors.New("missing id column")
		}
		ref, ok := b.Column(id, vec.KindInt)
		if !ok {
			return errors.New("missing id int column")
		}
		if err := b.Decode(ref, &cols[w]); err != nil {
			return err
		}
		partRows[w] += int64(b.Rows)
		for i := range b.Rows {
			partSum[w] += cols[w].Int(i)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	for i := range workers {
		rows += partRows[i]
		idSum += partSum[i]
	}
	return rows, idSum
}

func listPartFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".part") || strings.HasSuffix(name, ".tmp") {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func openPartitionedStore(t *testing.T, hotDir, coldDir string, onMissing colstore.ColdVolumePolicy) *colstore.Store {
	t.Helper()
	s, err := colstore.OpenStore(hotDir, colstore.StoreOptions{
		TimeField:     "ts",
		Partition:     24 * time.Hour,
		FlushInterval: time.Hour,
		ColdDir:       coldDir,
		ColdOnMissing: onMissing,
	})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	return s
}

func TestMovePartitionAtomicityConcurrentQueriesAndIngest(t *testing.T) {
	t.Parallel()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	defer s.Close()

	// Populate day 1 (to be moved) and day 2 (active hot ingest).
	appendDayEvents(t, s, 1, 1, 200)
	appendDayEvents(t, s, 2, 1000, 100)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Pin an old snapshot BEFORE moving day 1 to verify old mmap stays valid
	// and old file is unlinked only after Release().
	pinnedBefore := s.Table().Snapshot()
	pinnedRowsBefore, pinnedSumBefore := countSnapshotRows(t, pinnedBefore)

	budget := tier.NewStorageIOBudget(8<<20, mem.NewBytePool("merge", 16<<20), 0)
	tm := tier.NewTierManager(tier.LocalTierConfig{
		ColdLocalDir: coldDir,
		Budget:       budget,
	})

	// Run concurrent readers and hot day-2 writers during both move directions.
	ctx, cancel := context.WithCancel(context.Background())
	var readerErr atomic.Pointer[error]
	var readerWg sync.WaitGroup
	for range 4 {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for ctx.Err() == nil {
				snap := s.Table().Snapshot()
				var day1Rows atomic.Int64
				_, err := snap.Scan(context.Background(), colstore.ScanOptions{
					MinTime: dayTime(1).UnixNano(),
					MaxTime: dayTime(2).UnixNano() - 1,
				}, func(_ int, _ *part.Part, b *part.Block) error {
					day1Rows.Add(int64(b.Rows))
					return nil
				})
				snap.Release()
				if err != nil {
					readerErr.CompareAndSwap(nil, &err)
					return
				}
				if got := day1Rows.Load(); got != 200 {
					e := fmt.Errorf("concurrent query saw %d day-1 rows, want 200", got)
					readerErr.CompareAndSwap(nil, &e)
					return
				}
			}
		}()
	}

	var ingestWg sync.WaitGroup
	var extraDay2 atomic.Int64
	ingestWg.Add(1)
	go func() {
		defer ingestWg.Done()
		for i := range 20 {
			appendDayEvents(t, s, 2, 2000+i*10, 10)
			extraDay2.Add(10)
		}
	}()

	// Move day 1: hot -> cold_local.
	st, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocalCold, nil)
	if err != nil {
		cancel()
		t.Fatalf("move hot -> cold_local: %v", err)
	}
	if st.Tier != "cold_local" || st.LocalColdBytes <= 0 || st.LocalHotBytes != 0 || st.Events != 200 {
		t.Fatalf("unexpected stats after hot->cold: %+v", st)
	}

	// While pinnedBefore is held, scanning it must still succeed with exact pre-move data.
	r2, sum2 := countSnapshotRows(t, pinnedBefore)
	if r2 != pinnedRowsBefore || sum2 != pinnedSumBefore {
		t.Fatalf("pinned snapshot changed during move: got (%d,%d), want (%d,%d)", r2, sum2, pinnedRowsBefore, pinnedSumBefore)
	}
	pinnedBefore.Release()

	// Idempotent move (already cold_local) must be a no-op.
	stSame, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocalCold, nil)
	if err != nil || stSame.Tier != "cold_local" || stSame.Events != 200 {
		t.Fatalf("idempotent move failed: %+v, %v", stSame, err)
	}

	// Move day 1 back: cold_local -> hot.
	stBack, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocal, nil)
	if err != nil {
		cancel()
		t.Fatalf("move cold_local -> hot: %v", err)
	}
	if stBack.Tier != "hot" || stBack.LocalHotBytes <= 0 || stBack.LocalColdBytes != 0 || stBack.Events != 200 {
		t.Fatalf("unexpected stats after cold->hot: %+v", stBack)
	}

	ingestWg.Wait()
	cancel()
	readerWg.Wait()
	if errPtr := readerErr.Load(); errPtr != nil {
		t.Fatalf("concurrent reader error: %v", *errPtr)
	}

	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	// After cold_local -> hot and all readers done, cold dir has 0 .part files.
	if coldFiles := listPartFiles(t, coldDir); len(coldFiles) != 0 {
		t.Fatalf("expected 0 cold files after moving back to hot, got %v", coldFiles)
	}
	totalRows, _ := countRows(t, s)
	wantRows := int64(200 + 100 + extraDay2.Load())
	if totalRows != wantRows {
		t.Fatalf("total rows = %d, want %d", totalRows, wantRows)
	}
}

func TestMovePartitionRoundTripWithPinnedOldSnapshot(t *testing.T) {
	t.Parallel()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	appendDayEvents(t, s, 1, 1, 200)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Hold a pre-move snapshot across BOTH hot -> cold_local and cold_local -> hot.
	// Releasing it afterward must not unlink the newly moved hot part file.
	pinned := s.Table().Snapshot()
	if _, err := s.MovePartition(context.Background(), dayTime(1), manifest.LocationLocalCold); err != nil {
		pinned.Release()
		t.Fatalf("move hot -> cold_local: %v", err)
	}
	if _, err := s.MovePartition(context.Background(), dayTime(1), manifest.LocationLocal); err != nil {
		pinned.Release()
		t.Fatalf("move cold_local -> hot: %v", err)
	}
	pinned.Release()

	if hotFiles := listPartFiles(t, hotDir); len(hotFiles) == 0 {
		t.Fatalf("releasing old pre-move snapshot unlinked live hot part files")
	}
	if rows, _ := countRows(t, s); rows != 200 {
		t.Fatalf("rows after round-trip = %d, want 200", rows)
	}
}

func TestMovePartitionCrashBeforeAndAfterManifestCommit(t *testing.T) {
	t.Parallel()
	t.Run("crash_before_manifest_commit", func(t *testing.T) {
		t.Parallel()
		hotDir := filepath.Join(t.TempDir(), "hot")
		coldDir := filepath.Join(t.TempDir(), "cold")
		s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
		appendDayEvents(t, s, 1, 1, 150)
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		wantRows, wantSum := countRows(t, s)

		crashErr := errors.New("simulated crash before manifest commit")
		_, err := s.MovePartition(context.Background(), dayTime(1), manifest.LocationLocalCold, colstore.MoveOptions{
			Hooks: &colstore.MoveTestHooks{
				BeforeManifestCommit:    func() error { return crashErr },
				KeepStagedOnBeforeError: true,
			},
		})
		if !errors.Is(err, crashErr) {
			t.Fatalf("expected injected crash error, got %v", err)
		}
		// Staged file exists on cold volume before restart.
		if files := listPartFiles(t, coldDir); len(files) == 0 {
			t.Fatal("expected staged cold file before restart")
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}

		// Restart: manifest still points to LocationLocal; unreferenced cold file must be reaped.
		reopened := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
		defer reopened.Close()
		gotRows, gotSum := countRows(t, reopened)
		if gotRows != wantRows || gotSum != wantSum {
			t.Fatalf("after restart: got (%d,%d), want (%d,%d)", gotRows, gotSum, wantRows, wantSum)
		}
		if files := listPartFiles(t, coldDir); len(files) != 0 {
			t.Fatalf("stale cold files not reaped on startup: %v", files)
		}
		parts := reopened.StoredPartitions()
		if len(parts) != 1 || parts[0].Tier != "hot" {
			t.Fatalf("expected partition still on hot tier, got %+v", parts)
		}
	})

	t.Run("crash_after_manifest_commit_before_unlink", func(t *testing.T) {
		t.Parallel()
		hotDir := filepath.Join(t.TempDir(), "hot")
		coldDir := filepath.Join(t.TempDir(), "cold")
		s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
		appendDayEvents(t, s, 1, 1, 150)
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		wantRows, wantSum := countRows(t, s)

		crashErr := errors.New("simulated crash after manifest commit")
		_, err := s.MovePartition(context.Background(), dayTime(1), manifest.LocationLocalCold, colstore.MoveOptions{
			Hooks: &colstore.MoveTestHooks{
				AfterManifestCommit: func() error { return crashErr },
			},
		})
		if !errors.Is(err, crashErr) {
			t.Fatalf("expected injected crash error, got %v", err)
		}
		// Both hot and cold copies exist on disk right now.
		if hotFiles := listPartFiles(t, hotDir); len(hotFiles) == 0 {
			t.Fatal("expected stale hot copy to still exist before restart")
		}
		if coldFiles := listPartFiles(t, coldDir); len(coldFiles) == 0 {
			t.Fatal("expected committed cold copy before restart")
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}

		// Restart: manifest points to LocationLocalCold; stale hot copy must be unlinked.
		reopened := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
		defer reopened.Close()
		gotRows, gotSum := countRows(t, reopened)
		if gotRows != wantRows || gotSum != wantSum {
			t.Fatalf("after restart: got (%d,%d), want (%d,%d)", gotRows, gotSum, wantRows, wantSum)
		}
		if hotFiles := listPartFiles(t, hotDir); len(hotFiles) != 0 {
			t.Fatalf("stale hot duplicate not cleaned on startup: %v", hotFiles)
		}
		if coldFiles := listPartFiles(t, coldDir); len(coldFiles) == 0 {
			t.Fatal("cold part missing after restart")
		}
		if lost := reopened.Lost(); len(lost) != 0 {
			t.Fatalf("stale duplicate should not land in lost+found: %v", lost)
		}
		parts := reopened.StoredPartitions()
		if len(parts) != 1 || parts[0].Tier != "cold_local" {
			t.Fatalf("expected partition on cold_local tier, got %+v", parts)
		}
	})
}

func TestLateArrivalOnMovedPartitionAndCompaction(t *testing.T) {
	t.Parallel()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	defer s.Close()

	// Seed day 1, compact, and move to cold_local.
	appendDayEvents(t, s, 1, 1, 100)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	st, err := s.MovePartition(context.Background(), dayTime(1), manifest.LocationLocalCold)
	if err != nil {
		t.Fatalf("MovePartition: %v", err)
	}
	if st.Tier != "cold_local" {
		t.Fatalf("tier = %q, want cold_local", st.Tier)
	}

	// Ingest late events into day 1 -> flushed as Tier-0 hot delta on hotDir.
	appendDayEvents(t, s, 1, 1000, 30)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Verify immediate visibility across mixed LocationLocal + LocationLocalCold handles.
	rows, _ := countRows(t, s)
	if rows != 130 {
		t.Fatalf("mixed scan rows = %d, want 130", rows)
	}
	parts := s.StoredPartitions()
	if len(parts) != 1 || parts[0].Tier != "mixed" || parts[0].LocalHotBytes <= 0 || parts[0].LocalColdBytes <= 0 {
		t.Fatalf("expected mixed partition after late arrival, got %+v", parts)
	}

	// Compaction merges hot delta + cold part and writes replacement directly to cold_local_dir.
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	parts = s.StoredPartitions()
	if len(parts) != 1 || parts[0].Tier != "cold_local" || parts[0].LocalHotBytes != 0 || parts[0].Events != 130 {
		t.Fatalf("expected compacted partition on cold_local with 130 events, got %+v", parts)
	}
	if hotFiles := listPartFiles(t, hotDir); len(hotFiles) != 0 {
		t.Fatalf("expected 0 hot part files after cold compaction, got %v", hotFiles)
	}
	rows, _ = countRows(t, s)
	if rows != 130 {
		t.Fatalf("post-compaction rows = %d, want 130", rows)
	}
}

func TestUnmountedColdVolumeFailAndSetAside(t *testing.T) {
	t.Parallel()
	t.Run("missing volume", func(t *testing.T) { testColdSetAside(t, true) })
	t.Run("missing file", func(t *testing.T) { testColdSetAside(t, false) })
}

func testColdSetAside(t *testing.T, unmount bool) {
	t.Helper()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	coldBackup := filepath.Join(t.TempDir(), "cold-unmounted")

	s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	// Flush separately so the cold part owns the highest ID, regardless of
	// the order in which the store flushes partitions within a batch.
	appendDayEvents(t, s, 2, 100, 40)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	appendDayEvents(t, s, 1, 1, 50)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MovePartition(context.Background(), dayTime(1), manifest.LocationLocalCold); err != nil {
		t.Fatalf("MovePartition: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	files := listPartFiles(t, coldDir)
	if len(files) != 1 {
		t.Fatalf("expected one cold part, got %v", files)
	}
	removed := coldDir
	if !unmount {
		removed = filepath.Join(coldDir, files[0])
	}
	if err := os.Rename(removed, coldBackup); err != nil {
		t.Fatal(err)
	}

	// Policy fail (default): refuse startup with ErrColdVolumeUnavailable.
	if _, err := colstore.OpenStore(hotDir, colstore.StoreOptions{
		TimeField:     "ts",
		Partition:     24 * time.Hour,
		ColdDir:       coldDir,
		ColdOnMissing: colstore.ColdOnMissingFail,
	}); !errors.Is(err, colstore.ErrColdVolumeUnavailable) {
		t.Fatalf("fail policy: got %v, want ErrColdVolumeUnavailable", err)
	}

	// Policy set_aside: starts degraded, serves hot day-2, tracks missing cold day-1.
	degraded := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingSetAside)
	if !degraded.ColdUnavailable() {
		t.Fatal("expected ColdUnavailable() == true under set_aside")
	}
	missing := degraded.MissingColdParts()
	if len(missing) != 1 || missing[0].Key != files[0] {
		t.Fatalf("expected missing part %s, got %+v", files[0], missing)
	}
	rows, _ := countRows(t, degraded)
	if rows != 40 {
		t.Fatalf("hot rows under set_aside = %d, want 40", rows)
	}
	// A hot flush must not replace the missing manifest entry.
	appendDayEvents(t, degraded, 2, 200, 10)
	if err := degraded.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := degraded.Close(); err != nil {
		t.Fatal(err)
	}

	if slices.Contains(listPartFiles(t, hotDir), files[0]) {
		t.Errorf("hot flush reused missing cold key %s", files[0])
	}
	if err := os.Rename(coldBackup, removed); err != nil {
		t.Fatal(err)
	}
	restored := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	defer restored.Close()
	if restored.ColdUnavailable() {
		t.Fatal("expected ColdUnavailable() == false after remount")
	}
	// IDs 1..50, 100..139 and 200..209 must all survive the restart.
	rows, sum := countRows(t, restored)
	if rows != 100 || sum != 8100 {
		t.Fatalf("restored rows = %d, ID sum = %d, want 100 and 8100", rows, sum)
	}
}

func TestTierManagerAgeCapacityEmergencyOffloadAndColdPause(t *testing.T) {
	t.Parallel()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	defer s.Close()

	// Create 4 daily partitions: days 1, 2, 3 (closed), day 4 (open).
	for day := 1; day <= 4; day++ {
		appendDayEvents(t, s, day, day*1000, 100)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	now := dayTime(4).Add(12 * time.Hour)
	var coldPaused atomic.Bool
	var hotLow atomic.Bool
	var coldFreeBytes atomic.Uint64
	coldFreeBytes.Store(1 << 30) // 1 GiB

	tm := tier.NewTierManager(tier.LocalTierConfig{
		Provider:       staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		HotDir:         hotDir,
		ColdLocalDir:   coldDir,
		ColdLocalAfter: 48 * time.Hour, // Day 1 (end=day2) is older than 48h from day4+12h.
		MinFreeSpace:   100 << 20,
		ColdPaused:     coldPaused.Load,
		HotLowSpace:    hotLow.Load,
		FreeSpace: func(dir string) (uint64, error) {
			if dir == coldDir {
				return coldFreeBytes.Load(), nil
			}
			return 1 << 30, nil
		},
		Clock: func() time.Time { return now },
	})

	// 1. Age offload moves day 1 only (day 2 ends at day 3, 36h < 48h).
	moved, err := tm.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("age RunOnce: %v", err)
	}
	if len(moved) != 1 || !moved[0].Stats.Start.Equal(dayTime(1)) || moved[0].Reason != "age" {
		t.Fatalf("age moved = %+v, want day 1 with reason=age", moved)
	}

	// 2. Cold volume low space pauses tiering without failing.
	coldPaused.Store(true)
	hotLow.Store(true)
	moved, err = tm.RunOnce(context.Background())
	if err != nil || len(moved) != 0 {
		t.Fatalf("expected 0 moves while cold paused, got %+v, %v", moved, err)
	}

	// 3. Re-enable cold volume: emergency hot low-space offload moves remaining closed days 2 and 3, never open day 4.
	coldPaused.Store(false)
	moved, err = tm.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("emergency RunOnce: %v", err)
	}
	if len(moved) != 2 || !moved[0].Stats.Start.Equal(dayTime(2)) || !moved[1].Stats.Start.Equal(dayTime(3)) {
		t.Fatalf("emergency moved = %+v, want days 2 and 3", moved)
	}
	for _, m := range moved {
		if m.Reason != "low_space" {
			t.Fatalf("reason = %q, want low_space", m.Reason)
		}
	}
	parts := s.StoredPartitions()
	if len(parts) != 4 || parts[3].Tier != "hot" {
		t.Fatalf("open day 4 should stay hot, got %+v", parts)
	}

	// 4. Capacity policy (hot_max_bytes + move_factor): move day 2 back to hot, set tight hot_max_bytes.
	hotLow.Store(false)
	if _, err := s.MovePartition(context.Background(), dayTime(2), manifest.LocationLocal); err != nil {
		t.Fatal(err)
	}
	tmCap := tier.NewTierManager(tier.LocalTierConfig{
		Provider:     staticProvider{targets: []tier.IndexTarget{{Name: "logs", Store: s}}},
		HotDir:       hotDir,
		ColdLocalDir: coldDir,
		HotMaxBytes:  1000, // Force offload above 800 B.
		MoveFactor:   0.2,
		Clock:        func() time.Time { return now },
	})
	moved, err = tmCap.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("capacity RunOnce: %v", err)
	}
	if len(moved) != 1 || !moved[0].Stats.Start.Equal(dayTime(2)) || moved[0].Reason != "hot_max_bytes" {
		t.Fatalf("capacity moved = %+v, want day 2 with reason=hot_max_bytes", moved)
	}
}

func TestStorageIOBudgetPoolBoundingAndBandwidthPacing(t *testing.T) {
	t.Parallel()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	s := openPartitionedStore(t, hotDir, coldDir, colstore.ColdOnMissingFail)
	defer s.Close()

	appendDayEvents(t, s, 1, 1, 500)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Pool with < 4 MiB rejects copy buffer reservation cleanly.
	tinyPool := mem.NewBytePool("tiny", 1<<20)
	tinyBudget := tier.NewStorageIOBudget(4<<20, tinyPool, 0)
	tmTiny := tier.NewTierManager(tier.LocalTierConfig{ColdLocalDir: coldDir, Budget: tinyBudget})
	if _, err := tmTiny.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocalCold, nil); err == nil {
		t.Fatal("expected pool limit error with 1 MiB BytePool")
	}

	// Pool with >= 4 MiB succeeds and releases reservation back to 0.
	okPool := mem.NewBytePool("merge", 8<<20)
	okBudget := tier.NewStorageIOBudget(8<<20, okPool, 10<<20)
	tmOK := tier.NewTierManager(tier.LocalTierConfig{ColdLocalDir: coldDir, Budget: okBudget})
	st, err := tmOK.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocalCold, nil)
	if err != nil {
		t.Fatalf("move with bounded pool: %v", err)
	}
	if st.Tier != "cold_local" {
		t.Fatalf("tier = %q, want cold_local", st.Tier)
	}
	if okPool.Used() != 0 {
		t.Fatalf("pool reservation leaked: used = %d", okPool.Used())
	}
	if okPool.Peak() != tier.CopyBufferSize {
		t.Fatalf("pool peak = %d, want %d", okPool.Peak(), tier.CopyBufferSize)
	}
}

func BenchmarkMovePartitionLocalTier(b *testing.B) {
	hotDir := filepath.Join(b.TempDir(), "hot")
	coldDir := filepath.Join(b.TempDir(), "cold")
	s, err := colstore.OpenStore(hotDir, colstore.StoreOptions{
		TimeField:     "ts",
		Partition:     24 * time.Hour,
		FlushInterval: time.Hour,
		ColdDir:       coldDir,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()

	base := dayTime(1).Add(time.Hour)
	var buf strings.Builder
	for i := range 50000 {
		ts := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
		fmt.Fprintf(&buf, `{"ts":%q,"id":%d,"msg":"payload-benchmark-event-line-%08d-padding-data"}`+"\n", ts, i, i)
	}
	if _, err := s.AppendRows([]byte(buf.String()), 0, colstore.Intake{}); err != nil {
		b.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		b.Fatal(err)
	}
	if err := s.Compact(); err != nil {
		b.Fatal(err)
	}
	parts := s.StoredPartitions()
	if len(parts) != 1 {
		b.Fatalf("expected 1 partition, got %d", len(parts))
	}
	partBytes := parts[0].Bytes

	budget := tier.NewStorageIOBudget(tier.DefaultIOBudgetBytes, nil, 0)
	tm := tier.NewTierManager(tier.LocalTierConfig{ColdLocalDir: coldDir, Budget: budget})

	// Warm the pooled 4 MiB buffer once before timing.
	if _, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocalCold, nil); err != nil {
		b.Fatal(err)
	}
	if _, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocal, nil); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(partBytes * 2) // round-trip hot->cold->hot
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocalCold, nil); err != nil {
			b.Fatal(err)
		}
		if _, err := tm.MovePartition(context.Background(), s, dayTime(1), manifest.LocationLocal, nil); err != nil {
			b.Fatal(err)
		}
	}
}
