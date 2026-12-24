package columnar_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/ir"
)

func TestColdLocalStatsRetentionSymlinkAndSetAside(t *testing.T) {
	t.Parallel()
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelError}))

	db, err := columnar.Open(columnar.Config{
		Dir:          hotDir,
		ColdLocalDir: coldDir,
		Logger:       logger,
		Store: colstore.StoreOptions{
			TimeField:     "ts",
			Partition:     24 * time.Hour,
			FlushInterval: time.Hour,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	day1 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 5, 2, 0, 0, 0, 0, time.UTC)
	appendDay := func(index string, day time.Time, count int) {
		t.Helper()
		var b strings.Builder
		for i := range count {
			fmt.Fprintf(&b, `{"ts":%q,"v":%d}`+"\n", day.Add(time.Duration(i)*time.Second).Format(time.RFC3339), i)
		}
		if _, err := db.AppendRows(index, []byte(b.String()), colstore.Intake{}); err != nil {
			t.Fatalf("AppendRows: %v", err)
		}
	}

	appendDay("web", day1, 50)
	appendDay("web", day2, 40)
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	stBefore, ok := db.Index("web")
	if !ok || stBefore.LocalHotBytes <= 0 || stBefore.LocalColdBytes != 0 {
		t.Fatalf("before move stats = %+v", stBefore)
	}

	// Move day 1 to cold_local.
	pst, err := db.MovePartition(context.Background(), "web", day1, manifest.LocationLocalCold)
	if err != nil {
		t.Fatalf("MovePartition: %v", err)
	}
	if pst.Tier != "cold_local" {
		t.Fatalf("partition tier = %q, want cold_local", pst.Tier)
	}

	stAfter, ok := db.Index("web")
	if !ok || stAfter.LocalHotBytes <= 0 || stAfter.LocalColdBytes <= 0 ||
		stAfter.LocalHotBytes+stAfter.LocalColdBytes != stAfter.Bytes {
		t.Fatalf("after move stats = %+v", stAfter)
	}

	// Verify cold files live under <cold_local_dir>/indexes/<ulid>/.
	idxID, hasID := db.IndexID("web")
	if !hasID || !manifest.IsValidULID(idxID) {
		t.Fatalf("expected valid ULID IndexID, got %q (%v)", idxID, hasID)
	}
	coldIndexPath := filepath.Join(coldDir, "indexes", idxID)
	if _, err := os.Stat(coldIndexPath); err != nil {
		t.Fatalf("expected cold index dir %s: %v", coldIndexPath, err)
	}

	// Create a symlinked index directory in hotDir to verify explicit error logging on reopen.
	symTarget := t.TempDir()
	if err := os.Symlink(symTarget, filepath.Join(hotDir, "symlinked")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Unmount cold volume and test fail policy.
	coldMoved := filepath.Join(t.TempDir(), "cold-moved")
	if err := os.Rename(coldDir, coldMoved); err != nil {
		t.Fatal(err)
	}
	_, err = columnar.Open(columnar.Config{
		Dir:                hotDir,
		ColdLocalDir:       coldDir,
		ColdLocalOnMissing: colstore.ColdOnMissingFail,
		Logger:             logger,
		Store: colstore.StoreOptions{
			TimeField:     "ts",
			Partition:     24 * time.Hour,
			FlushInterval: time.Hour,
		},
	})
	if !errors.Is(err, colstore.ErrColdVolumeUnavailable) || !strings.Contains(err.Error(), "storage.cold_local_dir") || !strings.Contains(err.Error(), "web") {
		t.Fatalf("fail policy error = %v, want ErrColdVolumeUnavailable naming storage.cold_local_dir and web", err)
	}
	if !strings.Contains(logBuf.String(), "symlinked index directory") {
		t.Fatalf("expected symlink error log, got: %s", logBuf.String())
	}

	// Test set_aside policy: starts degraded, queries hot day 2 cleanly, warns + rows_exact=false on full/cold span.
	degraded, err := columnar.Open(columnar.Config{
		Dir:                hotDir,
		ColdLocalDir:       coldDir,
		ColdLocalOnMissing: colstore.ColdOnMissingSetAside,
		Logger:             logger,
		Store: colstore.StoreOptions{
			TimeField:     "ts",
			Partition:     24 * time.Hour,
			FlushInterval: time.Hour,
		},
	})
	if err != nil {
		t.Fatalf("set_aside Open: %v", err)
	}
	if !degraded.HasUnavailableColdVolume() {
		t.Fatal("expected HasUnavailableColdVolume() == true")
	}

	// Unbounded scan spans missing cold day 1 -> warning + exact=false.
	planAll := &ir.Plan{Root: &ir.Scan{Sources: []ir.Source{{Name: "web"}}}}
	resAll, err := degraded.Query(context.Background(), planAll, columnar.Options{})
	if err != nil {
		t.Fatalf("Query all: %v", err)
	}
	total, exact := resAll.Total()
	if total != 40 || exact || len(resAll.Warnings) == 0 {
		t.Fatalf("query spanning cold: total=%d exact=%v warnings=%v", total, exact, resAll.Warnings)
	}

	// Scan narrowed to hot day 2 only -> no cold warning, exact=true.
	planHot := &ir.Plan{Root: &ir.Scan{
		Sources: []ir.Source{{Name: "web"}},
		Time:    &ir.TimeRange{Earliest: ir.AbsoluteBound(day2), Latest: ir.AbsoluteBound(day2.Add(24 * time.Hour))},
	}}
	resHot, err := degraded.Query(context.Background(), planHot, columnar.Options{})
	if err != nil {
		t.Fatalf("Query hot: %v", err)
	}
	totalHot, exactHot := resHot.Total()
	if totalHot != 40 || !exactHot || len(resHot.Warnings) != 0 {
		t.Fatalf("query hot only: total=%d exact=%v warnings=%v", totalHot, exactHot, resHot.Warnings)
	}
	if err := degraded.Close(); err != nil {
		t.Fatal(err)
	}

	// Remount cold volume, reopen, verify combined max_bytes retention drops cold day 1.
	if err := os.Rename(coldMoved, coldDir); err != nil {
		t.Fatal(err)
	}
	reopened, err := columnar.Open(columnar.Config{
		Dir:          hotDir,
		ColdLocalDir: coldDir,
		Logger:       logger,
		Store: colstore.StoreOptions{
			TimeField:     "ts",
			Partition:     24 * time.Hour,
			FlushInterval: time.Hour,
		},
	})
	if err != nil {
		t.Fatalf("reopen after remount: %v", err)
	}
	defer reopened.Close()

	stRestored, _ := reopened.Index("web")
	if stRestored.Rows != 90 || stRestored.LocalColdBytes <= 0 || stRestored.LocalHotBytes <= 0 {
		t.Fatalf("restored stats = %+v", stRestored)
	}

	// Set max_bytes slightly above hot bytes alone so retention drops oldest cold day 1.
	removed, err := reopened.ApplyRetention(time.Time{}, stRestored.LocalHotBytes+10)
	if err != nil {
		t.Fatalf("ApplyRetention: %v", err)
	}
	if len(removed) != 1 || !removed[0].Start.Equal(day1) || removed[0].Reason != "max_bytes" {
		t.Fatalf("retention removed = %+v, want cold day 1 by max_bytes", removed)
	}
	stPostRet, _ := reopened.Index("web")
	if stPostRet.LocalColdBytes != 0 || stPostRet.Rows != 40 {
		t.Fatalf("post-retention stats = %+v", stPostRet)
	}

	// Deleting index removes cold index directory too.
	if _, found, err := reopened.DeleteIndex("web"); err != nil || !found {
		t.Fatalf("DeleteIndex: found=%v err=%v", found, err)
	}
	if _, err := os.Stat(coldIndexPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected cold index dir removed after DeleteIndex, stat err = %v", err)
	}
}
