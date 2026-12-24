package database

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestDualVolumeDiskPressureAndEmergencyOffload(t *testing.T) {
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	if err := os.MkdirAll(coldDir, 0o755); err != nil {
		t.Fatal(err)
	}

	var hotFree, coldFree atomic.Uint64
	hotFree.Store(10 << 30)  // 10 GiB
	coldFree.Store(10 << 30) // 10 GiB

	db := openTest(t, Config{
		Dir:           hotDir,
		ColdLocalDir:  coldDir,
		MinFreeSpace:  1 << 30, // 1 GiB
		Partition:     24 * time.Hour,
		FlushInterval: time.Hour,
	})
	db.freeSpaceFn = func(dir string) (uint64, error) {
		if strings.HasPrefix(filepath.Clean(dir), filepath.Clean(coldDir)) {
			return coldFree.Load(), nil
		}
		return hotFree.Load(), nil
	}
	db.checkSpace()

	// Seed two closed partitions (days 1 and 2 in the past).
	day1 := time.Now().UTC().AddDate(0, 0, -5).Truncate(24 * time.Hour)
	day2 := time.Now().UTC().AddDate(0, 0, -4).Truncate(24 * time.Hour)
	for _, day := range []time.Time{day1, day2} {
		var b strings.Builder
		for i := range 50 {
			fmt.Fprintf(&b, `{"_time":%q,"msg":"line-%d"}`+"\n", day.Add(time.Duration(i)*time.Second).Format(time.RFC3339), i)
		}
		if _, err := db.AppendObjects("web", []byte(b.String())); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	// 1. Cold volume drops below min_free_space:
	//    - Health().ColdVolumeLowSpace == true
	//    - Health().LowSpace == false (hot ingest keeps working!)
	//    - Tiering moves pause cleanly.
	coldFree.Store(100 << 20)
	db.checkSpace()
	h := db.Health()
	if !h.ColdVolumeLowSpace || h.LowSpace {
		t.Fatalf("cold low space health = %+v, want ColdVolumeLowSpace=true LowSpace=false", h)
	}
	if _, err := db.AppendObjects("web", []byte(`{"msg":"hot ingest keeps working"}`+"\n")); err != nil {
		t.Fatalf("hot ingest failed when only cold volume was low: %v", err)
	}
	if _, err := db.MovePartition(context.Background(), "web", day1, manifest.LocationLocalCold); !errors.Is(err, ErrLowSpace) {
		t.Fatalf("manual move to full cold volume: got %v, want ErrLowSpace", err)
	}
	moved, err := db.RunTieringOnce(context.Background())
	if err != nil || len(moved) != 0 {
		t.Fatalf("expected 0 moves while cold volume low, got %+v, %v", moved, err)
	}

	// 2. Cold volume recovers, hot volume drops below min_free_space:
	//    - Health().LowSpace == true (ingest paused)
	//    - Emergency offload moves closed hot partitions to cold_local_dir!
	coldFree.Store(10 << 30)
	hotFree.Store(100 << 20)
	db.checkSpace()
	h = db.Health()
	if !h.LowSpace || h.ColdVolumeLowSpace {
		t.Fatalf("hot low space health = %+v, want LowSpace=true ColdVolumeLowSpace=false", h)
	}
	if _, err := db.AppendObjects("web", []byte(`{"msg":"paused"}`+"\n")); !errors.Is(err, ErrLowSpace) {
		t.Fatalf("expected ErrLowSpace on hot pressure, got %v", err)
	}

	// Wait briefly for the emergency offload triggered by checkSpace().
	deadline := time.Now().Add(5 * time.Second)
	for {
		parts, err := db.ListPartitions(context.Background(), "web")
		if err != nil {
			t.Fatal(err)
		}
		coldCount := 0
		for _, p := range parts {
			if p.Tier == "cold_local" {
				coldCount++
			}
		}
		if coldCount >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("emergency offload did not move closed partitions in time: %+v", parts)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Hot volume space recovers -> ingest resumes.
	hotFree.Store(10 << 30)
	db.checkSpace()
	if db.Health().LowSpace {
		t.Fatal("expected LowSpace to clear after hot space recovered")
	}
}

func TestDatabaseUnmountedColdVolumeHealthAndWarnings(t *testing.T) {
	hotDir := filepath.Join(t.TempDir(), "hot")
	coldDir := filepath.Join(t.TempDir(), "cold")
	coldMoved := filepath.Join(t.TempDir(), "cold-moved")

	day1 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC)

	db, err := Open(Config{
		Dir:           hotDir,
		ColdLocalDir:  coldDir,
		Partition:     24 * time.Hour,
		FlushInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendObjects("web", []byte(fmt.Sprintf(`{"_time":%q,"k":"cold"}`+"\n"+`{"_time":%q,"k":"hot"}`+"\n",
		day1.Add(time.Hour).Format(time.RFC3339), day2.Add(time.Hour).Format(time.RFC3339)))); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.MovePartition(context.Background(), "web", day1, manifest.LocationLocalCold); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Rename(coldDir, coldMoved); err != nil {
		t.Fatal(err)
	}

	// Default fail policy refuses startup.
	if _, err := Open(Config{
		Dir:                hotDir,
		ColdLocalDir:       coldDir,
		ColdLocalOnMissing: colstore.ColdOnMissingFail,
		Partition:          24 * time.Hour,
	}); !errors.Is(err, colstore.ErrColdVolumeUnavailable) {
		t.Fatalf("fail policy Open = %v, want ErrColdVolumeUnavailable", err)
	}

	// set_aside starts degraded with ColdVolumeUnavailable=true and emits query warnings + exact=false.
	degraded, err := Open(Config{
		Dir:                hotDir,
		ColdLocalDir:       coldDir,
		ColdLocalOnMissing: colstore.ColdOnMissingSetAside,
		Partition:          24 * time.Hour,
	})
	if err != nil {
		t.Fatalf("set_aside Open: %v", err)
	}
	defer degraded.Close()

	if !degraded.Health().ColdVolumeUnavailable {
		t.Fatal("expected Health().ColdVolumeUnavailable == true")
	}
	c, err := query.Compile("source=web")
	if err != nil {
		t.Fatal(err)
	}
	res, err := degraded.Query(context.Background(), c, QueryOptions{})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	total, exact := res.Total()
	if total != 1 || exact || len(res.Warnings) == 0 {
		t.Fatalf("degraded query: total=%d exact=%v warnings=%v", total, exact, res.Warnings)
	}
}
