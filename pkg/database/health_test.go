package database

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func TestUnavailableIndex(t *testing.T) {
	cfg := Config{Dir: t.TempDir()}
	db := openTest(t, cfg)
	for _, name := range []string{"good", "broken"} {
		if _, err := db.AppendLines(name, []byte("one")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	parts, err := filepath.Glob(filepath.Join(cfg.Dir, "broken", "*.part"))
	if err != nil || len(parts) != 1 {
		t.Fatalf("parts %v: %v", parts, err)
	}
	if err := os.Rename(parts[0], parts[0]+".saved"); err != nil {
		t.Fatal(err)
	}
	db = openTest(t, cfg)
	if !db.Health().IndexUnavailable {
		t.Fatal("missing part went unnoticed")
	}
	if _, err := db.AppendLines("broken", []byte("two")); err == nil {
		t.Fatal("accepted a write to an unavailable index")
	}
	if _, _, err := db.CreateIndex("broken", columnar.Settings{}); err == nil {
		t.Fatal("recreated an unavailable index")
	}
	c, err := query.Compile("source=broken")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(t.Context(), c, QueryOptions{}); err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("source=broken: %v", err)
	}
	// Multi-index query runs on healthy indexes and warns about the set-aside one.
	wc, err := query.Compile("source=`*`")
	if err != nil {
		t.Fatal(err)
	}
	res, err := db.Query(t.Context(), wc, QueryOptions{})
	if err != nil {
		t.Fatalf("source=*: %v", err)
	}
	if len(res.Maps()) != 1 {
		t.Fatalf("source=* rows: got %d, want 1", len(res.Maps()))
	}
	if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], "broken") || !strings.Contains(res.Warnings[0], "unavailable") {
		t.Fatalf("source=* warnings: got %v, want warning naming broken", res.Warnings)
	}
	if got := run(t, db, "source=good", QueryOptions{}); len(got) != 1 {
		t.Fatalf("good index: %v", got)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(parts[0]+".saved", parts[0]); err != nil {
		t.Fatal(err)
	}
	db = openTest(t, cfg)
	if db.Health().IndexUnavailable || len(run(t, db, "source=broken", QueryOptions{})) != 1 {
		t.Fatal("index unavailable after repair")
	}
}

func TestUnavailableIndexCorruptSettingsAndWALReplay(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, Config{Dir: dir})
	for _, name := range []string{"good", "badsettings"} {
		if _, err := db.AppendLines(name, []byte("event-"+name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt badsettings/settings.json without touching good.
	settingsPath := filepath.Join(dir, "badsettings", "settings.json")
	if err := os.WriteFile(settingsPath, []byte("{corrupt-json"), 0o644); err != nil {
		t.Fatal(err)
	}

	db = openTest(t, Config{Dir: dir})
	if !db.Health().IndexUnavailable || db.UnavailableIndexCount() != 1 {
		t.Fatalf("expected 1 unavailable index for corrupt settings, health=%+v", db.Health())
	}
	unavail := db.UnavailableIndexes()
	if len(unavail) != 1 || unavail[0].Name != "badsettings" || unavail[0].Error == "" {
		t.Fatalf("UnavailableIndexes = %+v", unavail)
	}
	if got := run(t, db, "source=good", QueryOptions{}); len(got) != 1 {
		t.Fatalf("good index rows = %d, want 1", len(got))
	}
}

func TestHealthBeforeFirstFlush(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "indexes")
	db := openTest(t, Config{Dir: dir})
	if _, err := db.AppendLines("../invalid", []byte("one")); err == nil || db.Health().WriteFailed {
		t.Fatal("invalid index name should fail without affecting health")
	}
	if err := os.Rename(dir, dir+".offline"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("web", []byte("one")); err == nil || !db.Health().WriteFailed {
		t.Fatal("missing directory did not cause a write failure")
	}
	if err := os.Rename(dir+".offline", dir); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("web", []byte("one")); err != nil || db.Health().WriteFailed {
		t.Fatalf("write after repair: %v", err)
	}
}

func TestRetentionPartialFailure(t *testing.T) {
	dir := t.TempDir()
	db := openTest(t, Config{Dir: dir, Retention: time.Hour})
	deadline := time.Now().Add(5 * time.Second)
	for db.RetentionStats().Passes == 0 {
		if time.Now().After(deadline) {
			t.Fatal("startup retention pass did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	for _, name := range []string{"good", "broken"} {
		if _, err := db.AppendLines(name, []byte("one")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	good, _ := db.Index("good")
	broken, _ := db.Index("broken")
	path := filepath.Join(dir, "broken")
	if err := os.Rename(path, path+".offline"); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(48 * time.Hour)
	db.expire(later)
	if err := os.Rename(path+".offline", path); err != nil {
		t.Fatal(err)
	}
	first := db.RetentionStats()
	if first.Passes != 2 || first.FailedPasses != 1 || !db.Health().RetentionFailed || first.LastFinished.IsZero() ||
		first.Events != 1 || first.Partitions != 1 || first.Bytes != good.Bytes {
		t.Fatalf("partial pass: %+v", first)
	}
	db.expire(later)
	recovered := db.RetentionStats()
	if recovered.Passes != 3 || recovered.FailedPasses != 1 || db.Health().RetentionFailed || recovered.LastFinished.Before(first.LastFinished) ||
		recovered.Events != 2 || recovered.Partitions != 2 || recovered.Bytes != good.Bytes+broken.Bytes {
		t.Fatalf("after recovery: %+v", recovered)
	}
	if events, size := db.RemovedBySize(); events != 0 || size != 0 {
		t.Fatalf("age removals counted as size removals: %d, %d", events, size)
	}
	if _, err := db.Drop("broken"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendLines("broken", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if st, ok := db.Index("broken"); !ok || st.Removed.Events != 0 || db.RetentionStats().Events != 2 {
		t.Fatalf("after recreating index: %+v", st)
	}
}
