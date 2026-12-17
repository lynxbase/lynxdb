package database

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	for _, src := range []string{"source=broken", "source=`*`"} {
		c, err := query.Compile(src)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Query(t.Context(), c, QueryOptions{}); err == nil || !strings.Contains(err.Error(), "unavailable") {
			t.Fatalf("%s: %v", src, err)
		}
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
