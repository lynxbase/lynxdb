package columnar

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/ppl"
)

func TestDeleteIndexKeepsPinnedQueryAcrossRecreation(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, _, err := db.Create("web", Settings{Partition: 2 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	if _, err := appendTo(db, "web", lines("web", 0, 3)); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := appendTo(db, "web", lines("web", 3, 2)); err != nil {
		t.Fatal(err)
	}
	before, _ := db.Index("web")
	const q = "source=web | stats count() as n, sum(n) as total"
	compiled, err := ppl.Compile(q)
	if err != nil {
		t.Fatal(err)
	}
	sources, err := db.querySources(t.Context(), compiled.Plan, "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { sources.release() }()
	got, found, err := db.DeleteIndex("web")
	if err != nil || !found || got.Events != 5 || got.Bytes != before.Bytes || got.Bytes == 0 {
		t.Fatalf("delete: %+v %v %v, before %+v", got, found, err, before)
	}
	if entries, err := os.ReadDir(cfg.Dir); err != nil || len(entries) != 0 {
		t.Fatalf("entries after unlink: %v, %v", entries, err)
	}
	if _, err := db.Query(t.Context(), compiled.Plan, Options{Now: testNow}); !errors.Is(err, ErrNoIndex) {
		t.Fatalf("new query: %v", err)
	}
	if _, err := appendTo(db, "web", lines("web", 42, 1)); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if st, ok := db.Index("web"); !ok || st.Settings.Partition != cfg.Store.Partition {
		t.Fatalf("recreated index: %+v", st)
	}
	res, err := Run(t.Context(), compiled.Plan, sources, Options{Now: testNow})
	if err != nil {
		t.Fatal(err)
	}
	if got := render(res.Maps()); got != "n=5 total=10" {
		t.Fatalf("pinned query: %s", got)
	}
	sources.release()
	sources = queryTables{}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := ask(t, reopened, q); got != "n=1 total=42" {
		t.Fatalf("new query: %s", got)
	}
}

func TestDeleteIndexFailedRenameKeepsStore(t *testing.T) {
	cfg := testConfig(t.TempDir())
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := appendTo(db, "web", lines("web", 0, 1)); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(cfg.Dir, "web")
	if err := os.Rename(dir, dir+".bak"); err != nil {
		t.Fatal(err)
	}
	_, found, err := db.DeleteIndex("web")
	if !found || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rename: %v %v", found, err)
	}
	if err := os.Rename(dir+".bak", dir); err != nil {
		t.Fatal(err)
	}
	if _, err := appendTo(db, "web", lines("web", 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := ask(t, db, "source=web | stats count() as n"); got != "n=2" {
		t.Fatal(got)
	}
}

func TestOpenReapsOnlyDeletedIndexDirectories(t *testing.T) {
	cfg := testConfig(t.TempDir())
	aside := deletedPrefix + rand.Text()
	keep := deletedPrefix + "notes"
	for _, dir := range []string{aside, keep} {
		path := filepath.Join(cfg.Dir, dir)
		if err := os.Mkdir(path, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "part"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if entries, err := os.ReadDir(cfg.Dir); err != nil || len(entries) != 1 || entries[0].Name() != keep {
		t.Fatalf("unexpected entries: %v %v", entries, err)
	}
}

func TestDeleteIndexRacingWithSync(t *testing.T) {
	db, err := Open(testConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for range 10 {
		if _, err := appendTo(db, "web", lines("web", 0, 50)); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := db.SyncIndex("web"); err != nil && !errors.Is(err, colstore.ErrClosed) && !errors.Is(err, os.ErrNotExist) {
				t.Errorf("sync: %v", err)
			}
		})
		got, found, err := db.DeleteIndex("web")
		wg.Wait()
		if err != nil || !found || got.Events != 50 {
			t.Fatalf("delete: %+v %v %v", got, found, err)
		}
	}
}
