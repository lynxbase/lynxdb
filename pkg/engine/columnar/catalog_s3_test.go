package columnar

import (
	"context"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestDBWithS3CatalogULIDLifecycleAndFencing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ms := objstore.NewMemStore()
	dataDir := t.TempDir()

	cat := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: ms})
	db, err := Open(Config{Dir: dataDir, Catalog: cat})
	if err != nil {
		t.Fatalf("Open with S3Catalog: %v", err)
	}

	if _, created, err := db.Create("events", Settings{Partition: time.Hour}); err != nil || !created {
		t.Fatalf("Create events: created=%v err=%v", created, err)
	}
	id1, ok := db.IndexID("events")
	if !ok || !manifest.IsValidULID(id1) {
		t.Fatalf("IndexID(events) = (%q, %v), want valid ULID", id1, ok)
	}
	if _, err := db.AppendRows("events", []byte(`{"msg":"hello"}`+"\n"), colstore.Intake{}); err != nil {
		t.Fatalf("AppendRows: %v", err)
	}
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	// Update retention via catalog CAS.
	ret := 24 * time.Hour
	if ok, err := db.SetRetention("events", &ret); err != nil || !ok {
		t.Fatalf("SetRetention: ok=%v err=%v", ok, err)
	}

	// Delete and recreate "events": must receive a distinct immutable ULID index_id.
	if _, found, err := db.DeleteIndex("events"); err != nil || !found {
		t.Fatalf("DeleteIndex: found=%v err=%v", found, err)
	}
	if _, created, err := db.Create("events", Settings{Partition: 2 * time.Hour}); err != nil || !created {
		t.Fatalf("re-Create events: created=%v err=%v", created, err)
	}
	id2, ok := db.IndexID("events")
	if !ok || !manifest.IsValidULID(id2) || id2 == id1 {
		t.Fatalf("recreated IndexID = %q, want distinct ULID from %q", id2, id1)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close db: %v", err)
	}
	_ = cat.Close()

	// Reopen DB from S3 catalog and verify active index resolves to id2.
	cat2 := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: ms, ForceTakeover: true})
	db2, err := Open(Config{Dir: dataDir, Catalog: cat2})
	if err != nil {
		t.Fatalf("reopen DB from S3Catalog: %v", err)
	}
	defer func() {
		_ = db2.Close()
		_ = cat2.Close()
	}()
	if gotID, ok := db2.IndexID("events"); !ok || gotID != id2 {
		t.Fatalf("reopened IndexID = (%q, %v), want (%q, true)", gotID, ok, id2)
	}
	if db2.WriterFenced() {
		t.Fatal("db2 unexpectedly marked WriterFenced")
	}

	// Fence cat2 by opening a higher-epoch catalog writer.
	cat3 := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: ms, ForceTakeover: true})
	if _, err := cat3.Open(ctx); err != nil {
		t.Fatalf("cat3 Open: %v", err)
	}
	defer cat3.Close()
	if _, _, err := db2.Create("after-fence", Settings{}); err == nil {
		t.Fatal("Create after fencing succeeded, want ErrFenced")
	}
	if !db2.WriterFenced() {
		t.Fatal("db2.WriterFenced() = false after catalog fencing, want true")
	}
}
