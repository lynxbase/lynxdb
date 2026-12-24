package backup_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/query"
)

func openColumnarTest(t *testing.T, dir string) *columnar.DB {
	t.Helper()
	db, err := columnar.Open(columnar.Config{
		Dir: dir,
		Store: colstore.StoreOptions{
			FlushInterval: 50 * time.Millisecond,
			MergeFanIn:    2,
		},
	})
	if err != nil {
		t.Fatalf("open columnar db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func queryCount(t *testing.T, db *columnar.DB, index string) int {
	t.Helper()
	c, err := query.Compile("source=" + index)
	if err != nil {
		t.Fatalf("compile query: %v", err)
	}
	res, err := db.Query(t.Context(), c.Plan, columnar.Options{})
	if err != nil {
		t.Fatalf("query %s: %v", index, err)
	}
	return len(res.Maps())
}

func TestOnlineBackupVerifyRestore_ConcurrentIngestAndCompaction(t *testing.T) {
	for _, kind := range []string{"local", "s3"} {
		t.Run(kind, func(t *testing.T) {
			srcDir := t.TempDir()
			srcDB := openColumnarTest(t, srcDir)

			indexes := []string{"alpha", "beta", "gamma", "delta"}
			const preRowsPerIndex = 200
			for _, idx := range indexes {
				var buf bytes.Buffer
				for i := range preRowsPerIndex {
					fmt.Fprintf(&buf, `{"idx":%q,"seq":%d,"phase":"pre","msg":"event-%s-%d"}`+"\n", idx, i, idx, i)
				}
				if _, err := srcDB.AppendRows(idx, buf.Bytes(), colstore.Intake{}); err != nil {
					t.Fatalf("seed %s: %v", idx, err)
				}
			}
			if err := srcDB.Sync(); err != nil {
				t.Fatalf("seed sync: %v", err)
			}

			// Continuously ingest and trigger compactions across all 4 indexes during backup.
			stopIngest := make(chan struct{})
			var ingestWG sync.WaitGroup
			var ingestErr atomic.Value
			for _, idx := range indexes {
				idx := idx
				ingestWG.Add(1)
				go func() {
					defer ingestWG.Done()
					for seq := preRowsPerIndex; ; seq++ {
						select {
						case <-stopIngest:
							return
						default:
						}
						line := fmt.Sprintf(`{"idx":%q,"seq":%d,"phase":"live","msg":"live-%s-%d"}`+"\n", idx, seq, idx, seq)
						if _, err := srcDB.AppendRows(idx, []byte(line), colstore.Intake{}); err != nil {
							ingestErr.Store(err)
							return
						}
						if seq%25 == 0 {
							_ = srcDB.SyncIndex(idx)
						}
					}
				}()
			}

			var target backup.Target
			if kind == "local" {
				target = backup.Target{LocalDir: filepath.Join(t.TempDir(), "bkp")}
			} else {
				target = backup.Target{
					S3Prefix: "s3://test-bucket/backups-root",
					ObjStore: objstore.NewMemStore(),
				}
			}

			budget := tier.NewStorageIOBudget(16<<20, nil, 0)
			sum, err := srcDB.BackupIndexes(t.Context(), target, backup.Options{
				SyncBeforePin: true,
				Concurrency:   4,
			}, budget, nil, nil)
			close(stopIngest)
			ingestWG.Wait()
			if err != nil {
				t.Fatalf("BackupIndexes: %v", err)
			}
			if v := ingestErr.Load(); v != nil {
				t.Fatalf("concurrent ingest error: %v", v)
			}
			if len(sum.Indexes) != len(indexes) || sum.PartsCopied == 0 {
				t.Fatalf("unexpected summary: %+v", sum)
			}

			// Offline Verify must pass with 0 errors.
			ver, err := backup.Verify(t.Context(), target, backup.VerifyOptions{Concurrency: 4}, budget)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if !ver.Verified || len(ver.Indexes) != len(indexes) {
				t.Fatalf("unexpected VerifyResult: %+v", ver)
			}

			// Restore all 4 indexes into a fresh server and assert exact event counts
			// matching what the backup recorded (and >= preRowsPerIndex).
			dstDB := openColumnarTest(t, t.TempDir())
			rsum, err := backup.Restore(t.Context(), target, backup.RestoreOptions{
				BackupID:    sum.BackupID,
				Concurrency: 4,
			}, budget, nil, dstDB)
			if err != nil {
				t.Fatalf("Restore into fresh DB: %v", err)
			}
			if len(rsum.Indexes) != len(indexes) {
				t.Fatalf("restored indexes = %d, want %d", len(rsum.Indexes), len(indexes))
			}
			for _, ix := range sum.Indexes {
				got := queryCount(t, dstDB, ix.Name)
				if uint64(got) != ix.Events || got < preRowsPerIndex {
					t.Fatalf("fresh restore index %s: got %d rows, want %d (>= %d)", ix.Name, got, ix.Events, preRowsPerIndex)
				}
			}

			// Live restore into the running source server under --as <clone>.
			cloneRes, err := backup.Restore(t.Context(), target, backup.RestoreOptions{
				BackupID:    sum.BackupID,
				Indexes:     []string{"alpha"},
				Rename:      map[string]string{"alpha": "alpha_clone"},
				Concurrency: 2,
			}, budget, nil, srcDB)
			if err != nil {
				t.Fatalf("live restore --as alpha_clone: %v", err)
			}
			if len(cloneRes.Indexes) != 1 || cloneRes.Indexes[0].Name != "alpha_clone" {
				t.Fatalf("unexpected clone result: %+v", cloneRes)
			}
			gotClone := queryCount(t, srcDB, "alpha_clone")
			if uint64(gotClone) != sum.Indexes[0].Events {
				t.Fatalf("alpha_clone rows = %d, want %d", gotClone, sum.Indexes[0].Events)
			}

			// Restoring over an existing index name must return ErrIndexExists without altering live data.
			_, conflictErr := backup.Restore(t.Context(), target, backup.RestoreOptions{
				BackupID: sum.BackupID,
				Indexes:  []string{"alpha"},
			}, budget, nil, srcDB)
			if !errors.Is(conflictErr, columnar.ErrIndexExists) {
				t.Fatalf("restore over existing index: got %v, want ErrIndexExists", conflictErr)
			}
		})
	}
}

func TestIncrementalDeduplication(t *testing.T) {
	for _, kind := range []string{"local", "s3"} {
		t.Run(kind, func(t *testing.T) {
			db, err := columnar.Open(columnar.Config{
				Dir: t.TempDir(),
				Store: colstore.StoreOptions{
					FlushInterval: -1,
					MergeFanIn:    -1, // keep flushed parts distinct so B2 reuses 100% of B1 parts
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			// Create 10 parts in index "events".
			for p := range 10 {
				var buf bytes.Buffer
				for i := range 100 {
					fmt.Fprintf(&buf, `{"batch":%d,"i":%d,"msg":"initial-data-%d-%d"}`+"\n", p, i, p, i)
				}
				if _, err := db.AppendRows("events", buf.Bytes(), colstore.Intake{}); err != nil {
					t.Fatal(err)
				}
				if err := db.SyncIndex("events"); err != nil {
					t.Fatal(err)
				}
			}

			var target backup.Target
			if kind == "local" {
				target = backup.Target{LocalDir: filepath.Join(t.TempDir(), "bkp")}
			} else {
				target = backup.Target{
					S3Prefix: "s3://inc-bucket/prefix",
					ObjStore: objstore.NewMemStore(),
				}
			}

			b1, err := db.BackupIndexes(t.Context(), target, backup.Options{SyncBeforePin: true, Concurrency: 4}, nil, nil, nil)
			if err != nil {
				t.Fatalf("B1: %v", err)
			}
			if b1.PartsCopied != 10 || b1.PartsReused != 0 {
				t.Fatalf("B1 = %+v, want PartsCopied=10 PartsReused=0", b1)
			}

			// Ingest 10% more events (1 new part).
			var buf bytes.Buffer
			for i := range 100 {
				fmt.Fprintf(&buf, `{"batch":10,"i":%d,"msg":"incremental-data-%d"}`+"\n", i, i)
			}
			if _, err := db.AppendRows("events", buf.Bytes(), colstore.Intake{}); err != nil {
				t.Fatal(err)
			}
			if err := db.SyncIndex("events"); err != nil {
				t.Fatal(err)
			}

			b2, err := db.BackupIndexes(t.Context(), target, backup.Options{SyncBeforePin: true, Concurrency: 4}, nil, nil, nil)
			if err != nil {
				t.Fatalf("B2: %v", err)
			}
			if b2.PartsReused != b1.PartsCopied || b2.PartsCopied != 1 {
				t.Fatalf("B2 incremental dedup failed: copied=%d reused=%d (B1 copied=%d)",
					b2.PartsCopied, b2.PartsReused, b1.PartsCopied)
			}
			if b2.BytesReused != b1.BytesCopied {
				t.Fatalf("B2 bytes_reused=%d want %d", b2.BytesReused, b1.BytesCopied)
			}

			// Both B1 and B2 must pass offline verification.
			for _, id := range []string{b1.BackupID, b2.BackupID} {
				if _, err := backup.Verify(t.Context(), target, backup.VerifyOptions{BackupID: id}, nil); err != nil {
					t.Fatalf("Verify(%s): %v", id, err)
				}
			}
		})
	}
}

func TestCorruptionAndCancellation(t *testing.T) {
	db := openColumnarTest(t, t.TempDir())
	if _, err := db.AppendRows("logs", []byte(`{"msg":"payload-check"}`+"\n"), colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	bkpDir := filepath.Join(t.TempDir(), "bkp")
	target := backup.Target{LocalDir: bkpDir}

	b1, err := db.BackupIndexes(t.Context(), target, backup.Options{SyncBeforePin: true}, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Cancel a second backup immediately -> B1 remains the only complete backup.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := db.BackupIndexes(cancelCtx, target, backup.Options{BackupID: "01JCANCELED000000000000000"}, nil, nil, nil); err == nil {
		t.Fatal("expected canceled backup to fail")
	}
	listed, err := backup.ListBackups(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].BackupID != b1.BackupID {
		t.Fatalf("listed backups after cancel = %+v, want only %s", listed, b1.BackupID)
	}

	// Flip 1 byte in a backed-up .part -> Verify and Restore both fail cleanly and leave no partial index.
	partFiles, err := filepath.Glob(filepath.Join(bkpDir, "parts", "*.part"))
	if err != nil || len(partFiles) != 1 {
		t.Fatalf("parts: %v %v", partFiles, err)
	}
	raw, err := os.ReadFile(partFiles[0])
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 0xFF
	if err := os.WriteFile(partFiles[0], raw, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, verr := backup.Verify(t.Context(), target, backup.VerifyOptions{BackupID: b1.BackupID}, nil); !errors.Is(verr, backup.ErrCorruptBackup) || !strings.Contains(verr.Error(), filepath.Base(partFiles[0])) {
		t.Fatalf("Verify on corrupted part: got %v, want ErrCorruptBackup naming %s", verr, filepath.Base(partFiles[0]))
	}

	dstDB := openColumnarTest(t, t.TempDir())
	if _, rerr := backup.Restore(t.Context(), target, backup.RestoreOptions{BackupID: b1.BackupID}, nil, nil, dstDB); !errors.Is(rerr, backup.ErrCorruptBackup) {
		t.Fatalf("Restore on corrupted part: got %v, want ErrCorruptBackup", rerr)
	}
	if names := dstDB.Names(); len(names) != 0 {
		t.Fatalf("failed restore left partial index(es): %v", names)
	}
}

func TestS3PrimaryServerSideCopyAndGCPin(t *testing.T) {
	memStore := objstore.NewMemStore()
	defer memStore.Close()

	// Verify S3Store.PinKeys blocks SweepGC on a retired part until released.
	now := time.Now().UTC()
	s3m := manifest.NewS3Store(manifest.S3Options{
		Store:         memStore,
		Prefix:        "indexes/pin-test",
		GCGracePeriod: 10 * time.Minute,
		Clock:         func() time.Time { return now },
	})
	if _, err := s3m.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s3m.Close()

	partKey := "indexes/pin-test/parts/01J00000000000000000000001.part"
	if _, err := memStore.Put(t.Context(), partKey, bytes.NewReader([]byte("dummy")), objstore.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s3m.Commit(t.Context(), manifest.CommitDelta{
		Add: []manifest.PartEntry{{Key: partKey, Location: manifest.LocationS3, Size: 5}},
	}); err != nil {
		t.Fatal(err)
	}
	// Pin the part for an in-flight backup, then retire it and advance clock past gc_grace_period.
	unpin := s3m.PinKeys([]string{partKey})
	if _, err := s3m.Commit(t.Context(), manifest.CommitDelta{
		Remove: []manifest.RetiredEntry{{Key: partKey, Location: manifest.LocationS3, Size: 5, RetiredAtMs: now.UnixMilli()}},
	}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)

	swept, err := s3m.SweepGC(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if swept != 0 {
		t.Fatalf("SweepGC purged %d pinned part(s), want 0", swept)
	}
	if _, err := memStore.Head(t.Context(), partKey); err != nil {
		t.Fatalf("pinned part disappeared during GC sweep: %v", err)
	}

	// Release pin -> SweepGC now purges the retired part.
	unpin()
	swept, err = s3m.SweepGC(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if swept != 1 {
		t.Fatalf("SweepGC after unpin purged %d, want 1", swept)
	}
}

func TestS3PrimaryOnlineBackupVerifyAndRestore(t *testing.T) {
	store := objstore.NewMemStore()
	defer store.Close()

	cat := manifest.NewS3Catalog(manifest.S3CatalogOptions{Store: store})
	if _, err := cat.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	db, err := columnar.Open(columnar.Config{
		Dir:         t.TempDir(),
		Catalog:     cat,
		StorageMode: colstore.StorageModeS3Primary,
		ObjStore:    store,
		Store: colstore.StoreOptions{
			FlushInterval: -1,
			MergeFanIn:    -1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	var payload bytes.Buffer
	for i := range 150 {
		fmt.Fprintf(&payload, `{"env":"prod","seq":%d,"msg":"s3-primary-row-%d"}`+"\n", i, i)
	}
	if _, err := db.AppendRows("metrics", payload.Bytes(), colstore.Intake{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}

	// Backup into the same object store under backups/ prefix -> exercises server-side CopyObject.
	target := backup.Target{
		S3Prefix: "s3://memstore/backups-s3primary",
		ObjStore: store,
	}
	sum, err := db.BackupIndexes(t.Context(), target, backup.Options{SyncBeforePin: true, Concurrency: 2}, nil, nil, nil)
	if err != nil {
		t.Fatalf("s3_primary BackupIndexes: %v", err)
	}
	if sum.PartsCopied == 0 {
		t.Fatalf("expected >= 1 copied part, got %+v", sum)
	}

	ver, err := backup.Verify(t.Context(), target, backup.VerifyOptions{BackupID: sum.BackupID}, nil)
	if err != nil || !ver.Verified {
		t.Fatalf("s3_primary Verify: res=%+v err=%v", ver, err)
	}

	// Restore under --as metrics_restored inside the live s3_primary DB.
	rsum, err := backup.Restore(t.Context(), target, backup.RestoreOptions{
		BackupID: sum.BackupID,
		Indexes:  []string{"metrics"},
		Rename:   map[string]string{"metrics": "metrics_restored"},
	}, nil, nil, db)
	if err != nil {
		t.Fatalf("s3_primary Restore: %v", err)
	}
	if len(rsum.Indexes) != 1 || rsum.Indexes[0].Events != 150 {
		t.Fatalf("unexpected s3_primary restore summary: %+v", rsum)
	}
	if got := queryCount(t, db, "metrics_restored"); got != 150 {
		t.Fatalf("s3_primary restored rows = %d, want 150", got)
	}
}
