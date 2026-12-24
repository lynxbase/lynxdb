package backup_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/backup"
	"github.com/lynxbase/lynxdb/pkg/colstore/tier"
	"github.com/lynxbase/lynxdb/pkg/engine/columnar"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func seedBenchDB(b *testing.B, parts, rowsPerPart int) (*columnar.DB, int64) {
	b.Helper()
	db, err := columnar.Open(columnar.Config{
		Dir: b.TempDir(),
		Store: colstore.StoreOptions{
			FlushInterval: -1,
			MergeFanIn:    -1,
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	var payload bytes.Buffer
	for i := range rowsPerPart {
		fmt.Fprintf(&payload, `{"service":"checkout","host":"node-%02d","status":200,"latency_ms":%d,"msg":"benchmark-event-payload-0123456789abcdef-%d"}`+"\n",
			i%16, (i*13)%500, i)
	}
	data := payload.Bytes()
	for range parts {
		if _, err := db.AppendRows("bench", data, colstore.Intake{}); err != nil {
			b.Fatal(err)
		}
		if err := db.SyncIndex("bench"); err != nil {
			b.Fatal(err)
		}
	}
	st, ok := db.Index("bench")
	if !ok {
		b.Fatal("bench index missing")
	}
	return db, st.Bytes
}

func BenchmarkBackupLocalFull(b *testing.B) {
	db, totalBytes := seedBenchDB(b, 8, 4000)
	budget := tier.NewStorageIOBudget(32<<20, nil, 0)
	b.ReportAllocs()
	b.SetBytes(totalBytes)

	for b.Loop() {
		target := backup.Target{LocalDir: filepath.Join(b.TempDir(), "bkp")}
		if _, err := db.BackupIndexes(b.Context(), target, backup.Options{
			SyncBeforePin: false,
			Concurrency:   4,
		}, budget, nil, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBackupLocalIncremental(b *testing.B) {
	db, totalBytes := seedBenchDB(b, 10, 4000)
	budget := tier.NewStorageIOBudget(32<<20, nil, 0)
	target := backup.Target{LocalDir: filepath.Join(b.TempDir(), "bkp")}
	if _, err := db.BackupIndexes(b.Context(), target, backup.Options{
		SyncBeforePin: false,
		Concurrency:   4,
	}, budget, nil, nil); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(totalBytes)
	for b.Loop() {
		sum, err := db.BackupIndexes(b.Context(), target, backup.Options{
			SyncBeforePin: false,
			Concurrency:   4,
		}, budget, nil, nil)
		if err != nil {
			b.Fatal(err)
		}
		if sum.PartsCopied != 0 || sum.PartsReused != 10 {
			b.Fatalf("expected 100%% reuse, got copied=%d reused=%d", sum.PartsCopied, sum.PartsReused)
		}
	}
}

func BenchmarkVerifyLocal(b *testing.B) {
	db, totalBytes := seedBenchDB(b, 8, 4000)
	budget := tier.NewStorageIOBudget(32<<20, nil, 0)
	target := backup.Target{LocalDir: filepath.Join(b.TempDir(), "bkp")}
	sum, err := db.BackupIndexes(b.Context(), target, backup.Options{
		SyncBeforePin: false,
		Concurrency:   4,
	}, budget, nil, nil)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(totalBytes)
	for b.Loop() {
		if _, err := backup.Verify(b.Context(), target, backup.VerifyOptions{
			BackupID:    sum.BackupID,
			Concurrency: 4,
		}, budget); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRestoreLocal(b *testing.B) {
	db, totalBytes := seedBenchDB(b, 8, 4000)
	budget := tier.NewStorageIOBudget(32<<20, nil, 0)
	target := backup.Target{LocalDir: filepath.Join(b.TempDir(), "bkp")}
	sum, err := db.BackupIndexes(b.Context(), target, backup.Options{
		SyncBeforePin: false,
		Concurrency:   4,
	}, budget, nil, nil)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.SetBytes(totalBytes)
	for b.Loop() {
		dstDB, err := columnar.Open(columnar.Config{Dir: b.TempDir()})
		if err != nil {
			b.Fatal(err)
		}
		if _, err := backup.Restore(b.Context(), target, backup.RestoreOptions{
			BackupID:    sum.BackupID,
			Concurrency: 4,
		}, budget, nil, dstDB); err != nil {
			_ = dstDB.Close()
			b.Fatal(err)
		}
		_ = dstDB.Close()
	}
}

func BenchmarkBackupS3MemStore(b *testing.B) {
	db, totalBytes := seedBenchDB(b, 8, 4000)
	budget := tier.NewStorageIOBudget(32<<20, nil, 0)
	b.ReportAllocs()
	b.SetBytes(totalBytes)

	for b.Loop() {
		target := backup.Target{
			S3Prefix: "s3://bench/bkp",
			ObjStore: objstore.NewMemStore(),
		}
		if _, err := db.BackupIndexes(b.Context(), target, backup.Options{
			SyncBeforePin: false,
			Concurrency:   4,
		}, budget, nil, nil); err != nil {
			b.Fatal(err)
		}
	}
}
