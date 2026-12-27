package database

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func TestDBLocalWALReplayExactOnceAndIdleIndexTruncate(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	idxDir := filepath.Join(dataDir, "indexes")
	walDir := filepath.Join(dataDir, "wal")

	db, err := Open(Config{
		Dir:               idxDir,
		DataDir:           dataDir,
		Durability:        wal.DurabilityLocalWAL,
		WALCommitInterval: 2 * time.Millisecond,
		FlushInterval:     time.Hour, // keep buffered rows unflushed unless explicitly synced
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write to idxA and idxB; flush idxB only, leave idxA unflushed.
	var linesA, linesB []byte
	for i := range 20 {
		linesA = fmt.Appendf(linesA, `{"_time":%d,"id":%d,"idx":"a"}`+"\n", 1700000000000000000+int64(i)*1000, i)
	}
	for i := range 5 {
		linesB = fmt.Appendf(linesB, `{"_time":%d,"id":%d,"idx":"b"}`+"\n", 1700000000000000000+int64(i)*1000, i)
	}

	doneA, seqA, err := db.AppendWithDurability(context.Background(), "idx_a", linesA, colstore.Intake{}, wal.DurabilityLocalWAL)
	if err != nil || doneA.Rows != 20 || seqA == 0 {
		t.Fatalf("append idx_a: done=%+v seq=%d err=%v", doneA, seqA, err)
	}
	doneB, seqB, err := db.AppendWithDurability(context.Background(), "idx_b", linesB, colstore.Intake{}, wal.DurabilityLocalWAL)
	if err != nil || doneB.Rows != 5 || seqB <= seqA {
		t.Fatalf("append idx_b: done=%+v seq=%d err=%v", doneB, seqB, err)
	}

	// Flush idx_b to LXMF v1 (so idx_b has WALWatermarkSeq >= seqB), while idx_a stays unflushed!
	if err := db.SyncIndex("idx_b"); err != nil {
		t.Fatal(err)
	}

	// Simulate an unclean crash: close the WAL file handle directly without flushing idx_a
	// (we copy the wal dir before closing db so the un-truncated WAL survives).
	lw := db.localWAL.Load()
	if lw == nil {
		t.Fatal("expected active localWAL")
	}
	// Close db normally? No: copy idxDir + walDir while idx_a is still unflushed!
	crashDataDir := filepath.Join(root, "crash-copy")
	copyDir(t, dataDir, crashDataDir)
	_ = db.Close()

	// Reopen on crashDataDir: idx_b already committed seqB (must NOT duplicate!),
	// while idx_a was unflushed (must replay all 20 rows!).
	db2, err := Open(Config{
		Dir:               filepath.Join(crashDataDir, "indexes"),
		DataDir:           crashDataDir,
		Durability:        wal.DurabilityLocalWAL,
		WALCommitInterval: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer db2.Close()

	stA, ok := db2.Index("idx_a")
	if !ok || stA.Rows != 20 {
		t.Fatalf("idx_a after replay: ok=%v rows=%d want 20", ok, stA.Rows)
	}
	stB, ok := db2.Index("idx_b")
	if !ok || stB.Rows != 5 {
		t.Fatalf("idx_b after replay: ok=%v rows=%d want 5 (0 duplicates)", ok, stB.Rows)
	}

	// Idle index truncation check: idx_b stays idle while idx_a writes & flushes more rows.
	moreA := []byte(`{"_time":1700000001000000000,"id":999,"idx":"a"}` + "\n")
	if _, _, err := db2.AppendWithDurability(context.Background(), "idx_a", moreA, colstore.Intake{}, wal.DurabilityLocalWAL); err != nil {
		t.Fatal(err)
	}
	if err := db2.SyncIndex("idx_a"); err != nil {
		t.Fatal(err)
	}
	db2.truncateWAL(context.Background())
	if segs := db2.localWAL.Load().SegmentCount(); segs != 0 {
		t.Fatalf("expected 0 WAL segments after idle-index truncation, got %d (walDir=%s)", segs, walDir)
	}
}

func TestDBS3DurableWALAndBatchReplay(t *testing.T) {
	memStore := objstore.NewMemStore()
	defer memStore.Close()

	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	db, err := Open(Config{
		Dir:               filepath.Join(dataDir, "indexes"),
		DataDir:           dataDir,
		Durability:        wal.DurabilityS3Durable,
		WALObjStore:       memStore,
		WALCommitInterval: 2 * time.Millisecond,
		FlushInterval:     time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Test OTLP-style direct shred.Batch (including bodyless timestamp-only row).
	b := shred.NewBatch(shred.Options{})
	b.AddJSON([]byte(`{"_time":1700000000000000000,"severity_text":"INFO","resource":{"service":{"name":"api"}}}`), 1700000000000000000)
	b.AddJSON([]byte(`{"_time":1700000000001000000}`), 1700000000001000000)

	done, seq, err := db.AppendBatchWithDurability(context.Background(), "otlp_logs", b, wal.DurabilityS3Durable)
	if err != nil || done.Rows != 2 || seq == 0 {
		t.Fatalf("AppendBatchWithDurability: done=%+v seq=%d err=%v", done, seq, err)
	}

	// Simulate crash before flush by opening a fresh local dataDir against the same S3 WAL.
	freshDir := filepath.Join(root, "fresh-node")
	_ = db.s3WAL.Load().Close()
	db2, err := Open(Config{
		Dir:               filepath.Join(freshDir, "indexes"),
		DataDir:           freshDir,
		Durability:        wal.DurabilityS3Durable,
		WALObjStore:       memStore,
		WALCommitInterval: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("reopen on fresh node from S3 WAL: %v", err)
	}
	defer db2.Close()

	st, ok := db2.Index("otlp_logs")
	if !ok || st.Rows != 2 {
		t.Fatalf("otlp_logs after S3 WAL replay: ok=%v rows=%d want 2", ok, st.Rows)
	}
	_ = db.Close()
}

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	if err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBackpressurePrecedesWAL(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Config{Dir: filepath.Join(dir, "indexes"), DataDir: dir, Backpressure: colstore.BackpressureConfig{MaxParts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	lines := []byte("{\"a\":1}\n")
	if _, err := db.AppendObjects("a", lines); err != nil {
		t.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	done, seq, err := db.AppendWithDurability(t.Context(), "b", lines, colstore.Intake{}, wal.DurabilityLocalWAL)
	if colstore.IngestRetryAfter(err) == 0 || seq != 0 || done.Unprocessed != 1 {
		t.Fatalf("rows: %+v %d %v", done, seq, err)
	}
	_, seq, err = db.AppendMultiWithDurability(t.Context(), []DurableIndexInput{{Index: "a", Lines: lines}, {Index: "b", Lines: lines}}, wal.DurabilityLocalWAL)
	if colstore.IngestRetryAfter(err) == 0 || seq != 0 {
		t.Fatalf("multi: %d %v", seq, err)
	}
	_, seq, err = db.AppendBatchWithDurability(t.Context(), "a", &shred.Batch{Rows: 1}, wal.DurabilityLocalWAL)
	if colstore.IngestRetryAfter(err) == 0 || seq != 0 {
		t.Fatalf("batch: %d %v", seq, err)
	}
}
