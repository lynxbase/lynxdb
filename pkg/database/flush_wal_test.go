package database

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/wal"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func countWALSegments(t *testing.T, walDir string) int {
	t.Helper()
	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("ReadDir(%s): %v", walDir, err)
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".lwal") {
			n++
		}
	}
	return n
}

func TestLargeFlushThresholdsWALWatermarkAndRecovery(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	walDir := filepath.Join(dataDir, "wal")

	openDB := func(flushInterval time.Duration, flushBytes, bufferBytes int64) *DB {
		t.Helper()
		db, err := Open(Config{
			Dir:               filepath.Join(dataDir, "indexes"),
			DataDir:           dataDir,
			RootPool:          mem.NewRootPool(256 << 20),
			Durability:        wal.DurabilityLocalWAL,
			WALDir:            walDir,
			WALSegmentBytes:   64 << 10, // rotate quickly so segment retention is observable
			WALCommitInterval: time.Millisecond,
			FlushInterval:     flushInterval,
			FlushBytes:        flushBytes,
			BufferBytes:       bufferBytes,
			FlushPartMinRows:  4096,
			FlushMaxParts:     2,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		return db
	}

	// Large flush window: WAL stays durable per commit_interval, while
	// WALWatermarkSeq does not advance and WAL segments accumulate until flush.
	db := openDB(time.Hour, 4<<20, 16<<20)

	var batch bytes.Buffer
	for i := range 600 {
		fmt.Fprintf(&batch, `{"_time":"2026-01-02T03:04:05Z","id":%d,"msg":"wal segment retention payload %04d"}`+"\n", i, i)
	}
	payload := batch.Bytes()

	var maxSeq uint64
	for range 4 {
		done, seq, err := db.AppendWithDurability(context.Background(), "logs", payload, colstore.Intake{}, wal.DurabilityLocalWAL)
		if err != nil {
			t.Fatalf("AppendWithDurability: %v", err)
		}
		if done.Rows != 600 {
			t.Fatalf("appended rows = %d, want 600", done.Rows)
		}
		if seq > maxSeq {
			maxSeq = seq
		}
	}

	// Buffered only: rows are immediately visible in Index stats, while
	// WALWatermarkSeq stays at 0 and multiple WAL segments remain on disk.
	idx, ok := db.Index("logs")
	if !ok || idx.Rows != 2400 {
		t.Fatalf("Index(logs) before flush = (%+v, %v), want 2400 visible rows", idx, ok)
	}
	if wm := db.core.WALWatermarkSeq("logs"); wm != 0 {
		t.Fatalf("WALWatermarkSeq before flush = %d, want 0", wm)
	}
	segsBefore := countWALSegments(t, walDir)
	if segsBefore < 2 {
		t.Fatalf("expected >= 2 retained WAL segments while flush is deferred, got %d", segsBefore)
	}

	// Hot-reload FlushBytes smaller than buffered payload so flush commits and
	// WALWatermarkSeq advances without explicit Sync.
	db.SetFlushPolicy(colstore.FlushPolicy{
		FlushInterval:    time.Hour,
		FlushBytes:       32 << 10,
		BufferBytes:      16 << 20,
		FlushPartMinRows: 4096,
		FlushMaxParts:    2,
	})

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if db.core.WALWatermarkSeq("logs") >= maxSeq {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if wm := db.core.WALWatermarkSeq("logs"); wm < maxSeq {
		t.Fatalf("WALWatermarkSeq after hot-reloaded FlushBytes = %d, want >= %d", wm, maxSeq)
	}

	// truncateWAL reclaims committed segments once watermark advances.
	db.truncateWAL(context.Background())
	segsAfter := countWALSegments(t, walDir)
	if segsAfter >= segsBefore {
		t.Fatalf("expected truncateWAL to reduce WAL segments from %d, still have %d", segsBefore, segsAfter)
	}

	// Verify FlushMaxParts=2 was respected on committed Tier-0 parts.
	snap, ok := db.Snapshot("logs")
	if !ok {
		t.Fatal("expected snapshot for logs")
	}
	if len(snap.Parts()) == 0 || len(snap.Parts()) > 2 {
		snap.Release()
		t.Fatalf("committed parts = %d, want in [1, 2]", len(snap.Parts()))
	}
	snap.Release()

	// Append one more batch that remains un-flushed in memory, verify it is
	// durable in the WAL before crash, then close cleanly and verify reopen.
	db.SetFlushPolicy(colstore.FlushPolicy{
		FlushInterval: time.Hour,
		FlushBytes:    16 << 20,
		BufferBytes:   16 << 20,
	})
	_, postSeq, err := db.AppendWithDurability(context.Background(), "logs", payload, colstore.Intake{}, wal.DurabilityLocalWAL)
	if err != nil {
		t.Fatalf("post-reload AppendWithDurability: %v", err)
	}
	if wm := db.core.WALWatermarkSeq("logs"); wm >= postSeq {
		t.Fatalf("WALWatermarkSeq = %d unexpectedly advanced to un-flushed seq %d", wm, postSeq)
	}
	// Simulate an unclean crash before flush: copy the un-flushed WAL segments
	// alongside the committed indexes directory (excluding un-flushed memory)
	// into a recovery directory and verify WAL replay restores all 3000 rows.
	crashDir := t.TempDir()
	copyTree(t, filepath.Join(dataDir, "indexes"), filepath.Join(crashDir, "indexes"))
	copyTree(t, walDir, filepath.Join(crashDir, "wal"))
	// Remove any lock files or staged tmp files if present.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	recovered, err := Open(Config{
		Dir:               filepath.Join(crashDir, "indexes"),
		DataDir:           crashDir,
		RootPool:          mem.NewRootPool(256 << 20),
		Durability:        wal.DurabilityLocalWAL,
		WALDir:            filepath.Join(crashDir, "wal"),
		WALSegmentBytes:   64 << 10,
		WALCommitInterval: time.Millisecond,
		FlushInterval:     time.Hour,
		FlushBytes:        4 << 20,
		BufferBytes:       16 << 20,
		FlushPartMinRows:  4096,
		FlushMaxParts:     2,
	})
	if err != nil {
		t.Fatalf("Open(crash recovery): %v", err)
	}
	defer recovered.Close()
	idxRec, ok := recovered.Index("logs")
	if !ok || idxRec.Rows != 3000 {
		t.Fatalf("after crash WAL replay Index(logs) = (%+v, %v), want 3000 rows", idxRec, ok)
	}

	// Reopen original cleanly-closed DB and verify all 3000 rows survived too.
	db2 := openDB(time.Hour, 4<<20, 16<<20)
	defer db2.Close()
	idx2, ok := db2.Index("logs")
	if !ok || idx2.Rows != 3000 {
		t.Fatalf("after reopen Index(logs) = (%+v, %v), want 3000 rows", idx2, ok)
	}
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
	if err != nil {
		t.Fatalf("copyTree(%s -> %s): %v", src, dst, err)
	}
}
