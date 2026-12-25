package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestLocalFSStoreConditionalWritesRangesAndTraversal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := &IOStats{}
	ctx = WithIOStats(ctx, st)

	root := filepath.Join(t.TempDir(), "lake-indexes", "otel")
	fsStore, err := NewLocalFSStore(root)
	if err != nil {
		t.Fatalf("NewLocalFSStore: %v", err)
	}

	// Reject path traversal and reserved names.
	for _, badKey := range []string{
		"",
		"/abs/path.lxidx",
		"../escape.lxidx",
		"v1/00aa/../../escape.lxidx",
		"v1/./a.lxidx",
		`v1\00aa\a.lxidx`,
		"v1/.lxtmp-fake",
		"v1/.lxlock.CURRENT",
	} {
		if _, err := fsStore.Put(ctx, badKey, strings.NewReader("x"), PutOptions{}); err == nil {
			t.Fatalf("expected error for invalid key %q", badKey)
		}
		if _, err := fsStore.LocalPath(badKey); err == nil {
			t.Fatalf("expected LocalPath error for invalid key %q", badKey)
		}
	}

	payload1 := []byte("abcdefghijklmnopqrstuvwxyz0123456789")
	crc1 := crc32.Checksum(payload1, crc32.MakeTable(crc32.Castagnoli))

	// Bad CRC32C is rejected without leaving files behind.
	if _, err := fsStore.PutIfNoneMatch(ctx, "v1/00a1/obj.lxidx", bytes.NewReader(payload1), PutOptions{
		CRC32C:    crc1 ^ 0xff,
		HasCRC32C: true,
	}); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("bad crc32c: got %v, want ErrChecksumMismatch", err)
	}
	if _, err := fsStore.Head(ctx, "v1/00a1/obj.lxidx"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Head after failed CRC put: got %v, want ErrNotFound", err)
	}

	// Initial PutIfNoneMatch succeeds; duplicate fails with ErrPreconditionFailed.
	m1, err := fsStore.PutIfNoneMatch(ctx, "v1/00a1/obj.lxidx", bytes.NewReader(payload1), PutOptions{
		ContentType:   "application/octet-stream",
		CRC32C:        crc1,
		HasCRC32C:     true,
		ContentLength: int64(len(payload1)),
	})
	if err != nil {
		t.Fatalf("PutIfNoneMatch initial: %v", err)
	}
	if m1.Size != int64(len(payload1)) || m1.ETag == "" {
		t.Fatalf("unexpected meta: %+v", m1)
	}

	if _, err := fsStore.PutIfNoneMatch(ctx, "v1/00a1/obj.lxidx", bytes.NewReader(payload1), PutOptions{}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("duplicate PutIfNoneMatch: got %v, want ErrPreconditionFailed", err)
	}

	// PutIfMatch fails on stale ETag and succeeds on matching ETag.
	if _, err := fsStore.PutIfMatch(ctx, "v1/00a1/obj.lxidx", "stale-etag", strings.NewReader("bad"), PutOptions{}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("PutIfMatch stale: got %v, want ErrPreconditionFailed", err)
	}
	payload2 := []byte("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")
	m2, err := fsStore.PutIfMatch(ctx, "v1/00a1/obj.lxidx", FormatETagHeader(m1.ETag), bytes.NewReader(payload2), PutOptions{})
	if err != nil {
		t.Fatalf("PutIfMatch valid: %v", err)
	}
	if m2.ETag == m1.ETag {
		t.Fatalf("expected distinct ETag after PutIfMatch, got %q", m2.ETag)
	}

	// GetRange, GetTail, and GetRangesCoalesced honor IfMatchETag.
	buf := make([]byte, 10)
	if _, err := fsStore.GetRange(ctx, "v1/00a1/obj.lxidx", ByteRange{Offset: 10, Length: 10}, buf, GetOptions{
		IfMatchETag: m1.ETag,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("GetRange stale etag: got %v, want ErrPreconditionFailed", err)
	}
	n, err := fsStore.GetRange(ctx, "v1/00a1/obj.lxidx", ByteRange{Offset: 10, Length: 10}, buf, GetOptions{
		IfMatchETag: m2.ETag,
	})
	if err != nil || n != 10 || string(buf) != "ABCDEFGHIJ" {
		t.Fatalf("GetRange valid: n=%d err=%v got=%q", n, err, string(buf))
	}

	tail, tailMeta, err := fsStore.GetTail(ctx, "v1/00a1/obj.lxidx", 6, GetOptions{IfMatchETag: m2.ETag})
	if err != nil || string(tail) != "UVWXYZ" || tailMeta.ETag != m2.ETag {
		t.Fatalf("GetTail: tail=%q meta=%+v err=%v", string(tail), tailMeta, err)
	}

	// Symlink escape inside root directory is rejected.
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	symlinkTarget := filepath.Join(fsStore.RootDir(), "v1", "00a1", "escape.lxidx")
	if err := os.Symlink(outsideFile, symlinkTarget); err == nil {
		if _, _, err := fsStore.Get(ctx, "v1/00a1/escape.lxidx", GetOptions{}); !errors.Is(err, ErrAccessDenied) {
			t.Fatalf("symlink Get: got %v, want ErrAccessDenied", err)
		}
		if _, err := fsStore.LocalPath("v1/00a1/escape.lxidx"); !errors.Is(err, ErrAccessDenied) {
			t.Fatalf("symlink LocalPath: got %v, want ErrAccessDenied", err)
		}
	}

	// List & ListAfter skip lock/temp files and sort lexicographically.
	for _, k := range []string{"v1/_lxidx_manifest/0001.bin", "v1/_lxidx_manifest/0002.bin", "v1/_lxidx_manifest/CURRENT"} {
		if _, err := fsStore.Put(ctx, k, strings.NewReader("data-"+k), PutOptions{}); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	var listed []string
	if err := fsStore.ListAfter(ctx, "v1/_lxidx_manifest/", "v1/_lxidx_manifest/0001.bin", func(om ObjectMeta) error {
		listed = append(listed, om.Key)
		return nil
	}); err != nil {
		t.Fatalf("ListAfter: %v", err)
	}
	if len(listed) != 2 || listed[0] != "v1/_lxidx_manifest/0002.bin" || listed[1] != "v1/_lxidx_manifest/CURRENT" {
		t.Fatalf("ListAfter = %v", listed)
	}

	if err := fsStore.DeleteBatch(ctx, []string{"v1/_lxidx_manifest/0001.bin", "v1/_lxidx_manifest/missing.bin"}); err != nil {
		t.Fatalf("DeleteBatch: %v", err)
	}
	if err := fsStore.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := fsStore.Head(ctx, "v1/00a1/obj.lxidx"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Head after Close: got %v, want ErrClosed", err)
	}
}

func TestLocalFSStoreConcurrentPutIfNoneMatchAndCAS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()

	// Open two distinct LocalFSStore instances pointing at the same directory
	// to exercise both in-process mutexes and OS-level hard-link / flock CAS.
	storeA, err := NewLocalFSStore(dir)
	if err != nil {
		t.Fatalf("NewLocalFSStore A: %v", err)
	}
	defer storeA.Close()

	storeB, err := NewLocalFSStore(dir)
	if err != nil {
		t.Fatalf("NewLocalFSStore B: %v", err)
	}
	defer storeB.Close()

	stores := []*LocalFSStore{storeA, storeB}

	// 1. 32 goroutines race PutIfNoneMatch on the same key: exactly 1 must win.
	const racers = 32
	var wins, conflicts atomic.Int64
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(racers)
	for i := range racers {
		go func(id int) {
			defer wg.Done()
			<-startGate
			payload := fmt.Sprintf("winner-%02d", id)
			_, err := stores[id%len(stores)].PutIfNoneMatch(ctx, "v1/abcd/race.lxidx", strings.NewReader(payload), PutOptions{})
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrPreconditionFailed):
				conflicts.Add(1)
			default:
				t.Errorf("racer %d unexpected error: %v", id, err)
			}
		}(i)
	}
	close(startGate)
	wg.Wait()

	if wins.Load() != 1 || conflicts.Load() != racers-1 {
		t.Fatalf("PutIfNoneMatch race: wins=%d conflicts=%d, want 1 and %d", wins.Load(), conflicts.Load(), racers-1)
	}

	// 2. 12 goroutines increment a CAS counter in v1/_lxidx_manifest/CURRENT
	// 15 times each across both store instances with zero lost updates.
	const casWorkers = 12
	const incrementsPerWorker = 15
	const currentKey = "v1/_lxidx_manifest/CURRENT"

	if _, err := storeA.PutIfNoneMatch(ctx, currentKey, strings.NewReader("0"), PutOptions{}); err != nil {
		t.Fatalf("seed CURRENT: %v", err)
	}

	wg.Add(casWorkers)
	for i := range casWorkers {
		go func(id int) {
			defer wg.Done()
			st := stores[id%len(stores)]
			for range incrementsPerWorker {
				for {
					data, meta, gerr := st.Get(ctx, currentKey, GetOptions{})
					if gerr != nil {
						t.Errorf("worker %d Get: %v", id, gerr)
						return
					}
					val, perr := strconv.Atoi(string(data))
					if perr != nil {
						t.Errorf("worker %d parse %q: %v", id, string(data), perr)
						return
					}
					next := strconv.Itoa(val + 1)
					_, uerr := st.PutIfMatch(ctx, currentKey, meta.ETag, strings.NewReader(next), PutOptions{})
					if uerr == nil {
						break
					}
					if !errors.Is(uerr, ErrPreconditionFailed) {
						t.Errorf("worker %d PutIfMatch: %v", id, uerr)
						return
					}
				}
			}
		}(i)
	}
	wg.Wait()

	finalData, _, err := storeB.Get(ctx, currentKey, GetOptions{})
	if err != nil {
		t.Fatalf("final Get: %v", err)
	}
	wantTotal := strconv.Itoa(casWorkers * incrementsPerWorker)
	if string(finalData) != wantTotal {
		t.Fatalf("final CAS counter = %q, want %q", string(finalData), wantTotal)
	}
}
