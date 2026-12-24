package wal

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

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestLocalWALGroupCommitReplayAndTruncate(t *testing.T) {
	dir := t.TempDir()
	pool := mem.NewBytePool("test-wal", 64<<20)

	var durableCount atomic.Int64
	w, err := OpenLocal(LocalConfig{
		Dir:            dir,
		BatchBytes:     64 << 10,
		CommitInterval: 3 * time.Millisecond,
		SegmentBytes:   128 << 10,
		MemPool:        pool,
		OnDurable: func(entries []DurableEntry) {
			durableCount.Add(int64(len(entries)))
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 16
	const perWorker = 25
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	var seqMu sync.Mutex
	seenSeqs := make(map[uint64]string, workers*perWorker)

	for g := range workers {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range perWorker {
				idx := fmt.Sprintf("idx_%d", gid%4)
				line := fmt.Appendf(nil, `{"g":%d,"i":%d,"pad":"xxxxxxxxxxxxxxxxxxxx"}`+"\n", gid, i)
				seq, err := w.Append(context.Background(), Record{
					Index: idx,
					AtNS:  int64(gid*1000 + i),
					Lines: line,
				})
				if err != nil {
					errs <- err
					return
				}
				seqMu.Lock()
				if prev, dup := seenSeqs[seq]; dup {
					seqMu.Unlock()
					errs <- fmt.Errorf("duplicate seq %d (%s vs %s)", seq, prev, string(line))
					return
				}
				seenSeqs[seq] = string(line)
				seqMu.Unlock()
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	total := workers * perWorker
	if durableCount.Load() != int64(total) {
		t.Fatalf("onDurable count=%d want %d", durableCount.Load(), total)
	}
	if w.DurableSeq() != uint64(total) {
		t.Fatalf("DurableSeq=%d want %d", w.DurableSeq(), total)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if pool.Used() != 0 {
		t.Fatalf("MemPool leaked %d bytes after Close", pool.Used())
	}

	// Reopen and replay everything from watermark 0.
	w2, err := OpenLocal(LocalConfig{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()

	replayed := make(map[uint64]string, total)
	var lastSeq uint64
	err = w2.Replay(context.Background(), 0, func(seq uint64, rec Record) error {
		if seq <= lastSeq {
			return fmt.Errorf("non-monotonic replay seq %d <= %d", seq, lastSeq)
		}
		lastSeq = seq
		replayed[seq] = string(rec.Lines)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(replayed) != total {
		t.Fatalf("replayed %d records want %d", len(replayed), total)
	}
	for seq, want := range seenSeqs {
		if replayed[seq] != want {
			t.Fatalf("seq %d mismatch: got %q want %q", seq, replayed[seq], want)
		}
	}

	// Replay with partial watermark skips earlier records.
	half := uint64(total / 2)
	skippedCount := 0
	err = w2.Replay(context.Background(), half, func(seq uint64, _ Record) error {
		if seq <= half {
			return fmt.Errorf("replayed seq %d <= watermark %d", seq, half)
		}
		skippedCount++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if skippedCount != total-int(half) {
		t.Fatalf("partial replay count=%d want %d", skippedCount, total-int(half))
	}

	// Truncate all segments up to total.
	if err := w2.TruncateBefore(context.Background(), uint64(total)); err != nil {
		t.Fatal(err)
	}
	if w2.SegmentCount() != 0 {
		t.Fatalf("SegmentCount=%d want 0 after full truncate", w2.SegmentCount())
	}
}

func TestLocalWALInitialSeqMonotonicAcrossTruncation(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenLocal(LocalConfig{Dir: dir, CommitInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	seq, err := w.Append(context.Background(), Record{Index: "main", Lines: []byte(`{"a":1}` + "\n")})
	if err != nil || seq != 1 {
		t.Fatalf("seq=%d err=%v", seq, err)
	}
	if err := w.TruncateBefore(context.Background(), seq); err != nil {
		t.Fatal(err)
	}
	_ = w.Close()

	// Reopen on empty wal dir with InitialSeq=500 -> next seq must be 501.
	w2, err := OpenLocal(LocalConfig{Dir: dir, InitialSeq: 500, CommitInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	seq2, err := w2.Append(context.Background(), Record{Index: "main", Lines: []byte(`{"a":2}` + "\n")})
	if err != nil {
		t.Fatal(err)
	}
	if seq2 != 501 {
		t.Fatalf("seq2=%d want 501", seq2)
	}
}

func TestLocalWALSyncFailureFailsClosedAndRecovers(t *testing.T) {
	dir := t.TempDir()
	var failSync atomic.Bool
	failSync.Store(true)
	var durableCalls atomic.Int32

	w, err := OpenLocal(LocalConfig{
		Dir:            dir,
		CommitInterval: time.Millisecond,
		OnDurable: func(_ []DurableEntry) {
			durableCalls.Add(1)
		},
		SyncFunc: func(f *os.File) error {
			if failSync.Load() {
				return errors.New("injected ENOSPC")
			}
			return fdatasyncFile(f)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	_, err = w.Append(context.Background(), Record{Index: "main", Lines: []byte(`{"fail":1}` + "\n")})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
	if durableCalls.Load() != 0 {
		t.Fatalf("OnDurable should not fire on failed sync")
	}

	// Recover disk and verify subsequent append succeeds cleanly on the same WAL.
	failSync.Store(false)
	seq, err := w.Append(context.Background(), Record{Index: "main", Lines: []byte(`{"ok":1}` + "\n")})
	if err != nil {
		t.Fatalf("append after recovery failed: %v", err)
	}
	if seq == 0 || durableCalls.Load() != 1 {
		t.Fatalf("seq=%d durableCalls=%d", seq, durableCalls.Load())
	}

	var replayed [][]byte
	if err := w.Replay(context.Background(), 0, func(_ uint64, rec Record) error {
		replayed = append(replayed, rec.Lines)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(replayed) != 1 || !bytes.Equal(replayed[0], []byte(`{"ok":1}`+"\n")) {
		t.Fatalf("replayed=%q want only ok record", replayed)
	}
}

func TestLocalWALTornTailRecoveryOnOpen(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenLocal(LocalConfig{Dir: dir, CommitInterval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := w.Append(context.Background(), Record{
			Index: "main",
			Lines: fmt.Appendf(nil, `{"n":%d}`+"\n", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	_ = w.Close()

	segPath := filepath.Join(dir, formatLocalSegmentName(1))
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// Append a partial LXWL frame header simulating crash mid-write.
	_, _ = f.Write([]byte("LXWL\x01\x01\x00\x00partial"))
	_ = f.Close()

	w2, err := OpenLocal(LocalConfig{Dir: dir})
	if err != nil {
		t.Fatalf("OpenLocal after torn tail: %v", err)
	}
	defer w2.Close()

	var count int
	if err := w2.Replay(context.Background(), 0, func(_ uint64, _ Record) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("replayed %d want 3", count)
	}
}

func TestLocalWALMixedSmallAndPrecompressedOrdering(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenLocal(LocalConfig{
		Dir:            dir,
		CommitInterval: 15 * time.Millisecond,
		BatchBytes:     4 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	largePad := strings.Repeat("x", 8192)
	const n = 24
	type wantRec struct {
		seq   uint64
		index string
		lines string
	}
	var (
		mu   sync.Mutex
		want = make(map[uint64]wantRec, n)
		wg   sync.WaitGroup
	)
	for i := range n {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := fmt.Sprintf(`{"id":%d}`+"\n", id)
			if id%2 == 1 {
				payload = fmt.Sprintf(`{"id":%d,"pad":"%s"}`+"\n", id, largePad)
			}
			idx := fmt.Sprintf("idx_%d", id%3)
			seq, wait, serr := w.Stage(context.Background(), Record{
				Index: idx,
				AtNS:  int64(1000 + id),
				Lines: []byte(payload),
			})
			if serr != nil {
				t.Errorf("stage %d: %v", id, serr)
				return
			}
			if werr := wait(); werr != nil {
				t.Errorf("wait %d: %v", id, werr)
				return
			}
			mu.Lock()
			want[seq] = wantRec{seq: seq, index: idx, lines: payload}
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	if len(want) != n {
		t.Fatalf("staged %d want %d", len(want), n)
	}

	var prev uint64
	got := 0
	if err := w.Replay(context.Background(), 0, func(seq uint64, rec Record) error {
		if seq <= prev {
			return fmt.Errorf("non-monotonic replay seq %d <= %d", seq, prev)
		}
		prev = seq
		exp, ok := want[seq]
		if !ok {
			return fmt.Errorf("unexpected seq %d", seq)
		}
		if rec.Index != exp.index || string(rec.Lines) != exp.lines {
			return fmt.Errorf("seq %d mismatch: got (%s,%d bytes) want (%s,%d bytes)",
				seq, rec.Index, len(rec.Lines), exp.index, len(exp.lines))
		}
		got++
		return nil
	}); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if got != n {
		t.Fatalf("replayed %d want %d", got, n)
	}
}
