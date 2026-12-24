package colstore

import (
	"bytes"
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/internal/panicerr"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

func checkWritePanic(t *testing.T, err error, frame string, before uint64) {
	t.Helper()
	p, ok := errors.AsType[*panicerr.Error](err)
	if !ok || p.Value != errInjected || !bytes.Contains(p.Stack, []byte(frame)) {
		t.Fatalf("want injected panic with %s on its stack, got %v", frame, err)
	}
	if got := panicerr.Total() - before; got != 1 {
		t.Fatalf("reported %d panics, want 1", got)
	}
}

func TestFlushPanicKeepsBufferedRows(t *testing.T) {
	for _, tc := range []struct {
		frame string
		match func(string) bool
	}{
		{"(*PartFile).seal", isPartFile},
		{"syncManifest", isManifest},
	} {
		t.Run(tc.frame, func(t *testing.T) {
			var fail atomic.Bool
			replaceSyncFile(t, func(f *os.File) error {
				if tc.match(f.Name()) && fail.CompareAndSwap(true, false) {
					panic(errInjected)
				}
				return nil
			})
			s, err := OpenStore(t.TempDir(), StoreOptions{MergeFanIn: -1, FlushInterval: -1, BlockRows: 16})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.Append(storeDocs(0, 500)); err != nil {
				t.Fatal(err)
			}
			before := panicerr.Total()
			fail.Store(true)
			checkWritePanic(t, s.Sync(), tc.frame, before)
			checkDirMatchesManifest(t, s.dir, "after flush panic")
			snap, err := s.ReadSnapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			rows, sum, _ := sumN(t, snap, ScanOptions{})
			snap.Release()
			if rows != 500 || sum != 499*500/2 {
				t.Fatalf("before retry: %d rows, sum %d", rows, sum)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if rows, sum := rowsAndSumOf(t, s.Table()); rows != 500 || sum != 499*500/2 {
				t.Fatalf("after retry: %d rows, sum %d", rows, sum)
			}
		})
	}
}

func TestMergePanicLeavesInputsReadable(t *testing.T) {
	skipSyncs(t)
	beforeMergeCommit = func(PartMeta) { panic(errInjected) }
	defer func() { beforeMergeCommit = nil }()
	s, err := OpenStore(t.TempDir(), StoreOptions{MergeFanIn: 2, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	before := panicerr.Total()
	for i := range 2 {
		if _, err := s.Append(storeDocs(i*500, 500)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	checkWritePanic(t, s.Settle(), "(*Store).mergeRuns", before)
	checkDirMatchesManifest(t, s.dir, "after merge panic")
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != 1000 || sum != 999*1000/2 {
		t.Fatalf("after merge panic: %d rows, sum %d", rows, sum)
	}
}

func TestLoadPanicDiscardsStagedRows(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(t.TempDir(), StoreOptions{BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	before := panicerr.Total()
	err = s.Load(t.Context(), 0, 2, func(l *Loader) error {
		if err := loadDocs(t, s, l, 0, 12, 100); err != nil {
			return err
		}
		panic(errInjected)
	})
	checkWritePanic(t, err, "TestLoadPanicDiscardsStagedRows", before)
	checkDirMatchesManifest(t, s.dir, "after load panic")
	if n := storedRows(t, s); n != 0 {
		t.Fatalf("failed load published %d rows", n)
	}
	if err := s.Load(t.Context(), 0, 1, func(l *Loader) error {
		return loadDocs(t, s, l, 0, 2, 100)
	}); err != nil {
		t.Fatal(err)
	}
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != 200 || sum != 199*200/2 {
		t.Fatalf("after retry: %d rows, sum %d", rows, sum)
	}
}

func TestRangeMergePanicAbortsOutputAndReturnsMemory(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(t.TempDir(), StoreOptions{
		MergeFanIn: -1, FlushInterval: -1, BlockRows: 128, SortKey: []string{"svc"},
		Part: part.Options{Dictionary: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := range 2 {
		if _, err := s.Append(storeDocs(i*500, 500)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	var fail atomic.Bool
	fail.Store(true)
	rm := rangeMerges{s: s, opts: s.opts.Part, runs: 2, before: func() error {
		if fail.CompareAndSwap(true, false) {
			panic(errInjected)
		}
		return nil
	}}
	for _, h := range snap.Parts() {
		rm.srcs = append(rm.srcs, h.Part)
	}
	if err := rm.plan(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	before := panicerr.Total()
	checkWritePanic(t, rm.run(t.Context(), s.cores), "(*rangeMerges).merge", before)
	budget := s.opts.MergeBudget
	if len(s.cores) != 0 || !budget.TryAcquire(budget.Limit()) {
		t.Fatal("range merge held on to a core or merge memory")
	}
	budget.Release(budget.Limit())
	checkDirMatchesManifest(t, s.dir, "after range merge panic")
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != 1000 || sum != 999*1000/2 {
		t.Fatalf("after range merge panic: %d rows, sum %d", rows, sum)
	}
}

func TestInterruptedBufferSortCannotPublishPartialRows(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(t.TempDir(), StoreOptions{MergeFanIn: -1, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Append(storeDocs(0, 100)); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(storeDocs(100, 100)); err != nil {
		t.Fatal(err)
	}
	// Remove one column's values so copying and sorting both panic.
	s.loadShards()[0].batch.Times = nil
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected a panic while copying the damaged buffer")
			}
		}()
		_, _ = s.ReadSnapshot(t.Context())
	}()
	// Sync needs every shard lock that the interrupted snapshot held.
	if _, ok := errors.AsType[*panicerr.Error](s.Sync()); !ok {
		t.Fatal("expected a panic while sorting the damaged buffer")
	}
	if err := s.Sync(); err == nil {
		t.Fatal("retried a potentially reordered batch")
	}
	if _, err := s.ReadSnapshot(t.Context()); err == nil {
		t.Fatal("read a potentially reordered batch")
	}
	if _, err := s.Append(storeDocs(200, 1)); err == nil {
		t.Fatal("accepted rows after a failed sort")
	}
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != 100 || sum != 99*100/2 {
		t.Fatalf("committed parts after sort panic: %d rows, sum %d", rows, sum)
	}
}
