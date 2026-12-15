package colstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

// storedRows returns the rows that a query sees in s now.
func storedRows(t *testing.T, s *Store) uint64 {
	t.Helper()
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	var rows uint64
	for _, h := range snap.Parts() {
		rows += h.Rows
	}

	return rows
}

// loadDocs puts batches of count documents each, numbered from first, and
// checks that none of them is visible before the load ends.
func loadDocs(t *testing.T, s *Store, l *Loader, first, batches, count int) error {
	t.Helper()
	for i := range batches {
		b := l.Batch()
		docs := storeDocs(first+i*count, count)
		for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
			if err := b.AddJSON([]byte(line), l.At); err != nil {
				t.Fatal(err)
			}
		}
		b.Bytes = len(docs)
		if err := l.Put(b); err != nil {
			return err
		}
		if n := storedRows(t, s); n != 0 {
			t.Fatalf("%d rows of an unfinished load are visible", n)
		}
	}

	return nil
}

func TestLoadPublishesItsRowsTogether(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	// A budget this small writes many runs before the load ends.
	s, err := OpenStore(path, StoreOptions{SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error { return loadDocs(t, s, l, 0, 40, 100) })
	if err != nil {
		t.Fatal(err)
	}
	if n := storedRows(t, s); n != 4000 {
		t.Fatalf("%d rows visible after the load, want 4000", n)
	}
	snap, _ := s.ReadSnapshot(context.Background())
	shapes := runShapes(t, snap)
	snap.Release()
	if len(shapes) < 4 {
		t.Fatalf("the load wrote %d runs; a small budget should write many", len(shapes))
	}
}

func TestLoadThatFailsKeepsNothing(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	s, err := OpenStore(path, StoreOptions{BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	broken := errors.New("row group 3: cut short")
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		if err := loadDocs(t, s, l, 0, 30, 100); err != nil {
			return err
		}

		return broken
	})
	if !errors.Is(err, broken) {
		t.Fatalf("Load = %v, want the error of fill", err)
	}
	if n := storedRows(t, s); n != 0 {
		t.Fatalf("%d rows of a failed load are visible", n)
	}
	entries, _ := os.ReadDir(path)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), partSuffix) || strings.HasSuffix(e.Name(), tmpSuffix) {
			t.Fatalf("a failed load left %s", e.Name())
		}
	}
	// A load after it stores its rows once.
	if err := s.Load(context.Background(), 0, 0, func(l *Loader) error { return loadDocs(t, s, l, 0, 3, 100) }); err != nil {
		t.Fatal(err)
	}
	if n := storedRows(t, s); n != 300 {
		t.Fatalf("%d rows after loading again, want 300", n)
	}
}

func TestLoadStopsWhenTheStoreCloses(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{BlockRows: 64, BufferBytes: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		if err := loadDocs(t, s, l, 0, 2, 100); err != nil {
			return err
		}
		go func() { closed <- s.Close() }()
		for i := 0; ; i++ {
			b := l.Batch()
			if err := b.AddJSON([]byte(`{"n":1}`), l.At); err != nil {
				t.Fatal(err)
			}
			b.Bytes = 1 << 10
			if err := l.Put(b); err != nil {
				return err
			}
		}
	})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Load = %v, want ErrClosed", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if err := s.Load(context.Background(), 0, 0, func(*Loader) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Load on a closed store = %v", err)
	}
}

func TestLoadOnOneCore(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// The producer and the writes of the runs take turns on the one core;
	// the producer gives it back before Put, which may wait for a write.
	err = s.Load(context.Background(), 0, 1, func(l *Loader) error {
		for i := range 20 {
			l.Enter()
			b := l.Batch()
			docs := storeDocs(i*100, 100)
			for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
				if err := b.AddJSON([]byte(line), l.At); err != nil {
					t.Fatal(err)
				}
			}
			b.Bytes = len(docs)
			l.Leave()
			if err := l.Put(b); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil || storedRows(t, s) != 2000 {
		t.Fatalf("Load = %v, %d rows", err, storedRows(t, s))
	}
}

func assertNoPartOrTmpFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), partSuffix) || strings.HasSuffix(e.Name(), tmpSuffix) {
			t.Fatalf("leftover file %s in %s", e.Name(), dir)
		}
	}
}

func writesByTier(s *Store) map[int]TierWrites {
	out := map[int]TierWrites{}
	for _, w := range s.Writes() {
		out[w.Tier] = w
	}

	return out
}

func loadWordBatch(t *testing.T, l *Loader, first, count int) error {
	t.Helper()
	words := []string{"error", "failed", "timeout", "payment", "order", "cache", "user", "retry", "refused", "upstream"}
	b := l.Batch()
	var nbytes int
	for i := first; i < first+count; i++ {
		line := fmt.Sprintf(`{"n":%d,"svc":"s%02d","msg":"%s %s %s req%x"}`,
			i, (i*7)%19, words[i%len(words)], words[(i*3)%len(words)], words[(i*5)%len(words)], uint64(i)*0x9e3779b97f4a7c15)
		if err := b.AddJSON([]byte(line), l.At); err != nil {
			t.Fatal(err)
		}
		nbytes += len(line) + 1
	}
	b.Bytes = nbytes

	return l.Put(b)
}

func TestLoadMergesStagedRunsInSingleHop(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	var mu sync.Mutex
	synced := map[string]int{}
	replaceSyncFile(t, func(f *os.File) error {
		mu.Lock()
		synced[f.Name()]++
		mu.Unlock()

		return nil
	})
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 4096, BufferBytes: 128 << 10, MergeFanIn: 8, FlushInterval: -1,
		Part: part.Options{NoWordIndex: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const batches, perBatch = 16, 1024
	const totalRows = batches * perBatch
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		for i := range batches {
			if err := loadWordBatch(t, l, i*perBatch, perBatch); err != nil {
				return err
			}
			if n := storedRows(t, s); n != 0 {
				t.Fatalf("%d rows visible before commitLoad", n)
			}
			if fw := s.flushWrites.Load(); fw != 0 {
				t.Fatalf("Load incremented flushWrites to %d", fw)
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	wantSum := int64(totalRows) * int64(totalRows-1) / 2
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != wantSum {
		t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, totalRows, wantSum)
	}

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	shapes := runShapes(t, snap)
	parts := snap.Parts()
	if len(parts) == 0 {
		snap.Release()
		t.Fatal("expected committed parts")
	}
	for _, h := range parts {
		if h.Tier != 1 {
			snap.Release()
			t.Fatalf("committed part run=%d has tier %d, want 1", h.Run, h.Tier)
		}
	}
	committedNames := make([]string, len(parts))
	s.dir.mu.Lock()
	for i, h := range parts {
		committedNames[i] = s.dir.live[h].name
	}
	s.dir.mu.Unlock()
	snap.Release()

	tiers := writesByTier(s)
	t0, t1, t2 := tiers[0], tiers[1], tiers[2]
	if t0.Parts <= int64(len(parts)) {
		t.Fatalf("expected fewer committed parts (%d) than Tier-0 parts (%d)", len(parts), t0.Parts)
	}
	if len(shapes) != 1 {
		t.Fatalf("got %d committed runs, want 1 single-hop merged run", len(shapes))
	}
	if t0.Rows != totalRows || t0.Indexed != 0 {
		t.Fatalf("tier 0 writes = %+v", t0)
	}
	if t1.Rows != totalRows || t1.Indexed == 0 || t1.Copied != 0 {
		t.Fatalf("tier 1 writes = %+v", t1)
	}
	if t2.Parts != 0 {
		t.Fatalf("unexpected tier 2 writes during single-hop load: %+v", t2)
	}

	// Only surviving Tier-1 files should have been synced (once each); disposable
	// Tier-0 .part.tmp files must never call syncFile.
	mu.Lock()
	defer mu.Unlock()
	tmpSynced := map[string]int{}
	for name, count := range synced {
		if strings.HasSuffix(name, tmpSuffix) {
			tmpSynced[filepath.Base(name)] = count
		}
	}
	if len(tmpSynced) != len(committedNames) {
		t.Fatalf("synced %d tmp files (%v), want %d surviving files (%v)", len(tmpSynced), tmpSynced, len(committedNames), committedNames)
	}
	for _, name := range committedNames {
		if got := tmpSynced[name+tmpSuffix]; got != 1 {
			t.Fatalf("surviving file %s synced %d times, want 1", name, got)
		}
	}
}

func TestLoadMergesStagedRunsWithoutWordIndex(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 4096, BufferBytes: 128 << 10, MergeFanIn: 8, FlushInterval: -1,
		Part: part.Options{NoWordIndex: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const batches, perBatch = 16, 1024
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		for i := range batches {
			if err := loadWordBatch(t, l, i*perBatch, perBatch); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	tiers := writesByTier(s)
	if tiers[1].Parts == 0 || tiers[1].Rows != batches*perBatch {
		t.Fatalf("expected tier 1 staged merge, got writes %+v", s.Writes())
	}
	for _, w := range s.Writes() {
		if w.Indexed != 0 {
			t.Fatalf("NoWordIndex store built word lists at tier %d: %+v", w.Tier, w)
		}
		if w.Tier >= 2 {
			t.Fatalf("unexpected tier %d write: %+v", w.Tier, w)
		}
	}
}

func TestLoadStreamingStagedMergesStaySingleHop(t *testing.T) {
	skipSyncs(t)
	// MergeBlocks=4 clamps loadFanIn to 4 while MergeFanIn=8 keeps background
	// merger from cascading the resulting <8 Tier-1 runs after commitLoad.
	path := filepath.Join(t.TempDir(), "store")
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, MergeBlocks: 4, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const batches, perBatch = 28, 100
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		return loadDocs(t, s, l, 0, batches, perBatch)
	})
	if err != nil {
		t.Fatal(err)
	}
	const totalRows = batches * perBatch
	wantSum := int64(totalRows) * int64(totalRows-1) / 2
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != wantSum {
		t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, totalRows, wantSum)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	shapes := runShapes(t, snap)
	snap.Release()
	if len(shapes) < 2 {
		t.Fatalf("got %d runs, want >= 2 Tier-1 runs from loadFanIn=4 streaming batches", len(shapes))
	}
	tier1Runs := 0
	for _, sh := range shapes {
		if sh.tier == 1 {
			tier1Runs++
		} else if sh.tier >= 2 {
			t.Fatalf("unexpected tier %d run after single-hop load", sh.tier)
		}
	}
	if tier1Runs < 2 {
		t.Fatalf("got %d tier-1 runs, want >= 2", tier1Runs)
	}
	tiers := writesByTier(s)
	if tiers[2].Parts != 0 {
		t.Fatalf("unexpected tier 2 writes: %+v", s.Writes())
	}
}

func TestLoadMultiPartitionMergesIndependently(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{
		TimeField: "ts", SortKey: []string{"svc"}, Partition: time.Hour,
		BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const (
		baseHour   = int64(480000)
		hourUs     = int64(time.Hour / time.Microsecond)
		partitions = 3
		batches    = 18
		perBatch   = 90
	)
	totalRows := int64(batches * perBatch)
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		for bi := range batches {
			b := l.Batch()
			var nbytes int
			for j := range perBatch {
				idx := bi*perBatch + j
				partIdx := int64(j % partitions)
				ts := (baseHour+partIdx)*hourUs + int64(idx)
				line := fmt.Sprintf(`{"ts":%d,"n":%d,"svc":"s%02d"}`, ts, idx, (idx*5)%11)
				if err := b.AddJSON([]byte(line), l.At); err != nil {
					t.Fatal(err)
				}
				nbytes += len(line) + 1
			}
			b.Bytes = nbytes
			if err := l.Put(b); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	wantSum := totalRows * (totalRows - 1) / 2
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != wantSum {
		t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, totalRows, wantSum)
	}

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	seenParts := map[int64]int{}
	for _, h := range snap.Parts() {
		if h.Tier != 1 {
			t.Fatalf("partition %d part has tier %d, want 1", h.Partition, h.Tier)
		}
		seenParts[h.Partition]++
		// Verify every row timestamp in h belongs strictly to h.Partition.
		lo := h.Partition * int64(time.Hour)
		hi := (h.Partition + 1) * int64(time.Hour)
		for bi := range h.NumBlocks() {
			_, minT, maxT := h.BlockStats(bi)
			if minT < lo || maxT >= hi {
				t.Fatalf("part of partition %d contains times [%d, %d] outside [%d, %d)", h.Partition, minT, maxT, lo, hi)
			}
		}
	}
	if len(seenParts) != partitions {
		t.Fatalf("saw %d partitions (%v), want %d", len(seenParts), seenParts, partitions)
	}
	if tiers := writesByTier(s); tiers[2].Parts != 0 {
		t.Fatalf("unexpected tier 2 writes: %+v", s.Writes())
	}
}

func TestLoadSingleRunDoesNotRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	var mu sync.Mutex
	synced := map[string]int{}
	replaceSyncFile(t, func(f *os.File) error {
		mu.Lock()
		synced[f.Name()]++
		mu.Unlock()

		return nil
	})
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 1 << 20, MergeFanIn: 8, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const count = 200
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		return loadDocs(t, s, l, 0, 1, count)
	})
	if err != nil {
		t.Fatal(err)
	}
	wantSum := int64(count) * int64(count-1) / 2
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != count || sum != wantSum {
		t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, count, wantSum)
	}
	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	parts := snap.Parts()
	if len(parts) == 0 {
		snap.Release()
		t.Fatal("expected at least 1 committed part")
	}
	for _, h := range parts {
		if h.Tier != 0 {
			snap.Release()
			t.Fatalf("single-run part has tier %d, want 0", h.Tier)
		}
	}
	committedNames := make([]string, len(parts))
	s.dir.mu.Lock()
	for i, h := range parts {
		committedNames[i] = s.dir.live[h].name
	}
	s.dir.mu.Unlock()
	snap.Release()

	tiers := writesByTier(s)
	if tiers[1].Parts != 0 || tiers[2].Parts != 0 {
		t.Fatalf("single-run load should not rewrite into tier 1/2: %+v", s.Writes())
	}
	mu.Lock()
	defer mu.Unlock()
	for _, name := range committedNames {
		if got := synced[filepath.Join(path, name+tmpSuffix)]; got != 1 {
			t.Fatalf("single-run surviving file %s synced %d times, want 1", name, got)
		}
	}
}

func TestLoadFailureAfterStagedMergesLeavesNothing(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, MergeBlocks: 4, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	broken := errors.New("row group 9: truncated")
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		// Feed batches until at least one streaming Tier-1 merge has completed
		// and populated l.merged, then add extra batches so l.staged also holds
		// remaining Tier-0 files when fill fails.
		for i := 0; i < 200; i++ {
			if err := loadDocs(t, s, l, i*100, 1, 100); err != nil {
				return err
			}
			if tiers := writesByTier(s); tiers[1].Parts > 0 {
				if err := loadDocs(t, s, l, (i+1)*100, 2, 100); err != nil {
					return err
				}

				return broken
			}
			time.Sleep(time.Millisecond)
		}

		return errors.New("staged merge never ran during fill")
	})
	if !errors.Is(err, broken) {
		t.Fatalf("Load = %v, want %v", err, broken)
	}
	if n := storedRows(t, s); n != 0 {
		t.Fatalf("%d rows visible after failed load", n)
	}
	assertNoPartOrTmpFiles(t, path)

	// Store remains usable for a subsequent load.
	if err := s.Load(context.Background(), 0, 0, func(l *Loader) error { return loadDocs(t, s, l, 0, 4, 100) }); err != nil {
		t.Fatal(err)
	}
	if n := storedRows(t, s); n != 400 {
		t.Fatalf("%d rows after follow-up load, want 400", n)
	}
}

func TestLoadContextCanceledMidMergeLeavesNothing(t *testing.T) {
	t.Run("during streaming merge", func(t *testing.T) {
		skipSyncs(t)
		path := filepath.Join(t.TempDir(), "store")
		s, err := OpenStore(path, StoreOptions{
			SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, MergeBlocks: 4, FlushInterval: -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan error, 1)
		go func() {
			done <- s.Load(ctx, 0, 0, func(l *Loader) error {
				for i := 0; ; i++ {
					if err := loadDocs(t, s, l, i*100, 1, 100); err != nil {
						return err
					}
					if tiers := writesByTier(s); tiers[1].Parts > 0 {
						cancel()
					} else if i >= 8 {
						time.Sleep(time.Millisecond)
					}
				}
			})
		}()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Load = %v, want context.Canceled", err)
			}
		case <-time.After(15 * time.Second):
			t.Fatal("Load did not stop promptly on context cancel")
		}
		if n := storedRows(t, s); n != 0 {
			t.Fatalf("%d rows visible after canceled load", n)
		}
		assertNoPartOrTmpFiles(t, path)
	})

	t.Run("during final merge", func(t *testing.T) {
		skipSyncs(t)
		path := filepath.Join(t.TempDir(), "store")
		s, err := OpenStore(path, StoreOptions{
			SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, FlushInterval: -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		// Hold the full block budget once fill returns so finish()'s final
		// merge deterministically enters mergeStagedRuns and waits in
		// blockBudget.acquireCtx until ctx is canceled.
		held := false
		defer func() {
			if held {
				s.blocks.release(s.opts.MergeBlocks)
			}
		}()

		err = s.Load(ctx, 0, 0, func(l *Loader) error {
			if err := loadDocs(t, s, l, 0, 6, 100); err != nil {
				return err
			}
			if !s.blocks.acquire(s.opts.MergeBlocks) {
				t.Fatal("could not acquire block budget")
			}
			held = true
			go func() {
				time.Sleep(10 * time.Millisecond)
				cancel()
			}()

			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Load = %v, want context.Canceled", err)
		}
		if n := storedRows(t, s); n != 0 {
			t.Fatalf("%d rows visible after canceled finish merge", n)
		}
		assertNoPartOrTmpFiles(t, path)
	})
}

func TestLoadIntoNonEmptyStorePreservesExistingParts(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed existing committed rows via Append + Sync.
	if _, err := s.Append(storeDocs(0, 300)); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	beforeSnap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	beforeRuns := map[uint64]bool{}
	for _, h := range beforeSnap.Parts() {
		beforeRuns[h.Run] = true
	}
	beforeSnap.Release()

	// A failed staged load leaves existing rows intact and leaves no .tmp files.
	broken := errors.New("boom")
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		for i := range 10 {
			b := l.Batch()
			docs := storeDocs(1000+i*100, 100)
			for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
				if err := b.AddJSON([]byte(line), l.At); err != nil {
					t.Fatal(err)
				}
			}
			b.Bytes = len(docs)
			if err := l.Put(b); err != nil {
				return err
			}
			if n := storedRows(t, s); n != 300 {
				t.Fatalf("saw %d rows during unfinished load, want only pre-existing 300", n)
			}
		}

		return broken
	})
	if !errors.Is(err, broken) {
		t.Fatalf("failed Load = %v, want %v", err, broken)
	}
	if n := storedRows(t, s); n != 300 {
		t.Fatalf("after failed load: %d rows, want 300", n)
	}
	entries, _ := os.ReadDir(path)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), tmpSuffix) {
			t.Fatalf("failed load left temp file %s", e.Name())
		}
	}

	// A successful staged load merges only its own staged runs into Tier-1 parts
	// and preserves the pre-existing committed run untouched.
	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		for i := range 12 {
			b := l.Batch()
			docs := storeDocs(300+i*100, 100)
			for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
				if err := b.AddJSON([]byte(line), l.At); err != nil {
					t.Fatal(err)
				}
			}
			b.Bytes = len(docs)
			if err := l.Put(b); err != nil {
				return err
			}
			if n := storedRows(t, s); n != 300 {
				t.Fatalf("saw %d rows during load, want only pre-existing 300", n)
			}
		}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	const totalRows = 1500
	wantSum := int64(totalRows) * int64(totalRows-1) / 2
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != wantSum {
		t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, totalRows, wantSum)
	}
	afterSnap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer afterSnap.Release()
	sawExisting, sawNewTier1 := false, false
	for _, h := range afterSnap.Parts() {
		if beforeRuns[h.Run] {
			sawExisting = true
		} else if h.Tier == 1 {
			sawNewTier1 = true
		}
	}
	if !sawExisting || !sawNewTier1 {
		t.Fatalf("sawExisting=%v sawNewTier1=%v, want both true", sawExisting, sawNewTier1)
	}
}

func TestLoadCloseMidStagedMergeLeavesNothing(t *testing.T) {
	skipSyncs(t)
	path := filepath.Join(t.TempDir(), "store")
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, MergeBlocks: 4, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}

	closed := make(chan error, 1)
	var closeOnce sync.Once
	done := make(chan error, 1)
	go func() {
		done <- s.Load(context.Background(), 0, 0, func(l *Loader) error {
			for i := 0; ; i++ {
				if err := loadDocs(t, s, l, i*100, 1, 100); err != nil {
					return err
				}
				if tiers := writesByTier(s); tiers[1].Parts > 0 {
					closeOnce.Do(func() {
						go func() { closed <- s.Close() }()
					})
				}
			}
		})
	}()

	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Load = %v, want ErrClosed", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Load did not stop promptly on Close")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Close deadlocked waiting for Load")
	}
	assertNoPartOrTmpFiles(t, path)
}

func TestLoadParkFailureLeavesNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store")
	replaceSyncFile(t, func(f *os.File) error {
		if strings.HasSuffix(f.Name(), tmpSuffix) {
			return errInjected
		}

		return nil
	})
	s, err := OpenStore(path, StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	err = s.Load(context.Background(), 0, 0, func(l *Loader) error {
		return loadDocs(t, s, l, 0, 16, 100)
	})
	if !errors.Is(err, errInjected) {
		t.Fatalf("Load = %v, want errInjected", err)
	}
	if n := storedRows(t, s); n != 0 {
		t.Fatalf("%d rows visible after park failure", n)
	}
	assertNoPartOrTmpFiles(t, path)
}

func TestLoadOnOneCoreWithStagedMerges(t *testing.T) {
	skipSyncs(t)
	// MergeBlocks limits each staged merge to four runs. Keep the eight
	// resulting runs below the background merge threshold after commit.
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 16, MergeBlocks: 4, FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	const batches, perBatch = 30, 100
	done := make(chan error, 1)
	go func() {
		done <- s.Load(context.Background(), 0, 1, func(l *Loader) error {
			for i := range batches {
				l.Enter()
				b := l.Batch()
				docs := storeDocs(i*perBatch, perBatch)
				for _, line := range strings.Split(strings.TrimSpace(string(docs)), "\n") {
					if err := b.AddJSON([]byte(line), l.At); err != nil {
						l.Leave()

						return err
					}
				}
				b.Bytes = len(docs)
				l.Leave()
				if err := l.Put(b); err != nil {
					return err
				}
			}

			return nil
		})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Load on 1 core with staged merges deadlocked")
	}

	const totalRows = batches * perBatch
	wantSum := int64(totalRows) * int64(totalRows-1) / 2
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != wantSum {
		t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, totalRows, wantSum)
	}
	tiers := writesByTier(s)
	if tiers[1].Parts == 0 || tiers[2].Parts != 0 {
		t.Fatalf("writes by tier = %+v, want tier 1 only (no tier 2)", s.Writes())
	}
}

func TestLoadWithSmallMergeBlocksBudget(t *testing.T) {
	for _, blocks := range []int{1, 3} {
		t.Run(fmt.Sprintf("MergeBlocks=%d", blocks), func(t *testing.T) {
			skipSyncs(t)
			s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{
				SortKey: []string{"svc"}, BlockRows: 64, BufferBytes: 8 << 10, MergeFanIn: 8, MergeBlocks: blocks, FlushInterval: -1,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			const batches, perBatch = 20, 100
			done := make(chan error, 1)
			go func() {
				done <- s.Load(context.Background(), 0, 0, func(l *Loader) error {
					return loadDocs(t, s, l, 0, batches, perBatch)
				})
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("Load with MergeBlocks=%d deadlocked", blocks)
			}
			const totalRows = batches * perBatch
			wantSum := int64(totalRows) * int64(totalRows-1) / 2
			if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != wantSum {
				t.Fatalf("rows=%d sum=%d, want %d and %d", rows, sum, totalRows, wantSum)
			}
			// The commit of the load kicks the merger, whose merge of the
			// load's runs may still hold units of the budget.
			if err := s.Settle(); err != nil {
				t.Fatal(err)
			}
			s.blocks.mu.Lock()
			free, total := s.blocks.free, s.blocks.total
			s.blocks.mu.Unlock()
			if free != total {
				t.Fatalf("block budget leaked: free=%d total=%d", free, total)
			}
		})
	}
}
