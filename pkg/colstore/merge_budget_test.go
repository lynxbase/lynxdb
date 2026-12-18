package colstore

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDefaultMergeMemory(t *testing.T) {
	for _, tc := range []struct {
		cores int
		ram   uint64
		want  int64
	}{
		{32, 128 << 30, 32 << 30},
		{12, 32 << 30, 8 << 30},
		{2, 128 << 30, 2 << 30},
		{4, 512 << 20, 128 << 20},
		{4, 0, 2 << 30},
	} {
		if got := defaultMergeMemory(tc.cores, tc.ram); got != tc.want {
			t.Errorf("%d cores, %d RAM: got %d bytes, want %d", tc.cores, tc.ram, got, tc.want)
		}
	}
}

func TestCompactSplitsRunsByMemory(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(t.TempDir(), StoreOptions{
		SortKey: []string{"k"}, BlockRows: 64, MergeFanIn: -1, FlushInterval: -1, MergeMemory: 48 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const rows = 4096
	writeInterleavedRuns(t, s, rows, 8)
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if n, sum := rowsAndSumOf(t, s.Table()); n != rows || sum != rows*(rows-1)/2 || runsOf(s) != 1 {
		t.Fatalf("got %d rows, sum %d, %d runs", n, sum, runsOf(s))
	}
	if writesByTier(s)[2].Parts == 0 {
		t.Fatalf("all runs merged at once: %+v", s.Writes())
	}
}

func TestMergeTooLargePreservesInputs(t *testing.T) {
	skipSyncs(t)
	dir := t.TempDir()
	opts := StoreOptions{SortKey: []string{"k"}, BlockRows: 64, MergeFanIn: -1, FlushInterval: -1, MergeMemory: 1}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	writeInterleavedRuns(t, s, 128, 2)
	var memory *MergeMemoryError
	if err := s.Compact(); !errors.As(err, &memory) || memory.Limit != 1 || memory.Need <= memory.Limit {
		t.Fatalf("Compact = %v, want insufficient merge memory", err)
	}
	if runsOf(s) != 2 || len(s.Writes()) != 1 {
		t.Fatalf("unexpected writes: %+v", s.Writes())
	}
	if err := s.Close(); !errors.Is(err, ErrMergeMemory) {
		t.Fatal(err)
	}

	opts.MergeMemory = 1 << 20
	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if n, sum := rowsAndSumOf(t, s.Table()); n != 128 || sum != 128*127/2 || runsOf(s) != 1 {
		t.Fatalf("got %d rows, sum %d, %d runs", n, sum, runsOf(s))
	}
}

func TestLoadSplitsBeforePublication(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(t.TempDir(), StoreOptions{SortKey: []string{"svc"}, BlockRows: 64, MergeMemory: 40 << 10, BufferBytes: 1024, MergeFanIn: 32, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const rows = 900
	if err := s.Load(t.Context(), 0, 1, func(l *Loader) error {
		return loadDocs(t, s, l, 0, 9, 100)
	}); err != nil {
		t.Fatal(err)
	}
	if n, sum := rowsAndSumOf(t, s.Table()); n != rows || sum != rows*(rows-1)/2 {
		t.Fatalf("got %d rows, sum %d", n, sum)
	}
	if runsOf(s) < 2 || writesByTier(s)[1].Parts < 2 || writesByTier(s)[2].Parts != 0 {
		t.Fatalf("expected separate single-hop merges: %+v", s.Writes())
	}
}

func TestLoadMergeMemoryFailureAbortsFiles(t *testing.T) {
	skipSyncs(t)
	path := t.TempDir()
	s, err := OpenStore(path, StoreOptions{BlockRows: 64, MergeMemory: 1, BufferBytes: 1024, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Load(t.Context(), 0, 1, func(l *Loader) error {
		return loadDocs(t, s, l, 0, 4, 100)
	})
	if !errors.Is(err, ErrMergeMemory) || storedRows(t, s) != 0 {
		t.Fatalf("Load = %v, visible rows = %d", err, storedRows(t, s))
	}
	assertNoPartOrTmpFiles(t, path)
}

func TestCloseCancelsOnlyItsOwnMergeWaiters(t *testing.T) {
	skipSyncs(t)
	budget := NewMergeBudget(1 << 20)
	opts := StoreOptions{SortKey: []string{"k"}, MergeBudget: budget, MergeFanIn: -1, FlushInterval: -1}
	a, err := OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	b, err := OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := budget.acquire(t.Context(), budget.Limit()); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Store{a, b} {
		writeInterleavedRuns(t, s, 128, 2)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- b.Compact() }()
	waiting := make(chan error, 1)
	go func() { waiting <- a.Compact() }()
	for _, s := range []*Store{a, b} {
		for {
			s.mu.Lock()
			running := s.running
			s.mu.Unlock()
			if running > 0 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("no merge waiting for memory")
			case <-time.After(time.Millisecond):
			}
		}
	}
	within(t, "Close", func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("closed store still waiting")
	}
	select {
	case err := <-done:
		t.Fatalf("second store did not wait for memory: %v", err)
	default:
	}
	budget.Release(budget.Limit())
	select {
	case err := <-done:
		if err != nil || runsOf(b) != 1 {
			t.Fatalf("second store: %v, %d runs", err, runsOf(b))
		}
	case <-ctx.Done():
		t.Fatal("second store failed to resume")
	}
}

func TestDropRemovesMergeMemoryFailure(t *testing.T) {
	skipSyncs(t)
	s, err := OpenStore(t.TempDir(), StoreOptions{
		TimeField: "ts", Partition: time.Hour, MergeFanIn: -1, FlushInterval: -1, MergeMemory: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Append(timedDocs(0, 100, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(); !errors.Is(err, ErrMergeMemory) {
		t.Fatalf("Compact = %v", err)
	}
	if rows, err := s.DropBefore(int64(firstTimedHour+1) * int64(time.Hour)); err != nil || rows != 100 {
		t.Fatalf("DropBefore: %d rows, %v", rows, err)
	}
	if err := s.Compact(); err != nil {
		t.Fatalf("dropped partition still blocks compaction: %v", err)
	}
}

func TestPartitionDrainReleasesMemoryAcrossStores(t *testing.T) {
	skipSyncs(t)
	timeNow = func() time.Time { return time.Unix(firstTimedHour*3600, 0) }
	t.Cleanup(func() { timeNow = time.Now })
	opts := StoreOptions{TimeField: "ts", Partition: time.Hour, MergeFanIn: 2, FlushInterval: -1, MergeBudget: NewMergeBudget(32 << 10)}
	open := func() *Store {
		s, err := OpenStore(t.TempDir(), opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}
	a, b := open(), open()
	// The first store yields to a flush while holding the only memory
	// available for the second store's merge.
	a.flushWrites.Add(1)
	defer a.flushWrites.Add(-1)
	for _, s := range []*Store{a, b} {
		for i := range 2 {
			if _, err := s.Append(timedDocs(i*128, 128, 1)); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			running, _ := s.MergeState()
			if running != 0 && (s == b || len(s.cores) > 0) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("merge did not start")
			}
			time.Sleep(time.Millisecond)
		}
	}
	within(t, "DropBefore", func() {
		if rows, err := b.DropBefore(int64(firstTimedHour+1) * int64(time.Hour)); err != nil || rows != 256 {
			t.Errorf("dropped %d rows, %v", rows, err)
		}
	})
	if err := a.Settle(); err != nil || runsOf(a) != 1 {
		t.Fatal("first store still holds the merge reservation")
	}
}
