package colstore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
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

func TestMergeBudgetDelegatesToRootPoolMerge(t *testing.T) {
	skipSyncs(t)
	root := mem.NewRootPool(10 << 20) // Merge base = 2 MiB (20%), elastic = 4.5 MiB (45%)
	budget := NewMergeBudgetWithPool(root.Merge)

	if got, want := budget.BaseLimit(), int64(2<<20); got != want {
		t.Fatalf("BaseLimit = %d, want %d (20%% of 10 MiB)", got, want)
	}
	if got, want := budget.Limit(), int64(45*(10<<20)/100); got != want {
		t.Fatalf("Limit = %d, want %d (45%% elastic of 10 MiB)", got, want)
	}
	if budget.Pool() != root.Merge {
		t.Fatal("Pool() did not return RootPool.Merge")
	}

	// Verify explicit fixed limit disables elastic borrowing cleanly.
	fixedRoot := mem.NewRootPool(10 << 20)
	fixedRoot.ConfigureMergeLimit(2 << 20)
	fixedBudget := NewMergeBudgetWithPool(fixedRoot.Merge)
	if got, want := fixedBudget.Limit(), int64(2<<20); got != want {
		t.Fatalf("fixed Limit = %d, want %d", got, want)
	}
	if err := fixedBudget.acquire(t.Context(), 1<<20); err != nil {
		t.Fatalf("acquire 1 MiB: %v", err)
	}
	if got := fixedRoot.Merge.Used(); got != 1<<20 {
		t.Fatalf("RootPool.Merge.Used = %d, want 1 MiB", got)
	}
	if got := fixedBudget.Used(); got != 1<<20 {
		t.Fatalf("budget.Used = %d, want 1 MiB", got)
	}
	if !fixedBudget.TryAcquire(1 << 20) {
		t.Fatal("TryAcquire remaining 1 MiB failed")
	}
	if got := fixedRoot.Merge.Used(); got != 2<<20 {
		t.Fatalf("RootPool.Merge.Used = %d, want 2 MiB", got)
	}
	if fixedBudget.TryAcquire(1) {
		t.Fatal("TryAcquire exceeded fixed RootPool.Merge.Limit()")
	}

	// Verify coherent server-wide sum invariant across all four child pools.
	if err := fixedRoot.Ingest.Reserve(fixedRoot.Ingest.Limit()); err != nil {
		t.Fatalf("Ingest.Reserve: %v", err)
	}
	defer fixedRoot.Ingest.Release(fixedRoot.Ingest.Limit())
	if err := fixedRoot.Cache.Reserve(fixedRoot.Cache.Limit()); err != nil {
		t.Fatalf("Cache.Reserve: %v", err)
	}
	defer fixedRoot.Cache.Release(fixedRoot.Cache.Limit())
	if err := fixedRoot.Query.Reserve(fixedRoot.Query.Limit()); err != nil {
		t.Fatalf("Query.Reserve: %v", err)
	}
	defer fixedRoot.Query.Release(fixedRoot.Query.Limit())
	if got := fixedRoot.Used(); got > fixedRoot.EffectiveLimit {
		t.Fatalf("RootPool.Used() = %d > EffectiveLimit = %d", got, fixedRoot.EffectiveLimit)
	}

	// Blocked waiter resumes deterministically when bytes are released.
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- fixedBudget.acquire(t.Context(), 512<<10)
	}()
	select {
	case err := <-waitDone:
		t.Fatalf("waiter acquired while MergePool full: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	fixedBudget.Release(1 << 20)
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("waiter failed after release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter did not resume after release")
	}
	if got := fixedRoot.Merge.Used(); got != (1<<20)+(512<<10) {
		t.Fatalf("RootPool.Merge.Used = %d, want 1.5 MiB", got)
	}

	fixedBudget.Release(1 << 20)
	fixedBudget.Release(512 << 10)
	if got := fixedRoot.Merge.Used(); got != 0 {
		t.Fatalf("RootPool.Merge.Used = %d after full release, want 0", got)
	}
	if got := fixedRoot.Merge.Peak(); got != 2<<20 {
		t.Fatalf("RootPool.Merge.Peak = %d, want 2 MiB", got)
	}
}

func TestMergeBudgetWithPoolBlocksAcrossStoresAndRespectsLimit(t *testing.T) {
	skipSyncs(t)
	root := mem.NewRootPool(5 << 20) // Merge limit = 1 MiB
	budget := NewMergeBudgetWithPool(root.Merge)
	opts := StoreOptions{SortKey: []string{"k"}, BlockRows: 64, MergeBudget: budget, MergeFanIn: -1, FlushInterval: -1}

	const nStores = 4
	stores := make([]*Store, nStores)
	for i := range stores {
		s, err := OpenStore(t.TempDir(), opts)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		writeInterleavedRuns(t, s, 512, 4)
		stores[i] = s
	}

	stopPoll := make(chan struct{})
	var maxObserved int64
	var pollWG sync.WaitGroup
	pollWG.Add(1)
	go func() {
		defer pollWG.Done()
		for {
			select {
			case <-stopPoll:
				return
			default:
				if used := root.Merge.Used(); used > maxObserved {
					maxObserved = used
				}
				time.Sleep(100 * time.Microsecond)
			}
		}
	}()

	var wg sync.WaitGroup
	errs := make(chan error, nStores)
	for _, s := range stores {
		wg.Add(1)
		go func(st *Store) {
			defer wg.Done()
			errs <- st.Compact()
		}(s)
	}
	wg.Wait()
	close(stopPoll)
	pollWG.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("Compact failed: %v", err)
		}
	}
	if root.Merge.Used() != 0 {
		t.Fatalf("RootPool.Merge.Used = %d after compactions finished, want 0", root.Merge.Used())
	}
	if root.Merge.Peak() == 0 {
		t.Fatal("expected RootPool.Merge.Peak > 0 during compaction")
	}
	if root.Merge.Peak() > root.Merge.ElasticLimit() {
		t.Fatalf("RootPool.Merge.Peak %d exceeded ElasticLimit %d", root.Merge.Peak(), root.Merge.ElasticLimit())
	}
	if maxObserved > root.Merge.ElasticLimit() {
		t.Fatalf("observed Merge.Used %d exceeded ElasticLimit %d", maxObserved, root.Merge.ElasticLimit())
	}
}

func TestMergeBudgetNeverExceedsExternalPoolReservation(t *testing.T) {
	root := mem.NewRootPool(5 << 20) // Merge base = 1 MiB, elastic = 2.25 MiB
	root.ConfigureMergeLimit(1 << 20)
	budget := NewMergeBudgetWithPool(root.Merge)

	// External reservation consumes 768 KiB directly from RootPool.Merge.
	if err := root.Merge.Reserve(768 << 10); err != nil {
		t.Fatal(err)
	}
	if budget.TryAcquire(512 << 10) {
		t.Fatal("TryAcquire must not exceed remaining RootPool.Merge headroom")
	}
	if !budget.TryAcquire(256 << 10) {
		t.Fatal("TryAcquire within remaining 256 KiB headroom failed")
	}
	if root.Merge.Used() != root.Merge.Limit() {
		t.Fatalf("Used = %d, want Limit = %d", root.Merge.Used(), root.Merge.Limit())
	}
	budget.Release(256 << 10)

	// Blocking acquire waits for external holder to release.
	done := make(chan error, 1)
	go func() {
		done <- budget.acquire(t.Context(), 512<<10)
	}()
	select {
	case err := <-done:
		t.Fatalf("acquire bypassed external pool reservation: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	root.Merge.Release(768 << 10)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("acquire failed after external release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("acquire did not resume after external release")
	}
	budget.Release(512 << 10)
	if root.Merge.Used() != 0 {
		t.Fatalf("Used = %d, want 0", root.Merge.Used())
	}
}

func TestMergeBudgetElasticBorrowAndQueryContentionNoDeadlock(t *testing.T) {
	root := mem.NewRootPool(20 << 20) // Merge base=4 MiB, elastic=9 MiB; Query base=9 MiB, floor=4 MiB
	budget := NewMergeBudgetWithPool(root.Merge)

	// When Query is idle, MergeBudget borrows past its 4 MiB base up to 9 MiB.
	if err := budget.acquire(t.Context(), 8<<20); err != nil {
		t.Fatalf("elastic acquire 8 MiB: %v", err)
	}
	if got := root.Merge.Used(); got != 8<<20 {
		t.Fatalf("Merge.Used = %d, want 8 MiB", got)
	}
	if got := root.Used(); got > root.EffectiveLimit {
		t.Fatalf("RootPool.Used = %d > EffectiveLimit = %d", got, root.EffectiveLimit)
	}

	// Concurrent Query reservation still succeeds within its guaranteed floor.
	if err := root.Query.Reserve(4 << 20); err != nil {
		t.Fatalf("Query.Reserve 4 MiB floor while Merge holds elastic loan: %v", err)
	}
	budget.Release(8 << 20)
	root.Query.Release(4 << 20)

	// Under concurrent Query + MergeBudget churn, RootPool.Used never exceeds
	// EffectiveLimit and no waiter deadlocks.
	var wg sync.WaitGroup
	var exceeded atomic.Bool
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if err := budget.acquire(t.Context(), 1<<20); err != nil {
					t.Errorf("budget.acquire: %v", err)
					return
				}
				if root.Used() > root.EffectiveLimit {
					exceeded.Store(true)
				}
				time.Sleep(100 * time.Microsecond)
				budget.Release(1 << 20)
			}
		}()
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if root.Query.TryReserve(1 << 20) {
					if root.Used() > root.EffectiveLimit {
						exceeded.Store(true)
					}
					time.Sleep(100 * time.Microsecond)
					root.Query.Release(1 << 20)
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock under concurrent MergeBudget + QueryPool contention")
	}
	if exceeded.Load() {
		t.Fatal("RootPool.Used exceeded EffectiveLimit during concurrent contention")
	}
	if root.Used() != 0 {
		t.Fatalf("leaked bytes after contention: root.Used = %d", root.Used())
	}
}

func TestDefaultFlushSlotsScaling(t *testing.T) {
	cases := []struct {
		cpus int
		want int
	}{
		{1, 2},
		{4, 2},
		{8, 2},
		{16, 2},
		{24, 3},
		{32, 4},
		{64, 4},
	}
	for _, tc := range cases {
		if got := defaultFlushSlotsFor(tc.cpus); got != tc.want {
			t.Errorf("defaultFlushSlotsFor(%d) = %d, want %d", tc.cpus, got, tc.want)
		}
	}
}

func TestMergeBudgetLiveResize(t *testing.T) {
	root := mem.NewRootPool(100 << 20)
	b := NewMergeBudgetWithPool(root.Merge)
	if !b.TryAcquire(30 << 20) {
		t.Fatal("expected initial elastic reservation to succeed")
	}
	// Raising above the elastic usage repays the query loan immediately and
	// allows growth past the startup ceiling.
	root.ConfigureMergeLimit(60 << 20)
	b.NotifyLimitChanged()
	b.Release(30 << 20)
	if !root.Query.TryReserve(root.Query.Limit()) {
		t.Fatal("query pool lost capacity to a stranded merge loan")
	}
	root.Query.Release(root.Query.Limit())
	if !b.TryAcquire(55 << 20) {
		t.Fatal("budget did not grow beyond startup limit")
	}
	// Shrinking blocks new admissions until active reservations drain.
	root.ConfigureMergeLimit(10 << 20)
	b.NotifyLimitChanged()
	if b.TryAcquire(1) {
		t.Fatal("admitted reservation above reduced limit")
	}
	b.Release(55 << 20)
	// Returning to auto restores elastic borrowing immediately.
	root.ConfigureMergeLimit(0)
	b.NotifyLimitChanged()
	if !b.TryAcquire(40 << 20) {
		t.Fatal("elastic borrowing not restored after returning to auto")
	}
	b.Release(40 << 20)

	// Blocked acquire wakes immediately when the limit grows and notifies.
	root.ConfigureMergeLimit(20 << 20)
	if !b.TryAcquire(15 << 20) {
		t.Fatal("reserve 15 MiB")
	}
	acquired := make(chan error, 1)
	go func() {
		acquired <- b.acquire(t.Context(), 10<<20)
	}()
	select {
	case err := <-acquired:
		t.Fatalf("acquire should block while 15/20 MiB used: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	genBefore := b.Generation()
	root.ConfigureMergeLimit(40 << 20)
	b.NotifyLimitChanged()
	if b.Generation() <= genBefore {
		t.Fatal("expected Generation to advance on NotifyLimitChanged")
	}
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("acquire failed after limit growth: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("acquire did not wake after NotifyLimitChanged")
	}
	b.Release(15 << 20)
	b.Release(10 << 20)
}
