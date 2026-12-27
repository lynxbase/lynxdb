package colstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

type recordingIngestObserver struct {
	waits   atomic.Int64
	rejects atomic.Int64
	reason  atomic.Value
}

func (o *recordingIngestObserver) ObserveIngestBufferWait(time.Duration) { o.waits.Add(1) }
func (o *recordingIngestObserver) ObserveIngestRejected(reason string) {
	o.rejects.Add(1)
	o.reason.Store(reason)
}

func flushLargestTestStores(stores []*Store, targetBytes int64) {
	var reclaimed int64
	for _, s := range stores {
		if s.SpareBytes() > 0 {
			reclaimed += s.DropSpareNow()
		}
	}
	if reclaimed >= targetBytes {
		return
	}
	type candidate struct {
		store    *Store
		buffered int64
	}
	cands := make([]candidate, 0, len(stores))
	for _, s := range stores {
		if b := s.BufferedBytes(); b > 0 {
			cands = append(cands, candidate{store: s, buffered: b})
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].buffered > cands[j].buffered })
	for _, c := range cands {
		c.store.AskFlush()
		reclaimed += estimateIngestBytes(int(c.buffered))
		if reclaimed >= targetBytes {
			return
		}
	}
}

func TestIngestBudgetSweepActiveIndexes(t *testing.T) {
	skipSyncs(t)
	const limit int64 = 32 << 20 // 32 MiB shared budget

	for _, numIndexes := range []int{1, 10, 100, 1000} {
		t.Run(fmt.Sprintf("indexes=%d", numIndexes), func(t *testing.T) {
			pool := mem.NewBytePool("ingest", limit)
			var stores []*Store
			var mu sync.RWMutex
			budget := NewIngestBudget(IngestBudgetConfig{
				Pool:        pool,
				WaitTimeout: 5 * time.Second,
				OnPressure: func(target int64) {
					mu.RLock()
					snap := append([]*Store(nil), stores...)
					mu.RUnlock()
					flushLargestTestStores(snap, target)
				},
			})

			root := t.TempDir()
			stores = make([]*Store, numIndexes)
			for i := range numIndexes {
				s, err := OpenStore(filepath.Join(root, fmt.Sprintf("idx-%04d", i)), StoreOptions{
					MergeFanIn:    -1,
					FlushInterval: -1,
					IngestBudget:  budget,
					StoreID:       fmt.Sprintf("idx-%04d", i),
				})
				if err != nil {
					t.Fatalf("open store %d: %v", i, err)
				}
				// Idle store allocates zero append shards until first append.
				if got := len(s.loadShards()); got != 0 {
					t.Fatalf("idle store %d allocated %d shards, want 0", i, got)
				}
				stores[i] = s
			}
			defer func() {
				for _, s := range stores {
					if s != nil {
						_ = s.Close()
					}
				}
			}()

			// Write enough total data across the index fan-out to exceed the
			// 32 MiB budget multiple times and verify zero lost rows and strict
			// pool bound.
			docBatch := storeDocs(0, 200) // ~9 KiB per call -> ~18 KiB reserved
			perIndexCalls := max(2, (24<<20)/(len(docBatch)*numIndexes))
			if numIndexes >= 1000 {
				perIndexCalls = 3 // ~27 MiB raw -> ~54 MiB reserved across 1000 indexes
			}
			var expectedRows atomic.Int64

			workers := min(16, numIndexes)
			var wg sync.WaitGroup
			for w := range workers {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for idx := worker; idx < numIndexes; idx += workers {
						for range perIndexCalls {
							done, err := stores[idx].AppendRowsContext(context.Background(), docBatch, 0, Intake{})
							if err != nil {
								t.Errorf("store %d append: %v", idx, err)
								return
							}
							expectedRows.Add(done.Rows)
							if used := budget.Used(); used > limit {
								t.Errorf("IngestBudget.Used() = %d exceeded limit %d", used, limit)
								return
							}
						}
					}
				}(w)
			}
			wg.Wait()

			if peak := budget.Peak(); peak > limit {
				t.Fatalf("IngestBudget.Peak() = %d exceeded limit %d", peak, limit)
			}

			var totalRows uint64
			for i, s := range stores {
				if err := s.Sync(); err != nil {
					t.Fatalf("store %d sync: %v", i, err)
				}
				snap := s.Table().Snapshot()
				for _, h := range snap.Parts() {
					totalRows += h.Rows
				}
				snap.Release()
				if err := s.Close(); err != nil {
					t.Fatalf("store %d close: %v", i, err)
				}
				stores[i] = nil
			}
			if int64(totalRows) != expectedRows.Load() {
				t.Fatalf("committed rows = %d, want %d (acknowledged events lost)", totalRows, expectedRows.Load())
			}
			if used := budget.Used(); used != 0 {
				t.Fatalf("IngestBudget.Used() after closing all stores = %d, want 0", used)
			}
		})
	}
}

func TestIngestBudgetFlushesLargestStoreFirst(t *testing.T) {
	skipSyncs(t)
	// Reserve enough bytes across 3 stores so small + medium stay below 75%,
	// then large pushes over 75% and triggers targeted flush of large first.
	const limit int64 = 512 << 10 // 512 KiB
	pool := mem.NewBytePool("ingest", limit)
	var stores []*Store
	var flushedOrder []string
	var orderMu sync.Mutex

	budget := NewIngestBudget(IngestBudgetConfig{
		Pool:        pool,
		WaitTimeout: 2 * time.Second,
		OnPressure: func(target int64) {
			type cand struct {
				id  string
				s   *Store
				buf int64
			}
			cands := make([]cand, 0, len(stores))
			for _, s := range stores {
				if b := s.BufferedBytes(); b > 0 {
					cands = append(cands, cand{id: s.opts.StoreID, s: s, buf: b})
				}
			}
			sort.Slice(cands, func(i, j int) bool { return cands[i].buf > cands[j].buf })
			var reclaimed int64
			for _, c := range cands {
				orderMu.Lock()
				flushedOrder = append(flushedOrder, c.id)
				orderMu.Unlock()
				c.s.AskFlush()
				reclaimed += estimateIngestBytes(int(c.buf))
				if reclaimed >= target {
					return
				}
			}
		},
	})

	root := t.TempDir()
	names := []string{"small", "medium", "large"}
	for _, name := range names {
		s, err := OpenStore(filepath.Join(root, name), StoreOptions{
			MergeFanIn:    -1,
			FlushInterval: -1,
			IngestBudget:  budget,
			StoreID:       name,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		stores = append(stores, s)
	}

	// Keep every store below its individual effectiveBufferBytes (128 KiB input)
	// while their combined reservation crosses 75% of the 512 KiB shared pool
	// (384 KiB = 192 KiB input), forcing onPressure to choose "large" first.
	appendToBytes := func(s *Store, startID int, want int64) int {
		id := startID
		for s.BufferedBytes() < want {
			if _, err := s.Append(storeDocs(id, 100)); err != nil {
				t.Fatal(err)
			}
			id += 100
		}
		return id
	}
	nextID := appendToBytes(stores[0], 0, 40<<10)
	nextID = appendToBytes(stores[1], nextID, 70<<10)
	// Push combined usage over 75% (384 KiB) with "large" (largest buffered store,
	// reaching ~85 KiB input < 128 KiB per-store threshold).
	for stores[2].BufferedBytes() < 120<<10 {
		if _, err := stores[2].Append(storeDocs(nextID, 100)); err != nil {
			t.Fatal(err)
		}
		nextID += 100
		orderMu.Lock()
		n := len(flushedOrder)
		orderMu.Unlock()
		if n > 0 {
			break
		}
	}

	orderMu.Lock()
	defer orderMu.Unlock()
	if len(flushedOrder) == 0 {
		t.Fatal("expected pressure callback to trigger a targeted flush")
	}
	if flushedOrder[0] != "large" {
		t.Fatalf("first store flushed = %q, want %q (order=%v)", flushedOrder[0], "large", flushedOrder)
	}
}

func TestIngestBudgetTimeoutAndCancel(t *testing.T) {
	t.Parallel()
	// Advance time only when Reserve blocks, independent of scheduler load.
	synctest.Test(t, testIngestBudgetTimeoutAndCancel)
}

func testIngestBudgetTimeoutAndCancel(t *testing.T) {
	const (
		limit     int64 = 64 << 10
		timeout         = 80 * time.Millisecond
		wakeAfter       = 15 * time.Millisecond
	)
	pool := mem.NewBytePool("ingest", limit)
	obs := &recordingIngestObserver{}
	budget := NewIngestBudget(IngestBudgetConfig{
		Pool:        pool,
		WaitTimeout: timeout,
		Observer:    obs,
	})
	budget.ObserveFlush(limit, 250*time.Millisecond)

	rel, err := budget.Reserve(context.Background(), "idx-a", limit)
	if err != nil {
		t.Fatalf("initial reserve: %v", err)
	}

	// 1. Blocked caller returns ErrIngestBufferFull with Used, Limit, RetryAfter on timeout.
	start := time.Now()
	_, err = budget.Reserve(context.Background(), "idx-b", 4096)
	elapsed := time.Since(start)
	var fullErr *IngestBufferFullError
	if !errors.Is(err, ErrIngestBufferFull) || !errors.As(err, &fullErr) {
		t.Fatalf("err = %v, want *IngestBufferFullError", err)
	}
	if fullErr.Used != limit || fullErr.Limit != limit || fullErr.RetryAfter < time.Second {
		t.Fatalf("fullErr = %+v, want Used=%d Limit=%d RetryAfter>=1s", fullErr, limit, limit)
	}
	if elapsed != timeout {
		t.Fatalf("timeout after %v, want %v", elapsed, timeout)
	}
	if obs.rejects.Load() != 1 || obs.reason.Load() != "buffer_full" {
		t.Fatalf("observer rejects=%d reason=%v, want 1 buffer_full", obs.rejects.Load(), obs.reason.Load())
	}

	// 2. Canceled context returns context.Canceled immediately on disconnect.
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(wakeAfter, cancel)
	start = time.Now()
	_, err = budget.Reserve(ctx, "idx-b", 4096)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled err = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed != wakeAfter {
		t.Fatalf("cancel after %v, want %v", elapsed, wakeAfter)
	}

	// 3. Releasing frees headroom and wakes waiting caller.
	time.AfterFunc(wakeAfter, rel)
	start = time.Now()
	rel2, err := budget.Reserve(context.Background(), "idx-b", 4096)
	if err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	if elapsed := time.Since(start); elapsed != wakeAfter {
		t.Fatalf("reserve after release took %v, want %v", elapsed, wakeAfter)
	}
	rel2()
	// Double release must be idempotent.
	rel2()
	if got := budget.Used(); got != 0 {
		t.Fatalf("Used() = %d, want 0", got)
	}
}

func TestIngestBudgetFaultInjectionStalledDiskAndENOSPC(t *testing.T) {
	t.Run("stalled_disk", func(t *testing.T) {
		blocked := make(chan struct{})
		releaseDisk := make(chan struct{})
		var once sync.Once
		unblock := sync.OnceFunc(func() { close(releaseDisk) })
		defer unblock()
		replaceSyncFile(t, func(f *os.File) error {
			if isPartFile(f.Name()) {
				once.Do(func() { close(blocked) })
				<-releaseDisk
			}
			return nil
		})

		const limit int64 = 256 << 10
		pool := mem.NewBytePool("ingest", limit)
		var s *Store
		budget := NewIngestBudget(IngestBudgetConfig{
			Pool:        pool,
			WaitTimeout: 80 * time.Millisecond,
			OnPressure: func(int64) {
				if s != nil {
					s.AskFlush()
				}
			},
		})
		var err error
		s, err = OpenStore(filepath.Join(t.TempDir(), "stalled"), StoreOptions{
			MergeFanIn:    -1,
			FlushInterval: -1,
			IngestBudget:  budget,
			StoreID:       "stalled",
		})
		if err != nil {
			t.Fatal(err)
		}

		// Append until buffer fills and flush stalls on disk.
		docs := storeDocs(0, 200)
		var gotFull bool
		for range 50 {
			_, err = s.AppendRowsContext(context.Background(), docs, 0, Intake{})
			if errors.Is(err, ErrIngestBufferFull) {
				gotFull = true
				break
			}
			if err != nil {
				t.Fatalf("unexpected error while filling stalled store: %v", err)
			}
		}
		if !gotFull {
			t.Fatal("expected ErrIngestBufferFull while disk flush is stalled")
		}
		if peak := budget.Peak(); peak > limit {
			t.Fatalf("peak %d exceeded limit %d", peak, limit)
		}

		// Unblock disk and close; all reservations must unwind to 0.
		unblock()
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if used := budget.Used(); used != 0 {
			t.Fatalf("Used() after Close = %d, want 0", used)
		}
	})

	t.Run("enospc", func(t *testing.T) {
		replaceSyncFile(t, func(f *os.File) error {
			if isPartFile(f.Name()) {
				return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.ENOSPC}
			}
			return nil
		})

		const limit int64 = 256 << 10
		pool := mem.NewBytePool("ingest", limit)
		var s *Store
		budget := NewIngestBudget(IngestBudgetConfig{
			Pool:        pool,
			WaitTimeout: 80 * time.Millisecond,
			OnPressure: func(int64) {
				if s != nil {
					s.AskFlush()
				}
			},
		})
		var err error
		s, err = OpenStore(filepath.Join(t.TempDir(), "enospc"), StoreOptions{
			MergeFanIn:    -1,
			FlushInterval: -1,
			IngestBudget:  budget,
			StoreID:       "enospc",
		})
		if err != nil {
			t.Fatal(err)
		}

		docs := storeDocs(0, 200)
		var gotExpected bool
		for range 50 {
			_, err = s.AppendRowsContext(context.Background(), docs, 0, Intake{})
			if err != nil {
				if errors.Is(err, ErrIngestBufferFull) || IsDiskFull(err) {
					gotExpected = true
					break
				}
				t.Fatalf("unexpected error on ENOSPC: %v", err)
			}
		}
		if !gotExpected {
			t.Fatal("expected ErrIngestBufferFull or disk-full error under ENOSPC")
		}
		if peak := budget.Peak(); peak > limit {
			t.Fatalf("peak %d exceeded limit %d", peak, limit)
		}
		// Close drops unwritten batches and must unwind all reservations to 0.
		_ = s.Close()
		if used := budget.Used(); used != 0 {
			t.Fatalf("Used() after Close on ENOSPC = %d, want 0", used)
		}
	})
}

func TestIngestBudgetConcurrent64IndexesRace(t *testing.T) {
	skipSyncs(t)
	const (
		numIndexes = 64
		limit      = 4 << 20 // 4 MiB shared budget for high contention
	)
	pool := mem.NewBytePool("ingest", limit)
	var mu sync.RWMutex
	stores := make([]*Store, numIndexes)
	budget := NewIngestBudget(IngestBudgetConfig{
		Pool:        pool,
		WaitTimeout: 2 * time.Second,
		OnPressure: func(target int64) {
			mu.RLock()
			snap := make([]*Store, 0, numIndexes)
			for _, s := range stores {
				if s != nil {
					snap = append(snap, s)
				}
			}
			mu.RUnlock()
			flushLargestTestStores(snap, target)
		},
	})

	root := t.TempDir()
	for i := range numIndexes {
		s, err := OpenStore(filepath.Join(root, fmt.Sprintf("r-%02d", i)), StoreOptions{
			MergeFanIn:    -1,
			FlushInterval: 20 * time.Millisecond,
			IngestBudget:  budget,
			StoreID:       fmt.Sprintf("r-%02d", i),
		})
		if err != nil {
			t.Fatal(err)
		}
		stores[i] = s
	}

	docs := storeDocs(0, 80)
	var wg sync.WaitGroup
	for i := range numIndexes {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s := stores[idx]
			for round := range 15 {
				ctx := context.Background()
				if round%5 == 4 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, 200*time.Millisecond)
					_, err := s.AppendRowsContext(ctx, docs, 0, Intake{})
					cancel()
					if err != nil && !errors.Is(err, ErrIngestBufferFull) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrClosed) {
						t.Errorf("store %d append: %v", idx, err)
					}
				} else {
					if _, err := s.AppendRowsContext(ctx, docs, 0, Intake{}); err != nil && !errors.Is(err, ErrIngestBufferFull) && !errors.Is(err, ErrClosed) {
						t.Errorf("store %d append: %v", idx, err)
					}
				}
				if round%4 == 0 {
					_ = s.Sync()
				}
			}
		}(i)
	}
	wg.Wait()

	if peak := budget.Peak(); peak > limit {
		t.Fatalf("Peak() = %d exceeded limit %d", peak, limit)
	}
	for i := range numIndexes {
		mu.Lock()
		s := stores[i]
		stores[i] = nil
		mu.Unlock()
		if err := s.Close(); err != nil {
			t.Fatalf("store %d close: %v", i, err)
		}
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("Used() after closing 64 stores = %d, want 0", used)
	}
}

func TestFlushAtMergeBacklogWithAndWithoutSpareMemory(t *testing.T) {
	const limit = 64 << 20
	pool := mem.NewBytePool("ingest", limit)
	budget := NewIngestBudget(IngestBudgetConfig{Pool: pool})
	opts := StoreOptions{
		IngestBudget: budget, MergeBacklog: 1, MergeFanIn: 16,
		Partition: 24 * time.Hour, FlushInterval: -1, SortKey: []string{"svc"},
	}
	s, err := OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// The first flush creates debt. The next can buffer its writes and
	// the last must finish even with no spare memory available.
	for i := range 3 {
		if i > 0 && s.RunsDue() == 0 {
			t.Fatal("expected closed partition debt")
		}
		if refused, err := s.AppendAt(runDocs(i*512, 512), 1700000000000000000); err != nil || refused != 0 {
			t.Fatalf("append: refused=%d err=%v", refused, err)
		}
		if i == 2 && !pool.TryReserve(limit*3/4) {
			t.Fatal("could not simulate competing ingest")
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	pool.Release(limit * 3 / 4)
	const total = 3 * 512
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != total || sum != total*(total-1)/2 {
		t.Fatalf("rows=%d sum=%d", rows, sum)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if budget.Used() != 0 {
		t.Fatalf("reserved=%d", budget.Used())
	}
}
