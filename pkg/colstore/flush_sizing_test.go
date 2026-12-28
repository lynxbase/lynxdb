package colstore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestFlushPolicyEffectiveLimitsAndNoDeadlock(t *testing.T) {
	t.Parallel()

	// Verify mathematical invariants across extreme combinations of FlushBytes,
	// BufferBytes, and IngestBudget.Limit():
	//   1 <= flushAt <= bufCap <= totalCap
	//   when poolLimit > 0: totalCap <= max(1, poolLimit/ingestMemoryFactor)
	cases := []struct {
		name       string
		flushBytes int64
		bufBytes   int64
		poolLimit  int64
		wantBuf    int64
		wantFlush  int64
	}{
		{
			name:      "defaults without pool",
			wantBuf:   8 * defaultFlushBytes,
			wantFlush: 8 * defaultFlushBytes,
		},
		{
			name:       "flush_bytes only derives 8x buffer",
			flushBytes: 256 << 20,
			wantBuf:    2 << 30,
			wantFlush:  256 << 20,
		},
		{
			name:      "buffer_bytes only",
			bufBytes:  2 << 30,
			wantBuf:   2 << 30,
			wantFlush: 2 << 30,
		},
		{
			name:       "flush_bytes smaller than buffer_bytes",
			flushBytes: 512 << 20,
			bufBytes:   2 << 30,
			wantBuf:    2 << 30,
			wantFlush:  512 << 20,
		},
		{
			name:       "flush_bytes exceeding buffer_bytes clamps to buffer_bytes",
			flushBytes: 4 << 30,
			bufBytes:   1 << 30,
			wantBuf:    1 << 30,
			wantFlush:  1 << 30,
		},
		{
			name:       "large flush and buffer clamped to ingest pool headroom",
			flushBytes: 8 << 30,
			bufBytes:   16 << 30,
			poolLimit:  16 << 30,
			wantBuf:    4 << 30, // 16 GiB / (2 * ingestMemoryFactor=2)
			wantFlush:  4 << 30,
		},
		{
			name:       "flush_bytes below clamped pool headroom",
			flushBytes: 512 << 20,
			bufBytes:   16 << 30,
			poolLimit:  16 << 30,
			wantBuf:    4 << 30,
			wantFlush:  512 << 20,
		},
		{
			name:       "tiny ingest pool limit preserves forward progress",
			flushBytes: 64 << 20,
			bufBytes:   128 << 20,
			poolLimit:  2,
			wantBuf:    1,
			wantFlush:  1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var budget *IngestBudget
			if tc.poolLimit > 0 {
				budget = NewIngestBudget(IngestBudgetConfig{
					Pool: mem.NewBytePool("ingest", tc.poolLimit),
				})
			}
			s, err := OpenStore(t.TempDir(), StoreOptions{
				FlushInterval: -1,
				MergeFanIn:    -1,
				FlushBytes:    int(tc.flushBytes),
				BufferBytes:   int(tc.bufBytes),
				IngestBudget:  budget,
			})
			if err != nil {
				t.Fatalf("OpenStore: %v", err)
			}
			defer s.Close()

			bufCap, flushAt, totalCap := s.effectiveBufferLimits()
			if bufCap != tc.wantBuf || flushAt != tc.wantFlush {
				t.Fatalf("effectiveBufferLimits() = (buf=%d, flush=%d, total=%d), want (buf=%d, flush=%d)",
					bufCap, flushAt, totalCap, tc.wantBuf, tc.wantFlush)
			}
			if flushAt < 1 || flushAt > bufCap || bufCap > totalCap {
				t.Fatalf("invariant violated: flushAt=%d bufCap=%d totalCap=%d", flushAt, bufCap, totalCap)
			}
			if tc.poolLimit > 0 {
				maxTotal := max(int64(1), tc.poolLimit/ingestMemoryFactor)
				if totalCap > maxTotal {
					t.Fatalf("totalCap=%d exceeds poolLimit/ingestMemoryFactor=%d", totalCap, maxTotal)
				}
			}
		})
	}
}

func TestMakeRoomStressNeverDeadlocksAcrossMismatchedThresholds(t *testing.T) {
	skipSyncs(t)

	// Configure FlushBytes > BufferBytes > IngestBudget.Limit() and verify
	// concurrent writers complete with zero deadlocks, strict pool bounds,
	// and exact row/sum parity.
	const poolLimit = 256 << 10 // 256 KiB
	pool := mem.NewBytePool("ingest", poolLimit)
	var s *Store
	budget := NewIngestBudget(IngestBudgetConfig{
		Pool:        pool,
		WaitTimeout: 5 * time.Second,
		OnPressure: func(int64) {
			if s != nil {
				s.AskFlush()
			}
		},
	})
	var err error
	s, err = OpenStore(t.TempDir(), StoreOptions{
		SortKey:       []string{"svc"},
		FlushInterval: -1,
		MergeFanIn:    -1,
		FlushBytes:    4 << 20, // deliberately larger than BufferBytes and poolLimit
		BufferBytes:   1 << 20, // deliberately larger than poolLimit
		IngestBudget:  budget,
		StoreID:       "stress-mismatched",
	})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer s.Close()

	const workers, batchesPerWorker, docsPerBatch = 8, 25, 40
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for w := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for b := range batchesPerWorker {
				base := (worker*batchesPerWorker + b) * docsPerBatch
				if _, err := s.AppendRowsContext(ctx, storeDocs(base, docsPerBatch), 0, Intake{}); err != nil {
					t.Errorf("worker %d batch %d append: %v", worker, b, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	const total = int64(workers * batchesPerWorker * docsPerBatch)
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != total || sum != (total-1)*total/2 {
		t.Fatalf("committed rows=%d sum=%d, want rows=%d sum=%d", rows, sum, total, (total-1)*total/2)
	}
	if peak := budget.Peak(); peak > poolLimit {
		t.Fatalf("IngestBudget.Peak() = %d exceeded limit %d", peak, poolLimit)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("IngestBudget.Used() after Close = %d, want 0", used)
	}
}

func TestCutRunConfigurablePartSizingAndDictionarySharing(t *testing.T) {
	skipSyncs(t)

	// Build a realistic 16k-row dataset with repeated dictionary-friendly strings.
	const totalRows = 16384

	type result struct {
		parts int
		bytes int64
	}
	runWith := func(minRows, maxParts int, partDict bool) result {
		t.Helper()
		s, err := OpenStore(t.TempDir(), StoreOptions{
			SortKey:          []string{"svc", "user"},
			BlockRows:        256,
			BufferBytes:      64 << 20, // single flush on Sync
			FlushInterval:    -1,
			MergeFanIn:       -1,
			FlushPartMinRows: minRows,
			FlushMaxParts:    maxParts,
			Part:             part.Options{Dictionary: partDict},
		})
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer s.Close()

		// Append from multiple goroutines so multiple shards merge in writeRunPart.
		const writers = 4
		perWriter := totalRows / writers
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				if _, err := s.Append(runDocs(id*perWriter, perWriter)); err != nil {
					t.Error(err)
				}
			}(w)
		}
		wg.Wait()
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if rows, sum := rowsAndSumOf(t, s.Table()); rows != totalRows || sum != int64(totalRows-1)*totalRows/2 {
			t.Fatalf("rows=%d sum=%d, want %d", rows, sum, totalRows)
		}
		snap := s.Table().Snapshot()
		defer snap.Release()
		runs, parts := checkRuns(t, snap, []string{"svc", "user"})
		if runs != 1 {
			t.Fatalf("runs=%d, want 1", runs)
		}
		var diskBytes int64
		for _, h := range snap.Parts() {
			diskBytes += int64(h.MetaSize())
		}
		return result{parts: parts, bytes: diskBytes}
	}

	// Default: BlockRows=256 -> runPartBlocks*BlockRows = 1024 -> 16 parts (capped by 4*GOMAXPROCS).
	def := runWith(0, 0, true)
	wantDefaultParts := min(4*runtime.GOMAXPROCS(0), totalRows/(runPartBlocks*256))
	if def.parts < 2 || def.parts > wantDefaultParts {
		t.Fatalf("default parts = %d, want in [2, %d]", def.parts, wantDefaultParts)
	}

	// Coarser minRows = 4096 -> at most 4 parts.
	coarse := runWith(4096, 0, true)
	if coarse.parts > 4 || coarse.parts >= def.parts {
		t.Fatalf("coarse minRows parts = %d, want <= 4 and < default (%d)", coarse.parts, def.parts)
	}

	// Explicit FlushMaxParts = 2 -> at most 2 parts.
	capped := runWith(0, 2, true)
	if capped.parts > 2 {
		t.Fatalf("FlushMaxParts=2 produced %d parts, want <= 2", capped.parts)
	}

	// Single-part cap = 1 -> exactly 1 part, still exercises AcquireCore parallel encoding.
	single := runWith(0, 1, true)
	if single.parts != 1 {
		t.Fatalf("FlushMaxParts=1 produced %d parts, want 1", single.parts)
	}
	// Larger single part with pw.Share(runs) amortizes headers and dictionaries better.
	if single.bytes > def.bytes {
		t.Fatalf("single part bytes (%d) unexpectedly larger than %d fragmented parts (%d)",
			single.bytes, def.parts, def.bytes)
	}
}

func TestFlushPolicyHotReload(t *testing.T) {
	skipSyncs(t)

	t.Run("shrink_flush_interval_flushes_buffered_rows", func(t *testing.T) {
		s, err := OpenStore(t.TempDir(), StoreOptions{
			FlushInterval: time.Hour,
			BufferBytes:   64 << 20,
			MergeFanIn:    -1,
		})
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer s.Close()

		if _, err := s.Append(storeDocs(0, 200)); err != nil {
			t.Fatalf("Append: %v", err)
		}
		time.Sleep(30 * time.Millisecond)
		if parts := s.CommittedParts(); parts != 0 {
			t.Fatalf("committed parts before reload = %d, want 0", parts)
		}

		// Hot-reload FlushInterval down to 10ms; already-aged buffered rows must flush promptly.
		s.SetFlushPolicy(FlushPolicy{
			FlushInterval: 10 * time.Millisecond,
			BufferBytes:   64 << 20,
		})

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if s.CommittedParts() > 0 && s.BufferedBytes() == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if s.CommittedParts() == 0 {
			t.Fatalf("buffered rows did not flush after shrinking FlushInterval")
		}

		// Widen FlushInterval back to 1h; new rows stay buffered.
		s.SetFlushPolicy(FlushPolicy{
			FlushInterval: time.Hour,
			BufferBytes:   64 << 20,
		})
		partsBefore := s.CommittedParts()
		if _, err := s.Append(storeDocs(200, 100)); err != nil {
			t.Fatalf("Append after widen: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := s.CommittedParts(); got != partsBefore {
			t.Fatalf("committed parts grew from %d to %d after widening FlushInterval to 1h", partsBefore, got)
		}
	})

	t.Run("shrink_flush_bytes_triggers_immediate_flush_and_cutrun_updates", func(t *testing.T) {
		s, err := OpenStore(t.TempDir(), StoreOptions{
			SortKey:       []string{"svc"},
			BlockRows:     256,
			FlushInterval: time.Hour,
			BufferBytes:   64 << 20,
			FlushBytes:    32 << 20,
			MergeFanIn:    -1,
		})
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer s.Close()

		if _, err := s.Append(runDocs(0, 4096)); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if s.CommittedParts() != 0 {
			t.Fatalf("committed parts before shrink = %d, want 0", s.CommittedParts())
		}

		// Shrink FlushBytes below buffered size AND set FlushMaxParts=1.
		s.SetFlushPolicy(FlushPolicy{
			FlushInterval: time.Hour,
			FlushBytes:    4 << 10,
			BufferBytes:   64 << 20,
			FlushMaxParts: 1,
		})

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if s.CommittedParts() > 0 && s.BufferedBytes() == 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := s.CommittedParts(); got != 1 {
			t.Fatalf("committed parts after FlushBytes shrink with FlushMaxParts=1 = %d, want 1", got)
		}
	})

	t.Run("grow_buffer_bytes_wakes_makeRoom_waiters", func(t *testing.T) {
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

		s, err := OpenStore(filepath.Join(t.TempDir(), "grow"), StoreOptions{
			FlushInterval: -1,
			MergeFanIn:    -1,
			BufferBytes:   8 << 10,
		})
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() {
			unblock()
			_ = s.Close()
		}()

		docs := storeDocs(0, 400) // ~18 KiB > 8 KiB buffer
		waiterDone := make(chan error, 1)
		go func() {
			// Fill all flushSlots + active buffer so the writer blocks in makeRoom.
			for range 10 {
				if _, err := s.Append(docs); err != nil {
					waiterDone <- err
					return
				}
			}
			waiterDone <- nil
		}()

		// Wait until disk flush is stalled and room() drops <= 0.
		select {
		case <-blocked:
		case <-time.After(5 * time.Second):
			t.Fatal("disk flush did not start")
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && s.room() > 0 {
			time.Sleep(5 * time.Millisecond)
		}
		if s.room() > 0 {
			t.Fatalf("expected room() <= 0 while flush stalled, got %d", s.room())
		}

		// Grow BufferBytes live; makeRoom waiter must unblock immediately even while disk is still stalled.
		s.SetFlushPolicy(FlushPolicy{
			FlushInterval: -1,
			BufferBytes:   16 << 20,
		})

		select {
		case err := <-waiterDone:
			if err != nil {
				t.Fatalf("writer failed after BufferBytes grew: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("writer remained blocked in makeRoom after BufferBytes grew")
		}
	})
}

func TestReadSnapshotZeroLagVisibilityLargeBuffers(t *testing.T) {
	skipSyncs(t)

	// Use a large FlushInterval and explicit FlushBytes so rows accumulate in
	// appendShards, transition through Store.reading during flushes, and commit
	// to disk while concurrent readers assert zero-lag visibility.
	s, err := OpenStore(t.TempDir(), StoreOptions{
		SortKey:          []string{"svc"},
		BlockRows:        512,
		FlushInterval:    time.Hour,
		FlushBytes:       256 << 10,
		BufferBytes:      2 << 20,
		FlushPartMinRows: 2048,
		FlushMaxParts:    4,
		MergeFanIn:       -1,
	})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer s.Close()

	snapshotRowCount := func() uint64 {
		snap, err := s.ReadSnapshot(context.Background())
		if err != nil {
			t.Fatalf("ReadSnapshot: %v", err)
		}
		defer snap.Release()
		var rows uint64
		for _, h := range snap.Parts() {
			rows += h.Rows
		}
		return rows
	}

	// Phase 1: buffered only (zero committed parts yet) -> immediate zero-lag visibility.
	const initialRows = 3000
	if _, err := s.Append(runDocs(0, initialRows)); err != nil {
		t.Fatalf("initial Append: %v", err)
	}
	if s.CommittedParts() != 0 {
		t.Fatalf("expected 0 committed parts while below FlushBytes, got %d", s.CommittedParts())
	}
	if got := snapshotRowCount(); got != initialRows {
		t.Fatalf("buffered ReadSnapshot rows = %d, want %d", got, initialRows)
	}

	// Phase 2: concurrent writers triggering flushes while readers verify monotonic
	// visibility and zero missing/duplicate rows across appendShard + Store.reading + disk.
	var acked atomic.Uint64
	acked.Store(initialRows)
	var stopReaders atomic.Bool
	var readerWG sync.WaitGroup
	for range 4 {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			var prev uint64
			for !stopReaders.Load() {
				// Observe acked BEFORE ReadSnapshot: ReadSnapshot must see at least
				// every row acknowledged before it started.
				minExpected := acked.Load()
				snap, err := s.ReadSnapshot(context.Background())
				if err != nil {
					t.Errorf("ReadSnapshot: %v", err)
					return
				}
				var got uint64
				for _, h := range snap.Parts() {
					got += h.Rows
				}
				snap.Release()
				if got < minExpected {
					t.Errorf("zero-lag visibility violated: ReadSnapshot saw %d rows < %d already acknowledged", got, minExpected)
					return
				}
				if got < prev {
					t.Errorf("non-monotonic visibility: ReadSnapshot saw %d after %d", got, prev)
					return
				}
				prev = got
			}
		}()
	}

	const writers, rounds, batchDocs = 4, 20, 250
	var writerWG sync.WaitGroup
	for w := range writers {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			for r := range rounds {
				base := initialRows + (id*rounds+r)*batchDocs
				done, err := s.AppendRows(runDocs(base, batchDocs), 0, Intake{})
				if err != nil {
					t.Errorf("AppendRows: %v", err)
					return
				}
				acked.Add(uint64(done.Rows))
			}
		}(w)
	}
	writerWG.Wait()
	stopReaders.Store(true)
	readerWG.Wait()

	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	wantTotal := int64(initialRows + writers*rounds*batchDocs)
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != wantTotal || sum != (wantTotal-1)*wantTotal/2 {
		t.Fatalf("final rows=%d sum=%d, want rows=%d sum=%d", rows, sum, wantTotal, (wantTotal-1)*wantTotal/2)
	}
	if got := snapshotRowCount(); got != uint64(wantTotal) {
		t.Fatalf("final ReadSnapshot rows = %d, want %d", got, wantTotal)
	}
}

func TestFlushPolicyDefaultsMatchLegacyConstants(t *testing.T) {
	t.Parallel()
	s, err := OpenStore(t.TempDir(), StoreOptions{MergeFanIn: -1})
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer s.Close()
	fp := s.FlushPolicy()
	if fp.FlushInterval != defaultFlushInterval {
		t.Fatalf("default FlushInterval = %v, want %v", fp.FlushInterval, defaultFlushInterval)
	}
	if fp.BufferBytes != 8*defaultFlushBytes {
		t.Fatalf("default BufferBytes = %d, want %d", fp.BufferBytes, 8*defaultFlushBytes)
	}
	if fp.FlushPartMinRows != 0 || fp.FlushMaxParts != 0 {
		t.Fatalf("default cutRun controls = (%d, %d), want (0, 0)", fp.FlushPartMinRows, fp.FlushMaxParts)
	}
	if got := fmt.Sprintf("%d/%d", s.effectiveFlushBytes(), s.effectiveBufferBytes()); got != fmt.Sprintf("%d/%d", 8*defaultFlushBytes, 8*defaultFlushBytes) {
		t.Fatalf("default effective flush/buffer = %s", got)
	}
}
