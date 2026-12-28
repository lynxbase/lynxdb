package colstore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func TestDefaultMergeWorkers(t *testing.T) {
	cases := []struct {
		cpus int
		want int
	}{
		{1, 1},
		{2, 1},
		{3, 1},
		{4, 2},
		{6, 2},
		{8, 2},
		{12, 3},
		{16, 4},
		{32, 8},
		{64, 16},
	}
	for _, tc := range cases {
		if got := DefaultMergeWorkers(tc.cpus); got != tc.want {
			t.Errorf("DefaultMergeWorkers(%d) = %d, want %d", tc.cpus, got, tc.want)
		}
	}
}

func TestDefaultQueryWorkersUnderPressure(t *testing.T) {
	cases := []struct {
		cpus   int
		want   int
		wantBG int
	}{
		{1, 1, 1},
		{2, 1, 1},
		{4, 3, 2},
		{8, 6, 4},
		{12, 9, 6},
		{32, 24, 16},
	}
	for _, tc := range cases {
		if got := DefaultQueryWorkersUnderPressure(tc.cpus); got != tc.want {
			t.Errorf("DefaultQueryWorkersUnderPressure(%d) = %d, want %d", tc.cpus, got, tc.want)
		}
		if got := DefaultBackgroundQueryWorkersUnderPressure(tc.cpus); got != tc.wantBG {
			t.Errorf("DefaultBackgroundQueryWorkersUnderPressure(%d) = %d, want %d", tc.cpus, got, tc.wantBG)
		}
	}
}

func TestIngestActivityWindow(t *testing.T) {
	cur := time.Unix(1_700_000_000, 0)
	act := &IngestActivity{now: func() time.Time { return cur }}

	if act.Active(DefaultIngestPressureWindow) {
		t.Fatal("fresh IngestActivity must not report active")
	}
	act.BeginFlush()
	if act.ActiveFlushes() != 1 || !act.Active(DefaultIngestPressureWindow) {
		t.Fatal("expected active during flush")
	}
	act.EndFlush()
	if act.ActiveFlushes() != 0 {
		t.Fatalf("ActiveFlushes = %d after EndFlush, want 0", act.ActiveFlushes())
	}
	if !act.Active(DefaultIngestPressureWindow) {
		t.Fatal("expected active immediately after flush within 2s window")
	}
	cur = cur.Add(1500 * time.Millisecond)
	if !act.Active(DefaultIngestPressureWindow) {
		t.Fatal("expected active at 1.5s after flush")
	}
	cur = cur.Add(600 * time.Millisecond)
	if act.Active(DefaultIngestPressureWindow) {
		t.Fatal("expected inactive after 2.1s without flushes")
	}
}

func TestMergeWorkerPoolAdaptiveAndFixedModes(t *testing.T) {
	// Fixed mode ignores busy/debt probes and strictly enforces the configured cap.
	fixed := newMergeWorkerPool(4, 16)
	var busy, debt atomic.Bool
	busy.Store(true)
	debt.Store(true)
	fixed.SetProbes(busy.Load, debt.Load)

	if got := fixed.Limit(); got != 4 {
		t.Fatalf("fixed Limit = %d, want 4", got)
	}
	for range 4 {
		if err := fixed.Acquire(t.Context()); err != nil {
			t.Fatalf("Acquire failed: %v", err)
		}
	}
	if fixed.TryAcquire() {
		t.Fatal("TryAcquire succeeded above fixed cap 4")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	if err := fixed.Acquire(ctx); err == nil {
		t.Fatal("Acquire should time out when fixed pool is full")
	}
	for range 4 {
		fixed.Release()
	}
	if fixed.Active() != 0 || len(fixed.Channel()) != 0 {
		t.Fatalf("expected 0 active after release, got active=%d ch=%d", fixed.Active(), len(fixed.Channel()))
	}

	// Auto mode: idle=16, busy=4, busy+debt=8.
	auto := newMergeWorkerPool(0, 16)
	busy.Store(false)
	debt.Store(false)
	auto.SetProbes(busy.Load, debt.Load)

	if got := auto.Limit(); got != 16 {
		t.Fatalf("idle auto Limit = %d, want 16", got)
	}
	busy.Store(true)
	if got := auto.Limit(); got != 4 {
		t.Fatalf("busy auto Limit = %d, want 4", got)
	}
	for range 4 {
		if !auto.TryAcquire() {
			t.Fatal("TryAcquire within base busy limit failed")
		}
	}
	if auto.TryAcquire() {
		t.Fatal("TryAcquire should respect base busy limit 4")
	}

	// Blocked waiter wakes immediately when backlog debt triggers boost to 8.
	acquired := make(chan error, 1)
	go func() {
		acquired <- auto.Acquire(t.Context())
	}()
	select {
	case err := <-acquired:
		t.Fatalf("waiter should be blocked at base limit 4: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	debt.Store(true)
	if got := auto.Limit(); got != 8 {
		t.Fatalf("boosted auto Limit = %d, want 8", got)
	}
	auto.Notify()
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("waiter failed after boost: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter did not wake on backlog boost Notify")
	}
	for range 5 {
		auto.Release()
	}
	if auto.Active() != 0 || len(auto.Channel()) != 0 {
		t.Fatalf("expected 0 active after release, got active=%d ch=%d", auto.Active(), len(auto.Channel()))
	}
}

func TestMultiStoreContentionMergeWorkersCap(t *testing.T) {
	skipSyncs(t)
	const (
		numStores  = 8
		maxWorkers = 4
	)
	root := mem.NewRootPool(64 << 20) // MergePool = 12.8 MiB
	mergeBudget := NewMergeBudgetWithPool(root.Merge)
	workerPool := NewMergeWorkerPool(maxWorkers)
	activity := &IngestActivity{}

	stores := make([]*Store, numStores)
	for i := range stores {
		s, err := OpenStore(t.TempDir(), StoreOptions{
			SortKey:         []string{"svc"},
			BlockRows:       64,
			BufferBytes:     32 << 10,
			FlushBytes:      16 << 10,
			MergeFanIn:      2,
			FlushInterval:   20 * time.Millisecond,
			MergeBudget:     mergeBudget,
			MergeWorkerPool: workerPool,
			IngestActivity:  activity,
			StoreID:         fmt.Sprintf("idx-%d", i),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		stores[i] = s
	}

	// Continuously sample active merge workers and MergePool usage to assert
	// strict adherence to storage.merge_workers=4 and MergePool.Limit().
	stopSample := make(chan struct{})
	var maxActive atomic.Int32
	var maxChan atomic.Int32
	var maxMem atomic.Int64
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		for {
			select {
			case <-stopSample:
				return
			default:
				if a := int32(workerPool.Active()); a > maxActive.Load() {
					maxActive.Store(a)
				}
				if c := int32(len(workerPool.Channel())); c > maxChan.Load() {
					maxChan.Store(c)
				}
				if u := root.Merge.Used(); u > maxMem.Load() {
					maxMem.Store(u)
				}
				time.Sleep(50 * time.Microsecond)
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, numStores*2)
	for i, st := range stores {
		wg.Add(1)
		go func(idx int, s *Store) {
			defer wg.Done()
			for round := range 6 {
				var lines []byte
				for r := range 128 {
					lines = fmt.Appendf(lines, `{"ts":%d,"svc":"svc-%d","k":%d,"msg":"event-%d-%d"}`+"\n",
						1_700_000_000_000_000_000+int64(round*1000+r), (idx+r)%8, round*128+r, idx, r)
				}
				if _, err := s.Append(lines); err != nil {
					errCh <- err
					return
				}
				if err := s.Sync(); err != nil {
					errCh <- err
					return
				}
			}
			if err := s.Compact(); err != nil {
				errCh <- err
			}
		}(i, st)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("multi-store ingest + compaction deadlocked under storage.merge_workers=4")
	}
	close(stopSample)
	sampleWG.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("store error under contention: %v", err)
	}
	if got := maxActive.Load(); got > maxWorkers {
		t.Fatalf("peak active merge workers = %d, exceeded cap %d", got, maxWorkers)
	}
	if got := maxChan.Load(); got > maxWorkers {
		t.Fatalf("peak channel merge workers = %d, exceeded cap %d", got, maxWorkers)
	}
	if got := maxMem.Load(); got > root.Merge.ElasticLimit() {
		t.Fatalf("peak MergePool usage = %d, exceeded elastic limit %d", got, root.Merge.ElasticLimit())
	}
	if got := workerPool.Active(); got != 0 {
		t.Fatalf("active merge workers after completion = %d, want 0", got)
	}
	if got := root.Merge.Used(); got != 0 {
		t.Fatalf("MergePool.Used after completion = %d, want 0", got)
	}
	for i, s := range stores {
		if runsOf(s) != 1 {
			t.Fatalf("store %d has %d runs after Compact, want 1", i, runsOf(s))
		}
	}
}

func TestMergeWorkerPoolLiveConfigureAndPressureRamp(t *testing.T) {
	p := newMergeWorkerPool(1, 32)
	if !p.TryAcquire() {
		t.Fatal("initial permit")
	}
	p.Configure(3, 0)
	for range 2 {
		if !p.TryAcquire() {
			t.Fatal("expected live growth to 3 permits")
		}
	}
	if p.TryAcquire() {
		t.Fatal("admitted permit above configured cap 3")
	}
	p.Configure(1, 0)
	p.Release()
	if p.TryAcquire() {
		t.Fatal("admitted permit while still above reduced cap 1")
	}
	p.Release()
	p.Release()

	// Negative fixed values normalize to auto mode (0).
	p.Configure(-5, 20)
	if p.Fixed() != 0 {
		t.Fatalf("Fixed() = %d after negative configure, want 0", p.Fixed())
	}

	var pressure atomic.Uint64
	p.SetPressureProbes(func() bool { return true }, func() float64 {
		return float64(pressure.Load()) / 100.0
	})
	// 32 CPUs -> base = 8, boost = 20.
	cases := []struct {
		pct  uint64
		want int
	}{
		{0, 8},
		{1, 9},
		{50, 14},
		{100, 20},
	}
	for _, tc := range cases {
		pressure.Store(tc.pct)
		if got := p.Limit(); got != tc.want {
			t.Fatalf("pressure %d%%: Limit() = %d, want %d", tc.pct, got, tc.want)
		}
	}

	// Explicit boost up to full CPUs is honored when configured.
	p.Configure(0, 32)
	pressure.Store(100)
	if got := p.Limit(); got != 32 {
		t.Fatalf("full-CPU boost Limit() = %d, want 32", got)
	}
}
