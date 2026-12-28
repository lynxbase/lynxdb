package colstore

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
)

func TestClosedPartitionTieredMergeDuringBulkLoad(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()
	now.Store((firstTimedHour+2)*hour + hour/2)

	// Default-like MergeFanIn and large MergeBlocks: previously leaveToWhole
	// deferred all tiered merges until MergeBlocks/GOMAXPROCS (e.g. 128 runs).
	s, err := OpenStore(t.TempDir(), StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeFanIn:    16,
		MergeBlocks:   2048,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	runTiers := func() []int {
		snap := s.Table().Snapshot()
		defer snap.Release()
		seen := map[uint64]bool{}
		var out []int
		for _, h := range snap.Parts() {
			if h.Partition == firstTimedHour && !seen[h.Run] {
				seen[h.Run] = true
				out = append(out, h.Tier)
			}
		}
		return out
	}

	rows := 0
	writeBatch := func() {
		t.Helper()
		var buf bytes.Buffer
		for i := rows; i < rows+40; i++ {
			fmt.Fprintf(&buf, `{"n":%d,"ts":%d}`+"\n", i, int64(firstTimedHour)*3600e6+int64(i))
		}
		rows += 40
		if _, err := s.Append(buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		// Keep arriving faster than closedQuiet so whole-partition compaction
		// cannot trigger yet.
		now.Add(int64(closedQuiet) / 4)
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatal(err)
		}
	}

	// Write 19 runs while keeping the closed partition active. Tiered compaction
	// must trigger once maxClosedTieredRuns (16) is reached rather than waiting
	// for MergeBlocks/GOMAXPROCS runs, while leaving 16/19 < 7/8 so whole-partition
	// compaction still consolidates to one run once quiet.
	for range 19 {
		writeBatch()
	}
	tiers := runTiers()
	hasTier1 := false
	for _, tr := range tiers {
		if tr >= 1 {
			hasTier1 = true
		}
	}
	if !hasTier1 || len(tiers) >= 16 {
		t.Fatalf("expected incremental tiered merge on closed partition during bulk load, got %d runs with tiers %v", len(tiers), tiers)
	}

	// Once quiet, whole-partition compaction settles to a single run with exact data.
	now.Add(int64(closedQuiet))
	s.kick()
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if got := len(runTiers()); got != 1 {
		t.Fatalf("runs after quiet window = %d, want 1", got)
	}
	if gotRows, gotSum := rowsAndSumOf(t, s.Table()); gotRows != int64(rows) || gotSum != int64(rows-1)*int64(rows)/2 {
		t.Fatalf("data mismatch: rows=%d sum=%d want rows=%d sum=%d", gotRows, gotSum, rows, int64(rows-1)*int64(rows)/2)
	}
}

func TestStartupClosedPartitionGraceWindow(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()
	now.Store((firstTimedHour+4)*hour + hour/2)

	dir := filepath.Join(t.TempDir(), "store")
	opts := StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeFanIn:    8,
		FlushInterval: -1,
	}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for range 4 {
		var buf bytes.Buffer
		for i := rows; i < rows+50; i++ {
			fmt.Fprintf(&buf, `{"n":%d,"ts":%d}`+"\n", i, int64(firstTimedHour)*3600e6+int64(i))
		}
		rows += 50
		if _, err := s.Append(buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		now.Add(int64(closedQuiet) / 4)
	}
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if got := runsOf(s); got != 4 {
		t.Fatalf("runs before reopen = %d, want 4", got)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen much later: cold boot must still respect closedQuiet before
	// launching background whole-partition compaction at t=0.
	now.Add(2 * hour)
	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if got := runsOf(s); got != 4 {
		t.Fatalf("runs immediately after cold reopen = %d, want 4 (startup grace window)", got)
	}

	// Advancing past closedQuiet lets background compaction complete normally.
	now.Add(int64(closedQuiet))
	s.kick()
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if got := runsOf(s); got != 1 {
		t.Fatalf("runs after startup grace window = %d, want 1", got)
	}
	if gotRows, gotSum := rowsAndSumOf(t, s.Table()); gotRows != int64(rows) || gotSum != int64(rows-1)*int64(rows)/2 {
		t.Fatalf("data mismatch: rows=%d sum=%d", gotRows, gotSum)
	}
}

func TestExplicitCompactBypassesStartupGraceWindow(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()
	now.Store((firstTimedHour+4)*hour + hour/2)

	dir := filepath.Join(t.TempDir(), "store")
	opts := StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeFanIn:    8,
		FlushInterval: -1,
	}
	s, err := OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for range 4 {
		var buf bytes.Buffer
		for i := rows; i < rows+50; i++ {
			fmt.Fprintf(&buf, `{"n":%d,"ts":%d}`+"\n", i, int64(firstTimedHour)*3600e6+int64(i))
		}
		rows += 50
		if _, err := s.Append(buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = OpenStore(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := runsOf(s); got != 1 {
		t.Fatalf("runs after explicit Compact() = %d, want 1", got)
	}
}

func TestStartupTieredMergeGraceWindow(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()
	now.Store((firstTimedHour+4)*hour + hour/2)

	dir := filepath.Join(t.TempDir(), "store")
	// Stage 20 runs (> maxClosedTieredRuns) with background merges disabled.
	s, err := OpenStore(dir, StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeFanIn:    -1,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := 0
	for range 20 {
		var buf bytes.Buffer
		for i := rows; i < rows+25; i++ {
			fmt.Fprintf(&buf, `{"n":%d,"ts":%d}`+"\n", i, int64(firstTimedHour)*3600e6+int64(i))
		}
		rows += 25
		if _, err := s.Append(buf.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	runsOf := func(st *Store) int {
		snap := st.Table().Snapshot()
		defer snap.Release()
		seen := map[uint64]bool{}
		for _, h := range snap.Parts() {
			seen[h.Run] = true
		}

		return len(seen)
	}

	// Reopen with background merging enabled: even though 20 runs exceeds
	// maxClosedTieredRuns (16), automatic tiered merges must stay deferred during
	// the closedQuiet startup window.
	now.Add(int64(time.Minute))
	s, err = OpenStore(dir, StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeFanIn:    8,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if got := runsOf(s); got != 20 {
		t.Fatalf("runs immediately after cold reopen = %d, want 20 (tiered merges deferred during startup grace window)", got)
	}

	// Advance past closedQuiet: background compaction must resume automatically.
	now.Add(int64(closedQuiet))
	s.kick()
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if got := runsOf(s); got != 1 {
		t.Fatalf("runs after closedQuiet elapsed = %d, want 1", got)
	}
	if gotRows, gotSum := rowsAndSumOf(t, s.Table()); gotRows != int64(rows) || gotSum != int64(rows-1)*int64(rows)/2 {
		t.Fatalf("data mismatch: rows=%d sum=%d", gotRows, gotSum)
	}
}

func TestThrottledMergePlanningUsesWorkerPool(t *testing.T) {
	skipSyncs(t)
	pool := NewMergeWorkerPool(2)
	s, err := OpenStore(filepath.Join(t.TempDir(), "store"), StoreOptions{
		SortKey:         []string{"k"},
		MergeFanIn:      -1,
		FlushInterval:   -1,
		MergeWorkerPool: pool,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	writeInterleavedRuns(t, s, 4096, 8)
	snap := s.Table().Snapshot()
	defer snap.Release()
	parts := snap.Parts()
	srcs := make([]*Handle, len(parts))
	copy(srcs, parts)

	// Hold 1 of 2 pool permits externally while planning across 4 ranges;
	// planning must stay within the pool's permit limit and release cleanly.
	if err := pool.Acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer pool.Release()

	var peakActive atomic.Int32
	stopPoll := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			cur := int32(pool.Active())
			for {
				prev := peakActive.Load()
				if cur <= prev || peakActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			select {
			case <-stopPoll:
				return
			default:
				runtime.Gosched()
			}
		}
	}()

	rm := &rangeMerges{
		s:          s,
		runs:       8,
		opts:       s.partOptions(),
		workerPool: pool,
	}
	for _, h := range srcs {
		p, oerr := h.EnsureOpen(t.Context())
		if oerr != nil {
			t.Fatal(oerr)
		}
		rm.srcs = append(rm.srcs, p)
	}
	if err := rm.plan(t.Context(), 4); err != nil {
		t.Fatalf("rm.plan: %v", err)
	}
	close(stopPoll)
	<-pollDone

	if peakActive.Load() > 2 {
		t.Fatalf("peak active merge workers during planning = %d, want <= 2", peakActive.Load())
	}
	if got := pool.Active(); got != 1 {
		t.Fatalf("pool.Active() after planning = %d, want 1 (external permit only)", got)
	}

	// Verify canceled context aborts planning promptly when all permits are held.
	if err := pool.Acquire(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer pool.Release()
	cctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	rm2 := &rangeMerges{
		s:          s,
		srcs:       rm.srcs,
		runs:       8,
		opts:       s.partOptions(),
		workerPool: pool,
	}
	if err := rm2.plan(cctx, 4); err == nil {
		t.Fatal("expected rm.plan to block and return deadline error when pool is exhausted")
	}
}

func TestHistoricalParallelIntraPartitionMergesAndCap(t *testing.T) {
	skipSyncs(t)
	gate := make(chan struct{})
	ready := make(chan struct{}, 2)
	beforeMergeCommit = func(PartMeta) {
		select {
		case ready <- struct{}{}:
		case <-gate:
		}
		<-gate
	}
	defer func() { beforeMergeCommit = nil }()

	budget := NewMergeBudget(1 << 30)
	// MergeBlocks = 2 * GOMAXPROCS sets closedTieredThreshold = FanIn (2).
	budget.SetPolicy(MergePolicy{FanIn: 2, MaxConcurrent: 2, Backlog: 6})
	s, err := OpenStore(t.TempDir(), StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeBlocks:   2 * runtime.GOMAXPROCS(0),
		FlushInterval: -1,
		MergeBudget:   budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	released := false
	defer func() {
		if !released {
			close(gate)
		}
	}()

	for i := range 8 {
		if _, err := s.Append(timedDocs(i*50, 50, 1)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-ready:
		case <-time.After(5 * time.Second):
			t.Fatal("expected two disjoint intra-partition merge jobs to run concurrently")
		}
	}
	if running, due := s.MergeState(); running != 2 || due != 4 || s.RunsDue() != 8 || s.ScheduledRuns() != 8 || !s.MergesBehind() {
		t.Fatalf("running=%d waiting=%d due=%d scheduled=%d behind=%v",
			running, due, s.RunsDue(), s.ScheduledRuns(), s.MergesBehind())
	}

	budget.SetPolicy(MergePolicy{FanIn: 2, MaxConcurrent: 1})
	close(gate)
	released = true
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if rows, sum := rowsAndSumOf(t, s.Table()); rows != 400 || sum != 399*200 {
		t.Fatalf("rows=%d sum=%d", rows, sum)
	}
}

func TestTieredPriorityAndPartitionRoundRobin(t *testing.T) {
	s := Store{opts: StoreOptions{MergeFanIn: 2, MergeBacklog: 4}}
	s.scheduled.Store(4)
	var parts []*Handle
	for _, m := range []PartMeta{
		{Run: 1, Tier: 2, Partition: 1},
		{Run: 2, Tier: 2, Partition: 1},
		{Run: 3, Tier: 0, Partition: 1},
		{Run: 4, Tier: 0, Partition: 1},
		{Run: 5, Tier: 0, Partition: 1},
		{Run: 6, Tier: 0, Partition: 1},
		{Run: 7, Tier: 0, Partition: 2},
		{Run: 8, Tier: 0, Partition: 2},
		{Run: 8, Tier: 0, Partition: 2},
	} {
		parts = append(parts, &Handle{PartMeta: m})
	}
	sets := pickMerges(parts, 2, false)
	sets = s.orderTieredSets(sets)
	if len(sets) != 4 {
		t.Fatalf("got %d sets, want 4", len(sets))
	}
	// Tier-0 runs come before Tier-2 under backlog, interleaved across partitions 1 and 2.
	wantFirst := [][2]int64{
		{1, 3}, // part 1, tier 0, first set (runs 3,4)
		{2, 7}, // part 2, tier 0, first set (runs 7,8)
		{1, 5}, // part 1, tier 0, second set (runs 5,6)
		{1, 1}, // part 1, tier 2 (runs 1,2)
	}
	for i, w := range wantFirst {
		if sets[i][0].partition != w[0] || int64(sets[i][0].id) != w[1] {
			t.Fatalf("set[%d] = (part=%d, run=%d), want (part=%d, run=%d)",
				i, sets[i][0].partition, sets[i][0].id, w[0], w[1])
		}
	}
	if group := sets[1][1].parts; len(group) != 2 || group[0] != parts[7] || group[1] != parts[8] {
		t.Fatal("multi-part run was split or reordered")
	}
}

func TestSettledPartitionCountsReadyHigherTiersAndQuietLoneRuns(t *testing.T) {
	s := Store{
		dir:  &Dir{mode: StorageModeLocal},
		opts: StoreOptions{Partition: time.Hour, MergeFanIn: 4, MergeBacklog: 4, MergeBlocks: 4 * runtime.GOMAXPROCS(0)},
	}
	var parts []*Handle
	for i, tier := range []int{3, 1, 1, 1, 1, 0} {
		h := &Handle{PartMeta: PartMeta{Partition: 1, Run: uint64(i + 1), Tier: tier}}
		h.Entry.Rows = 1
		parts = append(parts, h)
	}
	parts[0].Entry.Rows = 1000
	due, sched := s.runCounts(parts)
	if due != 5 || sched != 4 {
		t.Fatalf("settled partition: due=%d scheduled=%d, want due=5 scheduled=4", due, sched)
	}

	// Lone flushed runs across many closed partitions count toward due debt
	// without falsely inflating scheduled tiered backlog or MergePressure.
	var loneParts []*Handle
	for i := range 40 {
		h := &Handle{PartMeta: PartMeta{Partition: int64(i + 1), Run: uint64(i + 1), Tier: 0}}
		h.Entry.Rows = 10
		loneParts = append(loneParts, h)
	}
	due, sched = s.runCounts(loneParts)
	if due != 40 || sched != 0 {
		t.Fatalf("40 lone closed runs: due=%d scheduled=%d, want due=40 scheduled=0", due, sched)
	}
}

func TestQuietRewriteOfReopenedDeferredRun(t *testing.T) {
	skipSyncs(t)
	var now atomic.Int64
	now.Store((firstTimedHour + 3) * int64(time.Hour))
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()

	dir := t.TempDir()
	opts := StoreOptions{
		Partition:     time.Hour,
		TimeField:     "ts",
		FlushInterval: -1,
		MergeFanIn:    2,
		MergeBlocks:   2 * runtime.GOMAXPROCS(0),
		MergeBudget:   NewMergeBudget(1 << 30),
	}
	opts.MergeBudget.SetPolicy(MergePolicy{DeferWordIndexTier: 3})
	open := func() *Store {
		s, err := OpenStore(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	check := func(s *Store, wantDeferred bool) {
		t.Helper()
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatal(err)
		}
		snap := s.Table().Snapshot()
		defer snap.Release()
		if len(snap.Parts()) != 1 || snap.Parts()[0].DeferredIndexes() != wantDeferred || snap.Parts()[0].MetaDeferredIndexes() != wantDeferred {
			t.Fatalf("parts=%d deferred=%v meta=%v, want 1 part deferred=%v",
				len(snap.Parts()), snap.Parts()[0].DeferredIndexes(), snap.Parts()[0].MetaDeferredIndexes(), wantDeferred)
		}
	}

	s := open()
	for i := range 2 {
		if _, err := s.Append(timedDocs(i*100, 100, 1)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	check(s, true)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with DeferWordIndexTier disabled: startupQuiet holds off the
	// rewrite until closedQuiet elapses, then finalization builds full indexes.
	opts.MergeBudget.SetPolicy(MergePolicy{})
	s = open()
	defer s.Close()
	check(s, true)
	now.Add(int64(closedQuiet))
	check(s, false)
	if s.RunsDue() != 0 {
		t.Fatalf("final rewrite left RunsDue=%d, want 0", s.RunsDue())
	}
}

func TestLazyDeferredHandleNeverPromotedInPlace(t *testing.T) {
	lazy := NewLazyHandle(manifest.PartEntry{
		Key:             "000001.part",
		Location:        manifest.LocationS3,
		Run:             42,
		Tier:            1,
		Partition:       1,
		Rows:            1000,
		DeferredIndexes: true,
	}, nil, nil)
	if lazy.IsOpen() {
		t.Fatal("lazy handle must stay unopened")
	}
	run := sortedRun{id: 42, tier: 1, partition: 1, parts: []*Handle{lazy}}
	if !deferredRun(run) {
		t.Fatal("deferredRun missed unopened lazy handle with Entry.DeferredIndexes")
	}
	if !isLoneRewrite([]sortedRun{run}) {
		t.Fatal("isLoneRewrite missed lone deferred run")
	}
	job := &coldCompactJob{
		partition:   1,
		baseLoc:     manifest.LocationS3,
		promoteOnly: true,
		deltaRuns:   []sortedRun{run},
		deltaInputs: []*Handle{lazy},
	}
	if canPromoteInPlace(job) {
		t.Fatal("canPromoteInPlace promoted unopened deferred-index delta into cold base")
	}
	taken, _ := wholeRuns([]*Handle{lazy})
	if !taken[partRun{1, 42}] {
		t.Fatal("wholeRuns missed unopened deferred-index handle")
	}
	s := Store{}
	if !s.runWordIndexMismatch(run) {
		t.Fatal("runWordIndexMismatch missed unopened deferred-index handle")
	}
}

func TestClosedSetReservedSlotPreventsStarvation(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	now.Store((firstTimedHour + 5) * hour)
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()

	dir := t.TempDir()
	// Stage two closed partitions with background merges disabled:
	// partition 1 has 4 Tier-0 runs (2 tiered sets of FanIn=2),
	// partition 2 has 2 Tier-0 runs that become quiet first.
	s, err := OpenStore(dir, StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		MergeFanIn:    -1,
		FlushInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if _, err := s.Append(timedDocs(i*50, 50, 2)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 4 {
		if _, err := s.Append(timedDocs(i*50, 50, 1)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	budget := NewMergeBudget(1 << 30)
	budget.SetPolicy(MergePolicy{FanIn: 2, MaxConcurrent: 2})
	var sawPart1, sawPart2 atomic.Bool
	gate := make(chan struct{})
	ready := make(chan struct{}, 2)
	beforeMergeCommit = func(meta PartMeta) {
		switch meta.Partition {
		case firstTimedHour:
			sawPart1.Store(true)
		case firstTimedHour + 1:
			sawPart2.Store(true)
		}
		select {
		case ready <- struct{}{}:
		case <-gate:
		}
		<-gate
	}
	defer func() { beforeMergeCommit = nil }()

	s, err = OpenStore(dir, StoreOptions{
		TimeField:     "ts",
		Partition:     time.Hour,
		FlushInterval: -1,
		MergeBudget:   budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	released := false
	defer func() {
		if !released {
			close(gate)
		}
	}()

	// Make partition 2 quiet while partition 1 receives fresh arrivals so
	// partition 1 only runs tiered sets while partition 2 needs closedSet.
	now.Add(int64(closedQuiet) + int64(time.Second))
	s.mu.Lock()
	s.arrived[firstTimedHour] = now.Load()
	s.arrived[firstTimedHour+1] = now.Load() - int64(closedQuiet) - int64(time.Second)
	clear(s.startupQuiet)
	s.mu.Unlock()
	s.kick()

	for range 2 {
		select {
		case <-ready:
		case <-time.After(5 * time.Second):
			t.Fatal("expected both tiered partition and quiet closed partition to launch concurrently")
		}
	}
	if !sawPart1.Load() || !sawPart2.Load() {
		t.Fatalf("sawPart1=%v sawPart2=%v, want both scheduled concurrently", sawPart1.Load(), sawPart2.Load())
	}
	close(gate)
	released = true
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
}

func TestDuplicateMergeInputs(t *testing.T) {
	for _, n := range []int{16, 32, 33, 10000} {
		parts := make([]*Handle, n)
		for i := range parts {
			parts[i] = &Handle{}
		}
		if duplicateMergeInputs(parts) {
			t.Fatalf("rejected %d distinct inputs", n)
		}
		parts[n-1] = parts[0]
		if !duplicateMergeInputs(parts) {
			t.Fatalf("missed repeated input among %d", n)
		}
	}
}
