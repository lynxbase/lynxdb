package colstore

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func lonePartitionDocs(days, rowsPerDay int) []byte {
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	base := time.Date(2025, time.December, 1, 0, 0, 0, 0, time.UTC)
	var b strings.Builder
	for d := range days {
		dayStart := base.Add(time.Duration(d) * 24 * time.Hour).UnixMicro()
		for i := range rowsPerDay {
			fmt.Fprintf(&b, `{"ts":%d,"msg":"%s %s %s req=%x"}`+"\n",
				dayStart+int64(i)*1000,
				words[i%len(words)], words[(i*3)%len(words)], words[(i*7)%len(words)],
				uint64(d*rowsPerDay+i)*0x9e3779b97f4a7c15)
		}
	}
	return []byte(b.String())
}

// TestLoneFlushedRewritesAreBounded verifies that concurrent rewrites of lone
// flushed runs are capped in both background closed-partition merges and
// explicit Compact, while rewriting every partition with word lists.
func TestLoneFlushedRewritesAreBounded(t *testing.T) {
	skipSyncs(t)
	const days = 8
	const rowsPerDay = 256
	data := lonePartitionDocs(days, rowsPerDay)

	for _, tc := range []struct {
		name    string
		compact bool
		limit   int
	}{
		{name: "background_limit1", compact: false, limit: 1},
		{name: "background_limit2", compact: false, limit: 2},
		{name: "compact_limit1", compact: true, limit: 1},
		{name: "compact_limit2", compact: true, limit: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inFlight, maxInFlight, commits atomic.Int32
			beforeMergeCommit = func(PartMeta) {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(15 * time.Millisecond)
				inFlight.Add(-1)
				commits.Add(1)
			}
			defer func() { beforeMergeCommit = nil }()

			var now atomic.Int64
			now.Store(time.Date(2026, time.January, 10, 0, 0, 0, 0, time.UTC).UnixNano())
			timeNow = func() time.Time { return time.Unix(0, now.Load()) }
			defer func() { timeNow = time.Now }()

			budget := NewMergeBudget(0)
			budget.setLoneRewriteLimit(tc.limit)
			opts := StoreOptions{
				TimeField:     "ts",
				BlockRows:     128,
				Partition:     24 * time.Hour,
				FlushInterval: -1,
				MergeBudget:   budget,
			}
			if tc.compact {
				opts.MergeFanIn = -1
			}
			s, err := OpenStore(t.TempDir(), opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			if _, err := s.Append(data); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if tc.compact {
				if err := s.Compact(); err != nil {
					t.Fatal(err)
				}
			} else {
				now.Add(int64(closedQuiet))
				s.kick()
				if err := s.Settle(); err != nil {
					t.Fatal(err)
				}
			}

			if got := int(maxInFlight.Load()); got > tc.limit {
				t.Fatalf("max concurrent lone rewrites = %d, want <= %d", got, tc.limit)
			}
			if got := int(commits.Load()); got != days {
				t.Fatalf("commits = %d, want %d", got, days)
			}
			if running, due := s.MergeState(); running != 0 || due != 0 {
				t.Fatalf("MergeState = (%d, %d), want (0, 0)", running, due)
			}
			snap := s.Table().Snapshot()
			defer snap.Release()
			var totalRows uint64
			for _, h := range snap.Parts() {
				if h.Tier == 0 {
					t.Errorf("partition %d left at tier 0", h.Partition)
				}
				totalRows += h.Rows
			}
			if totalRows != days*rowsPerDay {
				t.Fatalf("rows = %d, want %d", totalRows, days*rowsPerDay)
			}
		})
	}
}

// TestMultiRunMergesDoNotWaitForLoneRewriteSlots verifies that merges of
// several runs proceed without waiting on the lone flushed-run rewrite gate.
func TestMultiRunMergesDoNotWaitForLoneRewriteSlots(t *testing.T) {
	skipSyncs(t)
	loneEntered := make(chan struct{})
	loneRelease := make(chan struct{})
	var loneOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(loneRelease) }) }
	defer unblock()

	var now atomic.Int64
	openDay := time.Date(2026, time.January, 10, 12, 0, 0, 0, time.UTC)
	closedDay := time.Date(2025, time.December, 1, 0, 0, 0, 0, time.UTC)
	now.Store(openDay.UnixNano())
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()

	closedPartition := closedDay.UnixNano() / int64(24*time.Hour)
	openPartition := openDay.UnixNano() / int64(24*time.Hour)
	multiDone := make(chan struct{})
	var multiOnce sync.Once

	beforeMergeCommit = func(meta PartMeta) {
		switch meta.Partition {
		case closedPartition:
			loneOnce.Do(func() { close(loneEntered) })
			<-loneRelease
		case openPartition:
			multiOnce.Do(func() { close(multiDone) })
		}
	}
	defer func() { beforeMergeCommit = nil }()

	budget := NewMergeBudget(0)
	budget.setLoneRewriteLimit(1)
	s, err := OpenStore(t.TempDir(), StoreOptions{
		TimeField:     "ts",
		BlockRows:     128,
		Partition:     24 * time.Hour,
		MergeFanIn:    2,
		FlushInterval: -1,
		MergeBudget:   budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Write one lone flushed run into a closed partition and let its rewrite occupy the sole slot.
	if _, err := s.Append(fmt.Appendf(nil, `{"ts":%d,"msg":"lone event"}`+"\n", closedDay.UnixMicro())); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	now.Add(int64(closedQuiet))
	s.kick()
	select {
	case <-loneEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("lone rewrite did not start")
	}

	// Now flush two runs into the open partition: the 2-run tier merge must run
	// even while the lone-rewrite slot is occupied.
	for i := range 2 {
		if _, err := s.Append(fmt.Appendf(nil, `{"ts":%d,"msg":"open event %d"}`+"\n", openDay.UnixMicro()+int64(i), i)); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-multiDone:
	case <-time.After(5 * time.Second):
		t.Fatal("multi-run merge blocked behind lone flushed-run rewrite")
	}

	unblock()
	if err := s.Settle(); err != nil {
		t.Fatal(err)
	}
	if rows, _ := rowsAndSumOf(t, s.Table()); rows != 3 {
		t.Fatalf("rows = %d, want 3", rows)
	}
}

// TestSharedBudgetBoundsLoneRewritesAcrossStores verifies that stores sharing
// a MergeBudget enforce the lone-rewrite bound together and wake each other
// without stalling when a waiting store closes.
func TestSharedBudgetBoundsLoneRewritesAcrossStores(t *testing.T) {
	skipSyncs(t)
	var inFlight, maxInFlight atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()

	beforeMergeCommit = func(PartMeta) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		enterOnce.Do(func() { close(entered) })
		<-release
		inFlight.Add(-1)
	}
	defer func() { beforeMergeCommit = nil }()

	budget := NewMergeBudget(0)
	budget.setLoneRewriteLimit(1)
	opts := StoreOptions{
		TimeField:     "ts",
		BlockRows:     128,
		Partition:     24 * time.Hour,
		MergeFanIn:    -1,
		FlushInterval: -1,
		MergeBudget:   budget,
	}
	a, err := OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	c, err := OpenStore(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	data := lonePartitionDocs(2, 64)
	for _, s := range []*Store{a, b, c} {
		if _, err := s.Append(data); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}

	aDone := make(chan error, 1)
	go func() { aDone <- a.Compact() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("store a did not acquire rewrite slot")
	}

	bDone := make(chan error, 1)
	go func() { bDone <- b.Compact() }()
	cDone := make(chan error, 1)
	go func() { cDone <- c.Compact() }()

	// Wait until b and c register on the shared rewrite gate.
	deadline := time.Now().Add(5 * time.Second)
	for {
		budget.rewriteMu.Lock()
		waiters := len(budget.rewriteWaiters)
		budget.rewriteMu.Unlock()
		if waiters >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 2 waiting stores, got %d", waiters)
		}
		time.Sleep(time.Millisecond)
	}

	// Closing a waiting store must return promptly and leave no leaked waiter.
	within(t, "Close waiting store b", func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := <-bDone; err != ErrClosed {
		t.Fatalf("closed store Compact = %v, want ErrClosed", err)
	}

	// Release the barrier so both a and c drain sequentially through the 1 slot.
	unblock()
	if err := <-aDone; err != nil {
		t.Fatalf("store a Compact = %v", err)
	}
	if err := <-cDone; err != nil {
		t.Fatalf("store c Compact = %v", err)
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("max concurrent lone rewrites across stores = %d, want 1", got)
	}
	budget.rewriteMu.Lock()
	active, waiters := budget.rewriteActive, len(budget.rewriteWaiters)
	budget.rewriteMu.Unlock()
	if active != 0 || waiters != 0 {
		t.Fatalf("rewrite gate leaked state: active=%d waiters=%d", active, waiters)
	}
}

// TestDropPartitionDoesNotWaitForDeferredLoneRewrite verifies that partitions
// waiting for a lone-rewrite slot are not marked busy and can be dropped
// immediately while another partition holds the active slot.
func TestDropPartitionDoesNotWaitForDeferredLoneRewrite(t *testing.T) {
	skipSyncs(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()

	var blockedPart atomic.Int64
	beforeMergeCommit = func(meta PartMeta) {
		enterOnce.Do(func() {
			blockedPart.Store(meta.Partition)
			close(entered)
		})
		<-release
	}
	defer func() { beforeMergeCommit = nil }()

	budget := NewMergeBudget(0)
	budget.setLoneRewriteLimit(1)
	s, err := OpenStore(t.TempDir(), StoreOptions{
		TimeField:     "ts",
		BlockRows:     128,
		Partition:     24 * time.Hour,
		MergeFanIn:    -1,
		FlushInterval: -1,
		MergeBudget:   budget,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.Append(lonePartitionDocs(4, 64)); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	compacted := make(chan error, 1)
	go func() { compacted <- s.Compact() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first lone rewrite did not start")
	}

	// Pick a deferred partition (different from the one currently rewriting) and drop it.
	base := time.Date(2025, time.December, 1, 0, 0, 0, 0, time.UTC)
	dropDay := base.Add(2 * 24 * time.Hour)
	if dropDay.UnixNano()/int64(24*time.Hour) == blockedPart.Load() {
		dropDay = base.Add(3 * 24 * time.Hour)
	}
	within(t, "DropPartition on deferred lone rewrite", func() {
		st, err := s.DropPartition(t.Context(), dropDay)
		if err != nil || st.Events != 64 {
			t.Errorf("DropPartition = %+v, %v", st, err)
		}
	})

	unblock()
	if err := <-compacted; err != nil {
		t.Fatal(err)
	}
	if rows, _ := rowsAndSumOf(t, s.Table()); rows != 3*64 {
		t.Fatalf("rows = %d, want %d", rows, 3*64)
	}
}
