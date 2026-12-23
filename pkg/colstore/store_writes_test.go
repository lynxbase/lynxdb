package colstore

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

// The writes of a store are counted by tier: flushed runs without lists of
// words, the merge that takes them in with lists.
func TestStoreCountsWritesByTier(t *testing.T) {
	t.Parallel()
	s, err := OpenStore(t.TempDir(), StoreOptions{TimeField: "ts", BlockRows: 4096, MergeFanIn: -1, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	for run := range 2 {
		var b strings.Builder
		for i := range 8192 {
			fmt.Fprintf(&b, `{"ts":%d,"msg":"%s %s %s %s request %x"}`+"\n", 1_700_000_000_000+run*10_000+i,
				words[i%len(words)], words[i*7%len(words)], words[i*3%len(words)], words[i%5], uint64(i)*0x9e3779b97f4a7c15)
		}
		if _, err := s.Append([]byte(b.String())); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	tiers := map[int]TierWrites{}
	for _, w := range s.Writes() {
		tiers[w.Tier] = w
	}
	flushed, merged := tiers[0], tiers[1]
	if flushed.Rows != 2*8192 || flushed.Indexed != 0 || merged.Rows != 2*8192 || merged.Indexed == 0 || merged.Copied != 0 {
		t.Fatalf("writes by tier: %+v", s.Writes())
	}
}

// A partition that holds one flushed run is written again by compaction, so
// that its blocks get lists of their words like those of merged runs.
func TestCompactionListsTheWordsOfLoneFlushedRuns(t *testing.T) {
	t.Parallel()
	s, err := OpenStore(t.TempDir(), StoreOptions{TimeField: "ts", BlockRows: 4096, Partition: 24 * time.Hour, MergeFanIn: -1,
		FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	day := int64(24 * time.Hour / time.Microsecond)
	for d := range 3 {
		var b strings.Builder
		for i := range 8192 {
			fmt.Fprintf(&b, `{"ts":%d,"msg":"%s %s %s request %x"}`+"\n", 1_700_000_000_000_000+int64(d)*day+int64(i),
				words[i%len(words)], words[i*7%len(words)], words[i*3%len(words)], uint64(i)*0x9e3779b97f4a7c15)
		}
		if _, err := s.Append([]byte(b.String())); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	for _, h := range snap.Parts() {
		if h.Tier == 0 {
			t.Errorf("a flushed run of partition %d is left as flushed", h.Partition)
		}
	}
	tiers := map[int]TierWrites{}
	for _, w := range s.Writes() {
		tiers[w.Tier] = w
	}
	if merged := tiers[1]; merged.Rows != 3*8192 || merged.Indexed == 0 {
		t.Fatalf("writes by tier: %+v", s.Writes())
	}
}

// Closed partitions that rows no longer reach have their flushed runs
// written again by the merger, without a compaction: a run alone in its
// partitions, and a late run in a partition that a merged run settles,
// which keeps that run as it is.
func TestClosedPartitionsListTheWordsOfFlushedRuns(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()
	// Half an hour into the fifth hour: the first three have closed.
	now.Store((firstTimedHour+4)*hour + hour/2)
	s, err := OpenStore(t.TempDir(), StoreOptions{TimeField: "ts", BlockRows: 4096, Partition: time.Hour, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	docs := func(hourOf, first, n int) []byte {
		var b strings.Builder
		for i := first; i < first+n; i++ {
			fmt.Fprintf(&b, `{"ts":%d,"msg":"%s %s %s request %x"}`+"\n", (int64(firstTimedHour)+int64(hourOf))*3600e6+int64(i),
				words[i%len(words)], words[i*7%len(words)], words[i*3%len(words)], uint64(i)*0x9e3779b97f4a7c15)
		}

		return []byte(b.String())
	}
	write := func(data []byte) {
		t.Helper()
		if _, err := s.Append(data); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		now.Add(int64(closedQuiet))
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatal(err)
		}
	}
	runs := func() map[int64]map[uint64]int {
		snap := s.Table().Snapshot()
		defer snap.Release()
		out := map[int64]map[uint64]int{}
		for _, h := range snap.Parts() {
			if out[h.Partition] == nil {
				out[h.Partition] = map[uint64]int{}
			}
			out[h.Partition][h.Run] = h.Tier
		}

		return out
	}
	// One flush writes one run over the three hours.
	write(append(append(docs(0, 0, 8192), docs(1, 0, 8192)...), docs(2, 0, 8192)...))
	merged := runs()
	for p, rs := range merged {
		for run, tier := range rs {
			if len(rs) != 1 || tier == 0 {
				t.Fatalf("partition %d holds runs %v, want one merged run (run %d)", p, rs, run)
			}
		}
	}
	if running, due := s.MergeState(); running != 0 || due != 0 {
		t.Fatalf("%d merges running and %d runs due once quiet, want none", running, due)
	}
	// A few late rows in the first hour are written again alone.
	write(docs(0, 8192, 500))
	first := runs()[firstTimedHour]
	if len(first) != 2 {
		t.Fatalf("first hour holds runs %v, want its merged run and the late one", first)
	}
	for run, tier := range first {
		if _, kept := merged[firstTimedHour][run]; !kept && tier == 0 {
			t.Fatalf("the late run %d is left as flushed", run)
		}
	}
	for run := range merged[firstTimedHour] {
		if _, kept := first[run]; !kept {
			t.Fatalf("the merged run %d of the first hour was written again for late rows", run)
		}
	}
	if running, due := s.MergeState(); running != 0 || due != 0 {
		t.Fatalf("%d merges running and %d runs due once quiet, want none", running, due)
	}
	tiers := map[int]TierWrites{}
	for _, w := range s.Writes() {
		tiers[w.Tier] = w
	}
	if w := tiers[1]; w.Rows != 3*8192+500 || w.Indexed == 0 {
		t.Fatalf("writes by tier: %+v", s.Writes())
	}
}

// Late rows that keep reaching a closed partition which a merged run
// settles are merged by tier as they come, without waiting for the
// partition to go quiet.
func TestLateFlushesIntoASettledPartitionMergeByTier(t *testing.T) {
	skipSyncs(t)
	hour := int64(time.Hour)
	var now atomic.Int64
	timeNow = func() time.Time { return time.Unix(0, now.Load()) }
	defer func() { timeNow = time.Now }()
	now.Store((firstTimedHour+4)*hour + hour/2)
	s, err := OpenStore(t.TempDir(), StoreOptions{TimeField: "ts", Partition: time.Hour, MergeFanIn: 8, FlushInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	write := func(first, n int, wait time.Duration) {
		t.Helper()
		var b strings.Builder
		for i := first; i < first+n; i++ {
			fmt.Fprintf(&b, `{"ts":%d,"n":%d}`+"\n", int64(firstTimedHour)*3600e6+int64(i), i)
		}
		if _, err := s.Append([]byte(b.String())); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		now.Add(int64(wait))
		s.kick()
		if err := s.Settle(); err != nil {
			t.Fatal(err)
		}
	}
	write(0, 8192, closedQuiet)
	// Twenty late flushes a second apart: the partition never goes quiet.
	for k := range 20 {
		write(8192+50*k, 50, time.Second)
	}
	snap := s.Table().Snapshot()
	defer snap.Release()
	flushed := map[uint64]bool{}
	for _, h := range snap.Parts() {
		if h.Tier == 0 {
			flushed[h.Run] = true
		}
	}
	if len(flushed) >= 8 {
		t.Fatalf("%d flushed runs wait in a settled partition at fan-in 8", len(flushed))
	}
	if rows, _ := rowsAndSumOf(t, s.Table()); rows != 8192+20*50 {
		t.Fatalf("%d rows", rows)
	}
}

// A store whose parts keep no lists of words writes none at any tier: not in
// its flushed runs, not in the merges by tier, not in the compaction; the
// same store with lists builds them in its merges.
func TestAStoreWithoutWordIndexListsNoWordsAtAnyTier(t *testing.T) {
	t.Parallel()
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	for _, noWordIndex := range []bool{true, false} {
		s, err := OpenStore(t.TempDir(), StoreOptions{TimeField: "ts", BlockRows: 4096, MergeFanIn: 2, FlushInterval: -1,
			Part: part.Options{NoWordIndex: noWordIndex}})
		if err != nil {
			t.Fatal(err)
		}
		for run := range 3 {
			var b strings.Builder
			for i := range 8192 {
				fmt.Fprintf(&b, `{"ts":%d,"msg":"%s %s %s request %x"}`+"\n", 1_700_000_000_000+run*10_000+i,
					words[i%len(words)], words[i*7%len(words)], words[i*3%len(words)], uint64(i)*0x9e3779b97f4a7c15)
			}
			if _, err := s.Append([]byte(b.String())); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		// Let the fan-in-2 tier merge finish before compaction so both a tier
		// merge (tier 1) and the final compaction (tier 2) are exercised.
		if err := s.Settle(); err != nil {
			t.Fatal(err)
		}
		if err := s.Compact(); err != nil {
			t.Fatal(err)
		}
		listed, merged := int64(0), 0
		for _, w := range s.Writes() {
			listed += w.Indexed
			if w.Tier > 0 {
				merged++
			}
		}
		if merged < 2 || noWordIndex != (listed == 0) {
			t.Errorf("without lists %v: writes by tier %+v", noWordIndex, s.Writes())
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestDefaultFanInCutsRedundantTierLists verifies that default store merges
// (MergeFanIn == 0, default 16) build fewer intermediate word lists and write
// fewer merge bytes than MergeFanIn == 8 while keeping word lists on
// intermediate Tier-1 runs.
func TestDefaultFanInCutsRedundantTierLists(t *testing.T) {
	skipSyncs(t)
	words := strings.Fields("error failed timeout payment order cache user retry connection refused upstream")
	chunks := make([][]byte, 80)
	for run := range chunks {
		var b strings.Builder
		for i := range 256 {
			fmt.Fprintf(&b, `{"ts":%d,"k":"k%03d","msg":"%s %s %s req %x"}`+"\n",
				1_700_000_000_000+run*1000+i, (i*13+run)%97,
				words[i%len(words)], words[(i*3+run)%len(words)], words[(i*7)%len(words)], uint64(run*256+i)*0x9e3779b97f4a7c15)
		}
		chunks[run] = []byte(b.String())
	}

	runStore := func(fanIn int) (tiers map[int]TierWrites, totalIndexed, mergedBytes int64) {
		s, err := OpenStore(t.TempDir(), StoreOptions{
			SortKey:       []string{"k"},
			TimeField:     "ts",
			BlockRows:     512,
			MergeFanIn:    fanIn,
			FlushInterval: -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		for _, c := range chunks {
			if _, err := s.Append(c); err != nil {
				t.Fatal(err)
			}
			if err := s.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Settle(); err != nil {
			t.Fatal(err)
		}
		// Intermediate Tier-1 runs must still carry word lists before Compact.
		var t1Indexed int64
		for _, w := range s.Writes() {
			if w.Tier == 1 {
				t1Indexed += w.Indexed
			}
		}
		if t1Indexed == 0 {
			t.Fatalf("fanIn=%d: expected word lists on intermediate Tier-1 runs before Compact", fanIn)
		}
		if err := s.Compact(); err != nil {
			t.Fatal(err)
		}
		tiers = map[int]TierWrites{}
		for _, w := range s.Writes() {
			tiers[w.Tier] = w
			totalIndexed += w.Indexed
		}
		_, mergedBytes = s.Written()

		return tiers, totalIndexed, mergedBytes
	}

	fixedTiers, fixedIndexed, fixedMerged := runStore(8)
	defTiers, defIndexed, defMerged := runStore(0)
	if fixedTiers[2].Rows == 0 {
		t.Fatalf("expected fixed fanIn=8 to trigger a Tier-2 merge on 64 runs: %+v", fixedTiers)
	}
	if defIndexed >= fixedIndexed {
		t.Fatalf("default flush fan-in indexed %d blocks vs %d with fixed fanIn=8 (def=%+v, fixed=%+v)",
			defIndexed, fixedIndexed, defTiers, fixedTiers)
	}
	if defMerged >= fixedMerged {
		t.Fatalf("default flush fan-in wrote %d merge bytes vs %d with fixed fanIn=8", defMerged, fixedMerged)
	}
}
