package colstore

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// The writes of a store are counted by tier: flushed runs without lists of
// words, the merge that takes them in with lists.
func TestStoreCountsWritesByTier(t *testing.T) {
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
