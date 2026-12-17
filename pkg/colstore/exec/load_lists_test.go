package exec_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/exec"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
)

// TestLoadBuildsWordIndexImmediately verifies that a multi-run Store.Load
// produces indexed Tier-1 parts that answer word count and word filter queries
// via directory counts and word lists immediately without calling Compact.
func TestLoadBuildsWordIndexImmediately(t *testing.T) {
	t.Parallel()
	s, err := colstore.OpenStore(filepath.Join(t.TempDir(), "store"), colstore.StoreOptions{
		SortKey: []string{"svc"}, BlockRows: 4096, BufferBytes: 128 << 10, MergeFanIn: 8, FlushInterval: -1,
		Part: part.Options{NoWordIndex: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	words := []string{"error", "failed", "timeout", "payment", "order", "cache", "user", "retry", "refused", "upstream"}
	err = s.Load(context.Background(), 0, 0, func(l *colstore.Loader) error {
		for bi := range 16 {
			b := l.Batch()
			var nbytes int
			for j := range 1024 {
				i := bi*1024 + j
				line := fmt.Sprintf(`{"n":%d,"svc":"s%02d","msg":"%s %s %s req%x"}`,
					i, (i*7)%19, words[i%len(words)], words[(i*3)%len(words)], words[(i*5)%len(words)], uint64(i)*0x9e3779b97f4a7c15)
				if err := b.AddJSON([]byte(line), l.At); err != nil {
					return err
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

	snap, err := s.ReadSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	for _, h := range snap.Parts() {
		if h.Tier != 1 {
			t.Fatalf("part run=%d has tier %d, want 1", h.Run, h.Tier)
		}
	}

	singleWord := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase())},
		Aggs:  []exec.Agg{{Name: "count", Func: exec.Count}},
	}
	stats := agreeCompare(t, snap, singleWord, false, "single word count after Load")
	if stats.CountedByDirectory == 0 || stats.WordsByText != 0 {
		t.Fatalf("single word count after Load did not use directory counts: %+v", stats)
	}

	twoWords := &exec.Aggregate{
		Input: &exec.Scan{Filter: exec.And(
			exec.Match(anyOf("msg"), tokenfilter.Word("error").IgnoreCase()),
			exec.Match(anyOf("msg"), tokenfilter.Word("failed").IgnoreCase()),
		)},
		Aggs: []exec.Agg{{Name: "count", Func: exec.Count}},
	}
	stats = agreeCompare(t, snap, twoWords, false, "two-word AND count after Load")
	if stats.WordsByList == 0 || stats.WordsByText != 0 {
		t.Fatalf("two-word query after Load did not use word lists: %+v", stats)
	}
}
