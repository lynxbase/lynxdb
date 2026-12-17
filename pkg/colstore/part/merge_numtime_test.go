package part

import (
	"bytes"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// TestMergeKeepsNumericTime checks that rows whose _time was sent as an
// integer keep the time shredded from it through a merge.
func TestMergeKeepsNumericTime(t *testing.T) {
	t.Parallel()
	opts := shred.Options{TimeFields: []string{"_time"}}
	build := func(doc string) *Part {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: mergeKey})
		b := shred.NewBatch(opts)
		if err := b.AddJSON([]byte(doc), 0); err != nil {
			t.Fatal(err)
		}
		if err := w.WriteBatch(b); err != nil || w.Close() != nil {
			t.Fatal("write failed")
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}

		return p
	}
	srcs := []*Part{build(`{"_time":1796740384,"m":"a"}`), build(`{"_time":1796740484000,"m":"b"}`)}
	_, before := readAll(t, srcs[0])
	_, before1 := readAll(t, srcs[1])
	want := []int64{before[0], before1[0]}
	if want[0] != 1796740384e9 || want[1] != 1796740484e9 {
		t.Fatalf("part times = %v", want)
	}
	_, got := readAll(t, mergeParts(t, srcs, 1024))
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("merged times = %v, want %v", got, want)
	}
}
