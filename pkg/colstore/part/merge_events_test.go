package part

import (
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestMergeSparseRunAcrossWindows(t *testing.T) {
	t.Parallel()
	// The range starts and ends inside bitmap words. The first run
	// crosses a window with no sparse values, then an output block cut.
	const start = 13
	const end = start + 2*eventWindowRows + 71
	docs := make([]string, end+9)
	times := make([]int64, len(docs))
	for i := range docs {
		svc := "b"
		if i < start {
			svc = "a"
		} else if i >= end {
			svc = "c"
		}
		doc := fmt.Sprintf(`{"svc":%q,"seq":%d`, svc, i)
		if i < start+eventWindowRows || i >= start+2*eventWindowRows {
			if i%3 != 0 {
				doc += fmt.Sprintf(`,"value":%d,"tag":"%016x"`, i*17, i)
			}
			if i >= start+2*eventWindowRows {
				doc += `,"level":3`
			}
		}
		docs[i], times[i] = doc+"}", int64(i)
	}

	src := orderedPart(t, docs, times)
	lo, hi := AppendKeyString(nil, []byte("b")), AppendKeyString(nil, []byte("c"))
	dst := mergeRange(t, []*Part{src}, 2*eventWindowRows+19, lo, hi)
	got, ts := readAll(t, dst)
	if len(got) != end-start {
		t.Fatalf("got %d rows, want %d", len(got), end-start)
	}
	for i, doc := range got {
		if ts[i] != times[start+i] || !sameJSON(t, doc, docs[start+i]) {
			t.Fatalf("row %d: got %s @%d, want %s @%d", i, doc, ts[i], docs[start+i], times[start+i])
		}
	}
}

func TestMergeSparsePhysicalOrdinals(t *testing.T) {
	t.Parallel()
	// Only two sparse columns, separated by enough dense columns that
	// the last physical ordinal cannot be represented in 16 bits.
	const last = 1 << 16
	c := mergeCursor{end: shred.MaxRows, cols: make([]*mergeColumn, last+1)}
	for _, j := range []int{1, last - 1, last} {
		c.cols[j] = new(mergeColumn)
		c.cols[j].Valid = make(vec.Bitmap, vec.BitmapWords(c.end))
		c.cols[j].Valid.Set(c.end - 1)
	}
	c.sparse = []int{1, last}
	c.refill(c.end - 2)
	if !slices.Equal(c.offsets, []int{0, 0, 2}) || !slices.Equal(c.wideEvents, []int{1, last}) {
		t.Fatalf("last two rows have offsets %v and columns %v", c.offsets, c.wideEvents)
	}
	c.sparse[1] = last - 1
	c.refill(c.end - 1)
	if c.wideEvents != nil || !slices.Equal(c.events, []uint16{1, last - 1}) {
		t.Fatalf("last row has columns %v, wide %v", c.events, c.wideEvents)
	}
}

func TestMergeSparseWindowCapacity(t *testing.T) {
	t.Parallel()
	// Fill the event budget before the row limit. The second window has
	// slightly more values and must still fit in the same budget.
	const columns = 1024
	const rows = maxWindowEvents / columns
	c := mergeCursor{end: 2 * rows}
	for j := range columns {
		col := new(mergeColumn)
		col.Valid = make(vec.Bitmap, vec.BitmapWords(c.end))
		col.Valid.SetAll(c.end)
		col.Valid[0] &^= 1
		c.cols = append(c.cols, col)
		c.sparse = append(c.sparse, j)
	}
	for _, start := range []int{0, rows} {
		c.refill(start)
		want := maxWindowEvents
		if start == 0 {
			want -= columns
		}
		if len(c.offsets) != rows+1 || len(c.events) != want || cap(c.events) > maxWindowEvents {
			t.Fatalf("row %d: %d rows, %d events, capacity %d", start, len(c.offsets)-1, len(c.events), cap(c.events))
		}
	}
}
