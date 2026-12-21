package part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
)

func TestMergePrefetchesUpcomingBlocksEvenAfterPriorReads(t *testing.T) {
	t.Parallel()
	var srcs []*Part
	for src := range 2 {
		var docs []string
		var times []int64
		for seq := range 2048 {
			docs = append(docs, fmt.Sprintf(`{"src":%d,"seq":%d,"svc":"frontend","level":1,"msg":"request-%06d-%064d"}`, src, seq, seq, src*10000+seq))
			times = append(times, int64(seq*10+src))
		}
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: mergeKey, Dictionary: true})
		in := orderedPart(t, docs, times)
		if err := MergeBounds(w, []*Part{in}, 256, Bound{}, Bound{}); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := Open(bytes.Clone(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		// Touch every block once so sound and advised bits are populated,
		// simulating pages that were previously read and later evicted by the OS.
		p.SetReadAhead(func(int, int) {})
		_ = decodeRows(t, p)
		srcs = append(srcs, p)
	}

	type span struct{ off, n int }
	var mu sync.Mutex
	spans := make([][]span, len(srcs))
	for i, p := range srcs {
		idx := i
		p.SetReadAhead(func(off, n int) {
			mu.Lock()
			spans[idx] = append(spans[idx], span{off: off, n: n})
			mu.Unlock()
		})
		// Clear the initial directory announcement from SetReadAhead.
		mu.Lock()
		spans[idx] = nil
		mu.Unlock()
	}

	var out bytes.Buffer
	w := NewWriter(&out, Options{
		Ordered:    true,
		SortKey:    mergeKey,
		Dictionary: true,
		Level:      LevelCompact,
	})
	if err := MergeBounds(w, srcs, 256, Bound{}, Bound{}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	for i, p := range srcs {
		if p.NumBlocks() < 4 {
			t.Fatalf("src %d has %d blocks, want >= 4", i, p.NumBlocks())
		}
		e0 := p.index[0:indexEntrySize]
		b0Start := int(binary.LittleEndian.Uint64(e0[20:]))
		lastIdx := p.NumBlocks() - 1
		eLast := p.index[lastIdx*indexEntrySize:]
		bLastEnd := int(binary.LittleEndian.Uint64(eLast[20:])) + int(binary.LittleEndian.Uint32(eLast[28:]))

		coveredFirst := false
		coveredLast := false
		multiBlock := false
		for _, s := range spans[i] {
			if s.off <= b0Start && s.off+s.n > b0Start {
				coveredFirst = true
			}
			if s.off < bLastEnd && s.off+s.n >= bLastEnd {
				coveredLast = true
			}
			if s.n > p.BlockBytes(0)+p.BlockBytes(1)/2 {
				multiBlock = true
			}
		}
		if !coveredFirst || !coveredLast || !multiBlock {
			t.Fatalf("src %d readahead spans %v: coveredFirst=%v coveredLast=%v multiBlock=%v",
				i, spans[i], coveredFirst, coveredLast, multiBlock)
		}
	}
}
