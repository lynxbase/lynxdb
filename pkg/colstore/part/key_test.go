package part

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestBlocksWithKeyPrefixCoversEveryMatchingRow(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(21))
	services := []string{"api", "api\x00gw", "billing", "ingest", "zeta"}
	var srcs []*Part
	for src := 0; src < 3; src++ {
		var docs []string
		var times []int64
		for seq := 0; seq < 3000; seq++ {
			doc := fmt.Sprintf(`{"src":%d,"seq":%d`, src, seq)
			if r.Intn(10) != 0 {
				svc, _ := json.Marshal(services[r.Intn(len(services))])
				doc += `,"svc":` + string(svc)
			}
			if r.Intn(4) != 0 {
				doc += fmt.Sprintf(`,"level":%d`, r.Intn(7)-3)
			}
			docs = append(docs, doc+"}")
			times = append(times, int64(seq))
		}
		srcs = append(srcs, orderedPart(t, docs, times))
	}
	p := mergeParts(t, srcs, 128)
	rows := decodeRows(t, p)
	blockOf := make([]int, 0, len(rows))
	for b := 0; b < p.NumBlocks(); b++ {
		n, _, _ := p.BlockStats(b)
		for i := 0; i < n; i++ {
			blockOf = append(blockOf, b)
		}
	}

	check := func(name string, prefix []byte, match func(mergedRow) bool) {
		t.Helper()
		first, end := p.BlocksWithKeyPrefix(prefix)
		lo, hi, hits := p.NumBlocks(), -1, 0
		for i, row := range rows {
			if match(row) {
				hits++
				lo, hi = min(lo, blockOf[i]), max(hi, blockOf[i])
			}
		}
		if hits == 0 {
			if end-first > 1 {
				t.Errorf("%s: no rows match but blocks %d..%d are kept", name, first, end)
			}

			return
		}
		if first > lo || end <= hi {
			t.Errorf("%s: rows live in blocks %d..%d, range is %d..%d", name, lo, hi, first, end)
		}
		if lo-first > 1 || end-hi > 1 {
			t.Errorf("%s: range %d..%d is loose around blocks %d..%d", name, first, end, lo, hi)
		}
	}
	for _, svc := range append(services, "absent", "a", "zzzz") {
		check("svc="+svc, AppendKeyString(nil, []byte(svc)), func(row mergedRow) bool { return row.Svc != nil && *row.Svc == svc })
		for level := int64(-4); level <= 4; level++ {
			check(fmt.Sprintf("svc=%s level=%d", svc, level), AppendKeyInt(AppendKeyString(nil, []byte(svc)), level),
				func(row mergedRow) bool {
					return row.Svc != nil && *row.Svc == svc && row.Level != nil && *row.Level == level
				})
		}
	}
	check("no svc", []byte{0}, func(row mergedRow) bool { return row.Svc == nil })
	check("everything", nil, func(mergedRow) bool { return true })

	unordered := buildPart(t, []string{`{"svc":"api"}`, `{"svc":"zeta"}`}, 1, Options{})
	if first, end := unordered.BlocksWithKeyPrefix(AppendKeyString(nil, []byte("zeta"))); first != 0 || end != 2 {
		t.Errorf("unordered part pruned to %d..%d", first, end)
	}
}

func TestKeyRangeBoundsEveryRowOfAnOrderedPart(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(3))
	var docs []string
	var times []int64
	for i := 0; i < 3000; i++ {
		doc := fmt.Sprintf(`{"seq":%d`, i)
		if r.Intn(10) != 0 {
			doc += fmt.Sprintf(`,"svc":"s%02d"`, r.Intn(30))
		}
		if r.Intn(4) != 0 {
			doc += fmt.Sprintf(`,"level":%d`, r.Intn(9))
		}
		docs = append(docs, doc+"}")
		times = append(times, int64(i))
	}
	p := mergeParts(t, []*Part{orderedPart(t, docs, times)}, 256)
	first, last := p.KeyRange()
	if first == nil || last == nil || bytes.Compare(first, last) >= 0 {
		t.Fatalf("key range %x .. %x", first, last)
	}
	if !bytes.Equal(first, p.firstKeys[0]) || bytes.Compare(last, p.firstKeys[len(p.firstKeys)-1]) < 0 {
		t.Fatalf("key range %x .. %x does not span the blocks' first keys", first, last)
	}
	// Everything at or below the last key is the whole part; nothing lies
	// above it.
	above := append(append([]byte(nil), last...), 0)
	if rows := decodeRows(t, mergeRange(t, []*Part{p}, 256, nil, above)); len(rows) != len(docs) {
		t.Fatalf("%d of %d rows are at or below the last key", len(rows), len(docs))
	}
	if rows := decodeRows(t, mergeRange(t, []*Part{p}, 256, above, nil)); len(rows) != 0 {
		t.Fatalf("%d rows lie above the last key", len(rows))
	}
	if rows := decodeRows(t, mergeRange(t, []*Part{p}, 256, last, nil)); len(rows) == 0 {
		t.Fatal("no row holds the last key")
	}

	unordered := buildPart(t, docs, 500, Options{})
	if first, last := unordered.KeyRange(); first != nil || last != nil {
		t.Fatal("an unordered part reported a key range")
	}
}

func TestKeyStatsMatchDecodedKeys(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(11))
	key := []string{"a", "b", "c"}
	value := func(path string, values int) string {
		switch rng.Intn(10) {
		case 0:
			return ""
		case 1:
			return fmt.Sprintf(`"%s":%d,`, path, rng.Intn(3))
		case 2:
			return fmt.Sprintf(`"%s":%s,`, path, []string{"true", "false", "null", "1.5"}[rng.Intn(4)])
		}

		return fmt.Sprintf(`"%s":"v%d\u0000%d",`, path, rng.Intn(values), rng.Intn(2))
	}
	all := shred.NewBatch(shred.Options{})
	for i := 0; i < 4000; i++ {
		doc := "{" + value("a", 3) + value("b", 5) + value("c", 30) + fmt.Sprintf(`"n":%d}`, i)
		if err := all.AddJSON([]byte(doc), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	all.SortBy(key)
	var buf bytes.Buffer
	w := NewWriter(&buf, Options{Ordered: true, SortKey: key})
	block := shred.NewBatch(shred.Options{})
	for from := 0; from < all.Rows; {
		to := min(from+1+rng.Intn(60), all.Rows)
		block.Reset()
		all.CopyRows(block, from, to)
		if err := w.WriteBatch(block); err != nil {
			t.Fatal(err)
		}
		from = to
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := Open(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if continued := checkKeyStats(t, p, key); p.NumBlocks() < 100 || continued < 10 {
		t.Fatalf("%d blocks, %d of them start with the key of the row before", p.NumBlocks(), continued)
	}
}

// checkKeyStats compares the key statistics of every block of p with the
// keys of its rows and returns the number of blocks whose first row has the
// key of the row before it.
func checkKeyStats(t *testing.T, p *Part, key []string) (continued int) {
	t.Helper()
	var b Block
	var keys BlockKeys
	var prev, cur []byte
	for i := 0; i < p.NumBlocks(); i++ {
		if err := p.OpenBlock(i, &b); err != nil {
			t.Fatal(err)
		}
		if err := keys.Load(&b); err != nil {
			t.Fatal(err)
		}
		runs := make([]int, len(key)+1)
		for row := 0; row < b.Rows; row++ {
			cur = keys.AppendKey(cur[:0], row)
			shared := SharedKeyColumns(prev, cur)
			if row == 0 {
				if i > 0 && shared != p.KeyShared(i) {
					t.Fatalf("block %d shares %d key columns with the row before it, the index says %d", i, shared, p.KeyShared(i))
				}
				if shared == len(key) {
					continued++
				}
				shared = 0
			}
			for d := shared + 1; d <= len(key); d++ {
				runs[d]++
			}
			if len(KeyPrefix(cur, len(key))) != len(cur) || SharedKeyColumns(cur, KeyPrefix(cur, len(key)-1)) != len(key)-1 || len(KeyPrefix(cur, 0)) != 0 {
				t.Fatalf("key prefixes of %x are wrong", cur)
			}
			prev = append(prev[:0], cur...)
		}
		for d := 0; d <= len(key); d++ {
			if want := max(runs[d], 1); p.KeyRuns(i, d) != want {
				t.Fatalf("block %d has %d distinct prefixes of %d columns, the index says %d", i, want, d, p.KeyRuns(i, d))
			}
		}
	}

	return continued
}

func TestKeyStatsSurviveMergesThatCopyBlocks(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(19))
	key := []string{"a", "b"}
	// Sources that are apart by key in places and interleave in others, with
	// keys that run across block and source borders.
	build := func(lo, hi, rows int) *Part {
		all := shred.NewBatch(shred.Options{})
		for i := 0; i < rows; i++ {
			doc := fmt.Sprintf(`{"a":"g%02d","b":"u%03d","n":%d}`, lo+rng.Intn(hi-lo), rng.Intn(40), i)
			if err := all.AddJSON([]byte(doc), int64(rng.Intn(1000))); err != nil {
				t.Fatal(err)
			}
		}
		all.SortBy(key)
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: key})
		block := shred.NewBatch(shred.Options{})
		for from := 0; from < all.Rows; from += 64 {
			block.Reset()
			all.CopyRows(block, from, min(from+64, all.Rows))
			if err := w.WriteBatch(block); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}

		return p
	}
	srcs := []*Part{build(0, 10, 3000), build(10, 20, 3000), build(15, 30, 3000), build(40, 41, 2000), build(40, 41, 2000), build(50, 60, 1000)}
	rows := 0
	for _, p := range srcs {
		rows += int(p.Rows)
	}
	for _, blockRows := range []int{64, 100} {
		var buf bytes.Buffer
		w := NewWriter(&buf, Options{Ordered: true, SortKey: key})
		if err := Merge(w, srcs, blockRows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if blockRows == 64 && w.copied == 0 {
			t.Fatal("no block was copied, so the test checks nothing")
		}
		merged, err := Open(buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if int(merged.Rows) != rows {
			t.Fatalf("the merge holds %d of %d rows", merged.Rows, rows)
		}
		checkKeyStats(t, merged, key)
		// A second merge takes the first one's blocks, copied ones included.
		var again bytes.Buffer
		w = NewWriter(&again, Options{Ordered: true, SortKey: key})
		if err := Merge(w, []*Part{merged, build(100, 101, 500)}, blockRows); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		second, err := Open(again.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		checkKeyStats(t, second, key)
	}
}

func TestKeyStringUnescapes(t *testing.T) {
	t.Parallel()
	key := AppendKeyString(AppendKeyInt(AppendKeyString(nil, []byte("a\x00b")), 7), []byte{0, 0, 0xFF})
	if got, ok := KeyString(nil, key, 0); !ok || string(got) != "a\x00b" {
		t.Fatalf("column 0: %q %v", got, ok)
	}
	if _, ok := KeyString(nil, key, 1); ok || KeyKind(key, 1) != vec.KindInt {
		t.Fatal("column 1 is not an integer")
	}
	if got, ok := KeyString(nil, key, 2); !ok || string(got) != "\x00\x00\xff" {
		t.Fatalf("column 2: %q %v", got, ok)
	}
	if KeyKind(key, 3) != 0 || SharedKeyColumns(key, KeyPrefix(key, 2)) != 2 || SharedKeyColumns(key, key) != 3 {
		t.Fatal("key columns are miscounted")
	}
}

func TestSampleMergeKeysBudget(t *testing.T) {
	t.Parallel()
	docs := make([]string, 512)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"svc":"a\u0000%03d","level":%d}`, i, i%3)
	}
	p := orderedPart(t, docs, make([]int64, len(docs)))
	srcs := []*Part{p}
	var budget dictionaryLimit
	if got := SampleMergeKeys(srcs, 4, &budget).Cuts(4); len(got) != 0 {
		t.Fatalf("no room for sampling, got %d cuts", len(got))
	}
	budget.limit.Store(4 << 20)
	got, want := SampleMergeKeys(srcs, 4, &budget), SampleKeys(srcs, 4)
	if !slices.EqualFunc(got.Cuts(4), want.Cuts(4), bytes.Equal) || len(got.Cuts(4)) != 3 {
		t.Fatal("sampling changed sort key cuts")
	}
	if held := budget.held.Load(); held != 0 {
		t.Fatalf("sampling held %d bytes after success", held)
	}
}

func TestSampleMergeKeysBoundsRepeatedStrings(t *testing.T) {
	t.Parallel()
	var budget dictionaryLimit
	budget.limit.Store(256 << 10)
	docs := make([]string, 256)
	for i := range docs {
		docs[i] = `{"svc":"` + strings.Repeat("x", 8192) + `"}`
	}
	times := make([]int64, len(docs))
	p := orderedPart(t, docs, times)
	s := SampleMergeKeys([]*Part{p}, 4, &budget)
	if len(s.samples) != len(docs) || &s.samples[0].key[0] != &p.firstKeys[0][0] {
		t.Fatal("a constant block should reuse its first key")
	}
	// The dictionary fits but copying all sampled strings would take 2 MiB.
	docs[0] = `{"svc":"a"}`
	p = orderedPart(t, docs, times)
	s = SampleMergeKeys([]*Part{p}, 4, &budget)
	if len(s.samples) != 2 || !bytes.Equal(s.samples[0].key, p.firstKeys[0]) || !bytes.Equal(s.samples[1].key, p.lastKey) {
		t.Fatal("expected block boundary samples")
	}
	if held := budget.held.Load(); held != 0 {
		t.Fatalf("sampling held %d bytes after fallback", held)
	}
}

func TestSampleMergeKeysBoundsBlockEdges(t *testing.T) {
	t.Parallel()
	docs := make([]string, 1024)
	for i := range docs {
		docs[i] = fmt.Sprintf(`{"svc":"%04d"}`, i)
	}
	p := orderedBlocks(t, docs, make([]int64, len(docs)), 2)
	var budget dictionaryLimit
	// Just enough for the row sample table, but neither a decoder
	// nor two boundary samples for every two-row block.
	budget.limit.Store(160 * int64(splitSamples(2, 1)+1))
	s := SampleMergeKeys([]*Part{p}, 2, &budget)
	if len(s.samples) != 0 || budget.held.Load() != 0 {
		t.Fatalf("got %d samples and %d bytes still held", len(s.samples), budget.held.Load())
	}
}

func TestBoundCutsSplitSkewedSingleAndKeylessRuns(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(204))
	for _, tc := range []struct {
		name    string
		sortKey []string
		single  bool
	}{
		{name: "first-key-heavy", sortKey: mergeKey},
		{name: "single-key", sortKey: mergeKey, single: true},
		{name: "no-sort-key", sortKey: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var srcs []*Part
			for src := range 4 {
				all := shred.NewBatch(shred.Options{})
				for seq := range 2400 {
					svc := "alpha"
					level := 1
					var ts int64
					if tc.single {
						ts = int64(src*100 + seq*10 + rng.Intn(7))
					} else if seq < 1500 {
						// Earlier key "alpha" intentionally carries larger timestamps than "beta"
						// to exercise mixed-key boundary blocks where minTime/maxTime cross.
						svc = "alpha"
						ts = 1_000_000 + int64(seq*10+rng.Intn(5))
					} else if seq < 2200 {
						svc = "beta"
						ts = 10_000 + int64(seq*10+rng.Intn(5))
					} else {
						svc = fmt.Sprintf("svc-%02d", seq%8)
						level = seq % 3
						ts = 500_000 + int64(seq*10)
					}
					doc := fmt.Sprintf(`{"src":%d,"seq":%d,"svc":%q,"level":%d}`, src, seq, svc, level)
					if err := all.AddJSON([]byte(doc), ts); err != nil {
						t.Fatal(err)
					}
				}
				all.SortBy(tc.sortKey)
				var buf bytes.Buffer
				w := NewWriter(&buf, Options{Ordered: true, SortKey: tc.sortKey})
				blk := shred.NewBatch(shred.Options{})
				for from := 0; from < all.Rows; from += 96 {
					blk.Reset()
					all.CopyRows(blk, from, min(from+96, all.Rows))
					if err := w.WriteBatch(blk); err != nil {
						t.Fatal(err)
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				p, err := Open(buf.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				srcs = append(srcs, p)
			}

			var wholeBuf bytes.Buffer
			ww := NewWriter(&wholeBuf, Options{Ordered: true, SortKey: tc.sortKey})
			if err := Merge(ww, srcs, 128); err != nil || ww.Close() != nil {
				t.Fatal("whole merge failed")
			}
			wholePart, err := Open(wholeBuf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			whole := decodeRows(t, wholePart)

			samples := SampleKeys(srcs, 8)
			if tc.name == "first-key-heavy" {
				if keyCuts := samples.Cuts(8); len(keyCuts) == 0 {
					t.Fatal("Cuts stopped at nil when the first key exceeded one range share")
				}
			}
			cuts := samples.BoundCuts(8)
			if len(cuts) != 7 {
				t.Fatalf("got %d bound cuts, want 7", len(cuts))
			}
			var joined []mergedRow
			minRows, maxRows := len(whole), 0
			for i := 0; i <= len(cuts); i++ {
				var lo, hi Bound
				if i > 0 {
					lo = cuts[i-1]
				}
				if i < len(cuts) {
					hi = cuts[i]
				}
				if i > 0 && i < len(cuts) && lo.Compare(hi) >= 0 {
					t.Fatalf("cuts %d and %d are not strictly ascending", i-1, i)
				}
				if _, err := EstimateMergeBounds(srcs, lo, hi, false); err != nil {
					t.Fatal(err)
				}
				var buf bytes.Buffer
				w := NewWriter(&buf, Options{Ordered: true, SortKey: tc.sortKey})
				if err := MergeBounds(w, srcs, 128, lo, hi); err != nil || w.Close() != nil {
					t.Fatal("range merge failed")
				}
				p, err := Open(buf.Bytes())
				if err != nil {
					t.Fatal(err)
				}
				partRows := decodeRows(t, p)
				minRows = min(minRows, len(partRows))
				maxRows = max(maxRows, len(partRows))
				joined = append(joined, partRows...)
			}
			if len(joined) != len(whole) {
				t.Fatalf("ranges hold %d rows, want %d", len(joined), len(whole))
			}
			for i := range whole {
				if joined[i].text != whole[i].text || joined[i].time != whole[i].time {
					t.Fatalf("row %d mismatch:\n got  %s @%d\n want %s @%d", i, joined[i].text, joined[i].time, whole[i].text, whole[i].time)
				}
			}
			if maxRows > 2*minRows {
				t.Fatalf("unbalanced ranges: min=%d max=%d", minRows, maxRows)
			}
		})
	}
}
