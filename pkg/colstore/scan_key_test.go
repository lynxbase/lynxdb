package colstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// orderedByTag builds a part of rows {"tag": tags[i%len], "n": i} ordered by
// tag in blocks of blockRows.
func orderedByTag(t testing.TB, rows, blockRows int, tags []string) *part.Part {
	t.Helper()
	opts := part.Options{Ordered: true, SortKey: []string{"tag"}}
	batch := shred.NewBatch(shred.Options{})
	for i := 0; i < rows; i++ {
		tag, _ := json.Marshal(tags[i%len(tags)])
		doc := fmt.Sprintf(`{"tag":%s,"n":%d}`, tag, i)
		if err := batch.AddJSON([]byte(doc), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	batch.SortBy(opts.SortKey)
	var one bytes.Buffer
	w := part.NewWriter(&one, opts)
	if err := w.WriteBatch(batch); err != nil || w.Close() != nil {
		t.Fatal("write failed")
	}
	src, err := part.Open(one.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	w = part.NewWriter(&out, opts)
	if err := part.Merge(w, []*part.Part{src}, blockRows); err != nil || w.Close() != nil {
		t.Fatal("merge failed")
	}
	p, err := part.Open(out.Bytes())
	if err != nil {
		t.Fatal(err)
	}

	return p
}

func TestScanPrunesBlocksBySortKey(t *testing.T) {
	t.Parallel()
	tags := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	tbl := NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*Handle{
		NewHandle(orderedByTag(t, 5000, 100, tags), nil),
		NewHandle(orderedByTag(t, 2000, 100, tags), nil),
		NewHandle(makePart(t, 0, 300, 100, "gamma"), nil),
	}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	count := func(s *Snapshot, opts ScanOptions, tag string) (rows int64, stats ScanStats) {
		t.Helper()
		opts.Workers = 1
		var col vec.Column
		mask := make([]uint8, shred.MaxRows)
		stats, err := s.Scan(context.Background(), opts, func(_ int, p *part.Part, b *part.Block) error {
			id, _ := p.PathID("tag")
			ref, ok := b.Column(id, vec.KindString)
			if !ok {
				return nil
			}
			if err := b.Decode(ref, &col); err != nil {
				return err
			}
			vec.MaskEqBytes(mask[:b.Rows], &col, []byte(tag))
			rows += int64(vec.MaskCount(mask[:b.Rows]))

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}

		return rows, stats
	}

	all, none := count(snap, ScanOptions{}, "gamma")
	if all != 1000+400+300 || none.SkippedByKey != 0 || none.Blocks != 73 {
		t.Fatalf("unfiltered scan: %d rows, %+v", all, none)
	}
	key := KeyFilter{Paths: []string{"tag"}, Values: [][]byte{[]byte("gamma")}}
	rows, stats := count(snap, ScanOptions{Key: key}, "gamma")
	// Each ordered part keeps its gamma blocks and at most one neighbour on
	// each side; the arrival-ordered part is read in full.
	if rows != all || stats.SkippedByKey < 50 || stats.Blocks > 10+2+4+2+3 {
		t.Fatalf("key filter: %d rows, %+v", rows, stats)
	}

	narrow := snap.Narrow(key)
	rows, stats = count(narrow, ScanOptions{}, "gamma")
	narrow.Release()
	if rows != all || stats.SkippedByKey < 50 {
		t.Fatalf("narrowed snapshot: %d rows, %+v", rows, stats)
	}
	if rows, stats = count(snap, ScanOptions{Key: KeyFilter{Paths: []string{"tag"}, Values: [][]byte{[]byte("omega")}}}, "omega"); rows != 0 || stats.Blocks > 2+3 {
		t.Fatalf("absent key: %d rows, %+v", rows, stats)
	}
	if _, stats = count(snap, ScanOptions{Key: KeyFilter{Paths: []string{"n"}, Values: [][]byte{[]byte("1")}}}, "gamma"); stats.SkippedByKey != 0 {
		t.Fatalf("a filter on a path the parts are not ordered by pruned blocks: %+v", stats)
	}
}

func TestScanKeepsTheBlocksOfEveryListedKey(t *testing.T) {
	t.Parallel()
	// Values that start with one another and hold the byte the key encoding
	// escapes sort next to one another.
	tags := []string{"a", "a\x00", "a\x00b", "ab", "b", "b\u00ff", "c"}
	tbl := NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*Handle{
		NewHandle(orderedByTag(t, 7000, 50, tags), nil),
		NewHandle(orderedByTag(t, 1400, 50, tags[2:]), nil),
	}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()
	rowsOf := func(opts ScanOptions) (map[string]int, ScanStats) {
		t.Helper()
		opts.Workers = 1
		got := map[string]int{}
		var col vec.Column
		stats, err := snap.Scan(context.Background(), opts, func(_ int, p *part.Part, b *part.Block) error {
			id, _ := p.PathID("tag")
			ref, ok := b.Column(id, vec.KindString)
			if !ok {
				return nil
			}
			if err := b.Decode(ref, &col); err != nil {
				return err
			}
			for r := 0; r < b.Rows; r++ {
				got[string(col.Bytes(r))]++
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}

		return got, stats
	}
	all, _ := rowsOf(ScanOptions{})
	for _, in := range [][]string{
		{"a"}, {"a\x00"}, {"ab", "a"}, {"c", "a", "c"}, {"b"}, {"b\u00ff", "zz"}, {"none", ""}, tags,
	} {
		key := KeyFilter{InPath: "tag"}
		for _, v := range in {
			key.In = append(key.In, []byte(v))
		}
		got, stats := rowsOf(ScanOptions{Key: key})
		for _, v := range in {
			if got[v] != all[v] {
				t.Fatalf("list %q: %d rows of %q, want %d", in, got[v], v, all[v])
			}
		}
		if len(in) < len(tags) && stats.SkippedByKey == 0 {
			t.Fatalf("list %q pruned no block: %+v", in, stats)
		}
	}
}

func TestScanCountedMatchMixedParts(t *testing.T) {
	t.Parallel()
	smallTags := []string{"alpha-one", "beta-two", "gamma-three"}
	manyTags := make([]string, 300)
	for i := range manyTags {
		manyTags[i] = fmt.Sprintf("tag-%03d", i)
	}
	manyTags[0] = "alpha-special"

	countedPart := orderedByTag(t, 600, 100, smallTags)
	uncountedPart := orderedByTag(t, 600, 100, manyTags)
	if id, _ := countedPart.PathID("tag"); func() bool { _, ok := countedPart.Counts(id); return !ok }() {
		t.Fatal("expected countedPart to count tag")
	}
	if id, _ := uncountedPart.PathID("tag"); func() bool { _, ok := uncountedPart.Counts(id); return ok }() {
		t.Fatal("expected uncountedPart not to count tag")
	}

	tbl := NewTable()
	defer tbl.Close()
	if err := tbl.Apply([]*Handle{
		NewHandle(countedPart, nil),
		NewHandle(uncountedPart, nil),
	}, nil); err != nil {
		t.Fatal(err)
	}
	snap := tbl.Snapshot()
	defer snap.Release()

	scanMatch := func(opts ScanOptions, match func([]byte) bool) (int, ScanStats) {
		t.Helper()
		opts.Workers = 1
		rows := 0
		var col vec.Column
		stats, err := snap.Scan(context.Background(), opts, func(_ int, p *part.Part, b *part.Block) error {
			id, _ := p.PathID("tag")
			ref, ok := b.Column(id, vec.KindString)
			if !ok {
				return nil
			}
			if err := b.Decode(ref, &col); err != nil {
				return err
			}
			for r := 0; r < b.Rows; r++ {
				if match(col.Bytes(r)) {
					rows++
				}
			}

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}

		return rows, stats
	}

	prefixAlpha := func(v []byte) bool { return strings.HasPrefix(string(v), "alpha") }
	absentMatch := func(v []byte) bool { return strings.HasPrefix(string(v), "nonexistent") }

	// Prefix match without hashes: counted part keeps matching rows, uncounted part is not skipped.
	rows, stats := scanMatch(ScanOptions{ColumnTokens: []ColumnTokens{{Path: "tag", Match: prefixAlpha}}}, prefixAlpha)
	if rows != 200+2 || stats.Blocks != 12 {
		t.Fatalf("prefix without hashes: rows=%d stats=%+v", rows, stats)
	}

	// Absent prefix without hashes: counted part (6 blocks) is skipped, uncounted part (6 blocks) is still scanned safely.
	rows, stats = scanMatch(ScanOptions{ColumnTokens: []ColumnTokens{{Path: "tag", Match: absentMatch}}}, absentMatch)
	if rows != 0 || stats.SkippedByToken != 6 || stats.Blocks != 6 {
		t.Fatalf("absent prefix without hashes: rows=%d stats=%+v", rows, stats)
	}

	// Word match with hashes: counted part is skipped if absent and probed if rare; uncounted part uses its token filters.
	rareWord := func(v []byte) bool { return string(v) == "alpha-special" }
	rows, stats = scanMatch(ScanOptions{ColumnTokens: []ColumnTokens{{
		Path:   "tag",
		Hashes: tokenfilter.AppendHashesLongestFirst(nil, []byte("alpha-special")),
		Match:  rareWord,
	}}}, rareWord)
	if rows != 2 || stats.SkippedByToken < 6 {
		t.Fatalf("word match across mixed parts: rows=%d stats=%+v", rows, stats)
	}
}

func TestKeyBlocksMatchesNaive(t *testing.T) {
	t.Parallel()
	tags := make([]string, 0, 200)
	tags = append(tags, "", "a", "a\x00", "a\x00b", "aa", "ab", "\xff", "\xff\xff")
	for i := range 192 {
		tags = append(tags, fmt.Sprintf("svc-%04d", i*3))
	}
	p := orderedByTag(t, 6000, 64, tags)

	naive := func(ranges []keyRange) [][2]int {
		var dst [][2]int
		for _, r := range ranges {
			first, end := p.BlocksInKeyRange(r.lo, r.hi)
			if first == end {
				continue
			}
			if last := len(dst) - 1; last >= 0 && first <= dst[last][1] {
				dst[last][1] = max(dst[last][1], end)
			} else {
				dst = append(dst, [2]int{first, end})
			}
		}

		return dst
	}

	rng := rand.New(rand.NewSource(25103))
	candidates := make([][]byte, 0, len(tags)+80)
	for _, s := range tags {
		candidates = append(candidates, []byte(s))
	}
	for i := range 80 {
		candidates = append(candidates,
			fmt.Appendf(nil, "000-before-%03d", i),
			fmt.Appendf(nil, "svc-%04d", i*3+1),
			fmt.Appendf(nil, "zzz-after-%03d", i),
		)
	}

	for trial := range 60 {
		var in [][]byte
		switch trial {
		case 0: // all before part
			for i := range 50 {
				in = append(in, fmt.Appendf(nil, "000-%03d", i))
			}
		case 1: // all after part
			for i := range 50 {
				in = append(in, fmt.Appendf(nil, "zzz-%03d", i))
			}
		case 2: // every candidate (covers whole part)
			in = candidates
		case 3: // tail of part only
			for i := 170; i < 192; i++ {
				in = append(in, fmt.Appendf(nil, "svc-%04d", i*3))
			}
			in = append(in, []byte("\xff"), []byte("\xff\xff"))
		default:
			n := 1 + rng.Intn(len(candidates))
			in = make([][]byte, n)
			for i := range n {
				in[i] = candidates[rng.Intn(len(candidates))]
			}
		}
		ranges := (KeyFilter{InPath: "tag", In: in}).ranges(t.Context())
		got := keyBlocks(t.Context(), nil, p, ranges)
		want := naive(ranges)
		if !slices.Equal(got, want) {
			t.Fatalf("trial %d: keyBlocks=%v, want %v", trial, got, want)
		}
	}
}
