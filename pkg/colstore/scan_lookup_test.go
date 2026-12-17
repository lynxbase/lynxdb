package colstore

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestSparseEqualityReturnsTheLatestMatchingTimes(t *testing.T) {
	t.Parallel()
	const parts, blocks, rows = 20, 8, 256
	tbl := NewTable()
	defer tbl.Close()
	matches := func(n int64) bool { return n <= parts*blocks*rows/2 && n%647 == 0 }
	var expected []int64
	for partNumber := range parts {
		var data bytes.Buffer
		writer := part.NewWriter(&data, part.Options{})
		batch := shred.NewBatch(shred.Options{})
		for block := range blocks {
			for row := range rows {
				n := int64((partNumber*blocks+block)*rows + row + 1)
				value := fmt.Sprintf("id%016x", n)
				if matches(n) {
					value = "needle"
					expected = append(expected, n)
				}
				batch.Times = append(batch.Times, n)
				batch.Col("lookup", vec.KindString).AppendBytes(row, []byte(value))
				batch.Col("n", vec.KindInt).AppendInt(row, n)
			}
			batch.Rows = rows
			if err := writer.WriteBatch(batch); err != nil {
				t.Fatal(err)
			}
			batch.Reset()
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		p, err := part.Open(data.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.Apply([]*Handle{NewHandle(p, nil)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	slices.Reverse(expected)
	snap := tbl.Snapshot()
	defer snap.Release()
	for _, word := range []string{"needle", "absent"} {
		value := []byte(word)
		set := ColumnTokens{Path: "lookup", Value: value, Hashes: tokenfilter.AppendHashesLongestFirst(nil, value)}
		keep := func(_ *part.Part, n int64) bool { return word == "needle" && matches(n) }
		for _, want := range []int{1, 20, 1001} {
			ref := expected[:min(want, len(expected))]
			if word == "absent" {
				ref = nil
			}
			for _, workers := range []int{1, 4, 32} {
				opts := ScanOptions{Workers: workers, ByTime: -1, ColumnTokens: []ColumnTokens{set}}
				got, stats := scanFirst(t, snap, opts, want, keep, 0)
				if !slices.Equal(got, ref) {
					t.Fatalf("%s (%d workers, head %d): got %v, want %v", word, workers, want, got, ref)
				}
				if stats.Blocks+stats.SkippedByTime+stats.SkippedByToken != parts*blocks {
					t.Fatalf("incomplete block counts: %+v", stats)
				}
			}
		}
	}
}

// BenchmarkPassTestsOR compares passTests on an 8-word same-column OR collapsed
// into one Any-token leaf against 8 separate single-token leaves over a
// multi-column part with readAhead enabled.
func BenchmarkPassTestsOR(b *testing.B) {
	r := rand.New(rand.NewSource(17))
	batch := shred.NewBatch(shred.Options{})
	cols := []string{"c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "body"}
	for row := 0; row < 2000; row++ {
		batch.Times = append(batch.Times, int64(row+1))
		for _, c := range cols {
			s := fmt.Sprintf("w%d w%d w%d w%d w%d w%d",
				r.Intn(50000), r.Intn(50000), r.Intn(50000), r.Intn(50000), r.Intn(50000), r.Intn(50000))
			batch.Col(c, vec.KindString).AppendBytes(row, []byte(s))
		}
	}
	batch.Rows = 2000
	var buf bytes.Buffer
	w := part.NewWriter(&buf, part.Options{})
	const numBlocks = 320
	for range numBlocks {
		if err := w.WriteBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	p, err := part.Open(buf.Bytes())
	if err != nil {
		b.Fatal(err)
	}
	p.SetReadAhead(func(_, _ int) {})
	hashes := tokenfilter.AppendHashes(nil, []byte("absent1 absent2 absent3 absent4 absent5 absent6 absent7 absent8"))
	batched := []TokenTest{{Set: ColumnTokens{Path: "body", Hashes: hashes, Any: true}}}
	separateArgs := make([]TokenTest, len(hashes))
	for i, h := range hashes {
		separateArgs[i] = TokenTest{Set: ColumnTokens{Path: "body", Hashes: []uint64{h}}}
	}
	separate := []TokenTest{{Or: true, Args: separateArgs}}
	batchedIDs, ok := resolveTests(nil, p, batched)
	if !ok {
		b.Fatal("resolve batched failed")
	}
	sepIDs, ok := resolveTests(nil, p, separate)
	if !ok {
		b.Fatal("resolve separate failed")
	}
	// Warm read-ahead and page checksums.
	for i := 0; i < numBlocks; i++ {
		if _, err := passTests(p, i, batched, batchedIDs); err != nil {
			b.Fatal(err)
		}
		if _, err := passTests(p, i, separate, sepIDs); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("batched", func(b *testing.B) {
		for b.Loop() {
			for i := 0; i < numBlocks; i++ {
				if _, err := passTests(p, i, batched, batchedIDs); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*numBlocks), "ns/block")
	})
	b.Run("separate", func(b *testing.B) {
		for b.Loop() {
			for i := 0; i < numBlocks; i++ {
				if _, err := passTests(p, i, separate, sepIDs); err != nil {
					b.Fatal(err)
				}
			}
		}
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*numBlocks), "ns/block")
	})
}
