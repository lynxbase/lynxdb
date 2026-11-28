package colstore

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func TestSparseEqualityReturnsTheLatestMatchingTimes(t *testing.T) {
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
