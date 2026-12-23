package part

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

func BenchmarkCodecExportFilterGroup(b *testing.B) {
	const stripes = 16
	rng := rand.New(rand.NewSource(11))
	var tfScratch tokenfilter.Scratch
	specs := make([]FilterSpec, 8)
	var probeHit, probeMiss uint64
	for i := range specs {
		keys := make([]uint64, 512)
		for j := range keys {
			keys[j] = rng.Uint64() | 1
		}
		if i == 0 {
			probeHit = keys[0]
		}
		specs[i] = buildFilterSpec(uint32(i+1), vec.KindString, keys, FilterPrefix4, stripes, &tfScratch)
	}
	probeMiss = rng.Uint64() | 1

	var scratch FilterGroupScratch
	encoded, meta, err := EncodeFilterGroup(nil, specs, stripes, &scratch)
	if err != nil {
		b.Fatal(err)
	}
	groupSize := uint64(len(encoded))

	b.Run("Encode", func(b *testing.B) {
		dst := make([]byte, 0, len(encoded))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, _, err = EncodeFilterGroup(dst[:0], specs, stripes, &scratch)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ProbeFullWarm", func(b *testing.B) {
		pages := (groupSize + filterPage - 1) / filterPage
		verified := make([]uint64, (pages+63)/64)
		hashes := []uint64{probeHit}
		if _, err := ProbeFilterGroupSlice(meta, groupSize, 0, encoded, 0, hashes, true, verified); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			may, err := ProbeFilterGroupSlice(meta, groupSize, 0, encoded, 0, hashes, true, verified)
			if err != nil || !may {
				b.Fatal(may, err)
			}
		}
	})

	b.Run("ProbeStripeSlice", func(b *testing.B) {
		off, end, ok := FilterStripeRange(meta, groupSize, 0, probeMiss)
		if !ok {
			b.Fatal("FilterStripeRange failed")
		}
		sub := encoded[off:end]
		hashes := []uint64{probeMiss}
		pages := (groupSize + filterPage - 1) / filterPage
		verified := make([]uint64, (pages+63)/64)
		if _, err := ProbeFilterGroupSlice(meta, groupSize, off, sub, 0, hashes, true, verified); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if _, err := ProbeFilterGroupSlice(meta, groupSize, off, sub, 0, hashes, true, verified); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkCodecExportWordIndex(b *testing.B) {
	const universe = 8192
	postings := make([]WordPosting, 512)
	for w := range postings {
		var ids []uint32
		step := 3 + (w % 17)
		for r := w % step; r < universe; r += step {
			ids = append(ids, uint32(r))
		}
		postings[w] = WordPosting{
			Word: fmt.Appendf(nil, "tok_%04d", w),
			IDs:  ids,
			Rows: uint32(len(ids)),
		}
	}
	in := WordIndexSplitInput{
		Universe: universe,
		Postings: postings,
		Complete: true,
	}
	var scratch WordIndexScratch
	lists, dir, err := EncodeWordIndexSplit(nil, nil, in, &scratch)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("EncodeSplit", func(b *testing.B) {
		lDst := make([]byte, 0, len(lists))
		dDst := make([]byte, 0, len(dir))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			lDst, dDst, err = EncodeWordIndexSplit(lDst[:0], dDst[:0], in, &scratch)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("DecodeWordDirAndFind", func(b *testing.B) {
		var x WordIndex
		// Warm x.cur buffer once.
		if err := DecodeWordDir(dir, universe, false, &x); err != nil {
			b.Fatal(err)
		}
		target := []byte("tok_0256")
		pref := []byte("tok_025")
		if _, ok := x.Find(target); !ok {
			b.Fatal("target not found")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			if err := DecodeWordDir(dir, universe, false, &x); err != nil {
				b.Fatal(err)
			}
			wi, ok := x.Find(target)
			if !ok || x.Rows(wi) == 0 {
				b.Fatal("Find failed")
			}
			lo, hi := x.FindPrefix(pref)
			if lo >= hi || !x.CanSettlePrefix(pref) {
				b.Fatal("FindPrefix failed")
			}
		}
	})
}

func BenchmarkCodecExportNumRanges(b *testing.B) {
	ranges := MergeNumRanges([][2]uint64{{1_000, 1_500}, {10_000, 20_000}, {500_000, 600_000}, {1_000_000, 2_000_000}})
	encoded := EncodeNumRanges(nil, ranges)

	b.Run("Encode", func(b *testing.B) {
		dst := make([]byte, 0, len(encoded))
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst = EncodeNumRanges(dst[:0], ranges)
		}
	})

	b.Run("Decode", func(b *testing.B) {
		dst := make([][2]uint64, 0, maxNumRanges)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, _, err = DecodeNumRanges(encoded, dst[:0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("MayContain", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !MayContainNumRange(ranges, 550_000) {
				b.Fatal("expected hit")
			}
		}
	})
}

func BenchmarkCodecExportTimeCounts(b *testing.B) {
	rng := rand.New(rand.NewSource(1))
	const day = int64(86400e9)
	from := 20 * 365 * day
	times := make([]int64, shred.MaxRows)
	for i := range times {
		times[i] = from + rng.Int63n(day)
	}
	var scratch TimeCountScratch
	encoded := EncodeTimeCounts(nil, times, from, from+day-1, &scratch)

	b.Run("Encode", func(b *testing.B) {
		dst := make([]byte, 0, len(encoded)+16)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dst = EncodeTimeCounts(dst[:0], times, from, from+day-1, &scratch)
		}
	})

	b.Run("DecodeHour", func(b *testing.B) {
		dst := make([]TimeCount, 0, 64)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			var err error
			dst, _, err = DecodeTimeCounts(encoded, 3600e9, dst[:0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("NoneWithin", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !TimeCountsNoneWithin(encoded, from-2*day, from-day) {
				b.Fatal("expected none within")
			}
		}
	})
}
