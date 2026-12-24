package vec

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

var (
	benchU16 = func() []uint16 {
		s := make([]uint16, 1<<15)
		r := rand.New(rand.NewSource(11))
		for i := range s {
			s[i] = uint16(r.Intn(64))
		}

		return s
	}()
	benchU32 = func() []uint32 {
		s := make([]uint32, 1<<14)
		r := rand.New(rand.NewSource(12))
		for i := range s {
			s[i] = uint32(r.Intn(64))
		}

		return s
	}()
	benchFloats = func() []float64 {
		s := make([]float64, 1<<14)
		r := rand.New(rand.NewSource(13))
		for i := range s {
			s[i] = r.Float64()*1000 - 500
		}

		return s
	}()
	benchSinkF float64
)

func BenchmarkMaskEq16(b *testing.B) {
	dst := make([]uint8, len(benchU16))
	b.SetBytes(int64(len(benchU16) * 2))
	b.ReportAllocs()
	for b.Loop() {
		MaskEq16(dst, benchU16, 7)
	}
}

func BenchmarkMaskEq32(b *testing.B) {
	dst := make([]uint8, len(benchU32))
	b.SetBytes(int64(len(benchU32) * 4))
	b.ReportAllocs()
	for b.Loop() {
		MaskEq32(dst, benchU32, 7)
	}
}

func BenchmarkMaskRangeInt64(b *testing.B) {
	dst := make([]uint8, len(benchInts))
	b.SetBytes(int64(len(benchInts) * 8))
	b.ReportAllocs()
	for b.Loop() {
		MaskRangeInt64(dst, benchInts, -100_000, 100_000)
	}
}

func BenchmarkMaskOr(b *testing.B) {
	a := make([]uint8, len(benchMask))
	rhs := make([]uint8, len(benchMask))
	MaskEq8(a, benchCodes, 3)
	MaskEq8(rhs, benchCodes, 5)
	b.SetBytes(int64(len(benchMask)))
	b.ReportAllocs()
	for b.Loop() {
		MaskOr(benchMask, a, rhs)
	}
}

func BenchmarkMaskNot(b *testing.B) {
	src := make([]uint8, len(benchMask))
	MaskEq8(src, benchCodes, 3)
	b.SetBytes(int64(len(benchMask)))
	b.ReportAllocs()
	for b.Loop() {
		MaskNot(benchMask, src)
	}
}

func BenchmarkMaskIndexes(b *testing.B) {
	for _, pct := range []int{1, 5, 15, 50} {
		b.Run(fmt.Sprintf("sel=%dpct", pct), func(b *testing.B) {
			mask := make([]uint8, 1<<16)
			r := rand.New(rand.NewSource(int64(pct)))
			for i := range mask {
				if r.Intn(100) < pct {
					mask[i] = 0xFF
				}
			}
			dst := make([]uint32, 0, len(mask))
			b.SetBytes(int64(len(mask)))
			b.ReportAllocs()
			for b.Loop() {
				dst = MaskIndexes(dst[:0], mask)
			}
			benchSink = len(dst)
		})
	}
}

func BenchmarkMaskLookup8(b *testing.B) {
	for _, ts := range []int{16, 32, 64, 256} {
		b.Run(fmt.Sprintf("table=%d", ts), func(b *testing.B) {
			codes := make([]uint8, 1<<16)
			r := rand.New(rand.NewSource(int64(ts)))
			for i := range codes {
				codes[i] = uint8(r.Intn(ts))
			}
			table := make([]uint8, ts)
			for i := range table {
				if i%3 == 0 {
					table[i] = 0xFF
				}
			}
			dst := make([]uint8, len(codes))
			b.SetBytes(int64(len(codes)))
			b.ReportAllocs()
			for b.Loop() {
				MaskLookup8(dst, codes, table)
			}
		})
	}
}

func BenchmarkMaskLookup16(b *testing.B) {
	table := make([]uint8, 4096)
	for i := range table {
		if i%5 == 0 {
			table[i] = 0xFF
		}
	}
	dst := make([]uint8, len(benchU16))
	b.SetBytes(int64(len(benchU16) * 2))
	b.ReportAllocs()
	for b.Loop() {
		MaskLookup16(dst, benchU16, table)
	}
}

func BenchmarkSumInt64(b *testing.B) {
	b.SetBytes(int64(len(benchInts) * 8))
	b.ReportAllocs()
	for b.Loop() {
		benchSinkI = SumInt64(benchInts)
	}
}

func BenchmarkSumFloat64(b *testing.B) {
	b.SetBytes(int64(len(benchFloats) * 8))
	b.ReportAllocs()
	for b.Loop() {
		benchSinkF = SumFloat64(benchFloats)
	}
}

func BenchmarkMinMaxFloat64(b *testing.B) {
	b.SetBytes(int64(len(benchFloats) * 8))
	b.ReportAllocs()
	for b.Loop() {
		lo, hi := MinMaxFloat64(benchFloats)
		benchSinkF = lo + hi
	}
}

func BenchmarkByteTableIDs(b *testing.B) {
	const batch = 4096
	for _, distinct := range []int{10_000, 1_000_000} {
		b.Run(fmt.Sprintf("keys=%d", distinct), func(b *testing.B) {
			a := mem.NewArena()
			defer a.Free()
			const lookups = 1 << 18
			tbl, data, offsets := tableOf(a, distinct, lookups)
			defer tbl.Release()
			b.ReportMetric(float64(tbl.Retained()), "retained-B")
			hashes := make([]uint64, batch)
			ids := make([]uint32, batch)
			off := 0
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				from := off & (lookups - batch)
				off += batch
				keys := Keys{Data: data, Offsets: offsets[from : from+batch+1]}
				for j := range hashes {
					hashes[j] = Hash(keys.at(j))
				}
				tbl.IDs(ids, hashes, &keys, nil, 0)
			}
		})
	}
}
