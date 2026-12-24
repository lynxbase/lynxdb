package spill

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"testing"
)

func BenchmarkLocalStoreLZ4WriteRead(b *testing.B) {
	// Representative 128 KiB log/trace chunk.
	var payload []byte
	for i := range 1600 {
		payload = fmt.Appendf(payload, "trace_id=%032x service=checkout host=node-%02d duration=%d status=200\n", i%200, i%16, 100+i%50)
	}
	store := NewLocalStore(DefaultConfig(b.TempDir()))
	defer store.Close()

	b.Run("WriteFrame", func(b *testing.B) {
		f, err := store.Create("bench-w", OpAgg)
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		if err := f.InitHeader(KindAggPartition); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		var storedTotal int64
		for b.Loop() {
			_, fb, err := f.WriteFrame(0, 1600, payload)
			if err != nil {
				b.Fatal(err)
			}
			storedTotal += int64(fb)
		}
		ratio := float64(int64(len(payload))*int64(b.N)) / float64(max(int64(1), storedTotal))
		b.ReportMetric(ratio, "x-ratio")
	})

	b.Run("ReadFrameAtScratch", func(b *testing.B) {
		f, err := store.Create("bench-r", OpAgg)
		if err != nil {
			b.Fatal(err)
		}
		defer f.Close()
		off, _, err := f.WriteFrame(0, 1600, payload)
		if err != nil {
			b.Fatal(err)
		}
		if err := f.FinishWrite(); err != nil {
			b.Fatal(err)
		}
		var dst, stored, scratch []byte
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		for b.Loop() {
			_, dst, stored, scratch, err = ReadFrameAtScratch(f, off, dst, stored, scratch)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSortEntriesRadix100K(b *testing.B) {
	const n = 100_000
	rng := rand.New(rand.NewPCG(107, 42))
	baseEntries := make([]SortEntry, n)
	keyArena := make([]byte, 0, n*20)
	for i := range n {
		off := len(keyArena)
		ts := int64(1700000000000000000) + rng.Int64N(1_000_000_000)
		keyArena = AppendSortKeyInt(keyArena, ts, true)
		keyArena = AppendSortKeyInt(keyArena, rng.Int64N(10000), false)
		k := keyArena[off:]
		baseEntries[i] = SortEntry{
			Prefix: SortKeyPrefix(k),
			KeyOff: uint32(off),
			KeyLen: uint32(len(k)),
			RowIdx: uint32(i),
		}
	}
	work := make([]SortEntry, n)
	scratch := make([]SortEntry, n)

	b.ReportAllocs()
	for b.Loop() {
		copy(work, baseEntries)
		scratch = SortEntriesScratch(work, scratch, keyArena)
	}
}

func BenchmarkExtSorterMerge16Runs(b *testing.B) {
	const runs = 16
	const perRun = 8192
	rng := rand.New(rand.NewPCG(107, 99))
	type item struct {
		key [10]byte
		pay [8]byte
	}
	data := make([]item, runs*perRun)
	for i := range data {
		k := AppendSortKeyInt(data[i].key[:0], 1700000000000000000+rng.Int64N(1<<30), true)
		copy(data[i].key[:], k)
		binary.LittleEndian.PutUint64(data[i].pay[:], uint64(i))
	}
	store := NewLocalStore(DefaultConfig(b.TempDir()))
	defer store.Close()

	b.ReportAllocs()
	for b.Loop() {
		sorter := NewExtSorter(ExtSorterConfig{
			Store:   store,
			QueryID: "bench-ext",
		})
		for r := range runs {
			base := r * perRun
			for i := range perRun {
				it := &data[base+i]
				if err := sorter.Add(it.key[:], it.pay[:]); err != nil {
					b.Fatal(err)
				}
			}
			if err := sorter.SpillRun(); err != nil {
				b.Fatal(err)
			}
		}
		rd, err := sorter.Finish(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, _, ok, err := rd.Next()
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
		}
		if err := rd.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
