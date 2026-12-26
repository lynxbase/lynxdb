package shred

import (
	"math/rand"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

func benchColumns(n, step int) *Batch {
	b := NewBatch(Options{})
	names := b.Col("service", vec.KindString)
	ids := b.Col("id", vec.KindInt)
	for i := 0; i < n; i += step {
		names.AppendBytes(i, []byte("frontend-proxy")[:i%15])
		ids.AppendInt(i, int64(i))
	}
	b.AppendRows(make([]int64, n), 0)

	return b
}

func BenchmarkInterleave(b *testing.B) {
	for _, tc := range []struct {
		name string
		step int
	}{{"dense", 1}, {"sparse", 2}} {
		b.Run(tc.name, func(b *testing.B) {
			const n = 16384
			runs := make([]Run, 4)
			for i := range runs {
				runs[i] = Run{Batch: benchColumns(n/4, tc.step), To: n / 4}
			}
			picks := make([]uint32, n)
			for i := range picks {
				picks[i] = uint32(i % 4)
			}
			out := NewBatch(Options{})
			out.Interleave(runs, picks)
			for b.Loop() {
				out.Reset()
				for i := range runs {
					runs[i].From = 0
				}
				out.Interleave(runs, picks)
			}
		})
	}
}

func BenchmarkPermuteDense(b *testing.B) {
	const n = 16384
	batch := benchColumns(n, 1)
	batch.sort = &sortScratch{perm: make([]uint32, n)}
	for i, row := range rand.New(rand.NewSource(1)).Perm(n) {
		batch.sort.perm[i] = uint32(row)
	}
	batch.permute()
	for b.Loop() {
		batch.permute()
	}
}
