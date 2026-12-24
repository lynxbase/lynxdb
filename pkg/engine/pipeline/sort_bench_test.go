package pipeline

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/event"
)

type benchBatchIter struct {
	batches []*Batch
	idx     int
}

func (s *benchBatchIter) Init(context.Context) error { s.idx = 0; return nil }
func (s *benchBatchIter) Next(context.Context) (*Batch, error) {
	if s.idx >= len(s.batches) {
		return nil, nil
	}
	b := s.batches[s.idx]
	s.idx++
	return b, nil
}
func (s *benchBatchIter) Close() error { return nil }

func BenchmarkSortIterator100KInMem(b *testing.B) {
	const totalRows = 100_000
	const batchSize = 4096
	rng := rand.New(rand.NewPCG(107, 5))
	var batches []*Batch
	for base := 0; base < totalRows; base += batchSize {
		n := min(batchSize, totalRows-base)
		batch := NewBatch(n)
		ts := make([]event.Value, n)
		dur := make([]event.Value, n)
		svc := make([]event.Value, n)
		for i := range n {
			ts[i] = event.TimestampValue(time.Unix(0, 1700000000000000000+rng.Int64N(1_000_000_000)).UTC())
			dur[i] = event.IntValue(rng.Int64N(10000))
			svc[i] = event.StringValue(fmt.Sprintf("svc-%02d", i%16))
		}
		batch.Columns["_time"] = ts
		batch.Columns["duration"] = dur
		batch.Columns["service"] = svc
		batch.Len = n
		batches = append(batches, batch)
	}
	fields := []SortField{
		{Name: "_time", Desc: true},
		{Name: "duration", Desc: false},
	}

	b.ReportAllocs()
	for b.Loop() {
		it := NewSortIterator(&benchBatchIter{batches: batches}, fields, batchSize)
		if err := it.Init(context.Background()); err != nil {
			b.Fatal(err)
		}
		for {
			out, err := it.Next(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			if out == nil {
				break
			}
		}
		if err := it.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
