package part

import (
	"context"
	"math/rand"
	"testing"
	"time"
)

func BenchmarkTimeSlicesWindowBlocks(b *testing.B) {
	rng := rand.New(rand.NewSource(99))
	base := time.Date(2024, 11, 16, 0, 0, 0, 0, time.UTC).UnixNano()
	const numBlocks = 64
	const spanDays = 14
	blocks := make([][]int64, numBlocks)
	for bi := range numBlocks {
		ts := make([]int64, 4096)
		for i := range ts {
			minOff := int64(rng.Intn(spanDays * 24 * 60))
			secOff := int64(rng.Intn(60))
			ts[i] = base + minOff*minuteNanos + secOff*secondNanos
		}
		blocks[bi] = ts
	}
	p, _ := buildTimeSliceTestPart(b, blocks, Options{Ordered: true, SortKey: []string{"k"}})
	lo := base + 5*24*3600*secondNanos
	hi := lo + 5*minuteNanos - 1

	var wb WindowBlocksBuf
	// Warm lazy footer decode and CRC bits.
	if ok, err := p.WindowBlocks(context.Background(), lo, hi, &wb); err != nil || !ok {
		b.Fatalf("warmup: ok=%v err=%v", ok, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := p.WindowBlocks(context.Background(), lo, hi, &wb); err != nil {
			b.Fatal(err)
		}
	}
}
