package colstore

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func BenchmarkIngestBudgetReserveRelease(b *testing.B) {
	pool := mem.NewBytePool("ingest", 1<<30)
	budget := NewIngestBudget(IngestBudgetConfig{Pool: pool})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = budget.ReserveBytes(ctx, "main", 1<<20)
		budget.Release(1 << 20)
	}
}

func BenchmarkIngestBudgetReserveReleaseParallel(b *testing.B) {
	pool := mem.NewBytePool("ingest", 4<<30)
	budget := NewIngestBudget(IngestBudgetConfig{Pool: pool})
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = budget.ReserveBytes(ctx, "main", 64<<10)
			budget.Release(64 << 10)
		}
	})
}

func BenchmarkOpenStoreIdle(b *testing.B) {
	dir := b.TempDir()
	b.ReportAllocs()
	for b.Loop() {
		s, err := OpenStore(filepath.Join(dir, "s"), StoreOptions{MergeFanIn: -1, FlushInterval: -1})
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
