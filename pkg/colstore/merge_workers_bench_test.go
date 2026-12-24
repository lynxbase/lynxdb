package colstore

import (
	"context"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

func BenchmarkMergeBudgetTryAcquireRelease(b *testing.B) {
	root := mem.NewRootPool(64 << 30)
	budget := NewMergeBudgetWithPool(root.Merge)
	b.ReportAllocs()
	for b.Loop() {
		if !budget.TryAcquire(64 << 10) {
			b.Fatal("TryAcquire failed")
		}
		budget.Release(64 << 10)
	}
}

func BenchmarkMergeBudgetAcquireRelease(b *testing.B) {
	root := mem.NewRootPool(64 << 30)
	budget := NewMergeBudgetWithPool(root.Merge)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if err := budget.acquire(ctx, 64<<10); err != nil {
			b.Fatal(err)
		}
		budget.Release(64 << 10)
	}
}

func BenchmarkMergeWorkerPoolAcquireRelease(b *testing.B) {
	pool := NewMergeWorkerPool(0)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		if err := pool.Acquire(ctx); err != nil {
			b.Fatal(err)
		}
		pool.Release()
	}
}

func BenchmarkIngestActivityIdleCheck(b *testing.B) {
	act := &IngestActivity{}
	b.ReportAllocs()
	for b.Loop() {
		if act.Active(DefaultIngestPressureWindow) {
			b.Fatal("expected idle")
		}
	}
}
