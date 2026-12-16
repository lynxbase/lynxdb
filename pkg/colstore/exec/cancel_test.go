package exec

import (
	"context"
	"sync/atomic"
	"testing"
)

func BenchmarkCancellationCheck(b *testing.B) {
	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()
	var stopped atomic.Bool
	stop := context.AfterFunc(ctx, func() { stopped.Store(true) })
	defer stop()
	b.Run("direct", func(b *testing.B) {
		for b.Loop() {
			if ctx.Err() != nil {
				b.Fatal("canceled")
			}
		}
	})
	b.Run("atomic", func(b *testing.B) {
		for b.Loop() {
			if stopped.Load() {
				b.Fatal("canceled")
			}
		}
	})
}
