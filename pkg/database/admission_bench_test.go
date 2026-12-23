package database

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/query"
)

type benchQuotaProvider struct {
	limits map[string]int
	names  map[string]string
}

func (b *benchQuotaProvider) KeyMaxConcurrent(keyID string) (int, string) {
	return b.limits[keyID], b.names[keyID]
}

// BenchmarkFairQueueAcquireRelease measures fast-path Acquire/release latency
// and allocations across unauthenticated, keyed, memory-monitored, and
// unbounded configurations.
func BenchmarkFairQueueAcquireRelease(b *testing.B) {
	b.Run("bounded_no_key", func(b *testing.B) {
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent: 32,
			MaxQueued:     128,
			QueueTimeout:  10 * time.Second,
		})
		defer sched.Close()
		ctx := context.Background()
		req := AdmissionRequest{Class: ClassInteractive, Weight: 1}
		b.ReportAllocs()
		for b.Loop() {
			rel, _, err := sched.Acquire(ctx, req)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("bounded_with_key", func(b *testing.B) {
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent: 32,
			MaxQueued:     128,
			QueueTimeout:  10 * time.Second,
		})
		defer sched.Close()
		ctx := context.Background()
		req := AdmissionRequest{KeyID: "key_prod_1", Class: ClassInteractive, Weight: 1}
		b.ReportAllocs()
		for b.Loop() {
			rel, _, err := sched.Acquire(ctx, req)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("bounded_with_key_and_quota", func(b *testing.B) {
		qp := &benchQuotaProvider{
			limits: map[string]int{"key_prod_1": 8},
			names:  map[string]string{"key_prod_1": "agent"},
		}
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent:       32,
			MaxConcurrentPerKey: 16,
			MaxQueued:           128,
			QueueTimeout:        10 * time.Second,
			KeyQuota:            qp,
		})
		defer sched.Close()
		ctx := context.Background()
		req := AdmissionRequest{KeyID: "key_prod_1", Class: ClassInteractive, Weight: 1}
		b.ReportAllocs()
		for b.Loop() {
			rel, _, err := sched.Acquire(ctx, req)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("bounded_with_query_pool", func(b *testing.B) {
		root := mem.NewRootPool(8 << 30)
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent: 32,
			MaxQueued:     128,
			QueueTimeout:  10 * time.Second,
			QueryPool:     root.Query,
		})
		defer sched.Close()
		ctx := context.Background()
		req := AdmissionRequest{Class: ClassInteractive, Weight: 1}
		b.ReportAllocs()
		for b.Loop() {
			rel, _, err := sched.Acquire(ctx, req)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("unlimited_no_key", func(b *testing.B) {
		sched := NewFairQueueScheduler(FairQueueConfig{})
		defer sched.Close()
		ctx := context.Background()
		req := AdmissionRequest{Class: ClassInteractive, Weight: 1}
		b.ReportAllocs()
		for b.Loop() {
			rel, _, err := sched.Acquire(ctx, req)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("parallel_sustainable", func(b *testing.B) {
		sched := NewFairQueueScheduler(FairQueueConfig{
			MaxConcurrent: 32,
			MaxQueued:     128,
			QueueTimeout:  10 * time.Second,
		})
		defer sched.Close()
		ctx := context.Background()
		req := AdmissionRequest{Class: ClassInteractive, Weight: 1}
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				rel, _, err := sched.Acquire(ctx, req)
				if err != nil {
					b.Error(err)
					return
				}
				rel()
			}
		})
	})
}

// BenchmarkDBAcquireRelease measures DB.acquire() directly so baseline
// origin/main (chan struct{}) and FairQueueScheduler can be compared with benchstat.
func BenchmarkDBAcquireRelease(b *testing.B) {
	b.Run("bounded_serial", func(b *testing.B) {
		db, err := Open(Config{MaxConcurrent: 32, MaxQueued: 128, QueueTimeout: 10 * time.Second})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		ctx := context.Background()
		opts := QueryOptions{}
		b.ReportAllocs()
		for b.Loop() {
			rel, err := db.acquire(ctx, opts)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("unlimited_serial", func(b *testing.B) {
		db, err := Open(Config{})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		ctx := context.Background()
		opts := QueryOptions{}
		b.ReportAllocs()
		for b.Loop() {
			rel, err := db.acquire(ctx, opts)
			if err != nil {
				b.Fatal(err)
			}
			rel()
		}
	})

	b.Run("bounded_parallel", func(b *testing.B) {
		db, err := Open(Config{MaxConcurrent: 32, MaxQueued: 128, QueueTimeout: 10 * time.Second})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		ctx := context.Background()
		opts := QueryOptions{}
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				rel, err := db.acquire(ctx, opts)
				if err != nil {
					b.Error(err)
					return
				}
				rel()
			}
		})
	})
}

// BenchmarkDBQuerySustainableLoad measures end-to-end DB.Query throughput at
// sustainable load (<= 80% of MaxConcurrent=32).
func BenchmarkDBQuerySustainableLoad(b *testing.B) {
	db, err := Open(Config{MaxConcurrent: 32, MaxQueued: 128, QueueTimeout: 10 * time.Second})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	var buf bytes.Buffer
	for i := range 2000 {
		fmt.Fprintf(&buf, `{"host":"web-%02d","status":%d,"n":%d}`+"\n", i%16, 200+(i%5)*100, i)
	}
	if _, err := db.AppendLines("main", buf.Bytes()); err != nil {
		b.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		b.Fatal(err)
	}
	compiled, err := query.Compile("source=main | stats count() by host")
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			res, err := db.Query(ctx, compiled, QueryOptions{})
			if err != nil || res.Len() == 0 {
				b.Errorf("query: %v", err)
				return
			}
		}
	})
}

// BenchmarkFairQueueBurstContended measures 2x MaxConcurrent burst (64
// interactive + 16 background against MaxConcurrent=32, MaxQueued=128).
func BenchmarkFairQueueBurstContended(b *testing.B) {
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent: 32,
		MaxQueued:     128,
		QueueTimeout:  5 * time.Second,
	})
	defer sched.Close()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		var wg sync.WaitGroup
		for i := range 80 {
			wg.Add(1)
			cls := ClassInteractive
			if i >= 64 {
				cls = ClassBackground
			}
			go func(c QueryClass) {
				defer wg.Done()
				rel, _, err := sched.Acquire(ctx, AdmissionRequest{Class: c})
				if err != nil {
					b.Error(err)
					return
				}
				rel()
			}(cls)
		}
		wg.Wait()
	}
}

// BenchmarkFairQueueMultiKeyContended measures DRR selection across 5 active
// keys (1 noisy + 4 normal) contending for 16 slots.
func BenchmarkFairQueueMultiKeyContended(b *testing.B) {
	keys := []string{"ak_noisy", "ak_dash1", "ak_dash2", "ak_alert1", "ak_alert2"}
	sched := NewFairQueueScheduler(FairQueueConfig{
		MaxConcurrent:       16,
		MaxConcurrentPerKey: 8,
		MaxQueued:           128,
		QueueTimeout:        5 * time.Second,
	})
	defer sched.Close()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		var wg sync.WaitGroup
		for i := range 40 {
			wg.Add(1)
			kid := keys[0]
			if i >= 24 {
				kid = keys[1+(i-24)%4]
			}
			go func(k string) {
				defer wg.Done()
				rel, _, err := sched.Acquire(ctx, AdmissionRequest{KeyID: k, Class: ClassInteractive, Weight: 1})
				if err != nil {
					b.Error(err)
					return
				}
				rel()
			}(kid)
		}
		wg.Wait()
	}
}
