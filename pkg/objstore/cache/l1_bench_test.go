package cache

import (
	"context"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// BenchmarkL1PinHit measures multi-core L1 Get + Release throughput, byte rate,
// and allocations across 64 shards for 64 KiB (Metadata/Index) and 256 KiB (Columnar) blocks.
func BenchmarkL1PinHit(b *testing.B) {
	// Use 256 MiB populated slabs locally (or 4 GiB when host RAM >= 16 GiB in 4GiB sub-bench)
	// so every shard holds realistic multi-slab open-addressed tables with 0% miss noise.
	for _, tc := range []struct {
		name      string
		cacheSize int64
		slotBytes uint32
		class     objstore.PriorityClass
	}{
		{name: "64KiB", cacheSize: 256 << 20, slotBytes: MetaSlotBytes, class: objstore.ClassIndex},
		{name: "256KiB", cacheSize: 256 << 20, slotBytes: DataSlotBytes, class: objstore.ClassColumnar},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c, err := NewL1(L1Config{MaxBytes: tc.cacheSize})
			if err != nil {
				b.Fatalf("NewL1: %v", err)
			}
			defer func() {
				c.Close()
				runtime.GC()
			}()

			numKeys := int(tc.cacheSize / int64(tc.slotBytes) / 2)
			keys := make([]BlockKey, numKeys)
			payload := make([]byte, tc.slotBytes)
			for i := range numKeys {
				k := NewBlockKey(uint64(i)*0x9e3779b185ebca87, uint64(i)+1, uint64(i)*uint64(tc.slotBytes), tc.slotBytes, tc.class)
				keys[i] = k
				payload[0] = byte(i)
				h, ok := c.Admit(k, payload, false)
				if !ok {
					b.Fatalf("setup Admit %d failed", i)
				}
				h.Release()
			}

			prevProcs := runtime.GOMAXPROCS(0)
			// Ensure at least 32 worker goroutines under RunParallel as specified by #393.
			pMult := max(1, (32+prevProcs-1)/prevProcs)
			b.SetParallelism(pMult)
			b.SetBytes(int64(tc.slotBytes))
			b.ReportAllocs()
			b.ResetTimer()

			var workerSeq atomic.Uint64
			var totalOps atomic.Int64
			mask := numKeys - 1
			b.RunParallel(func(pb *testing.PB) {
				id := workerSeq.Add(1)
				idx := int((id * 1315423911) & uint64(mask))
				// Distinct odd stride per worker prevents lockstep convoy phase-locking.
				stride := int((id*2 + 1) & uint64(mask))
				if stride == 0 {
					stride = 1
				}
				localOps := int64(0)
				for pb.Next() {
					h, ok := c.Get(keys[idx])
					if !ok || len(h.Data) != int(tc.slotBytes) {
						b.Fatal("unexpected miss on pre-warmed key")
					}
					h.Release()
					idx = (idx + stride) & mask
					localOps++
				}
				totalOps.Add(localOps)
			})
			b.StopTimer()
			if secs := b.Elapsed().Seconds(); secs > 0 {
				b.ReportMetric(float64(totalOps.Load())/secs, "pins/s")
			}
		})
	}
}

// BenchmarkL1PinHit4GiB runs the 32-goroutine pin-hit gate over a full 4 GiB L1
// slab cache on hosts with >= 16 GiB physical RAM.
func BenchmarkL1PinHit4GiB(b *testing.B) {
	if mem.PhysicalMemory() < 16<<30 {
		b.Skip("skipping 4 GiB L1 benchmark on host with < 16 GiB RAM")
	}
	const cacheBytes = 4 << 30
	c, err := NewL1(L1Config{MaxBytes: cacheBytes})
	if err != nil {
		b.Fatalf("NewL1(4 GiB): %v", err)
	}
	defer func() {
		c.Close()
		runtime.GC()
	}()

	// Populate 2 GiB of 64 KiB Index blocks (32,768 keys) + 1.5 GiB of 256 KiB Columnar blocks (6,144 keys).
	const metaKeysCount = 32768
	const dataKeysCount = 6144
	metaKeys := make([]BlockKey, metaKeysCount)
	dataKeys := make([]BlockKey, dataKeysCount)
	metaBuf := make([]byte, MetaSlotBytes)
	dataBuf := make([]byte, DataSlotBytes)

	for i := range metaKeysCount {
		objLo := uint64(i>>6)*0x9e3779b185ebca87 + 1
		k := NewBlockKey(objLo, 1, uint64(i&63)*MetaSlotBytes, MetaSlotBytes, objstore.ClassIndex)
		metaKeys[i] = k
		h, ok := c.Admit(k, metaBuf, false)
		if !ok {
			b.Fatalf("meta admit %d failed", i)
		}
		h.Release()
	}
	for i := range dataKeysCount {
		objLo := uint64(i>>6)*0xc2b2ae3d27d4eb4f + 2
		k := NewBlockKey(objLo, 2, uint64(i&63)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		dataKeys[i] = k
		h, ok := c.Admit(k, dataBuf, false)
		if !ok {
			b.Fatalf("data admit %d failed", i)
		}
		h.Release()
	}

	prevProcs := runtime.GOMAXPROCS(0)
	b.SetParallelism(max(1, (32+prevProcs-1)/prevProcs))
	b.ReportAllocs()
	b.ResetTimer()

	var workerSeq atomic.Uint64
	var totalOps atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		mIdx := int((id * 2654435761) % metaKeysCount)
		dIdx := int((id * 2246822519) % dataKeysCount)
		localOps := int64(0)
		for pb.Next() {
			var k BlockKey
			if localOps&3 != 0 {
				k = metaKeys[mIdx]
				mIdx = (mIdx + 1) & (metaKeysCount - 1)
			} else {
				k = dataKeys[dIdx]
				dIdx++
				if dIdx == dataKeysCount {
					dIdx = 0
				}
			}
			h, ok := c.Get(k)
			if !ok {
				b.Fatal("unexpected miss in 4 GiB cache")
			}
			h.Release()
			localOps++
		}
		totalOps.Add(localOps)
	})
	b.StopTimer()
	if secs := b.Elapsed().Seconds(); secs > 0 {
		b.ReportMetric(float64(totalOps.Load())/secs, "pins/s")
	}
}

// BenchmarkS3FIFOScanPollution measures Zipfian hot metadata/index reads across
// 32 reader goroutines while 8 background writer goroutines stream sequential
// cold ClassColumnar blocks through L1.
func BenchmarkS3FIFOScanPollution(b *testing.B) {
	const cacheBytes = 256 << 20
	c, err := NewL1(L1Config{MaxBytes: cacheBytes})
	if err != nil {
		b.Fatalf("NewL1: %v", err)
	}
	defer func() {
		c.Close()
		runtime.GC()
	}()

	// Warm 2,048 hot Metadata/Index blocks (128 MiB <= 65% of 256 MiB = 166.4 MiB).
	const hotCount = 2048
	hotKeys := make([]BlockKey, hotCount)
	metaBuf := make([]byte, MetaSlotBytes)
	for i := range hotCount {
		cls := objstore.ClassIndex
		if i < 512 {
			cls = objstore.ClassMetadata
		}
		k := NewBlockKey(uint64(i)*0x9e3779b185ebca87, 11, uint64(i&63)*MetaSlotBytes, MetaSlotBytes, cls)
		hotKeys[i] = k
		h, ok := c.Admit(k, metaBuf, false)
		if !ok {
			b.Fatalf("warm admit %d failed", i)
		}
		h.Release()
	}

	// Pre-populate Data Pool slabs once so steady-state timing measures live
	// S3-FIFO eviction + 256 KiB copy churn rather than initial cold slab growth.
	initColBuf := make([]byte, DataSlotBytes)
	for i := range uint64(1024) {
		k := NewBlockKey(0xBBBB00000000+i, 88, (i&63)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		h, _ := c.Admit(k, initColBuf, false)
		h.Release()
	}

	// Precompute a 65,536-entry Zipfian sample ring so the timed hot loop
	// measures L1 RLock + S3-FIFO contention rather than math.Exp/Log in Zipf.
	const zipfRingLen = 65536
	zipfTrace := make([]BlockKey, zipfRingLen)
	initRng := rand.New(rand.NewPCG(42, 0xdeadbeef))
	zipfGen := rand.NewZipf(initRng, 1.15, 1.0, hotCount-1)
	for i := range zipfRingLen {
		zipfTrace[i] = hotKeys[zipfGen.Uint64()]
	}

	// Launch 8 background cold-scan writers streaming 256 KiB ClassColumnar blocks.
	stopWriters := make(chan struct{})
	writerDone := make(chan struct{}, 8)
	var coldSeq atomic.Uint64
	for range 8 {
		go func() {
			defer func() { writerDone <- struct{}{} }()
			colBuf := make([]byte, DataSlotBytes)
			for {
				select {
				case <-stopWriters:
					return
				default:
				}
				seq := coldSeq.Add(1)
				k := NewBlockKey(0xCAFE00000000+seq, 99, (seq&63)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
				h, _ := c.Admit(k, colBuf, false)
				h.Release()
			}
		}()
	}

	prevProcs := runtime.GOMAXPROCS(0)
	b.SetParallelism(max(1, (32+prevProcs-1)/prevProcs))
	b.SetBytes(MetaSlotBytes)
	b.ReportAllocs()
	b.ResetTimer()

	var workerSeq atomic.Uint64
	var hits, total atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		pos := int((id * 2654435761) & (zipfRingLen - 1))
		localHits, localTotal := int64(0), int64(0)
		for pb.Next() {
			k := zipfTrace[pos]
			pos = (pos + 1) & (zipfRingLen - 1)
			if h, ok := c.Get(k); ok {
				h.Release()
				localHits++
			}
			localTotal++
		}
		hits.Add(localHits)
		total.Add(localTotal)
	})

	b.StopTimer()
	close(stopWriters)
	for range 8 {
		<-writerDone
	}
	if tot := total.Load(); tot > 0 {
		b.ReportMetric(float64(hits.Load())*100.0/float64(tot), "hit_%")
	}
}

// BenchmarkSingleflightDedup measures 64 goroutines colliding on 16 cold keys.
func BenchmarkSingleflightDedup(b *testing.B) {
	fg := NewFlightGroup[[]byte]()
	payload := make([]byte, MetaSlotBytes)

	prevProcs := runtime.GOMAXPROCS(0)
	b.SetParallelism(max(1, (64+prevProcs-1)/prevProcs))
	b.ReportAllocs()
	b.ResetTimer()

	var seq atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			// Group waves of 64 calls across 16 keys (~4x concurrent collision per wave).
			n := seq.Add(1)
			epoch := n >> 6
			slot := n & 15
			key := NewBlockKey(slot, epoch, slot*MetaSlotBytes, MetaSlotBytes, objstore.ClassMetadata)
			val, _, err := fg.Do(ctx, key, func(_ context.Context) ([]byte, error) {
				runtime.Gosched()
				return payload, nil
			})
			if err != nil || len(val) != MetaSlotBytes {
				b.Fatalf("Do failed: %v", err)
			}
		}
	})
}
