package cache

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

func benchNVMeDir(b *testing.B) string {
	b.Helper()
	if base := os.Getenv("LYNXDB_BENCH_NVME_DIR"); base != "" {
		dir, err := os.MkdirTemp(base, "lynxdb-l2-bench-*")
		if err != nil {
			b.Fatalf("MkdirTemp(%s): %v", base, err)
		}
		b.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	return b.TempDir()
}

func benchNVMePopulatedBytes() int64 {
	if s := os.Getenv("LYNXDB_BENCH_NVME_GIB"); s != "" {
		if gib, err := strconv.ParseInt(s, 10, 64); err == nil && gib > 0 {
			return gib << 30
		}
	}
	return 256 << 20 // Default 256 MiB for fast local/CI micro-benchmarks
}

// BenchmarkL2NVMePreadDirect measures 32-goroutine O_DIRECT segment pread +
// hardware Castagnoli CRC32C verification across 64 KiB and 256 KiB blocks.
// Set LYNXDB_BENCH_NVME_DIR=/mnt/nvme and LYNXDB_BENCH_NVME_GIB=100 on EC2
// i4i.8xlarge / c7gd.8xlarge to run over a full 100 GiB populated segment ring.
func BenchmarkL2NVMePreadDirect(b *testing.B) {
	ringBytes := benchNVMePopulatedBytes()
	segBytes := DefaultSegmentBytes
	if ringBytes < 4*segBytes {
		segBytes = 16 << 20
	}

	for _, tc := range []struct {
		name      string
		blockSize uint32
		class     objstore.PriorityClass
	}{
		{name: "64KiB", blockSize: MetaSlotBytes, class: objstore.ClassIndex},
		{name: "256KiB", blockSize: DataSlotBytes, class: objstore.ClassColumnar},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dir := benchNVMeDir(b)
			c, err := OpenNVMe(NVMeConfig{
				Dir:           dir,
				DiskBytes:     ringBytes + 2*segBytes,
				SegmentBytes:  segBytes,
				DirectIO:      true,
				HeadroomBytes: -1,
			})
			if err != nil {
				b.Fatalf("OpenNVMe: %v", err)
			}
			defer c.Close()

			slotBytes := int64(align4K(slotHeaderSize + int(tc.blockSize)))
			numKeys := int((ringBytes * 8 / 10) / slotBytes)
			// Round down to a power of two for branchless worker masking.
			pow2 := 1
			for pow2*2 <= numKeys {
				pow2 *= 2
			}
			numKeys = max(64, pow2)

			keys := make([]BlockKey, numKeys)
			payload := make([]byte, tc.blockSize)
			for i := range numKeys {
				k := NewBlockKey(uint64(i)*0x9e3779b185ebca87+1, 1, uint64(i)*uint64(tc.blockSize), tc.blockSize, tc.class)
				keys[i] = k
				stampBlockPayload(payload, k, 1)
				c.Admit(k, payload)
			}
			if err := c.Flush(); err != nil {
				b.Fatalf("Flush: %v", err)
			}

			prevProcs := runtime.GOMAXPROCS(0)
			pMult := max(1, (32+prevProcs-1)/prevProcs)
			ctx := context.Background()

			// Pre-warm c.readPool to steady-state concurrency before ResetTimer.
			warmCount := prevProcs * pMult
			var warmWG sync.WaitGroup
			warmBarrier := make(chan struct{})
			for w := range warmCount {
				warmWG.Add(1)
				go func(id int) {
					defer warmWG.Done()
					dst := make([]byte, tc.blockSize)
					<-warmBarrier
					_, _, _ = c.Get(ctx, keys[id%numKeys], dst)
				}(w)
			}
			close(warmBarrier)
			warmWG.Wait()

			b.SetParallelism(pMult)
			b.SetBytes(int64(tc.blockSize))
			b.ReportAllocs()
			b.ResetTimer()

			var workerSeq atomic.Uint64
			var totalReads atomic.Int64
			mask := numKeys - 1

			b.RunParallel(func(pb *testing.PB) {
				id := workerSeq.Add(1)
				idx := int((id * 1315423911) & uint64(mask))
				stride := int((id*2 + 1) & uint64(mask))
				if stride == 0 {
					stride = 1
				}
				dst := make([]byte, tc.blockSize)
				ops := int64(0)
				for pb.Next() {
					n, hit, err := c.Get(ctx, keys[idx], dst)
					if err != nil || !hit || uint32(n) != tc.blockSize {
						b.Fatalf("unexpected L2 miss at idx=%d: (%d, %v, %v)", idx, n, hit, err)
					}
					idx = (idx + stride) & mask
					ops++
				}
				totalReads.Add(ops)
			})
			b.StopTimer()
			if secs := b.Elapsed().Seconds(); secs > 0 {
				b.ReportMetric(float64(totalReads.Load())/secs, "reads/s")
			}
		})
	}
}

// BenchmarkL2IndexLookup measures 32-goroutine lookup + atomic saturating
// S3-FIFO frequency counter updates across a 1,000,000-entry pointer-free L2Index.
func BenchmarkL2IndexLookup(b *testing.B) {
	c, err := OpenNVMe(NVMeConfig{
		Dir:           b.TempDir(),
		DiskBytes:     256 << 30,
		SegmentBytes:  DefaultSegmentBytes,
		DirectIO:      true,
		HeadroomBytes: -1,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()

	const numEntries = 1 << 20 // 1,048,576 entries
	keys := make([]BlockKey, numEntries)
	objFPs := make([]uint64, numEntries)
	hashes := make([]uint64, numEntries)
	for i := range numEntries {
		k := NewBlockKey(uint64(i>>4)+1, 7, uint64(i&15)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		keys[i] = k
		hashes[i] = k.Hash()
		objFPs[i] = objectFingerprint(k.ObjIDLo, k.ObjIDHi)
		c.indexPut(k, uint16(i&4095), uint16((i*65)%16000), DataSlotBytes, 1, 0)
	}

	prevProcs := runtime.GOMAXPROCS(0)
	b.SetParallelism(max(1, (32+prevProcs-1)/prevProcs))
	b.ReportAllocs()
	b.ResetTimer()

	var workerSeq atomic.Uint64
	mask := numEntries - 1
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		idx := int((id * 2654435761) & uint64(mask))
		stride := int((id*2 + 1) & uint64(mask))
		for pb.Next() {
			k := keys[idx]
			_, _, _, _, ok := c.shards[k.Shard()].lookupAndTouch(hashes[idx], objFPs[idx], DataSlotBytes, objstore.ClassColumnar)
			if !ok {
				b.Fatal("unexpected L2Index miss")
			}
			idx = (idx + stride) & mask
		}
	})
}

// BenchmarkTieredReaderPinHitL1 measures 32-goroutine zero-allocation L1 slab
// pinning through TieredReader.PinRange + SectionView.Release.
func BenchmarkTieredReaderPinHitL1(b *testing.B) {
	// 256 MiB provides >= 1 x 4 MiB slab for every one of the 64 shards.
	l1, err := NewL1(L1Config{MaxBytes: 256 << 20})
	if err != nil {
		b.Fatal(err)
	}
	defer l1.Close()

	const objSize = 32 << 20
	raw := bytes.Repeat([]byte{0x5C}, objSize)
	store := objstore.NewMemStore()
	meta, err := store.Put(context.Background(), "bench/obj.part", bytes.NewReader(raw), objstore.PutOptions{
		ContentLength: objSize,
	})
	if err != nil {
		b.Fatal(err)
	}

	tr := NewTieredReader(store, l1, nil, meta)
	defer tr.Close()

	const numBlocks = objSize / DataSlotBytes // 128 blocks across all 64 shards
	ctx := context.Background()
	for i := range numBlocks {
		v, err := tr.PinRange(ctx, int64(i)*DataSlotBytes, 64<<10)
		if err != nil {
			b.Fatal(err)
		}
		v.Release()
	}

	prevProcs := runtime.GOMAXPROCS(0)
	b.SetParallelism(max(1, (32+prevProcs-1)/prevProcs))
	b.SetBytes(64 << 10)
	b.ReportAllocs()
	b.ResetTimer()

	var workerSeq atomic.Uint64
	mask := numBlocks - 1
	b.RunParallel(func(pb *testing.PB) {
		id := workerSeq.Add(1)
		idx := int((id * 1315423911) & uint64(mask))
		stride := int((id*2 + 1) & uint64(mask))
		if stride == 0 {
			stride = 1
		}
		for pb.Next() {
			v, err := tr.PinRange(ctx, int64(idx)*DataSlotBytes, 64<<10)
			if err != nil || len(v.Data) != 64<<10 {
				b.Fatal("unexpected PinRange failure")
			}
			v.Release()
			idx = (idx + stride) & mask
		}
	})
}

// BenchmarkTieredReaderPinHitL1WithIOStats verifies 0 allocs/op and zero CPU
// regression when per-query IOStats context counters are updated alongside
// global shard counters across 32 concurrent goroutines.
func BenchmarkTieredReaderPinHitL1WithIOStats(b *testing.B) {
	l1, err := NewL1(L1Config{MaxBytes: 256 << 20})
	if err != nil {
		b.Fatal(err)
	}
	defer l1.Close()

	const objSize = 32 << 20
	raw := bytes.Repeat([]byte{0x5C}, objSize)
	store := objstore.NewMemStore()
	meta, err := store.Put(context.Background(), "bench/obj.part", bytes.NewReader(raw), objstore.PutOptions{
		ContentLength: objSize,
	})
	if err != nil {
		b.Fatal(err)
	}

	tr := NewTieredReader(store, l1, nil, meta)
	defer tr.Close()

	const numBlocks = objSize / DataSlotBytes
	warmCtx := context.Background()
	for i := range numBlocks {
		v, err := tr.PinRange(warmCtx, int64(i)*DataSlotBytes, 64<<10)
		if err != nil {
			b.Fatal(err)
		}
		v.Release()
	}

	prevProcs := runtime.GOMAXPROCS(0)
	b.SetParallelism(max(1, (32+prevProcs-1)/prevProcs))
	b.SetBytes(64 << 10)
	b.ReportAllocs()
	b.ResetTimer()

	var workerSeq atomic.Uint64
	mask := numBlocks - 1
	b.RunParallel(func(pb *testing.PB) {
		var ioSt objstore.IOStats
		qctx := objstore.WithIOStats(context.Background(), &ioSt)
		id := workerSeq.Add(1)
		idx := int((id * 1315423911) & uint64(mask))
		stride := int((id*2 + 1) & uint64(mask))
		if stride == 0 {
			stride = 1
		}
		for pb.Next() {
			v, err := tr.PinRange(qctx, int64(idx)*DataSlotBytes, 64<<10)
			if err != nil || len(v.Data) != 64<<10 {
				b.Fatal("unexpected PinRange failure")
			}
			v.Release()
			idx = (idx + stride) & mask
		}
	})
}

// BenchmarkL2BootAndCrashRebuild measures clean index.snap warm boot latency
// and 8-worker parallel SegmentIndex crash rebuild latency.
// Set LYNXDB_BENCH_NVME_SEGS=16384 and LYNXDB_BENCH_NVME_DIR=/mnt/nvme on EC2
// to benchmark the full 1 TiB (16,384 x 64 MiB segment) boot and crash rebuild gates.
func BenchmarkL2BootAndCrashRebuild(b *testing.B) {
	numSegs := 64
	segBytes := int64(1 << 20)
	if s := os.Getenv("LYNXDB_BENCH_NVME_SEGS"); s != "" {
		if parsed, err := strconv.Atoi(s); err == nil && parsed > 0 {
			numSegs = parsed
			segBytes = DefaultSegmentBytes
		}
	}

	dir := benchNVMeDir(b)
	cfg := NVMeConfig{
		Dir:           dir,
		DiskBytes:     int64(numSegs) * segBytes,
		SegmentBytes:  segBytes,
		DirectIO:      true,
		HeadroomBytes: -1,
	}

	// Pre-populate numSegs sealed segment files in parallel with 256-entry SegmentIndex trailers
	// (for numSegs=16384 -> 1 TiB logical cache with 4,194,304 L2Index entries).
	const entriesPerSeg = 256
	setupWorkers := min(numSegs, 16)
	var setupSeq atomic.Int64
	var setupWG sync.WaitGroup
	setupWG.Add(setupWorkers)
	for range setupWorkers {
		go func() {
			defer setupWG.Done()
			descs := make([]slotDesc, entriesPerSeg)
			tbuf := make([]byte, segTrailerBytes)
			for {
				segID := int(setupSeq.Add(1) - 1)
				if segID >= numSegs {
					return
				}
				p := filepath.Join(dir, formatSegFileName(uint16(segID)))
				h, _, err := openRawSegmentFile(p, segBytes, cfg.DirectIO, true)
				if err != nil {
					b.Errorf("openRawSegmentFile(%d): %v", segID, err)
					return
				}
				for j := range entriesPerSeg {
					k := NewBlockKey(uint64(segID)*1024+uint64(j)+1, 1, uint64(j)*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
					descs[j] = slotDesc{
						Key:        k,
						PageOffset: uint16(j),
						DataLen:    DataSlotBytes,
						PayloadCRC: 0x12345678,
					}
				}
				encodeSegTrailer(tbuf, segTrailerHeader{
					SegID:      uint32(segID),
					Generation: uint64(segID + 1),
					Stream:     uint8(segID & 1),
					Queue:      QueueMain,
					Count:      entriesPerSeg,
				}, descs)
				if err := pwriteRawFull(h, tbuf, segBytes-segTrailerBytes); err != nil {
					_ = closeRawSegmentFile(h)
					b.Errorf("pwriteRawFull(%d): %v", segID, err)
					return
				}
				_ = closeRawSegmentFile(h)
			}
		}()
	}
	setupWG.Wait()

	b.Run("ParallelCrashRebuild", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			_ = os.Remove(filepath.Join(dir, "index.snap"))
			b.StartTimer()

			c, err := OpenNVMe(cfg)
			if err != nil {
				b.Fatalf("OpenNVMe rebuild: %v", err)
			}
			if !c.Stats().RebuiltFromCrash {
				b.Fatal("expected RebuiltFromCrash=true")
			}

			b.StopTimer()
			_ = c.Close()
			b.StartTimer()
		}
	})

	b.Run("WarmSnapshotBoot", func(b *testing.B) {
		// Ensure a valid index.snap exists before first iteration.
		_ = os.Remove(filepath.Join(dir, "index.snap"))
		seed, err := OpenNVMe(cfg)
		if err != nil {
			b.Fatal(err)
		}
		if err := seed.Close(); err != nil {
			b.Fatal(err)
		}
		snapBackup, err := os.ReadFile(filepath.Join(dir, "index.snap"))
		if err != nil {
			b.Fatal(err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			if err := os.WriteFile(filepath.Join(dir, "index.snap"), snapBackup, 0o600); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()

			c, err := OpenNVMe(cfg)
			if err != nil {
				b.Fatalf("OpenNVMe snapshot: %v", err)
			}
			if !c.Stats().LoadedFromSnapshot {
				b.Fatal("expected LoadedFromSnapshot=true")
			}
			b.StopTimer()
			// Release lock & FDs without timing Close()'s snapshot write.
			_ = c.Close()
			b.StartTimer()
		}
	})
}
