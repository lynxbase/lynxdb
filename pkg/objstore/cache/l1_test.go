package cache

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// stampStampedBlock fills dst with deterministic pseudo-random payload stamped
// with key fields and a trailing Castagnoli CRC32C so readers detect any torn
// or overwritten byte immediately.
func stampBlockPayload(dst []byte, key BlockKey, epoch uint64) {
	if len(dst) < 36 {
		for i := range dst {
			dst[i] = byte(key.ObjIDLo + uint64(i) + epoch)
		}
		return
	}
	binary.LittleEndian.PutUint64(dst[0:8], key.ObjIDLo)
	binary.LittleEndian.PutUint64(dst[8:16], key.ObjIDHi)
	binary.LittleEndian.PutUint64(dst[16:24], key.Offset)
	binary.LittleEndian.PutUint64(dst[24:32], epoch)

	// Fast 64-bit xorshift fill across interior samples + tail so stamping 64-256 KiB
	// in high-iteration fuzz tests stays fast while covering start, middle, and end.
	x := key.Hash() ^ (epoch * 0x9e3779b97f4a7c15)
	mid := len(dst) / 2
	for _, pos := range []int{32, 64, 128, mid, len(dst) - 20, len(dst) - 12} {
		if pos >= 32 && pos+8 <= len(dst)-4 {
			x ^= x << 13
			x ^= x >> 7
			x ^= x << 17
			binary.LittleEndian.PutUint64(dst[pos:pos+8], x)
		}
	}
	sum := crc32.Checksum(dst[:len(dst)-4], castagnoliTable)
	binary.LittleEndian.PutUint32(dst[len(dst)-4:], sum)
}

func verifyBlockPayload(t testing.TB, data []byte, wantKey BlockKey) {
	t.Helper()
	if err := checkBlockPayload(data, wantKey); err != nil {
		t.Fatal(err)
	}
}

func checkBlockPayload(data []byte, wantKey BlockKey) error {
	if int(wantKey.Length) != len(data) {
		return fmt.Errorf("len(data) = %d, want %d", len(data), wantKey.Length)
	}
	if len(data) < 36 {
		return nil
	}
	gotLo := binary.LittleEndian.Uint64(data[0:8])
	gotHi := binary.LittleEndian.Uint64(data[8:16])
	gotOff := binary.LittleEndian.Uint64(data[16:24])
	if gotLo != wantKey.ObjIDLo || gotHi != wantKey.ObjIDHi || gotOff != wantKey.Offset {
		return fmt.Errorf("torn block header: got (%x,%x,%d), want (%x,%x,%d)",
			gotLo, gotHi, gotOff, wantKey.ObjIDLo, wantKey.ObjIDHi, wantKey.Offset)
	}
	wantCRC := binary.LittleEndian.Uint32(data[len(data)-4:])
	gotCRC := crc32.Checksum(data[:len(data)-4], castagnoliTable)
	if gotCRC != wantCRC {
		return fmt.Errorf("torn block payload CRC32C: got %#08x, want %#08x", gotCRC, wantCRC)
	}
	return nil
}

func TestL1LocalModeZeroCostDisabled(t *testing.T) {
	if got := ResolveL1MaxBytes(0, "", 64<<30); got != 0 {
		t.Fatalf("ResolveL1MaxBytes local mode = %d, want 0", got)
	}
	if got := ResolveL1MaxBytes(0, "s3://lynx-prod/idx", 64<<30); got != DefaultL1MaxBytes {
		t.Fatalf("ResolveL1MaxBytes 64 GiB S3 = %d, want %d", got, DefaultL1MaxBytes)
	}
	want8GiB := int64((8<<30)/5) &^ (SlabBytes - 1)
	if got := ResolveL1MaxBytes(0, "s3://lynx-prod/idx", 8<<30); got != want8GiB {
		t.Fatalf("ResolveL1MaxBytes 8 GiB S3 = %d, want %d", got, want8GiB)
	}

	allocs := testing.AllocsPerRun(100, func() {
		c, err := NewL1(L1Config{})
		if err != nil || c != nil {
			t.Fatalf("NewL1(empty) = (%v, %v), want (nil, nil)", c, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("local-mode disabled NewL1 allocated %.1f objects, want 0", allocs)
	}

	// Nil *L1Cache operations must be safe and zero-cost on Get.
	var nilCache *L1Cache
	key := NewBlockKey(1, 2, 0, 64, objstore.ClassMetadata)
	getAllocs := testing.AllocsPerRun(100, func() {
		h, ok := nilCache.Get(key)
		if ok || h.Data != nil {
			t.Fatal("expected miss on nil L1Cache")
		}
		h.Release()
	})
	if getAllocs != 0 {
		t.Fatalf("nil L1Cache.Get allocated %.1f objects, want 0", getAllocs)
	}

	payload := []byte("ephemeral-fallback")
	h, admitted := nilCache.Admit(key, payload, false)
	if admitted || !bytes.Equal(h.Data, payload) {
		t.Fatalf("nil L1Cache.Admit = (%q, %v)", h.Data, admitted)
	}
	h.Release()
	nilCache.InvalidateObject(1, 2)
	if !nilCache.ChargeExternal(1024) {
		t.Fatal("nil ChargeExternal returned false")
	}
	nilCache.ReleaseExternal(1024)
	if nilCache.Evict(4<<20) != 0 {
		t.Fatal("nil Evict returned non-zero")
	}
	if err := nilCache.Close(); err != nil {
		t.Fatalf("nil Close: %v", err)
	}
}

func TestL1StructAlignmentAndGetZeroAllocs(t *testing.T) {
	if unsafe.Sizeof(l1SlotMeta{}) != 64 {
		t.Fatalf("sizeof(l1SlotMeta) = %d, want 64", unsafe.Sizeof(l1SlotMeta{}))
	}
	if unsafe.Sizeof(l1Shard{})%128 != 0 {
		t.Fatalf("sizeof(l1Shard) = %d, not a multiple of 128", unsafe.Sizeof(l1Shard{}))
	}

	c, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer c.Close()

	buf := make([]byte, MetaSlotBytes)
	key := NewBlockKey(11, 22, 0, MetaSlotBytes, objstore.ClassMetadata)
	stampBlockPayload(buf, key, 1)

	h, admitted := c.Admit(key, buf, false)
	if !admitted {
		t.Fatal("expected Admit to succeed")
	}
	verifyBlockPayload(t, h.Data, key)
	h.Release()

	allocs := testing.AllocsPerRun(1000, func() {
		hit, ok := c.Get(key)
		if !ok {
			t.Fatal("expected cache hit")
		}
		if len(hit.Data) != MetaSlotBytes {
			t.Fatalf("hit len = %d", len(hit.Data))
		}
		hit.Release()
	})
	if allocs != 0 {
		t.Fatalf("L1Cache.Get + Release allocated %.2f objects/op, want 0", allocs)
	}

	// Verify DetachToken + ReleaseRange zero-alloc bridge for part.SectionView (#400).
	detachAllocs := testing.AllocsPerRun(1000, func() {
		hit, ok := c.Get(key)
		if !ok {
			t.Fatal("expected hit")
		}
		data, tok, detached := hit.DetachToken()
		if !detached || len(data) != MetaSlotBytes || tok == 0 {
			t.Fatal("DetachToken failed")
		}
		c.ReleaseRange(tok)
	})
	if detachAllocs != 0 {
		t.Fatalf("DetachToken + ReleaseRange allocated %.2f objects/op, want 0", detachAllocs)
	}
	if st := c.Stats(); st.PinnedBlocks != 0 {
		t.Fatalf("PinnedBlocks = %d, want 0", st.PinnedBlocks)
	}
}

func TestL1GCScanOverhead512MiB(t *testing.T) {
	const cacheBytes = 512 << 20 // 512 MiB = 128 x 4 MiB slabs (2 slabs per shard)

	runtime.GC()
	runtime.GC()
	samples := []metrics.Sample{
		{Name: "/gc/scan/heap:bytes"},
		{Name: "/gc/heap/live:bytes"},
	}
	metrics.Read(samples)
	scanBefore := samples[0].Value.Uint64()
	liveBefore := samples[1].Value.Uint64()

	c, err := NewL1(L1Config{MaxBytes: cacheBytes})
	if err != nil {
		t.Fatalf("NewL1(512 MiB): %v", err)
	}
	defer func() {
		c.Close()
		runtime.GC()
	}()

	metaBuf := make([]byte, MetaSlotBytes)
	dataBuf := make([]byte, DataSlotBytes)

	// Populate all 64 shards with 1 x 4 MiB Hot/Control slab (64 x 64 KiB entries)
	// and 1 x 4 MiB Data slab (16 x 256 KiB entries) = 512 MiB total across 5,120 blocks.
	for shard := range uint64(NumShards) {
		for slot := range uint64(MetaSlotsPerSlab) {
			cls := objstore.ClassIndex
			if slot < 16 {
				cls = objstore.ClassMetadata
			}
			// Offset = slot * 64 * 64 KiB keeps (ObjIDLo ^ (Offset >> 16)) & 63 == shard.
			off := slot * NumShards * MetaSlotBytes
			key := NewBlockKey(shard, 0xABCD, off, MetaSlotBytes, cls)
			metaBuf[0] = byte(shard)
			metaBuf[1] = byte(slot)
			h, admitted := c.Admit(key, metaBuf, false)
			if !admitted {
				t.Fatalf("shard %d meta slot %d bypassed unexpectedly", shard, slot)
			}
			h.Release()
		}
		for slot := range uint64(DataSlotsPerSlab) {
			off := slot * NumShards * DataSlotBytes
			key := NewBlockKey(shard, 0xDCBA, off, DataSlotBytes, objstore.ClassColumnar)
			dataBuf[0] = byte(shard)
			dataBuf[1] = byte(slot)
			h, admitted := c.Admit(key, dataBuf, false)
			if !admitted {
				t.Fatalf("shard %d data slot %d bypassed unexpectedly", shard, slot)
			}
			h.Release()
		}
	}

	st := c.Stats()
	if st.SlabBytes != cacheBytes {
		t.Fatalf("SlabBytes = %d, want %d (full 512 MiB populated)", st.SlabBytes, int64(cacheBytes))
	}
	if st.ResidentBlocks != NumShards*(MetaSlotsPerSlab+DataSlotsPerSlab) {
		t.Fatalf("ResidentBlocks = %d, want %d", st.ResidentBlocks, NumShards*(MetaSlotsPerSlab+DataSlotsPerSlab))
	}

	// Run two full GC cycles so runtime/metrics reflects the live 512 MiB cache mark pass.
	runtime.GC()
	runtime.GC()
	metrics.Read(samples)
	scanAfter := samples[0].Value.Uint64()
	liveAfter := samples[1].Value.Uint64()

	var scanDelta uint64
	if scanAfter > scanBefore {
		scanDelta = scanAfter - scanBefore
	}
	const maxAllowedScanBytes = 2 << 20 // < 2 MiB hard gate
	if scanDelta >= maxAllowedScanBytes {
		t.Fatalf("/gc/scan/heap:bytes delta = %d bytes (%.2f MiB), want < 2 MiB",
			scanDelta, float64(scanDelta)/(1<<20))
	}
	// Verify GOMEMLIMIT visibility: live heap must include the 512 MiB noscan slabs.
	if liveAfter < liveBefore+(cacheBytes*3)/4 {
		t.Fatalf("/gc/heap/live:bytes did not observe 512 MiB Go heap slabs: before=%d after=%d",
			liveBefore, liveAfter)
	}
	t.Logf("512 MiB L1 populated (%d blocks): /gc/scan/heap:bytes delta = %d KiB, /gc/heap/live:bytes = %d MiB",
		st.ResidentBlocks, scanDelta>>10, liveAfter>>20)
	runtime.KeepAlive(c)
}

func TestL1PinSafetyConcurrentReadersWritersAndAllPinnedBypass(t *testing.T) {
	t.Parallel()
	// Single-shard collision stress: 16 MiB cache (4 slabs total), all keys
	// routed deterministically to shard 7 so 32 readers and 16 writers hammer
	// the exact same shard through >10x capacity evictions.
	const targetShard = uint64(7)
	c, err := NewL1(L1Config{MaxBytes: 16 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer c.Close()

	// Phase A: Explicit all-slots-pinned non-deadlock test.
	// Fill all 4 slabs (256 x 64 KiB slots) on targetShard and hold every pin!
	var held []Handle
	buf := make([]byte, MetaSlotBytes)
	for i := range uint64(4 * MetaSlotsPerSlab) {
		off := i * NumShards * MetaSlotBytes
		key := NewBlockKey(targetShard, 1, off, MetaSlotBytes, objstore.ClassMetadata)
		stampBlockPayload(buf, key, i)
		h, admitted := c.Admit(key, buf, false)
		if !admitted {
			t.Fatalf("slot %d failed initial admit", i)
		}
		held = append(held, h)
	}

	// Every slot in all 4 slabs is now pinned! Additional admissions MUST
	// bypass L1 without deadlocking or overwriting any pinned slot.
	extraKey := NewBlockKey(targetShard, 2, 0, MetaSlotBytes, objstore.ClassMetadata)
	stampBlockPayload(buf, extraKey, 999)
	bypassH, admitted := c.Admit(extraKey, buf, false)
	if admitted {
		t.Fatal("expected Admit to bypass L1 when 100% of slots are pinned")
	}
	verifyBlockPayload(t, bypassH.Data, extraKey)
	bypassH.Release()

	// Evict under memory pressure while 100% pinned must free 0 bytes and corrupt 0 slots.
	if freed := c.Evict(16 << 20); freed != 0 {
		t.Fatalf("Evict freed %d bytes while all slots were pinned, want 0", freed)
	}

	// Verify all 256 pinned handles still contain untorn CRC32C-valid bytes, then release.
	for i := range held {
		off := uint64(i) * NumShards * MetaSlotBytes
		key := NewBlockKey(targetShard, 1, off, MetaSlotBytes, objstore.ClassMetadata)
		verifyBlockPayload(t, held[i].Data, key)
		held[i].Release()
	}

	// Phase B: 32 readers continuously pinning random blocks, sleeping for random
	// jitter, and verifying CRC32C integrity before Release(), while 16 writers
	// hammer the same shard with >10x capacity evictions (256 slots -> 3,200 writes)
	// plus periodic InvalidateObject calls!
	const (
		numReaders = 32
		numWriters = 16
		keySpace   = 512 // 2x total 64 KiB cache capacity on one shard
		writesPerW = 220 // 16 * 220 = 3,520 admissions (> 13x capacity!)
	)

	stopReaders := make(chan struct{})
	var readerWg sync.WaitGroup
	var verifiedPins atomic.Int64

	for r := range numReaders {
		readerWg.Add(1)
		go func(seed uint64) {
			defer readerWg.Done()
			rng := rand.New(rand.NewPCG(seed+1, seed+101))
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				kIdx := uint64(rng.IntN(keySpace))
				objHi := uint64(10 + (kIdx & 3))
				off := kIdx * NumShards * MetaSlotBytes
				cls := objstore.ClassIndex
				if kIdx%4 == 0 {
					cls = objstore.ClassMetadata
				}
				key := NewBlockKey(targetShard, objHi, off, MetaSlotBytes, cls)
				h, ok := c.Get(key)
				if !ok {
					runtime.Gosched()
					continue
				}
				// Check header before jitter, yield/jitter while concurrent writers
				// evict and overwrite unpinned slots, then re-verify full CRC32C!
				verifyBlockPayload(t, h.Data, key)
				if rng.IntN(4) == 0 {
					time.Sleep(time.Duration(rng.IntN(40)) * time.Microsecond)
				} else {
					runtime.Gosched()
				}
				verifyBlockPayload(t, h.Data, key)
				h.Release()
				verifiedPins.Add(1)
			}
		}(uint64(r))
	}

	var writerWg sync.WaitGroup
	var writeEpoch atomic.Uint64
	for w := range numWriters {
		writerWg.Add(1)
		go func(wID int) {
			defer writerWg.Done()
			rng := rand.New(rand.NewPCG(uint64(wID)+500, uint64(wID)+900))
			wBuf := make([]byte, MetaSlotBytes)
			for step := range writesPerW {
				kIdx := uint64(rng.IntN(keySpace))
				objHi := uint64(10 + (kIdx & 3))
				off := kIdx * NumShards * MetaSlotBytes
				cls := objstore.ClassIndex
				if kIdx%4 == 0 {
					cls = objstore.ClassMetadata
				}
				key := NewBlockKey(targetShard, objHi, off, MetaSlotBytes, cls)
				ep := writeEpoch.Add(1)
				stampBlockPayload(wBuf, key, ep)
				h, _ := c.Admit(key, wBuf, false)
				verifyBlockPayload(t, h.Data, key)
				h.Release()

				// Periodically exercise concurrent InvalidateObject while readers hold pins.
				if step%75 == 74 && wID == 0 {
					c.InvalidateObject(targetShard, 10+uint64(step%4))
				}
			}
		}(w)
	}

	writerWg.Wait()
	close(stopReaders)
	readerWg.Wait()

	if st := c.Stats(); st.PinnedBlocks != 0 {
		t.Fatalf("leaked PinnedBlocks = %d after concurrent stress, want 0", st.PinnedBlocks)
	}
	t.Logf("verified %d concurrent pinned reads under 13x single-shard eviction churn with 0 torn reads",
		verifiedPins.Load())
}

func FuzzL1PinAndEvict(f *testing.F) {
	f.Add(uint64(12345), uint16(80))
	f.Add(uint64(987654321), uint16(150))

	f.Fuzz(func(t *testing.T, seed uint64, ops uint16) {
		c, err := NewL1(L1Config{MaxBytes: 8 << 20}) // 2 x 4 MiB slabs
		if err != nil {
			t.Fatalf("NewL1: %v", err)
		}
		defer c.Close()

		rng := rand.New(rand.NewPCG(seed, seed^0x5a5a5a5a))
		nOps := int(ops%250) + 16
		type pinnedItem struct {
			h   Handle
			key BlockKey
		}
		var active []pinnedItem
		metaBuf := make([]byte, 4096)
		dataBuf := make([]byte, 8192)

		for i := range nOps {
			switch rng.IntN(5) {
			case 0, 1: // Admit Metadata/Index or Columnar/TextBlob
				cls := objstore.PriorityClass(rng.IntN(4))
				buf := metaBuf
				step := uint64(MetaSlotBytes)
				if !IsHotControlClass(cls) {
					buf = dataBuf
					step = DataSlotBytes
				}
				kIdx := uint64(rng.IntN(200))
				key := NewBlockKey(kIdx&7, 1+(kIdx%3), kIdx*step, uint32(len(buf)), cls)
				stampBlockPayload(buf, key, uint64(i))
				h, _ := c.Admit(key, buf, rng.IntN(4) == 0)
				verifyBlockPayload(t, h.Data, key)
				if len(active) < 40 && rng.IntN(2) == 0 {
					active = append(active, pinnedItem{h: h, key: key})
				} else {
					h.Release()
				}
			case 2: // Get random key
				cls := objstore.PriorityClass(rng.IntN(4))
				length := uint32(len(metaBuf))
				step := uint64(MetaSlotBytes)
				if !IsHotControlClass(cls) {
					length = uint32(len(dataBuf))
					step = DataSlotBytes
				}
				kIdx := uint64(rng.IntN(200))
				key := NewBlockKey(kIdx&7, 1+(kIdx%3), kIdx*step, length, cls)
				if h, ok := c.Get(key); ok {
					verifyBlockPayload(t, h.Data, key)
					h.Release()
				}
			case 3: // Verify & release a held pin
				if len(active) > 0 {
					idx := rng.IntN(len(active))
					verifyBlockPayload(t, active[idx].h.Data, active[idx].key)
					active[idx].h.Release()
					active[idx] = active[len(active)-1]
					active = active[:len(active)-1]
				}
			case 4: // InvalidateObject or Evict
				if rng.IntN(2) == 0 {
					c.InvalidateObject(uint64(rng.IntN(8)), uint64(1+rng.IntN(3)))
				} else {
					c.Evict(SlabBytes)
				}
			}
		}

		for i := range active {
			verifyBlockPayload(t, active[i].h.Data, active[i].key)
			active[i].h.Release()
		}
		if st := c.Stats(); st.PinnedBlocks != 0 {
			t.Fatalf("PinnedBlocks = %d after releasing all handles", st.PinnedBlocks)
		}
	})
}

func TestL1PriorityFloorAndScanResistance(t *testing.T) {
	t.Parallel()
	// 1 GiB L1 cache (256 x 4 MiB slabs):
	// Hot/Control 65% floor = ceil(256 * 0.65) = 167 slabs = 10,688 x 64 KiB slots (668 MiB).
	// Data Pool 35% share = 89 slabs = 1,424 x 256 KiB slots (356 MiB).
	const cacheBytes = 1 << 30
	c, err := NewL1(L1Config{MaxBytes: cacheBytes})
	if err != nil {
		t.Fatalf("NewL1(1 GiB): %v", err)
	}
	defer func() {
		c.Close()
		runtime.GC()
	}()

	// 1. First verify elastic slab lending before Hot/Control warms:
	// Fill 400 MiB (> 35% Data share) with ClassColumnar while Hot/Control is empty ->
	// Data borrows idle Hot/Control slabs, then Hot/Control reclaims them cleanly!
	colPayload := make([]byte, DataSlotBytes)
	for i := range uint64(1600) { // 1,600 * 256 KiB = 400 MiB (100 slabs > 89 base Data slabs)
		key := NewBlockKey(0xBEEF0000+i, 1, i*DataSlotBytes, DataSlotBytes, objstore.ClassColumnar)
		colPayload[0] = byte(i)
		h, admitted := c.Admit(key, colPayload, false)
		if !admitted {
			t.Fatalf("elastic Data borrow failed at block %d", i)
		}
		h.Release()
	}
	if st := c.Stats(); st.DataSlabs < 100 {
		t.Fatalf("expected Data pool to borrow >= 100 slabs when Hot/Control idle, got %d", st.DataSlabs)
	}

	// 2. Warm 10,000 ClassMetadata (2,300) and ClassIndex (7,700) blocks (64 KiB each = 625 MiB).
	const (
		warmMeta  = 2300
		warmIndex = 7700
		warmTotal = warmMeta + warmIndex
	)
	hotKeys := make([]BlockKey, warmTotal)
	metaPayload := make([]byte, MetaSlotBytes)

	for i := range warmTotal {
		cls := objstore.ClassIndex
		if i < warmMeta {
			cls = objstore.ClassMetadata
		}
		lo, hi := ComputeObjID("prod-bucket", "idx/part", string(rune('a'+(i%26)))+string(rune('0'+((i/26)%10))))
		// Unique (ObjIDLo, Offset) per block across realistic multi-part working set.
		key := NewBlockKey(lo^uint64(i*2654435761), hi, uint64(i/64)*MetaSlotBytes, MetaSlotBytes, cls)
		hotKeys[i] = key
		stampBlockPayload(metaPayload, key, uint64(i))

		h, admitted := c.Admit(key, metaPayload, false)
		if !admitted {
			t.Fatalf("warm hot block %d failed admission", i)
		}
		h.Release()

		// Simulate warm interactive working set (1 hit after admission).
		hit, ok := c.Get(key)
		if !ok {
			t.Fatalf("immediate Get missed warm block %d", i)
		}
		hit.Release()
	}

	// 3. Stream 10x L1 capacity (10 GiB = 40,960 x 256 KiB blocks) of one-hit
	// ClassColumnar and ClassTextBlob blocks (3x = 3 GiB under -race, still >8x Data pool).
	scanMult := int64(10)
	if raceDetectorEnabled {
		scanMult = 3
	}
	scanBlocks := uint64((scanMult * cacheBytes) / DataSlotBytes)
	var textBlobFirstReadAdmitted int
	for i := range scanBlocks {
		cls := objstore.ClassColumnar
		if i%4 == 0 {
			cls = objstore.ClassTextBlob
		}
		scanKey := NewBlockKey(0xDEAD00000000+i, 0xCAFE, i*DataSlotBytes, DataSlotBytes, cls)
		colPayload[0] = byte(i)
		colPayload[1] = byte(i >> 8)
		h, admitted := c.Admit(scanKey, colPayload, false)
		if cls == objstore.ClassTextBlob && admitted {
			textBlobFirstReadAdmitted++
		}
		h.Release()
	}

	if textBlobFirstReadAdmitted != 0 {
		t.Fatalf("ClassTextBlob admitted %d first-read blocks, want 0 (strict first-read L1 bypass)",
			textBlobFirstReadAdmitted)
	}
	if st := c.Stats(); st.Admitted[objstore.ClassTextBlob] != 0 || st.Bypassed[objstore.ClassTextBlob] == 0 {
		t.Fatalf("unexpected ClassTextBlob stats: Admitted=%d Bypassed=%d",
			st.Admitted[objstore.ClassTextBlob], st.Bypassed[objstore.ClassTextBlob])
	}

	// Verify promotedFromGhost == true DOES admit ClassTextBlob into L1.
	promoKey := NewBlockKey(0xFEED1234, 0x5678, 0, DataSlotBytes, objstore.ClassTextBlob)
	stampBlockPayload(colPayload, promoKey, 1)
	promoH, promoAdmitted := c.Admit(promoKey, colPayload, true)
	if !promoAdmitted {
		t.Fatal("expected ghost-promoted ClassTextBlob block to enter L1")
	}
	promoH.Release()

	// 4. Verify >= 98% of the 10,000 ClassMetadata / ClassIndex blocks remain
	// resident in L1 with intact payload bytes after the 10 GiB cold scan!
	resident := 0
	for i, key := range hotKeys {
		h, ok := c.Get(key)
		if ok {
			if i%64 == 0 {
				verifyBlockPayload(t, h.Data, key)
			}
			h.Release()
			resident++
		}
	}
	retentionPct := float64(resident) * 100.0 / float64(warmTotal)
	if retentionPct < 98.0 {
		t.Fatalf("Hot/Control retention after 10x cold scan = %.2f%% (%d/%d), want >= 98.0%%",
			retentionPct, resident, warmTotal)
	}
	t.Logf("Hot/Control retention after 10 GiB (10x) cold scan: %d/%d (%.2f%%)",
		resident, warmTotal, retentionPct)
}

func TestL1MetadataSubFloorProtectedFromIndexFlood(t *testing.T) {
	t.Parallel()
	// 64 MiB cache (16 slabs); Metadata floor 15% (~2.4 slabs = 153 slots), Index floor 50%.
	c, err := NewL1(L1Config{MaxBytes: 64 << 20})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer c.Close()

	// Warm 128 ClassMetadata blocks across shards 0..15 (8 per shard <= 14 Metadata floor slots/slab).
	buf := make([]byte, MetaSlotBytes)
	metaKeys := make([]BlockKey, 128)
	for i := range uint64(128) {
		shard := i & 15
		off := (i / 16) * NumShards * MetaSlotBytes
		key := NewBlockKey(shard, 0x1111, off, MetaSlotBytes, objstore.ClassMetadata)
		metaKeys[i] = key
		stampBlockPayload(buf, key, i)
		h, ok := c.Admit(key, buf, false)
		if !ok {
			t.Fatalf("admit meta %d failed", i)
		}
		h.Release()
	}

	// Flood 4,000 one-hit ClassIndex blocks (250 MiB > 3.9x Hot/Control capacity) across shards 0..15!
	for i := range uint64(4000) {
		shard := i & 15
		off := (10 + i/16) * NumShards * MetaSlotBytes
		key := NewBlockKey(shard, 0x2222, off, MetaSlotBytes, objstore.ClassIndex)
		buf[0] = byte(i)
		h, _ := c.Admit(key, buf, false)
		h.Release()
	}

	// All 128 ClassMetadata blocks must still reside in L1 (protected by 15% Metadata sub-floor).
	for i, key := range metaKeys {
		h, ok := c.Get(key)
		if !ok {
			t.Fatalf("ClassMetadata block %d was evicted by ClassIndex flood below 15%% floor", i)
		}
		verifyBlockPayload(t, h.Data, key)
		h.Release()
	}
}

func TestL1EvictorDataFirstPinSafetyAndRootPoolIntegration(t *testing.T) {
	t.Parallel()
	// Part 1: Standalone Evict(targetBytes) order (Data Pool slabs first, never pinned, exact bytes).
	c, err := NewL1(L1Config{MaxBytes: 32 << 20}) // 8 x 4 MiB slabs
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer c.Close()

	metaBuf := make([]byte, MetaSlotBytes)
	dataBuf := make([]byte, DataSlotBytes)

	// Allocate 3 Hot/Control slabs (on shards 0, 1, 2) and 3 Data slabs (on shards 3, 4, 5).
	for s := range uint64(3) {
		hk := NewBlockKey(s, 1, 0, MetaSlotBytes, objstore.ClassMetadata)
		stampBlockPayload(metaBuf, hk, s)
		hh, ok := c.Admit(hk, metaBuf, false)
		if !ok {
			t.Fatal("admit hot failed")
		}
		hh.Release()
	}

	var pinnedData Handle
	var pinnedDataKey BlockKey
	for s := uint64(3); s < 6; s++ {
		dk := NewBlockKey(s, 2, 0, DataSlotBytes, objstore.ClassColumnar)
		stampBlockPayload(dataBuf, dk, s)
		dh, ok := c.Admit(dk, dataBuf, false)
		if !ok {
			t.Fatal("admit data failed")
		}
		if s == 3 {
			// Keep shard 3's Data slab pinned!
			pinnedData = dh
			pinnedDataKey = dk
		} else {
			dh.Release()
		}
	}

	st0 := c.Stats()
	if st0.HotSlabs != 3 || st0.DataSlabs != 3 {
		t.Fatalf("initial slabs Hot=%d Data=%d, want 3 and 3", st0.HotSlabs, st0.DataSlabs)
	}

	// Evict 8 MiB (2 slabs): MUST evict the 2 unpinned Data slabs (shards 4 & 5),
	// leaving all 3 Hot slabs AND the 1 pinned Data slab (shard 3) intact!
	freed := c.Evict(8 << 20)
	if freed != 8<<20 {
		t.Fatalf("Evict(8 MiB) = %d, want %d", freed, int64(8<<20))
	}
	st1 := c.Stats()
	if st1.HotSlabs != 3 || st1.DataSlabs != 1 {
		t.Fatalf("after Evict(8 MiB): HotSlabs=%d DataSlabs=%d, want 3 and 1", st1.HotSlabs, st1.DataSlabs)
	}
	verifyBlockPayload(t, pinnedData.Data, pinnedDataKey)

	// Evict another 20 MiB while shard 3 Data slab is still pinned: can only
	// shed the 3 unpinned Hot slabs (12 MiB), never touching shard 3's pinned Data slab!
	freed2 := c.Evict(20 << 20)
	if freed2 != 12<<20 {
		t.Fatalf("Evict(20 MiB with 1 pinned slab) = %d, want %d", freed2, int64(12<<20))
	}
	verifyBlockPayload(t, pinnedData.Data, pinnedDataKey)
	pinnedData.Release()

	// Once unpinned, the remaining 4 MiB Data slab can be reclaimed cleanly.
	if freed3 := c.Evict(4 << 20); freed3 != 4<<20 {
		t.Fatalf("Evict(final 4 MiB) = %d, want %d", freed3, int64(4<<20))
	}
	if st := c.Stats(); st.UsedBytes != 0 || st.HotSlabs != 0 || st.DataSlabs != 0 {
		t.Fatalf("after full eviction Stats = %+v", st)
	}

	// Part 2: End-to-end mem.RootPool elastic Query borrowing integration.
	// 160 MiB RootPool -> Cache = 32 MiB (8 slabs) with 8 MiB Floor (2 slabs);
	// Query = 72 MiB base, elastic up to 72 + 24 = 96 MiB!
	root := mem.NewRootPool(160 << 20)
	l1WithPool, err := NewL1(L1Config{
		MaxBytes: root.Cache.Limit(),
		Pool:     root.Cache,
	})
	if err != nil {
		t.Fatalf("NewL1 with Pool: %v", err)
	}
	defer l1WithPool.Close()

	// Fill all 8 slabs (32 MiB) in L1 with Data blocks.
	for i := range uint64(8) {
		dk := NewBlockKey(i, 9, 0, DataSlotBytes, objstore.ClassColumnar)
		h, ok := l1WithPool.Admit(dk, dataBuf, false)
		if !ok {
			t.Fatalf("slab %d admit failed", i)
		}
		h.Release()
	}
	if got, want := root.Cache.Used(), int64(32<<20); got != want {
		t.Fatalf("root.Cache.Used = %d, want %d", got, want)
	}

	// Query reserves full 96 MiB ElasticLimit -> automatically invokes
	// L1Cache.EvictBytes via root.Cache, shedding 6 slabs (24 MiB) down to the
	// 8 MiB (2-slab) Cache.Floor!
	if err := root.Query.Reserve(96 << 20); err != nil {
		t.Fatalf("root.Query.Reserve(96 MiB elastic): %v", err)
	}
	if got, want := root.Cache.Used(), root.Cache.Floor(); got != want {
		t.Fatalf("root.Cache.Used at elastic peak = %d, want floor %d", got, want)
	}
	if got, want := root.EvictedForQueryBytes(), int64(24<<20); got != want {
		t.Fatalf("EvictedForQueryBytes = %d, want %d", got, want)
	}

	root.Query.Release(96 << 20)
	if err := l1WithPool.Close(); err != nil {
		t.Fatalf("l1WithPool.Close: %v", err)
	}
	if got := root.Cache.Used(); got != 0 {
		t.Fatalf("root.Cache.Used after Close = %d, want 0", got)
	}
}

func TestL1ExternalMetadataAccounting(t *testing.T) {
	t.Parallel()
	// 40 MiB cache -> 15% Metadata floor budget = 6 MiB.
	root := mem.NewRootPool(200 << 20) // Cache pool = 40 MiB
	c, err := NewL1(L1Config{
		MaxBytes: 40 << 20,
		Pool:     root.Cache,
	})
	if err != nil {
		t.Fatalf("NewL1: %v", err)
	}
	defer c.Close()

	// Fill all 10 slabs (40 MiB) with Data slabs first so ChargeExternal must
	// shed an unpinned slab to stay within MaxBytes = 40 MiB!
	dataBuf := make([]byte, DataSlotBytes)
	for i := range uint64(10) {
		k := NewBlockKey(i, 1, 0, DataSlotBytes, objstore.ClassColumnar)
		h, ok := c.Admit(k, dataBuf, false)
		if !ok {
			t.Fatalf("admit %d failed", i)
		}
		h.Release()
	}
	if c.Stats().UsedBytes != 40<<20 {
		t.Fatalf("UsedBytes = %d, want 40 MiB", c.Stats().UsedBytes)
	}

	// Charge 4 MiB external metadata (within 6 MiB ClassMetadata budget):
	// sheds 1 unpinned 4 MiB Data slab so UsedBytes remains <= 40 MiB!
	if !c.ChargeExternal(4 << 20) {
		t.Fatal("ChargeExternal(4 MiB) failed within 6 MiB Metadata budget")
	}
	st := c.Stats()
	if st.ExternalMetadataBytes != 4<<20 || st.UsedBytes > 40<<20 {
		t.Fatalf("after ChargeExternal(4 MiB): ext=%d used=%d", st.ExternalMetadataBytes, st.UsedBytes)
	}

	// Charging another 3 MiB (total 7 MiB > 6 MiB Metadata budget) must be rejected!
	if c.ChargeExternal(3 << 20) {
		t.Fatal("ChargeExternal allowed external metadata to exceed 15% ClassMetadata budget")
	}

	c.ReleaseExternal(4 << 20)
	if c.Stats().ExternalMetadataBytes != 0 {
		t.Fatalf("ExternalMetadataBytes after release = %d, want 0", c.Stats().ExternalMetadataBytes)
	}
}

func TestL1GCScanAndSTW4GiBUnder32ConcurrentQueries(t *testing.T) {
	if os.Getenv("LYNXDB_TEST_4GIB") == "" || testing.Short() || raceDetectorEnabled || mem.PhysicalMemory() < 24<<30 {
		t.Skip("skipping dedicated 4 GiB L1 GC scan and STW gate (set LYNXDB_TEST_4GIB=1 on an isolated >=24 GiB host)")
	}

	runtime.GC()
	runtime.GC()
	samples := []metrics.Sample{
		{Name: "/gc/scan/heap:bytes"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/pauses:seconds"},
	}
	metrics.Read(samples)
	scanBefore := samples[0].Value.Uint64()
	pausesBefore := cloneFloat64Histogram(samples[2].Value.Float64Histogram())

	const cacheBytes = 4 << 30 // 4 GiB = 1,024 x 4 MiB noscan slabs
	c, err := NewL1(L1Config{MaxBytes: cacheBytes})
	if err != nil {
		t.Fatalf("NewL1(4 GiB): %v", err)
	}
	defer func() {
		c.Close()
		runtime.GC()
		debug.FreeOSMemory()
	}()

	metaBuf := make([]byte, MetaSlotBytes)
	dataBuf := make([]byte, DataSlotBytes)

	// Populate all 64 shards across the full 4 GiB budget:
	// 10 Hot slabs/shard (640 x 64 KiB = 40 MiB/shard -> 2.5 GiB across 64 shards) +
	// 6 Data slabs/shard (96 x 256 KiB = 24 MiB/shard -> 1.5 GiB across 64 shards) = 4.0 GiB!
	const hotPerShard = 10 * MetaSlotsPerSlab
	const dataPerShard = 6 * DataSlotsPerSlab
	for shard := range uint64(NumShards) {
		for slot := range uint64(hotPerShard) {
			off := slot * NumShards * MetaSlotBytes
			k := NewBlockKey(shard, 0xAAAA, off, MetaSlotBytes, objstore.ClassIndex)
			h, ok := c.Admit(k, metaBuf, false)
			if !ok {
				t.Fatalf("4 GiB hot admit failed at shard=%d slot=%d", shard, slot)
			}
			h.Release()
		}
		for slot := range uint64(dataPerShard) {
			off := slot * NumShards * DataSlotBytes
			k := NewBlockKey(shard, 0xBBBB, off, DataSlotBytes, objstore.ClassColumnar)
			h, ok := c.Admit(k, dataBuf, false)
			if !ok {
				t.Fatalf("4 GiB data admit failed at shard=%d slot=%d", shard, slot)
			}
			h.Release()
		}
	}

	if got := c.Stats().SlabBytes; got != cacheBytes {
		t.Fatalf("4 GiB SlabBytes = %d, want %d", got, int64(cacheBytes))
	}

	// Launch 32 concurrent query reader goroutines pinning across the 4 GiB cache
	// while driving 5 full GC cycles to measure /gc/scan/heap:bytes and p99 STW.
	stopQ := make(chan struct{})
	var qWg sync.WaitGroup
	for g := range 32 {
		qWg.Add(1)
		go func(id uint64) {
			defer qWg.Done()
			step := id * 17
			for {
				select {
				case <-stopQ:
					return
				default:
				}
				shard := step & 63
				slot := (step >> 6) % hotPerShard
				off := slot * NumShards * MetaSlotBytes
				k := NewBlockKey(shard, 0xAAAA, off, MetaSlotBytes, objstore.ClassIndex)
				if h, ok := c.Get(k); ok {
					_ = h.Data[0]
					h.Release()
				}
				step += 37
			}
		}(uint64(g))
	}

	for range 5 {
		runtime.GC()
	}

	metrics.Read(samples)
	close(stopQ)
	qWg.Wait()

	scanAfter := samples[0].Value.Uint64()
	liveAfter := samples[1].Value.Uint64()
	p99STW := histogramDeltaPercentile(pausesBefore, samples[2].Value.Float64Histogram(), 0.99)

	var scanDelta uint64
	if scanAfter > scanBefore {
		scanDelta = scanAfter - scanBefore
	}
	if scanDelta > 2<<20 {
		t.Fatalf("4 GiB /gc/scan/heap:bytes delta = %d bytes (%.2f MiB), want <= 2 MiB",
			scanDelta, float64(scanDelta)/(1<<20))
	}
	if p99STW >= 0.002 {
		t.Fatalf("4 GiB p99 GC STW = %.3f ms, want < 2.0 ms", p99STW*1e3)
	}
	t.Logf("4 GiB L1 under 32 concurrent queries: /gc/scan/heap:bytes delta = %d KiB, live = %d MiB, p99 GC STW = %.3f ms",
		scanDelta>>10, liveAfter>>20, p99STW*1e3)
	runtime.KeepAlive(c)
}

func cloneFloat64Histogram(h *metrics.Float64Histogram) *metrics.Float64Histogram {
	if h == nil {
		return nil
	}
	cp := &metrics.Float64Histogram{
		Counts:  append([]uint64(nil), h.Counts...),
		Buckets: append([]float64(nil), h.Buckets...),
	}
	return cp
}

func histogramDeltaPercentile(before, after *metrics.Float64Histogram, q float64) float64 {
	if before == nil || after == nil || len(before.Counts) != len(after.Counts) {
		return 0
	}
	var total uint64
	deltas := make([]uint64, len(after.Counts))
	for i := range after.Counts {
		if after.Counts[i] > before.Counts[i] {
			d := after.Counts[i] - before.Counts[i]
			deltas[i] = d
			total += d
		}
	}
	if total == 0 {
		return 0
	}
	target := uint64(float64(total)*q + 0.999999)
	if target == 0 {
		target = 1
	}
	var cum uint64
	for i, d := range deltas {
		cum += d
		if cum >= target {
			upper := after.Buckets[i+1]
			if upper > 10 { // +Inf bucket guard
				return after.Buckets[i]
			}
			return upper
		}
	}
	return 0
}
