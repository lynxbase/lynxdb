package cache

import (
	"runtime"
	"runtime/metrics"
	"testing"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type testSlot struct {
	fp     uint64
	gen    uint32
	freq   uint8
	queue  QueueKind
	live   bool
	pinned bool
}

type testInspector struct {
	slots []testSlot
}

func (ti testInspector) IsLive(id, gen uint32) bool {
	return int(id) < len(ti.slots) && ti.slots[id].live && ti.slots[id].gen == gen
}

func (ti testInspector) IsPinned(id uint32) bool {
	return ti.slots[id].pinned
}

func (ti testInspector) Freq(id uint32) uint8 {
	return ti.slots[id].freq
}

func (ti testInspector) SetFreq(id uint32, freq uint8) {
	ti.slots[id].freq = freq
}

func (ti testInspector) SetQueue(id uint32, q QueueKind) {
	ti.slots[id].queue = q
}

func (ti testInspector) Fingerprint(id uint32) uint64 {
	return ti.slots[id].fp
}

func TestBlockKeyLayoutAndComputeObjID(t *testing.T) {
	t.Parallel()
	if got := unsafe.Sizeof(BlockKey{}); got != 32 {
		t.Fatalf("sizeof(BlockKey) = %d, want 32", got)
	}

	lo1, hi1 := ComputeObjID("lynx-bucket", "parts/idx/0001.part", `"etag-v1"`)
	lo2, hi2 := ComputeObjID("lynx-bucket", "parts/idx/0001.part", "etag-v1")
	if lo1 != lo2 || hi1 != hi2 {
		t.Fatalf("quoted vs unquoted ETag produced different ObjIDs: (%x,%x) vs (%x,%x)", lo1, hi1, lo2, hi2)
	}

	lo3, hi3 := ComputeObjID("lynx-bucket", "parts/idx/0001.part", "etag-v2")
	if lo1 == lo3 && hi1 == hi3 {
		t.Fatal("distinct ETag produced colliding ObjID")
	}

	// Null-separator boundary check: ("ab", "c") must differ from ("a", "bc").
	loA, hiA := ComputeObjID("ab", "c", "e")
	loB, hiB := ComputeObjID("a", "bc", "e")
	if loA == loB && hiA == hiB {
		t.Fatal("bucket/key boundary ambiguity produced colliding ObjID")
	}

	// Long key fallback (> 512 bytes) must be deterministic.
	longKey := string(make([]byte, 1024))
	loL1, hiL1 := ComputeObjID("bucket", longKey, "etag")
	loL2, hiL2 := ComputeObjID("bucket", longKey, `"etag"`)
	if loL1 != loL2 || hiL1 != hiL2 {
		t.Fatal("long key ComputeObjID mismatch")
	}

	// Verify 64 consecutive blocks of a single object visit all 64 shards once.
	for _, cls := range []objstore.PriorityClass{
		objstore.ClassMetadata,
		objstore.ClassIndex,
		objstore.ClassColumnar,
		objstore.ClassTextBlob,
	} {
		step := uint64(SlotSizeForClass(cls))
		var seen [NumShards]bool
		for i := range uint64(NumShards) {
			k := NewBlockKey(lo1, hi1, i*step, uint32(step), cls)
			s := k.Shard()
			if seen[s] {
				t.Fatalf("class %s: duplicate shard %d at block %d", cls, s, i)
			}
			seen[s] = true
		}
		// Direct shard IDs 0..63 at Offset 0 map 1-to-1 to their shard.
		for s := range uint64(NumShards) {
			ks := NewBlockKey(s, hi1, 0, uint32(step), cls)
			if ks.Shard() != int(s) {
				t.Fatalf("Offset 0 direct shard = %d, want %d", ks.Shard(), s)
			}
		}
	}

	// Verify coupled multiplicative ObjIDLo + Offset progressions distribute
	// uniformly across all 64 shards without mod-64 linear collapse.
	var hist [NumShards]int
	for i := range uint64(4096) {
		k := NewBlockKey(i*0x9e3779b185ebca87, 1, (i&63)*MetaSlotBytes, MetaSlotBytes, objstore.ClassIndex)
		hist[k.Shard()]++
	}
	for s, n := range hist {
		if n == 0 {
			t.Fatalf("shard %d received 0 keys out of 4096 coupled keys", s)
		}
	}

	off, length, ok := AlignBlockRange(70000, 100000, objstore.ClassMetadata)
	if !ok || off != 65536 || length != 34464 {
		t.Fatalf("AlignBlockRange tail = (%d, %d, %v), want (65536, 34464, true)", off, length, ok)
	}
}

func TestGhostRingFIFOBoundsAndBackwardShift(t *testing.T) {
	t.Parallel()
	g := NewGhostRing(64)
	for i := uint64(1); i <= 200; i++ {
		g.Record(i * 0x9e3779b1)
	}
	if g.Len() != 64 {
		t.Fatalf("GhostRing.Len() = %d, want 64", g.Len())
	}
	// Oldest 136 entries must be evicted; newest 64 must be present.
	for i := uint64(1); i <= 136; i++ {
		if g.Contains(i * 0x9e3779b1) {
			t.Fatalf("expected evicted fingerprint %d to be absent", i)
		}
	}
	for i := uint64(137); i <= 200; i++ {
		if !g.Contains(i * 0x9e3779b1) {
			t.Fatalf("expected recent fingerprint %d to be present", i)
		}
	}

	// Re-recording an existing fingerprint + Take + wrap-around must not corrupt membership.
	target := uint64(150) * 0x9e3779b1
	g.Record(target)
	if !g.Take(target) {
		t.Fatal("Take on existing fingerprint returned false")
	}
	if g.Contains(target) {
		t.Fatal("Contains returned true after Take")
	}
	g.Record(target)
	for i := uint64(201); i <= 240; i++ {
		g.Record(i * 0x9e3779b1)
	}
	if !g.Contains(target) {
		t.Fatal("re-recorded target prematurely deleted when older neutralized slot wrapped")
	}
}

func TestS3FIFOPromotionGhostAndOneHitScanResistance(t *testing.T) {
	t.Parallel()
	const capSlots = 100
	q := NewS3FIFO(capSlots)
	slots := make([]testSlot, capSlots)
	insp := testInspector{slots: slots}

	// Fill 100 slots; touch the first 90 twice so they earn freq=2 and promote to Main.
	for i := range capSlots {
		fp := uint64(1000 + i)
		slots[i] = testSlot{fp: fp, gen: 1, live: true}
		slots[i].queue = q.Admit(uint32(i), 1, fp, false)
		if i < 90 {
			slots[i].freq = 2
		}
	}

	// Stream 1,000 one-hit scan items (freq = 0), keeping the 90 hot items active (freq >= 1).
	for step := range 1000 {
		victim, ok := EvictS3FIFO(q, insp)
		if !ok {
			t.Fatalf("step %d: EvictS3FIFO failed unexpectedly", step)
		}
		if victim < 90 {
			t.Fatalf("step %d: hot slot %d evicted during cold one-hit scan", step, victim)
		}

		// Touch one hot item per cycle so Main items stay warm.
		hotID := step % 90
		if slots[hotID].freq < MaxS3FIFOFreq {
			slots[hotID].freq++
		}

		fp := uint64(10000 + step)
		gen := slots[victim].gen + 1
		slots[victim] = testSlot{fp: fp, gen: gen, live: true}
		slots[victim].queue = AdmitCompact(q, victim, gen, fp, false, insp)
		if slots[victim].queue != QueueSmall {
			t.Fatalf("cold item entered %v, want QueueSmall", slots[victim].queue)
		}
	}

	// Re-admitting the most recently evicted Small item must hit Ghost and enter Main directly.
	victim, ok := EvictS3FIFO(q, insp)
	if !ok {
		t.Fatal("expected victim")
	}
	evictedFP := slots[victim].fp
	if !q.ContainsGhost(evictedFP) {
		t.Fatal("expected Small eviction fingerprint in Ghost queue")
	}
	gen := slots[victim].gen + 1
	slots[victim] = testSlot{fp: evictedFP, gen: gen, live: true}
	dstQ := AdmitCompact(q, victim, gen, evictedFP, false, insp)
	if dstQ != QueueMain {
		t.Fatalf("ghost hit admitted to %v, want QueueMain", dstQ)
	}
}

func TestS3FIFOPinnedSafetyAndAllPinnedNonDeadlock(t *testing.T) {
	t.Parallel()
	const capSlots = 20
	q := NewS3FIFO(capSlots)
	slots := make([]testSlot, capSlots)
	insp := testInspector{slots: slots}

	// Put 10 items in Main (unpinned) and 10 items in Small (all pinned!).
	for i := range 10 {
		fp := uint64(1 + i)
		slots[i] = testSlot{fp: fp, gen: 1, live: true}
		slots[i].queue = q.Admit(uint32(i), 1, fp, true)
	}
	for i := 10; i < 20; i++ {
		fp := uint64(1 + i)
		slots[i] = testSlot{fp: fp, gen: 1, live: true, pinned: true}
		slots[i].queue = q.Admit(uint32(i), 1, fp, false)
	}

	// Even though SmallLen (10) > SmallTarget (2), all Small items are pinned,
	// so EvictS3FIFO must fall through to Main without looping forever.
	victim, ok := EvictS3FIFO(q, insp)
	if !ok {
		t.Fatal("expected fallthrough eviction from Main when all Small items are pinned")
	}
	if victim >= 10 {
		t.Fatalf("evicted pinned Small slot %d", victim)
	}
	slots[victim].live = false

	// Now pin all remaining live slots across both Small and Main: EvictS3FIFO
	// must return (0, false) in bounded steps without deadlocking.
	for i := range capSlots {
		if slots[i].live {
			slots[i].pinned = true
		}
	}
	if _, ok := EvictS3FIFO(q, insp); ok {
		t.Fatal("expected EvictS3FIFO to return false when all live slots are pinned")
	}
}

func TestS3FIFONoscanLargeFootprint(t *testing.T) {
	runtime.GC()
	runtime.GC()
	baseSample := []metrics.Sample{{Name: "/gc/scan/heap:bytes"}}
	metrics.Read(baseSample)
	before := baseSample[0].Value.Uint64()

	// 262,144-slot S3FIFO (~16 GiB cache metadata equivalent).
	q := NewS3FIFO(262144)
	for i := range uint32(262144) {
		q.Admit(i, 1, uint64(i)+1, i&1 == 0)
	}

	runtime.GC()
	runtime.GC()
	afterSample := []metrics.Sample{{Name: "/gc/scan/heap:bytes"}}
	metrics.Read(afterSample)
	after := afterSample[0].Value.Uint64()

	var delta uint64
	if after > before {
		delta = after - before
	}
	if delta > 256<<10 {
		t.Fatalf("S3FIFO added %d scanned heap bytes, want <= 256 KiB (noscan backing arrays)", delta)
	}
	runtime.KeepAlive(q)
}
