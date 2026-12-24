package cache

import (
	"fmt"
	"math"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	// DefaultL1MaxBytes is the 4 GiB upper cap on auto-sized L1 RAM caches.
	DefaultL1MaxBytes int64 = 4 << 30

	// DefaultL1RAMPct is the default 20% share of physical/cgroup RAM when
	// object storage is configured and ram_bytes is 0.
	DefaultL1RAMPct int64 = 20

	// Default priority class floor and share percentages (15 + 50 + 30 + 5 = 100%).
	DefaultMetadataFloorPct = 15
	DefaultIndexFloorPct    = 50
	DefaultColumnarSharePct = 30
	DefaultTextBlobSharePct = 5

	// Each 4 MiB slab consists of 16 aligned 256 KiB frames (64 base 64 KiB units).
	// A 256 KiB frame holds either 1 x 256 KiB Data block (at base unit 4*f) or
	// 4 x 64 KiB Hot/Control blocks (at base units 4*f .. 4*f+3), eliminating
	// external fragmentation and cross-shard tail-slab waste while keeping all
	// heap allocations in 4 MiB noscan slabs.
	frameBytes       = DataSlotBytes
	framesPerSlab    = SlabBytes / frameBytes // 16
	hotSlotsPerFrame = frameBytes / MetaSlotBytes
	allFramesMask    = uint16(0xFFFF)

	maxLoadFactorNum = 65 // 0.65 load factor (strictly <= 0.70 invariant)
	maxLoadFactorDen = 100

	tokenValidBit = uint64(1) << 63

	slotEmpty   uint8 = 0
	slotFilling uint8 = 1
	slotReady   uint8 = 2
	slotZombie  uint8 = 3

	evictPassPureData  uint8 = 0
	evictPassMixedData uint8 = 1
	evictPassHot       uint8 = 2

	invalidRingSize = 8
)

// Compile-time assertion that *L1Cache implements mem.Evictor.
var _ mem.Evictor = (*L1Cache)(nil)

// L1Config configures a 64-shard pointer-free L1 RAM block cache.
type L1Config struct {
	// MaxBytes sets the maximum RAM budget for 4 MiB slabs and external metadata.
	// Must be either 0 or >= SlabBytes (4 MiB). When MaxBytes == 0 and
	// ObjectStoreURI is empty (local mmap mode), NewL1 returns (nil, nil) with
	// 0 bytes allocated. When MaxBytes == 0 and ObjectStoreURI is non-empty,
	// MaxBytes defaults to min(20% of PhysicalMemory(), 4 GiB).
	MaxBytes int64

	// ObjectStoreURI enables automatic sizing when MaxBytes == 0.
	ObjectStoreURI string

	// Pool optionally charges L1 slabs and external metadata bytes against a
	// shared mem.BytePool (such as RootPool.Cache) and registers the cache as
	// the pool's mem.Evictor.
	Pool *mem.BytePool

	// Optional priority floor percentage overrides. When all four are 0,
	// defaults apply: Metadata 15%, Index 50% (Hot/Control 65% floor),
	// Columnar 30%, TextBlob 5% (Data 35% share).
	MetadataFloorPct int
	IndexFloorPct    int
	ColumnarSharePct int
	TextBlobSharePct int
}

// L1Stats captures a point-in-time snapshot of L1 occupancy, floor budgets,
// and hit/miss/eviction counters partitioned by objstore.PriorityClass.
type L1Stats struct {
	MaxBytes              int64
	UsedBytes             int64
	SlabBytes             int64
	ExternalMetadataBytes int64
	PressureEvictedBytes  int64
	HotSlabs              int64
	DataSlabs             int64
	ResidentBlocks        int64
	PinnedBlocks          int64

	ClassBytes      [numPriorityClasses]int64
	ClassFloorBytes [numPriorityClasses]int64
	Hits            [numPriorityClasses]int64
	HitBytes        [numPriorityClasses]int64
	Misses          [numPriorityClasses]int64
	MissBytes       [numPriorityClasses]int64
	Admitted        [numPriorityClasses]int64
	Bypassed        [numPriorityClasses]int64
	Evicted         [numPriorityClasses]int64
}

// L1MetricsSnapshot captures lock-free atomic L1 RAM cache counters by
// PriorityClass for Prometheus scraping without acquiring shard locks (#409).
type L1MetricsSnapshot struct {
	ClassBytes          [numPriorityClasses]int64
	ClassCapacityBytes  [numPriorityClasses]int64
	HitBytes            [numPriorityClasses]int64
	MissBytes           [numPriorityClasses]int64
	SingleflightDeduped [numPriorityClasses]int64
}

// Handle pins an immutable byte slice inside a 4 MiB L1 slab (or wraps an
// ephemeral caller-owned fallback buffer when admission bypasses L1).
// Callers must invoke Release when finished reading Data; calling Release
// multiple times or on a zero Handle is a safe no-op.
type Handle struct {
	Data    []byte
	pin     *int32
	token   uint64
	release func()
}

// Release unpins the underlying L1 slab slot (or runs any fallback release
// callback) in a single lock-free atomic decrement and clears h.
func (h *Handle) Release() {
	if h.pin != nil {
		atomic.AddInt32(h.pin, -1)
		h.pin = nil
		h.Data = nil
		return
	}
	h.releaseSlow()
}

//go:noinline
func (h *Handle) releaseSlow() {
	if h.release != nil {
		fn := h.release
		*h = Handle{}
		fn()
		return
	}
	h.Data = nil
}

// Retain returns an independent Handle referencing the same Data with an
// incremented pin count so singleflight fan-out callers (#400) can each call
// Release independently.
func (h Handle) Retain() Handle {
	if h.pin != nil {
		atomic.AddInt32(h.pin, 1)
		return h
	}
	if h.release != nil {
		cp := make([]byte, len(h.Data))
		copy(cp, h.Data)
		return Handle{Data: cp}
	}
	return h
}

// DetachToken transfers ownership of an L1 slab pin out of h as an opaque
// 64-bit token for zero-allocation bridging into part.SectionView (#400).
// Returns ok == false without modifying h if h is not backed by an L1 slab pin.
func (h *Handle) DetachToken() (data []byte, token uint64, ok bool) {
	if h == nil || h.pin == nil || h.token == 0 {
		return nil, 0, false
	}
	data, token = h.Data, h.token
	h.Data = nil
	h.pin = nil
	h.token = 0
	return data, token, true
}

// ReleaseRange unpins a token previously detached via Handle.DetachToken,
// matching the part.RangeReleaser contract for TieredReader (#400).
func (c *L1Cache) ReleaseRange(token uint64) {
	if c == nil || (token&tokenValidBit) == 0 {
		return
	}
	shardIdx, id := unpackPinToken(token)
	page := c.shards[shardIdx].atomicPages[id>>6].Load()
	atomic.AddInt32(&page[id&63].pinCount, -1)
}

func packPinToken(shardIdx int, id uint32) uint64 {
	return tokenValidBit | (uint64(id) << 6) | uint64(shardIdx&shardMask)
}

func unpackPinToken(token uint64) (shardIdx int, id uint32) {
	return int(token & shardMask), uint32((token &^ tokenValidBit) >> 6)
}

// l1Bucket is a 16-byte flat open-addressed hash table slot (0 pointers -> noscan).
type l1Bucket struct {
	hash uint64
	id   uint32
	_    uint32
}

// l1SlotMeta stores per-slot metadata in a single 64-byte CPU cache line with
// zero pointers so *[64]l1SlotMeta pages live in GC noscan spans.
type l1SlotMeta struct {
	key      BlockKey      // 0..31  (32 B, value type)
	hash     uint64        // 32..39 (8 B, cached non-zero key hash)
	pinCount int32         // 40..43 (4 B, accessed atomically)
	freq     atomic.Uint32 // 44..47 (4 B, saturates at 3)
	dataLen  uint32        // 48..51 (4 B)
	gen      uint32        // 52..55 (4 B, ABA generation for lazy S3-FIFO skip)
	occupied uint8         // 56     (slotEmpty / slotFilling / slotReady / slotZombie)
	queue    QueueKind     // 57     (QueueNone / QueueSmall / QueueMain)
	isData   uint8         // 58     (1 if 256 KiB Data frame at slot 4*f, 0 if 64 KiB Hot slot)
	_        [5]byte       // 59..63 (pads to 64 B)
}

var (
	_ [64 - unsafe.Sizeof(l1SlotMeta{})]byte
	_ [unsafe.Sizeof(l1SlotMeta{}) - 64]byte
)

type invalidRecord struct {
	epoch   uint64
	objIDLo uint64
	objIDHi uint64
}

type l1ClassCounters struct {
	classBytes atomic.Int64
	hits       atomic.Int64
	hitBytes   atomic.Int64
	misses     atomic.Int64
	missBytes  atomic.Int64
	admitted   atomic.Int64
	bypassed   atomic.Int64
	evicted    atomic.Int64
}

// l1HotLane isolates Hot/Control (ClassIndex=2, ClassMetadata=3) locking,
// open-addressed probing, S3-FIFO queues, and atomic counters onto dedicated
// 128-byte cache-line pairs so concurrent Data-pool sequential scans never
// block or false-share with interactive metadata/index reads.
type l1HotLaneCore struct {
	// Isolate mu (mutated by every RLock/RUnlock readerCount atomic) on its own
	// 64-byte cache line so read-mostly table/tableCount stay in MESI Shared L1D.
	mu            sync.RWMutex
	_             [64 - unsafe.Sizeof(sync.RWMutex{})]byte
	table         []l1Bucket
	tableCount    int
	growAt        int
	fifoIndex     S3FIFO
	fifoMeta      S3FIFO
	slabHotFree   []uint64
	freeHint      int
	slotsIndex    int
	slotsMeta     int
	zombieCount   int
	invalidEpoch  uint64
	recentInvalid [invalidRingSize]invalidRecord
	stats         [2]l1ClassCounters // [0]=ClassIndex(2), [1]=ClassMetadata(3)
}

type l1HotLane struct {
	l1HotLaneCore
	_ [(128 - (unsafe.Sizeof(l1HotLaneCore{}) % 128)) % 128]byte
}

// l1DataLane isolates Data Pool (ClassTextBlob=0, ClassColumnar=1) locking,
// hash table, S3-FIFO queues, and atomic counters onto separate 128-byte cache
// lines. Lock hierarchy when both lanes are needed: hot.mu -> data.mu.
type l1DataLaneCore struct {
	mu            sync.RWMutex
	_             [64 - unsafe.Sizeof(sync.RWMutex{})]byte
	table         []l1Bucket
	tableCount    int
	growAt        int
	fifoBlob      S3FIFO
	fifoCol       S3FIFO
	slotsBlob     int
	slotsCol      int
	zombieCount   int
	invalidEpoch  uint64
	recentInvalid [invalidRingSize]invalidRecord
	stats         [2]l1ClassCounters // [0]=ClassTextBlob(0), [1]=ClassColumnar(1)
}

type l1DataLane struct {
	l1DataLaneCore
	_ [(128 - (unsafe.Sizeof(l1DataLaneCore{}) % 128)) % 128]byte
}

// Shared slab-frame state inside a shard. Every mutation to these fields holds
// BOTH hot.mu.Lock() AND data.mu.Lock() (acquired in canonical order hot -> data),
// so readers holding EITHER hot.mu or data.mu can safely inspect slabBufs[p],
// metaPages[p], slabLive[p], and frame counts without data races.
type l1ShardSlabsCore struct {
	atomicPages  []atomic.Pointer[[MetaSlotsPerSlab]l1SlotMeta]
	metaPages    []*[MetaSlotsPerSlab]l1SlotMeta
	slabBufs     [][]byte
	slabLive     []bool
	slabHotMask  []uint16
	slabDataMask []uint16
	emptySlabIDs []uint16
	allocatedTop int

	liveSlabs        int
	hotFrames        int
	dataFrames       int
	unassignedFrames atomic.Int32

	metaPct  int
	indexPct int
	colPct   int
	blobPct  int
}

type l1Shard struct {
	hot  l1HotLane
	data l1DataLane
	l1ShardSlabsCore
	_ [(128 - (unsafe.Sizeof(l1ShardSlabsCore{}) % 128)) % 128]byte
}

var (
	_ [unsafe.Sizeof(l1HotLane{}) % 128]byte
	_ [unsafe.Sizeof(l1DataLane{}) % 128]byte
	_ [unsafe.Sizeof(l1Shard{}) % 128]byte
)

type l1ShardInspector struct {
	s *l1Shard
}

func (in l1ShardInspector) IsLive(id, gen uint32) bool {
	meta := &in.s.metaPages[id>>6][id&63]
	return meta.occupied == slotReady && meta.gen == gen
}

func (in l1ShardInspector) IsPinned(id uint32) bool {
	meta := &in.s.metaPages[id>>6][id&63]
	return atomic.LoadInt32(&meta.pinCount) > 0
}

func (in l1ShardInspector) Freq(id uint32) uint8 {
	meta := &in.s.metaPages[id>>6][id&63]
	return uint8(meta.freq.Load())
}

func (in l1ShardInspector) SetFreq(id uint32, freq uint8) {
	meta := &in.s.metaPages[id>>6][id&63]
	meta.freq.Store(uint32(freq))
}

func (in l1ShardInspector) SetQueue(id uint32, q QueueKind) {
	meta := &in.s.metaPages[id>>6][id&63]
	meta.queue = q
}

func (in l1ShardInspector) Fingerprint(id uint32) uint64 {
	meta := &in.s.metaPages[id>>6][id&63]
	return meta.hash
}

type l1CacheHeader struct {
	maxBytes        int64
	metaFloorBytes  int64
	classFloorBytes [numPriorityClasses]int64

	metaPct  int
	indexPct int
	colPct   int
	blobPct  int

	pool *mem.BytePool

	usedBytes           atomic.Int64
	externalBytes       atomic.Int64
	allocatedSlabs      atomic.Int64
	hotFrames           atomic.Int64
	dataFrames          atomic.Int64
	pressureEvicted     atomic.Int64
	evictCursor         atomic.Uint64
	closed              atomic.Bool
	singleflightDeduped [numPriorityClasses]atomic.Int64
}

// L1Cache is a 64-shard Tier-1 RAM block cache backed by 4 MiB pointer-free
// (noscan) Go heap slabs, priority S3-FIFO eviction floors, dual-lane lock
// isolation between Hot/Control and Data pools, and lock-free pin-counted
// zero-copy handles.
type L1Cache struct {
	l1CacheHeader
	// Pad header to an exact 128-byte boundary so every shard's RWMutex
	// stays isolated from its read-mostly open-addressed bucket slice.
	_ [(128 - (unsafe.Sizeof(l1CacheHeader{}) % 128)) % 128]byte

	shards [NumShards]l1Shard
}

var _ [unsafe.Offsetof(L1Cache{}.shards) % 128]byte

// ResolveL1MaxBytes computes the effective L1 RAM byte budget from configured
// ram_bytes, object_store.uri, and detected host/cgroup memory.
// Returns 0 in pure local-disk mode (empty objectStoreURI with ramBytes == 0).
func ResolveL1MaxBytes(ramBytes int64, objectStoreURI string, hostRAMBytes uint64) int64 {
	if ramBytes > 0 {
		return ramBytes
	}
	if ramBytes < 0 || strings.TrimSpace(objectStoreURI) == "" {
		return 0
	}
	if hostRAMBytes == 0 {
		hostRAMBytes = mem.PhysicalMemory()
	}
	if hostRAMBytes == 0 {
		return 0
	}
	capped := int64(min(hostRAMBytes, uint64(math.MaxInt64)))
	auto := pctOfInt64(capped, DefaultL1RAMPct)
	auto = min(auto, DefaultL1MaxBytes)
	auto &^= SlabBytes - 1
	return auto
}

// NewL1 constructs a 64-shard L1Cache from cfg.
// Returns (nil, nil) with 0 bytes allocated when both cfg.MaxBytes == 0 and
// cfg.ObjectStoreURI == "" (pure local-disk mmap mode).
func NewL1(cfg L1Config) (*L1Cache, error) {
	if cfg.MaxBytes < 0 {
		return nil, fmt.Errorf("cache: negative L1 max bytes %d", cfg.MaxBytes)
	}
	maxBytes := cfg.MaxBytes
	if maxBytes == 0 {
		maxBytes = ResolveL1MaxBytes(0, cfg.ObjectStoreURI, 0)
		if maxBytes == 0 {
			return nil, nil
		}
	}
	if maxBytes < SlabBytes {
		return nil, fmt.Errorf("cache: L1 max bytes %d is smaller than %d-byte slab size", maxBytes, SlabBytes)
	}

	metaPct := cfg.MetadataFloorPct
	indexPct := cfg.IndexFloorPct
	colPct := cfg.ColumnarSharePct
	blobPct := cfg.TextBlobSharePct
	if metaPct == 0 && indexPct == 0 && colPct == 0 && blobPct == 0 {
		metaPct = DefaultMetadataFloorPct
		indexPct = DefaultIndexFloorPct
		colPct = DefaultColumnarSharePct
		blobPct = DefaultTextBlobSharePct
	}
	if metaPct < 0 || indexPct < 0 || colPct < 0 || blobPct < 0 || metaPct+indexPct+colPct+blobPct > 100 {
		return nil, fmt.Errorf("cache: invalid L1 priority percentages (%d, %d, %d, %d)",
			metaPct, indexPct, colPct, blobPct)
	}

	totalMaxSlabs := int(maxBytes / SlabBytes)
	avgSlabsPerShard := max(1, (totalMaxSlabs+NumShards-1)/NumShards)
	maxPagesPerShard := totalMaxSlabs
	if totalMaxSlabs > NumShards {
		maxPagesPerShard = min(totalMaxSlabs, max(NumShards, avgSlabsPerShard*4))
	}
	if maxPagesPerShard > math.MaxUint16 {
		maxPagesPerShard = math.MaxUint16
	}

	metaFloor := pctOfInt64(maxBytes, int64(metaPct))
	indexFloor := pctOfInt64(maxBytes, int64(indexPct))
	hotFloor := pctOfInt64(maxBytes, int64(metaPct+indexPct))
	colFloor := pctOfInt64(maxBytes, int64(colPct))
	blobFloor := max(0, maxBytes-hotFloor-colFloor)

	c := &L1Cache{
		l1CacheHeader: l1CacheHeader{
			maxBytes:       maxBytes,
			metaFloorBytes: metaFloor,
			metaPct:        metaPct,
			indexPct:       indexPct,
			colPct:         colPct,
			blobPct:        blobPct,
			pool:           cfg.Pool,
		},
	}
	c.classFloorBytes[objstore.ClassTextBlob] = blobFloor
	c.classFloorBytes[objstore.ClassColumnar] = colFloor
	c.classFloorBytes[objstore.ClassIndex] = indexFloor
	c.classFloorBytes[objstore.ClassMetadata] = metaFloor

	initHotSlots := avgSlabsPerShard * MetaSlotsPerSlab
	initHotTableCap := nextPow2(max(32, (initHotSlots*maxLoadFactorDen)/maxLoadFactorNum+1))
	initDataSlots := max(8, avgSlabsPerShard*DataSlotsPerSlab)
	initDataTableCap := nextPow2(max(32, (initDataSlots*maxLoadFactorDen)/maxLoadFactorNum+1))

	initMetaCap := max(8, (initHotSlots*max(1, metaPct))/100)
	initIndexCap := max(16, (initHotSlots*max(1, indexPct))/100)
	initBlobCap := max(8, (initDataSlots*max(5, blobPct))/max(1, colPct+blobPct))

	for i := range c.shards {
		s := &c.shards[i]
		s.metaPct = metaPct
		s.indexPct = indexPct
		s.colPct = colPct
		s.blobPct = blobPct

		s.atomicPages = make([]atomic.Pointer[[MetaSlotsPerSlab]l1SlotMeta], maxPagesPerShard)
		s.metaPages = make([]*[MetaSlotsPerSlab]l1SlotMeta, maxPagesPerShard)
		s.slabBufs = make([][]byte, maxPagesPerShard)
		s.slabLive = make([]bool, maxPagesPerShard)
		s.slabHotMask = make([]uint16, maxPagesPerShard)
		s.slabDataMask = make([]uint16, maxPagesPerShard)

		s.hot.slabHotFree = make([]uint64, maxPagesPerShard)
		s.hot.table = make([]l1Bucket, initHotTableCap)
		s.hot.growAt = (initHotTableCap * maxLoadFactorNum) / maxLoadFactorDen
		s.hot.fifoMeta.Init(initMetaCap)
		s.hot.fifoIndex.Init(initIndexCap)

		s.data.table = make([]l1Bucket, initDataTableCap)
		s.data.growAt = (initDataTableCap * maxLoadFactorNum) / maxLoadFactorDen
		s.data.fifoCol.Init(initDataSlots)
		s.data.fifoBlob.Init(initBlobCap)
	}

	if c.pool != nil {
		c.pool.SetEvictor(c)
	}

	return c, nil
}

func (s *l1Shard) countersFor(cls objstore.PriorityClass) *l1ClassCounters {
	if cls >= objstore.ClassIndex {
		return &s.hot.stats[(cls-objstore.ClassIndex)&1]
	}
	return &s.data.stats[cls&1]
}

// Get looks up key in its shard's dedicated Hot/Control or Data lane table
// under lane RLock, atomically pins the slot and increments its 2-bit
// saturating S3-FIFO counter, and returns a zero-copy Handle with 0 allocations.
func (c *L1Cache) Get(key BlockKey) (Handle, bool) {
	if c == nil || key.Class > objstore.ClassMetadata {
		return Handle{}, false
	}
	shardIdx := key.Shard()
	s := &c.shards[shardIdx]
	hash := key.Hash()

	if key.Class >= objstore.ClassIndex {
		lane := &s.hot
		cnt := &lane.stats[(key.Class-objstore.ClassIndex)&1]

		lane.mu.RLock()
		tab := lane.table
		if lane.tableCount == 0 || len(tab) == 0 {
			lane.mu.RUnlock()
			if !c.closed.Load() {
				cnt.misses.Add(1)
				cnt.missBytes.Add(int64(key.Length))
			}
			return Handle{}, false
		}
		mask := len(tab) - 1
		idx := int(hash) & mask
		for {
			b := tab[idx]
			if b.hash == 0 {
				lane.mu.RUnlock()
				cnt.misses.Add(1)
				cnt.missBytes.Add(int64(key.Length))
				return Handle{}, false
			}
			if b.hash == hash {
				id := b.id
				p := id >> 6
				slot := id & 63
				meta := &s.metaPages[p][slot]
				if meta.occupied == slotReady && meta.key == key {
					pin := &meta.pinCount
					atomic.AddInt32(pin, 1)
					for {
						f := meta.freq.Load()
						if f >= MaxS3FIFOFreq || meta.freq.CompareAndSwap(f, f+1) {
							break
						}
					}
					off := int(slot) << 16
					end := off + int(meta.dataLen)
					data := s.slabBufs[p][off:end:end]
					lane.mu.RUnlock()

					cnt.hits.Add(1)
					cnt.hitBytes.Add(int64(len(data)))
					return Handle{
						Data:  data,
						pin:   pin,
						token: packPinToken(shardIdx, id),
					}, true
				}
			}
			idx = (idx + 1) & mask
		}
	}

	lane := &s.data
	cnt := &lane.stats[key.Class&1]

	lane.mu.RLock()
	tab := lane.table
	if lane.tableCount == 0 || len(tab) == 0 {
		lane.mu.RUnlock()
		if !c.closed.Load() {
			cnt.misses.Add(1)
			cnt.missBytes.Add(int64(key.Length))
		}
		return Handle{}, false
	}
	mask := len(tab) - 1
	idx := int(hash) & mask
	for {
		b := tab[idx]
		if b.hash == 0 {
			lane.mu.RUnlock()
			cnt.misses.Add(1)
			cnt.missBytes.Add(int64(key.Length))
			return Handle{}, false
		}
		if b.hash == hash {
			id := b.id
			p := id >> 6
			slot := id & 63
			meta := &s.metaPages[p][slot]
			if meta.occupied == slotReady && meta.key == key {
				pin := &meta.pinCount
				atomic.AddInt32(pin, 1)
				for {
					f := meta.freq.Load()
					if f >= MaxS3FIFOFreq || meta.freq.CompareAndSwap(f, f+1) {
						break
					}
				}
				off := int(slot) << 16
				end := off + int(meta.dataLen)
				data := s.slabBufs[p][off:end:end]
				lane.mu.RUnlock()

				cnt.hits.Add(1)
				cnt.hitBytes.Add(int64(len(data)))
				return Handle{
					Data:  data,
					pin:   pin,
					token: packPinToken(shardIdx, id),
				}, true
			}
		}
		idx = (idx + 1) & mask
	}
}

// Admit inserts data for key into L1 and returns a pinned Handle.
//
// Steady-state Data admissions execute exclusively under s.data.mu without
// acquiring s.hot.mu, isolating interactive Hot/Control readers from background
// sequential scan eviction and 256 KiB payload copy traffic.
func (c *L1Cache) Admit(key BlockKey, data []byte, promotedFromGhost bool) (Handle, bool) {
	if len(data) == 0 {
		return Handle{}, false
	}
	if c == nil || key.Class > objstore.ClassMetadata || uint64(len(data)) > math.MaxUint32 || c.closed.Load() {
		return fallbackCopyHandle(data), false
	}
	if key.Length != 0 && int(key.Length) != len(data) {
		return fallbackCopyHandle(data), false
	}
	key.Length = uint32(len(data))

	cls := key.Class & 3
	shardIdx := key.Shard()
	s := &c.shards[shardIdx]
	cnt := s.countersFor(cls)
	if len(data) > SlotSizeForClass(cls) {
		cnt.bypassed.Add(1)
		return fallbackCopyHandle(data), false
	}

	hash := key.Hash()
	if cls >= objstore.ClassIndex {
		return c.admitHot(s, shardIdx, key, hash, cls, data, promotedFromGhost, cnt)
	}
	return c.admitData(s, shardIdx, key, hash, cls, data, promotedFromGhost, cnt)
}

func (c *L1Cache) admitData(
	s *l1Shard,
	shardIdx int,
	key BlockKey,
	hash uint64,
	cls objstore.PriorityClass,
	data []byte,
	promotedFromGhost bool,
	cnt *l1ClassCounters,
) (Handle, bool) {
	lane := &s.data
	lane.mu.Lock()
	if c.closed.Load() {
		lane.mu.Unlock()
		return fallbackCopyHandle(data), false
	}

	if existingID, ok := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); ok {
		h := c.pinExistingLocked(s, shardIdx, existingID)
		lane.mu.Unlock()
		return h, true
	}

	forceMain := promotedFromGhost
	if cls == objstore.ClassTextBlob && !promotedFromGhost {
		if !lane.fifoBlob.ContainsGhost(hash) {
			lane.fifoBlob.RecordGhost(hash)
			lane.mu.Unlock()
			cnt.bypassed.Add(1)
			return fallbackCopyHandle(data), false
		}
		forceMain = true
	}

	// Steady-state Data-lane-only fast path: when all global slab bytes are
	// already allocated, this shard has 0 unassigned frames, and Data does not
	// need to reclaim excess Hot frames, evict and reuse an existing Data frame
	// in place under s.data.mu alone (zero s.hot.mu touches!).
	var (
		id   uint32
		dst  []byte
		ok   bool
		fast bool
	)
	if lane.zombieCount == 0 &&
		s.unassignedFrames.Load() == 0 &&
		c.usedBytes.Load()+SlabBytes > c.maxBytes &&
		!c.dataNeedsLentFrameReclaim() &&
		(lane.slotsCol+lane.slotsBlob) > 0 {
		if victimID, evicted := c.evictOneDataInPlaceLocked(s, cls); evicted {
			p := int(victimID >> 6)
			slot := int(victimID & 63)
			id, dst = s.prepareFillingSlotLocked(p, slot, true, len(data))
			fast = true
		}
	}

	if !fast {
		// Upgrade to canonical two-lane lock order (hot.mu -> data.mu) for slab
		// allocation, unassigned frame formatting, zombie reaping, or rebalancing.
		lane.mu.Unlock()
		s.lockBoth()
		if c.closed.Load() {
			s.unlockBoth()
			return fallbackCopyHandle(data), false
		}
		if existingID, dup := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); dup {
			h := c.pinExistingLocked(s, shardIdx, existingID)
			s.unlockBoth()
			return h, true
		}
		id, dst, ok = c.reserveDataSlotBothLocked(s, shardIdx, cls, len(data))
		if !ok {
			s.unlockBoth()
			cnt.bypassed.Add(1)
			return fallbackCopyHandle(data), false
		}
		if existingID, dup := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); dup {
			c.releasePhysicalSlotBothLocked(s, id)
			h := c.pinExistingLocked(s, shardIdx, existingID)
			s.unlockBoth()
			return h, true
		}
		startInvalidEpoch := lane.invalidEpoch
		s.unlockBoth()

		copy(dst, data)
		return c.publishDataSlot(s, shardIdx, id, dst, key, hash, cls, forceMain, startInvalidEpoch, data, cnt)
	}

	startInvalidEpoch := lane.invalidEpoch
	lane.mu.Unlock()

	copy(dst, data)
	return c.publishDataSlot(s, shardIdx, id, dst, key, hash, cls, forceMain, startInvalidEpoch, data, cnt)
}

func (c *L1Cache) publishDataSlot(
	s *l1Shard,
	shardIdx int,
	id uint32,
	dst []byte,
	key BlockKey,
	hash uint64,
	cls objstore.PriorityClass,
	forceMain bool,
	startInvalidEpoch uint64,
	rawData []byte,
	cnt *l1ClassCounters,
) (Handle, bool) {
	lane := &s.data
	lane.mu.Lock()
	if c.closed.Load() || wasInvalidatedSince(lane.invalidEpoch, &lane.recentInvalid, startInvalidEpoch, key.ObjIDLo, key.ObjIDHi) {
		lane.mu.Unlock()
		s.lockBoth()
		c.releasePhysicalSlotBothLocked(s, id)
		s.unlockBoth()
		cnt.bypassed.Add(1)
		return fallbackCopyHandle(rawData), false
	}
	if existingID, dup := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); dup {
		lane.mu.Unlock()
		s.lockBoth()
		c.releasePhysicalSlotBothLocked(s, id)
		var h Handle
		if ex2, still := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); still {
			h = c.pinExistingLocked(s, shardIdx, ex2)
			s.unlockBoth()
			return h, true
		}
		_ = existingID
		s.unlockBoth()
		cnt.bypassed.Add(1)
		return fallbackCopyHandle(rawData), false
	}

	if lane.tableCount+1 > lane.growAt {
		lane.table, lane.growAt = growBucketTable(lane.table)
	}

	meta := &s.metaPages[id>>6][id&63]
	meta.key = key
	meta.hash = hash
	meta.dataLen = uint32(len(rawData))
	meta.freq.Store(0)
	meta.gen++
	if meta.gen == 0 {
		meta.gen = 1
	}
	meta.occupied = slotReady

	fifo := &lane.fifoBlob
	if cls == objstore.ClassColumnar {
		fifo = &lane.fifoCol
		lane.slotsCol++
	} else {
		lane.slotsBlob++
	}
	meta.queue = AdmitCompact(fifo, id, meta.gen, hash, forceMain, l1ShardInspector{s: s})
	tableInsert(lane.table, &lane.tableCount, hash, id)
	cnt.classBytes.Add(int64(len(rawData)))
	cnt.admitted.Add(1)

	pin := &meta.pinCount
	atomic.AddInt32(pin, -1)
	lane.mu.Unlock()

	return Handle{
		Data:  dst,
		pin:   pin,
		token: packPinToken(shardIdx, id),
	}, true
}

func (c *L1Cache) admitHot(
	s *l1Shard,
	shardIdx int,
	key BlockKey,
	hash uint64,
	cls objstore.PriorityClass,
	data []byte,
	promotedFromGhost bool,
	cnt *l1ClassCounters,
) (Handle, bool) {
	lane := &s.hot
	lane.mu.Lock()
	if c.closed.Load() {
		lane.mu.Unlock()
		return fallbackCopyHandle(data), false
	}

	if existingID, ok := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); ok {
		h := c.pinExistingLocked(s, shardIdx, existingID)
		lane.mu.Unlock()
		return h, true
	}

	var (
		id   uint32
		dst  []byte
		ok   bool
		fast bool
	)
	// Fast path 1: free 64 KiB sub-slot inside an already-formatted Hot frame.
	if lane.zombieCount == 0 {
		if p, slot, found := s.claimExistingHotSubSlotHotLocked(); found {
			id, dst = s.prepareFillingSlotLocked(p, slot, false, len(data))
			fast = true
		} else if s.unassignedFrames.Load() == 0 &&
			c.usedBytes.Load()+SlabBytes > c.maxBytes &&
			!c.hotNeedsLentFrameReclaim() &&
			(lane.slotsMeta+lane.slotsIndex) > 0 {
			// Fast path 2: steady-state Hot S3-FIFO replacement in place under hot.mu alone.
			if victimID, evicted := c.evictOneHotInPlaceLocked(s, cls); evicted {
				p := int(victimID >> 6)
				slot := int(victimID & 63)
				id, dst = s.prepareFillingSlotLocked(p, slot, false, len(data))
				fast = true
			}
		}
	}

	if !fast {
		lane.mu.Unlock()
		s.lockBoth()
		if c.closed.Load() {
			s.unlockBoth()
			return fallbackCopyHandle(data), false
		}
		if existingID, dup := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); dup {
			h := c.pinExistingLocked(s, shardIdx, existingID)
			s.unlockBoth()
			return h, true
		}
		id, dst, ok = c.reserveHotSlotBothLocked(s, shardIdx, cls, len(data))
		if !ok {
			s.unlockBoth()
			cnt.bypassed.Add(1)
			return fallbackCopyHandle(data), false
		}
		if existingID, dup := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); dup {
			c.releasePhysicalSlotBothLocked(s, id)
			h := c.pinExistingLocked(s, shardIdx, existingID)
			s.unlockBoth()
			return h, true
		}
		startInvalidEpoch := lane.invalidEpoch
		s.unlockBoth()

		copy(dst, data)
		return c.publishHotSlot(s, shardIdx, id, dst, key, hash, cls, promotedFromGhost, startInvalidEpoch, data, cnt)
	}

	startInvalidEpoch := lane.invalidEpoch
	lane.mu.Unlock()

	copy(dst, data)
	return c.publishHotSlot(s, shardIdx, id, dst, key, hash, cls, promotedFromGhost, startInvalidEpoch, data, cnt)
}

func (c *L1Cache) publishHotSlot(
	s *l1Shard,
	shardIdx int,
	id uint32,
	dst []byte,
	key BlockKey,
	hash uint64,
	cls objstore.PriorityClass,
	forceMain bool,
	startInvalidEpoch uint64,
	rawData []byte,
	cnt *l1ClassCounters,
) (Handle, bool) {
	lane := &s.hot
	lane.mu.Lock()
	if c.closed.Load() || wasInvalidatedSince(lane.invalidEpoch, &lane.recentInvalid, startInvalidEpoch, key.ObjIDLo, key.ObjIDHi) {
		lane.mu.Unlock()
		s.lockBoth()
		c.releasePhysicalSlotBothLocked(s, id)
		s.unlockBoth()
		cnt.bypassed.Add(1)
		return fallbackCopyHandle(rawData), false
	}
	if _, dup := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); dup {
		lane.mu.Unlock()
		s.lockBoth()
		c.releasePhysicalSlotBothLocked(s, id)
		if ex2, still := tableLookup(lane.table, lane.tableCount, s.metaPages, key, hash); still {
			h := c.pinExistingLocked(s, shardIdx, ex2)
			s.unlockBoth()
			return h, true
		}
		s.unlockBoth()
		cnt.bypassed.Add(1)
		return fallbackCopyHandle(rawData), false
	}

	if lane.tableCount+1 > lane.growAt {
		lane.table, lane.growAt = growBucketTable(lane.table)
	}

	meta := &s.metaPages[id>>6][id&63]
	meta.key = key
	meta.hash = hash
	meta.dataLen = uint32(len(rawData))
	meta.freq.Store(0)
	meta.gen++
	if meta.gen == 0 {
		meta.gen = 1
	}
	meta.occupied = slotReady

	fifo := &lane.fifoIndex
	if cls == objstore.ClassMetadata {
		fifo = &lane.fifoMeta
		lane.slotsMeta++
	} else {
		lane.slotsIndex++
	}
	meta.queue = AdmitCompact(fifo, id, meta.gen, hash, forceMain, l1ShardInspector{s: s})
	tableInsert(lane.table, &lane.tableCount, hash, id)
	cnt.classBytes.Add(int64(len(rawData)))
	cnt.admitted.Add(1)

	pin := &meta.pinCount
	atomic.AddInt32(pin, -1)
	lane.mu.Unlock()

	return Handle{
		Data:  dst,
		pin:   pin,
		token: packPinToken(shardIdx, id),
	}, true
}

func (s *l1Shard) lockBoth() {
	s.hot.mu.Lock()
	s.data.mu.Lock()
}

func (s *l1Shard) unlockBoth() {
	s.data.mu.Unlock()
	s.hot.mu.Unlock()
}

func (c *L1Cache) pinExistingLocked(s *l1Shard, shardIdx int, id uint32) Handle {
	p := id >> 6
	slot := id & 63
	meta := &s.metaPages[p][slot]
	pin := &meta.pinCount
	atomic.AddInt32(pin, 1)
	for {
		f := meta.freq.Load()
		if f >= MaxS3FIFOFreq || meta.freq.CompareAndSwap(f, f+1) {
			break
		}
	}
	off := int(slot) << 16
	end := off + int(meta.dataLen)
	data := s.slabBufs[p][off:end:end]
	return Handle{
		Data:  data,
		pin:   pin,
		token: packPinToken(shardIdx, id),
	}
}

func (c *L1Cache) reserveHotSlotBothLocked(
	s *l1Shard,
	shardIdx int,
	cls objstore.PriorityClass,
	dataLen int,
) (uint32, []byte, bool) {
	if s.hot.zombieCount+s.data.zombieCount > 0 {
		c.reapZombiesBothLocked(s)
	}

	if p, slot, ok := s.claimExistingHotSubSlotHotLocked(); ok {
		id, dst := s.prepareFillingSlotLocked(p, slot, false, dataLen)
		return id, dst, true
	}

	hotFloor, dataBase := c.frameTargets()
	if c.hotFrames.Load() < hotFloor || c.dataFrames.Load() >= dataBase || c.hasFreeGlobalFrame() {
		if p, f, ok := s.claimUnassignedFrameBothLocked(true); ok {
			return c.formatFrameAsHotAndClaimBothLocked(s, p, f, dataLen)
		}
	}

	if s.hasSlabPageSlotBothLocked() && c.tryReserveSlabBytes() {
		buf := make([]byte, SlabBytes)
		p := s.attachSlabBothLocked(buf)
		c.allocatedSlabs.Add(1)
		return c.formatFrameAsHotAndClaimBothLocked(s, p, 0, dataLen)
	}

	if p, f, ok := s.claimUnassignedFrameBothLocked(true); ok {
		return c.formatFrameAsHotAndClaimBothLocked(s, p, f, dataLen)
	}

	if c.hotNeedsLentFrameReclaim() {
		if victimID, ok := c.evictOneDataInPlaceLocked(s, objstore.ClassColumnar); ok {
			// Convert the evicted Data frame (p, victimSlot>>2) into 4 Hot sub-slots.
			p := int(victimID >> 6)
			f := int((victimID & 63) >> 2)
			s.slabDataMask[p] &^= uint16(1) << uint(f)
			if s.dataFrames > 0 {
				s.dataFrames--
			}
			c.dataFrames.Add(-1)
			s.unassignedFrames.Add(1)
			return c.formatFrameAsHotAndClaimBothLocked(s, p, f, dataLen)
		}
		if s.hasSlabPageSlotBothLocked() {
			s.unlockBoth()
			stolenBuf := c.stealSlabForHot(shardIdx)
			s.lockBoth()
			if stolenBuf != nil {
				if c.closed.Load() || !s.hasSlabPageSlotBothLocked() {
					c.releaseSlabBytes(1)
					return 0, nil, false
				}
				p := s.attachSlabBothLocked(stolenBuf)
				c.allocatedSlabs.Add(1)
				return c.formatFrameAsHotAndClaimBothLocked(s, p, 0, dataLen)
			}
		}
	}

	if p, slot, ok := s.claimExistingHotSubSlotHotLocked(); ok {
		id, dst := s.prepareFillingSlotLocked(p, slot, false, dataLen)
		return id, dst, true
	}
	if p, f, ok := s.claimUnassignedFrameBothLocked(true); ok {
		return c.formatFrameAsHotAndClaimBothLocked(s, p, f, dataLen)
	}

	if s.liveSlabs == 0 && s.hasSlabPageSlotBothLocked() {
		s.unlockBoth()
		rebalancedBuf := c.rebalanceAnySlabBuf(shardIdx)
		s.lockBoth()
		if rebalancedBuf != nil {
			if c.closed.Load() || !s.hasSlabPageSlotBothLocked() {
				c.releaseSlabBytes(1)
				return 0, nil, false
			}
			p := s.attachSlabBothLocked(rebalancedBuf)
			c.allocatedSlabs.Add(1)
			return c.formatFrameAsHotAndClaimBothLocked(s, p, 0, dataLen)
		}
	}

	if victimID, ok := c.evictOneHotInPlaceLocked(s, cls); ok {
		id, dst := s.prepareFillingSlotLocked(int(victimID>>6), int(victimID&63), false, dataLen)
		return id, dst, true
	}
	return 0, nil, false
}

func (c *L1Cache) reserveDataSlotBothLocked(
	s *l1Shard,
	shardIdx int,
	cls objstore.PriorityClass,
	dataLen int,
) (uint32, []byte, bool) {
	if s.hot.zombieCount+s.data.zombieCount > 0 {
		c.reapZombiesBothLocked(s)
	}

	if p, f, ok := s.claimUnassignedFrameBothLocked(false); ok {
		return c.claimFrameAsDataBothLocked(s, p, f, dataLen)
	}

	if s.hasSlabPageSlotBothLocked() && c.tryReserveSlabBytes() {
		buf := make([]byte, SlabBytes)
		p := s.attachSlabBothLocked(buf)
		c.allocatedSlabs.Add(1)
		return c.claimFrameAsDataBothLocked(s, p, 0, dataLen)
	}

	if c.dataNeedsLentFrameReclaim() {
		if p, f, ok := c.reclaimOneExcessHotFrameBothLocked(s); ok {
			return c.claimFrameAsDataBothLocked(s, p, f, dataLen)
		}
		if s.hasSlabPageSlotBothLocked() {
			s.unlockBoth()
			stolenBuf := c.stealExcessHotSlabForData(shardIdx)
			s.lockBoth()
			if stolenBuf != nil {
				if c.closed.Load() || !s.hasSlabPageSlotBothLocked() {
					c.releaseSlabBytes(1)
					return 0, nil, false
				}
				p := s.attachSlabBothLocked(stolenBuf)
				c.allocatedSlabs.Add(1)
				return c.claimFrameAsDataBothLocked(s, p, 0, dataLen)
			}
		}
	}

	if p, f, ok := s.claimUnassignedFrameBothLocked(false); ok {
		return c.claimFrameAsDataBothLocked(s, p, f, dataLen)
	}

	if s.dataFrames == 0 && s.hasSlabPageSlotBothLocked() {
		s.unlockBoth()
		rebalancedBuf := c.rebalanceDataSlabBuf(shardIdx)
		s.lockBoth()
		if rebalancedBuf != nil {
			if c.closed.Load() || !s.hasSlabPageSlotBothLocked() {
				c.releaseSlabBytes(1)
				return 0, nil, false
			}
			p := s.attachSlabBothLocked(rebalancedBuf)
			c.allocatedSlabs.Add(1)
			return c.claimFrameAsDataBothLocked(s, p, 0, dataLen)
		}
	}

	if victimID, ok := c.evictOneDataInPlaceLocked(s, cls); ok {
		id, dst := s.prepareFillingSlotLocked(int(victimID>>6), int(victimID&63), true, dataLen)
		return id, dst, true
	}

	if !s.hasSlabPageSlotBothLocked() {
		if p, f, ok := c.reclaimOneExcessHotFrameBothLocked(s); ok {
			return c.claimFrameAsDataBothLocked(s, p, f, dataLen)
		}
	}

	return 0, nil, false
}

func (c *L1Cache) formatFrameAsHotAndClaimBothLocked(s *l1Shard, p, f, dataLen int) (uint32, []byte, bool) {
	fBit := uint16(1) << uint(f)
	s.slabHotMask[p] |= fBit
	s.hotFrames++
	s.unassignedFrames.Add(-1)
	c.hotFrames.Add(1)
	baseSlot := f << 2
	s.hot.slabHotFree[p] |= uint64(0xE) << uint(baseSlot)
	s.hot.freeHint = p
	s.refreshHotCapacitiesLocked()
	id, dst := s.prepareFillingSlotLocked(p, baseSlot, false, dataLen)
	return id, dst, true
}

func (c *L1Cache) claimFrameAsDataBothLocked(s *l1Shard, p, f, dataLen int) (uint32, []byte, bool) {
	fBit := uint16(1) << uint(f)
	s.slabDataMask[p] |= fBit
	s.dataFrames++
	s.unassignedFrames.Add(-1)
	c.dataFrames.Add(1)
	s.refreshDataCapacitiesLocked()
	id, dst := s.prepareFillingSlotLocked(p, f<<2, true, dataLen)
	return id, dst, true
}

func (s *l1Shard) prepareFillingSlotLocked(p, slot int, isData bool, dataLen int) (uint32, []byte) {
	id := (uint32(p) << 6) | uint32(slot)
	meta := &s.metaPages[p][slot]
	meta.occupied = slotFilling
	meta.queue = QueueNone
	if isData {
		meta.isData = 1
	} else {
		meta.isData = 0
	}
	atomic.StoreInt32(&meta.pinCount, 2)

	off := slot << 16
	end := off + dataLen
	dst := s.slabBufs[p][off:end:end]
	return id, dst
}

func (c *L1Cache) releasePhysicalSlotBothLocked(s *l1Shard, id uint32) {
	p := int(id >> 6)
	slot := int(id & 63)
	meta := &s.metaPages[p][slot]
	wasData := meta.isData != 0
	atomic.StoreInt32(&meta.pinCount, 0)
	meta.occupied = slotEmpty
	meta.queue = QueueNone
	meta.isData = 0
	meta.gen++

	f := slot >> 2
	fBit := uint16(1) << uint(f)
	if wasData {
		if (s.slabDataMask[p] & fBit) != 0 {
			s.slabDataMask[p] &^= fBit
			if s.dataFrames > 0 {
				s.dataFrames--
			}
			s.unassignedFrames.Add(1)
			c.dataFrames.Add(-1)
		}
		return
	}

	s.hot.slabHotFree[p] |= uint64(1) << uint(slot)
	base := uint(f << 2)
	if ((s.hot.slabHotFree[p] >> base) & 0xF) == 0xF {
		s.hot.slabHotFree[p] &^= uint64(0xF) << base
		if (s.slabHotMask[p] & fBit) != 0 {
			s.slabHotMask[p] &^= fBit
			if s.hotFrames > 0 {
				s.hotFrames--
			}
			s.unassignedFrames.Add(1)
			c.hotFrames.Add(-1)
		}
	}
}

func (s *l1Shard) claimExistingHotSubSlotHotLocked() (p, slot int, ok bool) {
	top := s.allocatedTop
	if top == 0 {
		return 0, 0, false
	}
	hf := s.hot.slabHotFree
	if h := s.hot.freeHint; h >= 0 && h < top && s.slabLive[h] && hf[h] != 0 {
		slot = bits.TrailingZeros64(hf[h])
		hf[h] &^= uint64(1) << uint(slot)
		return h, slot, true
	}
	for i := range top {
		if s.slabLive[i] && hf[i] != 0 {
			slot = bits.TrailingZeros64(hf[i])
			hf[i] &^= uint64(1) << uint(slot)
			s.hot.freeHint = i
			return i, slot, true
		}
	}
	return 0, 0, false
}

func (s *l1Shard) claimUnassignedFrameBothLocked(forHot bool) (bestP, frame int, ok bool) {
	top := s.allocatedTop
	if top == 0 {
		return 0, 0, false
	}
	for pass := range 3 {
		for i := range top {
			if !s.slabLive[i] {
				continue
			}
			hm := s.slabHotMask[i]
			dm := s.slabDataMask[i]
			freeFrames := allFramesMask &^ (hm | dm)
			if freeFrames == 0 {
				continue
			}
			match := false
			switch pass {
			case 0:
				if forHot {
					match = hm != 0 && dm == 0
				} else {
					match = dm != 0 && hm == 0
				}
			case 1:
				match = hm == 0 && dm == 0
			default:
				match = true
			}
			if match {
				return i, bits.TrailingZeros16(freeFrames), true
			}
		}
	}
	return 0, 0, false
}

// evictOneHotInPlaceLocked evicts one unpinned Hot slot via S3-FIFO under
// s.hot.mu, leaving its Hot frame formatted so the caller reuses the exact
// 64 KiB slot in place without needing s.data.mu.
func (c *L1Cache) evictOneHotInPlaceLocked(s *l1Shard, incoming objstore.PriorityClass) (uint32, bool) {
	lane := &s.hot
	insp := l1ShardInspector{s: s}
	hotSlots := max(1, lane.slotsMeta+lane.slotsIndex)
	hotPct := max(1, c.metaPct+c.indexPct)
	extSharePerShard := (c.externalBytes.Load() / NumShards) / MetaSlotBytes
	metaTarget := max(0, (hotSlots*c.metaPct)/hotPct-int(extSharePerShard))
	indexTarget := hotSlots - metaTarget

	var primary, secondary *S3FIFO
	if incoming == objstore.ClassMetadata {
		if lane.slotsIndex > indexTarget {
			primary, secondary = &lane.fifoIndex, &lane.fifoMeta
		} else {
			primary, secondary = &lane.fifoMeta, &lane.fifoIndex
		}
	} else {
		if lane.slotsMeta > metaTarget {
			primary, secondary = &lane.fifoMeta, &lane.fifoIndex
		} else {
			primary, secondary = &lane.fifoIndex, &lane.fifoMeta
		}
	}

	victimID, ok := EvictS3FIFO(primary, insp)
	if !ok {
		victimID, ok = EvictS3FIFO(secondary, insp)
		if !ok {
			return 0, false
		}
	}

	meta := &s.metaPages[victimID>>6][victimID&63]
	if meta.occupied == slotReady {
		cls := meta.key.Class & 3
		tableDelete(lane.table, &lane.tableCount, s.metaPages, meta.key, meta.hash, victimID)
		if cls == objstore.ClassMetadata && lane.slotsMeta > 0 {
			lane.slotsMeta--
		} else if lane.slotsIndex > 0 {
			lane.slotsIndex--
		}
		cnt := &lane.stats[(cls-objstore.ClassIndex)&1]
		cnt.classBytes.Add(-int64(meta.dataLen))
		cnt.evicted.Add(1)
	}
	meta.occupied = slotEmpty
	meta.queue = QueueNone
	meta.gen++
	return victimID, true
}

// evictOneDataInPlaceLocked evicts one unpinned Data slot via S3-FIFO under
// s.data.mu, leaving its 256 KiB Data frame formatted in place so steady-state
// Data admissions never touch s.hot.mu.
func (c *L1Cache) evictOneDataInPlaceLocked(s *l1Shard, incoming objstore.PriorityClass) (uint32, bool) {
	lane := &s.data
	insp := l1ShardInspector{s: s}
	dataSlots := max(1, lane.slotsCol+lane.slotsBlob)
	dataPct := max(1, c.colPct+c.blobPct)
	blobTarget := (dataSlots * c.blobPct) / dataPct
	colTarget := dataSlots - blobTarget

	var primary, secondary *S3FIFO
	if incoming == objstore.ClassColumnar {
		if lane.slotsBlob > blobTarget {
			primary, secondary = &lane.fifoBlob, &lane.fifoCol
		} else {
			primary, secondary = &lane.fifoCol, &lane.fifoBlob
		}
	} else {
		if lane.slotsCol > colTarget {
			primary, secondary = &lane.fifoCol, &lane.fifoBlob
		} else {
			primary, secondary = &lane.fifoBlob, &lane.fifoCol
		}
	}

	victimID, ok := EvictS3FIFO(primary, insp)
	if !ok {
		victimID, ok = EvictS3FIFO(secondary, insp)
		if !ok {
			return 0, false
		}
	}

	meta := &s.metaPages[victimID>>6][victimID&63]
	if meta.occupied == slotReady {
		cls := meta.key.Class & 3
		tableDelete(lane.table, &lane.tableCount, s.metaPages, meta.key, meta.hash, victimID)
		if cls == objstore.ClassColumnar && lane.slotsCol > 0 {
			lane.slotsCol--
		} else if lane.slotsBlob > 0 {
			lane.slotsBlob--
		}
		cnt := &lane.stats[cls&1]
		cnt.classBytes.Add(-int64(meta.dataLen))
		cnt.evicted.Add(1)
	}
	meta.occupied = slotEmpty
	meta.queue = QueueNone
	meta.gen++
	return victimID, true
}

func (c *L1Cache) reclaimOneExcessHotFrameBothLocked(s *l1Shard) (bestP, bestF int, ok bool) {
	for p := range s.allocatedTop {
		if !s.slabLive[p] || s.slabHotMask[p] == 0 {
			continue
		}
		hm := s.slabHotMask[p]
		page := s.metaPages[p]
		for hm != 0 {
			f := bits.TrailingZeros16(hm)
			hm &^= uint16(1) << uint(f)
			base := f << 2
			pinned := false
			for sub := range hotSlotsPerFrame {
				m := &page[base+sub]
				if m.occupied == slotFilling || atomic.LoadInt32(&m.pinCount) > 0 {
					pinned = true
					break
				}
			}
			if !pinned {
				c.evictFrameSlotsBothLocked(s, p, f, true)
				return p, f, true
			}
		}
	}
	return 0, 0, false
}

func (c *L1Cache) evictFrameSlotsBothLocked(s *l1Shard, p, f int, recordSmallGhost bool) {
	fBit := uint16(1) << uint(f)
	page := s.metaPages[p]
	base := f << 2

	if (s.slabDataMask[p] & fBit) != 0 {
		c.evictSingleMetaSlotBothLocked(s, p, base, &page[base], recordSmallGhost)
		s.slabDataMask[p] &^= fBit
		if s.dataFrames > 0 {
			s.dataFrames--
		}
		s.unassignedFrames.Add(1)
		c.dataFrames.Add(-1)
		return
	}

	if (s.slabHotMask[p] & fBit) != 0 {
		for sub := range hotSlotsPerFrame {
			slot := base + sub
			c.evictSingleMetaSlotBothLocked(s, p, slot, &page[slot], recordSmallGhost)
		}
		s.hot.slabHotFree[p] &^= uint64(0xF) << uint(base)
		s.slabHotMask[p] &^= fBit
		if s.hotFrames > 0 {
			s.hotFrames--
		}
		s.unassignedFrames.Add(1)
		c.hotFrames.Add(-1)
	}
}

func (c *L1Cache) evictSingleMetaSlotBothLocked(
	s *l1Shard,
	p, slot int,
	meta *l1SlotMeta,
	recordSmallGhost bool,
) {
	switch meta.occupied {
	case slotReady:
		cls := meta.key.Class & 3
		id := (uint32(p) << 6) | uint32(slot)
		if cls >= objstore.ClassIndex {
			tableDelete(s.hot.table, &s.hot.tableCount, s.metaPages, meta.key, meta.hash, id)
			fifo := &s.hot.fifoIndex
			if cls == objstore.ClassMetadata {
				fifo = &s.hot.fifoMeta
				if s.hot.slotsMeta > 0 {
					s.hot.slotsMeta--
				}
			} else if s.hot.slotsIndex > 0 {
				s.hot.slotsIndex--
			}
			fifo.Unlink(meta.queue)
			if recordSmallGhost && meta.queue == QueueSmall && meta.freq.Load() == 0 {
				fifo.RecordGhost(meta.hash)
			}
		} else {
			tableDelete(s.data.table, &s.data.tableCount, s.metaPages, meta.key, meta.hash, id)
			fifo := &s.data.fifoBlob
			if cls == objstore.ClassColumnar {
				fifo = &s.data.fifoCol
				if s.data.slotsCol > 0 {
					s.data.slotsCol--
				}
			} else if s.data.slotsBlob > 0 {
				s.data.slotsBlob--
			}
			fifo.Unlink(meta.queue)
			if recordSmallGhost && meta.queue == QueueSmall && meta.freq.Load() == 0 {
				fifo.RecordGhost(meta.hash)
			}
		}
		cnt := s.countersFor(cls)
		cnt.classBytes.Add(-int64(meta.dataLen))
		cnt.evicted.Add(1)
	case slotZombie:
		if meta.isData != 0 {
			if s.data.zombieCount > 0 {
				s.data.zombieCount--
			}
		} else if s.hot.zombieCount > 0 {
			s.hot.zombieCount--
		}
	}
	meta.occupied = slotEmpty
	meta.queue = QueueNone
	meta.isData = 0
	meta.gen++
}

func (c *L1Cache) evictEntireSlabBothLocked(s *l1Shard, p int, recordSmallGhost bool) {
	for f := range framesPerSlab {
		fBit := uint16(1) << uint(f)
		if ((s.slabHotMask[p] | s.slabDataMask[p]) & fBit) != 0 {
			c.evictFrameSlotsBothLocked(s, p, f, recordSmallGhost)
		}
	}
	s.hot.slabHotFree[p] = 0
}

func (s *l1Shard) hasSlabPageSlotBothLocked() bool {
	return len(s.emptySlabIDs) > 0 || s.allocatedTop < len(s.metaPages)
}

func (s *l1Shard) attachSlabBothLocked(buf []byte) int {
	var p int
	if n := len(s.emptySlabIDs); n > 0 {
		p = int(s.emptySlabIDs[n-1])
		s.emptySlabIDs = s.emptySlabIDs[:n-1]
	} else {
		p = s.allocatedTop
		s.allocatedTop++
		if s.metaPages[p] == nil {
			page := new([MetaSlotsPerSlab]l1SlotMeta)
			s.atomicPages[p].Store(page)
			s.metaPages[p] = page
		}
	}
	s.slabBufs[p] = buf
	s.slabLive[p] = true
	s.slabHotMask[p] = 0
	s.slabDataMask[p] = 0
	s.hot.slabHotFree[p] = 0
	s.liveSlabs++
	s.unassignedFrames.Add(framesPerSlab)
	return p
}

func (s *l1Shard) detachSlabBothLocked(p int) []byte {
	remUnassigned := framesPerSlab - bits.OnesCount16(s.slabHotMask[p]|s.slabDataMask[p])
	if remUnassigned > 0 {
		s.unassignedFrames.Add(-int32(remUnassigned))
	}
	buf := s.slabBufs[p]
	s.slabBufs[p] = nil
	s.slabLive[p] = false
	s.slabHotMask[p] = 0
	s.slabDataMask[p] = 0
	s.hot.slabHotFree[p] = 0
	s.emptySlabIDs = append(s.emptySlabIDs, uint16(p))
	if s.liveSlabs > 0 {
		s.liveSlabs--
	}
	s.refreshHotCapacitiesLocked()
	s.refreshDataCapacitiesLocked()
	return buf
}

func (c *L1Cache) reapZombiesBothLocked(s *l1Shard) {
	for p := range s.allocatedTop {
		if s.hot.zombieCount+s.data.zombieCount == 0 {
			return
		}
		if !s.slabLive[p] {
			continue
		}
		page := s.metaPages[p]
		for slot := range MetaSlotsPerSlab {
			meta := &page[slot]
			if meta.occupied == slotZombie && atomic.LoadInt32(&meta.pinCount) <= 0 {
				wasData := meta.isData != 0
				id := (uint32(p) << 6) | uint32(slot)
				c.releasePhysicalSlotBothLocked(s, id)
				if wasData {
					if s.data.zombieCount > 0 {
						s.data.zombieCount--
					}
				} else if s.hot.zombieCount > 0 {
					s.hot.zombieCount--
				}
			}
		}
	}
}

func (s *l1Shard) refreshHotCapacitiesLocked() {
	hotSlots := max(8, s.hotFrames*hotSlotsPerFrame)
	metaPct := s.metaPct
	indexPct := s.indexPct
	if metaPct+indexPct <= 0 {
		metaPct = DefaultMetadataFloorPct
		indexPct = DefaultIndexFloorPct
	}
	hotPct := max(1, metaPct+indexPct)
	s.hot.fifoMeta.SetCapacity(max(4, (hotSlots*metaPct)/hotPct))
	s.hot.fifoIndex.SetCapacity(max(8, (hotSlots*indexPct)/hotPct))
}

func (s *l1Shard) refreshDataCapacitiesLocked() {
	dataSlots := max(8, s.dataFrames)
	s.data.fifoCol.SetCapacity(dataSlots)
	s.data.fifoBlob.SetCapacity(max(8, dataSlots/4))
}

func tableLookup(
	tab []l1Bucket,
	count int,
	pages []*[MetaSlotsPerSlab]l1SlotMeta,
	key BlockKey,
	hash uint64,
) (uint32, bool) {
	if count == 0 || len(tab) == 0 {
		return 0, false
	}
	mask := len(tab) - 1
	idx := int(hash) & mask
	for {
		b := tab[idx]
		if b.hash == 0 {
			return 0, false
		}
		if b.hash == hash {
			meta := &pages[b.id>>6][b.id&63]
			if meta.occupied == slotReady && meta.key == key {
				return b.id, true
			}
		}
		idx = (idx + 1) & mask
	}
}

func tableInsert(tab []l1Bucket, count *int, hash uint64, id uint32) {
	mask := len(tab) - 1
	idx := int(hash) & mask
	for tab[idx].hash != 0 {
		idx = (idx + 1) & mask
	}
	tab[idx] = l1Bucket{hash: hash, id: id}
	*count++
}

func tableDelete(
	tab []l1Bucket,
	count *int,
	pages []*[MetaSlotsPerSlab]l1SlotMeta,
	key BlockKey,
	hash uint64,
	id uint32,
) {
	if *count == 0 || len(tab) == 0 {
		return
	}
	mask := len(tab) - 1
	idx := int(hash) & mask
	for {
		b := tab[idx]
		if b.hash == 0 {
			return
		}
		if b.id == id || (b.hash == hash && pages[b.id>>6][b.id&63].key == key) {
			j := idx
			for {
				j = (j + 1) & mask
				nb := tab[j]
				if nb.hash == 0 {
					break
				}
				k := int(nb.hash) & mask
				if ((j - k) & mask) >= ((j - idx) & mask) {
					tab[idx] = nb
					idx = j
				}
			}
			tab[idx] = l1Bucket{}
			*count--
			return
		}
		idx = (idx + 1) & mask
	}
}

func growBucketTable(old []l1Bucket) ([]l1Bucket, int) {
	newCap := nextPow2(max(32, len(old)*2))
	next := make([]l1Bucket, newCap)
	mask := newCap - 1
	for _, b := range old {
		if b.hash == 0 {
			continue
		}
		idx := int(b.hash) & mask
		for next[idx].hash != 0 {
			idx = (idx + 1) & mask
		}
		next[idx] = b
	}
	return next, (newCap * maxLoadFactorNum) / maxLoadFactorDen
}

func recordInvalidation(epoch *uint64, ring *[invalidRingSize]invalidRecord, objIDLo, objIDHi uint64) {
	*epoch++
	slot := int((*epoch - 1) & (invalidRingSize - 1))
	ring[slot] = invalidRecord{
		epoch:   *epoch,
		objIDLo: objIDLo,
		objIDHi: objIDHi,
	}
}

func wasInvalidatedSince(
	curEpoch uint64,
	ring *[invalidRingSize]invalidRecord,
	startEpoch, objIDLo, objIDHi uint64,
) bool {
	if curEpoch == startEpoch {
		return false
	}
	if curEpoch-startEpoch > invalidRingSize {
		return true
	}
	for _, rec := range ring {
		if rec.epoch > startEpoch && rec.objIDLo == objIDLo && rec.objIDHi == objIDHi {
			return true
		}
	}
	return false
}

func (c *L1Cache) frameTargets() (hotFloorFrames, dataBaseFrames int64) {
	ext := c.externalBytes.Load()
	availFrames := max(0, (c.maxBytes-ext)/frameBytes)
	totalFrames := c.maxBytes / frameBytes
	rawHotFloor := (totalFrames*int64(c.metaPct+c.indexPct) + 99) / 100
	extFrames := (ext + frameBytes - 1) / frameBytes
	hotFloorFrames = min(availFrames, max(0, rawHotFloor-extFrames))
	dataBaseFrames = max(0, availFrames-hotFloorFrames)
	return hotFloorFrames, dataBaseFrames
}

func (c *L1Cache) hasFreeGlobalFrame() bool {
	allocFrames := c.allocatedSlabs.Load() * framesPerSlab
	return c.hotFrames.Load()+c.dataFrames.Load() < allocFrames
}

func (c *L1Cache) hotNeedsLentFrameReclaim() bool {
	hotFloor, _ := c.frameTargets()
	return c.hotFrames.Load() < hotFloor
}

func (c *L1Cache) dataNeedsLentFrameReclaim() bool {
	hotFloor, dataBase := c.frameTargets()
	return c.dataFrames.Load() < dataBase && c.hotFrames.Load() > hotFloor
}

func (c *L1Cache) stealSlabForHot(skipShard int) []byte {
	start := int(c.evictCursor.Add(1) & shardMask)
	for _, minSlabs := range [2]int{2, 1} {
		for _, pass := range [2]uint8{evictPassPureData, evictPassMixedData} {
			for step := range NumShards {
				if !c.hotNeedsLentFrameReclaim() {
					return nil
				}
				idx := (start + step) & shardMask
				if idx == skipShard {
					continue
				}
				other := &c.shards[idx]
				other.lockBoth()
				if !c.hotNeedsLentFrameReclaim() {
					other.unlockBoth()
					return nil
				}
				if other.liveSlabs >= minSlabs {
					if p, found := c.findBestUnpinnedSlabForPassBothLocked(other, pass, math.MaxInt); found {
						c.evictEntireSlabBothLocked(other, p, true)
						buf := other.detachSlabBothLocked(p)
						c.allocatedSlabs.Add(-1)
						other.unlockBoth()
						return buf
					}
				}
				other.unlockBoth()
			}
		}
	}
	return nil
}

func (c *L1Cache) stealExcessHotSlabForData(skipShard int) []byte {
	start := int(c.evictCursor.Add(1) & shardMask)
	for step := range NumShards {
		hotFloor, dataBase := c.frameTargets()
		if c.dataFrames.Load() >= dataBase || c.hotFrames.Load()-framesPerSlab < hotFloor {
			return nil
		}
		idx := (start + step) & shardMask
		if idx == skipShard {
			continue
		}
		other := &c.shards[idx]
		other.lockBoth()
		if c.dataFrames.Load() >= dataBase || c.hotFrames.Load()-framesPerSlab < hotFloor {
			other.unlockBoth()
			return nil
		}
		if p, found := c.findBestUnpinnedSlabForPassBothLocked(other, evictPassHot, math.MaxInt); found {
			c.evictEntireSlabBothLocked(other, p, true)
			buf := other.detachSlabBothLocked(p)
			c.allocatedSlabs.Add(-1)
			other.unlockBoth()
			return buf
		}
		other.unlockBoth()
	}
	return nil
}

func (c *L1Cache) rebalanceDataSlabBuf(skipShard int) []byte {
	start := int(c.evictCursor.Add(1) & shardMask)
	for _, minSlabs := range [2]int{2, 1} {
		for step := range NumShards {
			idx := (start + step) & shardMask
			if idx == skipShard {
				continue
			}
			other := &c.shards[idx]
			other.lockBoth()
			if other.liveSlabs >= minSlabs && other.dataFrames > 0 {
				if p, found := c.findBestUnpinnedSlabForPassBothLocked(other, evictPassPureData, math.MaxInt); found {
					c.evictEntireSlabBothLocked(other, p, true)
					buf := other.detachSlabBothLocked(p)
					c.allocatedSlabs.Add(-1)
					other.unlockBoth()
					return buf
				}
			}
			other.unlockBoth()
		}
	}
	return nil
}

func (c *L1Cache) rebalanceAnySlabBuf(skipShard int) []byte {
	start := int(c.evictCursor.Add(1) & shardMask)
	for _, minSlabs := range [2]int{2, 1} {
		for _, pass := range [3]uint8{evictPassPureData, evictPassMixedData, evictPassHot} {
			for step := range NumShards {
				idx := (start + step) & shardMask
				if idx == skipShard {
					continue
				}
				other := &c.shards[idx]
				other.lockBoth()
				if other.liveSlabs >= minSlabs {
					if p, found := c.findBestUnpinnedSlabForPassBothLocked(other, pass, math.MaxInt); found {
						c.evictEntireSlabBothLocked(other, p, true)
						buf := other.detachSlabBothLocked(p)
						c.allocatedSlabs.Add(-1)
						other.unlockBoth()
						return buf
					}
				}
				other.unlockBoth()
			}
		}
	}
	return nil
}

func (c *L1Cache) tryReserveSlabBytes() bool {
	for {
		cur := c.usedBytes.Load()
		if cur+SlabBytes > c.maxBytes {
			return false
		}
		if c.usedBytes.CompareAndSwap(cur, cur+SlabBytes) {
			break
		}
	}
	if c.pool != nil && !c.pool.TryReserve(SlabBytes) {
		c.usedBytes.Add(-SlabBytes)
		return false
	}
	return true
}

func (c *L1Cache) releaseSlabBytes(nSlabs int64) {
	if nSlabs <= 0 {
		return
	}
	bytes := nSlabs * SlabBytes
	c.usedBytes.Add(-bytes)
	if c.pool != nil {
		c.pool.Release(bytes)
	}
}

// Contains reports whether key is currently resident in L1 without pinning it
// or perturbing its S3-FIFO frequency counter (used by PrefetchRanges).
func (c *L1Cache) Contains(key BlockKey) bool {
	if c == nil || key.Class > objstore.ClassMetadata || c.closed.Load() {
		return false
	}
	s := &c.shards[key.Shard()]
	hash := key.Hash()
	if key.Class >= objstore.ClassIndex {
		s.hot.mu.RLock()
		_, ok := tableLookup(s.hot.table, s.hot.tableCount, s.metaPages, key, hash)
		s.hot.mu.RUnlock()
		return ok
	}
	s.data.mu.RLock()
	_, ok := tableLookup(s.data.table, s.data.tableCount, s.metaPages, key, hash)
	s.data.mu.RUnlock()
	return ok
}

// Delete removes a single BlockKey from L1 if present. Any active pin remains
// zombie-protected until its Handle is released.
func (c *L1Cache) Delete(key BlockKey) {
	if c == nil || key.Class > objstore.ClassMetadata || c.closed.Load() {
		return
	}
	s := &c.shards[key.Shard()]
	hash := key.Hash()
	s.lockBoth()
	defer s.unlockBoth()

	cls := key.Class & 3
	var (
		id uint32
		ok bool
	)
	if cls >= objstore.ClassIndex {
		id, ok = tableLookup(s.hot.table, s.hot.tableCount, s.metaPages, key, hash)
	} else {
		id, ok = tableLookup(s.data.table, s.data.tableCount, s.metaPages, key, hash)
	}
	if !ok {
		return
	}
	meta := &s.metaPages[id>>6][id&63]
	if cls >= objstore.ClassIndex {
		tableDelete(s.hot.table, &s.hot.tableCount, s.metaPages, meta.key, meta.hash, id)
		if cls == objstore.ClassMetadata {
			s.hot.fifoMeta.Unlink(meta.queue)
			if s.hot.slotsMeta > 0 {
				s.hot.slotsMeta--
			}
		} else {
			s.hot.fifoIndex.Unlink(meta.queue)
			if s.hot.slotsIndex > 0 {
				s.hot.slotsIndex--
			}
		}
	} else {
		tableDelete(s.data.table, &s.data.tableCount, s.metaPages, meta.key, meta.hash, id)
		if cls == objstore.ClassColumnar {
			s.data.fifoCol.Unlink(meta.queue)
			if s.data.slotsCol > 0 {
				s.data.slotsCol--
			}
		} else {
			s.data.fifoBlob.Unlink(meta.queue)
			if s.data.slotsBlob > 0 {
				s.data.slotsBlob--
			}
		}
	}
	s.countersFor(cls).classBytes.Add(-int64(meta.dataLen))
	meta.queue = QueueNone
	meta.gen++
	if atomic.LoadInt32(&meta.pinCount) > 0 {
		meta.occupied = slotZombie
		if meta.isData != 0 {
			s.data.zombieCount++
		} else {
			s.hot.zombieCount++
		}
	} else {
		c.releasePhysicalSlotBothLocked(s, id)
	}
}

// InvalidateObject removes every cached block belonging to (objIDLo, objIDHi)
// across all 64 shards. Any block currently pinned by an active reader remains
// pin-protected against overwrite until its Handle is released.
func (c *L1Cache) InvalidateObject(objIDLo, objIDHi uint64) {
	if c == nil || c.closed.Load() {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.lockBoth()
		recordInvalidation(&s.hot.invalidEpoch, &s.hot.recentInvalid, objIDLo, objIDHi)
		recordInvalidation(&s.data.invalidEpoch, &s.data.recentInvalid, objIDLo, objIDHi)
		if s.hot.tableCount+s.data.tableCount == 0 {
			s.unlockBoth()
			continue
		}
		for p := range s.allocatedTop {
			if !s.slabLive[p] {
				continue
			}
			page := s.metaPages[p]
			for slot := range MetaSlotsPerSlab {
				meta := &page[slot]
				if meta.occupied != slotReady || meta.key.ObjIDLo != objIDLo || meta.key.ObjIDHi != objIDHi {
					continue
				}
				cls := meta.key.Class & 3
				id := (uint32(p) << 6) | uint32(slot)
				if cls >= objstore.ClassIndex {
					tableDelete(s.hot.table, &s.hot.tableCount, s.metaPages, meta.key, meta.hash, id)
					if cls == objstore.ClassMetadata {
						s.hot.fifoMeta.Unlink(meta.queue)
						if s.hot.slotsMeta > 0 {
							s.hot.slotsMeta--
						}
					} else {
						s.hot.fifoIndex.Unlink(meta.queue)
						if s.hot.slotsIndex > 0 {
							s.hot.slotsIndex--
						}
					}
				} else {
					tableDelete(s.data.table, &s.data.tableCount, s.metaPages, meta.key, meta.hash, id)
					if cls == objstore.ClassColumnar {
						s.data.fifoCol.Unlink(meta.queue)
						if s.data.slotsCol > 0 {
							s.data.slotsCol--
						}
					} else {
						s.data.fifoBlob.Unlink(meta.queue)
						if s.data.slotsBlob > 0 {
							s.data.slotsBlob--
						}
					}
				}
				s.countersFor(cls).classBytes.Add(-int64(meta.dataLen))
				meta.queue = QueueNone
				meta.gen++
				if atomic.LoadInt32(&meta.pinCount) > 0 {
					meta.occupied = slotZombie
					if meta.isData != 0 {
						s.data.zombieCount++
					} else {
						s.hot.zombieCount++
					}
				} else {
					c.releasePhysicalSlotBothLocked(s, id)
				}
			}
		}
		s.unlockBoth()
	}
}

// ChargeExternal accounts external volatile metadata (such as detached LXPT v1
// block directories, Part.Misses tables, and negative manifest probes) against
// L1's ClassMetadata floor budget and any linked mem.BytePool.
func (c *L1Cache) ChargeExternal(bytes int64) bool {
	if bytes <= 0 {
		return true
	}
	if c == nil {
		return true
	}
	if c.closed.Load() {
		return false
	}

	metaCap := c.metaFloorBytes
	if metaCap <= 0 {
		return false
	}

	for {
		ext := c.externalBytes.Load()
		if bytes > metaCap-ext {
			return false
		}
		if c.externalBytes.CompareAndSwap(ext, ext+bytes) {
			break
		}
	}

	for attempt := range 2 {
		cur := c.usedBytes.Load()
		if bytes <= c.maxBytes-cur {
			if c.usedBytes.CompareAndSwap(cur, cur+bytes) {
				if c.pool != nil && !c.pool.TryReserve(bytes) {
					c.usedBytes.Add(-bytes)
					if attempt == 0 && c.evictSlabsInternal(SlabBytes, false) > 0 {
						continue
					}
					c.externalBytes.Add(-bytes)
					return false
				}
				return true
			}
			continue
		}
		deficit := bytes - (c.maxBytes - cur)
		if attempt == 0 && c.evictSlabsInternal(deficit, false) > 0 {
			continue
		}
		c.externalBytes.Add(-bytes)
		return false
	}

	c.externalBytes.Add(-bytes)
	return false
}

// ReleaseExternal returns bytes previously reserved via ChargeExternal.
func (c *L1Cache) ReleaseExternal(bytes int64) {
	if c == nil || bytes <= 0 {
		return
	}
	var actual int64
	for {
		cur := c.externalBytes.Load()
		if cur <= 0 {
			return
		}
		actual = min(bytes, cur)
		if c.externalBytes.CompareAndSwap(cur, cur-actual) {
			break
		}
	}
	c.usedBytes.Add(-actual)
	if c.pool != nil {
		c.pool.Release(actual)
	}
}

// Evict reclaims unpinned 4 MiB slabs under memory pressure, shedding Data Pool
// slabs first (Small/low-frequency slabs before Main slabs) before touching
// Hot/Control slabs, and returns the exact number of bytes freed (>= 0).
func (c *L1Cache) Evict(targetBytes int64) int64 {
	return c.evictSlabsInternal(targetBytes, true)
}

// EvictBytes implements mem.Evictor by delegating to Evict.
func (c *L1Cache) EvictBytes(target int64) int64 {
	return c.Evict(target)
}

func (c *L1Cache) evictSlabsInternal(targetBytes int64, respectPoolFloor bool) int64 {
	if c == nil || targetBytes <= 0 || c.closed.Load() {
		return 0
	}
	wantSlabs := (targetBytes + SlabBytes - 1) / SlabBytes
	var freedSlabs int64

	for _, pass := range [3]uint8{evictPassPureData, evictPassMixedData, evictPassHot} {
		for freedSlabs < wantSlabs {
			if respectPoolFloor && c.pool != nil {
				if floor := c.pool.Floor(); floor > 0 && c.pool.Used()-SlabBytes < floor {
					break
				}
			}
			if !c.shedOneSlabForPass(pass) {
				break
			}
			freedSlabs++
		}
	}

	freedBytes := freedSlabs * SlabBytes
	if freedBytes > 0 {
		c.pressureEvicted.Add(freedBytes)
	}
	return freedBytes
}

func (c *L1Cache) shedOneSlabForPass(pass uint8) bool {
	if c.allocatedSlabs.Load() <= 0 {
		return false
	}
	start := int(c.evictCursor.Add(1) & shardMask)
	maxScores := [2]int{MetaSlotsPerSlab, math.MaxInt}
	for _, scoreCeiling := range maxScores {
		for step := range NumShards {
			idx := (start + step) & shardMask
			s := &c.shards[idx]
			s.lockBoth()
			if s.liveSlabs == 0 {
				s.unlockBoth()
				continue
			}
			p, found := c.findBestUnpinnedSlabForPassBothLocked(s, pass, scoreCeiling)
			if !found {
				s.unlockBoth()
				continue
			}
			c.evictEntireSlabBothLocked(s, p, true)
			_ = s.detachSlabBothLocked(p)
			c.allocatedSlabs.Add(-1)
			s.unlockBoth()

			c.releaseSlabBytes(1)
			return true
		}
	}
	return false
}

func (c *L1Cache) findBestUnpinnedSlabForPassBothLocked(
	s *l1Shard,
	pass uint8,
	scoreCeiling int,
) (int, bool) {
	if s.hot.zombieCount+s.data.zombieCount > 0 {
		c.reapZombiesBothLocked(s)
	}
	bestScore := math.MaxInt
	bestP := -1

	for p := range s.allocatedTop {
		if !s.slabLive[p] {
			continue
		}
		hm := s.slabHotMask[p]
		dm := s.slabDataMask[p]
		switch pass {
		case evictPassPureData:
			if hm != 0 {
				continue
			}
		case evictPassMixedData:
			if dm == 0 || hm == 0 {
				continue
			}
		case evictPassHot:
			if hm == 0 {
				continue
			}
		}

		if hm == 0 && dm == 0 {
			return p, true
		}

		pinned := false
		score := 0
		page := s.metaPages[p]
		for slot := range MetaSlotsPerSlab {
			meta := &page[slot]
			if meta.occupied == slotEmpty {
				continue
			}
			if meta.occupied == slotFilling || atomic.LoadInt32(&meta.pinCount) > 0 {
				pinned = true
				break
			}
			if meta.occupied == slotReady {
				w := 1 + int(meta.freq.Load())*2
				if meta.queue == QueueMain {
					w += 8
				}
				if meta.key.Class == objstore.ClassMetadata {
					w += 16
				}
				score += w
			}
		}
		if !pinned && score <= scoreCeiling && score < bestScore {
			bestScore = score
			bestP = p
			if score == 0 {
				return p, true
			}
		}
	}
	return bestP, bestP >= 0
}

// Stats returns an atomic point-in-time snapshot of L1 cache occupancy,
// priority floors, and hit/miss/eviction counters.
func (c *L1Cache) Stats() L1Stats {
	if c == nil {
		return L1Stats{}
	}
	allocSlabs := c.allocatedSlabs.Load()
	extBytes := c.externalBytes.Load()
	st := L1Stats{
		MaxBytes:              c.maxBytes,
		UsedBytes:             c.usedBytes.Load(),
		SlabBytes:             allocSlabs * SlabBytes,
		ExternalMetadataBytes: extBytes,
		PressureEvictedBytes:  c.pressureEvicted.Load(),
		ClassFloorBytes:       c.classFloorBytes,
	}

	for i := range c.shards {
		s := &c.shards[i]
		for cls := range numPriorityClasses {
			cnt := s.countersFor(objstore.PriorityClass(cls))
			st.ClassBytes[cls] += cnt.classBytes.Load()
			st.Hits[cls] += cnt.hits.Load()
			st.HitBytes[cls] += cnt.hitBytes.Load()
			st.Misses[cls] += cnt.misses.Load()
			st.MissBytes[cls] += cnt.missBytes.Load()
			st.Admitted[cls] += cnt.admitted.Load()
			st.Bypassed[cls] += cnt.bypassed.Load()
			st.Evicted[cls] += cnt.evicted.Load()
		}

		s.hot.mu.RLock()
		s.data.mu.RLock()
		st.ResidentBlocks += int64(s.hot.tableCount + s.data.tableCount)
		for p := range s.allocatedTop {
			if !s.slabLive[p] {
				continue
			}
			if s.slabHotMask[p] != 0 {
				st.HotSlabs++
			} else {
				st.DataSlabs++
			}
			page := s.metaPages[p]
			for slot := range MetaSlotsPerSlab {
				if atomic.LoadInt32(&page[slot].pinCount) > 0 {
					st.PinnedBlocks++
				}
			}
		}
		s.data.mu.RUnlock()
		s.hot.mu.RUnlock()
	}

	st.ClassBytes[objstore.ClassMetadata] += extBytes
	return st
}

// MetricsSnapshot reads an atomic point-in-time snapshot of L1 occupancy,
// floor capacities, byte hits/misses, and singleflight deduplication counters
// without acquiring shard locks or scanning slot pages (#409).
func (c *L1Cache) MetricsSnapshot() L1MetricsSnapshot {
	if c == nil {
		return L1MetricsSnapshot{}
	}
	snap := L1MetricsSnapshot{
		ClassCapacityBytes: c.classFloorBytes,
	}
	for cls := range numPriorityClasses {
		snap.SingleflightDeduped[cls] = c.singleflightDeduped[cls].Load()
	}
	for i := range c.shards {
		s := &c.shards[i]
		for cls := range numPriorityClasses {
			cnt := s.countersFor(objstore.PriorityClass(cls))
			snap.ClassBytes[cls] += cnt.classBytes.Load()
			snap.HitBytes[cls] += cnt.hitBytes.Load()
			snap.MissBytes[cls] += cnt.missBytes.Load()
		}
	}
	snap.ClassBytes[objstore.ClassMetadata] += c.externalBytes.Load()
	return snap
}

// Close releases all 4 MiB slabs, clears all shard tables, unregisters c from
// any linked mem.BytePool, and returns all reserved bytes to the pool.
func (c *L1Cache) Close() error {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.pool != nil && c.pool.Evictor() == c {
		c.pool.SetEvictor(nil)
	}

	var freedSlabs int64
	for i := range c.shards {
		s := &c.shards[i]
		s.lockBoth()
		for p := range s.allocatedTop {
			if s.slabLive[p] {
				s.slabBufs[p] = nil
				s.slabLive[p] = false
				s.slabHotMask[p] = 0
				s.slabDataMask[p] = 0
				s.hot.slabHotFree[p] = 0
				freedSlabs++
			}
		}
		s.liveSlabs = 0
		s.hotFrames = 0
		s.dataFrames = 0
		s.unassignedFrames.Store(0)

		s.hot.tableCount = 0
		clear(s.hot.table)
		s.hot.fifoMeta.Reset()
		s.hot.fifoIndex.Reset()
		s.hot.slotsMeta = 0
		s.hot.slotsIndex = 0

		s.data.tableCount = 0
		clear(s.data.table)
		s.data.fifoCol.Reset()
		s.data.fifoBlob.Reset()
		s.data.slotsCol = 0
		s.data.slotsBlob = 0

		for cls := range numPriorityClasses {
			s.countersFor(objstore.PriorityClass(cls)).classBytes.Store(0)
		}
		s.unlockBoth()
	}

	c.allocatedSlabs.Store(0)
	c.hotFrames.Store(0)
	c.dataFrames.Store(0)
	if freedSlabs > 0 {
		c.releaseSlabBytes(freedSlabs)
	}
	if ext := c.externalBytes.Swap(0); ext > 0 {
		c.usedBytes.Add(-ext)
		if c.pool != nil {
			c.pool.Release(ext)
		}
	}
	return nil
}

func fallbackCopyHandle(data []byte) Handle {
	cp := make([]byte, len(data))
	copy(cp, data)
	return Handle{Data: cp}
}

func pctOfInt64(total, pct int64) int64 {
	if total <= 0 || pct <= 0 {
		return 0
	}
	if pct >= 100 {
		return total
	}
	return (total/100)*pct + ((total%100)*pct)/100
}
