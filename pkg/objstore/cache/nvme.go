package cache

import (
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	l2MaxLoadNum = 70 // 0.70 load factor ceiling on flat open-addressed L2Index tables
	l2MaxLoadDen = 100

	defaultSpaceWatchInterval  = 5 * time.Second
	defaultENOSPCAdmissionWait = 30 * time.Second
	defaultMinVolumeHeadroom   = 2 << 30 // 2 GiB minimum volume headroom
	defaultRebuildWorkers      = 8

	l2MetaFreqMask   uint32 = 0x03
	l2MetaClassShift        = 2
	l2MetaClassMask  uint32 = 0x03

	snapSegUnallocated uint8 = 0
	snapSegFree        uint8 = 1
	snapSegSmall       uint8 = 2
	snapSegMain        uint8 = 3
)

// l2Entry is a 32-byte pointer-free (GC noscan) open-addressed L2Index slot.
type l2Entry struct {
	keyHash uint64        // 0..7   (non-zero BlockKey.Hash(); 0 = empty bucket)
	objFP   uint64        // 8..15  (non-zero objectFingerprint(ObjIDLo, ObjIDHi))
	dataLen uint32        // 16..19 (unpadded payload byte length)
	gen     uint32        // 20..23 (low 32 bits of segment Generation)
	segID   uint16        // 24..25 (segment index 0..65534)
	pageOff uint16        // 26..27 (4 KiB page offset inside segment)
	meta    atomic.Uint32 // 28..31 (bits 0..1: saturating freq 0..3; bits 2..3: PriorityClass)
}

var (
	_ [32 - unsafe.Sizeof(l2Entry{})]byte
	_ [unsafe.Sizeof(l2Entry{}) - 32]byte
)

func packL2Meta(freq uint8, cls objstore.PriorityClass) uint32 {
	if freq > MaxS3FIFOFreq {
		freq = MaxS3FIFOFreq
	}
	return uint32(freq&3) | (uint32(cls&3) << l2MetaClassShift)
}

func unpackL2Meta(m uint32) (freq uint8, cls objstore.PriorityClass) {
	return uint8(m & l2MetaFreqMask), objstore.PriorityClass((m >> l2MetaClassShift) & l2MetaClassMask)
}

func objectFingerprint(objIDLo, objIDHi uint64) uint64 {
	const (
		p1 = 0x9e3779b185ebca87
		p2 = 0xc2b2ae3d27d4eb4f
	)
	hi, lo := bits.Mul64(objIDLo^p1, objIDHi^p2)
	h := hi ^ lo
	h ^= h >> 33
	h *= p2
	h ^= h >> 29
	if h == 0 {
		return 1
	}
	return h
}

type l2ShardCore struct {
	mu     sync.RWMutex
	_      [64 - unsafe.Sizeof(sync.RWMutex{})]byte
	table  []l2Entry
	count  int
	growAt int
	hits   [numPriorityClasses]atomic.Int64
	hitB   [numPriorityClasses]atomic.Int64
	misses [numPriorityClasses]atomic.Int64
	missB  [numPriorityClasses]atomic.Int64
	classB [numPriorityClasses]atomic.Int64
}

// l2Shard pads each of the 64 L2Index shards to a multiple of 128 bytes to
// eliminate spatial-prefetcher false sharing across concurrent reader cores.
type l2Shard struct {
	l2ShardCore
	_ [(128 - (unsafe.Sizeof(l2ShardCore{}) % 128)) % 128]byte
}

var _ [unsafe.Sizeof(l2Shard{}) % 128]byte

// l2GhostTable implements a lock-free, pointer-free (GC noscan) 8-way
// set-associative FIFO ghost cache at ~8.5 bytes/entry (~32 MiB per 1 TiB cache).
type l2GhostTable struct {
	slots   []atomic.Uint64
	hands   []atomic.Uint32
	setMask uint64
}

func (g *l2GhostTable) init(capacity int) {
	if capacity <= 0 {
		*g = l2GhostTable{}
		return
	}
	numSets := nextPow2(max(1, (capacity+7)/8))
	g.slots = make([]atomic.Uint64, numSets*8)
	g.hands = make([]atomic.Uint32, numSets)
	g.setMask = uint64(numSets - 1)
}

func (g *l2GhostTable) setBase(fp uint64) (set int, base int) {
	s := int(((fp >> 32) ^ fp) & g.setMask)
	return s, s << 3
}

func (g *l2GhostTable) take(fp uint64) bool {
	if len(g.slots) == 0 {
		return false
	}
	fp = nonZeroFingerprint(fp)
	_, base := g.setBase(fp)
	if base < 0 || base+8 > len(g.slots) {
		return false
	}
	bucket := g.slots[base : base+8 : base+8]
	for i := range 8 {
		if bucket[i].Load() == fp && bucket[i].CompareAndSwap(fp, 0) {
			return true
		}
	}
	return false
}

func (g *l2GhostTable) record(fp uint64) {
	if len(g.slots) == 0 {
		return
	}
	fp = nonZeroFingerprint(fp)
	set, base := g.setBase(fp)
	if base < 0 || base+8 > len(g.slots) || uint(set) >= uint(len(g.hands)) {
		return
	}
	bucket := g.slots[base : base+8 : base+8]
	for i := range 8 {
		cur := bucket[i].Load()
		if cur == fp {
			return
		}
		if cur == 0 && bucket[i].CompareAndSwap(0, fp) {
			return
		}
	}
	way := uint((g.hands[set].Add(1) - 1) & 7)
	bucket[way].Store(fp)
}

// NVMeConfig configures a Tier-2 local NVMe O_DIRECT segment ring cache.
type NVMeConfig struct {
	// Dir is the local NVMe cache directory. When Dir, DataDir, and
	// ObjectStoreURI are all empty (pure local-disk mmap mode), OpenNVMe
	// returns (nil, nil) with 0 goroutines, 0 B heap, and 0 files created.
	Dir string

	// DataDir and ObjectStoreURI allow automatic directory resolution to
	// <DataDir>/cache when Dir is empty and ObjectStoreURI is non-empty.
	DataDir        string
	ObjectStoreURI string

	// DiskBytes sets the hard cap on the L2 NVMe segment pool. When 0, capacity
	// is bounded by volume free-space headroom.
	DiskBytes int64

	// SegmentBytes sets the fixed pre-allocated segment file size (default 64 MiB).
	SegmentBytes int64

	// DirectIO enables Linux O_DIRECT (or macOS F_NOCACHE) with automatic
	// fallback to buffered pread/pwrite on EINVAL.
	DirectIO bool

	// MinFreeSpace coordinates with pkg/database/space.go (storage.min_free_space)
	// so L2 proactively shrinks tail segments before database.ErrLowSpace fires.
	MinFreeSpace int64

	// HeadroomBytes overrides the default max(2 GiB, 5% of volumeTotal) headroom
	// when > 0, or disables volume headroom clamping when < 0 (for small test tmpfs).
	HeadroomBytes int64

	// Optional tuning and deterministic fault-injection hooks for tests.
	StagingBufferBytes     int
	MaxPendingBatches      int
	IdleFlushInterval      time.Duration
	SpaceCheckInterval     time.Duration
	AdmissionPauseDuration time.Duration
	RebuildWorkers         int
	NowFn                  func() time.Time
	StatFSFn               func(dir string) (freeBytes, totalBytes uint64, err error)
	PwriteHook             func(segID uint16, off int64, length int) error
	PreadHook              func(segID uint16, off int64, length int) error
}

// NVMeStats captures an atomic point-in-time snapshot of L2 NVMe occupancy,
// stream capacities, S3-FIFO promotions/evictions, write-through backpressure,
// and CRC32C corruption counters.
type NVMeStats struct {
	MaxDiskBytes         int64
	SegmentBytes         int64
	EffectiveMaxSegments int64
	AllocatedSegments    int64
	ResidentBlocks       int64

	StreamBytes         [numNVMeStreams]int64
	StreamCapacityBytes [numNVMeStreams]int64
	StreamSegments      [numNVMeStreams]int64

	Hits      [numPriorityClasses]int64
	HitBytes  [numPriorityClasses]int64
	Misses    [numPriorityClasses]int64
	MissBytes [numPriorityClasses]int64

	// Evictions[stream][0=small, 1=main] counts evicted blocks.
	Evictions    [numNVMeStreams][2]int64
	Promotions   [numNVMeStreams]int64
	Reinsertions [numNVMeStreams]int64

	WriteThroughAdmitted      int64
	WriteThroughDropped       int64
	WriteThroughAdmittedBytes int64
	WriteThroughDroppedBytes  int64
	CorruptTotal              int64
	RaceMisses                int64
	StagingHits               int64
	ShrunkSegments            int64

	LoadedFromSnapshot bool
	RebuiltFromCrash   bool
	AdmissionPaused    bool
}

// NVMeMetricsSnapshot captures lock-free atomic L2 NVMe cache counters by
// stream, queue, and PriorityClass for Prometheus scraping without acquiring
// segment or shard locks (#409).
type NVMeMetricsSnapshot struct {
	StreamBytes               [numNVMeStreams]int64
	StreamCapacityBytes       [numNVMeStreams]int64
	HitBytes                  [numPriorityClasses]int64
	MissBytes                 [numPriorityClasses]int64
	Evictions                 [numNVMeStreams][2]int64
	Promotions                [numNVMeStreams]int64
	WriteThroughAdmittedBytes int64
	WriteThroughDroppedBytes  int64
	CorruptTotal              int64
	SingleflightDeduped       [numPriorityClasses]int64
}

// NVMeCache is a 64-shard pointer-free Tier-2 local NVMe segment ring cache
// using 64 MiB O_DIRECT segment files, dual physical write streams (Hot/Control
// vs Data), 4 MiB sequential RAM write-staging buffers, hardware Castagnoli
// CRC32C verification, segment-level S3-FIFO eviction, < 200 ms index.snap
// warm restarts, and < 400 ms parallel crash rebuilds.
type NVMeCache struct {
	dir          string
	lock         *cacheDirLock
	segmentBytes int64
	maxDiskBytes int64
	minFreeSpace int64
	cfgHeadroom  int64
	directIO     bool

	maxPayloadPages uint16
	maxSegments     int
	effectiveMaxSeg atomic.Int32
	rebuildWorkers  int

	idleFlushInterval  time.Duration
	spaceCheckInterval time.Duration
	pauseDuration      time.Duration
	nowFn              func() time.Time
	statFSFn           func(dir string) (freeBytes, totalBytes uint64, err error)
	pwriteHook         atomic.Pointer[func(segID uint16, off int64, length int) error]
	preadHook          atomic.Pointer[func(segID uint16, off int64, length int) error]

	readPool    mem.AlignedPool
	stagingPool mem.AlignedPool

	nextGen      atomic.Uint64
	pauseUntilNs atomic.Int64
	closed       atomic.Bool

	loadedFromSnap   bool
	rebuiltFromCrash bool

	evictMu sync.Mutex

	segMu          sync.Mutex
	reuseFree      []uint16
	unallocIDs     []uint16
	smallQ         [numNVMeStreams][]uint16
	mainQ          [numNVMeStreams][]uint16
	inUseCount     [numNVMeStreams]int
	allocatedFiles atomic.Int64

	openFDs     atomic.Int32
	evictFDHand atomic.Uint32

	segs  []segFileSlot
	ghost [numNVMeStreams]l2GhostTable
	lanes [numWriterLanes]streamLaneWriter

	evictions           [numNVMeStreams][2]atomic.Int64
	promotions          [numNVMeStreams]atomic.Int64
	reinsertions        [numNVMeStreams]atomic.Int64
	wtAdmitted          atomic.Int64
	wtDropped           atomic.Int64
	wtAdmittedBytes     atomic.Int64
	wtDroppedBytes      atomic.Int64
	corruptTotal        atomic.Int64
	raceMisses          atomic.Int64
	stagingHits         atomic.Int64
	shrunkSegs          atomic.Int64
	singleflightDeduped [numPriorityClasses]atomic.Int64

	spaceStopCh chan struct{}
	spaceDoneCh chan struct{}

	shards [NumShards]l2Shard
}

// ResolveNVMeDir resolves the effective NVMe cache directory from configured
// cache.dir, top-level data_dir, and storage.object_store.uri.
// Returns "" in pure local-disk mode when cacheDir is empty.
func ResolveNVMeDir(cacheDir, dataDir, objectStoreURI string) string {
	if d := strings.TrimSpace(cacheDir); d != "" {
		return d
	}
	if strings.TrimSpace(objectStoreURI) == "" {
		return ""
	}
	if base := strings.TrimSpace(dataDir); base != "" {
		return filepath.Join(base, "cache")
	}
	return ""
}

// OpenNVMe opens or initializes an NVMeCache from cfg.
// Returns (nil, nil) with 0 goroutines, 0 B heap, and 0 disk files created when
// the resolved cache directory is empty (pure local-disk mmap mode).
func OpenNVMe(cfg NVMeConfig) (*NVMeCache, error) {
	dir := ResolveNVMeDir(cfg.Dir, cfg.DataDir, cfg.ObjectStoreURI)
	if dir == "" {
		return nil, nil
	}
	if cfg.DiskBytes < 0 {
		return nil, fmt.Errorf("cache: negative NVMe disk_bytes %d", cfg.DiskBytes)
	}

	segBytes := cfg.SegmentBytes
	if segBytes == 0 {
		segBytes = DefaultSegmentBytes
	}
	if segBytes < MinSegmentBytes || segBytes > MaxSegmentBytes || segBytes%nvmePageSize != 0 {
		return nil, fmt.Errorf("cache: segment_bytes %d must be 4 KiB-aligned in [%d, %d]",
			segBytes, MinSegmentBytes, MaxSegmentBytes)
	}
	if cfg.DiskBytes > 0 && cfg.DiskBytes < segBytes {
		return nil, fmt.Errorf("cache: disk_bytes %d is smaller than segment_bytes %d", cfg.DiskBytes, segBytes)
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create nvme cache dir %s: %w", dir, err)
	}
	lock, err := acquireCacheDirLock(filepath.Join(dir, "cache.lock"))
	if err != nil {
		return nil, err
	}

	statFn := cfg.StatFSFn
	if statFn == nil {
		statFn = statVolumeSpace
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	freeBytes, totalBytes, statErr := statFn(dir)
	headroom := computeVolumeHeadroom(totalBytes, cfg.HeadroomBytes)
	reqFree := uint64(max(int64(0), cfg.MinFreeSpace)) + headroom

	maxDisk := cfg.DiskBytes
	if maxDisk == 0 {
		if statErr != nil || totalBytes <= reqFree {
			_ = lock.release()
			return nil, nil
		}
		volCap := totalBytes - reqFree
		if volCap > uint64(math.MaxInt64) {
			maxDisk = math.MaxInt64
		} else {
			maxDisk = int64(volCap)
		}
	}

	maxSegs64 := maxDisk / segBytes
	if maxSegs64 <= 0 {
		_ = lock.release()
		return nil, nil
	}
	if maxSegs64 > 65535 {
		maxSegs64 = 65535
		maxDisk = maxSegs64 * segBytes
	}
	maxSegs := int(maxSegs64)

	effSegs := maxSegs
	if statErr == nil && totalBytes > 0 {
		if totalBytes <= reqFree {
			effSegs = 0
		} else {
			volSegs := int(min(uint64(maxSegs), (totalBytes-reqFree)/uint64(segBytes)))
			effSegs = volSegs
		}
	}
	if effSegs <= 0 && cfg.HeadroomBytes >= 0 {
		// Still inspect existing files so shrink can clean up if reopened under low space.
		effSegs = 0
	}

	payloadBytes := segBytes - segTrailerBytes
	maxPayloadPages := uint16(payloadBytes / nvmePageSize)

	stagingCap := cfg.StagingBufferBytes
	if stagingCap <= 0 {
		stagingCap = defaultStagingBufBytes
	}
	stagingCap = align4K(stagingCap)
	if int64(stagingCap) > payloadBytes {
		stagingCap = int(payloadBytes)
	}

	maxPending := cfg.MaxPendingBatches
	if maxPending <= 0 {
		maxPending = defaultMaxPendingBatches
	}
	idleFlush := cfg.IdleFlushInterval
	if idleFlush <= 0 {
		idleFlush = defaultIdleFlushInterval
	}
	spaceCheck := cfg.SpaceCheckInterval
	if spaceCheck <= 0 {
		spaceCheck = defaultSpaceWatchInterval
	}
	pauseDur := cfg.AdmissionPauseDuration
	if pauseDur <= 0 {
		pauseDur = defaultENOSPCAdmissionWait
	}
	rebuildWorkers := cfg.RebuildWorkers
	if rebuildWorkers <= 0 {
		rebuildWorkers = defaultRebuildWorkers
	}

	c := &NVMeCache{
		dir:                dir,
		lock:               lock,
		segmentBytes:       segBytes,
		maxDiskBytes:       maxDisk,
		minFreeSpace:       max(int64(0), cfg.MinFreeSpace),
		cfgHeadroom:        cfg.HeadroomBytes,
		directIO:           cfg.DirectIO,
		maxPayloadPages:    maxPayloadPages,
		maxSegments:        maxSegs,
		rebuildWorkers:     rebuildWorkers,
		idleFlushInterval:  idleFlush,
		spaceCheckInterval: spaceCheck,
		pauseDuration:      pauseDur,
		nowFn:              nowFn,
		statFSFn:           statFn,
		segs:               make([]segFileSlot, maxSegs),
		spaceStopCh:        make(chan struct{}),
		spaceDoneCh:        make(chan struct{}),
	}
	c.effectiveMaxSeg.Store(int32(effSegs))
	c.nextGen.Store(1)
	if cfg.PwriteHook != nil {
		fn := cfg.PwriteHook
		c.pwriteHook.Store(&fn)
	}
	if cfg.PreadHook != nil {
		fn := cfg.PreadHook
		c.preadHook.Store(&fn)
	}

	for i := range c.segs {
		c.segs[i].handle.Store(encodeRawHandle(invalidRawFileHandle))
	}

	// Size lock-free Ghost tables to ~90% of each stream's expected block count.
	estHotBlocks := int((maxDisk * 30 / 100) / MetaSlotBytes)
	estDataBlocks := int((maxDisk * 70 / 100) / DataSlotBytes)
	c.ghost[StreamHotControl].init(max(64, (estHotBlocks*9)/10))
	c.ghost[StreamData].init(max(64, (estDataBlocks*9)/10))

	initEntriesPerShard := max(32, (estHotBlocks+estDataBlocks)/NumShards/8)
	initTableCap := nextPow2(max(64, (initEntriesPerShard*l2MaxLoadDen)/l2MaxLoadNum+1))

	// Remove any leftover temporary snapshot from an interrupted shutdown.
	_ = os.Remove(filepath.Join(dir, "index.snap.tmp"))

	loaded, err := c.tryLoadSnapshot()
	if err != nil || !loaded {
		if rerr := c.rebuildFromSegments(); rerr != nil {
			_ = lock.release()
			return nil, rerr
		}
	}
	for i := range c.shards {
		s := &c.shards[i]
		if len(s.table) == 0 {
			s.table = make([]l2Entry, initTableCap)
			s.growAt = (initTableCap * l2MaxLoadNum) / l2MaxLoadDen
		}
	}

	// Enforce current free-space headroom immediately before starting writers.
	_ = freeBytes
	c.checkAndEnforceSpace()

	for stream := range uint8(numNVMeStreams) {
		c.lanes[laneIndex(stream, QueueSmall)].init(c, stream, QueueSmall, stagingCap, maxPending)
		c.lanes[laneIndex(stream, QueueMain)].init(c, stream, QueueMain, stagingCap, maxPending)
	}

	go c.runSpaceWatchdog()
	return c, nil
}

func computeVolumeHeadroom(totalBytes uint64, override int64) uint64 {
	if override < 0 {
		return 0
	}
	if override > 0 {
		return uint64(override)
	}
	if totalBytes == 0 {
		return defaultMinVolumeHeadroom
	}
	return max(uint64(defaultMinVolumeHeadroom), totalBytes/20)
}

func (c *NVMeCache) now() time.Time {
	return c.nowFn()
}

// Dir returns the filesystem directory backing this NVMe cache, or "" if nil.
func (c *NVMeCache) Dir() string {
	if c == nil {
		return ""
	}

	return c.dir
}

// SetPwriteHook installs or clears (when fn is nil) a fault-injection hook run
// before every segment pwrite (used by ENOSPC fault tests).
func (c *NVMeCache) SetPwriteHook(fn func(segID uint16, off int64, length int) error) {
	if c == nil {
		return
	}
	if fn == nil {
		c.pwriteHook.Store(nil)
		return
	}
	c.pwriteHook.Store(&fn)
}

// SetPreadHook installs or clears (when fn is nil) a fault-injection hook run
// before every segment pread.
func (c *NVMeCache) SetPreadHook(fn func(segID uint16, off int64, length int) error) {
	if c == nil {
		return
	}
	if fn == nil {
		c.preadHook.Store(nil)
		return
	}
	c.preadHook.Store(&fn)
}

func (c *NVMeCache) isAdmissionPaused() bool {
	until := c.pauseUntilNs.Load()
	if until <= 0 {
		return false
	}
	if c.now().UnixNano() < until {
		return true
	}
	c.pauseUntilNs.CompareAndSwap(until, 0)
	return false
}

// Get looks up key in the 64-shard pointer-free L2Index, atomically increments
// its 2-bit saturating S3-FIFO frequency counter, and copies the Castagnoli
// CRC32C-verified payload into dst[:n].
//
// On stale segment generation rollover (benign recycle race) or CRC32C bitrot
// corruption, Get deletes any stale index entry and returns (0, false, nil) so
// callers fall through cleanly to authoritative object storage.
func (c *NVMeCache) Get(ctx context.Context, key BlockKey, dst []byte) (int, bool, error) {
	if c == nil || key.Class > objstore.ClassMetadata {
		return 0, false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
	}
	if c.closed.Load() {
		return 0, false, nil
	}

	cls := key.Class & 3
	s := &c.shards[key.Shard()]
	hash := key.Hash()
	wantObjFP := objectFingerprint(key.ObjIDLo, key.ObjIDHi)

	segID, pageOff, dataLen, entryGen, ok := s.lookupAndTouch(hash, wantObjFP, key.Length, cls)
	if !ok {
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(key.Length))
		return 0, false, nil
	}
	if len(dst) < int(dataLen) {
		return 0, false, objstore.ErrBufferTooSmall
	}

	// 1. Check active 4 MiB RAM staging buffers for this stream (~1-2 us, 0 syscalls).
	stream := streamForClass(cls)
	for _, q := range [2]QueueKind{QueueSmall, QueueMain} {
		lane := &c.lanes[laneIndex(stream, q)]
		if hit, corrupt := lane.tryReadStaging(segID, entryGen, pageOff, key, dataLen, dst); hit {
			c.stagingHits.Add(1)
			s.hits[cls].Add(1)
			s.hitB[cls].Add(int64(dataLen))
			return int(dataLen), true, nil
		} else if corrupt {
			c.corruptTotal.Add(1)
			c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
			s.misses[cls].Add(1)
			s.missB[cls].Add(int64(dataLen))
			return 0, false, nil
		}
	}

	// 2. Verify segment generation has not already rolled over before issuing pread.
	if int(segID) >= len(c.segs) {
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return 0, false, nil
	}
	slot := &c.segs[segID]
	if uint32(slot.gen.Load()) != entryGen {
		c.raceMisses.Add(1)
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return 0, false, nil
	}

	// 3. Single 4 KiB-aligned pread + SlotHeader & PayloadCRC32C verification.
	readBytes := align4K(slotHeaderSize + int(dataLen))
	if ctx == nil {
		ctx = context.Background()
	}
	abuf, err := c.readPool.Get(ctx, readBytes, "cache.nvme_read")
	if err != nil {
		return 0, false, mem.BudgetFrom(ctx).Check(err)
	}
	defer c.readPool.Put(abuf)

	h, herr := c.acquireSegHandle(segID, false)
	if herr != nil {
		c.raceMisses.Add(1)
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return 0, false, nil
	}
	readErr := c.preadSeg(segID, h, abuf.Bytes[:readBytes], int64(pageOff)*nvmePageSize)
	c.releaseSegHandle(segID)

	if readErr != nil {
		if uint32(slot.gen.Load()) != entryGen {
			c.raceMisses.Add(1)
		}
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return 0, false, nil
	}

	res := verifySlot(abuf.Bytes[:readBytes], entryGen, key, dataLen)
	if res != slotVerifyOK {
		// Re-load atomic segment generation after pread returns: if the segment
		// rolled over concurrently during pread, any header/interior-byte mismatch
		// is a benign recycle race rather than media corruption.
		if res == slotVerifyGenMismatch || uint32(slot.gen.Load()) != entryGen {
			c.raceMisses.Add(1)
		} else {
			c.corruptTotal.Add(1)
		}
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return 0, false, nil
	}

	copy(dst[:dataLen], abuf.Bytes[slotHeaderSize:slotHeaderSize+int(dataLen)])
	s.hits[cls].Add(1)
	s.hitB[cls].Add(int64(dataLen))
	return int(dataLen), true, nil
}

// getPooled performs a verified L2 lookup and returns a slice into a pooled
// 4 KiB-aligned read buffer without an intermediate payload memcpy so
// TieredReader can copy straight from the O_DIRECT DMA buffer into an L1 slab.
// When abuf != nil, the caller must invoke c.putPooled(abuf) after copying payload.
func (c *NVMeCache) getPooled(ctx context.Context, key BlockKey) (payload []byte, abuf *mem.AlignedBuf, hit bool, err error) {
	if c == nil || key.Class > objstore.ClassMetadata {
		return nil, nil, false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
	}
	if c.closed.Load() {
		return nil, nil, false, nil
	}

	cls := key.Class & 3
	s := &c.shards[key.Shard()]
	hash := key.Hash()
	wantObjFP := objectFingerprint(key.ObjIDLo, key.ObjIDHi)

	segID, pageOff, dataLen, entryGen, ok := s.lookupAndTouch(hash, wantObjFP, key.Length, cls)
	if !ok {
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(key.Length))
		return nil, nil, false, nil
	}

	readBytes := align4K(slotHeaderSize + int(dataLen))
	if ctx == nil {
		ctx = context.Background()
	}
	abuf, err = c.readPool.Get(ctx, readBytes, "cache.nvme_read")
	if err != nil {
		return nil, nil, false, mem.BudgetFrom(ctx).Check(err)
	}

	stream := streamForClass(cls)
	for _, q := range [2]QueueKind{QueueSmall, QueueMain} {
		lane := &c.lanes[laneIndex(stream, q)]
		if stHit, corrupt := lane.tryReadStaging(segID, entryGen, pageOff, key, dataLen, abuf.Bytes[:dataLen]); stHit {
			c.stagingHits.Add(1)
			s.hits[cls].Add(1)
			s.hitB[cls].Add(int64(dataLen))
			return abuf.Bytes[:dataLen], abuf, true, nil
		} else if corrupt {
			c.readPool.Put(abuf)
			c.corruptTotal.Add(1)
			c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
			s.misses[cls].Add(1)
			s.missB[cls].Add(int64(dataLen))
			return nil, nil, false, nil
		}
	}

	if int(segID) >= len(c.segs) {
		c.readPool.Put(abuf)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return nil, nil, false, nil
	}
	slot := &c.segs[segID]
	if uint32(slot.gen.Load()) != entryGen {
		c.readPool.Put(abuf)
		c.raceMisses.Add(1)
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return nil, nil, false, nil
	}

	h, herr := c.acquireSegHandle(segID, false)
	if herr != nil {
		c.readPool.Put(abuf)
		c.raceMisses.Add(1)
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return nil, nil, false, nil
	}
	readErr := c.preadSeg(segID, h, abuf.Bytes[:readBytes], int64(pageOff)*nvmePageSize)
	c.releaseSegHandle(segID)

	if readErr != nil {
		c.readPool.Put(abuf)
		if uint32(slot.gen.Load()) != entryGen {
			c.raceMisses.Add(1)
		}
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return nil, nil, false, nil
	}

	res := verifySlot(abuf.Bytes[:readBytes], entryGen, key, dataLen)
	if res != slotVerifyOK {
		c.readPool.Put(abuf)
		if res == slotVerifyGenMismatch || uint32(slot.gen.Load()) != entryGen {
			c.raceMisses.Add(1)
		} else {
			c.corruptTotal.Add(1)
		}
		c.indexDeleteIfMatch(key, segID, pageOff, entryGen)
		s.misses[cls].Add(1)
		s.missB[cls].Add(int64(dataLen))
		return nil, nil, false, nil
	}

	s.hits[cls].Add(1)
	s.hitB[cls].Add(int64(dataLen))
	return abuf.Bytes[slotHeaderSize : slotHeaderSize+int(dataLen)], abuf, true, nil
}

func (c *NVMeCache) putPooled(abuf *mem.AlignedBuf) {
	if c != nil && abuf != nil {
		c.readPool.Put(abuf)
	}
}

// Admit appends data for key into L2's sequential RAM write-staging buffer
// (Stream A for Metadata/Index, Stream B for Columnar/TextBlob), fast-tracking
// to Main when key matches the lock-free Ghost history.
func (c *NVMeCache) Admit(key BlockKey, data []byte) (promotedFromGhost bool) {
	_, promoted := c.admitInternal(key, data, true)
	return promoted
}

// TryAdmitWriteThrough attempts a strictly non-blocking write-through admission
// for flush/merge warming. If staging buffers are saturated, disk headroom is
// tight, or L2 is in an ENOSPC pause, it drops immediately without blocking.
func (c *NVMeCache) TryAdmitWriteThrough(key BlockKey, data []byte) (admitted bool, promotedFromGhost bool) {
	if c == nil {
		return false, false
	}
	admitted, promoted := c.admitInternal(key, data, false)
	if admitted {
		c.wtAdmitted.Add(1)
		c.wtAdmittedBytes.Add(int64(len(data)))
	} else {
		c.wtDropped.Add(1)
		c.wtDroppedBytes.Add(int64(len(data)))
	}
	return admitted, promoted
}

func (c *NVMeCache) admitInternal(key BlockKey, data []byte, blocking bool) (admitted bool, promotedFromGhost bool) {
	if c == nil || len(data) == 0 || uint64(len(data)) > math.MaxUint32 || key.Class > objstore.ClassMetadata || c.closed.Load() {
		return false, false
	}
	if c.isAdmissionPaused() {
		return false, false
	}
	if key.Length == 0 {
		key.Length = uint32(len(data))
	} else if int(key.Length) != len(data) {
		return false, false
	}

	// Fast duplicate check under shard RLock avoids redundant flash writes.
	cls := key.Class & 3
	hash := key.Hash()
	wantObjFP := objectFingerprint(key.ObjIDLo, key.ObjIDHi)
	s := &c.shards[key.Shard()]
	if _, _, _, entryGen, exists := s.lookupAndTouch(hash, wantObjFP, key.Length, cls); exists && entryGen != 0 {
		return true, false
	}

	stream := streamForClass(cls)
	inGhost := c.ghost[stream].take(hash)
	targetQueue := QueueSmall
	if inGhost {
		targetQueue = QueueMain
	}

	lane := &c.lanes[laneIndex(stream, targetQueue)]
	ok := lane.appendSlot(key, data, 0, blocking, true)
	if inGhost {
		if ok {
			c.promotions[stream].Add(1)
		} else {
			c.ghost[stream].record(hash)
		}
	}
	return ok, inGhost && ok
}

// Delete removes a single BlockKey from L2Index if present.
func (c *NVMeCache) Delete(key BlockKey) {
	if c == nil || key.Class > objstore.ClassMetadata || c.closed.Load() {
		return
	}
	s := &c.shards[key.Shard()]
	s.deleteByKey(key.Hash(), objectFingerprint(key.ObjIDLo, key.ObjIDHi), key.Length, key.Class&3)
}

// InvalidateObject removes all cached blocks belonging to (objIDLo, objIDHi)
// across all 64 L2Index shards.
func (c *NVMeCache) InvalidateObject(objIDLo, objIDHi uint64) {
	if c == nil || c.closed.Load() {
		return
	}
	wantObjFP := objectFingerprint(objIDLo, objIDHi)
	for i := range c.shards {
		c.shards[i].deleteByObjectFP(wantObjFP)
	}
}

// Flush drains all active 4 MiB RAM write-staging buffers to disk without
// closing the cache or prematurely sealing partial 64 MiB segments.
func (c *NVMeCache) Flush() error {
	if c == nil || c.closed.Load() {
		return nil
	}
	for i := range c.lanes {
		c.lanes[i].flushSync(false)
	}
	return nil
}

// Stats returns an atomic point-in-time snapshot of L2 NVMe occupancy,
// capacity, hit/miss, eviction, promotion, write-through, and corruption metrics.
func (c *NVMeCache) Stats() NVMeStats {
	if c == nil {
		return NVMeStats{}
	}
	effSegs := int64(max(int32(0), c.effectiveMaxSeg.Load()))
	hotCapSegs := (effSegs*30 + 99) / 100
	dataCapSegs := max(int64(0), effSegs-hotCapSegs)

	st := NVMeStats{
		MaxDiskBytes:              c.maxDiskBytes,
		SegmentBytes:              c.segmentBytes,
		EffectiveMaxSegments:      effSegs,
		AllocatedSegments:         c.allocatedFiles.Load(),
		WriteThroughAdmitted:      c.wtAdmitted.Load(),
		WriteThroughDropped:       c.wtDropped.Load(),
		WriteThroughAdmittedBytes: c.wtAdmittedBytes.Load(),
		WriteThroughDroppedBytes:  c.wtDroppedBytes.Load(),
		CorruptTotal:              c.corruptTotal.Load(),
		RaceMisses:                c.raceMisses.Load(),
		StagingHits:               c.stagingHits.Load(),
		ShrunkSegments:            c.shrunkSegs.Load(),
		LoadedFromSnapshot:        c.loadedFromSnap,
		RebuiltFromCrash:          c.rebuiltFromCrash,
		AdmissionPaused:           c.isAdmissionPaused(),
	}
	st.StreamCapacityBytes[StreamHotControl] = hotCapSegs * c.segmentBytes
	st.StreamCapacityBytes[StreamData] = dataCapSegs * c.segmentBytes

	c.segMu.Lock()
	st.StreamSegments[StreamHotControl] = int64(c.inUseCount[StreamHotControl])
	st.StreamSegments[StreamData] = int64(c.inUseCount[StreamData])
	c.segMu.Unlock()

	for stream := range numNVMeStreams {
		st.Evictions[stream][0] = c.evictions[stream][0].Load()
		st.Evictions[stream][1] = c.evictions[stream][1].Load()
		st.Promotions[stream] = c.promotions[stream].Load()
		st.Reinsertions[stream] = c.reinsertions[stream].Load()
	}

	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		st.ResidentBlocks += int64(s.count)
		s.mu.RUnlock()

		for cls := range numPriorityClasses {
			cb := s.classB[cls].Load()
			if objstore.PriorityClass(cls) >= objstore.ClassIndex {
				st.StreamBytes[StreamHotControl] += cb
			} else {
				st.StreamBytes[StreamData] += cb
			}
			st.Hits[cls] += s.hits[cls].Load()
			st.HitBytes[cls] += s.hitB[cls].Load()
			st.Misses[cls] += s.misses[cls].Load()
			st.MissBytes[cls] += s.missB[cls].Load()
		}
	}

	return st
}

// MetricsSnapshot reads an atomic point-in-time snapshot of L2 NVMe occupancy,
// effective stream capacities, byte hits/misses, evictions, promotions,
// write-through bytes, and corruption counters without acquiring locks (#409).
func (c *NVMeCache) MetricsSnapshot() NVMeMetricsSnapshot {
	if c == nil {
		return NVMeMetricsSnapshot{}
	}
	effSegs := int64(max(int32(0), c.effectiveMaxSeg.Load()))
	hotCapSegs := (effSegs*30 + 99) / 100
	dataCapSegs := max(int64(0), effSegs-hotCapSegs)

	snap := NVMeMetricsSnapshot{
		WriteThroughAdmittedBytes: c.wtAdmittedBytes.Load(),
		WriteThroughDroppedBytes:  c.wtDroppedBytes.Load(),
		CorruptTotal:              c.corruptTotal.Load(),
	}
	snap.StreamCapacityBytes[StreamHotControl] = hotCapSegs * c.segmentBytes
	snap.StreamCapacityBytes[StreamData] = dataCapSegs * c.segmentBytes

	for stream := range numNVMeStreams {
		snap.Evictions[stream][0] = c.evictions[stream][0].Load()
		snap.Evictions[stream][1] = c.evictions[stream][1].Load()
		snap.Promotions[stream] = c.promotions[stream].Load()
	}
	for cls := range numPriorityClasses {
		snap.SingleflightDeduped[cls] = c.singleflightDeduped[cls].Load()
	}
	for i := range c.shards {
		s := &c.shards[i]
		for cls := range numPriorityClasses {
			cb := s.classB[cls].Load()
			if objstore.PriorityClass(cls) >= objstore.ClassIndex {
				snap.StreamBytes[StreamHotControl] += cb
			} else {
				snap.StreamBytes[StreamData] += cb
			}
			snap.HitBytes[cls] += s.hitB[cls].Load()
			snap.MissBytes[cls] += s.missB[cls].Load()
		}
	}
	return snap
}

// Close flushes and seals active staging buffers, atomically writes index.snap
// for < 200 ms warm restart, closes all segment file descriptors, and releases
// the exclusive flock on cache.lock.
func (c *NVMeCache) Close() error {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return nil
	}

	close(c.spaceStopCh)
	<-c.spaceDoneCh

	for i := range c.lanes {
		c.lanes[i].stop(true)
	}

	snapErr := c.writeSnapshot()

	for i := range c.segs {
		c.closeSegSlot(uint16(i), false)
	}
	lockErr := c.lock.release()
	return errors.Join(snapErr, lockErr)
}

// --- L2Index Shard Operations ---

func (s *l2Shard) lookupAndTouch(
	hash, objFP uint64,
	wantLen uint32,
	cls objstore.PriorityClass,
) (segID uint16, pageOff uint16, dataLen uint32, gen uint32, ok bool) {
	s.mu.RLock()
	tab := s.table
	if s.count == 0 || len(tab) == 0 {
		s.mu.RUnlock()
		return 0, 0, 0, 0, false
	}
	mask := uint(len(tab) - 1)
	idx := uint(hash)
	for {
		e := &tab[idx&mask]
		if e.keyHash == 0 {
			s.mu.RUnlock()
			return 0, 0, 0, 0, false
		}
		if e.keyHash == hash && e.objFP == objFP && (wantLen == 0 || e.dataLen == wantLen) {
			m := e.meta.Load()
			_, eCls := unpackL2Meta(m)
			if eCls == cls {
				for {
					freq := uint8(m & l2MetaFreqMask)
					if freq >= MaxS3FIFOFreq {
						break
					}
					next := (m &^ l2MetaFreqMask) | uint32(freq+1)
					if e.meta.CompareAndSwap(m, next) {
						break
					}
					m = e.meta.Load()
				}
				segID, pageOff, dataLen, gen = e.segID, e.pageOff, e.dataLen, e.gen
				s.mu.RUnlock()
				return segID, pageOff, dataLen, gen, true
			}
		}
		idx++
	}
}

func (s *l2Shard) inspectSlot(
	hash, objFP uint64,
	wantSegID uint16,
	wantPageOff uint16,
	wantGen uint32,
) (freq uint8, live bool) {
	s.mu.RLock()
	tab := s.table
	if s.count == 0 || len(tab) == 0 {
		s.mu.RUnlock()
		return 0, false
	}
	mask := uint(len(tab) - 1)
	idx := uint(hash)
	for {
		e := &tab[idx&mask]
		if e.keyHash == 0 {
			s.mu.RUnlock()
			return 0, false
		}
		if e.keyHash == hash && e.objFP == objFP &&
			e.segID == wantSegID && e.pageOff == wantPageOff && e.gen == wantGen {
			f, _ := unpackL2Meta(e.meta.Load())
			s.mu.RUnlock()
			return f, true
		}
		idx++
	}
}

func (c *NVMeCache) indexPut(key BlockKey, segID uint16, pageOff uint16, dataLen uint32, gen uint32, freq uint8) {
	cls := key.Class & 3
	hash := key.Hash()
	objFP := objectFingerprint(key.ObjIDLo, key.ObjIDHi)
	s := &c.shards[key.Shard()]

	s.mu.Lock()
	if s.count >= s.growAt {
		s.growLocked(max(64, len(s.table)*2))
	}
	tab := s.table
	if len(tab) == 0 {
		s.mu.Unlock()
		return
	}
	mask := uint(len(tab) - 1)
	idx := uint(hash)
	for {
		e := &tab[idx&mask]
		if e.keyHash == 0 {
			e.keyHash = hash
			e.objFP = objFP
			e.dataLen = dataLen
			e.gen = gen
			e.segID = segID
			e.pageOff = pageOff
			e.meta.Store(packL2Meta(freq, cls))
			s.count++
			s.classB[cls].Add(int64(dataLen))
			s.mu.Unlock()
			return
		}
		if e.keyHash == hash && e.objFP == objFP && e.dataLen == dataLen {
			oldFreq, oldCls := unpackL2Meta(e.meta.Load())
			if oldCls == cls {
				oldLen := e.dataLen
				e.dataLen = dataLen
				e.gen = gen
				e.segID = segID
				e.pageOff = pageOff
				keepFreq := max(freq, oldFreq)
				e.meta.Store(packL2Meta(keepFreq, cls))
				if dataLen != oldLen {
					s.classB[cls].Add(int64(dataLen) - int64(oldLen))
				}
				s.mu.Unlock()
				return
			}
		}
		idx++
	}
}

func (c *NVMeCache) indexDeleteIfMatch(key BlockKey, wantSegID uint16, wantPageOff uint16, wantGen uint32) bool {
	hash := key.Hash()
	objFP := objectFingerprint(key.ObjIDLo, key.ObjIDHi)
	s := &c.shards[key.Shard()]

	s.mu.Lock()
	tab := s.table
	if s.count == 0 || len(tab) == 0 {
		s.mu.Unlock()
		return false
	}
	mask := uint(len(tab) - 1)
	idx := uint(hash)
	for {
		pos := idx & mask
		e := &tab[pos]
		if e.keyHash == 0 {
			s.mu.Unlock()
			return false
		}
		if e.keyHash == hash && e.objFP == objFP &&
			e.segID == wantSegID && e.pageOff == wantPageOff && e.gen == wantGen {
			_, cls := unpackL2Meta(e.meta.Load())
			s.classB[cls].Add(-int64(e.dataLen))
			s.deleteSlotLocked(int(pos))
			s.count--
			s.mu.Unlock()
			return true
		}
		idx++
	}
}

func (s *l2Shard) deleteByKey(hash, objFP uint64, wantLen uint32, cls objstore.PriorityClass) {
	s.mu.Lock()
	tab := s.table
	if s.count == 0 || len(tab) == 0 {
		s.mu.Unlock()
		return
	}
	mask := uint(len(tab) - 1)
	idx := uint(hash)
	for {
		pos := idx & mask
		e := &tab[pos]
		if e.keyHash == 0 {
			s.mu.Unlock()
			return
		}
		if e.keyHash == hash && e.objFP == objFP && (wantLen == 0 || e.dataLen == wantLen) {
			_, eCls := unpackL2Meta(e.meta.Load())
			if eCls == cls {
				s.classB[eCls].Add(-int64(e.dataLen))
				s.deleteSlotLocked(int(pos))
				s.count--
				s.mu.Unlock()
				return
			}
		}
		idx++
	}
}

func (s *l2Shard) deleteByObjectFP(wantObjFP uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.count == 0 {
		return
	}
	i := 0
	for i < len(s.table) {
		e := &s.table[i]
		if e.keyHash != 0 && e.objFP == wantObjFP {
			_, cls := unpackL2Meta(e.meta.Load())
			s.classB[cls].Add(-int64(e.dataLen))
			s.deleteSlotLocked(i)
			s.count--
			continue // re-inspect slot i after backward shift
		}
		i++
	}
}

func (s *l2Shard) deleteBySegID(wantSegID uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.count == 0 {
		return
	}
	i := 0
	for i < len(s.table) {
		e := &s.table[i]
		if e.keyHash != 0 && e.segID == wantSegID {
			_, cls := unpackL2Meta(e.meta.Load())
			s.classB[cls].Add(-int64(e.dataLen))
			s.deleteSlotLocked(i)
			s.count--
			continue
		}
		i++
	}
}

func (s *l2Shard) deleteSlotLocked(i int) {
	tab := s.table
	mask := len(tab) - 1
	j := i
	for {
		j = (j + 1) & mask
		if tab[j].keyHash == 0 {
			break
		}
		home := int(tab[j].keyHash) & mask
		if ((j - home) & mask) >= ((j - i) & mask) {
			copyL2Entry(&tab[i], &tab[j])
			i = j
		}
	}
	clearL2Entry(&tab[i])
}

func copyL2Entry(dst, src *l2Entry) {
	dst.keyHash = src.keyHash
	dst.objFP = src.objFP
	dst.dataLen = src.dataLen
	dst.gen = src.gen
	dst.segID = src.segID
	dst.pageOff = src.pageOff
	dst.meta.Store(src.meta.Load())
}

func clearL2Entry(dst *l2Entry) {
	dst.keyHash = 0
	dst.objFP = 0
	dst.dataLen = 0
	dst.gen = 0
	dst.segID = 0
	dst.pageOff = 0
	dst.meta.Store(0)
}

func (s *l2Shard) growLocked(newCap int) {
	newCap = nextPow2(max(64, newCap))
	next := make([]l2Entry, newCap)
	mask := newCap - 1
	for i := range s.table {
		src := &s.table[i]
		if src.keyHash == 0 {
			continue
		}
		idx := int(src.keyHash) & mask
		for next[idx].keyHash != 0 {
			idx = (idx + 1) & mask
		}
		copyL2Entry(&next[idx], src)
	}
	s.table = next
	s.growAt = (newCap * l2MaxLoadNum) / l2MaxLoadDen
}

// --- Segment Handle Lifecycle & Low-Level I/O ---

func (c *NVMeCache) segPath(segID uint16) string {
	return filepath.Join(c.dir, formatSegFileName(segID))
}

func (c *NVMeCache) acquireSegHandle(segID uint16, prealloc bool) (rawFileHandle, error) {
	slot := &c.segs[segID]
	for {
		r := slot.refs.Load()
		if r <= 0 {
			break
		}
		if slot.refs.CompareAndSwap(r, r+1) {
			return decodeRawHandle(slot.handle.Load()), nil
		}
	}

	slot.openMu.Lock()
	defer slot.openMu.Unlock()

	for {
		r := slot.refs.Load()
		if r <= 0 {
			break
		}
		if slot.refs.CompareAndSwap(r, r+1) {
			return decodeRawHandle(slot.handle.Load()), nil
		}
	}

	if c.closed.Load() {
		return invalidRawFileHandle, objstore.ErrClosed
	}
	if !prealloc && !slot.allocated.Load() {
		return invalidRawFileHandle, os.ErrNotExist
	}

	const maxOpenSegFDs = 1024
	if c.openFDs.Load() >= maxOpenSegFDs {
		c.evictIdleSegFD(segID)
	}

	wasAllocated := slot.allocated.Load()
	h, isDirect, err := openRawSegmentFile(c.segPath(segID), c.segmentBytes, c.directIO, prealloc)
	if err != nil {
		// Retry once after shedding an idle open segment FD in case process RLIMIT_NOFILE is low.
		c.evictIdleSegFD(segID)
		h, isDirect, err = openRawSegmentFile(c.segPath(segID), c.segmentBytes, c.directIO, prealloc)
		if err != nil {
			return invalidRawFileHandle, err
		}
	}
	slot.handle.Store(encodeRawHandle(h))
	slot.isDirect.Store(isDirect)
	if !wasAllocated {
		slot.allocated.Store(true)
		c.allocatedFiles.Add(1)
	}
	c.openFDs.Add(1)
	slot.refs.Store(2) // 1 base ref + 1 caller ref
	return h, nil
}

func (c *NVMeCache) evictIdleSegFD(skipID uint16) {
	n := len(c.segs)
	if n <= 1 {
		return
	}
	start := int(c.evictFDHand.Add(1)) % n
	for step := range min(n, 64) {
		cand := uint16((start + step) % n)
		if cand == skipID {
			continue
		}
		if c.segs[cand].refs.Load() == 1 {
			c.closeSegSlot(cand, false)
			return
		}
	}
}

func (c *NVMeCache) releaseSegHandle(segID uint16) {
	slot := &c.segs[segID]
	slot.refs.Add(-1)
}

func (c *NVMeCache) closeSegSlot(segID uint16, unlink bool) {
	slot := &c.segs[segID]
	slot.openMu.Lock()
	defer slot.openMu.Unlock()

	r := slot.refs.Load()
	if r > 0 {
		slot.refs.Add(segClosingBias - 1)
		for slot.refs.Load() != segClosingBias {
			runtime.Gosched()
		}
		h := decodeRawHandle(slot.handle.Swap(encodeRawHandle(invalidRawFileHandle)))
		if h != invalidRawFileHandle {
			_ = closeRawSegmentFile(h)
			c.openFDs.Add(-1)
		}
		slot.refs.Store(0)
	}

	if unlink && slot.allocated.Swap(false) {
		_ = os.Remove(c.segPath(segID))
		c.allocatedFiles.Add(-1)
	}
}

func (c *NVMeCache) preadSeg(segID uint16, h rawFileHandle, buf []byte, off int64) error {
	if fnPtr := c.preadHook.Load(); fnPtr != nil {
		if err := (*fnPtr)(segID, off, len(buf)); err != nil {
			return err
		}
	}
	return preadRawFull(h, buf, off)
}

func (c *NVMeCache) pwriteSeg(segID uint16, h rawFileHandle, buf []byte, off int64) error {
	if fnPtr := c.pwriteHook.Load(); fnPtr != nil {
		if err := (*fnPtr)(segID, off, len(buf)); err != nil {
			return err
		}
	}
	return pwriteRawFull(h, buf, off)
}

// --- Segment Ring Allocation, S3-FIFO Eviction & Bounded Reinsertion ---

func (c *NVMeCache) spareReserveFor(effMax int) int {
	if effMax >= 4 {
		return 1
	}
	return 0
}

func (c *NVMeCache) tryPopFreeSegmentLocked(stream uint8, allowSpare bool) (uint16, uint64, bool) {
	effMax := int(c.effectiveMaxSeg.Load())
	if effMax <= 0 {
		return 0, 0, false
	}
	reserve := c.spareReserveFor(effMax)
	if allowSpare {
		reserve = 0
	}
	totalInUse := c.inUseCount[0] + c.inUseCount[1]
	if totalInUse+reserve >= effMax {
		return 0, 0, false
	}

	if len(c.reuseFree) > 0 {
		last := len(c.reuseFree) - 1
		segID := c.reuseFree[last]
		c.reuseFree = c.reuseFree[:last]
		return c.activateSegmentLocked(segID, stream)
	}

	if int(c.allocatedFiles.Load()) < effMax && len(c.unallocIDs) > 0 {
		if !c.canAllocateNewSegmentFile() {
			return 0, 0, false
		}
		last := len(c.unallocIDs) - 1
		segID := c.unallocIDs[last]
		c.unallocIDs = c.unallocIDs[:last]
		return c.activateSegmentLocked(segID, stream)
	}

	return 0, 0, false
}

func (c *NVMeCache) activateSegmentLocked(segID uint16, stream uint8) (uint16, uint64, bool) {
	gen := c.nextGen.Add(1)
	if uint32(gen) == 0 {
		gen = c.nextGen.Add(1)
	}
	slot := &c.segs[segID]
	slot.gen.Store(gen)
	slot.stream.Store(uint32(stream))
	slot.queue.Store(uint32(QueueNone))
	c.inUseCount[stream]++
	return segID, gen, true
}

func (c *NVMeCache) claimSegmentForWriter(stream uint8, queue QueueKind, allowEvict bool, blocking bool) (uint16, uint64, bool) {
	c.segMu.Lock()
	segID, gen, ok := c.tryPopFreeSegmentLocked(stream, !allowEvict)
	c.segMu.Unlock()
	if ok || !allowEvict {
		return segID, gen, ok
	}

	if !blocking {
		if !c.evictMu.TryLock() {
			return 0, 0, false
		}
	} else {
		c.evictMu.Lock()
	}
	defer c.evictMu.Unlock()

	maxSteps := max(8, int(c.effectiveMaxSeg.Load())+4)
	for range maxSteps {
		c.segMu.Lock()
		segID, gen, ok = c.tryPopFreeSegmentLocked(stream, false)
		c.segMu.Unlock()
		if ok {
			return segID, gen, true
		}
		if !c.evictOneSegment(stream, queue) {
			break
		}
	}

	c.segMu.Lock()
	segID, gen, ok = c.tryPopFreeSegmentLocked(stream, false)
	c.segMu.Unlock()
	return segID, gen, ok
}

func (c *NVMeCache) returnUnusedSegment(segID uint16) {
	slot := &c.segs[segID]
	stream := uint8(slot.stream.Load() & 1)
	slot.queue.Store(uint32(QueueNone))

	c.segMu.Lock()
	if c.inUseCount[stream] > 0 {
		c.inUseCount[stream]--
	}
	if slot.allocated.Load() {
		c.reuseFree = append(c.reuseFree, segID)
	} else {
		c.unallocIDs = append(c.unallocIDs, segID)
	}
	c.segMu.Unlock()
}

func (c *NVMeCache) abortActiveSegment(segID uint16, gen uint64) {
	slot := &c.segs[segID]
	if slot.gen.Load() == gen {
		slot.gen.Store(c.nextGen.Add(1))
	}
	c.returnUnusedSegment(segID)
}

func (c *NVMeCache) onSegmentSealed(segID uint16, stream uint8, queue QueueKind, _ uint64, _ uint16) {
	slot := &c.segs[segID]
	slot.stream.Store(uint32(stream))
	slot.queue.Store(uint32(queue))

	c.segMu.Lock()
	if queue == QueueMain {
		c.mainQ[stream] = append(c.mainQ[stream], segID)
	} else {
		c.smallQ[stream] = append(c.smallQ[stream], segID)
	}
	c.segMu.Unlock()
}

func (c *NVMeCache) evictOneSegment(wantStream uint8, wantQueue QueueKind) bool {
	victimSeg, victimStream, fromQueue, ok := c.pickVictimSegment(wantStream, wantQueue)
	if !ok {
		for i := range c.lanes {
			c.lanes[i].flushSync(false)
		}
		victimSeg, victimStream, fromQueue, ok = c.pickVictimSegment(wantStream, wantQueue)
	}
	if !ok {
		for i := range c.lanes {
			c.lanes[i].flushSync(true)
		}
		victimSeg, victimStream, fromQueue, ok = c.pickVictimSegment(wantStream, wantQueue)
		if !ok {
			return false
		}
	}

	c.processEvictedSegment(victimSeg, victimStream, fromQueue)
	return true
}

func (c *NVMeCache) pickVictimSegment(wantStream uint8, wantQueue QueueKind) (segID uint16, victimStream uint8, fromQueue QueueKind, ok bool) {
	c.segMu.Lock()
	defer c.segMu.Unlock()

	effMax := int(c.effectiveMaxSeg.Load())
	usable := max(1, effMax-c.spareReserveFor(effMax))
	floorA := max(1, (usable*30+99)/100)
	if usable >= 4 && floorA < 2 {
		floorA = 2
	}
	minB := min(2, max(1, usable-floorA))

	hasSealed := func(s uint8) bool {
		return len(c.smallQ[s])+len(c.mainQ[s]) > 0
	}

	var chooseStream uint8
	if wantStream == StreamHotControl {
		switch {
		case c.inUseCount[StreamHotControl] < floorA && hasSealed(StreamData):
			chooseStream = StreamData
		case hasSealed(StreamHotControl):
			chooseStream = StreamHotControl
		case hasSealed(StreamData):
			chooseStream = StreamData
		default:
			return 0, 0, QueueNone, false
		}
	} else {
		switch {
		case c.inUseCount[StreamData] < minB && c.inUseCount[StreamHotControl] > floorA && hasSealed(StreamHotControl):
			chooseStream = StreamHotControl
		case wantQueue == QueueMain && c.inUseCount[StreamHotControl] > floorA && hasSealed(StreamHotControl):
			chooseStream = StreamHotControl
		case hasSealed(StreamData):
			chooseStream = StreamData
		case c.inUseCount[StreamHotControl] > floorA && hasSealed(StreamHotControl):
			chooseStream = StreamHotControl
		default:
			return 0, 0, QueueNone, false
		}
	}

	smallThresh := 1
	if c.inUseCount[chooseStream] > 4 {
		smallThresh = max(2, c.inUseCount[chooseStream]/10)
	}
	preferSmall := len(c.smallQ[chooseStream]) >= smallThresh || len(c.mainQ[chooseStream]) == 0
	if preferSmall && len(c.smallQ[chooseStream]) > 0 {
		segID = c.smallQ[chooseStream][0]
		copy(c.smallQ[chooseStream], c.smallQ[chooseStream][1:])
		c.smallQ[chooseStream] = c.smallQ[chooseStream][:len(c.smallQ[chooseStream])-1]
		return segID, chooseStream, QueueSmall, true
	}
	if len(c.mainQ[chooseStream]) > 0 {
		segID = c.mainQ[chooseStream][0]
		copy(c.mainQ[chooseStream], c.mainQ[chooseStream][1:])
		c.mainQ[chooseStream] = c.mainQ[chooseStream][:len(c.mainQ[chooseStream])-1]
		return segID, chooseStream, QueueMain, true
	}
	return 0, 0, QueueNone, false
}

type promoteCandidate struct {
	desc     slotDesc
	freq     uint8
	score    int
	slotSize int64
}

func (c *NVMeCache) processEvictedSegment(segID uint16, stream uint8, fromQueue QueueKind) {
	slot := &c.segs[segID]
	victimGen := slot.gen.Load()
	victimGen32 := uint32(victimGen)
	effMax := int(c.effectiveMaxSeg.Load())
	canReinsert := effMax >= 4

	var descs []slotDesc
	tbuf, err := c.readPool.Get(context.Background(), segTrailerBytes, "")
	if err == nil {
		if h, herr := c.acquireSegHandle(segID, false); herr == nil {
			perr := c.preadSeg(segID, h, tbuf.Bytes[:segTrailerBytes], c.segmentBytes-segTrailerBytes)
			c.releaseSegHandle(segID)
			if perr == nil {
				if hdr, parsed, derr := decodeSegTrailer(tbuf.Bytes[:segTrailerBytes], uint32(segID), c.maxPayloadPages, nil); derr == nil && hdr.Generation == victimGen {
					descs = parsed
				}
			}
		}
		c.readPool.Put(tbuf)
	}

	if len(descs) == 0 {
		// Fallback sweep if trailer could not be read cleanly.
		for i := range c.shards {
			c.shards[i].deleteBySegID(segID)
		}
	} else if fromQueue == QueueSmall {
		mainLane := &c.lanes[laneIndex(stream, QueueMain)]
		var rbuf *mem.AlignedBuf
		for _, d := range descs {
			hash := d.Key.Hash()
			objFP := objectFingerprint(d.Key.ObjIDLo, d.Key.ObjIDHi)
			freq, live := c.shards[d.Key.Shard()].inspectSlot(hash, objFP, segID, d.PageOffset, victimGen32)
			if !live {
				continue
			}
			if freq > 0 && canReinsert {
				if c.copySlotToMain(segID, victimGen32, d, 0, mainLane, &rbuf) {
					c.promotions[stream].Add(1)
					continue
				}
			}
			if c.indexDeleteIfMatch(d.Key, segID, d.PageOffset, victimGen32) {
				c.evictions[stream][0].Add(1)
				c.ghost[stream].record(hash)
			}
		}
		if rbuf != nil {
			c.readPool.Put(rbuf)
		}
		mainLane.flushSync(false)
	} else {
		// Main eviction: cap lazy second-chance reinsertion at 30% of segmentBytes
		// to bound flash Write Amplification Factor <= 1.4.
		reinsertBudget := (c.segmentBytes * 30) / 100
		if !canReinsert {
			reinsertBudget = 0
		}
		var hotCands []promoteCandidate
		for _, d := range descs {
			hash := d.Key.Hash()
			objFP := objectFingerprint(d.Key.ObjIDLo, d.Key.ObjIDHi)
			freq, live := c.shards[d.Key.Shard()].inspectSlot(hash, objFP, segID, d.PageOffset, victimGen32)
			if !live {
				continue
			}
			if freq == 0 || reinsertBudget == 0 {
				if c.indexDeleteIfMatch(d.Key, segID, d.PageOffset, victimGen32) {
					c.evictions[stream][1].Add(1)
				}
				continue
			}
			hotCands = append(hotCands, promoteCandidate{
				desc:     d,
				freq:     freq,
				score:    int(freq)*4 + int(d.Key.Class),
				slotSize: int64(align4K(slotHeaderSize + int(d.DataLen))),
			})
		}

		if len(hotCands) > 1 {
			slices.SortFunc(hotCands, func(a, b promoteCandidate) int {
				if a.score != b.score {
					return cmp.Compare(b.score, a.score)
				}
				return cmp.Compare(a.desc.PageOffset, b.desc.PageOffset)
			})
		}

		mainLane := &c.lanes[laneIndex(stream, QueueMain)]
		var (
			usedReinsert int64
			rbuf         *mem.AlignedBuf
		)
		for _, cand := range hotCands {
			if usedReinsert+cand.slotSize <= reinsertBudget {
				if c.copySlotToMain(segID, victimGen32, cand.desc, cand.freq-1, mainLane, &rbuf) {
					usedReinsert += cand.slotSize
					c.reinsertions[stream].Add(1)
					continue
				}
			}
			if c.indexDeleteIfMatch(cand.desc.Key, segID, cand.desc.PageOffset, victimGen32) {
				c.evictions[stream][1].Add(1)
			}
		}
		if rbuf != nil {
			c.readPool.Put(rbuf)
		}
		mainLane.flushSync(false)
	}

	// Bump generation BEFORE making segID reusable so any concurrent pread
	// detects generation rollover deterministically.
	newGen := c.nextGen.Add(1)
	if uint32(newGen) == 0 {
		newGen = c.nextGen.Add(1)
	}
	slot.gen.Store(newGen)
	slot.queue.Store(uint32(QueueNone))

	c.segMu.Lock()
	if c.inUseCount[stream] > 0 {
		c.inUseCount[stream]--
	}
	if slot.allocated.Load() {
		c.reuseFree = append(c.reuseFree, segID)
	} else {
		c.unallocIDs = append(c.unallocIDs, segID)
	}
	c.segMu.Unlock()
}

func (c *NVMeCache) copySlotToMain(
	segID uint16,
	victimGen32 uint32,
	d slotDesc,
	nextFreq uint8,
	mainLane *streamLaneWriter,
	rbuf **mem.AlignedBuf,
) bool {
	readBytes := align4K(slotHeaderSize + int(d.DataLen))
	if *rbuf == nil || len((*rbuf).Bytes) < readBytes {
		if *rbuf != nil {
			c.readPool.Put(*rbuf)
			*rbuf = nil
		}
		ab, err := c.readPool.Get(context.Background(), max(readBytes, DataSlotBytes+nvmePageSize), "")
		if err != nil {
			return false
		}
		*rbuf = ab
	}

	h, err := c.acquireSegHandle(segID, false)
	if err != nil {
		return false
	}
	perr := c.preadSeg(segID, h, (*rbuf).Bytes[:readBytes], int64(d.PageOffset)*nvmePageSize)
	c.releaseSegHandle(segID)
	if perr != nil {
		return false
	}
	if verifySlot((*rbuf).Bytes[:readBytes], victimGen32, d.Key, d.DataLen) != slotVerifyOK {
		return false
	}

	payload := (*rbuf).Bytes[slotHeaderSize : slotHeaderSize+int(d.DataLen)]
	return mainLane.appendSlot(d.Key, payload, nextFreq, true, false)
}

// --- Disk Space Governance Coordinated with pkg/database/space.go ---

func (c *NVMeCache) canAllocateNewSegmentFile() bool {
	freeBytes, totalBytes, err := c.statFSFn(c.dir)
	if err != nil {
		return true
	}
	headroom := computeVolumeHeadroom(totalBytes, c.cfgHeadroom)
	if headroom == 0 && c.minFreeSpace == 0 {
		return true
	}
	reqFree := uint64(c.minFreeSpace) + headroom
	return freeBytes >= reqFree+uint64(c.segmentBytes)
}

func (c *NVMeCache) runSpaceWatchdog() {
	defer close(c.spaceDoneCh)
	ticker := time.NewTicker(c.spaceCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.spaceStopCh:
			return
		case <-ticker.C:
			c.checkAndEnforceSpace()
		}
	}
}

// CheckSpace runs an immediate volume free-space check and proactively shrinks
// and unlinks tail L2 segments if free space is below MinFreeSpace + headroom.
func (c *NVMeCache) CheckSpace() {
	if c == nil || c.closed.Load() {
		return
	}
	c.checkAndEnforceSpace()
}

func (c *NVMeCache) checkAndEnforceSpace() {
	freeBytes, totalBytes, err := c.statFSFn(c.dir)
	if err != nil {
		return
	}
	headroom := computeVolumeHeadroom(totalBytes, c.cfgHeadroom)
	reqFree := uint64(c.minFreeSpace) + headroom

	// Recompute effective segment cap from current totalBytes and headroom.
	if totalBytes > 0 && (headroom > 0 || c.minFreeSpace > 0) {
		var eff int
		if totalBytes > reqFree {
			// Account for bytes already allocated by L2 on this volume when
			// computing L2's ceiling from current freeBytes + our own footprint.
			ourBytes := uint64(max(int64(0), c.allocatedFiles.Load())) * uint64(c.segmentBytes)
			availForL2 := uint64(0)
			if freeBytes+ourBytes > reqFree {
				availForL2 = freeBytes + ourBytes - reqFree
			}
			volCap := min(totalBytes-reqFree, availForL2)
			eff = int(min(uint64(c.maxSegments), volCap/uint64(c.segmentBytes)))
		}
		c.effectiveMaxSeg.Store(int32(eff))
	}

	if (headroom > 0 || c.minFreeSpace > 0) && freeBytes < reqFree {
		deficit := reqFree - freeBytes
		toDrop := int((deficit + uint64(c.segmentBytes) - 1) / uint64(c.segmentBytes))
		if toDrop > 0 {
			c.dropAndUnlinkSegments(toDrop, true)
		}
	}
}

func (c *NVMeCache) handleDiskFull() {
	c.pauseUntilNs.Store(c.now().Add(c.pauseDuration).UnixNano())
	alloc := int(c.allocatedFiles.Load())
	if alloc <= 0 {
		return
	}
	toDrop := max(1, (alloc+9)/10) // Drop 10% of allocated segments immediately
	c.dropAndUnlinkSegments(toDrop, false)
}

// dropAndUnlinkSegments evicts and unlinks up to count allocated segments in
// priority order: idle reuseFree -> Stream B Small -> Stream B Main ->
// Stream A Small -> Stream A Main.
func (c *NVMeCache) dropAndUnlinkSegments(count int, canSealActive bool) int {
	dropped := 0
	sealedOnce := false
	for dropped < count {
		var (
			segID     uint16
			hasVictim bool
			wasInUse  bool
			vStream   uint8
		)

		c.segMu.Lock()
		if len(c.reuseFree) > 0 {
			last := len(c.reuseFree) - 1
			segID = c.reuseFree[last]
			c.reuseFree = c.reuseFree[:last]
			hasVictim = true
		} else {
			order := [4]struct {
				stream uint8
				small  bool
			}{
				{StreamData, true},
				{StreamData, false},
				{StreamHotControl, true},
				{StreamHotControl, false},
			}
			for _, o := range order {
				q := &c.mainQ[o.stream]
				if o.small {
					q = &c.smallQ[o.stream]
				}
				if len(*q) > 0 {
					segID = (*q)[0]
					copy(*q, (*q)[1:])
					*q = (*q)[:len(*q)-1]
					hasVictim = true
					wasInUse = true
					vStream = o.stream
					break
				}
			}
		}
		if hasVictim && wasInUse && c.inUseCount[vStream] > 0 {
			c.inUseCount[vStream]--
		}
		c.segMu.Unlock()

		if !hasVictim {
			if canSealActive && !sealedOnce {
				sealedOnce = true
				for i := range c.lanes {
					c.lanes[i].flushSync(true)
				}
				continue
			}
			break
		}

		// Invalidate racing readers and remove all L2Index entries pointing to segID.
		slot := &c.segs[segID]
		newGen := c.nextGen.Add(1)
		if uint32(newGen) == 0 {
			newGen = c.nextGen.Add(1)
		}
		slot.gen.Store(newGen)
		slot.queue.Store(uint32(QueueNone))
		if wasInUse {
			for i := range c.shards {
				c.shards[i].deleteBySegID(segID)
			}
		}

		c.closeSegSlot(segID, true)
		c.shrunkSegs.Add(1)

		c.segMu.Lock()
		c.unallocIDs = append(c.unallocIDs, segID)
		c.segMu.Unlock()

		dropped++
	}
	return dropped
}

// --- Warm Boot (index.snap < 200 ms) & Parallel Crash Rebuild (< 400 ms) ---

func (c *NVMeCache) writeSnapshot() error {
	snapPath := filepath.Join(c.dir, "index.snap")
	tmpPath := snapPath + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(f, 4<<20)

	var hdr [snapHeaderBytes]byte
	g0Len := len(c.ghost[0].slots)
	g1Len := len(c.ghost[1].slots)
	binary.LittleEndian.PutUint32(hdr[0:4], snapMagic)
	binary.LittleEndian.PutUint32(hdr[4:8], snapVersion)
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(c.segmentBytes))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(c.segs)))
	binary.LittleEndian.PutUint32(hdr[20:24], NumShards)
	binary.LittleEndian.PutUint64(hdr[24:32], c.nextGen.Load())
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(g0Len))
	binary.LittleEndian.PutUint32(hdr[36:40], uint32(g1Len))
	binary.LittleEndian.PutUint32(hdr[60:64], crc32.Checksum(hdr[0:60], crc32cTable))

	if _, err := bw.Write(hdr[:]); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}

	bodyCRC := crc32.New(crc32cTable)
	writeChecked := func(p []byte) error {
		if _, err := bw.Write(p); err != nil {
			return err
		}
		_, _ = bodyCRC.Write(p)
		return nil
	}

	// Build segment state + FIFO order map.
	c.segMu.Lock()
	segState := make([]uint8, len(c.segs))
	segOrder := make([]uint32, len(c.segs))
	for _, id := range c.reuseFree {
		segState[id] = snapSegFree
	}
	for stream := range uint8(numNVMeStreams) {
		for rank, id := range c.smallQ[stream] {
			segState[id] = snapSegSmall
			segOrder[id] = uint32(rank + 1)
		}
		for rank, id := range c.mainQ[stream] {
			segState[id] = snapSegMain
			segOrder[id] = uint32(rank + 1)
		}
	}
	c.segMu.Unlock()

	var rec [snapSegRecordBytes]byte
	for i := range c.segs {
		st := segState[i]
		if st == snapSegUnallocated && c.segs[i].allocated.Load() {
			st = snapSegFree
		}
		clear(rec[:])
		binary.LittleEndian.PutUint64(rec[0:8], c.segs[i].gen.Load())
		binary.LittleEndian.PutUint32(rec[8:12], segOrder[i])
		binary.LittleEndian.PutUint16(rec[12:14], uint16(i))
		rec[14] = uint8(c.segs[i].stream.Load() & 1)
		rec[15] = st
		if err := writeChecked(rec[:]); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}

	var wordBuf [8]byte
	for stream := range numNVMeStreams {
		for i := range c.ghost[stream].slots {
			binary.LittleEndian.PutUint64(wordBuf[:], c.ghost[stream].slots[i].Load())
			if err := writeChecked(wordBuf[:]); err != nil {
				_ = f.Close()
				_ = os.Remove(tmpPath)
				return err
			}
		}
	}

	var cntBuf [4]byte
	var entBuf [32]byte
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		binary.LittleEndian.PutUint32(cntBuf[:], uint32(s.count))
		if err := writeChecked(cntBuf[:]); err != nil {
			s.mu.RUnlock()
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
		written := 0
		for j := range s.table {
			e := &s.table[j]
			if e.keyHash == 0 {
				continue
			}
			binary.LittleEndian.PutUint64(entBuf[0:8], e.keyHash)
			binary.LittleEndian.PutUint64(entBuf[8:16], e.objFP)
			binary.LittleEndian.PutUint32(entBuf[16:20], e.dataLen)
			binary.LittleEndian.PutUint32(entBuf[20:24], e.gen)
			binary.LittleEndian.PutUint16(entBuf[24:26], e.segID)
			binary.LittleEndian.PutUint16(entBuf[26:28], e.pageOff)
			binary.LittleEndian.PutUint32(entBuf[28:32], e.meta.Load())
			if err := writeChecked(entBuf[:]); err != nil {
				s.mu.RUnlock()
				_ = f.Close()
				_ = os.Remove(tmpPath)
				return err
			}
			written++
		}
		s.mu.RUnlock()
		if written != s.count {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return errCorruptSnapshot
		}
	}

	var crcTrailer [4]byte
	binary.LittleEndian.PutUint32(crcTrailer[:], bodyCRC.Sum32())
	if _, err := bw.Write(crcTrailer[:]); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, snapPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	_ = fsyncDir(c.dir)
	return nil
}

func (c *NVMeCache) tryLoadSnapshot() (bool, error) {
	snapPath := filepath.Join(c.dir, "index.snap")
	raw, err := os.ReadFile(snapPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		_ = os.Remove(snapPath)
		return false, err
	}
	// Always unlink index.snap immediately on startup so an unclean SIGKILL
	// during the new session cannot replay a stale snapshot on next boot.
	_ = os.Remove(snapPath)

	if len(raw) < snapHeaderBytes+4 {
		return false, errCorruptSnapshot
	}
	if binary.LittleEndian.Uint32(raw[0:4]) != snapMagic ||
		binary.LittleEndian.Uint32(raw[4:8]) != snapVersion {
		return false, errCorruptSnapshot
	}
	if crc32.Checksum(raw[0:60], crc32cTable) != binary.LittleEndian.Uint32(raw[60:64]) {
		return false, errCorruptSnapshot
	}

	snapSegBytes := int64(binary.LittleEndian.Uint64(raw[8:16]))
	numSegs := int(binary.LittleEndian.Uint32(raw[16:20]))
	numShards := int(binary.LittleEndian.Uint32(raw[20:24]))
	nextGen := binary.LittleEndian.Uint64(raw[24:32])
	g0Words := int(binary.LittleEndian.Uint32(raw[32:36]))
	g1Words := int(binary.LittleEndian.Uint32(raw[36:40]))
	if snapSegBytes != c.segmentBytes || numShards != NumShards || numSegs <= 0 || numSegs > c.maxSegments || nextGen == 0 {
		return false, errCorruptSnapshot
	}

	body := raw[snapHeaderBytes : len(raw)-4]
	wantBodyCRC := binary.LittleEndian.Uint32(raw[len(raw)-4:])
	if crc32.Checksum(body, crc32cTable) != wantBodyCRC {
		return false, errCorruptSnapshot
	}

	minBodyLen := numSegs*snapSegRecordBytes + (g0Words+g1Words)*8 + NumShards*4
	if len(body) < minBodyLen {
		return false, errCorruptSnapshot
	}

	diskFiles, _, err := c.scanDiskSegmentFiles()
	if err != nil {
		return false, err
	}

	type orderedSeg struct {
		segID uint16
		order uint32
	}
	var (
		smallOrd [numNVMeStreams][]orderedSeg
		mainOrd  [numNVMeStreams][]orderedSeg
		reuse    []uint16
		allocCnt int64
	)
	seenOnSnap := make([]bool, c.maxSegments)

	pos := 0
	for i := range numSegs {
		rec := body[pos : pos+snapSegRecordBytes]
		pos += snapSegRecordBytes

		gen := binary.LittleEndian.Uint64(rec[0:8])
		order := binary.LittleEndian.Uint32(rec[8:12])
		segID := binary.LittleEndian.Uint16(rec[12:14])
		stream := rec[14] & 1
		state := rec[15]
		if int(segID) != i {
			return false, errCorruptSnapshot
		}
		seenOnSnap[segID] = true

		switch state {
		case snapSegSmall, snapSegMain:
			if !diskFiles[segID] || gen == 0 {
				return false, errCorruptSnapshot
			}
			c.segs[segID].allocated.Store(true)
			c.segs[segID].gen.Store(gen)
			c.segs[segID].stream.Store(uint32(stream))
			allocCnt++
			c.inUseCount[stream]++
			if state == snapSegMain {
				c.segs[segID].queue.Store(uint32(QueueMain))
				mainOrd[stream] = append(mainOrd[stream], orderedSeg{segID: segID, order: order})
			} else {
				c.segs[segID].queue.Store(uint32(QueueSmall))
				smallOrd[stream] = append(smallOrd[stream], orderedSeg{segID: segID, order: order})
			}
		case snapSegFree:
			if diskFiles[segID] {
				c.segs[segID].allocated.Store(true)
				c.segs[segID].gen.Store(gen)
				reuse = append(reuse, segID)
				allocCnt++
			}
		}
	}

	// Restore ghost rings.
	for stream, words := range [2]int{g0Words, g1Words} {
		byteLen := words * 8
		if pos+byteLen > len(body) {
			return false, errCorruptSnapshot
		}
		chunk := body[pos : pos+byteLen]
		pos += byteLen
		limit := min(words, len(c.ghost[stream].slots))
		for w := range limit {
			v := binary.LittleEndian.Uint64(chunk[w*8 : w*8+8])
			if v != 0 {
				c.ghost[stream].slots[w].Store(v)
			}
		}
	}

	// Locate the 64 shard slices inside body first, then populate 8 shards per worker in parallel.
	var shardSlices [NumShards][]byte
	var shardCounts [NumShards]int
	for i := range NumShards {
		if pos+4 > len(body) {
			return false, errCorruptSnapshot
		}
		cnt := int(binary.LittleEndian.Uint32(body[pos : pos+4]))
		pos += 4
		byteLen := cnt * 32
		if cnt < 0 || pos+byteLen > len(body) {
			return false, errCorruptSnapshot
		}
		shardCounts[i] = cnt
		shardSlices[i] = body[pos : pos+byteLen]
		pos += byteLen
	}
	if pos != len(body) {
		return false, errCorruptSnapshot
	}

	var wg sync.WaitGroup
	const snapWorkers = 8
	wg.Add(snapWorkers)
	for w := range snapWorkers {
		go func(workerID int) {
			defer wg.Done()
			startShard := workerID * (NumShards / snapWorkers)
			endShard := startShard + (NumShards / snapWorkers)
			for si := startShard; si < endShard; si++ {
				cnt := shardCounts[si]
				if cnt == 0 {
					continue
				}
				sh := &c.shards[si]
				wantCap := nextPow2(max(64, (cnt*l2MaxLoadDen)/l2MaxLoadNum+1))
				if len(sh.table) < wantCap {
					sh.table = make([]l2Entry, wantCap)
					sh.growAt = (wantCap * l2MaxLoadNum) / l2MaxLoadDen
				}
				tab := sh.table
				mask := len(tab) - 1
				data := shardSlices[si]
				var classBytes [numPriorityClasses]int64
				loadedCnt := 0
				for off := 0; off < len(data); off += 32 {
					rec := data[off : off+32]
					kh := binary.LittleEndian.Uint64(rec[0:8])
					if kh == 0 {
						continue
					}
					segID := binary.LittleEndian.Uint16(rec[24:26])
					if int(segID) >= numSegs || !c.segs[segID].allocated.Load() {
						continue
					}
					idx := int(kh) & mask
					for tab[idx].keyHash != 0 {
						idx = (idx + 1) & mask
					}
					e := &tab[idx]
					e.keyHash = kh
					e.objFP = binary.LittleEndian.Uint64(rec[8:16])
					e.dataLen = binary.LittleEndian.Uint32(rec[16:20])
					e.gen = binary.LittleEndian.Uint32(rec[20:24])
					e.segID = segID
					e.pageOff = binary.LittleEndian.Uint16(rec[26:28])
					meta := binary.LittleEndian.Uint32(rec[28:32])
					e.meta.Store(meta)
					_, cls := unpackL2Meta(meta)
					classBytes[cls&3] += int64(e.dataLen)
					loadedCnt++
				}
				sh.count = loadedCnt
				for cls := range numPriorityClasses {
					sh.classB[cls].Store(classBytes[cls])
				}
			}
		}(w)
	}
	wg.Wait()

	for stream := range numNVMeStreams {
		slices.SortFunc(smallOrd[stream], func(a, b orderedSeg) int { return cmp.Compare(a.order, b.order) })
		slices.SortFunc(mainOrd[stream], func(a, b orderedSeg) int { return cmp.Compare(a.order, b.order) })
		c.smallQ[stream] = make([]uint16, len(smallOrd[stream]))
		for i, o := range smallOrd[stream] {
			c.smallQ[stream][i] = o.segID
		}
		c.mainQ[stream] = make([]uint16, len(mainOrd[stream]))
		for i, o := range mainOrd[stream] {
			c.mainQ[stream][i] = o.segID
		}
	}

	// Account for any extra disk files beyond numSegs or unreferenced in snapshot.
	var unalloc []uint16
	for i := c.maxSegments - 1; i >= 0; i-- {
		id := uint16(i)
		if c.segs[id].allocated.Load() {
			continue
		}
		if diskFiles[id] {
			c.segs[id].allocated.Store(true)
			reuse = append(reuse, id)
			allocCnt++
		} else {
			unalloc = append(unalloc, id)
		}
		_ = seenOnSnap
	}

	c.reuseFree = reuse
	c.unallocIDs = unalloc
	c.allocatedFiles.Store(allocCnt)
	c.nextGen.Store(max(uint64(1), nextGen))
	c.loadedFromSnap = true
	return true, nil
}

func (c *NVMeCache) scanDiskSegmentFiles() ([]bool, int, error) {
	df, err := os.Open(c.dir)
	if err != nil {
		return nil, 0, err
	}
	names, err := df.Readdirnames(-1)
	_ = df.Close()
	if err != nil {
		return nil, 0, err
	}
	valid := make([]bool, c.maxSegments)
	count := 0
	for _, name := range names {
		segID, ok := parseSegFileName(name)
		if !ok {
			continue
		}
		if int(segID) >= c.maxSegments {
			_ = os.Remove(filepath.Join(c.dir, name))
			continue
		}
		if !valid[segID] {
			valid[segID] = true
			count++
		}
	}
	return valid, count, nil
}

func (c *NVMeCache) rebuildFromSegments() error {
	// Reset shard and queue state in case a partial snapshot load failed midway.
	for i := range c.shards {
		clear(c.shards[i].table)
		c.shards[i].count = 0
		for cls := range numPriorityClasses {
			c.shards[i].classB[cls].Store(0)
		}
	}
	c.inUseCount = [numNVMeStreams]int{}
	c.smallQ = [numNVMeStreams][]uint16{}
	c.mainQ = [numNVMeStreams][]uint16{}
	c.reuseFree = nil
	c.unallocIDs = nil

	diskFiles, presentCount, err := c.scanDiskSegmentFiles()
	if err != nil {
		return err
	}
	if presentCount == 0 {
		c.unallocIDs = make([]uint16, c.maxSegments)
		for i := range c.maxSegments {
			c.unallocIDs[i] = uint16(c.maxSegments - 1 - i)
		}
		c.allocatedFiles.Store(0)
		return nil
	}

	presentIDs := make([]uint16, 0, presentCount)
	for id, exists := range diskFiles {
		if exists {
			presentIDs = append(presentIDs, uint16(id))
			c.segs[id].allocated.Store(true)
		}
	}
	c.allocatedFiles.Store(int64(len(presentIDs)))

	type rebuiltSeg struct {
		segID uint16
		hdr   segTrailerHeader
		descs []slotDesc
		valid bool
	}
	results := make([]rebuiltSeg, len(presentIDs))

	workers := min(len(presentIDs), c.rebuildWorkers)
	var cursor atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			tbuf, berr := c.readPool.Get(context.Background(), segTrailerBytes, "")
			if berr != nil {
				return
			}
			defer c.readPool.Put(tbuf)

			// Worker-local chunked arena avoids 16,384 separate slice allocations
			// across a 1 TiB segment rebuild while keeping open FDs <= workers.
			arena := make([]slotDesc, 0, 4096)

			for {
				idx := int(cursor.Add(1) - 1)
				if idx >= len(presentIDs) {
					return
				}
				segID := presentIDs[idx]
				results[idx].segID = segID

				h, _, herr := openRawSegmentFile(c.segPath(segID), c.segmentBytes, c.directIO, false)
				if herr != nil {
					continue
				}
				perr := c.preadSeg(segID, h, tbuf.Bytes[:segTrailerBytes], c.segmentBytes-segTrailerBytes)
				_ = closeRawSegmentFile(h)
				if perr != nil {
					continue
				}

				if cap(arena)-len(arena) < maxSlotDescs {
					arena = make([]slotDesc, 0, max(4096, maxSlotDescs*4))
				}
				base := len(arena)
				hdr, parsed, derr := decodeSegTrailer(
					tbuf.Bytes[:segTrailerBytes],
					uint32(segID),
					c.maxPayloadPages,
					arena[base:base],
				)
				if derr != nil || len(parsed) == 0 {
					continue
				}
				arena = arena[:base+len(parsed)]
				results[idx].hdr = hdr
				results[idx].descs = arena[base : base+len(parsed) : base+len(parsed)]
				results[idx].valid = true
			}
		}()
	}
	wg.Wait()

	var (
		sealed []rebuiltSeg
		maxGen uint64 = 1
	)
	for _, res := range results {
		if !res.valid {
			c.reuseFree = append(c.reuseFree, res.segID)
			continue
		}
		if res.hdr.Generation > maxGen {
			maxGen = res.hdr.Generation
		}
		sealed = append(sealed, res)
	}

	// Sort valid sealed segments in ascending Generation order so newer block
	// versions deterministically overwrite older generations during replay.
	slices.SortFunc(sealed, func(a, b rebuiltSeg) int {
		if a.hdr.Generation != b.hdr.Generation {
			return cmp.Compare(a.hdr.Generation, b.hdr.Generation)
		}
		return cmp.Compare(a.segID, b.segID)
	})

	for _, seg := range sealed {
		stream := seg.hdr.Stream & 1
		c.segs[seg.segID].gen.Store(seg.hdr.Generation)
		c.segs[seg.segID].stream.Store(uint32(stream))
		c.segs[seg.segID].queue.Store(uint32(seg.hdr.Queue))
		c.inUseCount[stream]++
		if seg.hdr.Queue == QueueMain {
			c.mainQ[stream] = append(c.mainQ[stream], seg.segID)
		} else {
			c.smallQ[stream] = append(c.smallQ[stream], seg.segID)
		}
	}

	// Partition the 64 shards across 8 workers so each worker replays sealed
	// segments in strict ascending Generation order into its own disjoint shards
	// with zero lock contention.
	if len(sealed) > 0 {
		const replayWorkers = 8
		wg.Add(replayWorkers)
		for w := range replayWorkers {
			go func(workerID int) {
				defer wg.Done()
				startShard := workerID * (NumShards / replayWorkers)
				endShard := startShard + (NumShards / replayWorkers)

				// Pre-count upper bound per shard to size tables in one allocation.
				var shardEst [NumShards / replayWorkers]int
				for _, seg := range sealed {
					for i := range seg.descs {
						sh := seg.descs[i].Key.Shard()
						if sh >= startShard && sh < endShard {
							shardEst[sh-startShard]++
						}
					}
				}
				for localIdx, est := range shardEst {
					if est == 0 {
						continue
					}
					sh := &c.shards[startShard+localIdx]
					wantCap := nextPow2(max(64, (est*l2MaxLoadDen)/l2MaxLoadNum+1))
					if len(sh.table) < wantCap {
						sh.table = make([]l2Entry, wantCap)
						sh.growAt = (wantCap * l2MaxLoadNum) / l2MaxLoadDen
					}
				}

				for _, seg := range sealed {
					gen32 := uint32(seg.hdr.Generation)
					for i := range seg.descs {
						d := &seg.descs[i]
						shIdx := d.Key.Shard()
						if shIdx < startShard || shIdx >= endShard {
							continue
						}
						c.replayInsertSingleThread(&c.shards[shIdx], d.Key, seg.segID, d.PageOffset, d.DataLen, gen32)
					}
				}
			}(w)
		}
		wg.Wait()
	}

	for i := c.maxSegments - 1; i >= 0; i-- {
		id := uint16(i)
		if !c.segs[id].allocated.Load() {
			c.unallocIDs = append(c.unallocIDs, id)
		}
	}

	c.nextGen.Store(maxGen + 1)
	c.rebuiltFromCrash = true
	return nil
}

func (c *NVMeCache) replayInsertSingleThread(s *l2Shard, key BlockKey, segID uint16, pageOff uint16, dataLen uint32, gen uint32) {
	cls := key.Class & 3
	hash := key.Hash()
	objFP := objectFingerprint(key.ObjIDLo, key.ObjIDHi)
	if s.count >= s.growAt {
		s.growLocked(max(64, len(s.table)*2))
	}
	tab := s.table
	if len(tab) == 0 {
		return
	}
	mask := uint(len(tab) - 1)
	idx := uint(hash)
	for {
		e := &tab[idx&mask]
		if e.keyHash == 0 {
			e.keyHash = hash
			e.objFP = objFP
			e.dataLen = dataLen
			e.gen = gen
			e.segID = segID
			e.pageOff = pageOff
			e.meta.Store(packL2Meta(0, cls))
			s.count++
			s.classB[cls].Add(int64(dataLen))
			return
		}
		if e.keyHash == hash && e.objFP == objFP && e.dataLen == dataLen {
			_, oldCls := unpackL2Meta(e.meta.Load())
			if oldCls == cls {
				e.gen = gen
				e.segID = segID
				e.pageOff = pageOff
				return
			}
		}
		idx++
	}
}
