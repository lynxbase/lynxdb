// Package colstore keeps a table as a set of immutable columnar parts and
// lets readers scan a consistent snapshot of it while writers replace parts.
package colstore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
)

// Handle is a part that belongs to a table.
// For local mmap parts, Part is populated eagerly at offset 0 so local scans
// incur zero extra indirection or allocations. For cold S3/remote parts,
// Entry carries self-describing LXMF v1 metadata (MinTime, MaxTime, Rows,
// Size, ETag, TailHint) while Part is opened lazily on demand.
type Handle struct {
	*part.Part
	// PartMeta is zero for a part that no directory manages.
	PartMeta
	// Entry holds self-describing LXMF v1 manifest metadata for this part.
	Entry manifest.PartEntry
	// firstKey and lastKey cache immutable sort-key bounds flat on Handle so
	// MetaKeyBounds inlines without pointer indirection or allocations.
	firstKey string
	lastKey  string
	// IndexName optionally identifies the owning index for multi-index degraded-read warnings.
	IndexName string
	// Transient marks an ephemeral in-memory part built from unflushed write
	// buffers; result caches never store entries for transient parts.
	Transient bool

	lazyMu    sync.Mutex
	lazyOpen  func(ctx context.Context) (*part.Part, error)
	openLocal func(ctx context.Context) (*localMapping, error)
	opened    atomic.Pointer[part.Part]

	// Pooled local part state (nil for non-pooled / remote / transient handles).
	// pinState encodes mapping residency and active reader leases:
	//   0  = unmapped
	//   1  = mapped & resident in pool LRU, unpinned (evictable)
	//  >=2 = mapped & pinned by (pinState - 1) active leases
	//  -1  = claimed by evictor, awaiting unmap under lazyMu
	pool      *PartPool
	schema    *partSchema
	numBlocks atomic.Int32
	pinState  atomic.Int64
	lruRef    atomic.Bool
	inLRU     bool
	lruPrev   *Handle
	lruNext   *Handle
	mapping   *localMapping
	cacheID   atomic.Uint64

	// Mapped virtual address bounds of local mmap slices, stored as pointer-free
	// atomic uintptrs so SIGBUS recovery identifies the exact faulting part with
	// zero hot-path cost or GC scan overhead even under concurrent pool eviction.
	dataBase   atomic.Uintptr
	dataLen    atomic.Uintptr
	blocksBase atomic.Uintptr
	blocksLen  atomic.Uintptr

	damagedLogged atomic.Bool
	onDamaged     func(h *Handle, err *PartReadError)

	refs    atomic.Int64
	release func()
}

// NewHandle wraps p; release runs once, after the last version and snapshot
// referencing the part are gone, and is where a mapping is unmapped or a file
// deleted.
func NewHandle(p *part.Part, release func()) *Handle {
	h := &Handle{Part: p, release: release}
	h.numBlocks.Store(-1)
	if p != nil {
		h.opened.Store(p)
		h.cacheID.Store(p.CacheID())
		h.numBlocks.Store(int32(p.NumBlocks()))
		fk, lk := p.KeyRange()
		if len(fk) > 0 {
			h.firstKey = unsafe.String(unsafe.SliceData(fk), len(fk))
		}
		if len(lk) > 0 {
			h.lastKey = unsafe.String(unsafe.SliceData(lk), len(lk))
		}
	}

	return h
}

// newPooledHandle wraps an initially mapped local part managed by pool.
// firstKey, lastKey, numBlocks, and interned schema metadata are copied from
// the initial open so query compilation and metadata pruning never remap an
// evicted handle or alias its mmap.
func newPooledHandle(
	entry manifest.PartEntry,
	pool *PartPool,
	initial *localMapping,
	openLocal func(ctx context.Context) (*localMapping, error),
	release func(),
) *Handle {
	fk, lk := entry.KeyRange()
	h := &Handle{
		Part: initial.part,
		PartMeta: PartMeta{
			Run:       entry.Run,
			Tier:      entry.Tier,
			Partition: entry.Partition,
		},
		Entry:     entry,
		firstKey:  fk,
		lastKey:   lk,
		openLocal: openLocal,
		pool:      pool,
		schema:    pool.internSchema(initial.part),
		mapping:   initial,
		release:   release,
	}
	h.numBlocks.Store(int32(initial.part.NumBlocks()))
	h.opened.Store(initial.part)
	h.cacheID.Store(initial.part.CacheID())
	h.setMappedRanges(initial.data, initial.blocks)
	h.pinState.Store(1)
	h.lruRef.Store(true)
	pool.registerResident(h)
	return h
}

// NewLazyHandle creates a cold handle populated solely from LXMF v1 manifest
// metadata with 0 .part GETs at boot. openFn is invoked at most once when a
// query actually selects this part and calls EnsureOpen.
func NewLazyHandle(entry manifest.PartEntry, openFn func(ctx context.Context) (*part.Part, error), release func()) *Handle {
	fk, lk := entry.KeyRange()
	h := &Handle{
		PartMeta: PartMeta{
			Run:       entry.Run,
			Tier:      entry.Tier,
			Partition: entry.Partition,
		},
		Entry:    entry,
		firstKey: fk,
		lastKey:  lk,
		lazyOpen: openFn,
		release:  release,
	}
	h.numBlocks.Store(-1)
	return h
}

// Pin ensures h's underlying *part.Part is open and mapped, returning a
// PartLease that prevents pool eviction until Release is called.
//
// When the PartPool is bounded, single-part callers block on ctx if all
// max_mapped_parts slots are currently pinned, and pre-evict unpinned mappings
// before remapping cold parts. Callers that must hold multiple mappings
// simultaneously should use PinSoft or Snapshot.Scan's bounded windows.
//
// For non-pooled handles or resident pooled handles, the fast path executes
// with zero mutexes and zero heap allocations.
func (h *Handle) Pin(ctx context.Context) (*part.Part, PartLease, error) {
	if h.pool == nil {
		if p := h.opened.Load(); p != nil {
			return p, PartLease{}, nil
		}
		p, err := h.ensureOpenSlow(ctx)
		return p, PartLease{}, err
	}
	for {
		st := h.pinState.Load()
		if st >= 2 {
			if h.pinState.CompareAndSwap(st, st+1) {
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, nil
			}
			continue
		}
		if st == 1 {
			if !h.pool.bounded.Load() {
				if h.pinState.CompareAndSwap(1, 2) {
					h.pool.incPinned()
					if !h.lruRef.Load() {
						h.lruRef.Store(true)
					}
					return h.opened.Load(), PartLease{h: h}, nil
				}
				continue
			}
			if h.pool.tryPinOneSlot() {
				if h.pinState.CompareAndSwap(1, 2) {
					if !h.lruRef.Load() {
						h.lruRef.Store(true)
					}
					return h.opened.Load(), PartLease{h: h}, nil
				}
				h.pool.decPinned()
				continue
			}
			return h.pinSlow(ctx, false, false)
		}
		return h.pinSlow(ctx, false, false)
	}
}

// PinSoft ensures h is open and pinned without blocking on max_mapped_parts
// admission. It still pre-evicts unpinned LRU mappings before remapping, and
// records a soft-limit overshoot only when every resident mapping is actively
// pinned. Intended for multi-part operations (such as k-way merges) that must
// hold multiple handles open simultaneously without deadlocking.
func (h *Handle) PinSoft(ctx context.Context) (*part.Part, PartLease, error) {
	if h.pool == nil {
		if p := h.opened.Load(); p != nil {
			return p, PartLease{}, nil
		}
		p, err := h.ensureOpenSlow(ctx)
		return p, PartLease{}, err
	}
	for {
		st := h.pinState.Load()
		if st >= 2 {
			if h.pinState.CompareAndSwap(st, st+1) {
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, nil
			}
			continue
		}
		if st == 1 {
			if h.pinState.CompareAndSwap(1, 2) {
				h.pool.incPinned()
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, nil
			}
			continue
		}
		return h.pinSlow(ctx, true, false)
	}
}

// pinWithReservedSlot pins h consuming exactly 1 pre-reserved window slot from
// h.pool when hasReserved is true (releasing the slot on error or if h was
// already pinned by another reader).
func (h *Handle) pinWithReservedSlot(ctx context.Context, hasReserved bool) (*part.Part, PartLease, error) {
	if h.pool == nil {
		if p := h.opened.Load(); p != nil {
			return p, PartLease{}, nil
		}
		p, err := h.ensureOpenSlow(ctx)
		return p, PartLease{}, err
	}
	for {
		st := h.pinState.Load()
		if st >= 2 {
			if h.pinState.CompareAndSwap(st, st+1) {
				if hasReserved {
					h.pool.releaseReserved(1)
				}
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, nil
			}
			continue
		}
		if st == 1 {
			if h.pinState.CompareAndSwap(1, 2) {
				if hasReserved {
					h.pool.transferReservedToPinned()
				} else {
					h.pool.incPinned()
				}
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, nil
			}
			continue
		}
		return h.pinSlow(ctx, !hasReserved, hasReserved)
	}
}

// TryPin pins h only if its *part.Part is already open and resident without
// triggering disk or remote I/O or waiting on pool admission.
func (h *Handle) TryPin() (*part.Part, PartLease, bool) {
	if h.pool == nil {
		if p := h.opened.Load(); p != nil {
			return p, PartLease{}, true
		}
		return nil, PartLease{}, false
	}
	for {
		st := h.pinState.Load()
		if st <= 0 {
			return nil, PartLease{}, false
		}
		if st >= 2 {
			if h.pinState.CompareAndSwap(st, st+1) {
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, true
			}
			continue
		}
		if h.pool.bounded.Load() {
			if !h.pool.tryPinOneSlot() {
				return nil, PartLease{}, false
			}
			if h.pinState.CompareAndSwap(1, 2) {
				if !h.lruRef.Load() {
					h.lruRef.Store(true)
				}
				return h.opened.Load(), PartLease{h: h}, true
			}
			h.pool.decPinned()
			continue
		}
		if h.pinState.CompareAndSwap(1, 2) {
			h.pool.incPinned()
			if !h.lruRef.Load() {
				h.lruRef.Store(true)
			}
			return h.opened.Load(), PartLease{h: h}, true
		}
	}
}

func (h *Handle) pinSlow(ctx context.Context, allowOvershoot, hasReserved bool) (*part.Part, PartLease, error) {
	pool := h.pool
	reserved := hasReserved
	if !reserved {
		for {
			if st := h.pinState.Load(); st >= 2 {
				if h.pinState.CompareAndSwap(st, st+1) {
					if !h.lruRef.Load() {
						h.lruRef.Store(true)
					}
					return h.opened.Load(), PartLease{h: h}, nil
				}
				continue
			}
			if allowOvershoot {
				if pool.bounded.Load() {
					pool.reserveSoft(1)
					reserved = true
				}
				break
			}
			res, err := pool.acquireSingleSlot(ctx, h)
			if err != nil {
				return nil, PartLease{}, err
			}
			reserved = res
			if !reserved && h.pinState.Load() >= 2 {
				continue
			}
			break
		}
	}

	needOpen := false
	for {
		if !needOpen && h.pinState.Load() == 0 {
			pool.opening.Add(1)
			pool.makeRoomForMapping()
			needOpen = true
		}
		h.lazyMu.Lock()
		recheck := false
		for {
			st := h.pinState.Load()
			if st >= 2 {
				if h.pinState.CompareAndSwap(st, st+1) {
					if !h.lruRef.Load() {
						h.lruRef.Store(true)
					}
					p := h.opened.Load()
					h.lazyMu.Unlock()
					if needOpen {
						pool.opening.Add(-1)
					}
					if reserved {
						pool.releaseReserved(1)
					}
					return p, PartLease{h: h}, nil
				}
				continue
			}
			if st == 1 {
				if h.pinState.CompareAndSwap(1, 2) {
					if reserved {
						pool.transferReservedToPinned()
					} else {
						pool.incPinned()
					}
					if !h.lruRef.Load() {
						h.lruRef.Store(true)
					}
					p := h.opened.Load()
					h.lazyMu.Unlock()
					if needOpen {
						pool.opening.Add(-1)
					}
					return p, PartLease{h: h}, nil
				}
				continue
			}
			if st == -1 {
				// Evictor claimed 1 -> -1 before we took lazyMu, so mapping is still intact.
				// Reclaim it without unmapping and re-insert into the pool LRU.
				pool.mu.Lock()
				pool.insertLocked(h)
				pool.mu.Unlock()
				h.lruRef.Store(true)
				h.pinState.Store(2)
				if reserved {
					pool.transferReservedToPinned()
				} else {
					pool.incPinned()
				}
				p := h.opened.Load()
				h.lazyMu.Unlock()
				if needOpen {
					pool.opening.Add(-1)
				}
				return p, PartLease{h: h}, nil
			}
			// st == 0: ensure we pre-evicted outside lazyMu before opening.
			if !needOpen {
				h.lazyMu.Unlock()
				recheck = true
			}
			break
		}
		if recheck {
			continue
		}
		break
	}

	if h.openLocal == nil {
		h.lazyMu.Unlock()
		pool.opening.Add(-1)
		if reserved {
			pool.releaseReserved(1)
		}
		return nil, PartLease{}, part.ErrCorrupt
	}
	m, err := h.openLocal(ctx)
	if err != nil {
		h.lazyMu.Unlock()
		pool.opening.Add(-1)
		if reserved {
			pool.releaseReserved(1)
		}
		return nil, PartLease{}, err
	}
	if cid := h.cacheID.Load(); cid != 0 {
		m.part.SetCacheID(cid)
	} else {
		h.cacheID.Store(m.part.CacheID())
	}
	h.mapping = m
	h.Part = m.part
	h.setMappedRanges(m.data, m.blocks)
	h.opened.Store(m.part)
	h.lruRef.Store(true)
	curMapped := pool.mapped.Add(1)
	pool.recordPeakMapped(curMapped)
	pool.opening.Add(-1)
	pool.mu.Lock()
	pool.insertLocked(h)
	pool.mu.Unlock()
	h.pinState.Store(2)
	if reserved {
		pool.transferReservedToPinned()
	} else {
		pool.incPinned()
	}
	p := m.part
	h.lazyMu.Unlock()

	if pool.slotWaiters.Load() > 0 {
		pool.broadcastSlot()
	}
	if pool.overCap() {
		pool.evictIfOverCap()
	}
	return p, PartLease{h: h}, nil
}

//go:noinline
func (h *Handle) unpin() {
	if h.pinState.Add(-1) == 1 {
		h.unpinLast()
	}
}

func (h *Handle) unpinLast() {
	p := h.pool
	p.slots.Add(^uint64(0))
	if p.slotWaiters.Load() > 0 {
		p.broadcastSlot()
	}
	if p.overCap() {
		p.evictIfOverCap()
	}
}

func (h *Handle) evictMapped() bool {
	h.lazyMu.Lock()
	if h.pinState.Load() != -1 {
		h.lazyMu.Unlock()
		return false
	}
	h.unmapLocked()
	h.pinState.Store(0)
	h.pool.evictions.Add(1)
	h.lazyMu.Unlock()
	return true
}

func (h *Handle) unmapLocked() {
	h.opened.Store(nil)
	h.Part = nil
	h.clearMappedRanges()
	m := h.mapping
	h.mapping = nil
	if m != nil {
		m.close(h.pool)
		h.pool.mapped.Add(-1)
	}
}

func (h *Handle) retireFromPool() {
	h.pool.mu.Lock()
	h.pool.removeLocked(h)
	h.pool.mu.Unlock()

	h.lazyMu.Lock()
	if prev := h.pinState.Load(); prev != 0 {
		h.pinState.Store(-1)
		h.unmapLocked()
		h.pinState.Store(0)
		if prev >= 2 {
			h.pool.decPinned()
		}
	}
	h.lazyMu.Unlock()
}

func (h *Handle) releasePages() {
	p, lease, ok := h.TryPin()
	if !ok {
		return
	}
	defer lease.Release()
	if h.pool != nil {
		if m := h.mapping; m != nil {
			if m.data != nil {
				adviseDontNeed(m.data)
			}
			if m.blocks != nil {
				adviseDontNeed(m.blocks)
			}
		}
	}
	p.ForgetReadAhead()
}

// MetaCacheID returns the stable cache identifier of h without opening or
// dereferencing an evicted mapping.
func (h *Handle) MetaCacheID() uint64 {
	if cid := h.cacheID.Load(); cid != 0 {
		return cid
	}
	if p := h.opened.Load(); p != nil {
		return p.CacheID()
	}
	return 0
}

// EnsureOpen returns the opened *part.Part for h, invoking the lazy opener
// once for cold S3/remote handles. Local mmap handles hit the single atomic
// pointer load and inline cleanly with zero locking or allocations.
func (h *Handle) EnsureOpen(ctx context.Context) (*part.Part, error) {
	if h.pool != nil {
		p, lease, err := h.Pin(ctx)
		if err != nil {
			return nil, err
		}
		lease.Release()
		return p, nil
	}
	if p := h.opened.Load(); p != nil {
		return p, nil
	}
	return h.ensureOpenSlow(ctx)
}

func (h *Handle) ensureOpenSlow(ctx context.Context) (*part.Part, error) {
	if h.lazyOpen == nil {
		if p := h.opened.Load(); p != nil {
			return p, nil
		}
		return nil, part.ErrCorrupt
	}
	h.lazyMu.Lock()
	defer h.lazyMu.Unlock()
	if p := h.opened.Load(); p != nil {
		return p, nil
	}
	p, err := h.lazyOpen(ctx)
	if err != nil {
		return nil, err
	}
	h.Part = p
	h.cacheID.Store(p.CacheID())
	h.numBlocks.Store(int32(p.NumBlocks()))
	h.opened.Store(p)

	return p, nil
}

// MetaNumBlocks returns the part's block count without remapping an evicted
// pooled handle. Returns 0 if the part has never been opened.
func (h *Handle) MetaNumBlocks() int {
	if n := h.numBlocks.Load(); n >= 0 {
		return int(n)
	}
	if p := h.opened.Load(); p != nil {
		return p.NumBlocks()
	}
	return 0
}

// MetaHasRest reports whether this part carries a _rest overflow column without
// remapping an evicted pooled handle.
func (h *Handle) MetaHasRest() bool {
	if h.schema != nil {
		return h.schema.hasRest
	}
	if p := h.opened.Load(); p != nil {
		return p.HasRest()
	}
	return false
}

// MetaOrdered reports whether this part is ordered by a sort key without
// remapping an evicted pooled handle.
func (h *Handle) MetaOrdered() bool {
	if h.schema != nil {
		return h.schema.ordered
	}
	if p := h.opened.Load(); p != nil {
		return p.Ordered()
	}
	return false
}

// MetaSortKey returns the part's sort key paths without remapping an evicted
// pooled handle.
func (h *Handle) MetaSortKey() []string {
	if h.schema != nil {
		return h.schema.sortKey
	}
	if p := h.opened.Load(); p != nil {
		return p.SortKey()
	}
	return nil
}

// MetaPaths returns the part's column paths without remapping an evicted pooled
// handle.
func (h *Handle) MetaPaths() []string {
	if h.schema != nil {
		return h.schema.paths
	}
	if p := h.opened.Load(); p != nil {
		return p.Paths()
	}
	return nil
}

// MetaPathID returns the id of path in this part without remapping an evicted
// pooled handle.
func (h *Handle) MetaPathID(path string) (uint32, bool) {
	if h.schema != nil {
		return h.schema.pathID(path)
	}
	if p := h.opened.Load(); p != nil {
		return p.PathID(path)
	}
	return 0, false
}

// MetaHasObject reports whether a column of the part holds a member of the
// object at path without remapping an evicted pooled handle.
func (h *Handle) MetaHasObject(path string) bool {
	if h.schema != nil {
		return h.schema.hasObject(path)
	}
	if p := h.opened.Load(); p != nil {
		return p.HasObject(path)
	}
	return false
}

// MetaObjectPaths returns the path ids of members of the object at path without
// remapping an evicted pooled handle.
func (h *Handle) MetaObjectPaths(path string) []uint32 {
	if h.schema != nil {
		return h.schema.objectPaths(path)
	}
	if p := h.opened.Load(); p != nil {
		return p.ObjectPaths(path)
	}
	return nil
}

// MetaCachedKinds reports the footer physical kind bitmask of pathID without
// remapping an evicted pooled handle.
func (h *Handle) MetaCachedKinds(pathID uint32) (uint8, bool) {
	if h.schema != nil {
		if mask, ok := h.schema.cachedKinds(pathID); ok {
			return mask, true
		}
	}
	if p := h.opened.Load(); p != nil {
		return p.CachedKinds(pathID)
	}
	return 0, false
}

// IsOpen reports whether h already holds an opened *part.Part without triggering
// lazy remote I/O.
func (h *Handle) IsOpen() bool {
	return h.opened.Load() != nil
}

// MetaRows returns the part's row count from the opened Part or manifest Entry.
func (h *Handle) MetaRows() uint64 {
	if p := h.opened.Load(); p != nil {
		return p.Rows
	}

	return h.Entry.Rows
}

// MetaTimeBounds returns [MinTime, MaxTime] from the opened Part or manifest Entry.
func (h *Handle) MetaTimeBounds() (minTime, maxTime int64) {
	if p := h.opened.Load(); p != nil {
		return p.MinTime, p.MaxTime
	}

	return h.Entry.MinTime, h.Entry.MaxTime
}

// MetaKeyBounds returns the encoded (FirstKey, LastKey) sort-key bounds from
// immutable Handle metadata without triggering lazy remote I/O or allocating.
func (h *Handle) MetaKeyBounds() (firstKey, lastKey string) {
	return h.firstKey, h.lastKey
}

// MetaBounds returns the conservative inclusive (FirstBound, LastBound) of h
// from the opened Part or manifest Entry without triggering lazy remote I/O.
func (h *Handle) MetaBounds() (lo, hi part.Bound) {
	if h.pool == nil {
		if p := h.opened.Load(); p != nil {
			return p.FirstBound(), p.LastBound()
		}
	}
	var fk, lk []byte
	if len(h.firstKey) > 0 {
		fk = []byte(h.firstKey)
	}
	if len(h.lastKey) > 0 {
		lk = []byte(h.lastKey)
	}
	return part.Bound{Key: fk, Time: h.Entry.MinTime, HasTime: true},
		part.Bound{Key: lk, Time: h.Entry.MaxTime, HasTime: true}
}

// MetaSize returns the exact part byte size from the opened Part or manifest Entry.
func (h *Handle) MetaSize() uint64 {
	if p := h.opened.Load(); p != nil {
		return uint64(p.Size())
	}

	return h.Entry.Size
}

// MetaDeferredIndexes reports whether this part was written with deferred
// indexes without triggering lazy remote I/O.
func (h *Handle) MetaDeferredIndexes() bool {
	if h.Entry.DeferredIndexes {
		return true
	}
	if p := h.opened.Load(); p != nil {
		return p.DeferredIndexes()
	}

	return false
}

func (h *Handle) setMappedRanges(data, blocks []byte) {
	if len(data) > 0 {
		h.dataBase.Store(uintptr(unsafe.Pointer(unsafe.SliceData(data))))
		h.dataLen.Store(uintptr(len(data)))
	} else {
		h.dataBase.Store(0)
		h.dataLen.Store(0)
	}
	if len(blocks) > 0 {
		h.blocksBase.Store(uintptr(unsafe.Pointer(unsafe.SliceData(blocks))))
		h.blocksLen.Store(uintptr(len(blocks)))
	} else {
		h.blocksBase.Store(0)
		h.blocksLen.Store(0)
	}
}

func (h *Handle) clearMappedRanges() {
	h.dataBase.Store(0)
	h.dataLen.Store(0)
	h.blocksBase.Store(0)
	h.blocksLen.Store(0)
}

// OwnsMappedAddr reports whether addr falls inside one of h's local mmap mappings.
func (h *Handle) OwnsMappedAddr(addr uintptr) bool {
	if n := h.dataLen.Load(); n > 0 {
		base := h.dataBase.Load()
		if addr >= base && addr-base < n {
			return true
		}
	}
	if n := h.blocksLen.Load(); n > 0 {
		base := h.blocksBase.Load()
		if addr >= base && addr-base < n {
			return true
		}
	}
	return false
}

// PartFileName returns the base filename of the part represented by h.
func (h *Handle) PartFileName() string {
	if h.Entry.Key != "" {
		return partBaseName(h.Entry.Key)
	}
	return ""
}

// MarkDamaged wraps cause in a PartReadError identifying h's index and part
// file, notifying the owning directory once so the incident is logged once at
// ERROR and reflected in server health.
func (h *Handle) MarkDamaged(cause error) *PartReadError {
	if existing, ok := errors.AsType[*PartReadError](cause); ok {
		return existing
	}
	pre := &PartReadError{
		Index: h.IndexName,
		Part:  h.PartFileName(),
		Cause: cause,
	}
	if h.onDamaged != nil && h.damagedLogged.CompareAndSwap(false, true) {
		h.onDamaged(h, pre)
	}
	return pre
}

func (h *Handle) unref() {
	if h.refs.Add(-1) == 0 {
		if h.pool != nil {
			h.retireFromPool()
		} else {
			if p := h.opened.Load(); p != nil {
				_ = p.Close()
			} else if h.Part != nil {
				_ = h.Part.Close()
			}
		}
		if h.release != nil {
			h.release()
		}
	}
}

// VersionSummary holds precomputed aggregate statistics for an immutable Table
// version so Prometheus /metrics scrapes read committed counters in O(1) time
// without iterating parts, pinning snapshots, or taking locks.
type VersionSummary struct {
	Rows           uint64
	Bytes          int64
	LocalHotBytes  int64
	LocalColdBytes int64
	S3Bytes        int64
	Parts          int
}

func summarizeParts(parts []*Handle) VersionSummary {
	var sum VersionSummary
	sum.Parts = len(parts)
	for _, h := range parts {
		sum.Rows += h.MetaRows()
		sz := int64(h.MetaSize())
		sum.Bytes += sz
		switch h.Entry.Location {
		case manifest.LocationLocalCold:
			sum.LocalColdBytes += sz
		case manifest.LocationS3:
			sum.S3Bytes += sz
		default:
			sum.LocalHotBytes += sz
		}
	}
	return sum
}

// version is one immutable state of the part set, kept alive by the table's
// own pointer and by every snapshot taken from it.
type version struct {
	foldOnce sync.Once
	folded   []string
	refs     atomic.Int64
	parts    []*Handle
	pool     *PartPool
	summary  VersionSummary
}

// tryRef takes a reference unless the version has already been released.
func (v *version) tryRef() bool {
	for {
		n := v.refs.Load()
		if n == 0 {
			return false
		}
		if v.refs.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

func (v *version) unref() {
	if v.refs.Add(-1) == 0 {
		for _, h := range v.parts {
			h.unref()
		}
	}
}

// Table is the current set of parts; readers and writers never block each
// other, and writers are serialized among themselves.
type Table struct {
	mu      sync.Mutex
	pool    *PartPool
	current atomic.Pointer[version]
}

// NewTable returns an empty table.
func NewTable() *Table {
	return NewTableWithPool(nil)
}

// NewTableWithPool returns an empty table whose snapshots coordinate with pool.
func NewTableWithPool(pool *PartPool) *Table {
	t := &Table{pool: pool}
	v := &version{pool: pool}
	v.refs.Store(1)
	t.current.Store(v)

	return t
}

// ErrUnknownPart reports an attempt to remove a part the table does not hold.
var ErrUnknownPart = errors.New("colstore: part is not in the table")

// Apply removes and adds parts atomically: every snapshot sees either all
// of the change or none of it.
func (t *Table) Apply(add, remove []*Handle) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	old := t.current.Load()
	next := &version{parts: make([]*Handle, 0, len(old.parts)+len(add)), pool: t.pool}
	removed := 0
	for _, h := range old.parts {
		drop := false
		for _, r := range remove {
			if r == h {
				drop = true

				break
			}
		}
		if drop {
			removed++

			continue
		}
		next.parts = append(next.parts, h)
	}
	if removed != len(remove) {
		return ErrUnknownPart
	}
	next.parts = append(next.parts, add...)
	next.summary = summarizeParts(next.parts)
	for _, h := range next.parts {
		h.refs.Add(1)
	}
	next.refs.Store(1)
	t.current.Store(next)
	old.unref()

	return nil
}

// Summary returns the precomputed aggregate statistics of the current
// committed table version in O(1) time without locks, allocations, or snapshot
// pinning.
func (t *Table) Summary() VersionSummary {
	return t.current.Load().summary
}

// Close drops every part, which stays usable by snapshots taken earlier.
func (t *Table) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()

	empty := &version{pool: t.pool}
	empty.refs.Store(1)
	t.current.Swap(empty).unref()
}

// Snapshot is a stable view of the table that must be released when done.
type Snapshot struct {
	v         *version
	key       KeyFilter
	leases    []PartLease
	prepared  bool
	pinned    bool
	rcuPool   *PartPool
	rcuStripe int
}

// NeedsPin reports whether callers reading parts from s must acquire a
// short-lived PartLease via PinPart/TryPinPart rather than assuming handles
// remain mapped for the entire snapshot lifetime.
func (s *Snapshot) NeedsPin() bool {
	return s != nil && !s.pinned && s.rcuStripe < 0 && s.v != nil && s.v.pool != nil
}

// MaxMappedParts returns the effective mapped-part cap for s's PartPool (0 = unlimited).
func (s *Snapshot) MaxMappedParts() int {
	if s == nil || s.v == nil || s.v.pool == nil {
		return 0
	}
	return s.v.pool.effectiveCap()
}

// PinPart returns the opened *part.Part for h and a lease that must be released
// when the caller finishes reading p.
//
// In unbounded RCU mode on an already-open handle (and for pinned views),
// PinPart executes a single atomic pointer load with zero pin-state CAS and
// returns a zero lease. Right after a bounded->unbounded reload, an evicted
// handle is transparently remapped once and stays resident under the snapshot's
// RCU guard.
func (s *Snapshot) PinPart(ctx context.Context, h *Handle) (*part.Part, PartLease, error) {
	if h != nil && s != nil && (s.rcuStripe >= 0 || s.pinned) {
		if p := h.opened.Load(); p != nil {
			return p, PartLease{}, nil
		}
	}
	return s.pinPartSlow(ctx, h)
}

func (s *Snapshot) pinPartSlow(ctx context.Context, h *Handle) (*part.Part, PartLease, error) {
	if h == nil {
		return nil, PartLease{}, part.ErrCorrupt
	}
	if s != nil && (s.rcuStripe >= 0 || s.pinned) {
		if h.pool == nil {
			p, err := h.ensureOpenSlow(ctx)
			return p, PartLease{}, err
		}
		p, lease, err := h.PinSoft(ctx)
		if err != nil {
			return nil, PartLease{}, err
		}
		// Snapshot's RCU stripe prevents pool eviction until Snapshot.Release.
		lease.Release()
		return p, PartLease{}, nil
	}
	return h.Pin(ctx)
}

// TryPinPart pins h without triggering disk or remote I/O or waiting on pool
// admission.
func (s *Snapshot) TryPinPart(h *Handle) (*part.Part, PartLease, bool) {
	if h == nil {
		return nil, PartLease{}, false
	}
	if s != nil && (s.rcuStripe >= 0 || s.pinned) {
		if p := h.opened.Load(); p != nil {
			return p, PartLease{}, true
		}
		return nil, PartLease{}, false
	}
	return h.TryPin()
}

func newSnapshot(v *version, key KeyFilter, enterRCU bool) *Snapshot {
	s := &Snapshot{v: v, key: key, rcuStripe: -1}
	if enterRCU && v.pool != nil {
		if stripe, ok := v.pool.enterUnbounded(snapshotRCUKey(s)); ok {
			s.rcuPool = v.pool
			s.rcuStripe = stripe
		}
	}
	return s
}

func findPool(parts []*Handle) *PartPool {
	for _, h := range parts {
		if h.pool != nil {
			return h.pool
		}
	}
	return nil
}

// Narrow returns a snapshot of the same state whose scans apply k; it is
// released on its own.
func (s *Snapshot) Narrow(k KeyFilter) *Snapshot {
	s.v.refs.Add(1)
	return newSnapshot(s.v, k, true)
}

// Snapshot returns the current state of the table.
func (t *Table) Snapshot() *Snapshot {
	for {
		// A version loaded here may be released before the reference is
		// taken; tryRef then fails and the newer version is loaded.
		if v := t.current.Load(); v.tryRef() {
			return newSnapshot(v, KeyFilter{}, true)
		}
	}
}

// metaSnapshot pins the current table version for metadata-only inspection
// (such as manifest rewrites or backup file pinning) without entering the
// unbounded RCU eviction guard.
func (t *Table) metaSnapshot() *Snapshot {
	for {
		if v := t.current.Load(); v.tryRef() {
			return newSnapshot(v, KeyFilter{}, false)
		}
	}
}

// Union returns a snapshot of the rows of all of snaps, which stay the
// caller's to release; the union is released on its own.
func Union(snaps ...*Snapshot) *Snapshot {
	v := &version{}
	for _, s := range snaps {
		if v.pool == nil && s.v.pool != nil {
			v.pool = s.v.pool
		}
		for _, h := range s.v.parts {
			h.refs.Add(1)
			v.parts = append(v.parts, h)
		}
	}
	v.refs.Store(1)

	return newSnapshot(v, KeyFilter{}, true)
}

// keep returns a snapshot of parts alone, which the caller holds through
// another snapshot; it is released on its own.
func keep(parts []*Handle) *Snapshot {
	return keepWithKey(parts, KeyFilter{})
}

func keepWithKey(parts []*Handle, key KeyFilter) *Snapshot {
	v := &version{parts: parts, pool: findPool(parts)}
	for _, h := range parts {
		h.refs.Add(1)
	}
	v.refs.Store(1)

	return newSnapshot(v, key, true)
}

func keepPruned(parts []*Handle, key KeyFilter, pool *PartPool, enterRCU bool) *Snapshot {
	if pool == nil {
		pool = findPool(parts)
	}
	v := &version{parts: parts, pool: pool}
	for _, h := range parts {
		h.refs.Add(1)
	}
	v.refs.Store(1)
	s := newSnapshot(v, key, enterRCU)
	s.prepared = true
	return s
}

// Parts returns the parts visible to the snapshot.
func (s *Snapshot) Parts() []*Handle { return s.v.parts }

// HasKeyFilter reports whether the snapshot was narrowed by a sort-key filter.
func (s *Snapshot) HasKeyFilter() bool { return !s.key.empty() }

// Release ends the snapshot, after which its parts must not be used.
func (s *Snapshot) Release() {
	if s.leases != nil {
		releaseLeases(s.leases)
		s.leases = nil
	}
	if s.rcuStripe >= 0 {
		s.rcuPool.exitUnbounded(s.rcuStripe)
		s.rcuStripe = -1
		s.rcuPool = nil
	}
	if s.v != nil {
		s.v.unref()
		s.v = nil
	}
}
