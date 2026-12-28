package colstore

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/blevesearch/mmap-go"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

// PartPoolStats reports live counters of a server-wide PartPool.
type PartPoolStats struct {
	MaxOpenFDs          int64
	MaxMappedParts      int64
	OpenFDs             int64
	MappedParts         int64
	PinnedParts         int64
	PeakMappedParts     int64
	Evictions           uint64
	SoftLimitOvershoots uint64
}

type rcuStripe struct {
	active atomic.Int64
	_      [56]byte
}

// PartPool bounds active local part mappings (storage.max_mapped_parts) and
// open local part file descriptors (storage.max_open_fds) across all indexes
// in a server using a refcounted CLOCK (second-chance) LRU and bounded pin
// admission.
//
// Single-part readers and windowed scans admit against max_mapped_parts and
// pre-evict unpinned mappings before opening cold parts so broad queries
// (including slow streaming consumers) stay within max_mapped_parts. Multi-part
// operations that genuinely require simultaneous mappings (such as k-way merges
// and dependent .lxblob sidecars) evict unpinned entries first and may
// temporarily overshoot under the observable soft-limit contract
// (SoftLimitOvershoots), evicting back down as soon as leases release.
//
// Hot-path Handle.Pin hits on resident handles execute without acquiring
// pool.mu and with zero heap allocations. When both limits are 0 (unbounded),
// snapshots enter a cache-line-striped RCU fast path so unbounded queries
// incur zero per-part pinning while supporting safe live hot-reload
// transitions to bounded caps.
type PartPool struct {
	maxOpenFDs atomic.Int64
	maxMapped  atomic.Int64
	bounded    atomic.Bool

	// slots packs (reserved uint32 << 32) | (pinned uint32) into one atomic
	// word on its own cache line so single-part and windowed admission checks
	// pinned+reserved < max_mapped_parts lock-free.
	_     [56]byte
	slots atomic.Uint64
	_     [56]byte

	mapped         atomic.Int64
	peakMapped     atomic.Int64
	opening        atomic.Int64
	openFDs        atomic.Int64
	evictions      atomic.Uint64
	softOvershoots atomic.Uint64

	rcu [64]rcuStripe

	// slotMu/slotCh coordinate waiters blocked on max_mapped_parts admission.
	// Lock order: never acquired while holding Handle.lazyMu or PartPool.mu.
	slotMu      sync.Mutex
	slotCh      chan struct{}
	slotWaiters atomic.Int32

	// fdMu/fdCh coordinate concurrent os.Open syscalls when max_open_fds > 0.
	fdMu      sync.Mutex
	fdCh      chan struct{}
	fdWaiters atomic.Int32

	// evictMu serializes bounded -> unbounded hot-reload transitions against
	// any in-flight evictMapped calls so readers entering the unbounded RCU
	// fast path never observe a handle mid-eviction.
	evictMu sync.RWMutex

	// mu guards the intrusive circular CLOCK LRU list of resident handles.
	// Lock order: Handle.lazyMu -> PartPool.mu (never the reverse).
	mu       sync.Mutex
	head     *Handle
	lruLen   int
	evicting int64

	// schemaMu guards the interned immutable partSchema cache shared by pooled
	// handles so query compilation does not remap evicted parts.
	schemaMu      sync.RWMutex
	schemaBuckets map[uint64][]*partSchema
	schemaCount   int
}

// NewPartPool creates a server-wide PartPool with the given caps.
// A limit of 0 disables that cap (unlimited).
func NewPartPool(maxOpenFDs, maxMappedParts int) *PartPool {
	p := &PartPool{
		slotCh: make(chan struct{}),
		fdCh:   make(chan struct{}),
	}
	p.SetLimits(maxOpenFDs, maxMappedParts)
	return p
}

// SetLimits dynamically updates the open-FD and mapped-part caps and evicts
// excess unpinned LRU mappings immediately when shrinking.
func (p *PartPool) SetLimits(maxOpenFDs, maxMappedParts int) {
	if p == nil {
		return
	}
	if maxOpenFDs < 0 {
		maxOpenFDs = 0
	}
	if maxMappedParts < 0 {
		maxMappedParts = 0
	}
	p.maxOpenFDs.Store(int64(maxOpenFDs))
	p.maxMapped.Store(int64(maxMappedParts))
	wantBounded := maxMappedParts > 0 || (keepFileOpenAfterMmap && maxOpenFDs > 0)
	if wantBounded {
		p.bounded.Store(true)
	} else if p.bounded.Load() {
		// Wait for any in-flight evictions to finish unmapping before allowing
		// new snapshots to enter the unbounded RCU fast path.
		p.evictMu.Lock()
		p.bounded.Store(false)
		p.evictMu.Unlock()
	}

	// Wake any openers or admission waiters after raising or clearing caps.
	p.broadcastFD()
	p.broadcastSlot()

	if p.overCap() {
		p.evictIfOverCap()
	}
}

// MaxOpenFDs returns the configured open local part FD limit (0 = unlimited).
func (p *PartPool) MaxOpenFDs() int64 {
	if p == nil {
		return 0
	}
	return p.maxOpenFDs.Load()
}

// MaxMappedParts returns the configured active mapped part limit (0 = unlimited).
func (p *PartPool) MaxMappedParts() int64 {
	if p == nil {
		return 0
	}
	return p.maxMapped.Load()
}

// MappedParts returns the number of currently mapped local parts and .lxblob sidecars.
func (p *PartPool) MappedParts() int64 {
	if p == nil {
		return 0
	}
	return p.mapped.Load()
}

// OpenFDs returns the number of currently open local part and .lxblob file descriptors.
func (p *PartPool) OpenFDs() int64 {
	if p == nil {
		return 0
	}
	return p.openFDs.Load()
}

// PinnedParts returns the number of currently pinned local parts.
func (p *PartPool) PinnedParts() int64 {
	if p == nil {
		return 0
	}
	return int64(uint32(p.slots.Load()))
}

// Stats returns a point-in-time snapshot of pool limits and live counters.
func (p *PartPool) Stats() PartPoolStats {
	if p == nil {
		return PartPoolStats{}
	}
	return PartPoolStats{
		MaxOpenFDs:          p.maxOpenFDs.Load(),
		MaxMappedParts:      p.maxMapped.Load(),
		OpenFDs:             p.openFDs.Load(),
		MappedParts:         p.mapped.Load(),
		PinnedParts:         int64(uint32(p.slots.Load())),
		PeakMappedParts:     p.peakMapped.Load(),
		Evictions:           p.evictions.Load(),
		SoftLimitOvershoots: p.softOvershoots.Load(),
	}
}

func (p *PartPool) recordPeakMapped(cur int64) {
	for {
		peak := p.peakMapped.Load()
		if cur <= peak {
			return
		}
		if p.peakMapped.CompareAndSwap(peak, cur) {
			return
		}
	}
}

func (p *PartPool) effectiveCap() int {
	if p == nil {
		return 0
	}
	capM := p.maxMapped.Load()
	if keepFileOpenAfterMmap {
		if maxFD := p.maxOpenFDs.Load(); maxFD > 0 && (capM <= 0 || maxFD < capM) {
			capM = maxFD
		}
	}
	return int(capM)
}

func (p *PartPool) hasCap() bool {
	return p != nil && p.bounded.Load()
}

func (p *PartPool) overCap() bool {
	if p == nil {
		return false
	}
	if maxM := p.maxMapped.Load(); maxM > 0 && p.mapped.Load() > maxM {
		return true
	}
	if keepFileOpenAfterMmap {
		if maxFD := p.maxOpenFDs.Load(); maxFD > 0 && p.openFDs.Load() > maxFD {
			return true
		}
	}
	return false
}

func (p *PartPool) overCapForOpen() bool {
	if p == nil {
		return false
	}
	if maxM := p.maxMapped.Load(); maxM > 0 && p.mapped.Load()+p.opening.Load() > maxM {
		return true
	}
	if keepFileOpenAfterMmap {
		if maxFD := p.maxOpenFDs.Load(); maxFD > 0 && p.openFDs.Load()+p.opening.Load() > maxFD {
			return true
		}
	}
	return false
}

func (p *PartPool) overCapForOpenLocked() bool {
	if maxM := p.maxMapped.Load(); maxM > 0 && p.mapped.Load()+p.opening.Load()-p.evicting > maxM {
		return true
	}
	if keepFileOpenAfterMmap {
		if maxFD := p.maxOpenFDs.Load(); maxFD > 0 && p.openFDs.Load()+p.opening.Load()-p.evicting > maxFD {
			return true
		}
	}
	return false
}

func (p *PartPool) broadcastSlot() {
	p.slotMu.Lock()
	close(p.slotCh)
	p.slotCh = make(chan struct{})
	p.slotMu.Unlock()
}

func (p *PartPool) incPinned() {
	p.slots.Add(1)
}

func (p *PartPool) decPinned() {
	p.slots.Add(^uint64(0))
	if p.slotWaiters.Load() > 0 {
		p.broadcastSlot()
	}
}

func (p *PartPool) tryPinOneSlot() bool {
	capM := p.maxMapped.Load()
	if keepFileOpenAfterMmap {
		if maxFD := p.maxOpenFDs.Load(); maxFD > 0 && (capM <= 0 || maxFD < capM) {
			capM = maxFD
		}
	}
	for {
		v := p.slots.Load()
		if capM > 0 && int64(uint32(v))+int64(v>>32) >= capM {
			return false
		}
		if p.slots.CompareAndSwap(v, v+1) {
			return true
		}
	}
}

func (p *PartPool) tryReserve(n int64) bool {
	capM := int64(p.effectiveCap())
	if capM <= 0 {
		return false
	}
	for {
		v := p.slots.Load()
		used := int64(uint32(v)) + int64(v>>32)
		if used+n > capM {
			return false
		}
		if p.slots.CompareAndSwap(v, v+(uint64(n)<<32)) {
			return true
		}
	}
}

func (p *PartPool) tryReserveWindow(want int) int {
	capM := int64(p.effectiveCap())
	if capM <= 0 || want <= 0 {
		return 0
	}
	for {
		v := p.slots.Load()
		used := int64(uint32(v)) + int64(v>>32)
		avail := capM - used
		if avail <= 0 {
			return 0
		}
		g := min(int64(want), avail)
		if p.slots.CompareAndSwap(v, v+(uint64(g)<<32)) {
			return int(g)
		}
	}
}

func (p *PartPool) reserveSoft(n int) {
	if n <= 0 {
		return
	}
	v := p.slots.Add(uint64(n) << 32)
	if capM := int64(p.effectiveCap()); capM > 0 {
		used := int64(uint32(v)) + int64(v>>32)
		if used > capM {
			p.softOvershoots.Add(1)
		}
	}
}

func (p *PartPool) releaseReserved(n int) {
	if n <= 0 {
		return
	}
	p.slots.Add(uint64(-int64(n)) << 32)
	if p.slotWaiters.Load() > 0 {
		p.broadcastSlot()
	}
}

func (p *PartPool) transferReservedToPinned() {
	// Atomically subtract 1 from reserved (high 32 bits) and add 1 to pinned
	// (low 32 bits), keeping pinned+reserved invariant.
	const delta = uint64(0xffffffff00000001)
	p.slots.Add(delta)
}

// acquireWindow atomically reserves between 1 and want mapping slots when the
// pool is bounded, waiting on ctx if all slots are currently held by active
// readers or merges. In unbounded mode it returns (want, 0, nil) without
// modifying pool.slots.
func (p *PartPool) acquireWindow(ctx context.Context, want int) (granted, reserved int, err error) {
	if want <= 0 {
		return 0, 0, nil
	}
	if p == nil {
		return want, 0, nil
	}
	for {
		if p.effectiveCap() <= 0 {
			return want, 0, nil
		}
		if g := p.tryReserveWindow(want); g > 0 {
			return g, g, nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, 0, err
			}
		}
		p.slotWaiters.Add(1)
		p.slotMu.Lock()
		if p.effectiveCap() <= 0 {
			p.slotMu.Unlock()
			p.slotWaiters.Add(-1)
			return want, 0, nil
		}
		if g := p.tryReserveWindow(want); g > 0 {
			p.slotMu.Unlock()
			p.slotWaiters.Add(-1)
			return g, g, nil
		}
		ch := p.slotCh
		p.slotMu.Unlock()
		if ctx == nil {
			<-ch
			p.slotWaiters.Add(-1)
			continue
		}
		select {
		case <-ch:
			p.slotWaiters.Add(-1)
		case <-ctx.Done():
			p.slotWaiters.Add(-1)
			return 0, 0, ctx.Err()
		}
	}
}

// acquireSingleSlot reserves 1 slot for a single-part Pin when bounded.
// It returns reserved=false if the pool is unbounded or if h became pinned by
// another reader while waiting (so the caller can join without a new slot).
func (p *PartPool) acquireSingleSlot(ctx context.Context, h *Handle) (reserved bool, err error) {
	if p == nil {
		return false, nil
	}
	for {
		if h != nil && h.pinState.Load() >= 2 {
			return false, nil
		}
		if p.effectiveCap() <= 0 {
			return false, nil
		}
		if p.tryReserve(1) {
			return true, nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		p.slotWaiters.Add(1)
		p.slotMu.Lock()
		if h != nil && h.pinState.Load() >= 2 {
			p.slotMu.Unlock()
			p.slotWaiters.Add(-1)
			return false, nil
		}
		if p.effectiveCap() <= 0 {
			p.slotMu.Unlock()
			p.slotWaiters.Add(-1)
			return false, nil
		}
		if p.tryReserve(1) {
			p.slotMu.Unlock()
			p.slotWaiters.Add(-1)
			return true, nil
		}
		ch := p.slotCh
		p.slotMu.Unlock()
		if ctx == nil {
			<-ch
			p.slotWaiters.Add(-1)
			continue
		}
		select {
		case <-ch:
			p.slotWaiters.Add(-1)
		case <-ctx.Done():
			p.slotWaiters.Add(-1)
			return false, ctx.Err()
		}
	}
}

// makeRoomForMapping pre-evicts unpinned LRU mappings before opening a new
// mapping so mapped+opening stays within max_mapped_parts even transiently.
// Must never be called while holding Handle.lazyMu.
func (p *PartPool) makeRoomForMapping() {
	if p == nil || !p.overCapForOpen() {
		return
	}
	p.evictMu.RLock()
	defer p.evictMu.RUnlock()
	if !p.overCapForOpen() || p.hasActiveUnbounded() {
		return
	}
	misses := 0
	for p.overCapForOpen() {
		if p.hasActiveUnbounded() {
			return
		}
		p.mu.Lock()
		if !p.overCapForOpenLocked() {
			p.mu.Unlock()
			return
		}
		cand := p.pickEvictCandidateLocked()
		limit := max(p.lruLen, 1)
		if cand != nil {
			p.evicting++
		}
		p.mu.Unlock()
		if cand == nil {
			return
		}
		evicted := cand.evictMapped()
		p.mu.Lock()
		p.evicting--
		p.mu.Unlock()
		if evicted {
			misses = 0
		} else {
			misses++
			if misses >= limit {
				return
			}
		}
	}
}

func (p *PartPool) enterUnbounded(key uintptr) (int, bool) {
	if p == nil || p.bounded.Load() {
		return -1, false
	}
	stripe := int((key >> 6) & 63)
	p.rcu[stripe].active.Add(1)
	if p.bounded.Load() {
		if p.rcu[stripe].active.Add(-1) == 0 && p.overCap() {
			p.evictIfOverCap()
		}
		return -1, false
	}
	return stripe, true
}

func (p *PartPool) exitUnbounded(stripe int) {
	if p == nil || stripe < 0 {
		return
	}
	if p.rcu[stripe].active.Add(-1) == 0 && p.overCap() {
		p.evictIfOverCap()
	}
}

func (p *PartPool) hasActiveUnbounded() bool {
	for i := range p.rcu {
		if p.rcu[i].active.Load() > 0 {
			return true
		}
	}
	return false
}

func (p *PartPool) broadcastFD() {
	p.fdMu.Lock()
	close(p.fdCh)
	p.fdCh = make(chan struct{})
	p.fdMu.Unlock()
}

// acquireFD reserves one open-FD slot before os.Open on a local part or sidecar.
// On POSIX, the slot is released immediately after closeFileAfterMmap(f), so
// waiting on max_open_fds bounds concurrent open syscalls without deadlocking.
// On non-POSIX platforms where FDs stay open for the mapping lifetime, hitting
// max_open_fds evicts unpinned LRU mappings and permits temporary overshoot
// when all resident mappings are actively pinned so queries/merges never deadlock.
func (p *PartPool) acquireFD(ctx context.Context) error {
	if p == nil {
		return nil
	}
	for {
		limit := p.maxOpenFDs.Load()
		if limit <= 0 {
			p.openFDs.Add(1)
			return nil
		}
		cur := p.openFDs.Load()
		if cur < limit {
			if p.openFDs.CompareAndSwap(cur, cur+1) {
				return nil
			}
			continue
		}
		if keepFileOpenAfterMmap {
			// Evict an unpinned FD-holding mapping if available; if every
			// resident mapping is currently pinned, allow temporary overshoot.
			if p.evictOne() {
				continue
			}
			p.openFDs.Add(1)
			return nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		p.fdWaiters.Add(1)
		p.fdMu.Lock()
		limit = p.maxOpenFDs.Load()
		cur = p.openFDs.Load()
		if limit <= 0 || cur < limit {
			p.fdMu.Unlock()
			p.fdWaiters.Add(-1)
			continue
		}
		ch := p.fdCh
		p.fdMu.Unlock()
		if ctx == nil {
			<-ch
			p.fdWaiters.Add(-1)
			continue
		}
		select {
		case <-ch:
			p.fdWaiters.Add(-1)
		case <-ctx.Done():
			p.fdWaiters.Add(-1)
			return ctx.Err()
		}
	}
}

func (p *PartPool) releaseFD() {
	if p == nil {
		return
	}
	p.openFDs.Add(-1)
	if p.fdWaiters.Load() > 0 {
		p.broadcastFD()
	}
}

func (p *PartPool) insertLocked(h *Handle) {
	if h.inLRU {
		return
	}
	if p.head == nil {
		h.lruPrev = h
		h.lruNext = h
		p.head = h
	} else {
		tail := p.head.lruPrev
		h.lruNext = p.head
		h.lruPrev = tail
		tail.lruNext = h
		p.head.lruPrev = h
	}
	h.inLRU = true
	p.lruLen++
}

func (p *PartPool) removeLocked(h *Handle) {
	if !h.inLRU {
		return
	}
	if h.lruNext == h {
		p.head = nil
	} else {
		h.lruPrev.lruNext = h.lruNext
		h.lruNext.lruPrev = h.lruPrev
		if p.head == h {
			p.head = h.lruNext
		}
	}
	h.lruPrev = nil
	h.lruNext = nil
	h.inLRU = false
	p.lruLen--
}

// pickEvictCandidateLocked advances the CLOCK hand up to two full sweeps to
// claim an unpinned (pinState == 1) handle by atomically transitioning 1 -> -1.
func (p *PartPool) pickEvictCandidateLocked() *Handle {
	if p.head == nil || p.lruLen == 0 {
		return nil
	}
	steps := 2 * p.lruLen
	for range steps {
		cand := p.head
		if cand == nil {
			return nil
		}
		p.head = cand.lruNext
		if cand.pinState.Load() != 1 {
			continue
		}
		if cand.lruRef.Swap(false) {
			continue
		}
		if cand.pinState.CompareAndSwap(1, -1) {
			p.removeLocked(cand)
			return cand
		}
	}
	return nil
}

func (p *PartPool) overCapLocked() bool {
	if maxM := p.maxMapped.Load(); maxM > 0 && p.mapped.Load()-p.evicting > maxM {
		return true
	}
	if keepFileOpenAfterMmap {
		if maxFD := p.maxOpenFDs.Load(); maxFD > 0 && p.openFDs.Load()-p.evicting > maxFD {
			return true
		}
	}
	return false
}

func (p *PartPool) evictOne() bool {
	if p == nil {
		return false
	}
	p.evictMu.RLock()
	defer p.evictMu.RUnlock()
	if !p.overCap() || p.hasActiveUnbounded() {
		return false
	}
	p.mu.Lock()
	if !p.overCapLocked() {
		p.mu.Unlock()
		return false
	}
	cand := p.pickEvictCandidateLocked()
	if cand != nil {
		p.evicting++
	}
	p.mu.Unlock()
	if cand == nil {
		return false
	}
	evicted := cand.evictMapped()
	p.mu.Lock()
	p.evicting--
	p.mu.Unlock()
	return evicted
}

func (p *PartPool) evictIfOverCap() {
	if p == nil || !p.overCap() {
		return
	}
	p.evictMu.RLock()
	defer p.evictMu.RUnlock()
	if !p.overCap() || p.hasActiveUnbounded() {
		return
	}
	misses := 0
	for p.overCap() {
		if p.hasActiveUnbounded() {
			return
		}
		p.mu.Lock()
		if !p.overCapLocked() {
			p.mu.Unlock()
			return
		}
		cand := p.pickEvictCandidateLocked()
		limit := max(p.lruLen, 1)
		if cand != nil {
			p.evicting++
		}
		p.mu.Unlock()
		if cand == nil {
			return
		}
		evicted := cand.evictMapped()
		p.mu.Lock()
		p.evicting--
		p.mu.Unlock()
		if evicted {
			misses = 0
		} else {
			misses++
			if misses >= limit {
				return
			}
		}
	}
}

func (p *PartPool) registerResident(h *Handle) {
	cur := p.mapped.Add(1)
	p.recordPeakMapped(cur)
	p.mu.Lock()
	p.insertLocked(h)
	p.mu.Unlock()
	if p.overCap() {
		p.evictIfOverCap()
	}
}

// localMapping holds the active mmap slices, optional file handle (non-POSIX),
// and opened *part.Part for a pooled local part handle.
type localMapping struct {
	part    *part.Part
	data    mmap.MMap
	blocks  mmap.MMap
	f       *os.File
	holdsFD bool
}

func (m *localMapping) close(pool *PartPool) {
	if m == nil {
		return
	}
	if m.part != nil {
		_ = m.part.Close()
		m.part = nil
	}
	if m.data != nil {
		_ = m.data.Unmap()
		m.data = nil
	}
	if m.blocks != nil {
		_ = m.blocks.Unmap()
		m.blocks = nil
	}
	if m.f != nil {
		_ = m.f.Close()
		m.f = nil
	}
	if m.holdsFD {
		m.holdsFD = false
		pool.releaseFD()
	}
}

// PartLease pins a Handle's active mapping in memory until Release is called.
// Zero-value PartLease is valid and its Release is a no-op.
type PartLease struct {
	h *Handle
}

// Release unpins the handle's mapping, allowing the PartPool to evict it if
// no other readers hold a lease and the pool exceeds its configured cap.
func (l *PartLease) Release() {
	if h := l.h; h != nil {
		l.h = nil
		h.unpin()
	}
}

func releaseLeases(leases []PartLease) {
	for i := range leases {
		leases[i].Release()
	}
}

// pooledSidecarSource wraps a local .lxblob mapping so it is accounted in
// PartPool.mapped (and PartPool.openFDs on non-POSIX) and triggers eviction.
type pooledSidecarSource struct {
	*part.LocalFileBlobSidecarSource
	pool    *PartPool
	holdsFD bool
	once    sync.Once
}

var (
	_ part.DirectPartSource = (*pooledSidecarSource)(nil)
	_ part.ClassPartSource  = (*pooledSidecarSource)(nil)
)

func (s *pooledSidecarSource) PinSectionClass(ctx context.Context, off, length int64, class objstore.PriorityClass) (part.SectionView, error) {
	return s.LocalFileBlobSidecarSource.PinSectionClass(ctx, off, length, class)
}

func (s *pooledSidecarSource) PrefetchSectionClass(ctx context.Context, ranges []part.ByteRange, class objstore.PriorityClass) {
	s.LocalFileBlobSidecarSource.PrefetchSectionClass(ctx, ranges, class)
}

func (s *pooledSidecarSource) Close() error {
	var err error
	s.once.Do(func() {
		err = s.LocalFileBlobSidecarSource.Close()
		if s.pool != nil {
			s.pool.mapped.Add(-1)
			if s.holdsFD {
				s.holdsFD = false
				s.pool.releaseFD()
			}
		}
	})
	return err
}

func snapshotRCUKey(s *Snapshot) uintptr {
	return uintptr(unsafe.Pointer(s))
}
