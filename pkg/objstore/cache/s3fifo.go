package cache

// QueueKind identifies which S3-FIFO queue currently holds a cached slot.
type QueueKind uint8

const (
	QueueNone  QueueKind = 0
	QueueSmall QueueKind = 1
	QueueMain  QueueKind = 2

	// MaxS3FIFOFreq is the 2-bit saturating hit counter ceiling (0..3).
	MaxS3FIFOFreq = 3
)

// S3FIFOInspector provides pointer-free slot inspection and state updates to
// S3FIFO during eviction and ring compaction.
type S3FIFOInspector interface {
	IsLive(id, gen uint32) bool
	IsPinned(id uint32) bool
	Freq(id uint32) uint8
	SetFreq(id uint32, freq uint8)
	SetQueue(id uint32, q QueueKind)
	Fingerprint(id uint32) uint64
}

type ghostBucket struct {
	fp      uint64
	ringIdx uint32
	_       uint32
}

// GhostRing stores a bounded FIFO history of evicted 64-bit block fingerprints
// with O(1) open-addressed membership checks and backward-shift deletions.
// All backing slices contain pure integer values (GC noscan).
type GhostRing struct {
	ring  []uint64
	table []ghostBucket
	head  int
	count int
	mask  int
}

// NewGhostRing allocates a GhostRing holding up to capacity fingerprints.
func NewGhostRing(capacity int) GhostRing {
	var g GhostRing
	g.Init(capacity)
	return g
}

// Init resets and sizes g to hold up to capacity fingerprints.
func (g *GhostRing) Init(capacity int) {
	if capacity <= 0 {
		*g = GhostRing{}
		return
	}
	tableSize := nextPow2(max(8, capacity*2))
	g.ring = make([]uint64, capacity)
	g.table = make([]ghostBucket, tableSize)
	g.head = 0
	g.count = 0
	g.mask = tableSize - 1
}

// Cap returns the maximum number of fingerprints retained by g.
func (g *GhostRing) Cap() int { return len(g.ring) }

// Len returns the number of active fingerprints currently in g.
func (g *GhostRing) Len() int { return g.count }

// Reset clears all fingerprints without releasing backing slices.
func (g *GhostRing) Reset() {
	clear(g.ring)
	clear(g.table)
	g.head = 0
	g.count = 0
}

// Grow ensures g can hold at least newCap fingerprints, preserving existing entries.
func (g *GhostRing) Grow(newCap int) {
	if newCap <= len(g.ring) {
		return
	}
	if len(g.ring) == 0 {
		g.Init(newCap)
		return
	}
	var next GhostRing
	next.Init(newCap)
	capOld := len(g.ring)
	// Walk from head across the entire ring window to preserve FIFO order.
	for i := range capOld {
		fp := g.ring[(g.head+i)%capOld]
		if fp != 0 {
			next.Record(fp)
		}
	}
	*g = next
}

// Contains reports whether fp is currently present in the ghost history.
func (g *GhostRing) Contains(fp uint64) bool {
	if g.count == 0 || len(g.table) == 0 {
		return false
	}
	fp = nonZeroFingerprint(fp)
	mask := g.mask
	idx := ghostTableIndex(fp, mask)
	for {
		b := g.table[idx]
		if b.fp == fp {
			return true
		}
		if b.fp == 0 {
			return false
		}
		idx = (idx + 1) & mask
	}
}

// Take removes fp from the ghost history if present and reports whether it matched.
func (g *GhostRing) Take(fp uint64) bool {
	if g.count == 0 || len(g.table) == 0 {
		return false
	}
	fp = nonZeroFingerprint(fp)
	mask := g.mask
	idx := ghostTableIndex(fp, mask)
	for {
		b := g.table[idx]
		if b.fp == fp {
			g.ring[b.ringIdx] = 0
			g.deleteBucket(idx)
			g.count--
			return true
		}
		if b.fp == 0 {
			return false
		}
		idx = (idx + 1) & mask
	}
}

// Record inserts fp at the tail of the ghost FIFO, evicting the oldest entry
// when the ring is at capacity.
func (g *GhostRing) Record(fp uint64) {
	capRing := len(g.ring)
	if capRing == 0 {
		return
	}
	fp = nonZeroFingerprint(fp)

	// If fp already exists in the ring, neutralize its older ring position so
	// each live fingerprint occupies at most one ring slot.
	mask := g.mask
	idx := ghostTableIndex(fp, mask)
	for {
		b := g.table[idx]
		if b.fp == fp {
			g.ring[b.ringIdx] = 0
			g.deleteBucket(idx)
			g.count--
			break
		}
		if b.fp == 0 {
			break
		}
		idx = (idx + 1) & mask
	}

	// Advance ring cursor: head always points to the next slot to overwrite
	// once the circular buffer wraps, bounding ring capacity to capRing.
	writePos := g.head
	if old := g.ring[writePos]; old != 0 {
		g.removeByFP(old)
		g.count--
	}
	g.ring[writePos] = fp
	g.head++
	if g.head == capRing {
		g.head = 0
	}
	g.insertBucket(fp, uint32(writePos))
	g.count++
}

func (g *GhostRing) insertBucket(fp uint64, ringIdx uint32) {
	mask := g.mask
	idx := ghostTableIndex(fp, mask)
	for g.table[idx].fp != 0 {
		idx = (idx + 1) & mask
	}
	g.table[idx] = ghostBucket{fp: fp, ringIdx: ringIdx}
}

func (g *GhostRing) removeByFP(fp uint64) {
	mask := g.mask
	idx := ghostTableIndex(fp, mask)
	for {
		b := g.table[idx]
		if b.fp == fp {
			g.deleteBucket(idx)
			return
		}
		if b.fp == 0 {
			return
		}
		idx = (idx + 1) & mask
	}
}

func (g *GhostRing) deleteBucket(i int) {
	mask := g.mask
	j := i
	for {
		j = (j + 1) & mask
		b := g.table[j]
		if b.fp == 0 {
			break
		}
		k := ghostTableIndex(b.fp, mask)
		if ((j - k) & mask) >= ((j - i) & mask) {
			g.table[i] = b
			i = j
		}
	}
	g.table[i] = ghostBucket{}
}

func ghostTableIndex(fp uint64, mask int) int {
	h := fp * 0x9e3779b97f4a7c15
	return int((h ^ (h >> 32)) & uint64(mask))
}

type fifoRing struct {
	buf   []uint64
	head  int
	count int
	mask  int
}

func (r *fifoRing) init(capPow2 int) {
	n := nextPow2(max(8, capPow2))
	r.buf = make([]uint64, n)
	r.head = 0
	r.count = 0
	r.mask = n - 1
}

func (r *fifoRing) reset() {
	clear(r.buf)
	r.head = 0
	r.count = 0
}

func (r *fifoRing) push(packed uint64) {
	if r.count == len(r.buf) {
		r.grow()
	}
	tail := (r.head + r.count) & r.mask
	r.buf[tail] = packed
	r.count++
}

func (r *fifoRing) pop() (uint64, bool) {
	if r.count == 0 {
		return 0, false
	}
	v := r.buf[r.head]
	r.buf[r.head] = 0
	r.head = (r.head + 1) & r.mask
	r.count--
	return v, true
}

func (r *fifoRing) grow() {
	newLen := max(8, len(r.buf)*2)
	next := make([]uint64, newLen)
	for i := range r.count {
		next[i] = r.buf[(r.head+i)&r.mask]
	}
	r.buf = next
	r.head = 0
	r.mask = newLen - 1
}

func compactFIFORing[S S3FIFOInspector](r *fifoRing, insp S) {
	if r.count == 0 {
		r.head = 0
		return
	}
	w := 0
	for i := range r.count {
		packed := r.buf[(r.head+i)&r.mask]
		id, gen := unpackFIFOEntry(packed)
		if insp.IsLive(id, gen) {
			r.buf[w] = packed
			w++
		}
	}
	clear(r.buf[w:])
	r.head = 0
	r.count = w
}

func packFIFOEntry(id, gen uint32) uint64 {
	return (uint64(gen) << 32) | uint64(id)
}

func unpackFIFOEntry(packed uint64) (id, gen uint32) {
	return uint32(packed), uint32(packed >> 32)
}

// S3FIFO implements the SOSP 2023 S3-FIFO cache eviction state machine
// (Small = 10%, Main = 90%, metadata-only Ghost = 90% storing 64-bit key
// fingerprints) over pointer-free integer rings.
//
// Cache hits never touch S3FIFO; readers only perform a lock-free saturating
// atomic increment on the slot's 2-bit frequency counter (0..3).
type S3FIFO struct {
	small       fifoRing
	main        fifoRing
	ghost       GhostRing
	capacity    int
	smallTarget int
	liveSmall   int
	liveMain    int
}

// NewS3FIFO returns an S3FIFO configured for capacity slots.
func NewS3FIFO(capacity int) *S3FIFO {
	var q S3FIFO
	q.Init(capacity)
	return &q
}

// Init initializes or resets q for capacity slots.
func (q *S3FIFO) Init(capacity int) {
	if capacity <= 0 {
		*q = S3FIFO{}
		return
	}
	ringCap := nextPow2(max(16, capacity*2))
	q.small.init(ringCap)
	q.main.init(ringCap)
	q.ghost.Init(ghostCapFor(capacity))
	q.capacity = capacity
	q.smallTarget = smallTargetFor(capacity)
	q.liveSmall = 0
	q.liveMain = 0
}

// SetCapacity updates the target slot capacity (Small = 10%, Ghost = 90%) as
// elastic slabs enter or leave a pool without losing existing queue state.
func (q *S3FIFO) SetCapacity(capacity int) {
	if capacity <= 0 {
		q.capacity = 0
		q.smallTarget = 1
		return
	}
	if len(q.small.buf) == 0 {
		q.Init(capacity)
		return
	}
	q.capacity = capacity
	q.smallTarget = smallTargetFor(capacity)
	if wantGhost := ghostCapFor(capacity); wantGhost > q.ghost.Cap() {
		q.ghost.Grow(wantGhost)
	}
}

// Reset clears all Small, Main, and Ghost entries.
func (q *S3FIFO) Reset() {
	q.small.reset()
	q.main.reset()
	q.ghost.Reset()
	q.liveSmall = 0
	q.liveMain = 0
}

// Capacity returns the configured slot capacity of q.
func (q *S3FIFO) Capacity() int { return q.capacity }

// SmallTarget returns the 10% Small queue threshold of q.
func (q *S3FIFO) SmallTarget() int { return q.smallTarget }

// SmallLen returns the number of live entries currently in the Small queue.
func (q *S3FIFO) SmallLen() int { return q.liveSmall }

// MainLen returns the number of live entries currently in the Main queue.
func (q *S3FIFO) MainLen() int { return q.liveMain }

// LiveLen returns the total live entries across Small and Main.
func (q *S3FIFO) LiveLen() int { return q.liveSmall + q.liveMain }

// GhostLen returns the number of 64-bit fingerprints currently in Ghost.
func (q *S3FIFO) GhostLen() int { return q.ghost.Len() }

// ContainsGhost reports whether fingerprint is present in the Ghost queue.
func (q *S3FIFO) ContainsGhost(fingerprint uint64) bool {
	return q.ghost.Contains(fingerprint)
}

// RecordGhost inserts fingerprint into the Ghost FIFO directly (used when
// first-read ClassTextBlob blocks bypass L1 or when whole-slab eviction drops
// unpromoted Small entries).
func (q *S3FIFO) RecordGhost(fingerprint uint64) {
	if q.ghost.Cap() == 0 {
		q.ghost.Init(16)
	}
	q.ghost.Record(fingerprint)
}

// Unlink notifies q that a live entry previously residing in kind was removed
// out-of-band (for example by InvalidateObject or whole-slab eviction). Its
// stale ring token will be skipped lazily in O(1) when popped.
func (q *S3FIFO) Unlink(kind QueueKind) {
	switch kind {
	case QueueSmall:
		if q.liveSmall > 0 {
			q.liveSmall--
		}
	case QueueMain:
		if q.liveMain > 0 {
			q.liveMain--
		}
	}
}

// Admit enqueues (id, gen) into Main if forceMain is true or fingerprint hits
// Ghost, and into Small otherwise. Returns the destination QueueKind.
func (q *S3FIFO) Admit(id, gen uint32, fingerprint uint64, forceMain bool) QueueKind {
	if len(q.small.buf) == 0 {
		q.Init(max(16, q.capacity))
	}
	inGhost := q.ghost.Take(fingerprint)
	packed := packFIFOEntry(id, gen)
	if forceMain || inGhost {
		q.main.push(packed)
		q.liveMain++
		return QueueMain
	}
	q.small.push(packed)
	q.liveSmall++
	return QueueSmall
}

// AdmitCompact is like Admit, but compacts stale unlinked tokens in-place
// before growing a full ring buffer so repeated out-of-band invalidations never
// allocate additional ring memory.
func AdmitCompact[S S3FIFOInspector](q *S3FIFO, id, gen uint32, fingerprint uint64, forceMain bool, insp S) QueueKind {
	if len(q.small.buf) == 0 {
		q.Init(max(16, q.capacity))
	}
	inGhost := q.ghost.Take(fingerprint)
	packed := packFIFOEntry(id, gen)
	if forceMain || inGhost {
		if q.main.count == len(q.main.buf) {
			compactFIFORing(&q.main, insp)
		}
		q.main.push(packed)
		q.liveMain++
		return QueueMain
	}
	if q.small.count == len(q.small.buf) {
		compactFIFORing(&q.small, insp)
	}
	q.small.push(packed)
	q.liveSmall++
	return QueueSmall
}

// Evict runs the S3-FIFO hand until one unpinned victim is evicted, returning
// (victimID, true). Pinned slots (insp.IsPinned(id) == true) are re-enqueued
// once without disturbing their frequency; if every live slot across Small and
// Main is currently pinned (or q is empty), Evict returns (0, false) without
// deadlocking.
func (q *S3FIFO) Evict(insp S3FIFOInspector) (uint32, bool) {
	return EvictS3FIFO(q, insp)
}

// EvictS3FIFO is the generic monomorphized form of S3FIFO.Evict, eliminating
// interface dispatch when insp is a concrete value struct.
func EvictS3FIFO[S S3FIFOInspector](q *S3FIFO, insp S) (uint32, bool) {
	if q.liveSmall+q.liveMain == 0 && q.small.count+q.main.count == 0 {
		return 0, false
	}

	sPinnedLimit := q.liveSmall
	mPinnedLimit := q.liveMain
	sPinnedSeen := 0
	mPinnedSeen := 0

	for q.small.count > 0 || q.main.count > 0 {
		canTrySmall := q.small.count > 0 && sPinnedSeen < max(1, sPinnedLimit)
		canTryMain := q.main.count > 0 && mPinnedSeen < max(1, mPinnedLimit)
		if !canTrySmall && !canTryMain {
			return 0, false
		}

		preferSmall := q.liveSmall >= q.smallTarget || q.liveMain == 0 || !canTryMain
		if preferSmall && canTrySmall {
			packed, ok := q.small.pop()
			if !ok {
				continue
			}
			id, gen := unpackFIFOEntry(packed)
			if !insp.IsLive(id, gen) {
				continue
			}
			if insp.IsPinned(id) {
				q.small.push(packed)
				sPinnedSeen++
				continue
			}
			if insp.Freq(id) > 0 {
				insp.SetFreq(id, 0)
				insp.SetQueue(id, QueueMain)
				if q.liveSmall > 0 {
					q.liveSmall--
				}
				q.liveMain++
				mPinnedLimit++
				if q.main.count == len(q.main.buf) {
					compactFIFORing(&q.main, insp)
				}
				q.main.push(packed)
				continue
			}
			if q.liveSmall > 0 {
				q.liveSmall--
			}
			insp.SetQueue(id, QueueNone)
			q.ghost.Record(insp.Fingerprint(id))
			return id, true
		}

		if canTryMain {
			packed, ok := q.main.pop()
			if !ok {
				continue
			}
			id, gen := unpackFIFOEntry(packed)
			if !insp.IsLive(id, gen) {
				continue
			}
			if insp.IsPinned(id) {
				q.main.push(packed)
				mPinnedSeen++
				continue
			}
			if f := insp.Freq(id); f > 0 {
				insp.SetFreq(id, f-1)
				q.main.push(packed)
				continue
			}
			if q.liveMain > 0 {
				q.liveMain--
			}
			insp.SetQueue(id, QueueNone)
			return id, true
		}
	}

	return 0, false
}

func smallTargetFor(capacity int) int {
	return max(1, capacity/10)
}

func ghostCapFor(capacity int) int {
	return max(1, (capacity*9+9)/10)
}
