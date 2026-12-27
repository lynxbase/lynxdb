package exec

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	sharedShards     = 128
	sharedShardMask  = sharedShards - 1
	sharedShardShift = 48 // bits [48..54], disjoint from ByteTable's H2 bits [57..63]
)

// sharedGroups assigns the same dense ID to every occurrence of a group,
// including occurrences on different workers or on opposite sides of a spill.
type sharedGroups struct {
	count     atomic.Uint32
	heldBytes atomic.Int64
	shards    [sharedShards]groupShard
}

const sharedGroupBytes = int64(unsafe.Sizeof(sharedGroups{}))

type groupShard struct {
	mu       sync.Mutex
	arena    *mem.Arena
	table    *vec.ByteTable
	ids      []uint32
	nextID   uint32
	endID    uint32
	acct     mem.Account
	lastHeld int64
	// Keep adjacent locks off the same cache line on ARM64.
	_ [128]byte
}

func (s *sharedGroups) id(w *worker, key []byte, hash uint64) uint32 {
	if w.x.keyEmbedded.Load() {
		return keyEmbeddedGroupID
	}
	if len(w.x.workers) == 1 {
		sh := &s.shards[0]
		sh.use(w)
		id := sh.id(s, w, key, hash)
		if w.x.spill != nil && w.x.budget != nil {
			w.x.checkKeyEmbedded()
		}
		return id
	}
	sh := &s.shards[(hash>>sharedShardShift)&sharedShardMask]
	sh.mu.Lock()
	sh.use(w)
	id := sh.id(s, w, key, hash)
	sh.mu.Unlock()
	if id&127 == 0 && w.x.spill != nil && w.x.budget != nil {
		w.x.checkKeyEmbedded()
	}
	return id
}

func (sh *groupShard) use(w *worker) {
	if sh.table == nil {
		if w.x.spill != nil && w.x.budget != nil {
			sh.arena = mem.NewArenaWithBudget(w.x.budget, w.x.op)
			sh.table = vec.NewByteTable(sh.arena)
		} else {
			sh.table = vec.NewByteTable(w.arena)
		}
		sh.acct.Init(w.x.budget, w.x.op)
		return
	}
	if sh.arena == nil {
		// In-RAM fast path: borrow caller's arena (all worker arenas outlive
		// the merge) so touching a shard never allocates a dedicated slab.
		sh.table.SetArena(w.arena)
	}
}

func (sh *groupShard) id(s *sharedGroups, w *worker, key []byte, hash uint64) uint32 {
	before := sh.table.Len()
	local := sh.table.IDHashed(key, hash)
	if local == before {
		arena := sh.arena
		if arena == nil {
			arena = w.arena
		}
		if len(w.x.workers) == 1 {
			s.count.Store(uint32(local + 1))
		} else {
			if sh.nextID == sh.endID {
				block := uint32(1)
				if local >= 16 {
					block = uint32(min(local, 256))
				}
				base := s.count.Add(block) - block
				sh.nextID = base
				sh.endID = base + block
			}
			gid := sh.nextID
			sh.nextID++
			sh.ids = append(mem.Grow(arena, sh.ids, 1), gid)
		}
		r := int64(sh.table.Retained())
		if r != sh.acct.Held() {
			_ = sh.acct.SetNow(r)
		}
		curHeld := r
		if sh.arena != nil {
			curHeld += int64(sh.arena.Size())
		}
		if delta := curHeld - sh.lastHeld; delta != 0 {
			sh.lastHeld = curHeld
			s.heldBytes.Add(delta)
		}
	}
	return sh.global(local)
}

// With one worker a single table numbers all keys in global order.
func (sh *groupShard) global(local int) uint32 {
	if sh.ids == nil {
		return uint32(local)
	}
	return sh.ids[local]
}

// held returns a race-free snapshot of the bytes held across all shards.
func (s *sharedGroups) held() int {
	return int(sharedGroupBytes + s.heldBytes.Load())
}

func (s *sharedGroups) release() {
	for i := range s.shards {
		sh := &s.shards[i]
		if sh.table != nil {
			sh.table.Release()
			sh.table = nil
		}
		if sh.arena != nil {
			sh.arena.Free()
			sh.arena = nil
		}
		sh.ids = nil
		sh.nextID = 0
		sh.endID = 0
		sh.lastHeld = 0
		sh.acct.ReleaseAll()
	}
	s.heldBytes.Store(0)
}

// sharedRunIDs groups the block's lookups by shard so one lock acquisition
// resolves all the runs of that shard.
func (a *aggWorker) sharedRunIDs(p *keyPart, inPlace bool) {
	shared, s := a.w.x.shared, a.s
	if a.w.x.keyEmbedded.Load() {
		for g := range s.lhash {
			s.lglobal[g] = keyEmbeddedGroupID
		}
		return
	}
	if len(a.w.x.workers) == 1 {
		sh := &shared.shards[0]
		sh.use(a.w)
		for g, h := range s.lhash {
			if a.w.x.keyEmbedded.Load() {
				s.lglobal[g] = keyEmbeddedGroupID
				continue
			}
			s.lglobal[g] = sh.id(shared, a.w, a.localKey(p, inPlace, g), h)
			if g&127 == 127 && a.w.x.spill != nil && a.w.x.budget != nil {
				a.w.x.checkKeyEmbedded()
			}
		}
		if a.w.x.spill != nil && a.w.x.budget != nil {
			a.w.x.checkKeyEmbedded()
		}
		return
	}
	// Before a run receives its ID, its slot links to the next run of
	// this shard (one-based so zero ends the list).
	var heads [sharedShards]uint32
	for g := len(s.lhash) - 1; g >= 0; g-- {
		i := (s.lhash[g] >> sharedShardShift) & sharedShardMask
		s.lglobal[g], heads[i] = heads[i], uint32(g+1)
	}
	for i, head := range heads {
		if head == 0 {
			continue
		}
		sh := &shared.shards[i]
		func() {
			sh.mu.Lock()
			defer sh.mu.Unlock()
			sh.use(a.w)
			for head != 0 {
				g := int(head - 1)
				head = s.lglobal[g]
				if a.w.x.keyEmbedded.Load() {
					s.lglobal[g] = keyEmbeddedGroupID
					continue
				}
				s.lglobal[g] = sh.id(shared, a.w, a.localKey(p, inPlace, g), s.lhash[g])
			}
		}()
		if a.w.x.spill != nil && a.w.x.budget != nil {
			a.w.x.checkKeyEmbedded()
		}
	}
}

// sharedTableRange resolves global shared group IDs for newly inserted worker
// table groups [from, to) in a single batched pass per shard, replacing
// per-key mutex acquisitions when a query combines COUNT(DISTINCT) with other
// aggregates.
func (a *aggWorker) sharedTableRange(from, to int) {
	if from >= to {
		return
	}
	n := to - from
	shared := a.w.x.shared
	if a.w.x.keyEmbedded.Load() {
		for g := from; g < to; g++ {
			a.global[g] = keyEmbeddedGroupID
			a.words[g*a.stride+a.plan.group] = int64(keyEmbeddedGroupID)
		}

		return
	}
	if len(a.w.x.workers) == 1 {
		sh := &shared.shards[0]
		sh.use(a.w)
		for g := from; g < to; g++ {
			var gid uint32
			if a.w.x.keyEmbedded.Load() {
				gid = keyEmbeddedGroupID
			} else {
				gid = sh.id(shared, a.w, a.table.Key(g), a.table.KeyHash(g))
			}
			a.global[g] = gid
			a.words[g*a.stride+a.plan.group] = int64(gid)
			if (g-from)&127 == 127 && a.w.x.spill != nil && a.w.x.budget != nil {
				a.w.x.checkKeyEmbedded()
			}
		}
		if a.w.x.spill != nil && a.w.x.budget != nil {
			a.w.x.checkKeyEmbedded()
		}

		return
	}
	s := a.s
	s.lrows = sized(s.lrows, n)
	next := s.lrows
	var heads [sharedShards]uint32
	for j := n - 1; j >= 0; j-- {
		g := from + j
		i := (a.table.KeyHash(g) >> sharedShardShift) & sharedShardMask
		next[j], heads[i] = heads[i], uint32(j+1)
	}
	for i, head := range heads {
		if head == 0 {
			continue
		}
		sh := &shared.shards[i]
		func() {
			sh.mu.Lock()
			defer sh.mu.Unlock()
			sh.use(a.w)
			for head != 0 {
				j := int(head - 1)
				head = next[j]
				g := from + j
				var gid uint32
				if a.w.x.keyEmbedded.Load() {
					gid = keyEmbeddedGroupID
				} else {
					gid = sh.id(shared, a.w, a.table.Key(g), a.table.KeyHash(g))
				}
				a.global[g] = gid
				a.words[g*a.stride+a.plan.group] = int64(gid)
			}
		}()
		if a.w.x.spill != nil && a.w.x.budget != nil {
			a.w.x.checkKeyEmbedded()
		}
	}
}
