package exec

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// sharedGroups assigns the same dense ID to every occurrence of a group,
// including occurrences on different workers or on opposite sides of a spill.
type sharedGroups struct {
	count  atomic.Uint32
	shards [64]groupShard
}

const sharedGroupBytes = int64(unsafe.Sizeof(sharedGroups{}))

type groupShard struct {
	mu    sync.Mutex
	table *vec.ByteTable
	ids   []uint32
	acct  mem.Account
	// Keep adjacent locks off the same cache line on ARM64.
	_ [128]byte
}

func (s *sharedGroups) id(w *worker, key []byte, hash uint64) uint32 {
	if len(w.x.workers) == 1 {
		sh := &s.shards[0]
		sh.use(w)
		return sh.id(s, w, key, hash)
	}
	sh := &s.shards[hash>>58]
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.use(w)
	return sh.id(s, w, key, hash)
}

func (sh *groupShard) use(w *worker) {
	if sh.table == nil {
		sh.table = vec.NewByteTable(w.arena)
		sh.acct.Init(w.x.budget, w.x.op)
	} else {
		// All worker arenas outlive the merge. Borrow the caller's arena so
		// touching a shard does not require a separate slab for its first key.
		sh.table.SetArena(w.arena)
	}
}

func (sh *groupShard) id(s *sharedGroups, w *worker, key []byte, hash uint64) uint32 {
	before := sh.table.Len()
	local := sh.table.IDHashed(key, hash)
	if local == before {
		if len(w.x.workers) == 1 {
			s.count.Store(uint32(local + 1))
		} else {
			sh.ids = append(mem.Grow(w.arena, sh.ids, 1), s.count.Add(1)-1)
		}
		if r := int64(sh.table.Retained()); r != sh.acct.Held() {
			_ = sh.acct.SetNow(r)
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

func (s *sharedGroups) held() int {
	n := int(sharedGroupBytes)
	for i := range s.shards {
		if t := s.shards[i].table; t != nil {
			n += t.Retained()
		}
	}
	return n
}

func (s *sharedGroups) release() {
	for i := range s.shards {
		sh := &s.shards[i]
		if sh.table != nil {
			sh.table.Release()
			sh.acct.ReleaseAll()
		}
	}
}

// sharedRunIDs groups the block's lookups by shard so one lock acquisition
// resolves all the runs of that shard.
func (a *aggWorker) sharedRunIDs(p *keyPart, inPlace bool) {
	shared, s := a.w.x.shared, a.s
	if len(a.w.x.workers) == 1 {
		sh := &shared.shards[0]
		sh.use(a.w)
		for g, h := range s.lhash {
			s.lglobal[g] = sh.id(shared, a.w, a.localKey(p, inPlace, g), h)
		}
		return
	}
	// Before a run receives its ID, its slot links to the next run of
	// this shard (one-based so zero ends the list).
	var heads [64]uint32
	for g := len(s.lhash) - 1; g >= 0; g-- {
		i := s.lhash[g] >> 58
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
				s.lglobal[g] = sh.id(shared, a.w, a.localKey(p, inPlace, g), s.lhash[g])
			}
		}()
	}
}
