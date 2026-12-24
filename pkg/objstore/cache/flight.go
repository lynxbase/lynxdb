package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

var closedFlightChan = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// FlightStats reports cumulative singleflight call, deduplication,
// per-waiter cancellation, and all-waiter downstream abort counts by PriorityClass.
type FlightStats struct {
	Calls    [numPriorityClasses]int64
	Deduped  [numPriorityClasses]int64
	Canceled [numPriorityClasses]int64
	Aborted  [numPriorityClasses]int64
}

// flight implements context.Context directly with lazy Done-channel creation
// so cold singleflight misses avoid allocating a separate context.cancelCtx
// and CancelFunc closure.
type flight[V any] struct {
	done           chan struct{}
	cancelCh       atomic.Pointer[chan struct{}]
	val            V
	err            error
	panicVal       any
	waiters        int
	deliveriesLeft int
	everShared     bool
	finished       bool
	sharedAtom     atomic.Bool
	canceledAtom   atomic.Bool
}

func (f *flight[V]) Deadline() (time.Time, bool) { return time.Time{}, false }

func (f *flight[V]) Value(_ any) any { return nil }

func (f *flight[V]) Err() error {
	if f.canceledAtom.Load() {
		return context.Canceled
	}
	return nil
}

func (f *flight[V]) Done() <-chan struct{} {
	if p := f.cancelCh.Load(); p != nil {
		return *p
	}
	ch := make(chan struct{})
	if f.cancelCh.CompareAndSwap(nil, &ch) {
		return ch
	}
	return *f.cancelCh.Load()
}

func (f *flight[V]) cancelFlight() {
	if !f.canceledAtom.CompareAndSwap(false, true) {
		return
	}
	if f.cancelCh.CompareAndSwap(nil, &closedFlightChan) {
		return
	}
	close(*f.cancelCh.Load())
}

type flightShardCore[V any] struct {
	mu       sync.Mutex
	m        map[BlockKey]*flight[V]
	calls    [numPriorityClasses]atomic.Int64
	deduped  [numPriorityClasses]atomic.Int64
	canceled [numPriorityClasses]atomic.Int64
	aborted  [numPriorityClasses]atomic.Int64
}

// flightShard pads each shard to a multiple of 128 bytes so concurrent cold
// misses across CPU cores never false-share adjacent spatial-prefetcher lines.
type flightShard[V any] struct {
	flightShardCore[V]
	_ [(128 - (unsafe.Sizeof(flightShardCore[int]{}) % 128)) % 128]byte
}

var _ [unsafe.Sizeof(flightShard[int]{}) % 128]byte

// FlightGroup deduplicates concurrent cold misses on identical 32-byte
// BlockKeys across 64 cache-line-isolated shards using waiter-refcounted
// context cancellation.
//
// Individual waiter cancellations unblock that caller immediately with
// ctx.Err() without interrupting the shared downstream fetch; the underlying
// detached flightCtx is canceled only when the active waiter count drops to 0.
// The zero value is ready for concurrent use.
type FlightGroup[V any] struct {
	// Retain and Release are optional lifecycle hooks for reference-counted
	// values (such as pinned L1 Handles). When set, each surviving caller
	// receives an independently retained copy of V, and if all callers cancel
	// before receiving V, Release cleans up the orphaned base reference.
	Retain  func(V) V
	Release func(V)

	dedupSink *[numPriorityClasses]atomic.Int64
	shards    [NumShards]flightShard[V]
}

// NewFlightGroup returns a new 64-shard context-aware FlightGroup.
func NewFlightGroup[V any]() *FlightGroup[V] {
	g := &FlightGroup[V]{}
	for i := range g.shards {
		g.shards[i].m = make(map[BlockKey]*flight[V], 8)
	}
	return g
}

// Do executes fn once for concurrent callers sharing key.
//
// fn receives a detached context that stays live as long as at least one
// caller remains waiting, and cancels immediately if every waiting caller's
// context is canceled. shared reports whether the result was shared across
// multiple concurrent callers.
func (g *FlightGroup[V]) Do(
	ctx context.Context,
	key BlockKey,
	fn func(ctx context.Context) (V, error),
) (val V, shared bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		var zero V
		return zero, false, err
	}

	cls := key.Class & 3
	s := &g.shards[key.Shard()]
	s.calls[cls].Add(1)

	s.mu.Lock()
	if s.m == nil {
		s.m = make(map[BlockKey]*flight[V], 8)
	}
	f, joined := s.m[key]
	if joined {
		f.waiters++
		if !f.everShared {
			f.everShared = true
			f.sharedAtom.Store(true)
		}
		s.mu.Unlock()

		s.deduped[cls].Add(1)
		if g.dedupSink != nil {
			g.dedupSink[cls].Add(1)
		}
		if st := objstore.IOStatsFrom(ctx); st != nil {
			st.SingleflightDedupedBlocks.Add(1)
		}
	} else {
		f = &flight[V]{
			done:    make(chan struct{}),
			waiters: 1,
		}
		s.m[key] = f
		s.mu.Unlock()

		go g.execute(s, key, f, fn)
	}

	select {
	case <-f.done:
		return g.deliver(s, f)
	case <-ctx.Done():
		return g.cancelWaiter(s, key, cls, f, ctx.Err())
	}
}

func (g *FlightGroup[V]) execute(
	s *flightShard[V],
	key BlockKey,
	f *flight[V],
	fn func(ctx context.Context) (V, error),
) {
	var (
		val      V
		err      error
		panicVal any
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicVal = r
			}
		}()
		val, err = fn(f)
	}()

	s.mu.Lock()
	if s.m[key] == f {
		delete(s.m, key)
	}
	f.val = val
	f.err = err
	f.panicVal = panicVal
	f.finished = true
	f.deliveriesLeft = f.waiters
	needOrphanRelease := f.deliveriesLeft == 0 && panicVal == nil && err == nil && g.Release != nil
	s.mu.Unlock()

	f.cancelFlight()
	close(f.done)

	if needOrphanRelease {
		g.Release(val)
	}
}

func (g *FlightGroup[V]) deliver(s *flightShard[V], f *flight[V]) (V, bool, error) {
	if g.Retain == nil && g.Release == nil {
		if f.panicVal != nil {
			panic(f.panicVal)
		}
		if f.err != nil {
			var zero V
			return zero, f.sharedAtom.Load(), f.err
		}
		return f.val, f.sharedAtom.Load(), nil
	}

	s.mu.Lock()
	f.deliveriesLeft--
	last := f.deliveriesLeft == 0
	shared := f.everShared
	s.mu.Unlock()

	if f.panicVal != nil {
		panic(f.panicVal)
	}
	if f.err != nil {
		var zero V
		return zero, shared, f.err
	}
	if last && g.Retain != nil && g.Release != nil {
		return f.val, shared, nil
	}
	out := f.val
	if g.Retain != nil {
		out = g.Retain(out)
	}
	if last && g.Release != nil {
		g.Release(f.val)
	}
	return out, shared, nil
}

func (g *FlightGroup[V]) cancelWaiter(
	s *flightShard[V],
	key BlockKey,
	cls objstore.PriorityClass,
	f *flight[V],
	ctxErr error,
) (V, bool, error) {
	var zero V

	s.mu.Lock()
	if !f.finished {
		f.waiters--
		abort := f.waiters == 0
		if abort && s.m[key] == f {
			delete(s.m, key)
		}
		shared := f.everShared
		s.mu.Unlock()

		s.canceled[cls].Add(1)
		if abort {
			s.aborted[cls].Add(1)
			f.cancelFlight()
		}
		return zero, shared, ctxErr
	}

	f.deliveriesLeft--
	needRelease := f.deliveriesLeft == 0 && f.panicVal == nil && f.err == nil && g.Release != nil
	val := f.val
	shared := f.everShared
	s.mu.Unlock()

	s.canceled[cls].Add(1)
	if needRelease {
		g.Release(val)
	}
	return zero, shared, ctxErr
}

// InFlight returns the total number of active in-flight keys across all 64 shards.
func (g *FlightGroup[V]) InFlight() int {
	total := 0
	for i := range g.shards {
		s := &g.shards[i]
		s.mu.Lock()
		total += len(s.m)
		s.mu.Unlock()
	}
	return total
}

// Stats returns a point-in-time snapshot of cumulative singleflight counters.
func (g *FlightGroup[V]) Stats() FlightStats {
	var st FlightStats
	for i := range g.shards {
		s := &g.shards[i]
		for c := range numPriorityClasses {
			st.Calls[c] += s.calls[c].Load()
			st.Deduped[c] += s.deduped[c].Load()
			st.Canceled[c] += s.canceled[c].Load()
			st.Aborted[c] += s.aborted[c].Load()
		}
	}
	return st
}
