package objstore

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/mem"
)

// Op identifies a Store method invoked through FaultStore.
type Op string

const (
	OpGetRange Op = "get_range"
	OpPut      Op = "put"
	OpHead     Op = "head"
	OpList     Op = "list"
	OpDelete   Op = "delete"
)

// FaultAction describes deterministic fault injection for one Store call.
type FaultAction struct {
	Delay       time.Duration // Optional artificial latency before running or failing
	Err         error         // If non-nil, fail the operation immediately with Err
	CorruptByte bool          // If true on OpGetRange, flip the first byte after reading
	ShortBytes  int           // If > 0 on OpGetRange, truncate read to ShortBytes and return ErrShortRead
}

// FaultHook inspects an incoming Store call (0-indexed callSeq for that Op) and
// returns a FaultAction. Returning a zero FaultAction lets the call proceed normally.
type FaultHook func(op Op, key string, callSeq int64) FaultAction

// FaultStore wraps a backing Store (typically MemStore) with deterministic
// latency, error, truncation, and byte-corruption injection plus atomic call counters.
type FaultStore struct {
	inner Store

	mu   sync.RWMutex // guards hook
	hook FaultHook

	gets         atomic.Int64
	puts         atomic.Int64
	heads        atomic.Int64
	lists        atomic.Int64
	deletes      atomic.Int64
	alignedPool  mem.AlignedPool
	coalescePool mem.Pool[CoalesceScratch]
}

// NewFaultStore wraps inner with fault-injection capabilities.
func NewFaultStore(inner Store) *FaultStore {
	return &FaultStore{inner: inner}
}

// SetHook installs or clears (when hook is nil) the active FaultHook.
func (f *FaultStore) SetHook(hook FaultHook) {
	f.mu.Lock()
	f.hook = hook
	f.mu.Unlock()
}

// Counts returns total calls observed per operation class.
func (f *FaultStore) Counts() (gets, puts, heads, lists, deletes int64) {
	return f.gets.Load(), f.puts.Load(), f.heads.Load(), f.lists.Load(), f.deletes.Load()
}

func (f *FaultStore) eval(ctx context.Context, op Op, key string, seq int64) (FaultAction, error) {
	f.mu.RLock()
	hook := f.hook
	f.mu.RUnlock()
	if hook == nil {
		return FaultAction{}, nil
	}
	act := hook(op, key, seq)
	if act.Delay > 0 {
		timer := time.NewTimer(act.Delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()

			return FaultAction{}, ctx.Err()
		}
	}
	if act.Err != nil {
		return act, act.Err
	}

	return act, nil
}

// GetRange delegates to the wrapped Store unless intercepted by the active FaultHook.
func (f *FaultStore) GetRange(ctx context.Context, key string, r ByteRange, dst []byte, opts GetOptions) (int, error) {
	seq := f.gets.Add(1) - 1
	act, err := f.eval(ctx, OpGetRange, key, seq)
	if err != nil {
		return 0, err
	}
	n, err := f.inner.GetRange(ctx, key, r, dst, opts)
	if err != nil {
		return n, err
	}
	if act.ShortBytes > 0 && act.ShortBytes < n {
		clear(dst[act.ShortBytes:n])

		return act.ShortBytes, ErrShortRead
	}
	if act.CorruptByte && n > 0 {
		dst[0] ^= 0xff
	}

	return n, nil
}

// GetRangesCoalesced runs coalesced range reads against f so per-GET hooks apply.
func (f *FaultStore) GetRangesCoalesced(
	ctx context.Context,
	key string,
	ranges []ByteRange,
	opts GetOptions,
	onRange func(idx int, data []byte) error,
) error {
	return executeCoalescedRanges(ctx, f, &f.alignedPool, &f.coalescePool, key, ranges, opts, DefaultCoalescePolicy(opts.Class), 16, onRange)
}

// Put delegates to the wrapped Store unless intercepted by the active FaultHook.
func (f *FaultStore) Put(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	seq := f.puts.Add(1) - 1
	if _, err := f.eval(ctx, OpPut, key, seq); err != nil {
		return ObjectMeta{}, err
	}

	return f.inner.Put(ctx, key, body, opts)
}

// PutIfNoneMatch delegates conditional creation to the wrapped Store.
func (f *FaultStore) PutIfNoneMatch(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	seq := f.puts.Add(1) - 1
	if _, err := f.eval(ctx, OpPut, key, seq); err != nil {
		return ObjectMeta{}, err
	}

	return f.inner.PutIfNoneMatch(ctx, key, body, opts)
}

// PutIfMatch delegates conditional CAS update to the wrapped Store.
func (f *FaultStore) PutIfMatch(ctx context.Context, key string, etag string, body io.Reader, opts PutOptions) (ObjectMeta, error) {
	seq := f.puts.Add(1) - 1
	if _, err := f.eval(ctx, OpPut, key, seq); err != nil {
		return ObjectMeta{}, err
	}

	return f.inner.PutIfMatch(ctx, key, etag, body, opts)
}

// Head delegates metadata lookup to the wrapped Store.
func (f *FaultStore) Head(ctx context.Context, key string) (ObjectMeta, error) {
	seq := f.heads.Add(1) - 1
	if _, err := f.eval(ctx, OpHead, key, seq); err != nil {
		return ObjectMeta{}, err
	}

	return f.inner.Head(ctx, key)
}

// List delegates prefix listing to the wrapped Store.
func (f *FaultStore) List(ctx context.Context, prefix string, fn func(ObjectMeta) error) error {
	seq := f.lists.Add(1) - 1
	if _, err := f.eval(ctx, OpList, prefix, seq); err != nil {
		return err
	}

	return f.inner.List(ctx, prefix, fn)
}

// Delete delegates object deletion to the wrapped Store.
func (f *FaultStore) Delete(ctx context.Context, key string) error {
	seq := f.deletes.Add(1) - 1
	if _, err := f.eval(ctx, OpDelete, key, seq); err != nil {
		return err
	}

	return f.inner.Delete(ctx, key)
}

// Close closes the wrapped Store.
func (f *FaultStore) Close() error {
	return f.inner.Close()
}
