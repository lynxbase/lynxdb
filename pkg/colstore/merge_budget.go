package colstore

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"

	"golang.org/x/sync/semaphore"
)

// ErrMergeMemory reports a range that cannot fit even without competing
// merges. Waiting for another range to finish would never make it fit.
var ErrMergeMemory = errors.New("colstore: insufficient merge memory")

// MergeMemoryError reports the bytes needed for a merge and the server limit.
type MergeMemoryError struct {
	Need, Limit int64
	run         uint64
}

func (e *MergeMemoryError) Error() string {
	return fmt.Sprintf("%v: need %d bytes, storage.merge_memory allows %d", ErrMergeMemory, e.Need, e.Limit)
}

func (e *MergeMemoryError) Unwrap() error { return ErrMergeMemory }

// MergeBudget limits the bytes reserved by range merges and their dictionaries
// across stores. Closing a store cancels only its own waiters.
type MergeBudget struct {
	limit int64
	space *semaphore.Weighted
	// A partition change may need memory held by a range of another
	// store that is yielding to flushes. Let all holders drain together.
	draining atomic.Int64
}

// NewMergeBudget creates a budget in bytes. Zero selects a quarter of
// available memory, capped at 1 GiB per logical processor.
func NewMergeBudget(bytes int64) *MergeBudget {
	if bytes <= 0 {
		bytes = defaultMergeMemory(runtime.GOMAXPROCS(0), physicalMemory())
	}
	return &MergeBudget{limit: bytes, space: semaphore.NewWeighted(bytes)}
}

func defaultMergeMemory(cores int, memory uint64) int64 {
	if memory == 0 {
		memory = uint64(cores) * unknownMemoryPerCore
	}
	return max(1, min(int64(memory/4), int64(cores)<<30))
}

// MergeMemoryBudget returns the shared budget or makes a private one from
// the store's settings.
func (opts StoreOptions) MergeMemoryBudget() *MergeBudget {
	if opts.MergeBudget != nil {
		return opts.MergeBudget
	}
	n := opts.MergeMemory
	if n == 0 && opts.MergeBlocks > 0 {
		n = int64(opts.MergeBlocks) * mergeBlockBytes
	}
	return NewMergeBudget(n)
}

// Limit returns the configured capacity in bytes.
func (b *MergeBudget) Limit() int64 { return b.limit }

func (b *MergeBudget) acquire(ctx context.Context, n int64) error {
	if n < 0 || n > b.limit {
		return &MergeMemoryError{Need: n, Limit: b.limit}
	}
	return b.space.Acquire(ctx, n)
}

// TryAcquire reserves bytes without waiting. A merge that already holds
// memory must never wait for more while other merges may do the same.
func (b *MergeBudget) TryAcquire(bytes int64) bool {
	return bytes >= 0 && bytes <= b.limit && b.space.TryAcquire(bytes)
}

// Release returns the bytes of a successful reservation.
func (b *MergeBudget) Release(bytes int64) { b.space.Release(bytes) }
