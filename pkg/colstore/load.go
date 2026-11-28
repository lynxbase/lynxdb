package colstore

import (
	"context"
	"math"
	"sync"

	"github.com/lynxbase/lynxdb/pkg/colstore/shred"
)

// loadSlots is the number of groups of a load that are written at once,
// each on half of the cores, as two flushes are.
const loadSlots = 2

// Loader takes the rows of a load as batches: Batch gives one to fill and
// Put takes it back. Both are safe for concurrent use.
type Loader struct {
	s   *Store
	ctx context.Context
	// Since is the least time of a row that the load keeps, in unix
	// nanoseconds: the start of the partition that holds the retention's
	// cutoff, or math.MinInt64 to keep every row.
	Since int64
	// At is when the load began, in unix nanoseconds: the time of a row
	// that carries none.
	At int64

	mu   sync.Mutex
	cond *sync.Cond
	// group gathers the batches that the next run is written from, and
	// writing counts the groups whose runs are being written.
	group      []*shred.Batch
	groupBytes int
	writing    int
	files      []*PartFile
	err        error
	done       sync.WaitGroup
}

// TimeFields returns the paths whose value becomes the time of a row, in
// the order they are tried.
func (l *Loader) TimeFields() []string {
	o := l.s.shredOptions()
	if o.TimeField == "" {
		return o.TimeFields
	}

	return append([]string{o.TimeField}, o.TimeFields...)
}

// Batch returns an empty batch to fill.
func (l *Loader) Batch() *shred.Batch { return l.s.spare.take(l.s.shredOptions()) }

// Put takes a filled batch, which the caller must not use afterwards. It
// waits while the rows taken before it wait to be written, so that a load
// holds about three times half the store's BufferBytes of rows, and returns
// the error of a write that failed, of the context, or ErrClosed once the
// store closes.
func (l *Loader) Put(b *shred.Batch) error {
	if b.Rows == 0 {
		l.s.spare.keep(b, len(l.s.shards))

		return nil
	}
	budget := max(l.s.opts.BufferBytes/2, 1)
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.err == nil && l.writing >= loadSlots && l.groupBytes >= budget {
		l.cond.Wait()
	}
	if err := l.failed(); err != nil {
		l.s.spare.keep(b, len(l.s.shards))

		return err
	}
	l.group = append(l.group, b)
	l.groupBytes += b.Bytes
	if l.groupBytes >= budget && l.writing < loadSlots {
		l.write()
	}

	return nil
}

// failed returns why the load cannot go on; the caller holds l.mu.
func (l *Loader) failed() error {
	switch {
	case l.err != nil:
		return l.err
	case l.s.closed.Load():
		l.err = ErrClosed
	case l.ctx.Err() != nil:
		l.err = l.ctx.Err()
	}

	return l.err
}

// write writes the gathered batches as runs beside the caller; the caller
// holds l.mu.
func (l *Loader) write() {
	group := l.group
	l.group, l.groupBytes = nil, 0
	l.writing++
	l.done.Add(1)
	go func() {
		defer l.done.Done()
		l.s.flushWrites.Add(1)
		files, err := l.s.writeRuns(group, make(chan struct{}))
		l.s.flushWrites.Add(-1)
		for _, pf := range files {
			if err == nil {
				err = pf.park()
			}
		}
		for _, b := range group {
			l.s.spare.keep(b, len(l.s.shards))
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		l.writing--
		l.files = append(l.files, files...)
		if err != nil && l.err == nil {
			l.err = err
		}
		budget := max(l.s.opts.BufferBytes/2, 1)
		if l.err == nil && l.groupBytes >= budget {
			l.write()
		}
		l.cond.Broadcast()
	}()
}

// finish writes the batches left and waits for every write.
func (l *Loader) finish() error {
	l.mu.Lock()
	if l.failed() == nil && len(l.group) > 0 {
		l.write()
	}
	l.mu.Unlock()
	l.done.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, b := range l.group {
		l.s.spare.keep(b, len(l.s.shards))
	}
	l.group = nil

	return l.failed()
}

// Load writes the rows that fill puts as runs of their own and makes them
// visible together once fill returns without an error: a query sees all of
// them or none, and a crash before the end leaves none. When fill or a write
// fails, nothing is kept and Load returns the error. since is the least
// time of a row the load keeps, as Intake.Since is for AppendRows.
func (s *Store) Load(ctx context.Context, since int64, fill func(*Loader) error) error {
	s.appending.RLock()
	if s.closed.Load() {
		s.appending.RUnlock()

		return ErrClosed
	}
	s.loads.Add(1)
	s.appending.RUnlock()
	defer s.loads.Done()
	l := &Loader{s: s, ctx: ctx, Since: math.MinInt64, At: timeNow().UnixNano()}
	if since != 0 {
		l.Since = s.partitionStart(since)
	}
	l.cond = sync.NewCond(&l.mu)
	err := fill(l)
	if err != nil {
		l.mu.Lock()
		if l.err == nil {
			l.err = err
		}
		l.mu.Unlock()
	}
	if finished := l.finish(); err == nil {
		err = finished
	}
	if err == nil {
		err = s.commitLoad(l.files)
	} else {
		for _, pf := range l.files {
			pf.Abort()
		}
	}

	return err
}

// commitLoad publishes the parts of a load in one record. Partition changes
// and Close fence it as they fence Append.
func (s *Store) commitLoad(files []*PartFile) error {
	s.appending.RLock()
	defer s.appending.RUnlock()
	if s.closed.Load() {
		for _, pf := range files {
			pf.Abort()
		}

		return ErrClosed
	}
	if len(files) == 0 {
		return nil
	}
	if _, err := s.dir.Commit(files, nil); err != nil {
		return err
	}
	s.noteArrival(files)
	s.countRuns()
	s.kick()

	return nil
}
