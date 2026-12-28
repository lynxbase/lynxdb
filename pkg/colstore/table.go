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

	lazyMu   sync.Mutex
	lazyOpen func(ctx context.Context) (*part.Part, error)
	opened   atomic.Pointer[part.Part]

	// Mapped virtual address bounds of local mmap slices, stored as pointer-free
	// uintptrs so SIGBUS recovery identifies the exact faulting part with zero
	// hot-path cost or GC scan overhead.
	dataBase   uintptr
	dataLen    uintptr
	blocksBase uintptr
	blocksLen  uintptr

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
	if p != nil {
		h.opened.Store(p)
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

// NewLazyHandle creates a cold handle populated solely from LXMF v1 manifest
// metadata with 0 .part GETs at boot. openFn is invoked at most once when a
// query actually selects this part and calls EnsureOpen.
func NewLazyHandle(entry manifest.PartEntry, openFn func(ctx context.Context) (*part.Part, error), release func()) *Handle {
	fk, lk := entry.KeyRange()
	return &Handle{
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
}

// EnsureOpen returns the opened *part.Part for h, invoking the lazy opener
// once for cold S3/remote handles. Local mmap handles hit the single atomic
// pointer load and inline cleanly with zero locking or allocations.
func (h *Handle) EnsureOpen(ctx context.Context) (*part.Part, error) {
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
	h.opened.Store(p)

	return p, nil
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
	if p := h.opened.Load(); p != nil {
		return p.FirstBound(), p.LastBound()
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
		h.dataBase = uintptr(unsafe.Pointer(unsafe.SliceData(data)))
		h.dataLen = uintptr(len(data))
	}
	if len(blocks) > 0 {
		h.blocksBase = uintptr(unsafe.Pointer(unsafe.SliceData(blocks)))
		h.blocksLen = uintptr(len(blocks))
	}
}

// OwnsMappedAddr reports whether addr falls inside one of h's local mmap mappings.
func (h *Handle) OwnsMappedAddr(addr uintptr) bool {
	if h.dataLen > 0 && addr >= h.dataBase && addr-h.dataBase < h.dataLen {
		return true
	}
	if h.blocksLen > 0 && addr >= h.blocksBase && addr-h.blocksBase < h.blocksLen {
		return true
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
		if p := h.opened.Load(); p != nil {
			_ = p.Close()
		} else if h.Part != nil {
			_ = h.Part.Close()
		}
		if h.release != nil {
			h.release()
		}
	}
}

// version is one immutable state of the part set, kept alive by the table's
// own pointer and by every snapshot taken from it.
type version struct {
	foldOnce sync.Once
	folded   []string
	refs     atomic.Int64
	parts    []*Handle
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
	current atomic.Pointer[version]
}

// NewTable returns an empty table.
func NewTable() *Table {
	t := &Table{}
	v := &version{}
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
	next := &version{parts: make([]*Handle, 0, len(old.parts)+len(add))}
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
	for _, h := range next.parts {
		h.refs.Add(1)
	}
	next.refs.Store(1)
	t.current.Store(next)
	old.unref()

	return nil
}

// Close drops every part, which stays usable by snapshots taken earlier.
func (t *Table) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()

	empty := &version{}
	empty.refs.Store(1)
	t.current.Swap(empty).unref()
}

// Snapshot is a stable view of the table that must be released when done.
type Snapshot struct {
	v   *version
	key KeyFilter
}

// Narrow returns a snapshot of the same state whose scans apply k; it is
// released on its own.
func (s *Snapshot) Narrow(k KeyFilter) *Snapshot {
	s.v.refs.Add(1)

	return &Snapshot{v: s.v, key: k}
}

// Snapshot returns the current state of the table.
func (t *Table) Snapshot() *Snapshot {
	for {
		// A version loaded here may be released before the reference is
		// taken; tryRef then fails and the newer version is loaded.
		if v := t.current.Load(); v.tryRef() {
			return &Snapshot{v: v}
		}
	}
}

// Union returns a snapshot of the rows of all of snaps, which stay the
// caller's to release; the union is released on its own.
func Union(snaps ...*Snapshot) *Snapshot {
	v := &version{}
	for _, s := range snaps {
		for _, h := range s.v.parts {
			h.refs.Add(1)
			v.parts = append(v.parts, h)
		}
	}
	v.refs.Store(1)

	return &Snapshot{v: v}
}

// keep returns a snapshot of parts alone, which the caller holds through
// another snapshot; it is released on its own.
func keep(parts []*Handle) *Snapshot {
	return keepWithKey(parts, KeyFilter{})
}

func keepWithKey(parts []*Handle, key KeyFilter) *Snapshot {
	v := &version{parts: parts}
	for _, h := range parts {
		h.refs.Add(1)
	}
	v.refs.Store(1)

	return &Snapshot{v: v, key: key}
}

// Parts returns the parts visible to the snapshot.
func (s *Snapshot) Parts() []*Handle { return s.v.parts }

// HasKeyFilter reports whether the snapshot was narrowed by a sort-key filter.
func (s *Snapshot) HasKeyFilter() bool { return !s.key.empty() }

// Release ends the snapshot, after which its parts must not be used.
func (s *Snapshot) Release() {
	if s.v != nil {
		s.v.unref()
		s.v = nil
	}
}
