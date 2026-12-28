package colstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/manifest"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

var (
	// ErrS3Unavailable reports that a query or write required an unreachable
	// object store under storage.s3.on_unavailable=fail.
	ErrS3Unavailable = errors.New("colstore: s3 object store unavailable")

	// ErrStagingFull reports that local s3_primary staging backlog reached
	// storage.staging_max_bytes while the object store is unreachable.
	ErrStagingFull = errors.New("colstore: s3 staging backlog limit exceeded")
)

// StorageMode selects how a Store persists committed parts and manifests.
type StorageMode uint8

const (
	// StorageModeLocal stores all parts and manifests on local POSIX storage
	// with zero-copy mmap and zero S3 state (default).
	StorageModeLocal StorageMode = iota
	// StorageModeHybrid keeps hot partitions on local NVMe mmap while
	// offloading quiet closed partitions to S3 with dual-manifest reconciliation.
	StorageModeHybrid
	// StorageModeS3Primary uses S3 as the sole source of truth and local NVMe
	// strictly for ephemeral staging (.part.tmp) and L2 byte-range caching.
	StorageModeS3Primary
)

// String returns the canonical config value for StorageMode.
func (m StorageMode) String() string {
	switch m {
	case StorageModeLocal:
		return "local"
	case StorageModeHybrid:
		return "hybrid"
	case StorageModeS3Primary:
		return "s3_primary"
	default:
		return "unknown"
	}
}

// ParseStorageMode parses "local", "hybrid", or "s3_primary" (empty -> local).
func ParseStorageMode(s string) (StorageMode, error) {
	switch s {
	case "", "local":
		return StorageModeLocal, nil
	case "hybrid":
		return StorageModeHybrid, nil
	case "s3_primary":
		return StorageModeS3Primary, nil
	default:
		return StorageModeLocal, fmt.Errorf("colstore: invalid storage mode %q", s)
	}
}

// OnUnavailablePolicy controls query behavior when a cold LocationS3 part
// cannot be fetched because the object store is unreachable.
type OnUnavailablePolicy uint8

const (
	// OnUnavailableFail returns ErrS3Unavailable (HTTP 503 S3_UNAVAILABLE).
	OnUnavailableFail OnUnavailablePolicy = iota
	// OnUnavailablePartial skips unreachable S3 parts, serves local/cached rows,
	// sets meta.rows_exact=false, and emits per-index warnings.
	OnUnavailablePartial
)

// ParseOnUnavailablePolicy parses "fail" (default) or "partial".
func ParseOnUnavailablePolicy(s string) (OnUnavailablePolicy, error) {
	switch s {
	case "", "fail":
		return OnUnavailableFail, nil
	case "partial":
		return OnUnavailablePartial, nil
	default:
		return OnUnavailableFail, fmt.Errorf("colstore: invalid on_unavailable policy %q", s)
	}
}

// SkippedS3Span summarizes unavailable S3 parts skipped for one index during a
// degraded partial query.
type SkippedS3Span struct {
	Index   string
	Parts   int
	MinTime int64
	MaxTime int64
}

// SkippedS3Tracker accumulates skipped unreachable S3 parts during a single
// query under OnUnavailablePartial. All methods are nil-safe and concurrent-safe.
type SkippedS3Tracker struct {
	policy OnUnavailablePolicy

	mu      sync.Mutex
	seen    map[string]struct{}
	byIndex map[string]*SkippedS3Span
}

// NewSkippedS3Tracker creates a tracker configured with policy.
func NewSkippedS3Tracker(policy OnUnavailablePolicy) *SkippedS3Tracker {
	return &SkippedS3Tracker{policy: policy}
}

// Policy returns the tracker's configured unavailability policy.
func (t *SkippedS3Tracker) Policy() OnUnavailablePolicy {
	if t == nil {
		return OnUnavailableFail
	}
	return t.policy
}

// Record notes that h was skipped due to an unreachable object store. Repeated
// calls for the same part key are deduplicated so multi-block parts count once.
func (t *SkippedS3Tracker) Record(index string, h *Handle) {
	if t == nil || h == nil {
		return
	}
	if index == "" {
		index = h.IndexName
	}
	if index == "" {
		index = "default"
	}
	key := h.Entry.Key
	if key == "" {
		key = fmt.Sprintf("%p", h)
	}
	lo, hi := h.MetaTimeBounds()

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.seen == nil {
		t.seen = make(map[string]struct{})
		t.byIndex = make(map[string]*SkippedS3Span)
	}
	if _, dup := t.seen[key]; dup {
		return
	}
	t.seen[key] = struct{}{}
	sp := t.byIndex[index]
	if sp == nil {
		t.byIndex[index] = &SkippedS3Span{
			Index:   index,
			Parts:   1,
			MinTime: lo,
			MaxTime: hi,
		}
		return
	}
	sp.Parts++
	if lo < sp.MinTime {
		sp.MinTime = lo
	}
	if hi > sp.MaxTime {
		sp.MaxTime = hi
	}
}

// HasSkipped reports whether any S3 part was skipped.
func (t *SkippedS3Tracker) HasSkipped() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	n := len(t.seen)
	t.mu.Unlock()
	return n > 0
}

// Spans returns per-index skipped part summaries sorted by index name.
func (t *SkippedS3Tracker) Spans() []SkippedS3Span {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.byIndex) == 0 {
		return nil
	}
	out := make([]SkippedS3Span, 0, len(t.byIndex))
	for _, sp := range t.byIndex {
		out = append(out, *sp)
	}
	slices.SortFunc(out, func(a, b SkippedS3Span) int {
		if a.Index < b.Index {
			return -1
		}
		if a.Index > b.Index {
			return 1
		}
		return 0
	})
	return out
}

// Warnings formats human-readable warnings listing skipped S3 part counts and
// UTC time spans per index.
func (t *SkippedS3Tracker) Warnings() []string {
	spans := t.Spans()
	if len(spans) == 0 {
		return nil
	}
	out := make([]string, len(spans))
	for i, sp := range spans {
		minTS := time.Unix(0, sp.MinTime).UTC().Format(time.RFC3339)
		maxTS := time.Unix(0, sp.MaxTime).UTC().Format(time.RFC3339)
		out[i] = fmt.Sprintf(
			"index %s skipped %d unavailable S3 part(s) (%s to %s); results are incomplete",
			sp.Index, sp.Parts, minTS, maxTS,
		)
	}
	return out
}

type skippedS3ContextKey struct{}

// WithSkippedS3Tracker attaches tracker to ctx so colstore scan and lazy-open
// paths obey OnUnavailablePartial and record skipped S3 parts.
func WithSkippedS3Tracker(ctx context.Context, tracker *SkippedS3Tracker) context.Context {
	if tracker == nil {
		return ctx
	}
	return context.WithValue(ctx, skippedS3ContextKey{}, tracker)
}

// SkippedS3TrackerFrom retrieves the SkippedS3Tracker from ctx, or nil.
func SkippedS3TrackerFrom(ctx context.Context) *SkippedS3Tracker {
	if ctx == nil {
		return nil
	}
	t, _ := ctx.Value(skippedS3ContextKey{}).(*SkippedS3Tracker)
	return t
}

// ManifestTailHint converts an LXMF v1 PartEntry's TailHint into a part.TailHint
// so remote PartSource opens fetch footer + block directories in <= 1 RTT.
func ManifestTailHint(e manifest.PartEntry) part.TailHint {
	total := int64(e.Size)
	hotOff := int64(e.Tail.FooterOff)
	if e.Tail.DirsOff > 0 && e.Size >= e.Tail.DirsOff && e.Size-e.Tail.DirsOff <= 1<<20 {
		hotOff = int64(e.Tail.DirsOff)
	}
	return part.TailHint{
		TotalSize:  total,
		HotTailOff: hotOff,
		FooterOff:  int64(e.Tail.FooterOff),
		FooterLen:  int64(e.Tail.FooterLen),
	}
}

// NeedsPrepare reports whether s contains any unopened lazy or LocationS3
// handle, or requires time-range pruning before reading.
// In unbounded local mmap mode, every handle is eagerly open and non-S3 so
// this inlines to a tight pointer/location loop with zero allocations.
func (s *Snapshot) NeedsPrepare() bool {
	if s == nil || s.prepared {
		return false
	}
	if s.rcuStripe < 0 && !s.pinned && s.v.pool != nil {
		return len(s.v.parts) > 0
	}
	for _, h := range s.v.parts {
		if !h.IsOpen() || h.Entry.Location == manifest.LocationS3 {
			return true
		}
	}
	return false
}

// PrepareTimeRange prunes parts outside [minT, maxT] using manifest metadata
// and concurrently opens any surviving non-pooled lazy/LocationS3 handles.
//
// Pooled local handles (h.pool != nil) are pruned by manifest time bounds
// without being eagerly opened or pinned here; Snapshot.Scan and per-part
// readers pin them on demand in bounded windows within storage.max_mapped_parts.
//
// In unbounded local mmap mode (all handles already open and non-S3),
// PrepareTimeRange inlines its fast path and returns (s, false, nil) with zero
// allocations. When owned is true, the caller must call prepared.Release()
// when done.
func (s *Snapshot) PrepareTimeRange(ctx context.Context, minT, maxT int64) (prepared *Snapshot, owned bool, err error) {
	if !s.NeedsPrepare() {
		return s, false, nil
	}
	return s.prepareTimeRangeSlow(ctx, minT, maxT)
}

func (s *Snapshot) prepareTimeRangeSlow(ctx context.Context, minT, maxT int64) (prepared *Snapshot, owned bool, err error) {
	parts := s.v.parts

	if minT == 0 && maxT == 0 {
		minT, maxT = math.MinInt64, math.MaxInt64
	}
	if minT > maxT {
		return keepPruned(nil, s.key, s.v.pool, s.rcuStripe >= 0), true, nil
	}

	// Prune by manifest time bounds BEFORE opening lazy S3 parts.
	// Local pooled handles stay unpinned so broad queries never pin the whole
	// table ahead of bounded scan windows.
	surviving := make([]*Handle, 0, len(parts))
	var needOpen []int
	pruned := false
	hasRemote := false
	for _, h := range parts {
		lo, hi := h.MetaTimeBounds()
		if hi < minT || lo > maxT {
			pruned = true
			continue
		}
		idx := len(surviving)
		surviving = append(surviving, h)
		if h.pool == nil {
			if h.Entry.Location == manifest.LocationS3 {
				hasRemote = true
			}
			if !h.IsOpen() {
				needOpen = append(needOpen, idx)
			}
		}
	}
	if len(surviving) == 0 {
		return keepPruned(nil, s.key, s.v.pool, s.rcuStripe >= 0), true, nil
	}
	if !pruned && !hasRemote && len(needOpen) == 0 {
		return s, false, nil
	}

	tracker := SkippedS3TrackerFrom(ctx)
	partial := tracker != nil && tracker.Policy() == OnUnavailablePartial

	var skipped []bool
	if len(needOpen) > 0 {
		openErrs := make([]error, len(needOpen))
		workers := min(len(needOpen), max(4, runtime.GOMAXPROCS(0)))
		if workers == 1 {
			idx := needOpen[0]
			_, openErrs[0] = surviving[idx].EnsureOpen(ctx)
		} else {
			var next atomic.Int64
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := int(next.Add(1)) - 1; i < len(needOpen); i = int(next.Add(1)) - 1 {
						if ctx.Err() != nil {
							openErrs[i] = ctx.Err()
							continue
						}
						idx := needOpen[i]
						_, openErrs[i] = surviving[idx].EnsureOpen(ctx)
					}
				}()
			}
			wg.Wait()
		}
		for i, oerr := range openErrs {
			if oerr == nil {
				continue
			}
			idx := needOpen[i]
			h := surviving[idx]
			if h.Entry.Location == manifest.LocationS3 && objstore.IsUnavailable(oerr) {
				if partial {
					tracker.Record(h.IndexName, h)
					if skipped == nil {
						skipped = make([]bool, len(surviving))
					}
					skipped[idx] = true
					continue
				}
				return nil, false, fmt.Errorf("%w: %w", ErrS3Unavailable, oerr)
			}
			if isPartReadFault(oerr) {
				return nil, false, h.MarkDamaged(oerr)
			}
			return nil, false, oerr
		}
	}

	ioStats := objstore.IOStatsFrom(ctx)
	kept := surviving[:0]
	for i, h := range surviving {
		if skipped != nil && skipped[i] {
			continue
		}
		if h.Entry.Location == manifest.LocationS3 {
			ioStats.RecordPartRead()
		}
		kept = append(kept, h)
	}
	return keepPruned(kept, s.key, s.v.pool, s.rcuStripe >= 0), true, nil
}
