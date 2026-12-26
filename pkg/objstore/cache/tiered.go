package cache

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/objstore"
)

const (
	defaultRemoteSpeculativeTail = 256 << 10 // 256 KiB speculative suffix GET
	defaultRemoteHotTailMax      = 1 << 20   // 1 MiB hot-tail threshold matching part/footer_v1.go
)

// Compile-time assertions that *TieredReader implements part.PartSource,
// part.ClassPartSource, part.RangeInvalidator, and part.RangeReleaser.
var (
	_ part.PartSource       = (*TieredReader)(nil)
	_ part.ClassPartSource  = (*TieredReader)(nil)
	_ part.RangeInvalidator = (*TieredReader)(nil)
	_ part.RangeReleaser    = (*TieredReader)(nil)
)

type priorityClassCtxKey struct{}

// WithPriorityClass attaches an explicit objstore.PriorityClass override to ctx
// for part.PartSource.PinRange or PrefetchRanges calls on TieredReader.
func WithPriorityClass(ctx context.Context, class objstore.PriorityClass) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, priorityClassCtxKey{}, class)
}

func priorityClassFromContext(ctx context.Context) (objstore.PriorityClass, bool) {
	if ctx == nil {
		return 0, false
	}
	cls, ok := ctx.Value(priorityClassCtxKey{}).(objstore.PriorityClass)
	return cls, ok && cls <= objstore.ClassMetadata
}

func wrapFlightContext(flightCtx, callerCtx context.Context) context.Context {
	out := flightCtx
	if st := objstore.IOStatsFrom(callerCtx); st != nil {
		out = objstore.WithIOStats(out, st)
	}
	if ql := objstore.QueryLimiterFrom(callerCtx); ql != nil {
		out = objstore.WithQueryLimiter(out, ql)
	}
	return out
}

// RemoteIOPolicy returns the default part.IOPolicy tuned for tiered L1/L2 + S3 parts.
func RemoteIOPolicy() part.IOPolicy {
	return part.IOPolicy{
		CoalesceGap:       256 << 10,
		MinReadSize:       64 << 10,
		MaxReadSize:       4 << 20,
		PrefetchGroups:    4,
		WholeDictRatio:    0.40,
		DictMacroPageSize: 256 << 10,
		SkipHeaderCheck:   true,
	}
}

// TieredReader implements part.PartSource, part.RangeInvalidator, and
// part.RangeReleaser over immutable S3-backed objects using Tier-1 noscan RAM
// slabs (L1Cache), 64-shard context-aware singleflight (FlightGroup), Tier-2
// O_DIRECT NVMe segments (NVMeCache), and read-hole range coalescing (#394).
type TieredReader struct {
	store objstore.Store
	l1    *L1Cache
	l2    *NVMeCache

	metaMu  sync.RWMutex
	key     string
	etag    string
	size    atomic.Int64
	objIDLo uint64
	objIDHi uint64
	hasID   atomic.Bool

	policy   part.IOPolicy
	sections atomic.Pointer[[]SectionClass]

	flights   *FlightGroup[Handle]
	fetchPool mem.AlignedPool
	multiPool mem.AlignedPool

	l1Rel   part.RangeReleaser
	selfRel part.RangeReleaser

	ephMu   sync.Mutex
	nextTok uint64
	ephBufs map[uint64]*mem.AlignedBuf

	closed atomic.Bool
}

// NewTieredReader constructs a TieredReader for an immutable object described by meta.
// Both l1 and l2 are optional (may be nil independently).
func NewTieredReader(store objstore.Store, l1 *L1Cache, l2 *NVMeCache, meta objstore.ObjectMeta) *TieredReader {
	etag := objstore.NormalizeETag(meta.ETag)
	r := &TieredReader{
		store:  store,
		l1:     l1,
		l2:     l2,
		key:    meta.Key,
		etag:   etag,
		policy: RemoteIOPolicy(),
		flights: &FlightGroup[Handle]{
			Retain:  func(h Handle) Handle { return h.Retain() },
			Release: func(h Handle) { h.Release() },
		},
	}
	for i := range r.flights.shards {
		r.flights.shards[i].m = make(map[BlockKey]*flight[Handle], 8)
	}
	if l1 != nil {
		r.l1Rel = l1
		r.flights.dedupSink = &l1.singleflightDeduped
	} else if l2 != nil {
		r.flights.dedupSink = &l2.singleflightDeduped
	}
	r.selfRel = r
	if meta.Size > 0 {
		r.size.Store(meta.Size)
		r.objIDLo, r.objIDHi = ComputeObjID("", meta.Key, etag)
		r.hasID.Store(true)
	}
	return r
}

// SetIOPolicy overrides the part.IOPolicy reported by r.IOPolicy().
func (r *TieredReader) SetIOPolicy(p part.IOPolicy) {
	r.policy = p
}

// SetSections installs explicit SectionClass intervals for automatic
// PriorityClass routing on part.PartSource.PinRange and PrefetchRanges.
func (r *TieredReader) SetSections(sections []SectionClass) {
	norm := normalizeSectionClasses(sections, r.size.Load())
	r.sections.Store(&norm)
}

// ID returns the immutable PartID of r.
func (r *TieredReader) ID() part.PartID {
	if r.hasID.Load() {
		return part.PartID{
			Key:  r.key,
			ETag: r.etag,
			Size: r.size.Load(),
		}
	}
	r.metaMu.RLock()
	etag := r.etag
	r.metaMu.RUnlock()
	return part.PartID{
		Key:  r.key,
		ETag: etag,
		Size: r.size.Load(),
	}
}

// Size returns the known object byte size (or 0 before metadata resolution).
func (r *TieredReader) Size() int64 {
	return r.size.Load()
}

// IOPolicy returns the remote storage IOPolicy for r.
func (r *TieredReader) IOPolicy() part.IOPolicy {
	return r.policy
}

// TieredMetricsSnapshot captures lock-free singleflight deduplication counters
// accumulated by a TieredReader (#409).
type TieredMetricsSnapshot struct {
	SingleflightDeduped [numPriorityClasses]int64
}

// FlightStats returns cumulative singleflight deduplication counters for r.
func (r *TieredReader) FlightStats() FlightStats {
	return r.flights.Stats()
}

// MetricsSnapshot returns an atomic snapshot of singleflight deduplication
// counters observed by r (#409).
func (r *TieredReader) MetricsSnapshot() TieredMetricsSnapshot {
	if r == nil || r.flights == nil {
		return TieredMetricsSnapshot{}
	}
	return TieredMetricsSnapshot{
		SingleflightDeduped: r.flights.Stats().Deduped,
	}
}

func (r *TieredReader) ensureMeta(ctx context.Context) error {
	if r.hasID.Load() {
		return nil
	}
	return r.resolveMetaSlow(ctx)
}

//go:noinline
func (r *TieredReader) resolveMetaSlow(ctx context.Context) error {
	r.metaMu.Lock()
	defer r.metaMu.Unlock()
	if r.hasID.Load() {
		return nil
	}
	if r.store == nil {
		return objstore.ErrNotFound
	}
	meta, err := r.store.Head(ctx, r.key)
	if err != nil {
		return err
	}
	if r.etag == "" {
		r.etag = objstore.NormalizeETag(meta.ETag)
	}
	r.size.Store(meta.Size)
	r.objIDLo, r.objIDHi = ComputeObjID("", r.key, r.etag)
	r.hasID.Store(true)
	return nil
}

func (r *TieredReader) classifyRange(ctx context.Context, off, length int64) objstore.PriorityClass {
	if cls, ok := priorityClassFromContext(ctx); ok {
		return cls
	}
	if secsPtr := r.sections.Load(); secsPtr != nil && len(*secsPtr) > 0 {
		secs := *secsPtr
		end := off + max(int64(1), length)
		if hotCls, ok := dominantClassInSpan(secs, off, end, true); ok {
			return hotCls
		}
		if dataCls, ok := dominantClassInSpan(secs, off, end, false); ok {
			return dataCls
		}
	}
	return objstore.ClassColumnar
}

// PinTail fetches and pins the trailing metadata region of the part as
// ClassMetadata, automatically learning the LXPT v1 section layout so
// subsequent filter, directory, dictionary, and column pins route to their
// exact PriorityClass tiers.
func (r *TieredReader) PinTail(ctx context.Context, hint part.TailHint) (part.SectionView, int64, int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return part.SectionView{}, 0, 0, err
	}
	if r.closed.Load() {
		return part.SectionView{}, 0, 0, objstore.ErrClosed
	}

	if err := r.ensureMeta(ctx); err != nil {
		return part.SectionView{}, 0, 0, err
	}
	totalSize := r.size.Load()
	if totalSize <= 0 {
		return part.SectionView{}, 0, 0, part.ErrCorrupt
	}

	var off int64
	switch {
	case hint.HotTailOff > 0 && hint.HotTailOff < totalSize && totalSize-hint.HotTailOff <= defaultRemoteHotTailMax:
		off = hint.HotTailOff
	case hint.FooterOff > 0 && hint.FooterOff < totalSize:
		off = hint.FooterOff
	default:
		spec := hint.SpeculativeBytes
		if spec <= 0 {
			spec = defaultRemoteSpeculativeTail
		}
		off = max(int64(0), totalSize-spec)
	}

	view, err := r.PinSectionClass(ctx, off, totalSize-off, objstore.ClassMetadata)
	if err != nil {
		return part.SectionView{}, 0, 0, err
	}

	if r.sections.Load() == nil {
		if secs, ok := ExtractLXPTSections(view.Data, off, totalSize); ok {
			r.sections.CompareAndSwap(nil, &secs)
		}
	}

	return view, off, totalSize, nil
}

// PinRange implements part.PartSource.PinRange, classifying [off, off+length)
// from any learned LXPT v1 layout (or WithPriorityClass context override) and
// returning a zero-allocation part.SectionView on single-block L1 slab pins.
func (r *TieredReader) PinRange(ctx context.Context, off, length int64) (part.SectionView, error) {
	cls := r.classifyRange(ctx, off, length)
	return r.PinSectionClass(ctx, off, length, cls)
}

// PinSectionClass pins [off, off+length) under the explicit PriorityClass class
// and returns a part.SectionView.
func (r *TieredReader) PinSectionClass(
	ctx context.Context,
	off, length int64,
	class objstore.PriorityClass,
) (part.SectionView, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return part.SectionView{}, err
	}
	if r.closed.Load() {
		return part.SectionView{}, objstore.ErrClosed
	}
	if length == 0 && off >= 0 {
		return part.SectionView{}, nil
	}

	if err := r.ensureMeta(ctx); err != nil {
		return part.SectionView{}, err
	}
	totalSize := r.size.Load()
	objIDLo, objIDHi := r.objIDLo, r.objIDHi
	if off < 0 || length < 0 || length > int64(math.MaxInt) || off > totalSize-length {
		return part.SectionView{}, objstore.ErrInvalidRange
	}
	if class > objstore.ClassMetadata {
		class = objstore.ClassColumnar
	}

	blockSize := int64(SlotSizeForClass(class))
	firstBlockOff := off &^ (blockSize - 1)
	lastByte := off + length - 1
	lastBlockOff := lastByte &^ (blockSize - 1)

	// Fast path: [off, off+length) resides inside a single aligned cache block.
	if firstBlockOff == lastBlockOff {
		bLen := uint32(min(blockSize, totalSize-firstBlockOff))
		key := NewBlockKey(objIDLo, objIDHi, uint64(firstBlockOff), bLen, class)
		relStart := int(off - firstBlockOff)
		relEnd := relStart + int(length)

		if r.l1 != nil {
			if h, ok := r.l1.Get(key); ok {
				if st := objstore.IOStatsFrom(ctx); st != nil {
					st.L1HitBlocks.Add(1)
					st.L1HitBytes.Add(length)
				}
				return r.handleToSectionView(ctx, h, relStart, relEnd)
			}
		}
		if st := objstore.IOStatsFrom(ctx); st != nil && r.l1 != nil {
			st.L1MissBlocks.Add(1)
		}

		h, err := r.fetchSingleBlock(ctx, key, r.etag)
		if err != nil {
			return part.SectionView{}, err
		}
		return r.handleToSectionView(ctx, h, relStart, relEnd)
	}

	// Multi-block span: satisfy hits from L1/L2 and coalesce any aligned misses
	// through store.GetRangesCoalesced (#394) into a budget-charged AlignedBuf.
	abuf, err := r.multiPool.Get(ctx, int(length), "cache.tiered_multiblock")
	if err != nil {
		return part.SectionView{}, mem.BudgetFrom(ctx).Check(err)
	}
	if err := r.fillMultiBlockSpan(ctx, off, length, totalSize, objIDLo, objIDHi, r.etag, class, abuf.Bytes[:length]); err != nil {
		r.multiPool.Put(abuf)
		return part.SectionView{}, err
	}
	return r.registerEphemeralView(abuf, abuf.Bytes[:length:length]), nil
}

// PinRangeClass pins [off, off+length) under the explicit PriorityClass class
// and returns a reference-counted Handle.
func (r *TieredReader) PinRangeClass(
	ctx context.Context,
	off, length int64,
	class objstore.PriorityClass,
) (Handle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Handle{}, err
	}
	if r.closed.Load() {
		return Handle{}, objstore.ErrClosed
	}
	if length == 0 && off >= 0 {
		return Handle{}, nil
	}

	if err := r.ensureMeta(ctx); err != nil {
		return Handle{}, err
	}
	totalSize := r.size.Load()
	objIDLo, objIDHi := r.objIDLo, r.objIDHi
	if off < 0 || length < 0 || length > int64(math.MaxInt) || off > totalSize-length {
		return Handle{}, objstore.ErrInvalidRange
	}
	if class > objstore.ClassMetadata {
		class = objstore.ClassColumnar
	}

	blockSize := int64(SlotSizeForClass(class))
	firstBlockOff := off &^ (blockSize - 1)
	lastBlockOff := (off + length - 1) &^ (blockSize - 1)

	if firstBlockOff == lastBlockOff {
		bLen := uint32(min(blockSize, totalSize-firstBlockOff))
		key := NewBlockKey(objIDLo, objIDHi, uint64(firstBlockOff), bLen, class)
		relStart := int(off - firstBlockOff)
		relEnd := relStart + int(length)

		if r.l1 != nil {
			if h, ok := r.l1.Get(key); ok {
				if st := objstore.IOStatsFrom(ctx); st != nil {
					st.L1HitBlocks.Add(1)
					st.L1HitBytes.Add(length)
				}
				h.Data = h.Data[relStart:relEnd:relEnd]
				return h, nil
			}
		}
		if st := objstore.IOStatsFrom(ctx); st != nil && r.l1 != nil {
			st.L1MissBlocks.Add(1)
		}

		h, err := r.fetchSingleBlock(ctx, key, r.etag)
		if err != nil {
			return Handle{}, err
		}
		h.Data = h.Data[relStart:relEnd:relEnd]
		return h, nil
	}

	abuf, err := r.multiPool.Get(ctx, int(length), "cache.tiered_multiblock")
	if err != nil {
		return Handle{}, mem.BudgetFrom(ctx).Check(err)
	}
	if err := r.fillMultiBlockSpan(ctx, off, length, totalSize, objIDLo, objIDHi, r.etag, class, abuf.Bytes[:length]); err != nil {
		r.multiPool.Put(abuf)
		return Handle{}, err
	}
	return Handle{
		Data: abuf.Bytes[:length:length],
		release: func() {
			r.multiPool.Put(abuf)
		},
	}, nil
}

func (r *TieredReader) handleToSectionView(ctx context.Context, h Handle, relStart, relEnd int) (part.SectionView, error) {
	full, tok, ok := h.DetachToken()
	if ok {
		sub := full[relStart:relEnd:relEnd]
		return part.SectionView{
			Data:     sub,
			Releaser: r.l1Rel,
			Token:    tok,
		}, nil
	}

	// Fallback when L1 was bypassed (e.g. L1 disabled or first-touch TextBlob):
	// move slice into a budget-tracked AlignedBuf so ReleaseRange returns it with 0 leaks.
	subLen := relEnd - relStart
	abuf, err := r.multiPool.Get(ctx, subLen, "cache.tiered_fallback")
	if err != nil {
		h.Release()
		return part.SectionView{}, mem.BudgetFrom(ctx).Check(err)
	}
	copy(abuf.Bytes[:subLen], h.Data[relStart:relEnd])
	h.Release()
	return r.registerEphemeralView(abuf, abuf.Bytes[:subLen:subLen]), nil
}

func (r *TieredReader) registerEphemeralView(abuf *mem.AlignedBuf, data []byte) part.SectionView {
	r.ephMu.Lock()
	if r.ephBufs == nil {
		r.ephBufs = make(map[uint64]*mem.AlignedBuf, 8)
	}
	r.nextTok++
	// Keep bit 63 clear so ephemeral tokens are disjoint from L1 slab tokens.
	tok := r.nextTok &^ tokenValidBit
	if tok == 0 {
		r.nextTok++
		tok = r.nextTok &^ tokenValidBit
	}
	r.ephBufs[tok] = abuf
	r.ephMu.Unlock()

	return part.SectionView{
		Data:     data,
		Releaser: r.selfRel,
		Token:    tok,
	}
}

// ReleaseRange implements part.RangeReleaser for multi-block and L1-bypassed views.
func (r *TieredReader) ReleaseRange(token uint64) {
	if r == nil || token == 0 {
		return
	}
	if (token & tokenValidBit) != 0 {
		if r.l1 != nil {
			r.l1.ReleaseRange(token)
		}
		return
	}
	r.ephMu.Lock()
	abuf, ok := r.ephBufs[token]
	if ok {
		delete(r.ephBufs, token)
	}
	r.ephMu.Unlock()
	if ok {
		r.multiPool.Put(abuf)
	}
}

func (r *TieredReader) fetchSingleBlock(ctx context.Context, key BlockKey, etag string) (Handle, error) {
	h, _, err := r.flights.Do(ctx, key, func(flightCtx context.Context) (Handle, error) {
		if r.l1 != nil {
			if hit, ok := r.l1.Get(key); ok {
				return hit, nil
			}
		}

		fctx := wrapFlightContext(flightCtx, ctx)
		st := objstore.IOStatsFrom(fctx)
		bLen := int(key.Length)

		// 1. Check Tier-2 NVMe cache directly into L2's pooled DMA buffer (zero intermediate memcpy).
		if r.l2 != nil {
			t0 := time.Now()
			payload, l2Buf, hit, l2Err := r.l2.getPooled(fctx, key)
			waitNS := time.Since(t0).Nanoseconds()
			if st != nil && waitNS > 0 {
				st.NVMeWaitNS.Add(waitNS)
			}
			if l2Err != nil {
				return Handle{}, l2Err
			}
			if hit && len(payload) == bLen {
				if st != nil {
					st.NVMeCacheHitBlocks.Add(1)
					st.NVMeCacheHitBytes.Add(int64(len(payload)))
				}
				if r.l1 != nil {
					admitted, _ := r.l1.Admit(key, payload, false)
					r.l2.putPooled(l2Buf)
					return admitted, nil
				}
				// Zero-copy transfer of l2Buf ownership into Handle when L1 is disabled!
				return Handle{
					Data: payload,
					release: func() {
						r.l2.putPooled(l2Buf)
					},
				}, nil
			}
			if l2Buf != nil {
				r.l2.putPooled(l2Buf)
			}
			if st != nil {
				st.NVMeCacheMissBlocks.Add(1)
			}
		}

		// 2. Miss in L1 and L2 -> fetch aligned block from authoritative Store.
		if r.store == nil {
			return Handle{}, objstore.ErrNotFound
		}
		abuf, err := r.fetchPool.Get(context.Background(), bLen, "")
		if err != nil {
			return Handle{}, err
		}
		defer r.fetchPool.Put(abuf)
		_, err = r.store.GetRange(
			fctx,
			r.key,
			objstore.ByteRange{Offset: int64(key.Offset), Length: int64(bLen)},
			abuf.Bytes[:bLen],
			objstore.GetOptions{IfMatchETag: etag, Class: key.Class},
		)
		if err != nil {
			return Handle{}, err
		}

		promoted := false
		if r.l2 != nil {
			promoted = r.l2.Admit(key, abuf.Bytes[:bLen])
		}
		if r.l1 != nil {
			admitted, _ := r.l1.Admit(key, abuf.Bytes[:bLen], promoted)
			return admitted, nil
		}
		return fallbackCopyHandle(abuf.Bytes[:bLen]), nil
	})
	return h, err
}

func (r *TieredReader) fillMultiBlockSpan(
	ctx context.Context,
	off, length, totalSize int64,
	objIDLo, objIDHi uint64,
	etag string,
	class objstore.PriorityClass,
	dst []byte,
) error {
	blockSize := int64(SlotSizeForClass(class))
	firstBlockOff := off &^ (blockSize - 1)
	endOff := off + length
	st := objstore.IOStatsFrom(ctx)

	type missBlock struct {
		key BlockKey
		rng objstore.ByteRange
	}
	var misses []missBlock

	copyIntoDst := func(bOff int64, blockData []byte) {
		sliceStart := max(off, bOff)
		sliceEnd := min(endOff, bOff+int64(len(blockData)))
		if sliceEnd > sliceStart {
			copy(dst[sliceStart-off:sliceEnd-off], blockData[sliceStart-bOff:sliceEnd-bOff])
		}
	}

	for bOff := firstBlockOff; bOff < endOff; bOff += blockSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		bLen := min(blockSize, totalSize-bOff)
		key := NewBlockKey(objIDLo, objIDHi, uint64(bOff), uint32(bLen), class)

		// 1. L1 check.
		if r.l1 != nil {
			if h, ok := r.l1.Get(key); ok {
				copyIntoDst(bOff, h.Data)
				overlap := min(endOff, bOff+bLen) - max(off, bOff)
				h.Release()
				if st != nil {
					st.L1HitBlocks.Add(1)
					st.L1HitBytes.Add(overlap)
				}
				continue
			}
			if st != nil {
				st.L1MissBlocks.Add(1)
			}
		}

		// 2. L2 check (single copy from DMA buffer directly into dst + L1).
		if r.l2 != nil {
			t0 := time.Now()
			payload, l2Buf, hit, l2Err := r.l2.getPooled(ctx, key)
			waitNS := time.Since(t0).Nanoseconds()
			if st != nil && waitNS > 0 {
				st.NVMeWaitNS.Add(waitNS)
			}
			if l2Err != nil {
				return l2Err
			}
			if hit && int64(len(payload)) == bLen {
				if st != nil {
					st.NVMeCacheHitBlocks.Add(1)
					st.NVMeCacheHitBytes.Add(int64(len(payload)))
				}
				copyIntoDst(bOff, payload)
				if r.l1 != nil {
					h, _ := r.l1.Admit(key, payload, false)
					h.Release()
				}
				r.l2.putPooled(l2Buf)
				continue
			}
			if l2Buf != nil {
				r.l2.putPooled(l2Buf)
			}
			if st != nil {
				st.NVMeCacheMissBlocks.Add(1)
			}
		}

		misses = append(misses, missBlock{
			key: key,
			rng: objstore.ByteRange{Offset: bOff, Length: bLen},
		})
	}

	if len(misses) == 0 {
		return nil
	}
	if len(misses) == 1 {
		m := misses[0]
		h, err := r.fetchSingleBlock(ctx, m.key, etag)
		if err != nil {
			return err
		}
		copyIntoDst(m.rng.Offset, h.Data)
		h.Release()
		return nil
	}

	if r.store == nil {
		return objstore.ErrNotFound
	}
	missRanges := make([]objstore.ByteRange, len(misses))
	for i, m := range misses {
		missRanges[i] = m.rng
	}
	return r.store.GetRangesCoalesced(
		ctx,
		r.key,
		missRanges,
		objstore.GetOptions{IfMatchETag: etag, Class: class},
		func(idx int, data []byte) error {
			m := misses[idx]
			copyIntoDst(m.rng.Offset, data)
			promoted := false
			if r.l2 != nil {
				promoted = r.l2.Admit(m.key, data)
			}
			if r.l1 != nil {
				h, _ := r.l1.Admit(m.key, data, promoted)
				h.Release()
			}
			return nil
		},
	)
}

// PrefetchRanges implements part.PartSource.PrefetchRanges, classifying each
// range into its PriorityClass, filtering out blocks already resident in L1 or
// L2, and coalescing only genuine cold misses through Store.GetRangesCoalesced.
func (r *TieredReader) PrefetchRanges(ctx context.Context, ranges []part.ByteRange) {
	if len(ranges) == 0 || r.closed.Load() || (r.l1 == nil && r.l2 == nil) {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var byClass [numPriorityClasses][]objstore.ByteRange
	for _, pr := range ranges {
		if pr.Off < 0 || pr.Len <= 0 {
			continue
		}
		cls := r.classifyRange(ctx, pr.Off, pr.Len) & 3
		byClass[cls] = append(byClass[cls], objstore.ByteRange{Offset: pr.Off, Length: pr.Len})
	}
	for c := range numPriorityClasses {
		if len(byClass[c]) > 0 {
			_ = r.PrefetchRangesClass(ctx, byClass[c], objstore.PriorityClass(c))
		}
	}
}

// PrefetchSectionClass implements part.ClassPartSource.PrefetchSectionClass,
// prefetching part.ByteRange spans under an explicit objstore.PriorityClass
// without heap-allocating the range slice for common batch sizes.
func (r *TieredReader) PrefetchSectionClass(ctx context.Context, ranges []part.ByteRange, class objstore.PriorityClass) {
	if len(ranges) == 0 || r.closed.Load() || (r.l1 == nil && r.l2 == nil) {
		return
	}
	var stack [64]objstore.ByteRange
	var objRanges []objstore.ByteRange
	if len(ranges) <= len(stack) {
		objRanges = stack[:0]
	} else {
		objRanges = make([]objstore.ByteRange, 0, len(ranges))
	}
	for _, pr := range ranges {
		if pr.Off < 0 || pr.Len <= 0 {
			continue
		}
		objRanges = append(objRanges, objstore.ByteRange{Offset: pr.Off, Length: pr.Len})
	}
	if len(objRanges) > 0 {
		_ = r.PrefetchRangesClass(ctx, objRanges, class)
	}
}

// PrefetchRangesClass snaps ranges to aligned cache blocks for class, promotes
// any L2 NVMe hits into L1, and fetches remaining misses in coalesced S3 GETs.
func (r *TieredReader) PrefetchRangesClass(
	ctx context.Context,
	ranges []objstore.ByteRange,
	class objstore.PriorityClass,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ranges) == 0 || r.closed.Load() || (r.l1 == nil && r.l2 == nil) {
		return nil
	}
	if class > objstore.ClassMetadata {
		class = objstore.ClassColumnar
	}

	if err := r.ensureMeta(ctx); err != nil {
		return err
	}
	totalSize := r.size.Load()
	objIDLo, objIDHi, etag := r.objIDLo, r.objIDHi, r.etag

	var snapScratch [128]objstore.ByteRange
	aligned := objstore.SnapToBlocks(ranges, totalSize, class, snapScratch[:0])
	if len(aligned) == 0 {
		return nil
	}

	st := objstore.IOStatsFrom(ctx)
	var (
		missRanges []objstore.ByteRange
		missKeys   []BlockKey
	)

	for _, blk := range aligned {
		key := NewBlockKey(objIDLo, objIDHi, uint64(blk.Offset), uint32(blk.Length), class)
		if r.l1 != nil && r.l1.Contains(key) {
			continue
		}
		if r.l2 != nil {
			t0 := time.Now()
			payload, l2Buf, hit, l2Err := r.l2.getPooled(ctx, key)
			waitNS := time.Since(t0).Nanoseconds()
			if st != nil && waitNS > 0 {
				st.NVMeWaitNS.Add(waitNS)
			}
			if l2Err != nil {
				return l2Err
			}
			if hit && int64(len(payload)) == blk.Length {
				if st != nil {
					st.NVMeCacheHitBlocks.Add(1)
					st.NVMeCacheHitBytes.Add(int64(len(payload)))
				}
				if r.l1 != nil {
					h, _ := r.l1.Admit(key, payload, false)
					h.Release()
				}
				r.l2.putPooled(l2Buf)
				continue
			}
			if l2Buf != nil {
				r.l2.putPooled(l2Buf)
			}
			if st != nil {
				st.NVMeCacheMissBlocks.Add(1)
			}
		}
		missRanges = append(missRanges, blk)
		missKeys = append(missKeys, key)
	}

	if len(missRanges) == 0 {
		return nil
	}
	if r.store == nil {
		return objstore.ErrNotFound
	}

	return r.store.GetRangesCoalesced(
		ctx,
		r.key,
		missRanges,
		objstore.GetOptions{IfMatchETag: etag, Class: class},
		func(idx int, data []byte) error {
			k := missKeys[idx]
			promoted := false
			if r.l2 != nil {
				promoted = r.l2.Admit(k, data)
			}
			if r.l1 != nil {
				h, _ := r.l1.Admit(k, data, promoted)
				h.Release()
			}
			return nil
		},
	)
}

// InvalidateRange implements part.RangeInvalidator, surgically evicting any
// aligned cache blocks overlapping [off, off+length) across both L1 and L2 so
// part's single-retry corruption recovery fetches clean bytes from Store.
func (r *TieredReader) InvalidateRange(off, length int64) {
	if r == nil || off < 0 || length <= 0 || !r.hasID.Load() {
		return
	}
	totalSize := r.size.Load()
	r.metaMu.RLock()
	lo, hi := r.objIDLo, r.objIDHi
	r.metaMu.RUnlock()

	var scratch [32]objstore.ByteRange
	for cls := range numPriorityClasses {
		pcls := objstore.PriorityClass(cls)
		aligned := objstore.SnapToBlocks(
			[]objstore.ByteRange{{Offset: off, Length: length}},
			totalSize,
			pcls,
			scratch[:0],
		)
		for _, blk := range aligned {
			k := NewBlockKey(lo, hi, uint64(blk.Offset), uint32(blk.Length), pcls)
			if r.l1 != nil {
				r.l1.Delete(k)
			}
			if r.l2 != nil {
				r.l2.Delete(k)
			}
		}
	}
}

// Close marks r closed and releases any uncollected ephemeral buffers.
func (r *TieredReader) Close() error {
	if r == nil || !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	r.ephMu.Lock()
	for tok, abuf := range r.ephBufs {
		delete(r.ephBufs, tok)
		r.multiPool.Put(abuf)
	}
	r.ephMu.Unlock()
	return nil
}
