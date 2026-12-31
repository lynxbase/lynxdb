package exec

import (
	"context"
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	partBucketCount    = 64
	partBucketMask     = partBucketCount - 1
	partHexPageShift   = 12
	partHexPageKeys    = 1 << partHexPageShift // 4096 keys = 64 KiB
	partHexPageMask    = partHexPageKeys - 1
	partBatchCap       = 32
	partGenPageSize    = 64 << 10
	partGenBatchCap    = 16 << 10
	partSeenHexSlots   = 1024
	partSeenHexMask    = partSeenHexSlots - 1
	partProbeSeenSlots = 4096
	partProbeSeenMask  = partProbeSeenSlots - 1
	partProbeBatchCap  = 32

	// Cap the shared partition probe Bloom filter at 32 MiB (4M uint64 words =
	// 256M bits) so it stays resident inside server L3 cache.
	partBloomMinKeys  = 4096
	partBloomMaxWords = 4 << 20

	// 32-bit slot layout for partition hex16 intersection:
	// bit 31 = matched flag, bits 24..30 = 7-bit fingerprint, bits 0..23 = idx+1.
	partSlotMatched = uint32(1 << 31)
	partSlotFPMask  = uint32(0x7F000000)
	partSlotIDMask  = uint32(0x00FFFFFF)

	partSlot64Matched = uint64(1 << 63)
	partSlot64FPMask  = uint64(0x7FFF) << 48
	partSlot64IDMask  = uint64(0x0000FFFFFFFFFFFF)

	// phraseScanCost matches the cost assigned in compile.go to OpMatch
	// predicates that are not exact single words, single-token prefixes, or
	// single-token word patterns and therefore scan text pages.
	phraseScanCost = 28
)

// PlanHasPageScanFilter reports whether a single-column scan projection's
// filter contains an OpMatch conjunct (such as a multi-word phrase) that must
// decompress text pages rather than settling purely from WordIndex directories
// or posting lists.
func PlanHasPageScanFilter(plan Node) bool {
	p, ok := plan.(*Project)
	if !ok || p == nil {
		return false
	}
	sc, ok := p.Input.(*Scan)
	if !ok || sc == nil || sc.Filter == nil {
		return false
	}

	return exprHasPageScan(sc.Filter)
}

func exprHasPageScan(e *Expr) bool {
	if e == nil {
		return false
	}
	switch e.Op {
	case OpAnd, OpOr, OpNot:
		for _, a := range e.Args {
			if exprHasPageScan(a) {
				return true
			}
		}

		return false
	case OpMatch:
		if _, exact := e.Pattern.AppendWord(nil); exact {
			return false
		}
		if _, pref := e.Pattern.AppendPrefix(nil); pref {
			return false
		}

		return !e.Pattern.IsWordPattern()
	default:
		return false
	}
}

type keyBuckets struct {
	budget       *mem.Budget
	op           string
	shardStart   int
	maxBytes     int64
	activeEnd    atomic.Int32
	totalCharged atomic.Int64
	halveMu      sync.Mutex
	hasEmpty     atomic.Bool
	parts        [partBucketCount]keyBucket
}

type keyBucket struct {
	mu       sync.Mutex
	arena    *mem.Arena
	hexPages [][]uint64 // flat [lo0, hi0, lo1, hi1, ...], cap 2*partHexPageKeys
	hexCount int
	genPages [][]byte
	genCount int
	charged  int64
}

func newKeyBuckets(budget *mem.Budget, op string, shardStart, shardEnd int, maxBytes int64) *keyBuckets {
	if op == "" {
		op = "subquery"
	}
	kb := &keyBuckets{
		budget:     budget,
		op:         op,
		shardStart: shardStart,
		maxBytes:   maxBytes,
	}
	kb.activeEnd.Store(int32(shardEnd))

	return kb
}

func (b *keyBuckets) halveIfOverCap(need int64) {
	if b.maxBytes <= 0 || b.totalCharged.Load()+need <= b.maxBytes {
		return
	}
	b.halveMu.Lock()
	defer b.halveMu.Unlock()
	for b.totalCharged.Load()+need > b.maxBytes {
		curEnd := int(b.activeEnd.Load())
		if curEnd-b.shardStart <= 1 {
			return
		}
		newEnd := b.shardStart + (curEnd-b.shardStart)/2
		b.activeEnd.Store(int32(newEnd))
		for p := newEnd; p < curEnd; p++ {
			b.parts[p].release(b)
		}
	}
}

func (kb *keyBucket) ensureArena() *mem.Arena {
	if kb.arena == nil {
		kb.arena = mem.NewArena()
	}

	return kb.arena
}

func (kb *keyBucket) appendHexBatch(b *keyBuckets, si int, vals [][2]uint64) error {
	const pageCap = 2 * partHexPageKeys
	const pageBytes = int64(partHexPageKeys) * 16
	b.halveIfOverCap(pageBytes)
	if si >= int(b.activeEnd.Load()) {
		kb.release(b)

		return nil
	}
	kb.mu.Lock()
	for len(vals) > 0 {
		if si >= int(b.activeEnd.Load()) {
			kb.mu.Unlock()
			kb.release(b)

			return nil
		}
		if len(kb.hexPages) == 0 || len(kb.hexPages[len(kb.hexPages)-1]) == pageCap {
			if b.maxBytes > 0 && b.totalCharged.Load()+pageBytes > b.maxBytes && int(b.activeEnd.Load())-b.shardStart > 1 {
				kb.mu.Unlock()
				b.halveIfOverCap(pageBytes)
				if si >= int(b.activeEnd.Load()) {
					kb.release(b)

					return nil
				}
				kb.mu.Lock()

				continue
			}
			if b.budget != nil {
				if err := b.budget.Reserve(pageBytes, b.op); err != nil {
					kb.mu.Unlock()

					return err
				}
				kb.charged += pageBytes
			}
			b.totalCharged.Add(pageBytes)
			kb.hexPages = append(kb.hexPages, mem.Raw[uint64](kb.ensureArena(), 0, pageCap))
		}
		last := len(kb.hexPages) - 1
		page := kb.hexPages[last]
		room := (pageCap - len(page)) >> 1
		take := min(len(vals), room)
		off := len(page)
		page = page[:off+2*take]
		for i := 0; i < take; i++ {
			page[off+2*i] = vals[i][0]
			page[off+2*i+1] = vals[i][1]
		}
		kb.hexPages[last] = page
		kb.hexCount += take
		vals = vals[take:]
	}
	kb.mu.Unlock()

	return nil
}

func (kb *keyBucket) appendGenBatch(b *keyBuckets, si int, encoded []byte, count int) error {
	if len(encoded) == 0 {
		return nil
	}
	pageSize := max(partGenPageSize, len(encoded))
	need := int64((pageSize + 7) &^ 7)
	b.halveIfOverCap(need)
	if si >= int(b.activeEnd.Load()) {
		kb.release(b)

		return nil
	}
	kb.mu.Lock()
	if si >= int(b.activeEnd.Load()) {
		kb.mu.Unlock()
		kb.release(b)

		return nil
	}
	if len(kb.genPages) == 0 || len(kb.genPages[len(kb.genPages)-1])+len(encoded) > cap(kb.genPages[len(kb.genPages)-1]) {
		if b.maxBytes > 0 && b.totalCharged.Load()+need > b.maxBytes && int(b.activeEnd.Load())-b.shardStart > 1 {
			kb.mu.Unlock()
			b.halveIfOverCap(need)
			if si >= int(b.activeEnd.Load()) {
				kb.release(b)

				return nil
			}
			kb.mu.Lock()
			if si >= int(b.activeEnd.Load()) {
				kb.mu.Unlock()
				kb.release(b)

				return nil
			}
		}
		if len(kb.genPages) == 0 || len(kb.genPages[len(kb.genPages)-1])+len(encoded) > cap(kb.genPages[len(kb.genPages)-1]) {
			if b.budget != nil {
				if err := b.budget.Reserve(need, b.op); err != nil {
					kb.mu.Unlock()

					return err
				}
				kb.charged += need
			}
			b.totalCharged.Add(need)
			kb.genPages = append(kb.genPages, mem.Raw[byte](kb.ensureArena(), 0, pageSize))
		}
	}
	last := len(kb.genPages) - 1
	page := kb.genPages[last]
	off := len(page)
	page = page[:off+len(encoded)]
	copy(page[off:], encoded)
	kb.genPages[last] = page
	kb.genCount += count
	kb.mu.Unlock()

	return nil
}

func (kb *keyBucket) release(b *keyBuckets) {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.hexPages = nil
	kb.genPages = nil
	kb.hexCount = 0
	kb.genCount = 0
	if kb.arena != nil {
		kb.arena.Free()
		kb.arena = nil
	}
	if kb.charged > 0 {
		b.totalCharged.Add(-kb.charged)
		if b.budget != nil {
			b.budget.Release(kb.charged)
		}
		kb.charged = 0
	}
}

func (b *keyBuckets) releaseAll() {
	if b == nil {
		return
	}
	for i := range b.parts {
		b.parts[i].release(b)
	}
}

type bucketWriter struct {
	b           *keyBuckets
	ctx         context.Context
	skipEmpty   bool
	shardStart  int
	seenZeroHex bool
	seenHex     [partSeenHexSlots][2]uint64

	hexBuf   [partBucketCount][partBatchCap][2]uint64
	hexCount [partBucketCount]uint8

	genBuf   [partBucketCount][]byte
	genCount [partBucketCount]int
	genBytes int

	hasEmpty bool
}

var bucketWriterPool = mem.Pool[bucketWriter]{Reset: func(w *bucketWriter) bool {
	w.b = nil
	w.ctx = nil
	w.skipEmpty = false
	w.shardStart = 0
	w.seenZeroHex = false
	clear(w.seenHex[:])
	clear(w.hexCount[:])
	clear(w.genCount[:])
	for i := range w.genBuf {
		w.genBuf[i] = w.genBuf[i][:0]
	}
	w.genBytes = 0
	w.hasEmpty = false

	return true
}}

func getBucketWriter(ctx context.Context, b *keyBuckets, shardStart int, skipEmpty bool) *bucketWriter {
	w := bucketWriterPool.Get()
	w.b = b
	w.ctx = ctx
	w.skipEmpty = skipEmpty
	w.shardStart = shardStart

	return w
}

func putBucketWriter(w *bucketWriter) {
	if w != nil {
		bucketWriterPool.Put(w)
	}
}

func (w *bucketWriter) checkLimits() error {
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			return w.b.budget.Check(err)
		}
	}
	if w.b.budget != nil {
		if err := w.b.budget.Err(); err != nil {
			return err
		}
	}

	return nil
}

func (w *bucketWriter) addHex16(lo, hi uint64) error {
	h := hashHex16(lo, hi)
	si := int(h & partBucketMask)
	if si < w.shardStart || si >= int(w.b.activeEnd.Load()) {
		return nil
	}
	if lo|hi == 0 {
		if w.seenZeroHex {
			return nil
		}
		w.seenZeroHex = true
	} else {
		slot := (h >> 6) & partSeenHexMask
		if w.seenHex[slot][0] == lo && w.seenHex[slot][1] == hi {
			return nil
		}
		w.seenHex[slot] = [2]uint64{lo, hi}
	}
	n := w.hexCount[si]
	w.hexBuf[si][n] = [2]uint64{lo, hi}
	n++
	w.hexCount[si] = n
	if n == partBatchCap {
		return w.flushHex(si)
	}

	return nil
}

func (w *bucketWriter) flushHex(si int) error {
	n := int(w.hexCount[si])
	if n == 0 {
		return nil
	}
	w.hexCount[si] = 0
	if si >= int(w.b.activeEnd.Load()) {
		return nil
	}
	if err := w.checkLimits(); err != nil {
		return err
	}

	return w.b.parts[si].appendHexBatch(w.b, si, w.hexBuf[si][:n])
}

func (w *bucketWriter) addBytes(b []byte) error {
	if len(b) == 32 {
		if lo, hi, ok := part.ParseHex32(b); ok {
			return w.addHex16(lo, hi)
		}
	}
	if len(b) == 0 {
		if !w.skipEmpty {
			w.hasEmpty = true
		}

		return nil
	}
	si := int(vec.Hash(b) & partBucketMask)
	if si < w.shardStart || si >= int(w.b.activeEnd.Load()) {
		return nil
	}
	var hdr [binary.MaxVarintLen64]byte
	hn := binary.PutUvarint(hdr[:], uint64(len(b)))
	w.genBuf[si] = append(w.genBuf[si], hdr[:hn]...)
	w.genBuf[si] = append(w.genBuf[si], b...)
	w.genCount[si]++
	w.genBytes += hn + len(b)
	if len(w.genBuf[si]) >= 4096 || w.genBytes >= partGenBatchCap {
		return w.flushGen(si)
	}

	return nil
}

func (w *bucketWriter) flushGen(si int) error {
	if w.genCount[si] == 0 {
		return nil
	}
	buf := w.genBuf[si]
	cnt := w.genCount[si]
	w.genBytes -= len(buf)
	w.genBuf[si] = buf[:0]
	w.genCount[si] = 0
	if si >= int(w.b.activeEnd.Load()) {
		return nil
	}
	if err := w.checkLimits(); err != nil {
		return err
	}

	return w.b.parts[si].appendGenBatch(w.b, si, buf, cnt)
}

func (w *bucketWriter) flush() error {
	for si := 0; si < partBucketCount; si++ {
		if w.hexCount[si] > 0 {
			if err := w.flushHex(si); err != nil {
				return err
			}
		}
		if w.genCount[si] > 0 {
			if err := w.flushGen(si); err != nil {
				return err
			}
		}
	}
	if w.hasEmpty {
		setFlag(&w.b.hasEmpty)
		w.hasEmpty = false
	}

	return nil
}

func validateSingleKeyQuery(q *query) error {
	if q.agg != nil || len(q.order) != 0 || q.limit != 0 || q.rest || len(q.rowExprs) != 1 {
		return unsupported("partitioned intersection requires a single-column scan projection")
	}

	return nil
}

func streamQueryIntoBuckets(ctx context.Context, snap *colstore.Snapshot, q *query, workers int, opts ValueSetOptions, buckets *keyBuckets, shardStart int) error {
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}

	x := &execution{
		ctx:               ctx,
		budget:            budget,
		op:                op,
		q:                 q,
		workers:           make([]*worker, workers),
		deferFilterValues: true,
		skipEmptyKey:      opts.SkipEmpty,
	}
	defer x.release()

	writers := make([]*bucketWriter, workers)
	defer func() {
		for _, wr := range writers {
			putBucketWriter(wr)
		}
	}()
	keyExpr := q.rowExprs[0]

	scan := q.opts
	scan.Workers = workers
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	x.condition = scan.Condition

	blockFn := func(id int, p *part.Part, b *part.Block) error {
		if err := ctx.Err(); err != nil {
			return budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return err
		}
		w := x.workers[id]
		if w == nil {
			w = newWorker(x)
			x.workers[id] = w
		}
		if writers[id] == nil {
			writers[id] = getBucketWriter(ctx, buckets, shardStart, opts.SkipEmpty)
		}
		wr := writers[id]
		w.open(p, b)
		if skipStringKeyBlock(w, keyExpr, true, opts.SkipEmpty) {
			return nil
		}
		if w.early > 0 {
			w.aheadEarly(false)
			if err := w.faulted(nil); err != nil {
				return err
			}
		}

		var idx []uint32
		rows := w.rows
		if q.filter != nil {
			v, _, err := w.evalBlock()
			if err != nil {
				return err
			}
			switch v {
			case none:
				return nil
			case some:
				idx = w.toIndexes(&w.sels[0])
				rows = len(idx)
				if rows == 0 {
					return nil
				}
			}
		}

		if keyExpr.op == OpColumn && onlyStringInBlock(w, keyExpr.path, keyExpr.kind) {
			ref := w.ref(keyExpr.path, vec.KindString)
			if ref == nil {
				return nil
			}
			if idx == nil {
				if ref.Const() {
					return wr.addBytes(ref.ConstBytes())
				}
				if !ref.Paged() && !ref.Blob() {
					vals, hasEmpty, ok, err := b.DecodePackedHex16Values(ref, w.hexVals)
					if err != nil {
						return err
					}
					if ok {
						w.hexVals = vals
						if hasEmpty && !opts.SkipEmpty {
							wr.hasEmpty = true
						}
						var prevLo, prevHi uint64
						hasPrev := false
						for _, k := range vals {
							if hasPrev && k[0] == prevLo && k[1] == prevHi {
								continue
							}
							prevLo, prevHi, hasPrev = k[0], k[1], true
							if err := wr.addHex16(k[0], k[1]); err != nil {
								return err
							}
						}

						return nil
					}
				}
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
				}
				c, err := w.column(keyExpr.path, vec.KindString)
				if err != nil || c == nil {
					return err
				}
				switch c.Layout {
				case vec.Const:
					return wr.addBytes(c.DictValue(0))
				case vec.Dict:
					for code := 0; code < c.DictLen(); code++ {
						if err := wr.addBytes(c.DictValue(code)); err != nil {
							return err
						}
					}

					return nil
				default:
					for r := 0; r < w.rows; r++ {
						if c.IsValid(r) {
							if err := wr.addBytes(c.Bytes(r)); err != nil {
								return err
							}
						}
					}

					return nil
				}
			}

			// Filtered block (idx != nil): use sparse hex16 / dict paths.
			slot := keyExpr.path*kindSlots + int(vec.KindString) - 1
			if w.state[slot] != slotDecoded && !ref.Paged() && !ref.Blob() && !ref.Const() {
				if ref.Dict() && len(idx) < w.rows/2 {
					c, err := w.entryCodes(keyExpr.path)
					if err != nil {
						return err
					}
					if c.Valid != nil {
						idx = vec.IndexesAndBitmap(idx, c.Valid)
						if len(idx) == 0 {
							return nil
						}
					}
					cands := w.collectDictCodes(c, idx)
					if ok, err := b.DecodePackedHex16Rows(ref, cands, &w.hexRows); err != nil {
						return err
					} else if ok {
						hr := &w.hexRows
						for k, v := range hr.Values {
							if hr.HasEmpty && hr.Empty[k] != 0 {
								if !opts.SkipEmpty {
									wr.hasEmpty = true
								}
							} else if err := wr.addHex16(v[0], v[1]); err != nil {
								return err
							}
						}

						return nil
					}
				} else if !ref.Dict() && len(idx) <= w.rows/4 {
					if ref.Count < w.rows {
						valid, err := w.presence(keyExpr.path, vec.KindString)
						if err != nil {
							return err
						}
						if valid != nil {
							idx = vec.IndexesAndBitmap(idx, valid)
							if len(idx) == 0 {
								return nil
							}
						}
					}
					if ok, err := b.DecodePackedHex16Rows(ref, idx, &w.hexRows); err != nil {
						return err
					} else if ok {
						hr := &w.hexRows
						var prevLo, prevHi uint64
						hasPrev := false
						for k, v := range hr.Values {
							if hr.HasEmpty && hr.Empty[k] != 0 {
								if !opts.SkipEmpty {
									wr.hasEmpty = true
								}

								continue
							}
							if hasPrev && v[0] == prevLo && v[1] == prevHi {
								continue
							}
							prevLo, prevHi, hasPrev = v[0], v[1], true
							if err := wr.addHex16(v[0], v[1]); err != nil {
								return err
							}
						}

						return nil
					}
				}
				if ok, err := b.DecodePackedHex16(ref, &w.hexCol); err != nil {
					return err
				} else if ok {
					hc := &w.hexCol
					switch hc.Layout {
					case vec.Const:
						for _, r := range idx {
							if hc.IsValid(int(r)) {
								if hc.HasEmpty {
									if !opts.SkipEmpty {
										wr.hasEmpty = true
									}

									return nil
								}

								return wr.addHex16(hc.Values[0][0], hc.Values[0][1])
							}
						}

						return nil
					case vec.Dict:
						if hc.Valid != nil {
							idx = vec.IndexesAndBitmap(idx, hc.Valid)
							if len(idx) == 0 {
								return nil
							}
						}
						var dummy vec.Column
						dummy.Codes8, dummy.Codes16 = hc.Codes8, hc.Codes16
						cands := w.collectDictCodes(&dummy, idx)
						off := 0
						if hc.HasEmpty {
							off = 1
						}
						for _, code := range cands {
							if hc.HasEmpty && code == 0 {
								if !opts.SkipEmpty {
									wr.hasEmpty = true
								}
							} else {
								v := hc.Values[int(code)-off]
								if err := wr.addHex16(v[0], v[1]); err != nil {
									return err
								}
							}
						}

						return nil
					default:
						var prevLo, prevHi uint64
						hasPrev := false
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								continue
							}
							if hc.Empty != nil && hc.Empty.Get(ri) {
								if !opts.SkipEmpty {
									wr.hasEmpty = true
								}

								continue
							}
							v := hc.Values[ri]
							if hasPrev && v[0] == prevLo && v[1] == prevHi {
								continue
							}
							prevLo, prevHi, hasPrev = v[0], v[1], true
							if err := wr.addHex16(v[0], v[1]); err != nil {
								return err
							}
						}

						return nil
					}
				}
			}

			if w.filtered < len(w.wants) {
				b.Ahead(w.wants[w.filtered:])
			}
			c, err := w.column(keyExpr.path, vec.KindString)
			if err != nil || c == nil {
				return err
			}
			for _, r := range idx {
				ri := int(r)
				if c.IsValid(ri) {
					if err := wr.addBytes(c.Bytes(ri)); err != nil {
						return err
					}
				}
			}

			return nil
		}

		if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}
		o, err := w.operand(keyExpr, rows, idx)
		if err != nil {
			return err
		}
		for j := 0; j < rows; j++ {
			r := j
			if idx != nil && !o.dense {
				r = int(idx[j])
			}
			v := o.at(r)
			if v.Kind == vec.KindString {
				if err := wr.addBytes(v.Bytes); err != nil {
					return err
				}
			}
		}

		return nil
	}

	if slices.Contains(q.words, true) && scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap) {
		scan.BatchFunc = x.keyScanBatch
	}
	if _, err := snap.Scan(ctx, scan, blockFn); err != nil && !errors.Is(err, errEnough) {
		return budget.Check(err)
	}
	for _, wr := range writers {
		if wr == nil {
			continue
		}
		if err := wr.flush(); err != nil {
			return budget.Check(err)
		}
	}

	return budget.Err()
}

func nextPow2(n int) int {
	if n <= 16 {
		return 16
	}

	return 1 << bits.Len(uint(n-1))
}

type hexPartTable struct {
	pages   [][]uint64
	slots32 []uint32
	slots64 []uint64
	mask    uint64
	charged int64
}

func (pt *hexPartTable) empty() bool {
	return len(pt.slots32) == 0 && len(pt.slots64) == 0
}

func (pt *hexPartTable) release(budget *mem.Budget) {
	if pt.slots32 != nil {
		valueSetSlots32.Put(pt.slots32)
		pt.slots32 = nil
	}
	if pt.slots64 != nil {
		valueSetEntries64.Put(pt.slots64)
		pt.slots64 = nil
	}
	pt.pages = nil
	pt.mask = 0
	if pt.charged > 0 && budget != nil {
		budget.Release(pt.charged)
	}
	pt.charged = 0
}

func (pt *hexPartTable) build(ctx context.Context, budget *mem.Budget, op string, kb *keyBucket, bloom []uint64, bloomMask uint) error {
	if kb.hexCount == 0 {
		return nil
	}
	tableCap := nextPow2(kb.hexCount*4/3 + 1)
	pages := kb.hexPages
	hasBloom := len(bloom) > 0

	if kb.hexCount < maxShardID {
		need := int64(tableCap) * 4
		if budget != nil {
			if err := budget.Reserve(need, op); err != nil {
				return err
			}
		}
		slots := valueSetSlots32.Get(tableCap)
		clear(slots)
		mask := uint64(len(slots) - 1)
		pt.pages = pages
		pt.slots32 = slots
		pt.mask = mask
		pt.charged = need

		var unique uint32
		for _, page := range pages {
			if ctx != nil && ctx.Err() != nil {
				pt.release(budget)

				return budget.Check(ctx.Err())
			}
			for j := 0; j < len(page); j += 2 {
				lo, hi := page[j], page[j+1]
				h := hashHex16(lo, hi)
				fp := uint32(h>>57) << 24
				idx := (h >> 6) & mask
				dup := false
				for {
					slot := slots[idx]
					if slot == 0 {
						dp := pages[unique>>partHexPageShift]
						doff := (unique & partHexPageMask) << 1
						dp[doff] = lo
						dp[doff+1] = hi
						slots[idx] = fp | (unique + 1)
						unique++

						break
					}
					if slot&partSlotFPMask == fp {
						eid := (slot & partSlotIDMask) - 1
						ep := pages[eid>>partHexPageShift]
						eoff := (eid & partHexPageMask) << 1
						if ep[eoff] == lo && ep[eoff+1] == hi {
							dup = true

							break
						}
					}
					idx = (idx + 1) & mask
				}
				if !dup && hasBloom {
					bmask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63)
					atomic.OrUint64(&bloom[uint(h>>18)&bloomMask], bmask)
				}
			}
		}

		return nil
	}

	need := int64(tableCap) * 8
	if budget != nil {
		if err := budget.Reserve(need, op); err != nil {
			return err
		}
	}
	slots := valueSetEntries64.Get(tableCap)
	clear(slots)
	mask := uint64(len(slots) - 1)
	pt.pages = pages
	pt.slots64 = slots
	pt.mask = mask
	pt.charged = need

	var unique uint64
	for _, page := range pages {
		if ctx != nil && ctx.Err() != nil {
			pt.release(budget)

			return budget.Check(ctx.Err())
		}
		for j := 0; j < len(page); j += 2 {
			lo, hi := page[j], page[j+1]
			h := hashHex16(lo, hi)
			fp := ((h >> 49) & 0x7FFF) << 48
			idx := (h >> 6) & mask
			dup := false
			for {
				slot := slots[idx]
				if slot == 0 {
					dp := pages[unique>>partHexPageShift]
					doff := (unique & partHexPageMask) << 1
					dp[doff] = lo
					dp[doff+1] = hi
					slots[idx] = fp | (unique + 1)
					unique++

					break
				}
				if slot&partSlot64FPMask == fp {
					eid := (slot & partSlot64IDMask) - 1
					ep := pages[eid>>partHexPageShift]
					eoff := (eid & partHexPageMask) << 1
					if ep[eoff] == lo && ep[eoff+1] == hi {
						dup = true

						break
					}
				}
				idx = (idx + 1) & mask
			}
			if !dup && hasBloom {
				bmask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63)
				atomic.OrUint64(&bloom[uint(h>>18)&bloomMask], bmask)
			}
		}
	}

	return nil
}

func (pt *hexPartTable) probeOne64(lo, hi, h uint64) bool {
	slots := pt.slots64
	mask := pt.mask
	pages := pt.pages
	fp := ((h >> 49) & 0x7FFF) << 48
	idx := (h >> 6) & mask
	for {
		slot := atomic.LoadUint64(&slots[idx])
		if slot == 0 {
			return false
		}
		if slot&partSlot64FPMask == fp {
			eid := (slot & partSlot64IDMask) - 1
			ep := pages[eid>>partHexPageShift]
			eoff := (eid & partHexPageMask) << 1
			if ep[eoff] == lo && ep[eoff+1] == hi {
				if slot&partSlot64Matched != 0 {
					return false
				}

				return atomic.OrUint64(&slots[idx], partSlot64Matched)&partSlot64Matched == 0
			}
		}
		idx = (idx + 1) & mask
	}
}

func (pt *hexPartTable) findUnmatchedSlot(lo, hi, h uint64) (slotIdx uint64, ok bool) {
	if slots := pt.slots32; len(slots) > 0 {
		mask := pt.mask
		pages := pt.pages
		fp := uint32(h>>57) << 24
		idx := (h >> 6) & mask
		for {
			slot := atomic.LoadUint32(&slots[idx])
			if slot == 0 {
				return 0, false
			}
			if slot&partSlotFPMask == fp {
				eid := (slot & partSlotIDMask) - 1
				ep := pages[eid>>partHexPageShift]
				eoff := (eid & partHexPageMask) << 1
				if ep[eoff] == lo && ep[eoff+1] == hi {
					if slot&partSlotMatched != 0 {
						return 0, false
					}

					return idx, true
				}
			}
			idx = (idx + 1) & mask
		}
	}
	if slots := pt.slots64; len(slots) > 0 {
		mask := pt.mask
		pages := pt.pages
		fp := ((h >> 49) & 0x7FFF) << 48
		idx := (h >> 6) & mask
		for {
			slot := atomic.LoadUint64(&slots[idx])
			if slot == 0 {
				return 0, false
			}
			if slot&partSlot64FPMask == fp {
				eid := (slot & partSlot64IDMask) - 1
				ep := pages[eid>>partHexPageShift]
				eoff := (eid & partHexPageMask) << 1
				if ep[eoff] == lo && ep[eoff+1] == hi {
					if slot&partSlot64Matched != 0 {
						return 0, false
					}

					return idx, true
				}
			}
			idx = (idx + 1) & mask
		}
	}

	return 0, false
}

func (pt *hexPartTable) markSlotMatched(slotIdx uint64) bool {
	if len(pt.slots32) > 0 {
		return atomic.OrUint32(&pt.slots32[slotIdx], partSlotMatched)&partSlotMatched == 0
	}
	if len(pt.slots64) > 0 {
		return atomic.OrUint64(&pt.slots64[slotIdx], partSlot64Matched)&partSlot64Matched == 0
	}

	return false
}

type genPartTable struct {
	arena   *mem.Arena
	table   *vec.ByteTable
	matched []uint64
	acct    mem.Account
}

func (gt *genPartTable) empty() bool {
	return gt.table == nil || gt.table.Len() == 0
}

func (gt *genPartTable) release() {
	if gt.table != nil {
		gt.table.Release()
		gt.table = nil
	}
	if gt.arena != nil {
		gt.arena.Free()
		gt.arena = nil
	}
	gt.matched = nil
	gt.acct.ReleaseAll()
}

func (gt *genPartTable) build(ctx context.Context, budget *mem.Budget, op string, kb *keyBucket) error {
	if kb.genCount == 0 {
		return nil
	}
	gt.arena = mem.NewArenaWithBudget(budget, op)
	gt.table = vec.NewByteTable(gt.arena)
	gt.acct.Init(budget, op)

	for _, page := range kb.genPages {
		if ctx != nil && ctx.Err() != nil {
			gt.release()

			return budget.Check(ctx.Err())
		}
		for off := 0; off < len(page); {
			n, m := binary.Uvarint(page[off:])
			if m <= 0 || off+m+int(n) > len(page) {
				break
			}
			key := page[off+m : off+m+int(n)]
			gt.table.ID(key)
			off += m + int(n)
		}
		if budget != nil {
			if err := gt.acct.SetNow(int64(gt.table.Retained())); err != nil {
				gt.release()

				return err
			}
		}
	}
	kb.genPages = nil
	kb.genCount = 0
	if gt.table.Len() == 0 {
		gt.release()

		return nil
	}
	words := (gt.table.Len() + 63) / 64
	if err := gt.acct.ReserveNow(int64(words) * 8); err != nil {
		gt.release()

		return err
	}
	gt.matched = make([]uint64, words)

	return nil
}

func (gt *genPartTable) probe(key []byte, h uint64) bool {
	if gt.empty() {
		return false
	}
	id, ok := gt.table.LookupHashed(key, h)
	if !ok {
		return false
	}
	wi, bit := id>>6, uint64(1)<<(uint(id)&63)
	if atomic.LoadUint64(&gt.matched[wi])&bit != 0 {
		return false
	}

	return atomic.OrUint64(&gt.matched[wi], bit)&bit == 0
}

type partTableSet struct {
	hex        [partBucketCount]hexPartTable
	gen        [partBucketCount]genPartTable
	bloom      []uint64
	bloomMask  uint
	bloomBytes int64
	hasGen     bool
}

func (ts *partTableSet) release(budget *mem.Budget) {
	for i := range ts.hex {
		ts.hex[i].release(budget)
	}
	for i := range ts.gen {
		ts.gen[i].release()
	}
	if ts.bloom != nil {
		valueSetEntries64.Put(ts.bloom)
		ts.bloom = nil
	}
	if ts.bloomBytes > 0 && budget != nil {
		budget.Release(ts.bloomBytes)
	}
	ts.bloomBytes = 0
}

func (ts *partTableSet) initBloom(budget *mem.Budget, op string, totalHex int) {
	if totalHex < partBloomMinKeys {
		return
	}
	wantWords := min(partBloomMaxWords, max(64, totalHex/16))
	nWords := 1
	for nWords < wantWords {
		nWords <<= 1
	}
	need := int64(nWords) * 8
	if !hasOptionalHeadroom(budget, need) {
		return
	}
	bloom := valueSetEntries64.Get(nWords)
	actualBytes := int64(cap(bloom)) * 8
	if !hasOptionalHeadroom(budget, actualBytes) {
		valueSetEntries64.Put(bloom)

		return
	}
	if budget != nil {
		if err := budget.Reserve(actualBytes, op); err != nil {
			valueSetEntries64.Put(bloom)

			return
		}
		ts.bloomBytes = actualBytes
	}
	clear(bloom)
	ts.bloom = bloom
	ts.bloomMask = uint(nWords - 1)
}

type hexProbeItem struct {
	lo uint64
	hi uint64
	h  uint64
}

type hexSlotRef struct {
	si      uint8
	slotIdx uint64
}

type partProber struct {
	ts         *partTableSet
	sharded    bool
	skipEmpty  bool
	shardStart int
	shardEnd   int

	seenZeroHex bool
	seenHex     [partProbeSeenSlots][2]uint64

	batch    [partProbeBatchCap]hexProbeItem
	batchN   int
	slotRefs []hexSlotRef
	hitRefs  []hexSlotRef
	hitCodes []uint32

	matched  int64
	sawEmpty bool
}

var partProberPool = mem.Pool[partProber]{Reset: func(p *partProber) bool {
	p.ts = nil
	p.sharded = false
	p.skipEmpty = false
	p.shardStart, p.shardEnd = 0, 0
	p.seenZeroHex = false
	clear(p.seenHex[:])
	p.batchN = 0
	p.slotRefs = p.slotRefs[:0]
	p.hitRefs = p.hitRefs[:0]
	p.hitCodes = p.hitCodes[:0]
	p.matched = 0
	p.sawEmpty = false

	return true
}}

func getPartProber(ts *partTableSet, shardStart, shardEnd int, skipEmpty bool) *partProber {
	p := partProberPool.Get()
	p.ts = ts
	p.skipEmpty = skipEmpty
	p.sharded = shardEnd > 0 && (shardStart > 0 || shardEnd < partBucketCount)
	p.shardStart = shardStart
	p.shardEnd = shardEnd

	return p
}

func putPartProber(p *partProber) {
	if p != nil {
		partProberPool.Put(p)
	}
}

func (p *partProber) probeHex16(lo, hi uint64) {
	h := hashHex16(lo, hi)
	si := int(h & partBucketMask)
	if p.sharded && (si < p.shardStart || si >= p.shardEnd) {
		return
	}
	if lo|hi == 0 {
		if p.seenZeroHex {
			return
		}
		p.seenZeroHex = true
	} else {
		sidx := (h >> 6) & partProbeSeenMask
		if p.seenHex[sidx][0] == lo && p.seenHex[sidx][1] == hi {
			return
		}
		p.seenHex[sidx] = [2]uint64{lo, hi}
	}
	if p.ts.hex[si].empty() {
		return
	}
	if bloom := p.ts.bloom; len(bloom) > 0 {
		bmask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63)
		if bloom[uint(h>>18)&p.ts.bloomMask]&bmask != bmask {
			return
		}
	}
	p.batch[p.batchN] = hexProbeItem{lo: lo, hi: hi, h: h}
	p.batchN++
	if p.batchN == partProbeBatchCap {
		p.flushHexBatch()
	}
}

func (p *partProber) flushHexBatch() {
	n := p.batchN
	if n == 0 {
		return
	}
	p.batchN = 0
	ts := p.ts
	var prim [partProbeBatchCap]uint32
	for k := 0; k < n; k++ {
		h := p.batch[k].h
		pt := &ts.hex[h&partBucketMask]
		if len(pt.slots32) > 0 {
			prim[k] = atomic.LoadUint32(&pt.slots32[(h>>6)&pt.mask])
		}
	}
	for k := 0; k < n; k++ {
		it := p.batch[k]
		h := it.h
		pt := &ts.hex[h&partBucketMask]
		if len(pt.slots32) == 0 {
			if len(pt.slots64) > 0 && pt.probeOne64(it.lo, it.hi, h) {
				p.matched++
			}

			continue
		}
		slot := prim[k]
		if slot == 0 {
			continue
		}
		slots := pt.slots32
		mask := pt.mask
		pages := pt.pages
		fp := uint32(h>>57) << 24
		idx := (h >> 6) & mask
		if slot&partSlotFPMask == fp {
			eid := (slot & partSlotIDMask) - 1
			ep := pages[eid>>partHexPageShift]
			eoff := (eid & partHexPageMask) << 1
			if ep[eoff] == it.lo && ep[eoff+1] == it.hi {
				if slot&partSlotMatched == 0 && atomic.OrUint32(&slots[idx], partSlotMatched)&partSlotMatched == 0 {
					p.matched++
				}

				continue
			}
		}
		for {
			idx = (idx + 1) & mask
			sl := atomic.LoadUint32(&slots[idx])
			if sl == 0 {
				break
			}
			if sl&partSlotFPMask == fp {
				eid := (sl & partSlotIDMask) - 1
				ep := pages[eid>>partHexPageShift]
				eoff := (eid & partHexPageMask) << 1
				if ep[eoff] == it.lo && ep[eoff+1] == it.hi {
					if sl&partSlotMatched == 0 && atomic.OrUint32(&slots[idx], partSlotMatched)&partSlotMatched == 0 {
						p.matched++
					}

					break
				}
			}
		}
	}
}

func (p *partProber) probeBytes(b []byte) {
	if len(b) == 32 {
		if lo, hi, ok := part.ParseHex32(b); ok {
			p.probeHex16(lo, hi)

			return
		}
	}
	if len(b) == 0 {
		if !p.skipEmpty {
			p.sawEmpty = true
		}

		return
	}
	if !p.ts.hasGen {
		return
	}
	h := vec.Hash(b)
	si := int(h & partBucketMask)
	if p.sharded && (si < p.shardStart || si >= p.shardEnd) {
		return
	}
	if p.ts.gen[si].probe(b, h) {
		p.matched++
	}
}

func (p *partProber) findUnmatchedHex16(lo, hi uint64) (hexSlotRef, bool) {
	h := hashHex16(lo, hi)
	si := int(h & partBucketMask)
	if p.sharded && (si < p.shardStart || si >= p.shardEnd) {
		return hexSlotRef{}, false
	}
	pt := &p.ts.hex[si]
	if pt.empty() {
		return hexSlotRef{}, false
	}
	if bloom := p.ts.bloom; len(bloom) > 0 {
		bmask := uint64(1)<<(h&63) | uint64(1)<<((h>>6)&63)
		if bloom[uint(h>>18)&p.ts.bloomMask]&bmask != bmask {
			return hexSlotRef{}, false
		}
	}
	slotIdx, ok := pt.findUnmatchedSlot(lo, hi, h)
	if !ok {
		return hexSlotRef{}, false
	}

	return hexSlotRef{si: uint8(si), slotIdx: slotIdx}, true
}

func splitSemiJoinPostFilter(f *pred) (preFilter, postFilter *pred) {
	if f == nil {
		return nil, nil
	}
	isPost := func(a *pred) bool {
		return a.cost >= phraseScanCost && !(a.kind == predStr && a.op == OpMatch && (a.exact || a.prefixed || a.wordPat))
	}
	if f.kind != predAnd {
		if isPost(f) {
			return nil, &pred{kind: predAnd, args: []*pred{f}}
		}

		return f, nil
	}
	var preArgs, postArgs []*pred
	for _, a := range f.args {
		if isPost(a) {
			postArgs = append(postArgs, a)
		} else {
			preArgs = append(preArgs, a)
		}
	}
	if len(postArgs) == 0 {
		return f, nil
	}
	switch len(preArgs) {
	case 0:
	case 1:
		preFilter = preArgs[0]
	default:
		preFilter = &pred{kind: predAnd, args: preArgs}
	}
	postFilter = &pred{kind: predAnd, args: postArgs}

	return preFilter, postFilter
}

func (w *worker) tryCollectUnmatchedHexRows(keyPath int, havePre bool, sel *selection, pr *partProber) (handled bool, err error) {
	if w.shared != nil {
		return false, nil
	}
	ref := w.ref(keyPath, vec.KindString)
	if ref == nil {
		return true, nil
	}
	var idx []uint32
	if havePre {
		idx = w.toIndexes(sel)
		if len(idx) == 0 {
			return true, nil
		}
	}
	w.fusedRows = w.fusedRows[:0]
	pr.slotRefs = pr.slotRefs[:0]

	if ref.Const() {
		cb := ref.ConstBytes()
		if len(cb) == 0 && pr.skipEmpty {
			return true, nil
		}
		lo, hi, ok := part.ParseHex32(cb)
		if !ok {
			return false, nil
		}
		sr, hit := pr.findUnmatchedHex16(lo, hi)
		if !hit {
			return true, nil
		}
		if havePre {
			if ref.Count < w.rows {
				valid, verr := w.presence(keyPath, vec.KindString)
				if verr != nil {
					return false, verr
				}
				if valid != nil {
					idx = vec.IndexesAndBitmap(append(w.idx2[:0], idx...), valid)
					w.idx2 = idx
				}
			}
			for _, r := range idx {
				w.fusedRows = append(w.fusedRows, r)
				pr.slotRefs = append(pr.slotRefs, sr)
			}

			return true, nil
		}
		if ref.Count < w.rows {
			valid, verr := w.presence(keyPath, vec.KindString)
			if verr != nil {
				return false, verr
			}
			if valid != nil {
				idx = valid.AppendSet(w.idx2[:0])
				w.idx2 = idx
				for _, r := range idx {
					w.fusedRows = append(w.fusedRows, r)
					pr.slotRefs = append(pr.slotRefs, sr)
				}

				return true, nil
			}
		}
		for r := uint32(0); r < uint32(w.rows); r++ {
			w.fusedRows = append(w.fusedRows, r)
			pr.slotRefs = append(pr.slotRefs, sr)
		}

		return true, nil
	}

	if ref.Paged() || ref.Blob() {
		return false, nil
	}

	if !havePre && ref.Dict() {
		vals, hasEmpty, ok, derr := w.b.DecodePackedHex16Values(ref, w.hexVals)
		if derr != nil {
			return false, derr
		}
		if ok {
			w.hexVals = vals
			off := 0
			if hasEmpty {
				off = 1
			}
			nCodes := len(vals) + off
			w.dictCounts = sized(w.dictCounts, nCodes)
			codeMap := w.dictCounts
			if hasEmpty {
				codeMap[0] = 0
			}
			hitRefs := pr.hitRefs[:0]
			for i, v := range vals {
				codeMap[i+off] = 0
				if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
					hitRefs = append(hitRefs, sr)
					codeMap[i+off] = uint32(len(hitRefs))
				}
			}
			pr.hitRefs = hitRefs
			if len(hitRefs) == 0 {
				return true, nil
			}
			c, cerr := w.entryCodes(keyPath)
			if cerr != nil {
				return false, cerr
			}
			if c.Valid == nil {
				for r := 0; r < w.rows; r++ {
					if pos := codeMap[c.Code(r)]; pos != 0 {
						w.fusedRows = append(w.fusedRows, uint32(r))
						pr.slotRefs = append(pr.slotRefs, hitRefs[pos-1])
					}
				}
			} else {
				for r := 0; r < w.rows; r++ {
					if c.IsValid(r) {
						if pos := codeMap[c.Code(r)]; pos != 0 {
							w.fusedRows = append(w.fusedRows, uint32(r))
							pr.slotRefs = append(pr.slotRefs, hitRefs[pos-1])
						}
					}
				}
			}

			return true, nil
		}
	}

	if havePre && ref.Dict() && len(idx) < w.rows/2 {
		c, cerr := w.entryCodes(keyPath)
		if cerr != nil {
			return false, cerr
		}
		candIdx := idx
		if c.Valid != nil {
			candIdx = vec.IndexesAndBitmap(append(w.idx2[:0], idx...), c.Valid)
			w.idx2 = candIdx
			if len(candIdx) == 0 {
				return true, nil
			}
		}
		cands := w.collectDictCodes(c, candIdx)
		ok, derr := w.b.DecodePackedHex16Rows(ref, cands, &w.hexRows)
		if derr != nil {
			return false, derr
		}
		if ok {
			hr := &w.hexRows
			hitCodes := pr.hitCodes[:0]
			hitRefs := pr.hitRefs[:0]
			for k, code := range cands {
				if hr.HasEmpty && hr.Empty[k] != 0 {
					continue
				}
				v := hr.Values[k]
				if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
					hitCodes = append(hitCodes, code)
					hitRefs = append(hitRefs, sr)
				}
			}
			pr.hitCodes = hitCodes
			pr.hitRefs = hitRefs
			if len(hitCodes) == 0 {
				return true, nil
			}
			maxCode := int(cands[len(cands)-1])
			w.dictCounts = sized(w.dictCounts, maxCode+1)
			codeMap := w.dictCounts
			for _, code := range cands {
				codeMap[code] = 0
			}
			for i, code := range hitCodes {
				codeMap[code] = uint32(i + 1)
			}
			for _, r := range candIdx {
				if pos := codeMap[c.Code(int(r))]; pos != 0 {
					w.fusedRows = append(w.fusedRows, r)
					pr.slotRefs = append(pr.slotRefs, hitRefs[pos-1])
				}
			}

			return true, nil
		}
	}

	if havePre && !ref.Dict() && len(idx) <= w.rows/4 {
		candIdx := idx
		if ref.Count < w.rows {
			valid, verr := w.presence(keyPath, vec.KindString)
			if verr != nil {
				return false, verr
			}
			if valid != nil {
				candIdx = vec.IndexesAndBitmap(append(w.idx2[:0], idx...), valid)
				w.idx2 = candIdx
				if len(candIdx) == 0 {
					return true, nil
				}
			}
		}
		ok, derr := w.b.DecodePackedHex16Rows(ref, candIdx, &w.hexRows)
		if derr != nil {
			return false, derr
		}
		if ok {
			hr := &w.hexRows
			for k, r := range candIdx {
				if hr.HasEmpty && hr.Empty[k] != 0 {
					continue
				}
				v := hr.Values[k]
				if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
					w.fusedRows = append(w.fusedRows, r)
					pr.slotRefs = append(pr.slotRefs, sr)
				}
			}

			return true, nil
		}
	}

	ok, derr := w.b.DecodePackedHex16(ref, &w.hexCol)
	if derr != nil || !ok {
		return false, derr
	}
	hc := &w.hexCol
	switch hc.Layout {
	case vec.Const:
		if hc.HasEmpty {
			return true, nil
		}
		sr, hit := pr.findUnmatchedHex16(hc.Values[0][0], hc.Values[0][1])
		if !hit {
			return true, nil
		}
		if havePre {
			for _, r := range idx {
				if hc.IsValid(int(r)) {
					w.fusedRows = append(w.fusedRows, r)
					pr.slotRefs = append(pr.slotRefs, sr)
				}
			}

			return true, nil
		}
		for r := 0; r < w.rows; r++ {
			if hc.IsValid(r) {
				w.fusedRows = append(w.fusedRows, uint32(r))
				pr.slotRefs = append(pr.slotRefs, sr)
			}
		}

		return true, nil

	case vec.Dict:
		off := 0
		if hc.HasEmpty {
			off = 1
		}
		if havePre {
			candIdx := idx
			if hc.Valid != nil {
				candIdx = vec.IndexesAndBitmap(append(w.idx2[:0], idx...), hc.Valid)
				w.idx2 = candIdx
				if len(candIdx) == 0 {
					return true, nil
				}
			}
			var dummy vec.Column
			dummy.Codes8, dummy.Codes16 = hc.Codes8, hc.Codes16
			cands := w.collectDictCodes(&dummy, candIdx)
			maxCode := int(cands[len(cands)-1])
			w.dictCounts = sized(w.dictCounts, maxCode+1)
			codeMap := w.dictCounts
			hitRefs := pr.hitRefs[:0]
			for _, code := range cands {
				codeMap[code] = 0
				if hc.HasEmpty && code == 0 {
					continue
				}
				v := hc.Values[int(code)-off]
				if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
					hitRefs = append(hitRefs, sr)
					codeMap[code] = uint32(len(hitRefs))
				}
			}
			pr.hitRefs = hitRefs
			if len(hitRefs) == 0 {
				return true, nil
			}
			for _, r := range candIdx {
				if pos := codeMap[hc.Code(int(r))]; pos != 0 {
					w.fusedRows = append(w.fusedRows, r)
					pr.slotRefs = append(pr.slotRefs, hitRefs[pos-1])
				}
			}

			return true, nil
		}
		nCodes := len(hc.Values) + off
		w.dictCounts = sized(w.dictCounts, nCodes)
		codeMap := w.dictCounts
		hitRefs := pr.hitRefs[:0]
		for code := 0; code < nCodes; code++ {
			codeMap[code] = 0
			if hc.HasEmpty && code == 0 {
				continue
			}
			v := hc.Values[code-off]
			if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
				hitRefs = append(hitRefs, sr)
				codeMap[code] = uint32(len(hitRefs))
			}
		}
		pr.hitRefs = hitRefs
		if len(hitRefs) == 0 {
			return true, nil
		}
		for r := 0; r < w.rows; r++ {
			if !hc.IsValid(r) {
				continue
			}
			if pos := codeMap[hc.Code(r)]; pos != 0 {
				w.fusedRows = append(w.fusedRows, uint32(r))
				pr.slotRefs = append(pr.slotRefs, hitRefs[pos-1])
			}
		}

		return true, nil

	default:
		if havePre {
			for _, r := range idx {
				ri := int(r)
				if !hc.IsValid(ri) || (hc.Empty != nil && hc.Empty.Get(ri)) {
					continue
				}
				v := hc.Values[ri]
				if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
					w.fusedRows = append(w.fusedRows, r)
					pr.slotRefs = append(pr.slotRefs, sr)
				}
			}

			return true, nil
		}
		for r := 0; r < w.rows; r++ {
			if !hc.IsValid(r) || (hc.Empty != nil && hc.Empty.Get(r)) {
				continue
			}
			v := hc.Values[r]
			if sr, hit := pr.findUnmatchedHex16(v[0], v[1]); hit {
				w.fusedRows = append(w.fusedRows, uint32(r))
				pr.slotRefs = append(pr.slotRefs, sr)
			}
		}

		return true, nil
	}
}

func probeQueryAgainstPartitions(ctx context.Context, snap *colstore.Snapshot, q *query, workers int, opts ValueSetOptions, ts *partTableSet, allowPostSplit bool, shardStart, shardEnd int) (matched int64, sawEmpty bool, err error) {
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}

	x := &execution{
		ctx:               ctx,
		budget:            budget,
		op:                op,
		q:                 q,
		workers:           make([]*worker, workers),
		deferFilterValues: true,
		skipEmptyKey:      opts.SkipEmpty,
	}
	defer x.release()

	probers := make([]*partProber, workers)
	defer func() {
		for _, pr := range probers {
			putPartProber(pr)
		}
	}()
	keyExpr := q.rowExprs[0]

	var preFilter, postFilter *pred
	if allowPostSplit && keyExpr.op == OpColumn {
		preFilter, postFilter = splitSemiJoinPostFilter(q.filter)
	}

	scan := q.opts
	scan.Workers = workers
	if opts.Forgetful {
		scan.Condition = ""
	}
	if x.scanText = opts.ScanText; x.scanText {
		scanText(q, &scan)
	}
	x.condition = scan.Condition

	blockFn := func(id int, p *part.Part, b *part.Block) error {
		if err := ctx.Err(); err != nil {
			return budget.Check(err)
		}
		if err := budget.Err(); err != nil {
			return err
		}
		w := x.workers[id]
		if w == nil {
			w = newWorker(x)
			x.workers[id] = w
		}
		if probers[id] == nil {
			probers[id] = getPartProber(ts, shardStart, shardEnd, opts.SkipEmpty)
		}
		pr := probers[id]
		w.open(p, b)
		if skipStringKeyBlock(w, keyExpr, true, opts.SkipEmpty) {
			return nil
		}
		if w.early > 0 {
			w.aheadEarly(false)
			if err := w.faulted(nil); err != nil {
				return err
			}
		}

		if postFilter != nil && onlyStringInBlock(w, keyExpr.path, keyExpr.kind) {
			if v := w.decide(q.filter); v == none {
				return w.faulted(nil)
			}
			if err := w.faulted(nil); err != nil {
				return err
			}
			havePre := false
			sel := &w.sels[0]
			if preFilter != nil {
				w.aheadOpen(preFilter)
				pv, perr := w.eval(preFilter, 0)
				if perr = w.faulted(perr); perr != nil {
					return perr
				}
				switch pv {
				case none:
					return nil
				case some:
					if w.empty(sel) {
						return nil
					}
					havePre = true
				}
			}
			var empty bool
			havePre, empty, err := w.preNarrowFusedPost(postFilter, havePre, sel)
			if err != nil || empty {
				return err
			}
			handled, herr := w.tryCollectUnmatchedHexRows(keyExpr.path, havePre, sel, pr)
			if herr != nil {
				return herr
			}
			if handled {
				if len(w.fusedRows) == 0 {
					return nil
				}
				sel.list = append(sel.list[:0], w.fusedRows...)
				sel.kind = selList
				if !w.canSkipSparsePostAhead(postFilter, len(w.fusedRows)) {
					w.aheadOpen(postFilter)
				}
				v, perr := w.evalAnd(postFilter, 0, true)
				if perr = w.faulted(perr); perr != nil || v == none {
					return perr
				}
				if v == all {
					for _, sr := range pr.slotRefs {
						if ts.hex[sr.si].markSlotMatched(sr.slotIdx) {
							pr.matched++
						}
					}

					return nil
				}
				surv := w.toIndexes(sel)
				rows, refs := w.fusedRows, pr.slotRefs
				j := 0
				for _, r := range surv {
					for j < len(rows) && rows[j] < r {
						j++
					}
					if j < len(rows) && rows[j] == r {
						sr := refs[j]
						if ts.hex[sr.si].markSlotMatched(sr.slotIdx) {
							pr.matched++
						}
					}
				}

				return nil
			}
		}

		var idx []uint32
		rows := w.rows
		if q.filter != nil {
			v, _, err := w.evalBlock()
			if err != nil {
				return err
			}
			switch v {
			case none:
				return nil
			case some:
				idx = w.toIndexes(&w.sels[0])
				rows = len(idx)
				if rows == 0 {
					return nil
				}
			}
		}

		if keyExpr.op == OpColumn && onlyStringInBlock(w, keyExpr.path, keyExpr.kind) {
			ref := w.ref(keyExpr.path, vec.KindString)
			if ref == nil {
				return nil
			}
			if idx == nil {
				if ref.Const() {
					pr.probeBytes(ref.ConstBytes())

					return nil
				}
				if !ref.Paged() && !ref.Blob() {
					vals, hasEmpty, ok, err := b.DecodePackedHex16Values(ref, w.hexVals)
					if err != nil {
						return err
					}
					if ok {
						w.hexVals = vals
						if hasEmpty && !opts.SkipEmpty {
							pr.sawEmpty = true
						}
						var prevLo, prevHi uint64
						hasPrev := false
						for _, k := range vals {
							if hasPrev && k[0] == prevLo && k[1] == prevHi {
								continue
							}
							prevLo, prevHi, hasPrev = k[0], k[1], true
							pr.probeHex16(k[0], k[1])
						}

						return nil
					}
				}
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
				}
				c, err := w.column(keyExpr.path, vec.KindString)
				if err != nil || c == nil {
					return err
				}
				switch c.Layout {
				case vec.Const:
					pr.probeBytes(c.DictValue(0))

					return nil
				case vec.Dict:
					for code := 0; code < c.DictLen(); code++ {
						pr.probeBytes(c.DictValue(code))
					}

					return nil
				default:
					for r := 0; r < w.rows; r++ {
						if c.IsValid(r) {
							pr.probeBytes(c.Bytes(r))
						}
					}

					return nil
				}
			}

			slot := keyExpr.path*kindSlots + int(vec.KindString) - 1
			if w.state[slot] != slotDecoded && !ref.Paged() && !ref.Blob() && !ref.Const() {
				if ref.Dict() && len(idx) < w.rows/2 {
					c, err := w.entryCodes(keyExpr.path)
					if err != nil {
						return err
					}
					if c.Valid != nil {
						idx = vec.IndexesAndBitmap(idx, c.Valid)
						if len(idx) == 0 {
							return nil
						}
					}
					cands := w.collectDictCodes(c, idx)
					if ok, err := b.DecodePackedHex16Rows(ref, cands, &w.hexRows); err != nil {
						return err
					} else if ok {
						hr := &w.hexRows
						for k, v := range hr.Values {
							if hr.HasEmpty && hr.Empty[k] != 0 {
								if !opts.SkipEmpty {
									pr.sawEmpty = true
								}
							} else {
								pr.probeHex16(v[0], v[1])
							}
						}

						return nil
					}
				} else if !ref.Dict() && len(idx) <= w.rows/4 {
					if ref.Count < w.rows {
						valid, err := w.presence(keyExpr.path, vec.KindString)
						if err != nil {
							return err
						}
						if valid != nil {
							idx = vec.IndexesAndBitmap(idx, valid)
							if len(idx) == 0 {
								return nil
							}
						}
					}
					if ok, err := b.DecodePackedHex16Rows(ref, idx, &w.hexRows); err != nil {
						return err
					} else if ok {
						hr := &w.hexRows
						var prevLo, prevHi uint64
						hasPrev := false
						for k, v := range hr.Values {
							if hr.HasEmpty && hr.Empty[k] != 0 {
								if !opts.SkipEmpty {
									pr.sawEmpty = true
								}

								continue
							}
							if hasPrev && v[0] == prevLo && v[1] == prevHi {
								continue
							}
							prevLo, prevHi, hasPrev = v[0], v[1], true
							pr.probeHex16(v[0], v[1])
						}

						return nil
					}
				}
				if ok, err := b.DecodePackedHex16(ref, &w.hexCol); err != nil {
					return err
				} else if ok {
					hc := &w.hexCol
					switch hc.Layout {
					case vec.Const:
						for _, r := range idx {
							if hc.IsValid(int(r)) {
								if hc.HasEmpty {
									if !opts.SkipEmpty {
										pr.sawEmpty = true
									}

									return nil
								}
								pr.probeHex16(hc.Values[0][0], hc.Values[0][1])

								return nil
							}
						}

						return nil
					case vec.Dict:
						if hc.Valid != nil {
							idx = vec.IndexesAndBitmap(idx, hc.Valid)
							if len(idx) == 0 {
								return nil
							}
						}
						var dummy vec.Column
						dummy.Codes8, dummy.Codes16 = hc.Codes8, hc.Codes16
						cands := w.collectDictCodes(&dummy, idx)
						off := 0
						if hc.HasEmpty {
							off = 1
						}
						for _, code := range cands {
							if hc.HasEmpty && code == 0 {
								if !opts.SkipEmpty {
									pr.sawEmpty = true
								}
							} else {
								v := hc.Values[int(code)-off]
								pr.probeHex16(v[0], v[1])
							}
						}

						return nil
					default:
						var prevLo, prevHi uint64
						hasPrev := false
						for _, r := range idx {
							ri := int(r)
							if !hc.IsValid(ri) {
								continue
							}
							if hc.Empty != nil && hc.Empty.Get(ri) {
								if !opts.SkipEmpty {
									pr.sawEmpty = true
								}

								continue
							}
							v := hc.Values[ri]
							if hasPrev && v[0] == prevLo && v[1] == prevHi {
								continue
							}
							prevLo, prevHi, hasPrev = v[0], v[1], true
							pr.probeHex16(v[0], v[1])
						}

						return nil
					}
				}
			}

			if w.filtered < len(w.wants) {
				b.Ahead(w.wants[w.filtered:])
			}
			c, err := w.column(keyExpr.path, vec.KindString)
			if err != nil || c == nil {
				return err
			}
			for _, r := range idx {
				ri := int(r)
				if c.IsValid(ri) {
					pr.probeBytes(c.Bytes(ri))
				}
			}

			return nil
		}

		if w.filtered < len(w.wants) {
			b.Ahead(w.wants[w.filtered:])
		}
		o, err := w.operand(keyExpr, rows, idx)
		if err != nil {
			return err
		}
		for j := 0; j < rows; j++ {
			r := j
			if idx != nil && !o.dense {
				r = int(idx[j])
			}
			v := o.at(r)
			if v.Kind == vec.KindString {
				pr.probeBytes(v.Bytes)
			}
		}

		return nil
	}

	if slices.Contains(q.words, true) && scan.ByTime == 0 && scan.Bound == nil && !scan.Ramp && x.snapNeedsLocalBatchPrefetch(snap) {
		scan.BatchFunc = x.keyScanBatch
	}
	if _, err := snap.Scan(ctx, scan, blockFn); err != nil && !errors.Is(err, errEnough) {
		return 0, false, budget.Check(err)
	}
	for _, pr := range probers {
		if pr == nil {
			continue
		}
		pr.flushHexBatch()
		matched += pr.matched
		if pr.sawEmpty {
			sawEmpty = true
		}
	}

	return matched, sawEmpty, budget.Err()
}

// IntersectDistinct computes the exact number of distinct non-null string keys
// present in both single-column scan projections (planA over snapA and planB
// over snapB) by materializing the smaller side into 64 lock-free hash
// partitions (plus an L3-sized Bloom filter) and streaming the larger side in
// a single unbuffered probe pass.
//
// estRowsA and estRowsB select the build side and guide multi-round splitting
// when a tight memory budget cannot hold all 64 build partitions at once.
func IntersectDistinct(ctx context.Context, snapA *colstore.Snapshot, planA Node, snapB *colstore.Snapshot, planB Node, estRowsA, estRowsB uint64, opts ValueSetOptions) (int64, error) {
	qA, err := compileContext(ctx, snapA, planA)
	if err != nil {
		return 0, err
	}
	defer qA.close()
	if err := validateSingleKeyQuery(qA); err != nil {
		return 0, err
	}
	qB, err := compileContext(ctx, snapB, planB)
	if err != nil {
		return 0, err
	}
	defer qB.close()
	if err := validateSingleKeyQuery(qB); err != nil {
		return 0, err
	}

	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}
	workers, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}

	_, postA := splitSemiJoinPostFilter(qA.filter)
	_, postB := splitSemiJoinPostFilter(qB.filter)
	buildA := estRowsA <= estRowsB
	if postA != nil && postB == nil && estRowsB <= 4*max(1, estRowsA) {
		buildA = false
	} else if postB != nil && postA == nil && estRowsA <= 4*max(1, estRowsB) {
		buildA = true
	}

	buildSnap, buildQ := snapA, qA
	probeSnap, probeQ := snapB, qB
	if !buildA {
		buildSnap, buildQ = snapB, qB
		probeSnap, probeQ = snapA, qA
	}

	var total int64
	emptyMatched := false
	firstRound := true

	for start := 0; start < partBucketCount; {
		if err := ctx.Err(); err != nil {
			return 0, budget.Check(err)
		}
		stride := partBucketCount - start
		var maxBuildBytes int64
		if budget != nil && budget.Limit() > 0 {
			avail := budget.Limit() - budget.Used()
			if avail > 0 {
				// Leave >=35% headroom for open-addressing hash slots and the
				// probe Bloom filter; dynamic halving drops upper shards in
				// place only if actual deduplicated build keys approach avail.
				maxBuildBytes = avail * 65 / 100
				if avail < 16<<20 {
					capBuckets := max(1, int(avail/(256<<10)))
					p2 := 1
					for p2*2 <= capBuckets && p2*2 <= stride {
						p2 *= 2
					}
					stride = min(stride, p2)
				}
			}
		}
		initEnd := start + stride

		bucketsSmall := newKeyBuckets(budget, op, start, initEnd, maxBuildBytes)
		var ts partTableSet
		var roundEnd int
		err := func() error {
			defer bucketsSmall.releaseAll()
			defer ts.release(budget)

			if err := streamQueryIntoBuckets(ctx, buildSnap, buildQ, workers, opts, bucketsSmall, start); err != nil {
				return err
			}
			roundEnd = int(bucketsSmall.activeEnd.Load())
			for p := roundEnd; p < initEnd; p++ {
				bucketsSmall.parts[p].release(bucketsSmall)
			}
			emptySmall := bucketsSmall.hasEmpty.Load() && !opts.SkipEmpty
			var totalHex, totalGen int
			for p := start; p < roundEnd; p++ {
				totalHex += bucketsSmall.parts[p].hexCount
				totalGen += bucketsSmall.parts[p].genCount
			}
			if totalHex == 0 && totalGen == 0 && (!firstRound || !emptySmall) {
				return nil
			}
			ts.hasGen = totalGen > 0
			ts.initBloom(budget, op, totalHex)

			if err := forEachChecked(ctx, budget, roundEnd-start, workers, func(_, offset int) error {
				p := start + offset
				kb := &bucketsSmall.parts[p]
				if kb.hexCount > 0 {
					if err := ts.hex[p].build(ctx, budget, op, kb, ts.bloom, ts.bloomMask); err != nil {
						return err
					}
				}
				if kb.genCount > 0 {
					if err := ts.gen[p].build(ctx, budget, op, kb); err != nil {
						return err
					}
				}

				return nil
			}); err != nil {
				return err
			}

			allowPostSplit := totalGen == 0 && !emptySmall
			m, sawEmptyLarge, err := probeQueryAgainstPartitions(ctx, probeSnap, probeQ, workers, opts, &ts, allowPostSplit, start, roundEnd)
			if err != nil {
				return err
			}
			total += m
			if firstRound && emptySmall && sawEmptyLarge {
				emptyMatched = true
			}

			return nil
		}()
		if err != nil {
			return 0, budget.Check(err)
		}
		firstRound = false
		start = roundEnd
	}
	if emptyMatched {
		total++
	}

	return total, nil
}

// NewScalarIntResult constructs a single-row Result whose named columns all
// hold the integer value v.
func NewScalarIntResult(names []string, v int64) *Result {
	cols := make([]Column, len(names))
	for i, name := range names {
		cols[i] = Column{
			Name: name,
			Kind: vec.KindInt,
			values: vec.Column{
				Kind:   vec.KindInt,
				Layout: vec.Flat,
				Rows:   1,
				Ints:   []int64{v},
			},
		}
	}

	return &Result{
		MatchedAll: true,
		Columns:    cols,
		Rows:       1,
	}
}
