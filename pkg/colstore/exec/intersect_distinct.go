package exec

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore"
	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	partBucketCount  = 64
	partBucketMask   = partBucketCount - 1
	partHexPageShift = 12
	partHexPageKeys  = 1 << partHexPageShift // 4096 keys = 64 KiB
	partHexPageMask  = partHexPageKeys - 1
	partBatchCap     = 32
	partGenPageSize  = 64 << 10
	partGenBatchCap  = 16 << 10
	partSeenHexSlots = 1024
	partSeenHexMask  = partSeenHexSlots - 1

	// 32-bit slot layout for partition hex16 intersection:
	// bit 31 = matched flag, bits 24..30 = 7-bit fingerprint, bits 0..23 = idx+1.
	partSlotMatched = uint32(1 << 31)
	partSlotFPMask  = uint32(0x7F000000)
	partSlotIDMask  = uint32(0x00FFFFFF)
)

type keyBuckets struct {
	budget   *mem.Budget
	op       string
	hasEmpty atomic.Bool
	parts    [partBucketCount]keyBucket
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

func newKeyBuckets(budget *mem.Budget, op string) *keyBuckets {
	if op == "" {
		op = "subquery"
	}

	return &keyBuckets{budget: budget, op: op}
}

func (kb *keyBucket) ensureArena() *mem.Arena {
	if kb.arena == nil {
		kb.arena = mem.NewArena()
	}

	return kb.arena
}

func (kb *keyBucket) appendHexBatch(b *keyBuckets, vals [][2]uint64) error {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	const pageCap = 2 * partHexPageKeys
	for len(vals) > 0 {
		if len(kb.hexPages) == 0 || len(kb.hexPages[len(kb.hexPages)-1]) == pageCap {
			need := int64(partHexPageKeys) * 16
			if b.budget != nil {
				if err := b.budget.Reserve(need, b.op); err != nil {
					return err
				}
				kb.charged += need
			}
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

	return nil
}

func (kb *keyBucket) appendGenBatch(b *keyBuckets, encoded []byte, count int) error {
	if len(encoded) == 0 {
		return nil
	}
	kb.mu.Lock()
	defer kb.mu.Unlock()
	if len(kb.genPages) == 0 || len(kb.genPages[len(kb.genPages)-1])+len(encoded) > cap(kb.genPages[len(kb.genPages)-1]) {
		pageSize := max(partGenPageSize, len(encoded))
		need := int64((pageSize + 7) &^ 7)
		if b.budget != nil {
			if err := b.budget.Reserve(need, b.op); err != nil {
				return err
			}
			kb.charged += need
		}
		kb.genPages = append(kb.genPages, mem.Raw[byte](kb.ensureArena(), 0, pageSize))
	}
	last := len(kb.genPages) - 1
	page := kb.genPages[last]
	off := len(page)
	page = page[:off+len(encoded)]
	copy(page[off:], encoded)
	kb.genPages[last] = page
	kb.genCount += count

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
	if kb.charged > 0 && b.budget != nil {
		b.budget.Release(kb.charged)
	}
	kb.charged = 0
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
	sharded     bool
	skipEmpty   bool
	shardStart  int
	shardEnd    int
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
	w.sharded = false
	w.skipEmpty = false
	w.shardStart, w.shardEnd = 0, 0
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

func getBucketWriter(ctx context.Context, b *keyBuckets, shardStart, shardEnd int, skipEmpty bool) *bucketWriter {
	w := bucketWriterPool.Get()
	w.b = b
	w.ctx = ctx
	w.skipEmpty = skipEmpty
	w.sharded = shardEnd > 0 && (shardStart > 0 || shardEnd < partBucketCount)
	w.shardStart = shardStart
	w.shardEnd = shardEnd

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
	if w.sharded && (si < w.shardStart || si >= w.shardEnd) {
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
	if err := w.checkLimits(); err != nil {
		return err
	}

	return w.b.parts[si].appendHexBatch(w.b, w.hexBuf[si][:n])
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
	if w.sharded && (si < w.shardStart || si >= w.shardEnd) {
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
	if err := w.checkLimits(); err != nil {
		return err
	}

	return w.b.parts[si].appendGenBatch(w.b, buf, cnt)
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

func streamIntoBuckets(ctx context.Context, snap *colstore.Snapshot, plan Node, opts ValueSetOptions, buckets *keyBuckets, shardStart, shardEnd int) error {
	q, err := compileContext(ctx, snap, plan)
	if err != nil {
		return err
	}
	if q.agg != nil || len(q.order) != 0 || q.limit != 0 || q.rest || len(q.rowExprs) != 1 {
		return unsupported("partitioned intersection requires a single-column scan projection")
	}
	n, tracked := resolveWorkers(opts.Workers, opts.MaxWorkers)
	if tracked {
		defer running.Add(-1)
	}
	budget := opts.Budget
	if budget == nil {
		budget = mem.BudgetFrom(ctx)
	}
	op := opts.Op
	if op == "" {
		op = "subquery"
	}

	x := &execution{ctx: ctx, budget: budget, op: op, q: q, workers: make([]*worker, n), deferFilterValues: true}
	defer x.release()

	writers := make([]*bucketWriter, n)
	defer func() {
		for _, wr := range writers {
			putBucketWriter(wr)
		}
	}()
	keyExpr := q.rowExprs[0]

	scan := q.opts
	scan.Workers = n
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
			writers[id] = getBucketWriter(ctx, buckets, shardStart, shardEnd, opts.SkipEmpty)
		}
		wr := writers[id]
		w.open(p, b)

		var idx []uint32
		rows := w.rows
		if q.filter != nil {
			if w.early > 0 {
				w.aheadEarly(false)
				if err := w.faulted(nil); err != nil {
					return err
				}
			}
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
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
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
				if w.filtered < len(w.wants) {
					b.Ahead(w.wants[w.filtered:])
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

func intersectHexPartition(ctx context.Context, budget *mem.Budget, op string, a, b *keyBucket) (int64, error) {
	if a.hexCount == 0 || b.hexCount == 0 {
		return 0, nil
	}
	small, large := a, b
	if b.hexCount < a.hexCount {
		small, large = b, a
	}
	tableCap := nextPow2(small.hexCount*4/3 + 1)

	if small.hexCount < maxShardID {
		need := int64(tableCap) * 4
		if budget != nil {
			if err := budget.Reserve(need, op); err != nil {
				return 0, err
			}
			defer budget.Release(need)
		}
		slots := valueSetSlots32.Get(tableCap)
		defer valueSetSlots32.Put(slots)
		clear(slots)
		mask := uint64(len(slots) - 1)
		smallPages := small.hexPages

		var id uint32
		for _, page := range smallPages {
			if ctx != nil && ctx.Err() != nil {
				return 0, budget.Check(ctx.Err())
			}
			for j := 0; j < len(page); j += 2 {
				lo, hi := page[j], page[j+1]
				h := hashHex16(lo, hi)
				fp := uint32(h>>57) << 24
				idx := (h >> 6) & mask
				for {
					slot := slots[idx]
					if slot == 0 {
						slots[idx] = fp | (id + 1)

						break
					}
					if slot&partSlotFPMask == fp {
						eid := (slot & partSlotIDMask) - 1
						ep := smallPages[eid>>partHexPageShift]
						eoff := (eid & partHexPageMask) << 1
						if ep[eoff] == lo && ep[eoff+1] == hi {
							break
						}
					}
					idx = (idx + 1) & mask
				}
				id++
			}
		}

		var matched int64
		for _, page := range large.hexPages {
			if ctx != nil && ctx.Err() != nil {
				return 0, budget.Check(ctx.Err())
			}
			for j := 0; j < len(page); j += 2 {
				lo, hi := page[j], page[j+1]
				h := hashHex16(lo, hi)
				fp := uint32(h>>57) << 24
				idx := (h >> 6) & mask
				for {
					slot := slots[idx]
					if slot == 0 {
						break
					}
					if slot&partSlotFPMask == fp {
						eid := (slot & partSlotIDMask) - 1
						ep := smallPages[eid>>partHexPageShift]
						eoff := (eid & partHexPageMask) << 1
						if ep[eoff] == lo && ep[eoff+1] == hi {
							if slot&partSlotMatched == 0 {
								slots[idx] = slot | partSlotMatched
								matched++
							}

							break
						}
					}
					idx = (idx + 1) & mask
				}
			}
		}

		return matched, nil
	}

	// Overflow-safe 64-bit slot path when a single 1/64th partition exceeds
	// 16.7M hex keys (>1B total keys).
	const (
		slot64Matched = uint64(1 << 63)
		slot64FPMask  = uint64(0x7FFF) << 48
		slot64IDMask  = uint64(0x0000FFFFFFFFFFFF)
	)
	need := int64(tableCap) * 8
	if budget != nil {
		if err := budget.Reserve(need, op); err != nil {
			return 0, err
		}
		defer budget.Release(need)
	}
	slots := valueSetEntries64.Get(tableCap)
	defer valueSetEntries64.Put(slots)
	clear(slots)
	mask := uint64(len(slots) - 1)
	smallPages := small.hexPages

	var id uint64
	for _, page := range smallPages {
		if ctx != nil && ctx.Err() != nil {
			return 0, budget.Check(ctx.Err())
		}
		for j := 0; j < len(page); j += 2 {
			lo, hi := page[j], page[j+1]
			h := hashHex16(lo, hi)
			fp := ((h >> 49) & 0x7FFF) << 48
			idx := (h >> 6) & mask
			for {
				slot := slots[idx]
				if slot == 0 {
					slots[idx] = fp | (id + 1)

					break
				}
				if slot&slot64FPMask == fp {
					eid := (slot & slot64IDMask) - 1
					ep := smallPages[eid>>partHexPageShift]
					eoff := (eid & partHexPageMask) << 1
					if ep[eoff] == lo && ep[eoff+1] == hi {
						break
					}
				}
				idx = (idx + 1) & mask
			}
			id++
		}
	}

	var matched int64
	for _, page := range large.hexPages {
		if ctx != nil && ctx.Err() != nil {
			return 0, budget.Check(ctx.Err())
		}
		for j := 0; j < len(page); j += 2 {
			lo, hi := page[j], page[j+1]
			h := hashHex16(lo, hi)
			fp := ((h >> 49) & 0x7FFF) << 48
			idx := (h >> 6) & mask
			for {
				slot := slots[idx]
				if slot == 0 {
					break
				}
				if slot&slot64FPMask == fp {
					eid := (slot & slot64IDMask) - 1
					ep := smallPages[eid>>partHexPageShift]
					eoff := (eid & partHexPageMask) << 1
					if ep[eoff] == lo && ep[eoff+1] == hi {
						if slot&slot64Matched == 0 {
							slots[idx] = slot | slot64Matched
							matched++
						}

						break
					}
				}
				idx = (idx + 1) & mask
			}
		}
	}

	return matched, nil
}

func intersectGenPartition(ctx context.Context, budget *mem.Budget, op string, a, b *keyBucket) (int64, error) {
	if a.genCount == 0 || b.genCount == 0 {
		return 0, nil
	}
	small, large := a, b
	if b.genCount < a.genCount {
		small, large = b, a
	}
	arena := mem.NewArenaWithBudget(budget, op)
	defer arena.Free()
	table := vec.NewByteTable(arena)
	defer table.Release()
	acct := mem.NewAccount(budget, op)
	defer acct.ReleaseAll()

	for _, page := range small.genPages {
		if ctx != nil && ctx.Err() != nil {
			return 0, budget.Check(ctx.Err())
		}
		for off := 0; off < len(page); {
			n, m := binary.Uvarint(page[off:])
			if m <= 0 || off+m+int(n) > len(page) {
				break
			}
			key := page[off+m : off+m+int(n)]
			table.ID(key)
			off += m + int(n)
		}
		if budget != nil {
			if err := acct.SetNow(int64(table.Retained())); err != nil {
				return 0, err
			}
		}
	}
	if table.Len() == 0 {
		return 0, nil
	}
	words := (table.Len() + 63) / 64
	if err := acct.ReserveNow(int64(words) * 8); err != nil {
		return 0, err
	}
	seen := make([]uint64, words)
	var matched int64
	for _, page := range large.genPages {
		if ctx != nil && ctx.Err() != nil {
			return 0, budget.Check(ctx.Err())
		}
		for off := 0; off < len(page); {
			n, m := binary.Uvarint(page[off:])
			if m <= 0 || off+m+int(n) > len(page) {
				break
			}
			key := page[off+m : off+m+int(n)]
			if id, ok := table.LookupHashed(key, vec.Hash(key)); ok {
				w, bit := id>>6, uint64(1)<<(uint(id)&63)
				if seen[w]&bit == 0 {
					seen[w] |= bit
					matched++
				}
			}
			off += m + int(n)
		}
	}

	return matched, nil
}

// IntersectDistinct computes the exact number of distinct non-null string keys
// present in both single-column scan projections (planA over snapA and planB
// over snapB) by streaming both sides into 64 hash-partitioned zero-pointer
// arena buckets and intersecting partition-by-partition in parallel.
//
// estRowsA and estRowsB guide upfront multi-round splitting when a tight memory
// budget cannot hold all 64 partitions simultaneously.
func IntersectDistinct(ctx context.Context, snapA *colstore.Snapshot, planA Node, snapB *colstore.Snapshot, planB Node, estRowsA, estRowsB uint64, opts ValueSetOptions) (int64, error) {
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

	rounds := 1
	if budget != nil && budget.Limit() > 0 {
		avail := budget.Limit() - budget.Used()
		estBytes := int64(estRowsA+estRowsB) * 16
		if estBytes < 0 {
			estBytes = math.MaxInt64
		}
		for rounds < partBucketCount && avail > 0 && estBytes/int64(rounds) > avail/2 {
			rounds *= 2
		}
	}

	stride := partBucketCount / rounds
	var total atomic.Int64
	emptyA, emptyB := false, false

	for round := 0; round < rounds; round++ {
		if err := ctx.Err(); err != nil {
			return 0, budget.Check(err)
		}
		start := round * stride
		end := start + stride

		bucketsA := newKeyBuckets(budget, op)
		bucketsB := newKeyBuckets(budget, op)
		err := func() error {
			defer bucketsA.releaseAll()
			defer bucketsB.releaseAll()

			if err := streamIntoBuckets(ctx, snapA, planA, opts, bucketsA, start, end); err != nil {
				return err
			}
			if err := streamIntoBuckets(ctx, snapB, planB, opts, bucketsB, start, end); err != nil {
				return err
			}
			if round == 0 {
				emptyA = bucketsA.hasEmpty.Load()
				emptyB = bucketsB.hasEmpty.Load()
			}

			return forEachChecked(ctx, budget, end-start, workers, func(_, offset int) error {
				p := start + offset
				a := &bucketsA.parts[p]
				b := &bucketsB.parts[p]
				defer a.release(bucketsA)
				defer b.release(bucketsB)

				if a.hexCount > 0 && b.hexCount > 0 {
					m, err := intersectHexPartition(ctx, budget, op, a, b)
					if err != nil {
						return err
					}
					total.Add(m)
				}
				if a.genCount > 0 && b.genCount > 0 {
					m, err := intersectGenPartition(ctx, budget, op, a, b)
					if err != nil {
						return err
					}
					total.Add(m)
				}

				return nil
			})
		}()
		if err != nil {
			return 0, budget.Check(err)
		}
	}
	if emptyA && emptyB {
		total.Add(1)
	}

	return total.Load(), nil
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
