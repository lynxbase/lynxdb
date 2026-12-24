package exec

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/mem"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// maxVerdictLUT is the largest part dictionary size for which workers
	// materialize a 1-byte-per-code lookup table (<= 64 KiB + 1 byte).
	maxVerdictLUT = 65536

	lutFail    uint8 = 0x00
	lutUnknown uint8 = 0x01
	lutPass    uint8 = 0xFF

	testedBitsMask uint64 = 0x5555555555555555
	passedBitsMask uint64 = 0xAAAAAAAAAAAAAAAA
)

var lutBytes mem.Sized[uint8]

type verdictMode uint8

const (
	verdictBits verdictMode = iota
	verdictNone
	verdictAll
	verdictNe
	verdictRange
)

const (
	settledMixed uint8 = iota
	settledNone
	settledAll
)

// settledVerdict is an immutable snapshot published via verdicts.settled once
// every live entry in a part dictionary has been judged. After publication,
// workers read its slices with plain non-atomic loads (synchronized-after
// settled.Store under the Go memory model).
type settledVerdict struct {
	mode uint8
	lut  []uint8
	bits []uint64
}

// verdictWordSlot caches one atomic uint64 word from verdicts.bits inside a
// worker's direct-mapped L1 cache during unsettled huge-dictionary scans.
type verdictWordSlot struct {
	tag  uint64
	word uint64
}

// verdicts holds what one predicate on a string gives for the strings of
// one part dictionary: two bits a code, the lower set once the string of
// the code was tested and the upper when it passed. For OpNe and ordered
// comparisons against a string literal, it resolves via O(log n) binary search
// on the sorted dictionary without decoding entries or allocating bits.
type verdicts struct {
	mode   verdictMode
	target uint32 // verdictNe: excluded code
	lo, hi uint32 // verdictRange: inclusive passing code range [lo, hi]

	orderedMu   sync.Mutex
	orderedDone atomic.Bool

	bits []uint64
	// packed is set when the layout of the strings that the dictionary
	// packs tells that none of them passes, and layoutNone when it keeps no
	// others, so that none of its strings does.
	packed, layoutNone bool

	// judgedCount counts live codes whose tested bit transitioned 0 -> 1 in
	// bits. When it reaches d.Entries(), the completing worker publishes an
	// immutable settledVerdict into settled.
	judgedCount atomic.Int64
	settled     atomic.Pointer[settledVerdict]
}

// verdictKey names the predicate and the dictionary of a verdicts.
type verdictKey struct {
	p *pred
	d *part.Dictionary
}

// patterned reports whether p tests a string for a pattern.
func (p *pred) patterned() bool { return p.kind == predAny || p.op == OpMatch }

// verdictsOf returns what predicate p gives for the strings of d, which the
// first worker to ask makes.
func (w *worker) verdictsOf(p *pred, d *part.Dictionary) *verdicts {
	key := verdictKey{p, d}
	if v := w.judged[key]; v != nil {
		return v
	}
	x := w.x
	x.verdictMu.Lock()
	defer x.verdictMu.Unlock()
	v := x.verdicts[key]
	if v == nil {
		v = &verdicts{}
		if p.patterned() {
			v.packed = !d.PackedMayHold(&p.pat)
			v.layoutNone = v.packed && !d.Odd()
		}
		if !v.layoutNone && !p.isBinarySearchStr() {
			// The code that follows the last stands for no string, which
			// passes nothing.
			none := d.Len()
			v.bits = bitWords.Get(none>>5 + 1)
			clear(v.bits)
			v.bits[none>>5] = 1 << (2 * (none & 31))
		}
		if x.verdicts == nil {
			x.verdicts = map[verdictKey]*verdicts{}
			x.verdictAcct.Init(x.budget, x.op)
		}
		x.verdicts[key] = v
	}
	if w.judged == nil {
		w.judged = map[verdictKey]*verdicts{}
	}
	w.judged[key] = v

	return v
}

// resolveOrdered resolves OpNe or ordered string comparisons (<, <=, >, >=)
// against sorted part dictionary d once via binary search.
func (v *verdicts) resolveOrdered(ctx context.Context, p *pred, d *part.Dictionary) error {
	if v.orderedDone.Load() {
		return nil
	}
	v.orderedMu.Lock()
	defer v.orderedMu.Unlock()
	if v.orderedDone.Load() {
		return nil
	}
	if p.op == OpNe {
		code, ok, err := d.FindContext(ctx, p.lit.Bytes)
		if err != nil {
			return err
		}
		switch {
		case !ok:
			v.mode = verdictAll
		case d.Entries() == 1:
			v.mode = verdictNone
		default:
			v.mode = verdictNe
			v.target = code
		}
		v.orderedDone.Store(true)

		return nil
	}
	bound, exact, err := d.LowerBoundContext(ctx, p.lit.Bytes)
	if err != nil {
		return err
	}
	n := uint32(d.Len())
	var lo, hi uint32
	switch p.op {
	case OpLt:
		lo, hi = 0, bound
	case OpLe:
		lo, hi = 0, bound
		if exact {
			hi++
		}
	case OpGt:
		lo, hi = bound, n
		if exact {
			lo++
		}
	default: // OpGe
		lo, hi = bound, n
	}
	switch {
	case lo >= hi:
		v.mode = verdictNone
	case lo == 0 && hi == n:
		v.mode = verdictAll
	default:
		v.mode = verdictRange
		v.lo, v.hi = lo, hi-1
	}
	v.orderedDone.Store(true)

	return nil
}

// passed reports whether the string of code, which was tested, passed.
func (v *verdicts) passed(code uint32) uint8 {
	return uint8(atomic.LoadUint64(&v.bits[code>>5]) >> (2*(code&31) + 1) & 1)
}

func verdictLUTSize(dictLen int) int {
	need := dictLen + 1
	if need <= 64 {
		return need
	}
	if need <= 256 {
		return 256
	}

	return need
}

// verdictLUT returns worker w's local lookup table for (p, d), allocating and
// charging it to w.verdictAcct on first use.
func (w *worker) verdictLUT(key verdictKey, dictLen int) []uint8 {
	if lut, ok := w.verdictLUTs[key]; ok {
		return lut
	}
	size := verdictLUTSize(dictLen)
	lut := lutBytes.Get(size)
	for i := 0; i < dictLen; i++ {
		lut[i] = lutUnknown
	}
	clear(lut[dictLen:])
	if w.verdictLUTs == nil {
		w.verdictLUTs = map[verdictKey][]uint8{}
	}
	w.verdictLUTs[key] = lut
	_ = w.verdictAcct.Add(int64(cap(lut)))

	return lut
}

// releaseVerdictLUTs returns all worker-local LUT buffers to the pool and
// releases their memory account reservation.
func (w *worker) releaseVerdictLUTs() {
	for _, lut := range w.verdictLUTs {
		lutBytes.Put(lut)
	}
	clear(w.verdictLUTs)
	w.verdictAcct.ReleaseAll()
}

// judgeFresh tests each sorted, deduplicated code in fresh against p, commits
// verdicts into v.bits batched by 64-bit word, and publishes an immutable
// settledVerdict once all d.Entries() live codes have been judged.
func (w *worker) judgeFresh(p *pred, d *part.Dictionary, v *verdicts, fresh []uint32) error {
	if len(fresh) == 0 {
		return nil
	}
	var newTested int64
	commitWord := func(wIdx uint32, mask uint64) {
		old := atomic.OrUint64(&v.bits[wIdx], mask)
		newTested += int64(bits.OnesCount64((mask &^ old) & testedBitsMask))
	}
	if v.packed {
		// The strings kept as they are, which their codes tell from the
		// others, are the ones that may pass.
		odd, err := d.AppendOdd(w.odd[:0], fresh)
		if w.odd = odd; err != nil {
			return err
		}
		next := 0
		var curWord uint32
		var curMask uint64
		hasWord := false
		for i, code := range fresh {
			if i&1023 == 0 {
				if err := w.x.check(); err != nil {
					if hasWord {
						commitWord(curWord, curMask)
					}
					v.recordJudged(w.x, d, newTested)

					return err
				}
			}
			if next < len(odd) && odd[next] == code {
				next++

				continue
			}
			wIdx := code >> 5
			bit := uint64(1) << (2 * (code & 31))
			if !hasWord {
				curWord, curMask, hasWord = wIdx, bit, true
			} else if wIdx == curWord {
				curMask |= bit
			} else {
				commitWord(curWord, curMask)
				curWord, curMask = wIdx, bit
			}
		}
		if hasWord {
			commitWord(curWord, curMask)
		}
		if fresh = odd; len(fresh) == 0 {
			v.recordJudged(w.x, d, newTested)

			return nil
		}
	}
	d.Ahead(len(fresh))
	c := &w.spelled
	c.Offsets, c.Data = c.Offsets[:0], c.Data[:0]
	var err error
	for i, code := range fresh {
		if i&1023 == 0 {
			if err := w.x.check(); err != nil {
				v.recordJudged(w.x, d, newTested)

				return err
			}
		}
		c.Offsets = append(c.Offsets, uint32(len(c.Data)))
		if c.Data, err = d.ValueContext(w.x.ctx, c.Data, code); err != nil {
			v.recordJudged(w.x, d, newTested)

			return err
		}
	}
	c.Offsets = append(c.Offsets, uint32(len(c.Data)))

	var curWord uint32
	var curMask uint64
	hasWord := false
	set := func(i int, pass uint64) {
		code := fresh[i]
		wIdx := code >> 5
		bit := (1 | pass<<1) << (2 * (code & 31))
		if !hasWord {
			curWord, curMask, hasWord = wIdx, bit, true
		} else if wIdx == curWord {
			curMask |= bit
		} else {
			commitWord(curWord, curMask)
			curWord, curMask = wIdx, bit
		}
	}
	if !p.patterned() {
		for i := range fresh {
			if i&1023 == 0 {
				if err := w.x.check(); err != nil {
					if hasWord {
						commitWord(curWord, curMask)
					}
					v.recordJudged(w.x, d, newTested)

					return err
				}
			}
			pass := uint64(0)
			if p.test(c.Data[c.Offsets[i]:c.Offsets[i+1]]) {
				pass = 1
			}
			set(i, pass)
		}
	} else {
		// The strings are searched as one run of bytes, and those found pass.
		w.idx2 = p.pat.AppendMatches(w.idx2[:0], c.Offsets, c.Data)
		next := 0
		for _, i := range w.idx2 {
			for ; next < int(i); next++ {
				set(next, 0)
			}
			set(next, 1)
			next++
		}
		for ; next < len(fresh); next++ {
			set(next, 0)
		}
	}
	if hasWord {
		commitWord(curWord, curMask)
	}
	v.recordJudged(w.x, d, newTested)

	return nil
}

func (v *verdicts) recordJudged(x *execution, d *part.Dictionary, newTested int64) {
	if newTested <= 0 {
		return
	}
	if v.judgedCount.Add(newTested) == int64(d.Entries()) {
		v.publishSettled(x, d)
	}
}

func (v *verdicts) publishSettled(x *execution, d *part.Dictionary) {
	dictLen := d.Len()
	passedCount := 0
	for i := range v.bits {
		word := atomic.LoadUint64(&v.bits[i])
		passedCount += bits.OnesCount64(word & passedBitsMask)
	}
	if passedCount == 0 {
		v.settled.Store(&settledVerdict{mode: settledNone})

		return
	}
	if passedCount == d.Entries() {
		v.settled.Store(&settledVerdict{mode: settledAll})

		return
	}
	if dictLen <= maxVerdictLUT {
		lut := lutBytes.Get(verdictLUTSize(dictLen))
		clear(lut)
		for wi := 0; wi < len(v.bits); wi++ {
			word := atomic.LoadUint64(&v.bits[wi])
			pass := (word >> 1) & testedBitsMask
			base := wi << 5
			for pass != 0 {
				tz := bits.TrailingZeros64(pass)
				code := base + tz>>1
				if code < dictLen {
					lut[code] = lutPass
				}
				pass &= pass - 1
			}
		}
		x.verdictMu.Lock()
		_ = x.verdictAcct.Add(int64(cap(lut)))
		x.verdictMu.Unlock()
		v.settled.Store(&settledVerdict{mode: settledMixed, lut: lut})

		return
	}
	// Compact settled bitset to 1 bit per code (half the memory of v.bits),
	// covering codes 0..dictLen with sentinel code dictLen cleared.
	snap := bitWords.Get(dictLen>>6 + 1)
	clear(snap)
	for wi := range v.bits {
		word := atomic.LoadUint64(&v.bits[wi])
		pass := (word >> 1) & testedBitsMask
		if pass == 0 {
			continue
		}
		// Gather the 32 even-positioned pass bits into a 32-bit word via SWAR
		// bit-compression (inverse Morton / PEXT of 0x5555555555555555).
		x := pass
		x = (x | (x >> 1)) & 0x3333333333333333
		x = (x | (x >> 2)) & 0x0F0F0F0F0F0F0F0F
		x = (x | (x >> 4)) & 0x00FF00FF00FF00FF
		x = (x | (x >> 8)) & 0x0000FFFF0000FFFF
		packed := (x | (x >> 16)) & 0x00000000FFFFFFFF
		if wi&1 == 0 {
			snap[wi>>1] |= packed
		} else {
			snap[wi>>1] |= packed << 32
		}
	}
	x.verdictMu.Lock()
	_ = x.verdictAcct.Add(8 * int64(cap(snap)))
	x.verdictMu.Unlock()
	v.settled.Store(&settledVerdict{mode: settledMixed, bits: snap})
}

// hasUnknownMask reports whether any byte in m equals lutUnknown (0x01)
// assuming every byte in m is in {0x00, 0x01, 0xFF}.
func hasUnknownMask(m []uint8) bool {
	const loBits uint64 = 0x0101010101010101
	n := len(m)
	i := 0
	var acc uint64
	for ; i+32 <= n; i += 32 {
		w0 := binary.LittleEndian.Uint64(m[i:])
		w1 := binary.LittleEndian.Uint64(m[i+8:])
		w2 := binary.LittleEndian.Uint64(m[i+16:])
		w3 := binary.LittleEndian.Uint64(m[i+24:])
		acc |= (w0 ^ (w0 >> 7)) | (w1 ^ (w1 >> 7)) | (w2 ^ (w2 >> 7)) | (w3 ^ (w3 >> 7))
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(m[i:])
		acc |= w ^ (w >> 7)
	}
	if acc&loBits != 0 {
		return true
	}
	for ; i < n; i++ {
		if m[i] == lutUnknown {
			return true
		}
	}

	return false
}

// syncLUT populates worker-local lut for every code in codes that currently
// maps to lutUnknown, reading already-tested verdicts from v.bits and judging
// only codes no worker has tested yet.
func (w *worker) syncLUT(p *pred, d *part.Dictionary, v *verdicts, lut []uint8, codes []uint32) error {
	unknown := w.fresh[:0]
	for _, code := range codes {
		if lut[code] == lutUnknown {
			unknown = append(unknown, code)
		}
	}
	if len(unknown) == 0 {
		w.fresh = unknown

		return nil
	}
	slices.Sort(unknown)
	unknown = slices.Compact(unknown)
	// Partition unknown codes into those already judged by another worker vs
	// those needing evaluation in judgeFresh.
	fresh := unknown[:0]
	for _, code := range unknown {
		word := atomic.LoadUint64(&v.bits[code>>5])
		bits2 := (word >> (2 * (code & 31))) & 3
		if bits2 != 0 {
			lut[code] = -uint8(bits2 >> 1)
		} else {
			fresh = append(fresh, code)
		}
	}
	w.fresh = fresh
	if len(fresh) == 0 {
		return nil
	}
	if err := w.judgeFresh(p, d, v, fresh); err != nil {
		return err
	}
	for _, code := range fresh {
		lut[code] = -v.passed(code)
	}

	return nil
}

// evalBitsPlain evaluates codes against an immutable 1-bit-per-code settled
// bitset using 4-way unrolled branchless plain slice reads (zero atomics).
func evalBitsPlain(m []uint8, codes []uint32, wordBits []uint64) {
	n := len(codes)
	if n == 0 {
		return
	}
	_ = m[n-1]
	_ = codes[n-1]
	i := 0
	for ; i+3 < n; i += 4 {
		c0, c1, c2, c3 := codes[i], codes[i+1], codes[i+2], codes[i+3]
		m[i] = -uint8(wordBits[c0>>6] >> (c0 & 63) & 1)
		m[i+1] = -uint8(wordBits[c1>>6] >> (c1 & 63) & 1)
		m[i+2] = -uint8(wordBits[c2>>6] >> (c2 & 63) & 1)
		m[i+3] = -uint8(wordBits[c3>>6] >> (c3 & 63) & 1)
	}
	for ; i < n; i++ {
		c := codes[i]
		m[i] = -uint8(wordBits[c>>6] >> (c & 63) & 1)
	}
}

// evalUnsettledLarge evaluates codes against an unsettled huge dictionary
// (d.Len() > maxVerdictLUT) in one pass using a worker-local 1024-slot
// direct-mapped word cache, judging and patching only untested codes.
func (w *worker) evalUnsettledLarge(p *pred, d *part.Dictionary, v *verdicts, codes []uint32, m []uint8) error {
	n := len(codes)
	if n == 0 {
		return nil
	}
	if w.verdictWordCache == nil {
		w.verdictWordCache = new([1024]verdictWordSlot)
	}
	w.verdictCacheGen++
	if w.verdictCacheGen == 0 {
		clear(w.verdictWordCache[:])
		w.verdictCacheGen = 1
	}
	tagBase := w.verdictCacheGen << 32
	cache := w.verdictWordCache
	vbits := v.bits
	fresh := w.fresh[:0]
	_ = m[n-1]
	for r, code := range codes {
		wIdx := code >> 5
		tag := tagBase | uint64(wIdx)
		slot := &cache[wIdx&1023]
		word := slot.word
		if slot.tag != tag {
			word = atomic.LoadUint64(&vbits[wIdx])
			slot.tag = tag
			slot.word = word
		}
		bits2 := (word >> (2 * (code & 31))) & 3
		if bits2 != 0 {
			m[r] = -uint8(bits2 >> 1)
		} else {
			m[r] = lutUnknown
			fresh = append(fresh, code)
		}
	}
	w.fresh = fresh
	if len(fresh) == 0 {
		return nil
	}
	slices.Sort(fresh)
	fresh = slices.Compact(fresh)
	w.fresh = fresh
	if err := w.judgeFresh(p, d, v, fresh); err != nil {
		return err
	}
	// Patch only rows that observed lutUnknown; refresh cache generation so
	// repeated newly-judged words load once.
	w.verdictCacheGen++
	if w.verdictCacheGen == 0 {
		clear(w.verdictWordCache[:])
		w.verdictCacheGen = 1
	}
	tagBase = w.verdictCacheGen << 32
	for r, b := range m {
		if b != lutUnknown {
			continue
		}
		code := codes[r]
		wIdx := code >> 5
		tag := tagBase | uint64(wIdx)
		slot := &cache[wIdx&1023]
		word := slot.word
		if slot.tag != tag {
			word = atomic.LoadUint64(&vbits[wIdx])
			slot.tag = tag
			slot.word = word
		}
		m[r] = -uint8(word >> (2*(code&31) + 1) & 1)
	}

	return nil
}

// evalCodes selects the rows whose string at the path of p, which the open
// block stores as codes of dictionary d, passes p: by what p gives for the
// string of each code, which is tested once for the part.
func (w *worker) evalCodes(p *pred, d *part.Dictionary, ref *part.ColumnRef, depth int) (verdict, error) {
	v := w.verdictsOf(p, d)
	if v.layoutNone {
		w.ruledOut++

		return none, nil
	}
	if p.isBinarySearchStr() {
		if err := v.resolveOrdered(w.x.ctx, p, d); err != nil {
			return none, err
		}
		switch v.mode {
		case verdictNone:
			w.judgedColumns++

			return none, nil
		case verdictAll:
			w.judgedColumns++
			if ref.Count == w.rows {
				return all, nil
			}
			valid, err := w.presence(p.path, vec.KindString)
			if err != nil {
				return none, err
			}
			if valid == nil {
				return all, nil
			}
			vec.MaskFromBitmap(w.mask(depth), valid)

			return some, nil
		case verdictNe:
			codes, valid, err := w.rowCodes(p.path, ref, d)
			if err != nil {
				return none, err
			}
			codes = codes[:w.rows]
			w.judgedColumns++
			m := w.mask(depth)
			vec.MaskNe32(m, codes, v.target)
			if valid != nil {
				vec.MaskAndBitmap(m, valid)
			}

			return some, nil
		case verdictRange:
			codes, _, err := w.rowCodes(p.path, ref, d)
			if err != nil {
				return none, err
			}
			codes = codes[:w.rows]
			w.judgedColumns++
			m := w.mask(depth)
			// Null rows carry sentinel code d.Len() > v.hi, so they are
			// automatically excluded without MaskAndBitmap.
			if v.lo == v.hi {
				vec.MaskEq32(m, codes, v.lo)
			} else {
				vec.MaskRangeUint32(m, codes, v.lo, v.hi)
			}

			return some, nil
		}
	}

	if sv := v.settled.Load(); sv != nil {
		switch sv.mode {
		case settledNone:
			w.judgedColumns++

			return none, nil
		case settledAll:
			w.judgedColumns++
			if ref.Count == w.rows {
				return all, nil
			}
			valid, err := w.presence(p.path, vec.KindString)
			if err != nil {
				return none, err
			}
			if valid == nil {
				return all, nil
			}
			vec.MaskFromBitmap(w.mask(depth), valid)

			return some, nil
		}
		codes, _, err := w.rowCodes(p.path, ref, d)
		if err != nil {
			return none, err
		}
		codes = codes[:w.rows]
		w.judgedColumns++
		m := w.mask(depth)
		if sv.lut != nil {
			vec.MaskLookup32(m, codes, sv.lut)
		} else {
			evalBitsPlain(m, codes, sv.bits)
		}

		return some, nil
	}

	codes, _, err := w.rowCodes(p.path, ref, d)
	if err != nil {
		return none, err
	}
	codes = codes[:w.rows]
	w.judgedColumns++
	m := w.mask(depth)
	if d.Len() <= maxVerdictLUT {
		lut := w.verdictLUT(verdictKey{p, d}, d.Len())
		vec.MaskLookup32(m, codes, lut)
		if hasUnknownMask(m) {
			if err := w.syncLUT(p, d, v, lut, codes); err != nil {
				return none, err
			}
			vec.MaskLookup32(m, codes, lut)
		}

		return some, nil
	}
	if err := w.evalUnsettledLarge(p, d, v, codes, m); err != nil {
		return none, err
	}

	return some, nil
}

func orLUTSparse(m []uint8, rows, codes []uint32, lut []uint8) bool {
	hit := uint8(0)
	for i, code := range codes {
		b := lut[code]
		if b != 0 {
			m[rows[i]] = 0xFF
			hit = 1
		}
	}

	return hit != 0
}

func orBitsPlainDense(m []uint8, codes []uint32, wordBits []uint64) bool {
	n := len(codes)
	if n == 0 {
		return false
	}
	_ = m[n-1]
	_ = codes[n-1]
	hit := uint8(0)
	i := 0
	for ; i+3 < n; i += 4 {
		c0, c1, c2, c3 := codes[i], codes[i+1], codes[i+2], codes[i+3]
		b0 := -uint8(wordBits[c0>>6] >> (c0 & 63) & 1)
		b1 := -uint8(wordBits[c1>>6] >> (c1 & 63) & 1)
		b2 := -uint8(wordBits[c2>>6] >> (c2 & 63) & 1)
		b3 := -uint8(wordBits[c3>>6] >> (c3 & 63) & 1)
		m[i] |= b0
		m[i+1] |= b1
		m[i+2] |= b2
		m[i+3] |= b3
		hit |= b0 | b1 | b2 | b3
	}
	for ; i < n; i++ {
		c := codes[i]
		b := -uint8(wordBits[c>>6] >> (c & 63) & 1)
		m[i] |= b
		hit |= b
	}

	return hit != 0
}

func orBitsPlainSparse(m []uint8, rows, codes []uint32, wordBits []uint64) bool {
	hit := false
	for i, code := range codes {
		if wordBits[code>>6]>>(code&63)&1 != 0 {
			m[rows[i]], hit = 0xFF, true
		}
	}

	return hit
}

// anyCodes marks in m the rows whose string in the column of ref, which
// the open block stores as codes of a part dictionary, holds the pattern of
// p, and reports whether there is such a row.
func (w *worker) anyCodes(p *pred, ref *part.ColumnRef, m []uint8) (bool, error) {
	d, ok := w.p.Dictionary(ref.PathID)
	if !ok {
		return false, part.ErrCorrupt
	}
	v := w.verdictsOf(p, d)
	if v.layoutNone {
		w.ruledOut++

		return false, nil
	}
	sv := v.settled.Load()
	if sv != nil {
		switch sv.mode {
		case settledNone:
			w.judgedColumns++

			return false, nil
		case settledAll:
			w.searched++
			w.judgedColumns++
			if ref.Count == w.rows {
				for i := range m {
					m[i] = 0xFF
				}

				return len(m) > 0, nil
			}
			c := &w.anyCol
			if err := w.b.DecodePresence(ref, c); err != nil {
				return false, err
			}
			w.decoded = true
			if c.Valid == nil {
				for i := range m {
					m[i] = 0xFF
				}

				return len(m) > 0, nil
			}
			tmp := sized(w.anyMask, len(m))
			w.anyMask = tmp
			vec.MaskFromBitmap(tmp, c.Valid)
			vec.MaskOr(m, m, tmp)

			return ref.Count > 0, nil
		}
	}
	c := &w.anyCol
	var err error
	if w.packed, err = w.b.DecodeShared(ref, c, w.packed); err != nil {
		return false, err
	}
	w.decoded = true
	w.searched++
	w.judgedColumns++
	codes := w.packed
	if len(codes) == 0 {
		return false, nil
	}
	if sv != nil {
		if sv.lut != nil {
			if c.Valid == nil {
				tmp := sized(w.anyMask, len(codes))
				w.anyMask = tmp
				vec.MaskLookup32(tmp, codes, sv.lut)
				if vec.MaskCount(tmp) == 0 {
					return false, nil
				}
				vec.MaskOr(m, m, tmp)

				return true, nil
			}
			w.anyRows = c.Valid.AppendSet(w.anyRows[:0])

			return orLUTSparse(m, w.anyRows, codes, sv.lut), nil
		}
		if c.Valid == nil {
			return orBitsPlainDense(m, codes, sv.bits), nil
		}
		w.anyRows = c.Valid.AppendSet(w.anyRows[:0])

		return orBitsPlainSparse(m, w.anyRows, codes, sv.bits), nil
	}
	if d.Len() <= maxVerdictLUT {
		lut := w.verdictLUT(verdictKey{p, d}, d.Len())
		if c.Valid == nil {
			tmp := sized(w.anyMask, len(codes))
			w.anyMask = tmp
			vec.MaskLookup32(tmp, codes, lut)
			if hasUnknownMask(tmp) {
				if err := w.syncLUT(p, d, v, lut, codes); err != nil {
					return false, err
				}
				vec.MaskLookup32(tmp, codes, lut)
			}
			if vec.MaskCount(tmp) == 0 {
				return false, nil
			}
			vec.MaskOr(m, m, tmp)

			return true, nil
		}
		if err := w.syncLUT(p, d, v, lut, codes); err != nil {
			return false, err
		}
		w.anyRows = c.Valid.AppendSet(w.anyRows[:0])

		return orLUTSparse(m, w.anyRows, codes, lut), nil
	}
	tmp := sized(w.anyMask, len(codes))
	w.anyMask = tmp
	if err := w.evalUnsettledLarge(p, d, v, codes, tmp); err != nil {
		return false, err
	}
	if c.Valid == nil {
		if vec.MaskCount(tmp) == 0 {
			return false, nil
		}
		vec.MaskOr(m, m, tmp)

		return true, nil
	}
	w.anyRows = c.Valid.AppendSet(w.anyRows[:0])
	hit := false
	for i, b := range tmp {
		if b != 0 {
			m[w.anyRows[i]], hit = 0xFF, true
		}
	}

	return hit, nil
}

// releaseVerdicts returns the memory of what predicates gave for the
// strings of dictionaries.
func (x *execution) releaseVerdicts() {
	for _, v := range x.verdicts {
		if v.bits != nil {
			bitWords.Put(v.bits)
		}
		if sv := v.settled.Load(); sv != nil {
			if sv.lut != nil {
				lutBytes.Put(sv.lut)
			}
			if sv.bits != nil {
				bitWords.Put(sv.bits)
			}
		}
	}
	x.verdicts = nil
	for _, ev := range x.extVerdicts {
		if ev.lut != nil {
			lutBytes.Put(ev.lut)
		}
	}
	x.extVerdicts = nil
	x.verdictAcct.ReleaseAll()
}

const (
	settledEqCode uint8 = settledAll + 1
	settledNeCode uint8 = settledAll + 2
)

// extVerdictKey identifies a cached unsorted Parquet dictionary verdict for
// one compiled predicate and one stable row-group column chunk dictionary ID.
type extVerdictKey struct {
	p           *pred
	chunkDictID uint64
}

// extVerdict caches the evaluated predicate result over an unsorted Parquet
// RLE_DICTIONARY (insertion-ordered entries) across all data pages and batches
// of a row group.
type extVerdict struct {
	mode uint8  // settledNone, settledAll, settledMixed, settledEqCode, settledNeCode
	code uint32 // matching/excluded code for settledEqCode / settledNeCode
	lut  []uint8
}

func (w *worker) lookupExtVerdict(key extVerdictKey) *extVerdict {
	if key.chunkDictID == 0 {
		return nil
	}
	if w.ext != nil {
		if ev := w.ext.verdicts[key]; ev != nil {
			return ev
		}
	}
	x := w.x
	x.verdictMu.Lock()
	ev := x.extVerdicts[key]
	x.verdictMu.Unlock()
	if ev != nil {
		if w.ext == nil {
			w.ext = &extWorkerState{}
		}
		if w.ext.verdicts == nil {
			w.ext.verdicts = make(map[extVerdictKey]*extVerdict, 8)
		}
		w.ext.verdicts[key] = ev
	}

	return ev
}

func (w *worker) storeExtVerdict(key extVerdictKey, ev *extVerdict) *extVerdict {
	if key.chunkDictID == 0 {
		return ev
	}
	x := w.x
	x.verdictMu.Lock()
	if x.extVerdicts == nil {
		x.extVerdicts = make(map[extVerdictKey]*extVerdict, 8)
	}
	if existing := x.extVerdicts[key]; existing != nil {
		x.verdictMu.Unlock()
		if ev.lut != nil {
			lutBytes.Put(ev.lut)
		}
		if w.ext == nil {
			w.ext = &extWorkerState{}
		}
		if w.ext.verdicts == nil {
			w.ext.verdicts = make(map[extVerdictKey]*extVerdict, 8)
		}
		w.ext.verdicts[key] = existing

		return existing
	}
	x.extVerdicts[key] = ev
	x.verdictMu.Unlock()
	if w.ext == nil {
		w.ext = &extWorkerState{}
	}
	if w.ext.verdicts == nil {
		w.ext.verdicts = make(map[extVerdictKey]*extVerdict, 8)
	}
	w.ext.verdicts[key] = ev

	return ev
}

// extVerdictForEq computes or retrieves the cached verdict for p (predStrEq)
// against an unsorted Parquet dictionary c.
func (w *worker) extVerdictForEq(p *pred, c *vec.Column, chunkID uint64) *extVerdict {
	key := extVerdictKey{p: p, chunkDictID: chunkID}
	if ev := w.lookupExtVerdict(key); ev != nil {
		return ev
	}
	want := p.lit.Bytes
	n := c.DictLen()
	ev := &extVerdict{mode: settledNone}
	for code := 0; code < n; code++ {
		if bytes.Equal(c.DictValue(code), want) {
			if n == 1 {
				ev.mode = settledAll
			} else {
				ev.mode = settledEqCode
				ev.code = uint32(code)
			}

			break
		}
	}

	return w.storeExtVerdict(key, ev)
}

// extVerdictFor computes or retrieves the cached verdict LUT for p (predStr:
// !=, <, <=, >, >=, IN, InSet, LIKE/regex) against an unsorted Parquet
// dictionary c.
func (w *worker) extVerdictFor(p *pred, c *vec.Column, chunkID uint64) *extVerdict {
	key := extVerdictKey{p: p, chunkDictID: chunkID}
	if ev := w.lookupExtVerdict(key); ev != nil {
		return ev
	}
	n := c.DictLen()
	if n == 0 {
		return w.storeExtVerdict(key, &extVerdict{mode: settledNone})
	}
	if p.op == OpNe && p.lit.Kind == vec.KindString {
		want := p.lit.Bytes
		ev := &extVerdict{mode: settledAll}
		for code := 0; code < n; code++ {
			if bytes.Equal(c.DictValue(code), want) {
				if n == 1 {
					ev.mode = settledNone
				} else {
					ev.mode = settledNeCode
					ev.code = uint32(code)
				}

				break
			}
		}

		return w.storeExtVerdict(key, ev)
	}
	if p.op == OpEq && p.lit.Kind == vec.KindString {
		return w.extVerdictForEq(p, c, chunkID)
	}

	lutLen := max(n, 256)
	lut := lutBytes.Get(lutLen)
	clear(lut)
	matched := 0
	switch p.op {
	case OpMatch:
		w.idx = p.pat.AppendMatches(w.idx[:0], c.Offsets[:n+1], c.Data)
		for _, code := range w.idx {
			lut[code] = lutPass
		}
		matched = len(w.idx)
	case OpInSet:
		vs, neg := p.vset, p.not
		for code := 0; code < n; code++ {
			if vs.ContainsBytes(c.DictValue(code)) != neg {
				lut[code] = lutPass
				matched++
			}
		}
	default:
		for code := 0; code < n; code++ {
			if p.test(c.DictValue(code)) {
				lut[code] = lutPass
				matched++
			}
		}
	}
	var ev *extVerdict
	switch {
	case matched == 0:
		lutBytes.Put(lut)
		ev = &extVerdict{mode: settledNone}
	case matched == n:
		lutBytes.Put(lut)
		ev = &extVerdict{mode: settledAll}
	default:
		ev = &extVerdict{mode: settledMixed, lut: lut}
	}

	return w.storeExtVerdict(key, ev)
}

// evalUnsortedDictEq evaluates predStrEq against an unsorted Parquet dictionary
// using the cached code verdict and SIMD MaskEq8/16.
func (w *worker) evalUnsortedDictEq(p *pred, c *vec.Column, depth int) verdict {
	ev := w.extVerdictForEq(p, c, w.ext.batch.chunkDictID(p.path))

	return w.applyExtVerdict(ev, c, depth)
}

// evalUnsortedDict evaluates predStr against an unsorted Parquet dictionary
// using a cached 1-byte-per-code verdict LUT and SIMD MaskLookup8/16.
func (w *worker) evalUnsortedDict(p *pred, c *vec.Column, depth int) verdict {
	ev := w.extVerdictFor(p, c, w.ext.batch.chunkDictID(p.path))

	return w.applyExtVerdict(ev, c, depth)
}

func (w *worker) applyExtVerdict(ev *extVerdict, c *vec.Column, depth int) verdict {
	switch ev.mode {
	case settledNone:
		return none
	case settledAll:
		return w.present(c, depth)
	case settledEqCode:
		m := w.mask(depth)
		if len(c.Codes8) != 0 {
			vec.MaskEq8(m, c.Codes8, uint8(ev.code))
		} else {
			vec.MaskEq16(m, c.Codes16, uint16(ev.code))
		}
		// Rows without a value are decoded as code 0.
		if c.Valid != nil && ev.code == 0 {
			vec.MaskAndBitmap(m, c.Valid)
		}

		return some
	case settledNeCode:
		m := w.mask(depth)
		if len(c.Codes8) != 0 {
			vec.MaskNe8(m, c.Codes8, uint8(ev.code))
		} else {
			vec.MaskNe16(m, c.Codes16, uint16(ev.code))
		}
		if c.Valid != nil && ev.code != 0 {
			vec.MaskAndBitmap(m, c.Valid)
		}

		return some
	default:
		m := w.mask(depth)
		lut := ev.lut
		if len(c.Codes8) != 0 {
			tbl := lut
			if c.DictLen() <= 64 {
				tbl = lut[:c.DictLen()]
			}
			vec.MaskLookup8(m, c.Codes8, tbl)
		} else {
			vec.MaskLookup16(m, c.Codes16, lut)
		}
		if c.Valid != nil && lut[0] != 0 {
			vec.MaskAndBitmap(m, c.Valid)
		}

		return some
	}
}
