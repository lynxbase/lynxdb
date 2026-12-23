package part

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

const (
	// maxSearchNumber is the largest 18-digit integer that Pattern.Number
	// accepts for free-text digit word searches.
	maxSearchNumber = 999_999_999_999_999_999
	// maxFloatSearchNumber is float64(maxSearchNumber) rounded to float64,
	// the largest math.Trunc(math.Abs(f)) that can match an 18-digit query.
	maxFloatSearchNumber = 1_000_000_000_000_000_000
	// maxNumFilterTokens caps distinct numeric hashes per block; columns
	// that would exceed the cap fall back to per-block [lo, hi] intervals.
	maxNumFilterTokens = 32768
	// denseRangeMin is the smallest distinct count for which a column covering
	// at least half of [lo, hi] uses a fallback interval instead of the filter.
	denseRangeMin = 256
	// maxNumRanges bounds the sorted disjoint fallback intervals stored per
	// block in the part footer.
	maxNumRanges = 4
)

func absInt64(v int64) uint64 {
	if v < 0 {
		return ^uint64(v) + 1
	}

	return uint64(v)
}

// intAbsSpan returns the clamped [lo, hi] range of |v| <= maxSearchNumber for
// an integer column whose values lie in [minI, maxI], or ok=false if no value
// can match a free-text digit search.
func intAbsSpan(minI, maxI int64) (lo, hi uint64, ok bool) {
	switch {
	case minI >= 0:
		lo, hi = uint64(minI), uint64(maxI)
	case maxI <= 0:
		lo, hi = absInt64(maxI), absInt64(minI)
	default:
		lo, hi = 0, max(absInt64(minI), uint64(maxI))
	}
	if lo > maxSearchNumber {
		return 0, 0, false
	}

	return lo, min(hi, maxSearchNumber), true
}

// floatAbsSpan returns a conservative [lo, hi] range of trunc(|v|) <=
// maxFloatSearchNumber for a float column whose non-NaN values lie in
// [minF, maxF], or ok=false if no finite value can match a digit search.
func floatAbsSpan(minF, maxF float64) (lo, hi uint64, ok bool) {
	if minF > maxF || math.IsNaN(minF) || math.IsNaN(maxF) {
		return 0, 0, false
	}
	if math.IsInf(minF, 1) || math.IsInf(maxF, -1) {
		return 0, 0, false
	}
	if math.IsInf(minF, 0) || math.IsInf(maxF, 0) {
		switch {
		case minF >= 0:
			if minF > maxFloatSearchNumber {
				return 0, 0, false
			}

			return uint64(math.Trunc(minF)), maxFloatSearchNumber, true
		case maxF <= 0:
			if -maxF > maxFloatSearchNumber {
				return 0, 0, false
			}

			return uint64(math.Trunc(-maxF)), maxFloatSearchNumber, true
		default:
			return 0, maxFloatSearchNumber, true
		}
	}
	var minA, maxA float64
	switch {
	case minF >= 0:
		minA, maxA = minF, maxF
	case maxF <= 0:
		minA, maxA = -maxF, -minF
	default:
		minA, maxA = 0, max(-minF, maxF)
	}
	if minA > maxFloatSearchNumber {
		return 0, 0, false
	}
	lo = uint64(math.Trunc(minA))
	hi = maxFloatSearchNumber
	if maxA < maxFloatSearchNumber {
		hi = uint64(math.Trunc(maxA))
	}

	return lo, hi, true
}

// indexInts records the numeric values of an integer column in the block's
// numeric filter or fallback intervals for free-text digit search pruning.
func (w *Writer) indexInts(ent *dirEntry, vals []int64) {
	if w.opts.NoTokenFilter || w.dry || w.noWords[ent.pathID] || len(vals) == 0 {
		return
	}
	lo, hi, ok := intAbsSpan(ent.minI, ent.maxI)
	if !ok {
		return
	}
	// Monotonic timestamps are pruned accurately by a short interval without
	// spending filter space or hashing CPU.
	if ent.enc == encTime || (ent.pathID == 0 && len(vals) >= 64 && (lo >= 1_000_000_000 || hi-lo <= 4*uint64(len(vals)))) {
		w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

		return
	}
	if ent.enc == encConst {
		if len(w.numTokens.Keys()) < maxNumFilterTokens {
			w.numTokens.AddOne(tokenfilter.NumberHash(lo))
		} else {
			w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})
		}

		return
	}
	budget := maxNumFilterTokens - len(w.numTokens.Keys())
	if budget <= 0 {
		w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

		return
	}
	w.colNums.Reset()
	for _, v := range vals {
		a := absInt64(v)
		if a > maxSearchNumber {
			continue
		}
		w.colNums.AddOne(tokenfilter.NumberHash(a))
		if len(w.colNums.Keys()) > budget {
			w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

			return
		}
	}
	keys := w.colNums.Keys()
	if len(keys) >= denseRangeMin && hi-lo < 2*uint64(len(keys)) {
		w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

		return
	}
	w.numTokens.Add(keys)
}

// indexFloats records the truncated absolute values of a float column in the
// block's numeric filter or fallback intervals for free-text digit search pruning.
func (w *Writer) indexFloats(ent *dirEntry, vals []float64) {
	if w.opts.NoTokenFilter || w.dry || w.noWords[ent.pathID] || len(vals) == 0 {
		return
	}
	lo, hi, ok := floatAbsSpan(ent.minF, ent.maxF)
	if !ok {
		return
	}
	if ent.enc == encConst {
		if len(w.numTokens.Keys()) < maxNumFilterTokens {
			w.numTokens.AddOne(tokenfilter.NumberHash(lo))
		} else {
			w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})
		}

		return
	}
	budget := maxNumFilterTokens - len(w.numTokens.Keys())
	if budget <= 0 {
		w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

		return
	}
	w.colNums.Reset()
	for _, v := range vals {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		a := math.Abs(v)
		if a > maxFloatSearchNumber {
			continue
		}
		w.colNums.AddOne(tokenfilter.NumberHash(uint64(math.Trunc(a))))
		if len(w.colNums.Keys()) > budget {
			w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

			return
		}
	}
	keys := w.colNums.Keys()
	if len(keys) >= denseRangeMin && hi-lo < 2*uint64(len(keys)) {
		w.blockNumRanges = append(w.blockNumRanges, [2]uint64{lo, hi})

		return
	}
	w.numTokens.Add(keys)
}

// mergeNumRanges sorts, coalesces overlapping or adjacent ranges, and merges
// the closest pair until at most maxNumRanges disjoint ranges remain.
func mergeNumRanges(ranges [][2]uint64) [][2]uint64 {
	if len(ranges) <= 1 {
		return ranges
	}
	slices.SortFunc(ranges, func(a, b [2]uint64) int {
		return cmp.Or(cmp.Compare(a[0], b[0]), cmp.Compare(a[1], b[1]))
	})
	out := ranges[:1]
	for _, r := range ranges[1:] {
		last := &out[len(out)-1]
		if last[1] == math.MaxUint64 || r[0] <= last[1]+1 {
			if r[1] > last[1] {
				last[1] = r[1]
			}
		} else {
			out = append(out, r)
		}
	}
	for len(out) > maxNumRanges {
		best, bestGap := 0, out[1][0]-out[0][1]
		for i := 1; i+1 < len(out); i++ {
			if gap := out[i+1][0] - out[i][1]; gap < bestGap {
				best, bestGap = i, gap
			}
		}
		out[best][1] = out[best+1][1]
		out = slices.Delete(out, best+1, best+2)
	}

	return out
}

// appendNumRanges delta-varint encodes one block's merged fallback ranges into
// w.numRanges.
func (w *Writer) appendNumRanges(ranges [][2]uint64) {
	w.numRanges = encodeNumRanges(w.numRanges, ranges)
}

func encodeNumRanges(dst []byte, ranges [][2]uint64) []byte {
	dst = append(dst, byte(len(ranges)))
	prev := uint64(0)
	for _, r := range ranges {
		dst = binary.AppendUvarint(dst, r[0]-prev)
		dst = binary.AppendUvarint(dst, r[1]-r[0])
		prev = r[1] + 1
	}

	return dst
}

func decodeNumRanges(src []byte, dst [][2]uint64) ([][2]uint64, []byte, error) {
	if len(src) == 0 {
		return dst, nil, ErrCorrupt
	}
	cnt := int(src[0])
	if cnt > maxNumRanges {
		return dst, nil, ErrCorrupt
	}
	r := reader{buf: src[1:]}
	start := len(dst)
	prev := uint64(0)
	for range cnt {
		gap, span := r.uvarint(), r.uvarint()
		if r.bad || gap > maxFloatSearchNumber || prev > maxFloatSearchNumber-gap {
			return dst[:start], nil, ErrCorrupt
		}
		lo := prev + gap
		if span > maxFloatSearchNumber-lo {
			return dst[:start], nil, ErrCorrupt
		}
		hi := lo + span
		dst = append(dst, [2]uint64{lo, hi})
		prev = hi + 1
	}

	return dst, r.buf, nil
}

func mayContainNumRangeAbs(ranges [][2]uint64, u, nf uint64) bool {
	for _, r := range ranges {
		if (u >= r[0] && u <= r[1]) || (nf != u && nf >= r[0] && nf <= r[1]) {
			return true
		}
	}

	return false
}

// readNumRanges reads per-block fallback numeric ranges from SEC_NUM_RANGES.
func (p *Part) readNumRanges(r *reader, nBlocks int) bool {
	p.numRangeAt = make([]uint32, nBlocks+1)
	buf := r.buf
	for i := 0; i < nBlocks; i++ {
		p.numRangeAt[i] = uint32(len(p.numRanges))
		var err error
		p.numRanges, buf, err = decodeNumRanges(buf, p.numRanges)
		if err != nil {
			r.bad = true

			return false
		}
	}
	p.numRangeAt[nBlocks] = uint32(len(p.numRanges))
	r.buf = buf

	return !r.bad && len(buf) == 0
}

func (p *Part) blockNumRanges(i int) [][2]uint64 {
	if len(p.numRangeAt) == 0 {
		return nil
	}

	return p.numRanges[p.numRangeAt[i]:p.numRangeAt[i+1]]
}

// numberFilter returns the index of the block's numeric filter (noPath,
// vec.KindInt) among filters [first, end), or -1 if the block has none.
func (p *Part) numberFilter(first, end int) int {
	for ; first < end; first++ {
		e := p.filters[first*filterEntrySize:]
		if binary.LittleEndian.Uint32(e) == noPath && vec.Kind(e[4]) == vec.KindInt {
			return first
		}
	}

	return -1
}

// MayContainNumber reports whether any non-NoWords integer or float column of
// block i may hold +-n or a float whose truncated absolute value equals
// float64(n). It returns true for parts without numeric pruning data.
func (p *Part) MayContainNumber(i int, n int64) (bool, error) {
	if len(p.groups) == 0 {
		return true, nil
	}
	u := absInt64(n)
	if u > maxSearchNumber {
		return false, nil
	}
	nf := uint64(float64(u))
	if mayContainNumRangeAbs(p.blockNumRanges(i), u, nf) {
		return true, nil
	}
	g, first, end := p.blockFilters(i)
	f := p.numberFilter(first, end)
	if f < 0 {
		return false, nil
	}
	var hashes [2]uint64
	hashes[0] = tokenfilter.NumberHash(u)
	k := 1
	if nf != u {
		hashes[1] = tokenfilter.NumberHash(nf)
		k = 2
	}
	if p.readAhead != nil {
		p.aheadColumn(p.groupOf(i), noPath, vec.KindInt, hashes[0])
	}

	return p.holdsAny(g, f, hashes[:k])
}

// MayContainNumber reports whether any non-NoWords integer or float column of
// the block may hold +-n or a float whose truncated absolute value equals
// float64(n).
func (b *Block) MayContainNumber(n int64) (bool, error) {
	if b.part.blocks != nil {
		return b.part.MayContainNumber(b.index, n)
	}
	fc := FilterCursor{p: b.part, ctx: b.context(), groupIdx: -1}
	defer fc.Close()

	return fc.MayContainNumber(b.index, n)
}
