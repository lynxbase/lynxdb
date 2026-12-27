package exec

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"

	"github.com/cespare/xxhash/v2"

	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// stateOp says what the bytes of one state of a group hold.
type stateOp uint8

const (
	// stateMinBytes and stateMaxBytes hold the least and the greatest
	// string after a tag byte, so that an empty string is not no state.
	stateMinBytes stateOp = iota + 1
	stateMaxBytes
	// stateHLL holds the hashes of the distinct values or a sketch of them,
	// as hll.go lays them out.
	stateHLL
	// stateSketchPos and stateSketchNeg hold the stores of a percentile
	// sketch for the positive and the negative numbers, as ddsketch.go lays
	// them out.
	stateSketchPos
	stateSketchNeg
	// stateList holds up to limit non-null values ordered by ascending
	// snapshot location (loc) for List and Take aggregates.
	stateList
)

// stateSpec is one state of variable size per group. The group's row of
// words holds its stateRef at word; the bytes live in the stateHeap of
// whoever owns the row, and travel in spill records after the words.
type stateSpec struct {
	op    stateOp
	word  int
	arg   int
	limit int
}

// state adds a state of op fed by argument arg, or returns the one there is.
func (ap *aggPlan) state(op stateOp, arg int) int {
	for i, s := range ap.states {
		if s.op == op && s.arg == arg {
			return i
		}
	}
	ap.words = append(ap.words, wordSpec{op: wordState, arg: -1})
	ap.states = append(ap.states, stateSpec{op: op, word: len(ap.words) - 1, arg: arg})
	ap.args[arg].states = append(ap.args[arg].states, len(ap.states)-1)
	switch op {
	case stateMinBytes, stateMaxBytes:
		ap.args[arg].stateKinds |= kindBit(vec.KindString)
	case stateHLL, stateList:
		ap.args[arg].stateKinds |= allKinds
	case stateSketchPos, stateSketchNeg:
		ap.args[arg].stateKinds |= numericKinds
	}

	return len(ap.states) - 1
}

// listState adds or widens the stateList state for argument arg so it retains
// at least limit values per group.
func (ap *aggPlan) listState(arg, limit int) int {
	i := ap.state(stateList, arg)
	if limit > ap.states[i].limit {
		ap.states[i].limit = limit
	}

	return i
}

// stateSource reads the states of a group that is merged into another: from
// the heap they live in, or in turn from the tail of a spill record.
type stateSource struct {
	heap  *stateHeap
	words []int64
	tail  []byte
}

func (s *stateSource) next(word int) []byte {
	if s.heap != nil {
		return s.heap.get(stateRef(s.words[word]))
	}
	n, used := binary.Uvarint(s.tail)
	b := s.tail[used : used+int(n)]
	s.tail = s.tail[used+int(n):]

	return b
}

// appendStates appends the states of a group as a spill record carries them:
// each preceded by its length, then the length of them all in four bytes.
func (ap *aggPlan) appendStates(dst []byte, h *stateHeap, words []int64) []byte {
	start := len(dst)
	for i := range ap.states {
		b := h.get(stateRef(words[ap.states[i].word]))
		dst = append(binary.AppendUvarint(dst, uint64(len(b))), b...)
	}

	return binary.LittleEndian.AppendUint32(dst, uint32(len(dst)-start))
}

// releaseStates gives up the states of a group.
func (ap *aggPlan) releaseStates(h *stateHeap, words []int64) {
	for i := range ap.states {
		w := ap.states[i].word
		h.release(stateRef(words[w]))
		words[w] = 0
	}
}

// adoptStates makes dst, whose words were copied from the group of src, the
// owner of copies of that group's states in h.
func (ap *aggPlan) adoptStates(h *stateHeap, dst []int64, src *stateSource) {
	for i := range ap.states {
		dst[ap.states[i].word] = 0
	}
	ap.mergeStates(h, dst, src)
}

// mergeStates folds the states of the group of src into those of dst, which
// live in h.
func (ap *aggPlan) mergeStates(h *stateHeap, dst []int64, src *stateSource) {
	for i := range ap.states {
		st := &ap.states[i]
		b := src.next(st.word)
		if len(b) == 0 {
			continue
		}
		if st.op == stateSketchPos || st.op == stateSketchNeg {
			ap.args[st.arg].sketch.merge(h, dst, b, st.op == stateSketchPos)

			continue
		}
		ref := stateRef(dst[st.word])
		cur := h.get(ref)
		if len(cur) == 0 {
			dst[st.word] = int64(h.set(ref, b))

			continue
		}
		switch st.op {
		case stateMinBytes, stateMaxBytes:
			if c := bytes.Compare(b[1:], cur[1:]); c != 0 && (c > 0) == (st.op == stateMaxBytes) {
				dst[st.word] = int64(h.set(ref, b))
			}
		case stateHLL:
			dst[st.word] = int64(hllMerge(h, ref, b))
		case stateList:
			dst[st.word] = int64(listMerge(h, ref, st.limit, b))
		}
	}
}

func columnBytes(c *vec.Column, r int) []byte {
	switch c.Layout {
	case vec.Flat:
		return c.Data[c.Offsets[r]:c.Offsets[r+1]]
	case vec.Dict:
		return c.DictValue(c.Code(r))
	}

	return c.DictValue(0)
}

// feedStrings offers the strings of c in the n rows listed in rows, or the
// first n rows when it is nil, to the extremes of an argument; a string
// that holds a number is a number to them.
func (a *aggWorker) feedStrings(arg *aggArg, t *target, c *vec.Column, gid, rows []uint32, n int, nonNumeric bool) {
	if n == 0 {
		return
	}
	checkNum := !nonNumeric && arg.numbers
	for _, i := range arg.states {
		st := &a.plan.states[i]
		if st.op != stateMinBytes && st.op != stateMaxBytes {
			continue
		}
		greatest := st.op == stateMaxBytes
		stride := a.stride
		stateWord := st.word
		words := t.words
		heap := &a.heap
		hasGID := t.gid != nil
		oneG := t.one

		offer := func(g int, v []byte, lastG *int, last *[]byte) {
			word := &words[g*stride+stateWord]
			if g != *lastG {
				ref := stateRef(*word)
				if ref == 0 {
					*lastG, *last = -1, nil
				} else {
					ch := heap.chunks[int(ref>>32&0xffffff)-1]
					off := int(uint32(ref))
					ln := int(binary.LittleEndian.Uint32(ch[off:]))
					*lastG = g
					*last = ch[off+heapHeader+1 : off+heapHeader+ln]
				}
			}
			if *lastG == g {
				cur := *last
				if len(v) > 0 && len(cur) > 0 && v[0] != cur[0] {
					if (v[0] > cur[0]) != greatest {
						return
					}
				} else if cmp := bytes.Compare(v, cur); cmp == 0 || (cmp > 0) != greatest {
					return
				}
			}
			ref, stored := heap.setTagged(stateRef(*word), tagString, v)
			*word = int64(ref)
			*lastG, *last = g, stored
		}

		lastG := -1
		var last []byte
		switch c.Layout {
		case vec.Const:
			v := c.DictValue(0)
			if checkNum {
				if _, number := numberText(v); number {
					continue
				}
			}
			if !hasGID {
				offer(oneG, v, &lastG, &last)

				continue
			}
			for j := 0; j < n; j++ {
				g := int(gid[j])
				if g == lastG {
					continue
				}
				offer(g, v, &lastG, &last)
			}
		case vec.Flat:
			data, offs := c.Data, c.Offsets
			for j := 0; j < n; j++ {
				g, r := oneG, j
				if hasGID {
					g = int(gid[j])
				}
				if rows != nil {
					r = int(rows[j])
				}
				v := data[offs[r]:offs[r+1]]
				if checkNum {
					if _, number := numberText(v); number {
						continue
					}
				}
				offer(g, v, &lastG, &last)
			}
		case vec.Dict:
			data, offs := c.Data, c.Offsets
			if len(c.Codes16) != 0 {
				codes := c.Codes16
				for j := 0; j < n; j++ {
					g, r := oneG, j
					if hasGID {
						g = int(gid[j])
					}
					if rows != nil {
						r = int(rows[j])
					}
					cd := int(codes[r])
					v := data[offs[cd]:offs[cd+1]]
					if checkNum {
						if _, number := numberText(v); number {
							continue
						}
					}
					offer(g, v, &lastG, &last)
				}
			} else {
				codes := c.Codes8
				for j := 0; j < n; j++ {
					g, r := oneG, j
					if hasGID {
						g = int(gid[j])
					}
					if rows != nil {
						r = int(rows[j])
					}
					cd := int(codes[r])
					v := data[offs[cd]:offs[cd+1]]
					if checkNum {
						if _, number := numberText(v); number {
							continue
						}
					}
					offer(g, v, &lastG, &last)
				}
			}
		}
	}
}

// The hashes that an approximate distinct count gives values; kinds are
// told apart as in an exact one.
func hashInt(v int64) uint64 { return vec.Mix64(uint64(v) ^ kindSeeds[vec.KindInt]) }

func hashFloat(v float64) uint64 {
	if i, ok := whole(v); ok {
		return hashInt(i)
	}

	return vec.Mix64(math.Float64bits(v) ^ kindSeeds[vec.KindFloat])
}

func hashBool(v bool) uint64 { return vec.Mix64(uint64(btoi(v)) ^ kindSeeds[vec.KindBool]) }

// The hash of a string is not that of the tables of groups: the estimate of
// a count depends on it.
func hashBytes(kind vec.Kind, v []byte) uint64 { return xxhash.Sum64(v) ^ kindSeeds[kind] }

// feedHashes adds the values of one kind in the n rows listed in rows, or
// the first n rows when it is nil, to the distinct-count states of an
// argument: the integers or floats given, or else the values of c.
func (a *aggWorker) feedHashes(arg *aggArg, t *target, kind vec.Kind, c *vec.Column, ints []int64, floats []float64, gid, rows []uint32, n int) {
	if a.counted >= 0 && arg == &a.plan.args[a.counted] {
		return
	}
	for _, i := range arg.states {
		st := &a.plan.states[i]
		if st.op != stateHLL {
			continue
		}
		// A dictionary is hashed once per entry.
		var entries []uint64
		if ints == nil && floats == nil && kind != vec.KindBool && c.Layout == vec.Dict {
			a.s.hashes = sized(a.s.hashes, c.DictLen())
			entries = a.s.hashes
			for e := range entries {
				entries[e] = hashBytes(kind, c.DictValue(e))
			}
		}
		lastG, last := -1, uint64(0)
		for j := 0; j < n; j++ {
			g, r := t.one, j
			if t.gid != nil {
				g = int(gid[j])
			}
			if rows != nil {
				r = int(rows[j])
			}
			var hash uint64
			switch {
			case ints != nil:
				hash = hashInt(ints[r])
			case floats != nil:
				hash = hashFloat(floats[r])
			case entries != nil:
				hash = entries[c.Code(r)]
			case kind == vec.KindBool:
				hash = hashBool(c.Bool(r))
			default:
				hash = hashBytes(kind, columnBytes(c, r))
			}
			if g == lastG && hash == last {
				continue
			}
			lastG, last = g, hash
			word := &t.words[g*a.stride+st.word]
			*word = int64(hllAdd(&a.heap, stateRef(*word), hash))
		}
	}
}

// sketch gives argument arg a percentile sketch: a word that counts its
// zeros and the states of two stores.
func (ap *aggPlan) sketch(arg int) {
	a := &ap.args[arg]
	if a.sketched {
		return
	}
	// The word is fed with the stores, not with the argument's other words.
	ap.words = append(ap.words, wordSpec{op: wordZeros, arg: -1})
	a.sketch.zeros = len(ap.words) - 1
	a.sketch.pos, a.sketch.neg = ap.states[ap.state(stateSketchPos, arg)].word, ap.states[ap.state(stateSketchNeg, arg)].word
	a.sketched = true
}

// intRange carries optional block-level integer bounds from a column directory
// entry so sketch batching can choose a histogram without scanning first.
type intRange struct {
	lo, hi int64
	known  bool
}

const (
	// sketchHistMin is the minimum row count where clearing and flushing a 4 KB
	// stack histogram pays off over run-coalesced sketch insertions.
	sketchHistMin = 64
	// sketchGroupHistMax bounds the dense (group x value) stack histogram size.
	sketchGroupHistMax = 1024
)

func addIntSketch(h *stateHeap, sk sketchWords, words []int64, v int64, count uint64) {
	switch {
	case v == 0:
		words[sk.zeros] += int64(count)
	case uint64(v-1) < 255:
		sk.addSmallInt(h, words, int(v), count)
	default:
		sk.add(h, words, float64(v), count)
	}
}

func addFloatSketch(h *stateHeap, sk sketchWords, words []int64, x float64, count uint64) {
	if x == 0 {
		words[sk.zeros] += int64(count)
	} else {
		sk.add(h, words, x, count)
	}
}

// feedSketchInts adds n integers (vals[rows[j]], or vals[j] when rows is nil)
// to the percentile sketch of arg, batching small-domain histograms and
// consecutive equal runs.
func (a *aggWorker) feedSketchInts(arg *aggArg, t *target, vals []int64, gid, rows []uint32, n int, rng intRange) {
	if n == 0 {
		return
	}
	sk := arg.sketch
	if t.gid == nil {
		words := t.words[t.one*a.stride : (t.one+1)*a.stride]
		if n >= sketchHistMin {
			switch {
			case rng.known && rng.lo >= 0 && rng.hi < 256:
				a.feedSketchSmallIntsKnown(sk, words, vals, rows, n, int(rng.lo), int(rng.hi))

				return
			case rng.known && uint64(rng.hi)-uint64(rng.lo) < 256:
				a.feedSketchShiftedInts(sk, words, vals, rows, n, rng.lo, int(uint64(rng.hi)-uint64(rng.lo)))

				return
			case !rng.known:
				var mask int64
				if rows == nil {
					mask = vals[0] | vals[1] | vals[2] | vals[3]
				} else {
					mask = vals[rows[0]] | vals[rows[1]] | vals[rows[2]] | vals[rows[3]]
				}
				if uint64(mask) < 256 {
					a.feedSketchSmallIntsChecked(sk, words, vals, rows, n)

					return
				}
			}
		}
		a.feedSketchIntsRuns(sk, words, vals, rows, n)

		return
	}
	if rng.known && n >= sketchHistMin && uint64(rng.hi)-uint64(rng.lo) < 256 {
		span := int(uint64(rng.hi)-uint64(rng.lo)) + 1
		shift := bits.Len(uint(span - 1))
		numGroups := len(t.words) / a.stride
		if numGroups > 0 && numGroups<<shift <= sketchGroupHistMax {
			a.feedSketchGroupedSmallInts(sk, t, vals, gid, rows, n, rng.lo, span, shift, numGroups)

			return
		}
	}
	stride := a.stride
	if rows == nil {
		vs := vals[:n]
		gids := gid[:n]
		runG, runVal, runCount := gids[0], vs[0], uint64(1)
		for j := 1; j < len(vs); j++ {
			g, v := gids[j], vs[j]
			if g == runG && v == runVal {
				runCount++

				continue
			}
			words := t.words[int(runG)*stride : (int(runG)+1)*stride]
			addIntSketch(&a.heap, sk, words, runVal, runCount)
			runG, runVal, runCount = g, v, 1
		}
		words := t.words[int(runG)*stride : (int(runG)+1)*stride]
		addIntSketch(&a.heap, sk, words, runVal, runCount)

		return
	}
	rs := rows[:n]
	gids := gid[:n]
	runG, runVal, runCount := gids[0], vals[rs[0]], uint64(1)
	for j := 1; j < len(rs); j++ {
		g, v := gids[j], vals[rs[j]]
		if g == runG && v == runVal {
			runCount++

			continue
		}
		words := t.words[int(runG)*stride : (int(runG)+1)*stride]
		addIntSketch(&a.heap, sk, words, runVal, runCount)
		runG, runVal, runCount = g, v, 1
	}
	words := t.words[int(runG)*stride : (int(runG)+1)*stride]
	addIntSketch(&a.heap, sk, words, runVal, runCount)
}

func (a *aggWorker) feedSketchSmallIntsKnown(sk sketchWords, words []int64, vals []int64, rows []uint32, n, lo, hi int) {
	// Four independent histograms break store-to-load forwarding stalls on repeated values.
	var h [4][256]uint32
	h0, h1, h2, h3 := &h[0], &h[1], &h[2], &h[3]
	if rows == nil {
		vs := vals[:n]
		j := 0
		for ; j < len(vs)-3; j += 4 {
			v0, v1, v2, v3 := vs[j], vs[j+1], vs[j+2], vs[j+3]
			h0[uint8(v0)]++
			h1[uint8(v1)]++
			h2[uint8(v2)]++
			h3[uint8(v3)]++
		}
		for ; j < len(vs); j++ {
			h0[uint8(vs[j])]++
		}
	} else {
		rs := rows[:n]
		j := 0
		for ; j < len(rs)-3; j += 4 {
			r0, r1, r2, r3 := rs[j], rs[j+1], rs[j+2], rs[j+3]
			h0[uint8(vals[r0])]++
			h1[uint8(vals[r1])]++
			h2[uint8(vals[r2])]++
			h3[uint8(vals[r3])]++
		}
		for ; j < len(rs); j++ {
			h0[uint8(vals[rs[j]])]++
		}
	}
	if lo == 0 {
		if c := uint64(h0[0]) + uint64(h1[0]) + uint64(h2[0]) + uint64(h3[0]); c != 0 {
			words[sk.zeros] += int64(c)
		}
		lo = 1
	}
	var cache ddPosCache
	cache.load(&a.heap, words, sk)
	for v := lo; v <= hi; v++ {
		if c := uint64(h0[v]) + uint64(h1[v]) + uint64(h2[v]) + uint64(h3[v]); c != 0 {
			cache.addPosKey(&a.heap, words, sk, float64(v), ddSmallIntKey[v], c)
		}
	}
}

func (a *aggWorker) feedSketchShiftedInts(sk sketchWords, words []int64, vals []int64, rows []uint32, n int, base int64, span int) {
	var h [4][256]uint32
	h0, h1, h2, h3 := &h[0], &h[1], &h[2], &h[3]
	if rows == nil {
		vs := vals[:n]
		j := 0
		for ; j < len(vs)-3; j += 4 {
			v0, v1, v2, v3 := vs[j], vs[j+1], vs[j+2], vs[j+3]
			h0[uint8(v0-base)]++
			h1[uint8(v1-base)]++
			h2[uint8(v2-base)]++
			h3[uint8(v3-base)]++
		}
		for ; j < len(vs); j++ {
			h0[uint8(vs[j]-base)]++
		}
	} else {
		rs := rows[:n]
		j := 0
		for ; j < len(rs)-3; j += 4 {
			r0, r1, r2, r3 := rs[j], rs[j+1], rs[j+2], rs[j+3]
			h0[uint8(vals[r0]-base)]++
			h1[uint8(vals[r1]-base)]++
			h2[uint8(vals[r2]-base)]++
			h3[uint8(vals[r3]-base)]++
		}
		for ; j < len(rs); j++ {
			h0[uint8(vals[rs[j]]-base)]++
		}
	}
	for off := 0; off <= span; off++ {
		if c := uint64(h0[off]) + uint64(h1[off]) + uint64(h2[off]) + uint64(h3[off]); c != 0 {
			addIntSketch(&a.heap, sk, words, base+int64(off), c)
		}
	}
}

func (a *aggWorker) feedSketchSmallIntsChecked(sk sketchWords, words []int64, vals []int64, rows []uint32, n int) {
	var h [4][256]uint32
	h0, h1, h2, h3 := &h[0], &h[1], &h[2], &h[3]
	maxOutliers := max(n>>4, 16)
	outliers := 0
	tail := n
	if rows == nil {
		vs := vals[:n]
		j := 0
		for ; j < len(vs)-3; j += 4 {
			v0, v1, v2, v3 := vs[j], vs[j+1], vs[j+2], vs[j+3]
			if uint64(v0|v1|v2|v3) < 256 {
				h0[uint8(v0)]++
				h1[uint8(v1)]++
				h2[uint8(v2)]++
				h3[uint8(v3)]++

				continue
			}
			for _, v := range [4]int64{v0, v1, v2, v3} {
				if uint64(v) < 256 {
					h0[uint8(v)]++
				} else {
					sk.add(&a.heap, words, float64(v), 1)
					outliers++
				}
			}
			if outliers > maxOutliers {
				tail = j + 4

				break
			}
		}
		if tail == n {
			for ; j < len(vs); j++ {
				if v := vs[j]; uint64(v) < 256 {
					h0[uint8(v)]++
				} else {
					sk.add(&a.heap, words, float64(v), 1)
				}
			}
		}
	} else {
		rs := rows[:n]
		j := 0
		for ; j < len(rs)-3; j += 4 {
			r0, r1, r2, r3 := rs[j], rs[j+1], rs[j+2], rs[j+3]
			v0, v1, v2, v3 := vals[r0], vals[r1], vals[r2], vals[r3]
			if uint64(v0|v1|v2|v3) < 256 {
				h0[uint8(v0)]++
				h1[uint8(v1)]++
				h2[uint8(v2)]++
				h3[uint8(v3)]++

				continue
			}
			for _, v := range [4]int64{v0, v1, v2, v3} {
				if uint64(v) < 256 {
					h0[uint8(v)]++
				} else {
					sk.add(&a.heap, words, float64(v), 1)
					outliers++
				}
			}
			if outliers > maxOutliers {
				tail = j + 4

				break
			}
		}
		if tail == n {
			for ; j < len(rs); j++ {
				if v := vals[rs[j]]; uint64(v) < 256 {
					h0[uint8(v)]++
				} else {
					sk.add(&a.heap, words, float64(v), 1)
				}
			}
		}
	}
	if c := uint64(h0[0]) + uint64(h1[0]) + uint64(h2[0]) + uint64(h3[0]); c != 0 {
		words[sk.zeros] += int64(c)
	}
	var cache ddPosCache
	cache.load(&a.heap, words, sk)
	for v := 1; v < 256; v++ {
		if c := uint64(h0[v]) + uint64(h1[v]) + uint64(h2[v]) + uint64(h3[v]); c != 0 {
			cache.addPosKey(&a.heap, words, sk, float64(v), ddSmallIntKey[v], c)
		}
	}
	if tail < n {
		if rows == nil {
			a.feedSketchIntsRuns(sk, words, vals[tail:], nil, n-tail)
		} else {
			a.feedSketchIntsRuns(sk, words, vals, rows[tail:], n-tail)
		}
	}
}

func (a *aggWorker) feedSketchIntsRuns(sk sketchWords, words []int64, vals []int64, rows []uint32, n int) {
	var cache ddPosCache
	cache.load(&a.heap, words, sk)
	if rows == nil {
		vs := vals[:n]
		runVal, runCount := vs[0], uint64(1)
		for _, v := range vs[1:] {
			if v == runVal {
				runCount++

				continue
			}
			switch {
			case runVal > 0:
				x := float64(runVal)
				if uint64(runVal) < 256 {
					cache.addPosKey(&a.heap, words, sk, x, ddSmallIntKey[runVal], runCount)
				} else {
					cache.addPosKey(&a.heap, words, sk, x, ddKey(x), runCount)
				}
			case runVal == 0:
				words[sk.zeros] += int64(runCount)
			default:
				sk.add(&a.heap, words, float64(runVal), runCount)
				cache.load(&a.heap, words, sk)
			}
			runVal, runCount = v, 1
		}
		switch {
		case runVal > 0:
			x := float64(runVal)
			if uint64(runVal) < 256 {
				cache.addPosKey(&a.heap, words, sk, x, ddSmallIntKey[runVal], runCount)
			} else {
				cache.addPosKey(&a.heap, words, sk, x, ddKey(x), runCount)
			}
		case runVal == 0:
			words[sk.zeros] += int64(runCount)
		default:
			sk.add(&a.heap, words, float64(runVal), runCount)
		}

		return
	}
	rs := rows[:n]
	runVal, runCount := vals[rs[0]], uint64(1)
	for _, r := range rs[1:] {
		if v := vals[r]; v == runVal {
			runCount++

			continue
		} else {
			switch {
			case runVal > 0:
				x := float64(runVal)
				if uint64(runVal) < 256 {
					cache.addPosKey(&a.heap, words, sk, x, ddSmallIntKey[runVal], runCount)
				} else {
					cache.addPosKey(&a.heap, words, sk, x, ddKey(x), runCount)
				}
			case runVal == 0:
				words[sk.zeros] += int64(runCount)
			default:
				sk.add(&a.heap, words, float64(runVal), runCount)
				cache.load(&a.heap, words, sk)
			}
			runVal, runCount = v, 1
		}
	}
	switch {
	case runVal > 0:
		x := float64(runVal)
		if uint64(runVal) < 256 {
			cache.addPosKey(&a.heap, words, sk, x, ddSmallIntKey[runVal], runCount)
		} else {
			cache.addPosKey(&a.heap, words, sk, x, ddKey(x), runCount)
		}
	case runVal == 0:
		words[sk.zeros] += int64(runCount)
	default:
		sk.add(&a.heap, words, float64(runVal), runCount)
	}
}

func (a *aggWorker) feedSketchGroupedSmallInts(sk sketchWords, t *target, vals []int64, gid, rows []uint32, n int, base int64, span, shift, numGroups int) {
	var hist [sketchGroupHistMax]uint32
	const mask = sketchGroupHistMax - 1
	if rows == nil {
		vs := vals[:n]
		gids := gid[:n]
		for j := range vs {
			hist[((gids[j]<<uint(shift))|uint32(vs[j]-base))&mask]++
		}
	} else {
		rs := rows[:n]
		gids := gid[:n]
		for j := range rs {
			hist[((gids[j]<<uint(shift))|uint32(vals[rs[j]]-base))&mask]++
		}
	}
	stride := a.stride
	rowStride := 1 << uint(shift)
	for g := 0; g < numGroups; g++ {
		row := hist[g*rowStride : g*rowStride+span]
		words := t.words[g*stride : (g+1)*stride]
		for off, c := range row {
			if c != 0 {
				addIntSketch(&a.heap, sk, words, base+int64(off), uint64(c))
			}
		}
	}
}

// feedSketchFloats adds n floats (vals[rows[j]], or vals[j] when rows is nil)
// to the percentile sketch of arg, coalescing consecutive equal runs.
func (a *aggWorker) feedSketchFloats(arg *aggArg, t *target, vals []float64, gid, rows []uint32, n int) {
	if n == 0 {
		return
	}
	sk := arg.sketch
	if t.gid == nil {
		words := t.words[t.one*a.stride : (t.one+1)*a.stride]
		var cache ddPosCache
		cache.load(&a.heap, words, sk)
		var runVal float64
		var runCount uint64
		if rows == nil {
			for _, x := range vals[:n] {
				if x != x {
					continue
				}
				if runCount != 0 && x == runVal {
					runCount++

					continue
				}
				if runCount != 0 {
					switch {
					case runVal > 0:
						cache.addPosKey(&a.heap, words, sk, runVal, ddKey(runVal), runCount)
					case runVal == 0:
						words[sk.zeros] += int64(runCount)
					default:
						sk.add(&a.heap, words, runVal, runCount)
						cache.load(&a.heap, words, sk)
					}
				}
				runVal, runCount = x, 1
			}
		} else {
			for _, r := range rows[:n] {
				x := vals[r]
				if x != x {
					continue
				}
				if runCount != 0 && x == runVal {
					runCount++

					continue
				}
				if runCount != 0 {
					switch {
					case runVal > 0:
						cache.addPosKey(&a.heap, words, sk, runVal, ddKey(runVal), runCount)
					case runVal == 0:
						words[sk.zeros] += int64(runCount)
					default:
						sk.add(&a.heap, words, runVal, runCount)
						cache.load(&a.heap, words, sk)
					}
				}
				runVal, runCount = x, 1
			}
		}
		if runCount != 0 {
			switch {
			case runVal > 0:
				cache.addPosKey(&a.heap, words, sk, runVal, ddKey(runVal), runCount)
			case runVal == 0:
				words[sk.zeros] += int64(runCount)
			default:
				sk.add(&a.heap, words, runVal, runCount)
			}
		}

		return
	}
	stride := a.stride
	var runG uint32
	var runVal float64
	var runCount uint64
	if rows == nil {
		vs := vals[:n]
		gids := gid[:n]
		for j, x := range vs {
			if x != x {
				continue
			}
			g := gids[j]
			if runCount != 0 && g == runG && x == runVal {
				runCount++

				continue
			}
			if runCount != 0 {
				words := t.words[int(runG)*stride : (int(runG)+1)*stride]
				addFloatSketch(&a.heap, sk, words, runVal, runCount)
			}
			runG, runVal, runCount = g, x, 1
		}
	} else {
		rs := rows[:n]
		gids := gid[:n]
		for j, r := range rs {
			x := vals[r]
			if x != x {
				continue
			}
			g := gids[j]
			if runCount != 0 && g == runG && x == runVal {
				runCount++

				continue
			}
			if runCount != 0 {
				words := t.words[int(runG)*stride : (int(runG)+1)*stride]
				addFloatSketch(&a.heap, sk, words, runVal, runCount)
			}
			runG, runVal, runCount = g, x, 1
		}
	}
	if runCount != 0 {
		words := t.words[int(runG)*stride : (int(runG)+1)*stride]
		addFloatSketch(&a.heap, sk, words, runVal, runCount)
	}
}

// hllWord returns the word of the distinct-count state of argument arg, or
// -1 when it has none.
func (ap *aggPlan) hllWord(arg int) int {
	for _, s := range ap.states {
		if s.op == stateHLL && s.arg == arg {
			return s.word
		}
	}

	return -1
}

// stateList binary layout:
//
//	[0:4]  uint32 count (number of stored entries, <= limit)
//	[4:12] int64  maxLoc (loc of the last entry)
//	[12:]  count entries in ascending loc order, each:
//	       [8B int64 loc][appendExecValue(v)]
const listHeaderSize = 12

// skipListEntry returns the byte offset immediately after the list entry
// starting at at (8-byte loc followed by appendExecValue).
func skipListEntry(b []byte, at int) int {
	at += 8 // loc
	if at >= len(b) {
		return len(b)
	}
	kind := vec.Kind(b[at])
	at++
	switch kind {
	case KindAny, vec.KindNull:
		return at
	case vec.KindBool:
		return at + 1
	case vec.KindInt, vec.KindFloat:
		return at + 8
	case vec.KindString, vec.KindVariant:
		ln, sz := binary.Uvarint(b[at:])
		if sz <= 0 {
			return len(b)
		}

		return at + sz + int(ln)
	default:
		return at
	}
}

func appendListEntry(dst []byte, loc int64, v Value) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, uint64(loc))

	return appendExecValue(dst, v)
}

// listInsert inserts (loc, v) into the stateList at ref while keeping at most
// limit entries with the smallest loc values.
func listInsert(h *stateHeap, ref stateRef, limit int, loc int64, v Value) stateRef {
	if limit <= 0 {
		return ref
	}
	cur := h.get(ref)
	if len(cur) < listHeaderSize {
		var stack [128]byte
		buf := stack[:listHeaderSize]
		binary.LittleEndian.PutUint32(buf[0:4], 1)
		binary.LittleEndian.PutUint64(buf[4:12], uint64(loc))
		buf = appendListEntry(buf, loc, v)

		return h.set(ref, buf)
	}
	cnt := int(binary.LittleEndian.Uint32(cur[0:4]))
	maxLoc := int64(binary.LittleEndian.Uint64(cur[4:12]))
	if cnt >= limit && loc >= maxLoc {
		return ref
	}
	// Fast append path: ascending loc order within a block.
	if cnt < limit && loc > maxLoc {
		var stack [128]byte
		entry := appendListEntry(stack[:0], loc, v)
		oldLen := len(cur)
		newRef, dst := h.resize(ref, oldLen+len(entry))
		binary.LittleEndian.PutUint32(dst[0:4], uint32(cnt+1))
		binary.LittleEndian.PutUint64(dst[4:12], uint64(loc))
		copy(dst[oldLen:], entry)

		return newRef
	}
	// Out-of-order insertion (worker scanned an earlier block after a later one).
	var stack [128]byte
	entry := appendListEntry(stack[:0], loc, v)
	insOff := len(cur)
	insIdx := cnt
	dropOff := len(cur)
	var prevLastLoc int64
	at := listHeaderSize
	for i := 0; i < cnt && at < len(cur); i++ {
		eLoc := int64(binary.LittleEndian.Uint64(cur[at : at+8]))
		if insIdx == cnt && loc < eLoc {
			insOff, insIdx = at, i
		}
		if i == cnt-2 {
			prevLastLoc = eLoc
		}
		if i == cnt-1 {
			dropOff = at
		}
		at = skipListEntry(cur, at)
	}
	newCnt := cnt + 1
	copyEnd := len(cur)
	newMaxLoc := maxLoc
	if newCnt > limit {
		newCnt = limit
		copyEnd = dropOff
		if insIdx >= limit {
			return ref
		}
		if insIdx == limit-1 {
			newMaxLoc = loc
		} else {
			newMaxLoc = prevLastLoc
		}
	} else if loc > newMaxLoc {
		newMaxLoc = loc
	}
	merged := make([]byte, listHeaderSize, copyEnd+len(entry))
	binary.LittleEndian.PutUint32(merged[0:4], uint32(newCnt))
	binary.LittleEndian.PutUint64(merged[4:12], uint64(newMaxLoc))
	merged = append(merged, cur[listHeaderSize:insOff]...)
	merged = append(merged, entry...)
	if insOff < copyEnd {
		merged = append(merged, cur[insOff:copyEnd]...)
	}

	return h.set(ref, merged)
}

// listMerge merges two sorted stateList payloads, keeping at most limit
// entries with the smallest loc values.
func listMerge(h *stateHeap, ref stateRef, limit int, src []byte) stateRef {
	if limit <= 0 || len(src) < listHeaderSize {
		return ref
	}
	cntB := int(binary.LittleEndian.Uint32(src[0:4]))
	if cntB == 0 {
		return ref
	}
	cur := h.get(ref)
	if len(cur) < listHeaderSize || binary.LittleEndian.Uint32(cur[0:4]) == 0 {
		if cntB <= limit {
			return h.set(ref, src)
		}
		return listTruncate(h, ref, limit, src)
	}
	cntA := int(binary.LittleEndian.Uint32(cur[0:4]))
	maxLocA := int64(binary.LittleEndian.Uint64(cur[4:12]))
	minLocB := int64(binary.LittleEndian.Uint64(src[listHeaderSize : listHeaderSize+8]))
	if cntA >= limit && minLocB >= maxLocA {
		return ref
	}
	maxLocB := int64(binary.LittleEndian.Uint64(src[4:12]))
	minLocA := int64(binary.LittleEndian.Uint64(cur[listHeaderSize : listHeaderSize+8]))
	if cntB >= limit && minLocA >= maxLocB {
		if cntB <= limit {
			return h.set(ref, src)
		}
		return listTruncate(h, ref, limit, src)
	}
	// Two-pointer merge of sorted byte streams without decoding values.
	merged := make([]byte, listHeaderSize, len(cur)+len(src))
	iA, offA := 0, listHeaderSize
	iB, offB := 0, listHeaderSize
	outCnt := 0
	var lastLoc int64
	for outCnt < limit && (iA < cntA || iB < cntB) {
		takeA := false
		switch {
		case iA >= cntA:
			takeA = false
		case iB >= cntB:
			takeA = true
		default:
			locA := int64(binary.LittleEndian.Uint64(cur[offA : offA+8]))
			locB := int64(binary.LittleEndian.Uint64(src[offB : offB+8]))
			takeA = locA <= locB
		}
		if takeA {
			nextA := skipListEntry(cur, offA)
			lastLoc = int64(binary.LittleEndian.Uint64(cur[offA : offA+8]))
			merged = append(merged, cur[offA:nextA]...)
			offA = nextA
			iA++
		} else {
			nextB := skipListEntry(src, offB)
			lastLoc = int64(binary.LittleEndian.Uint64(src[offB : offB+8]))
			merged = append(merged, src[offB:nextB]...)
			offB = nextB
			iB++
		}
		outCnt++
	}
	binary.LittleEndian.PutUint32(merged[0:4], uint32(outCnt))
	binary.LittleEndian.PutUint64(merged[4:12], uint64(lastLoc))

	return h.set(ref, merged)
}

func listTruncate(h *stateHeap, ref stateRef, limit int, src []byte) stateRef {
	cnt := int(binary.LittleEndian.Uint32(src[0:4]))
	take := min(cnt, limit)
	at := listHeaderSize
	var lastLoc int64
	for i := 0; i < take && at < len(src); i++ {
		lastLoc = int64(binary.LittleEndian.Uint64(src[at : at+8]))
		at = skipListEntry(src, at)
	}
	out := make([]byte, at)
	copy(out, src[:at])
	binary.LittleEndian.PutUint32(out[0:4], uint32(take))
	binary.LittleEndian.PutUint64(out[4:12], uint64(lastLoc))

	return h.set(ref, out)
}

// emitListColumn encodes each group's stateList into a variant array column,
// capping each array at limit entries.
func (ap *aggPlan) emitListColumn(o *aggOut, words []int64, h *stateHeap, n int, dst *colVec) {
	stride := len(ap.words)
	at := ap.states[o.state].word
	limit := o.limit
	dst.reset()
	var buf []byte
	for g := 0; g < n; g++ {
		arr, mark := variant.BeginArray(buf[:0])
		if limit > 0 {
			raw := h.get(stateRef(words[g*stride+at]))
			if len(raw) >= listHeaderSize {
				cnt := min(int(binary.LittleEndian.Uint32(raw[0:4])), limit)
				off := listHeaderSize
				for i := 0; i < cnt && off < len(raw); i++ {
					off += 8 // skip loc
					v, next, err := decodeExecValue(raw, off)
					if err != nil {
						break
					}
					off = next
					arr = appendVariantValue(arr, v)
				}
			}
		}
		arr = variant.End(arr, mark)
		buf = arr
		dst.appendBytes(vec.KindVariant, arr)
	}
}

// feedLists adds the non-null values of one kind in n rows to any stateList
// states on arg. valRows indexes into c/ints/floats (nil means 0..n-1), while
// locRows maps each position j to the original block row index (nil means
// valRows[j] or j).
func (a *aggWorker) feedLists(arg *aggArg, t *target, kind vec.Kind, c *vec.Column, ints []int64, floats []float64, gid, valRows, locRows []uint32, n int) {
	if n == 0 {
		return
	}
	place := a.w.place
	stride := a.stride
	for _, si := range arg.states {
		st := &a.plan.states[si]
		if st.op != stateList || st.limit <= 0 {
			continue
		}
		limit := st.limit
		wordIdx := st.word
		if t.gid == nil {
			// Ungrouped fast path: skip the entire block when already full with
			// earlier snapshot locations.
			word := &t.words[t.one*stride+wordIdx]
			if cur := a.heap.get(stateRef(*word)); len(cur) >= listHeaderSize {
				if int(binary.LittleEndian.Uint32(cur[0:4])) >= limit {
					maxLoc := int64(binary.LittleEndian.Uint64(cur[4:12]))
					if place >= maxLoc {
						continue
					}
				}
			}
		}
		lastG := -1
		lastFull := false
		var lastMaxLoc int64
		for j := 0; j < n; j++ {
			g := t.one
			if t.gid != nil {
				g = int(gid[j])
			}
			lr := j
			if locRows != nil {
				lr = int(locRows[j])
			} else if valRows != nil {
				lr = int(valRows[j])
			}
			loc := place + int64(lr)
			if g == lastG && lastFull && loc >= lastMaxLoc {
				continue
			}
			word := &t.words[g*stride+wordIdx]
			if g != lastG {
				lastG, lastFull, lastMaxLoc = g, false, 0
				if cur := a.heap.get(stateRef(*word)); len(cur) >= listHeaderSize {
					if int(binary.LittleEndian.Uint32(cur[0:4])) >= limit {
						lastFull = true
						lastMaxLoc = int64(binary.LittleEndian.Uint64(cur[4:12]))
						if loc >= lastMaxLoc {
							continue
						}
					}
				}
			}
			vr := j
			if valRows != nil {
				vr = int(valRows[j])
			}
			var v Value
			switch {
			case ints != nil:
				v = Value{Kind: vec.KindInt, Int: ints[vr]}
			case floats != nil:
				v = Value{Kind: vec.KindFloat, Float: floats[vr]}
			case c != nil && kind == vec.KindInt:
				v = Value{Kind: vec.KindInt, Int: c.Int(vr)}
			case c != nil && kind == vec.KindFloat:
				v = Value{Kind: vec.KindFloat, Float: c.Float(vr)}
			case kind == vec.KindBool:
				v = Value{Kind: vec.KindBool, Bool: c.Bool(vr)}
			default:
				v = Value{Kind: kind, Bytes: columnBytes(c, vr)}
			}
			newRef := listInsert(&a.heap, stateRef(*word), limit, loc, v)
			*word = int64(newRef)
			if cur := a.heap.get(newRef); len(cur) >= listHeaderSize && int(binary.LittleEndian.Uint32(cur[0:4])) >= limit {
				lastFull = true
				lastMaxLoc = int64(binary.LittleEndian.Uint64(cur[4:12]))
			}
		}
	}
}
