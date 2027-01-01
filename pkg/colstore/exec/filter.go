package exec

import (
	"bytes"
	"cmp"
	"math"
	"math/bits"
	"slices"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/colstore/variant"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// verdict is what a filter node selects in a block: no row, every row, or
// the rows of a selection. From decide, some means that the block's
// statistics do not settle it.
type verdict uint8

const (
	some verdict = iota
	none
	all
)

// test applies a string predicate to one value.
func (p *pred) test(v []byte) bool {
	switch p.op {
	case OpMatch:
		return p.pat.Match(v)
	case OpIn:
		_, ok := p.set[string(v)]

		return ok
	case OpInSet:
		return p.vset.ContainsBytes(v) != p.not
	}
	if p.lit.Kind != vec.KindString {
		// A string compared with a number reads as the number it holds.
		c, ok := compareScalar(Value{Kind: vec.KindString, Bytes: v}, p.lit)

		return ok && holds(p.op, c)
	}
	c := bytes.Compare(v, p.lit.Bytes)
	switch p.op {
	case OpEq:
		return c == 0
	case OpNe:
		return c != 0
	case OpLt:
		return c < 0
	case OpLe:
		return c <= 0
	case OpGt:
		return c > 0
	}

	return c >= 0
}

// ints is the verdict of an integer comparison over values between lo and hi.
func (p *pred) ints(lo, hi int64) verdict {
	switch {
	case p.none:
		return none
	case p.ne && lo == hi && lo == p.lo:
		return none
	case p.ne && (p.lo < lo || p.lo > hi):
		return all
	case p.ne:
		return some
	case p.hi < lo || p.lo > hi:
		return none
	case p.lo <= lo && hi <= p.hi:
		return all
	}

	return some
}

// floats is the verdict of a numeric comparison over float values whose
// non-NaN entries lie in [lo, hi]; noNaN reports that the column holds no NaN.
func (p *pred) floats(lo, hi float64, noNaN bool) verdict {
	if math.IsNaN(lo) || math.IsNaN(hi) {
		return some
	}
	f := p.f
	if math.IsNaN(f) || lo > hi {
		// Either the literal is NaN or every value in the column is NaN.
		// Row-level IEEE-754 comparisons evaluate != to true and all others to false.
		if p.op == OpNe {
			return all
		}

		return none
	}
	switch p.op {
	case OpEq:
		if f < lo || f > hi {
			return none
		}
		if noNaN && lo == hi && lo == f {
			return all
		}
	case OpNe:
		if f < lo || f > hi {
			return all
		}
		if noNaN && lo == hi && lo == f {
			return none
		}
	case OpLt:
		if lo >= f {
			return none
		}
		if noNaN && hi < f {
			return all
		}
	case OpLe:
		if lo > f {
			return none
		}
		if noNaN && hi <= f {
			return all
		}
	case OpGt:
		if hi <= f {
			return none
		}
		if noNaN && lo > f {
			return all
		}
	case OpGe:
		if hi < f {
			return none
		}
		if noNaN && lo >= f {
			return all
		}
	}

	return some
}

// decideStrBounds settles a string comparison predicate from a non-constant
// string column's per-block 8-byte prefix bounds and hasNumeric metadata.
// Returns all for present rows only; callers must check ref.Count == w.rows.
func (p *pred) decideStrBounds(ref *part.ColumnRef) verdict {
	if !ref.HasStringBounds() {
		return some
	}
	switch p.op {
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
	default:
		return some
	}
	if p.lit.Kind != vec.KindString {
		// Comparing a string column against a numeric literal yields false on
		// every row when no string in the block parses as a number.
		if !ref.HasNumeric() {
			return none
		}

		return some
	}
	lit := part.MakeStrPrefix(p.lit.Bytes)
	cLo, eLo := part.CompareStrPrefix(ref.MinStrPrefix(), lit)
	cHi, eHi := part.CompareStrPrefix(ref.MaxStrPrefix(), lit)
	switch p.op {
	case OpEq:
		if cLo > 0 || cHi < 0 {
			return none
		}
		if cLo == 0 && eLo && cHi == 0 && eHi {
			return all
		}
	case OpNe:
		if cLo > 0 || cHi < 0 {
			return all
		}
		if cLo == 0 && eLo && cHi == 0 && eHi {
			return none
		}
	case OpLt:
		if cLo > 0 || (cLo == 0 && eLo) {
			return none
		}
		if cHi < 0 {
			return all
		}
	case OpLe:
		if cLo > 0 {
			return none
		}
		if cHi < 0 || (cHi == 0 && eHi) {
			return all
		}
	case OpGt:
		if cHi < 0 || (cHi == 0 && eHi) {
			return none
		}
		if cLo > 0 {
			return all
		}
	case OpGe:
		if cHi < 0 {
			return none
		}
		if cLo > 0 || (cLo == 0 && eLo) {
			return all
		}
	}

	return some
}

func compareFloat(op Op, a, b float64) bool {
	switch op {
	case OpEq:
		return a == b
	case OpNe:
		return a != b
	case OpLt:
		return a < b
	case OpLe:
		return a <= b
	case OpGt:
		return a > b
	}

	return a >= b
}

// What the token filters of the open block said of the tokens of a probe.
const (
	probeNot uint8 = iota
	probeMay
	probeNone
	probeBatchNone
)

func (p *pred) filterProbe() part.FilterProbe {
	return part.FilterProbe{
		Hashes:   p.tokens,
		Prefixes: p.prefixes,
		Ngrams:   p.ngrams,
		Chars:    p.chars,
		Words:    p.tokenWords,
		Prefix:   p.prefix,
		ExactSub: p.exactSub,
	}
}

// filtersRuleOut reports whether the open block's token filters rule out the
// tokens of p, a text match on one column or on any. It asks them once per
// block; an error it meets goes to w.fault.
func (w *worker) filtersRuleOut(p *pred) bool {
	fp := p.filterProbe()
	if p.probe == 0 || (fp.Empty() && !p.numbered) || w.shared != nil || w.x.scanText {
		return false
	}
	switch w.probed[p.probe] {
	case probeMay:
		return false
	case probeNone:
		return true
	case probeBatchNone:
		w.probed[p.probe] = probeNone
		w.wordsByFilter++

		return true
	}
	may, err := true, error(nil)
	if p.kind == predAny {
		may, err = w.anyMayHold(p)
	} else if w.pathOK[p.path] {
		may, err = w.b.MayContainProbeIn(w.pathID[p.path], vec.KindString, fp)
	}
	if err != nil {
		w.fault, may = err, true
	}
	w.probed[p.probe] = probeMay
	if !may {
		w.probed[p.probe] = probeNone
		w.wordsByFilter++
	}

	return !may
}

// probeBatchArgs probes unprobed single-column predStr leaves in args that
// share a present non-constant string column in one MayContainProbesIn call
// per column, caching results in w.probed without counting unvisited misses.
func (w *worker) probeBatchArgs(args []*pred) {
	if w.shared != nil || w.b == nil || w.x.scanText || w.blockHasRest || len(args) < 2 {
		return
	}
	var probesBuf [16]part.FilterProbe
	var idxBuf [16]int
	var outBuf [16]bool
	var done uint64
	for i, a := range args {
		if i < 64 && done&(1<<i) != 0 {
			continue
		}
		if a.kind != predStr || a.probe == 0 || w.probed[a.probe] != probeNot {
			continue
		}
		if !w.pathOK[a.path] {
			continue
		}
		ref := w.ref(a.path, vec.KindString)
		if ref == nil || ref.Const() {
			continue
		}
		fp0 := a.filterProbe()
		if fp0.Empty() {
			continue
		}
		path := a.path
		probes := append(probesBuf[:0], fp0)
		ids := append(idxBuf[:0], a.probe)
		if i < 64 {
			done |= 1 << i
		}
		for j := i + 1; j < len(args) && len(probes) < len(probesBuf); j++ {
			b := args[j]
			if b.kind != predStr || b.path != path || b.probe == 0 || w.probed[b.probe] != probeNot {
				continue
			}
			fp := b.filterProbe()
			if fp.Empty() {
				continue
			}
			if j < 64 {
				done |= 1 << j
			}
			probes = append(probes, fp)
			ids = append(ids, b.probe)
		}
		if len(probes) < 2 {
			continue
		}
		out := outBuf[:len(probes)]
		if err := w.b.MayContainProbesIn(w.pathID[path], vec.KindString, probes, out); err != nil {
			w.fault = err
			for _, id := range ids {
				w.probed[id] = probeMay
			}

			continue
		}
		for k, id := range ids {
			if out[k] {
				w.probed[id] = probeMay
			} else {
				w.probed[id] = probeBatchNone
			}
		}
	}
}

func (w *worker) excludedBitmap() vec.Bitmap {
	if len(w.excludedIDs) == 0 {
		return nil
	}

	return w.partExcluded
}

// anySearchProbe probes the open block's token filters for p, caching the
// SearchProbe per (block, probe) so decide, directoryCount, and evalAny probe
// the block's filters once without parsing small-column directory entries.
func (w *worker) anySearchProbe(p *pred) (*part.SearchProbe, error) {
	sp := &w.anyProbe[p.probe]
	if p.probe > 0 && w.anyMayOK[p.probe] {
		return sp, nil
	}
	if err := w.b.ProbeSearch(sp, p.filterProbe(), w.excludedBitmap()); err != nil {
		return nil, err
	}
	if p.probe > 0 {
		w.anyMayOK[p.probe] = true
	}

	return sp, nil
}

// anyMayHold reports whether a string or numeric column of the open block that
// a search of every column reads may hold p.
func (w *worker) anyMayHold(p *pred) (bool, error) {
	if p.numbered {
		if may, err := w.b.MayContainNumber(p.number); may || err != nil {
			return true, err
		}
	}
	if p.filterProbe().Empty() {
		return false, nil
	}
	sp, err := w.anySearchProbe(p)
	if err != nil {
		return true, err
	}
	if len(sp.OwnRefs) > 0 {
		return true, nil
	}
	if sp.SharedMay && w.b.HasSmallStringColumn(sp.OwnMask, w.excludedBitmap()) {
		return true, nil
	}

	return false, nil
}

// decide settles a filter node from the block's column directory and
// token filters alone: constant values, integer bounds, absent columns and
// tokens that no string of a column holds. Verdicts are cached per node for
// the open block.
func (w *worker) decide(p *pred) verdict {
	if w.shared == nil && p.id > 0 {
		if cached := w.decided[p.id]; cached != 0 {
			return verdict(cached - 1)
		}
		v := w.decideUncached(p)
		w.decided[p.id] = uint8(v) + 1

		return v
	}

	return w.decideUncached(p)
}

func (w *worker) decideUncached(p *pred) verdict {
	// The block of a range scan comes without a column directory.
	if w.shared != nil && p.kind >= predStrEq {
		return some
	}
	if w.blockHasRest && p.restFallback != nil {
		if w.restFilterRulesOut(p) {
			return none
		}

		return some
	}
	switch p.kind {
	case predConst:
		if p.lit.Bool {
			return all
		}

		return none
	case predAnd:
		// Batch per-column token-filter checks across OR-of-columns clauses
		// (multi_match(..., operator='AND')) so present secondary columns probe
		// their filter entry once per block.
		if w.shared == nil && w.b != nil && !w.x.scanText && !w.blockHasRest {
			var flatBuf [32]*pred
			flat := flatBuf[:0]
			orCount := 0
			for _, a := range p.args {
				if a.kind == predOr {
					orCount++
					for _, b := range a.args {
						if b.kind == predStr && len(flat) < len(flatBuf) {
							flat = append(flat, b)
						}
					}
				}
			}
			if orCount >= 2 && len(flat) >= 2 {
				w.probeBatchArgs(flat)
			}
		}
		v := all
		for _, a := range p.args {
			switch w.decide(a) {
			case none:
				return none
			case some:
				v = some
			}
		}

		return v
	case predOr:
		w.probeBatchArgs(p.args)
		v := none
		for _, a := range p.args {
			switch w.decide(a) {
			case all:
				return all
			case some:
				v = some
			}
		}

		return v
	case predNot:
		if p.within {
			return w.decideWithin(p)
		}
		switch w.decide(p.args[0]) {
		case none:
			return all
		case all:
			return none
		}

		return some
	case predAtLeast:
		need, open := w.settled(p)
		switch {
		case need <= 0:
			return all
		case open < need:
			return none
		}

		return some
	case predStrEq, predStr:
		if p.lowerFallback != nil && p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil {
			return w.decide(p.lowerFallback)
		}
		ref := w.ref(p.path, vec.KindString)
		switch {
		case ref == nil:
			return none
		case !ref.Const():
			if v := p.decideStrBounds(ref); v != some {
				if v == all && ref.Count != w.rows {
					return some
				}

				return v
			}
			if !w.x.scanText {
				switch {
				case p.kind == predStrEq:
					if !ref.MayEqualBytes(p.lit.Bytes) {
						return none
					}
				case p.op == OpNe && p.lit.Kind == vec.KindString:
					if !ref.MayEqualBytes(p.lit.Bytes) || w.filtersRuleOut(p) {
						if ref.Count == w.rows {
							return all
						}

						return some
					}

					return some
				case p.op == OpMatch && ref.SingleToken() && !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub):
					return none
				}
				if w.filtersRuleOut(p) {
					return none
				}
			}

			return w.listedDecide(p)
		case p.lowerFallback != nil && !p.lowerASCIISafe && hasHighBit(ref.ConstBytes()):
			return some
		case !p.test(ref.ConstBytes()):
			return none
		case ref.Count == w.rows:
			return all
		}

		return some
	case predNum:
		v := none
		if p.onInt {
			if ref := w.ref(p.path, vec.KindInt); ref != nil {
				v = p.ints(ref.MinInt, ref.MaxInt)
				if v == all && ref.Count != w.rows {
					v = some
				}
			}
		}
		if v != all && p.onFloat {
			if ref := w.ref(p.path, vec.KindFloat); ref != nil {
				f := p.floats(ref.MinFloat, ref.MaxFloat, ref.NoNaN())
				if f == all && ref.Count != w.rows {
					f = some
				}
				switch {
				case f == all:
					return all
				case f == some:
					v = some
				}
			}
		}

		return v
	case predNumIn:
		return w.decideNumIn(p)
	case predBool:
		if w.ref(p.path, vec.KindBool) == nil {
			return none
		}
	case predAny:
		if w.filtersRuleOut(p) {
			return none
		}
		if !w.x.scanText && (p.exact || p.prefixed || p.wordPat) && w.b.HasSharedWords() {
			sp, err := w.anySearchProbe(p)
			if err != nil {
				w.fault = err

				return some
			}
			if sp.SharedMay && w.b.HasSmallStringColumn(sp.OwnMask, w.excludedBitmap()) {
				smallExcluded := len(w.excludedIDs) > 0 && w.b.AnySmallExcluded(sp.OwnMask, w.excludedIDs)
				st, _, _, _, serr := w.probeSharedWords(p, smallExcluded)
				if serr != nil {
					w.fault = serr

					return some
				}
				if st == sharedAll {
					return all
				}
				if st == sharedAbsent && len(sp.OwnRefs) == 0 {
					if !p.numbered {
						return none
					}
					if may, nerr := w.b.MayContainNumber(p.number); nerr != nil {
						w.fault = nerr
					} else if !may {
						return none
					}
				}
			}
		}
	case predHas:
		v := w.decidePath(p.path, p.kinds)
		for i := 0; i < len(p.members) && v != all; i++ {
			switch w.decidePath(p.members[i], allKinds|nullBit) {
			case all:
				v = all
			case some:
				v = some
			}
		}
		switch {
		case v == some:
		case (v == all) != p.ne:
			return all
		default:
			return none
		}
	}

	return some
}

func (w *worker) decidePath(path int, kinds uint8) verdict {
	v := none
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		if kinds&kindBit(kind) == 0 {
			continue
		}
		if ref := w.ref(path, kind); ref != nil {
			if v = some; ref.Count == w.rows {
				return all
			}
		}
	}

	return v
}

// settled returns how many more of its arguments p, a predAtLeast, needs
// beside those that pass every row of the open block, and how many of them
// the block leaves open.
func (w *worker) settled(p *pred) (need, open int) {
	w.probeBatchArgs(p.args)
	need = p.need
	for _, a := range p.args {
		switch w.decide(a) {
		case all:
			need--
		case some:
			open++
		}
	}

	return need, open
}

// evalAtLeast selects the rows where at least p.need of the arguments of p
// hold. It reads only the arguments that the block leaves open, and counts
// them for each row in the mask of depth.
func (w *worker) evalAtLeast(p *pred, depth int) (verdict, error) {
	need, open := w.settled(p)
	switch {
	case need <= 0:
		return all, nil
	case open < need:
		return none, nil
	}
	if v, ok, err := w.evalDictEntry(p, depth); ok || err != nil {
		return v, err
	}
	if v, ok, err := w.evalGroupWords(p, depth); ok || err != nil {
		return v, err
	}
	counts := w.mask(depth)
	clear(counts)
	next := &w.sels[depth+1]
	for _, a := range p.args {
		if err := w.x.check(); err != nil {
			return none, err
		}
		if w.decide(a) != some {
			continue
		}
		v, err := w.eval(a, depth+1)
		if err != nil {
			return none, err
		}
		switch {
		case v == all:
			if need--; need <= 0 {
				return all, nil
			}
		case v == none:
		case next.kind == selList:
			for _, r := range next.list {
				counts[r]++
			}
		case next.kind == selBits:
			for wi, word := range next.bits {
				base := wi << 6
				for word != 0 {
					counts[base+bits.TrailingZeros64(word)]++
					word &= word - 1
				}
			}
		default:
			// A row of the mask is 0xFF, which taken away adds one.
			for i, m := range next.mask {
				counts[i] -= m
			}
		}
	}
	found := false
	for i, c := range counts {
		var m uint8
		if int(c) >= need {
			m, found = 0xFF, true
		}
		counts[i] = m
	}
	if !found {
		return none, nil
	}

	return some, nil
}

// decideWithin settles the complement of a match within the rows that hold
// a string at its path.
func (w *worker) decideWithin(p *pred) verdict {
	if w.shared != nil {
		return some
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		return none
	}
	switch w.decide(p.args[0]) {
	case none:
		if ref.Count == w.rows {
			return all
		}
	case all:
		return none
	}

	return some
}

// evalWithin selects the rows that hold a string at the path of p for which
// its argument is false.
func (w *worker) evalWithin(p *pred, depth int) (verdict, error) {
	if !w.has(p.path, vec.KindString) {
		return none, nil
	}
	if v, ok, err := w.evalDictEntry(p, depth); ok || err != nil {
		return v, err
	}
	if v, ok, err := w.evalGroupWords(p, depth); ok || err != nil {
		return v, err
	}
	v, err := w.settle(p.args[0], depth)
	if err != nil || v == all {
		return none, err
	}
	var valid vec.Bitmap
	switch {
	case w.shared != nil:
		valid = w.sharedColumn(p.path, vec.KindString).Valid
	case w.ref(p.path, vec.KindString).Count < w.rows:
		if valid, err = w.presence(p.path, vec.KindString); err != nil {
			return none, err
		}
	}
	if v == none {
		if valid == nil {
			return all, nil
		}
		vec.MaskFromBitmap(w.mask(depth), valid)

		return some, nil
	}
	s := &w.sels[depth]
	w.toMask(s)
	vec.MaskNot(s.mask, s.mask)
	if valid != nil {
		vec.MaskAndBitmap(s.mask, valid)
	}

	return some, nil
}

// holds reports whether a value holds the pattern: a string as it is, a
// variant in one of the strings inside it.
func (w *worker) holds(p *pred, inside bool, value []byte) bool {
	if !inside {
		return p.pat.Match(value)
	}
	w.anyMatcher = p.pat.Matcher()
	w.anyHit = false
	variant.ForEachString(value, w.anyString)
	w.anyMatcher.Close()

	return w.anyHit
}

// holders appends the numbers of the values that hold the pattern.
func (w *worker) holders(p *pred, inside bool, dst, offsets []uint32, data []byte) []uint32 {
	if !inside {
		return p.pat.AppendMatches(dst, offsets, data)
	}
	w.anyMatcher = p.pat.Matcher()
	defer w.anyMatcher.Close()
	for i := 0; i+1 < len(offsets); i++ {
		w.anyHit = false
		variant.ForEachString(data[offsets[i]:offsets[i+1]], w.anyString)
		if w.anyHit {
			dst = append(dst, uint32(i))
		}
	}

	return dst
}

// markEntryRows marks in m the rows of c, a dictionary column of entries
// entries, whose code is among matched.
func (w *worker) markEntryRows(c *vec.Column, entries int, matched []uint32, m []uint8, depth int) {
	w.table = sized(w.table, max(entries, 256))
	clear(w.table)
	for _, e := range matched {
		w.table[e] = 0xFF
	}
	other := w.mask(depth + 1)
	if len(c.Codes8) != 0 {
		tbl := w.table
		if entries <= 64 {
			tbl = tbl[:entries]
		}
		vec.MaskLookup8(other, c.Codes8, tbl)
	} else {
		vec.MaskLookup16(other, c.Codes16, w.table)
	}
	// Rows without a value are decoded as code 0.
	if c.Valid != nil && w.table[0] != 0 {
		vec.MaskAndBitmap(other, c.Valid)
	}
	vec.MaskOr(m, m, other)
}

// evalAny selects the rows in which a string column of the block, whatever
// its path, holds the pattern. Candidate columns are collected first so their
// initial reads coalesce across small gaps; word-indexed columns answer or
// narrow from their lists, block dictionaries test entries before unpacking
// codes, and remaining columns decode their values. Paths that the token
// filters leave out, the time fields of a store, are not searched.
func (w *worker) evalAny(p *pred, depth int) (verdict, error) {
	if w.ext != nil {
		return w.evalAnyExternal(p, depth), nil
	}
	if w.b == nil {
		return w.evalAnyLake(p, depth)
	}
	excluded := w.excludedBitmap()
	cands := w.anyRefs[:0]
	var sx *part.WordIndex
	var sharedState uint8
	var sharedLo, sharedHi int
	useSmall := true

	if !w.x.scanText {
		sp, err := w.anySearchProbe(p)
		if err != nil {
			return none, err
		}
		if sp.Filtered || w.b.HasSharedWords() {
			if sp.Filtered {
				w.unsearched += int64(sp.OwnSkipped)
			}
			for _, ref := range sp.OwnRefs {
				if err := w.x.check(); err != nil {
					return none, err
				}
				inside := ref.Kind == vec.KindVariant
				if ref.Const() {
					if !w.holds(p, inside, ref.ConstBytes()) {
						continue
					}
					if ref.Count == w.rows {
						return all, nil
					}
				}
				if !inside && ref.Shared() {
					if !(p.exact && ref.SingleTokenLower()) {
						if d, ok := w.p.Dictionary(ref.PathID); ok && w.verdictsOf(p, d).layoutNone {
							w.ruledOut++

							continue
						}
					}
				}
				cands = append(cands, ref)
			}
			if !sp.SharedMay {
				useSmall = false
				if sp.Filtered {
					w.unsearched += int64(w.b.CountSmallStringColumns(sp.OwnMask, excluded))
				}
			} else if w.b.HasSharedWords() && (p.exact || p.prefixed || p.wordPat || len(p.tokenWords) > 0) {
				smallExcluded := len(w.excludedIDs) > 0 && w.b.AnySmallExcluded(sp.OwnMask, w.excludedIDs)
				sharedState, sx, sharedLo, sharedHi, err = w.probeSharedWords(p, smallExcluded)
				if err != nil {
					return none, err
				}
				if sharedState == sharedFallback && !p.exact && !p.prefixed && !p.wordPat && len(p.tokenWords) >= 2 && sx != nil {
					empty, eerr := w.sharedPhraseEmpty(p, sx)
					if eerr != nil {
						return none, eerr
					}
					if empty {
						sharedState = sharedAbsent
					}
				}
				switch sharedState {
				case sharedAll:
					w.wordsByList++

					return all, nil
				case sharedAbsent:
					w.wordsByList++
					useSmall = false
				case sharedRange, sharedWords:
					useSmall = false
				}
			}
			if useSmall {
				cols := w.b.Columns()
				for i := range cols {
					if err := w.x.check(); err != nil {
						return none, err
					}
					if sp.OwnMask.Get(i) {
						continue
					}
					ref := &cols[i]
					if excluded != nil && excluded.Get(int(ref.PathID)) {
						continue
					}
					inside := ref.Kind == vec.KindVariant
					if (ref.Kind != vec.KindString && !inside) || ref.Count == 0 || w.b.NoWords(ref.PathID) {
						continue
					}
					if ref.Const() {
						if !w.holds(p, inside, ref.ConstBytes()) {
							continue
						}
						if ref.Count == w.rows {
							return all, nil
						}
					}
					if !inside && ref.SingleToken() && !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub) {
						if sp.Filtered {
							w.unsearched++
						}

						continue
					}
					if !inside && ref.Shared() {
						if !(p.exact && ref.SingleTokenLower()) {
							if d, ok := w.p.Dictionary(ref.PathID); ok && w.verdictsOf(p, d).layoutNone {
								w.ruledOut++

								continue
							}
						}
					}
					cands = append(cands, ref)
				}
			}
			goto runCands
		}
	}
	{
		cols := w.b.Columns()
		for i := range cols {
			if err := w.x.check(); err != nil {
				return none, err
			}
			ref := &cols[i]
			if excluded != nil && excluded.Get(int(ref.PathID)) {
				continue
			}
			// A variant holds strings too: the elements of an array, the
			// members of an object.
			inside := ref.Kind == vec.KindVariant
			if (ref.Kind != vec.KindString && !inside) || ref.Count == 0 || w.b.NoWords(ref.PathID) {
				continue
			}
			if ref.Const() {
				if !w.holds(p, inside, ref.ConstBytes()) {
					continue
				}
				if ref.Count == w.rows {
					return all, nil
				}
			}
			if !w.x.scanText && !inside && ref.SingleToken() && !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub) {
				continue
			}
			if !inside && ref.Shared() {
				if !(!w.x.scanText && p.exact && ref.SingleTokenLower()) {
					if d, ok := w.p.Dictionary(ref.PathID); ok && w.verdictsOf(p, d).layoutNone {
						w.ruledOut++

						continue
					}
				}
			}
			cands = append(cands, ref)
		}
	}
runCands:
	w.anyRefs = cands
	sharedMatched := sharedState == sharedRange || sharedState == sharedWords
	if sharedMatched && len(cands) == 0 && !p.numbered {
		w.b.AheadSharedWords(true)
		s := &w.sels[depth]
		var err error
		if sharedState == sharedRange {
			s.list, err = sx.AppendRange(sharedLo, sharedHi, s.list[:0])
		} else {
			s.list, err = sx.AppendWords(w.patIDs[sharedLo:sharedHi], s.list[:0])
		}
		if err != nil {
			return none, err
		}
		w.wordsByList++
		if len(s.list) == 0 {
			return none, nil
		}
		w.decoded = true
		if len(s.list) == w.rows {
			return all, nil
		}
		s.kind = selList

		return some, nil
	}
	if !sharedMatched && len(cands) == 0 && !p.numbered {
		return none, nil
	}
	if sharedMatched {
		w.b.AheadSharedWords(true)
	}
	if len(cands) > 0 {
		indexStrings := !w.x.scanText && (p.exact || p.prefixed || p.wordPat || len(p.tokenWords) > 0)
		indexVariants := !w.x.scanText && (p.exact || p.prefixed || p.wordPat)
		w.b.AheadSearch(cands, indexStrings, indexVariants)
	}
	m := w.mask(depth)
	clear(m)
	hit := false
	if sharedMatched {
		var err error
		if sharedState == sharedRange {
			w.idx2, err = sx.AppendRange(sharedLo, sharedHi, w.idx2[:0])
		} else {
			w.idx2, err = sx.AppendWords(w.patIDs[sharedLo:sharedHi], w.idx2[:0])
		}
		if err != nil {
			return none, err
		}
		w.wordsByList++
		if len(w.idx2) > 0 {
			w.decoded = true
			if len(w.idx2) == w.rows {
				return all, nil
			}
			for _, r := range w.idx2 {
				m[r] = 0xFF
			}
			hit = true
		}
	}
	for _, ref := range cands {
		if err := w.x.check(); err != nil {
			return none, err
		}
		inside := ref.Kind == vec.KindVariant
		if handled, found, every, err := w.anyListed(p, ref, inside, m, depth); err != nil {
			return none, err
		} else if every {
			return all, nil
		} else if handled {
			hit = hit || found

			continue
		}
		if ref.Const() {
			w.searched++
			c := &w.anyCol
			if err := w.b.DecodePresence(ref, c); err != nil {
				return none, err
			}
			w.decoded = true
			if c.Valid == nil {
				return all, nil
			}
			other := w.mask(depth + 1)
			vec.MaskFromBitmap(other, c.Valid)
			vec.MaskOr(m, m, other)
			hit = true

			continue
		}
		if !w.x.scanText && p.exact && !inside && ref.SingleTokenLower() {
			found, ok, err := w.b.FindEqual(ref, p.word, w.idx2[:0])
			if err != nil {
				return none, err
			}
			if w.idx2 = found; ok {
				w.decoded = true
				w.searched++
				for _, r := range found {
					m[r] = 0xFF
					hit = true
				}
				if len(found) == w.rows {
					return all, nil
				}

				continue
			}
		}
		if !inside && ref.Shared() {
			found, err := w.anyCodes(p, ref, m)
			if err != nil {
				return none, err
			}
			hit = hit || found

			continue
		}
		if handled, found, every, err := w.anyPageFiltered(p, ref, inside, m, depth); err != nil {
			return none, err
		} else if every {
			return all, nil
		} else if handled {
			hit = hit || found

			continue
		}
		w.searched++
		c := &w.anyCol
		if ref.Dict() {
			if ok, err := w.b.DecodeEntries(ref, c); err != nil || !ok {
				return none, cmp.Or(err, part.ErrCorrupt)
			}
			w.decoded = true
			entries := c.Rows
			w.idx2 = w.holders(p, inside, w.idx2[:0], c.Offsets[:entries+1], c.Data)
			if len(w.idx2) == 0 {
				continue
			}
			if len(w.idx2) == entries {
				if ref.Count == w.rows {
					return all, nil
				}
				if err := w.b.DecodePresence(ref, &w.anyCode); err != nil {
					return none, err
				}
				other := w.mask(depth + 1)
				vec.MaskFromBitmap(other, w.anyCode.Valid)
				vec.MaskOr(m, m, other)
				hit = true

				continue
			}
			codeCol := &w.anyCode
			size, ok, err := w.b.DecodeCodes(ref, codeCol)
			if err != nil || !ok || size != entries {
				return none, cmp.Or(err, part.ErrCorrupt)
			}
			w.markEntryRows(codeCol, entries, w.idx2, m, depth)
			hit = true

			continue
		}
		if err := w.b.DecodeValues(ref, c); err != nil {
			return none, err
		}
		w.decoded = true
		w.idx2 = w.holders(p, inside, w.idx2[:0], c.Offsets[:ref.Count+1], c.Data)
		if len(w.idx2) == 0 {
			continue
		}
		hit = true
		if c.Valid != nil {
			w.anyRows = c.Valid.AppendSet(w.anyRows[:0])
			for _, v := range w.idx2 {
				m[w.anyRows[v]] = 0xFF
			}

			continue
		}
		for _, r := range w.idx2 {
			m[r] = 0xFF
		}
	}
	if p.numbered {
		may := true
		if !w.x.scanText {
			var err error
			if may, err = w.b.MayContainNumber(p.number); err != nil {
				return none, err
			}
		}
		if may {
			found, err := w.anyNumber(p.number, w.b.Columns(), m)
			if err != nil {
				return none, err
			}
			hit = hit || found
		}
	}
	if !hit {
		return none, nil
	}

	return some, nil
}

// anyNumber marks in m the rows that hold the number n in a numeric column:
// an integer of that size, or a float whose whole part it is, as the text
// of the number would hold the word. It reports whether there is such a row.
func (w *worker) anyNumber(n int64, cols []part.ColumnRef, m []uint8) (bool, error) {
	hit := false
	whole := float64(n)
	for i := range cols {
		ref := &cols[i]
		if len(w.q.excluded) > 0 && w.q.excluded.Hides(w.p.Paths()[ref.PathID]) {
			continue
		}
		if ref.Count == 0 || w.b.NoWords(ref.PathID) {
			continue
		}
		switch ref.Kind {
		case vec.KindInt:
			if (n < ref.MinInt || n > ref.MaxInt) && (-n < ref.MinInt || -n > ref.MaxInt) {
				continue
			}
		case vec.KindFloat:
			if (ref.MaxFloat < whole || ref.MinFloat >= whole+1) && (ref.MinFloat > -whole || ref.MaxFloat <= -whole-1) {
				continue
			}
		default:
			continue
		}
		c := &w.anyCol
		if err := w.b.Decode(ref, c); err != nil {
			return false, err
		}
		w.decoded = true
		for r := 0; r < w.rows; r++ {
			if !c.IsValid(r) {
				continue
			}
			if ref.Kind == vec.KindInt {
				if v := c.Int(r); v != n && v != -n {
					continue
				}
			} else if math.Trunc(math.Abs(c.Float(r))) != whole {
				continue
			}
			m[r], hit = 0xFF, true
		}
	}

	return hit, nil
}

// evalHas selects the rows that hold a value of one of the kinds of p.
func (w *worker) evalHas(p *pred, depth int) (verdict, error) {
	m := w.mask(depth)
	have, every := false, false
	addPath := func(path int, kinds uint8) error {
		for kind := vec.KindNull; kind <= vec.KindVariant && !every; kind++ {
			if kinds&kindBit(kind) == 0 || !w.has(path, kind) {
				continue
			}
			var valid vec.Bitmap
			switch {
			case w.shared != nil:
				valid = w.sharedColumn(path, kind).Valid
			case w.ref(path, kind).Count < w.rows:
				var err error
				if valid, err = w.presence(path, kind); err != nil {
					return err
				}
			}
			switch {
			case valid == nil:
				every = true
			case !have:
				vec.MaskFromBitmap(m, valid)
				have = true
			default:
				other := w.mask(depth + 1)
				vec.MaskFromBitmap(other, valid)
				vec.MaskOr(m, m, other)
			}
		}

		return nil
	}
	if err := addPath(p.path, p.kinds); err != nil {
		return none, err
	}
	for i := 0; i < len(p.members) && !every; i++ {
		if err := addPath(p.members[i], allKinds|nullBit); err != nil {
			return none, err
		}
	}
	switch {
	case every || !have:
		if every != p.ne {
			return all, nil
		}

		return none, nil
	case p.ne:
		vec.MaskNot(m, m)
	}

	return some, nil
}

// presenceCount returns the matching row count of p in the open block from
// ColumnRef.Count alone when p reduces in this block to a single predHas on
// one non-overlapping leaf column. It reports false when the block is already
// settled (none/all) or when another open predicate or multiple columns can
// narrow or overlap the rows.
func (w *worker) presenceCount(p *pred) (int, bool) {
	if w.shared != nil || p == nil {
		return 0, false
	}
	neg := false
	for {
		switch p.kind {
		case predNot:
			if p.within {
				return 0, false
			}
			neg = !neg
			p = p.args[0]
		case predAnd:
			var open *pred
			for _, a := range p.args {
				switch w.decide(a) {
				case none:
					return 0, false
				case all:
					continue
				default:
					if open != nil {
						return 0, false
					}
					open = a
				}
			}
			if open == nil {
				return 0, false
			}
			p = open
		case predOr:
			var open *pred
			for _, a := range p.args {
				switch w.decide(a) {
				case all:
					return 0, false
				case none:
					continue
				default:
					if open != nil {
						return 0, false
					}
					open = a
				}
			}
			if open == nil {
				return 0, false
			}
			p = open
		case predHas:
			return w.predHasCount(p, neg)
		default:
			return 0, false
		}
	}
}

func (w *worker) predHasCount(p *pred, neg bool) (int, bool) {
	var only *part.ColumnRef
	for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
		if p.kinds&kindBit(kind) == 0 {
			continue
		}
		if ref := w.ref(p.path, kind); ref != nil {
			if only != nil {
				return 0, false
			}
			only = ref
		}
	}
	for _, m := range p.members {
		for kind := vec.KindNull; kind <= vec.KindVariant; kind++ {
			if ref := w.ref(m, kind); ref != nil {
				if only != nil {
					return 0, false
				}
				only = ref
			}
		}
	}
	if only == nil || only.Count == 0 || only.Count >= w.rows {
		return 0, false
	}
	count := only.Count
	if neg != p.ne {
		count = w.rows - count
	}

	return count, true
}

// evalExpr selects the rows where a scalar expression gives true.
func (w *worker) evalExpr(p *pred, depth int) (verdict, error) {
	o, err := w.operand(p.left, w.rows, nil)
	c := o.cols[vec.KindBool]
	if err != nil || c == nil {
		return none, err
	}
	m := w.mask(depth)
	if c.Layout == vec.Const {
		if !c.Bools.Get(0) {
			return none, nil
		}

		return w.present(c, depth), nil
	}
	vec.MaskFromBitmap(m, c.Bools)
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

// settle is eval for the argument of a negation: what the block's column
// directory and token filters decide of it stands, so that a block whose
// filter rules a word out passes every row without its text being read, as
// an And leaves such a block and an Or passes over such an argument.
func (w *worker) settle(p *pred, depth int) (verdict, error) {
	if v := w.decide(p); v != some {
		return v, nil
	}

	return w.eval(p, depth)
}

// eval computes a filter node for the block; when it returns some, the
// selection of depth holds the rows.
func (w *worker) eval(p *pred, depth int) (verdict, error) {
	if w.blockHasRest && p.restFallback != nil {
		return w.eval(p.restFallback, depth)
	}
	switch p.kind {
	case predAnd:
		return w.evalAnd(p, depth, false)
	case predOr:
		return w.evalOr(p, depth)
	case predNot:
		if p.within {
			return w.evalWithin(p, depth)
		}
		if v, ok, err := w.evalGroupWords(p, depth); ok || err != nil {
			return v, err
		}
		v, err := w.settle(p.args[0], depth)
		switch {
		case err != nil:
			return none, err
		case v == none:
			return all, nil
		case v == all:
			return none, nil
		}
		s := &w.sels[depth]
		w.toMask(s)
		vec.MaskNot(s.mask, s.mask)

		return some, nil
	case predAtLeast:
		return w.evalAtLeast(p, depth)
	case predStrEq:
		return w.evalStrEq(p, depth)
	case predStr:
		return w.evalStr(p, depth)
	case predNum:
		return w.evalNum(p, depth)
	case predNumIn:
		return w.evalNumIn(p, depth)
	case predBool:
		return w.evalBool(p, depth)
	case predInts:
		return w.evalInts(p, depth)
	case predExpr:
		return w.evalExpr(p, depth)
	case predHas:
		return w.evalHas(p, depth)
	case predAny:
		return w.evalAny(p, depth)
	}
	if p.lit.Bool {
		return all, nil
	}

	return none, nil
}

func (w *worker) evalAnd(p *pred, depth int, have bool) (verdict, error) {
	// A block that any argument rules out is left before a column is decoded.
	for _, a := range p.args {
		if err := w.x.check(); err != nil {
			return none, err
		}
		if w.decide(a) == none {
			return none, nil
		}
	}
	if !have {
		if v, ok, err := w.evalDictEntry(p, depth); ok || err != nil {
			return v, err
		}
		if v, ok, err := w.evalGroupWords(p, depth); ok || err != nil {
			return v, err
		}
	}
	acc, next := &w.sels[depth], &w.sels[depth+1]
	var done uint64
	if !w.blockHasRest {
		var err error
		done, err = w.andWords(p, depth, have)
		if err != nil {
			return none, err
		}
		if done != 0 {
			if w.empty(acc) {
				return none, nil
			}
			have = true
		}
		var empty bool
		done, have, empty, err = w.andDictEntries(p, depth, have, done)
		if err != nil || empty {
			return none, err
		}
	}
	// The words that the block lists go first: their lists cost no text, and
	// the rows they leave, none at times, are all that the others search.
	for _, first := range [2]bool{true, false} {
		for i, a := range p.args {
			if done&(1<<i) != 0 {
				continue
			}
			if err := w.x.check(); err != nil {
				return none, err
			}
			var listed bool
			var err error
			eff := a
			if !w.blockHasRest || a.restFallback == nil {
				eff = w.unwrapSingleOpenOr(a)
				listed, err = w.isListed(eff)
				if err != nil {
					return none, err
				}
			}
			if listed != first || w.decide(eff) == all {
				continue
			}
			// Once the arguments before leave a few rows, the strings of those
			// rows are searched one by one: cheaper than a pass over all of
			// them.
			if have && !listed && (!w.blockHasRest || eff.restFallback == nil) {
				if sp := w.openStrPred(eff); sp != nil {
					var used bool
					var err error
					switch sp.op {
					case OpMatch:
						used, err = w.matchSelected(sp, acc, w.selectedShare(sp))
					case OpIn:
						used, err = w.inSelected(sp, acc)
					case OpInSet:
						used, err = w.inSetSelected(sp, acc, false)
					default:
						if acc.kind != selMask && w.toSparseList(acc, w.rows/4) {
							if (sp.op == OpEq || sp.op == OpNe) && sp.lit.Kind == vec.KindString && len(sp.lit.Bytes) == 0 {
								used, err = w.filterSelectedEmptyStr(sp.path, sp.op == OpEq, acc)
							}
							if err == nil && !used {
								used, err = w.filterSelectedStrings(sp.path, acc, sp.test)
							}
						}
					}
					if err != nil || used && len(acc.list) == 0 {
						return none, err
					}
					if used {
						continue
					}
				} else if eff.kind == predNot && len(eff.args) == 1 {
					if sp := w.openStrPred(eff.args[0]); sp != nil {
						var used bool
						var err error
						switch {
						case sp.op == OpMatch && (sp.lowerFallback == nil || (sp.lowerASCIISafe && !(sp.lowerAnyKind && w.ref(sp.path, vec.KindVariant) != nil))):
							used, err = w.matchNotSelected(sp, acc, w.selectedShare(sp), eff.within)
						case !eff.within && sp.op == OpInSet && !sp.not:
							used, err = w.inSetSelected(sp, acc, true)
						}
						if err != nil || used && len(acc.list) == 0 {
							return none, err
						}
						if used {
							continue
						}
					}
				}
			}
			v, err := w.eval(eff, depth+1)
			switch {
			case err != nil || v == none:
				return none, err
			case v == all:
				continue
			case !have:
				*acc, *next = *next, *acc
				have = true
			default:
				w.intersect(acc, next)
			}
			if w.empty(acc) {
				return none, nil
			}
		}
	}
	if !have {
		return all, nil
	}

	return some, nil
}

// evalBlock tests the page's current time bound before requesting the text
// columns. A keyed block can span the whole range yet contain only a few
// rows near the bound. floor is set only if older matches went uncounted.
func (w *worker) evalBlock() (v verdict, floor int64, err error) {
	p := w.q.filter
	if w.pageMisses != nil {
		if rows := w.pageMisses.MatchingRows(w.b.Index()); len(rows) != 0 {
			s := &w.sels[0]
			s.list, s.kind = append(s.list[:0], rows...), selList
			return some, math.MinInt64, nil
		}
	}
	if v = w.decide(p); v != some {
		return v, math.MinInt64, w.faulted(nil)
	}
	if w.q.byTime < 0 && w.x.first != nil && (p.kind == predAnd || p.kind == predStr && p.op == OpMatch) {
		floor = w.x.first.bound.Load()
		if floor > w.b.MinTime {
			// What a probe of decide met goes with each of these
			// returns, as with the one below.
			s := &w.sels[0]
			ok, err := w.timeCandidates(floor, s)
			switch {
			case err != nil:
				return none, floor, w.faulted(err)
			case ok && len(s.list) == 0:
				return none, floor, w.faulted(nil)
			case ok && p.kind == predAnd:
				v, err = w.evalAnd(p, 0, true)
				return v, floor, w.faulted(err)
			case ok:
				if used, err := w.matchSelected(p, s, 8); used || err != nil {
					if len(s.list) == 0 {
						return none, floor, w.faulted(err)
					}
					return some, floor, w.faulted(err)
				}
			}
		}
	}
	w.aheadOpen(p)
	v, err = w.eval(p, 0)
	return v, math.MinInt64, w.faulted(err)
}

// faulted returns err, or the error that a probe of the open block's token
// filters or a read of its indexes of words met when there is none, which it
// then forgets.
func (w *worker) faulted(err error) error {
	if err == nil {
		err = w.fault
	}
	w.fault = nil

	return err
}

// timeCandidates lists rows still eligible for the page when they form
// a sparse selection. An equal timestamp can still win on a later key.
func (w *worker) timeCandidates(floor int64, s *selection) (bool, error) {
	t, err := w.column(w.q.rowExprs[w.q.timeCol].path, vec.KindInt)
	if err != nil || t == nil || t.Valid != nil {
		return false, err
	}
	hi := w.q.opts.MaxTime
	if w.q.opts.MinTime == 0 && hi == 0 {
		hi = math.MaxInt64
	}
	s.list = s.list[:0]
	for r := 0; r < w.rows; r++ {
		if ts := t.Int(r); ts >= floor && ts <= hi {
			s.list = append(s.list, uint32(r))
			if len(s.list) > w.rows/8 {
				return false, nil
			}
		}
	}
	s.kind = selList
	return true, nil
}

// selectedShare returns the most rows, one in this many of the block, from
// which a selection is searched one row at a time for p. A regular
// expression tests each text at a cost that a pass over the block shares
// out. On SearchBench over 10M rows, selections of about 10% of a block's
// rows (Q10) took 17.0 ms row by row against 16.2 ms in a pass, and of 4.4%
// (Q12) and 1.9% (Q15) 4.5 and 11.5 ms against 5.5 and 18.3 ms. A regular
// expression in a plan that takes rows in time order is searched one row at
// a time up to one row in 16.
func (w *worker) selectedShare(p *pred) int {
	if p.pat.IsRegexp() && w.q.byTime >= 0 {
		return 16
	}

	return 8
}

// matchSelected refines a sparse selection in place, of at most one row in
// share. Dense input and shared dictionaries use the block matcher.
func (w *worker) matchSelected(p *pred, s *selection, share int) (bool, error) {
	if !w.toSparseList(s, w.rows/share) {
		return false, nil
	}
	if len(s.list) == 0 {
		return true, nil
	}
	if d, _ := w.dictionary(p.path); d != nil {
		return false, nil
	}
	if !w.x.scanText && w.shared == nil && (p.lowerFallback == nil || p.lowerASCIISafe) {
		if ref := w.ref(p.path, vec.KindString); ref != nil && !ref.Const() && ref.SingleToken() {
			if !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub) {
				s.list = s.list[:0]

				return true, nil
			}
			if p.exact && ref.SingleTokenLower() {
				want := p.word

				return w.filterSelectedStrings(p.path, s, func(v []byte) bool {
					return bytes.Equal(v, want)
				})
			}
		}
	}
	// The lists (or sampled word rows when the column has no word index)
	// narrow the rows, and the pages that hold the rest are all the text
	// the rows need.
	if x, ref, err := w.columnWords(p); err != nil {
		return false, err
	} else if x != nil && !x.Entries() {
		rows, settled, err := w.narrowRows(p, x, s.list)
		if s.list = rows; err != nil || settled || len(rows) == 0 {
			return true, err
		}
		if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] != slotDecoded {
			valid, err := w.presence(p.path, vec.KindString)
			if err != nil {
				return false, err
			}
			if valid != nil {
				s.list = vec.IndexesAndBitmap(s.list, valid)
				if len(s.list) == 0 {
					return true, nil
				}
			}
			w.cands = append(w.cands[:0], s.list...)
			w.decoded = true
			w.wordsByText++
			if err := w.testCandidates(p, ref, false); err != nil {
				return false, err
			}
			s.list = append(s.list[:0], w.cands...)

			return true, nil
		}
	} else if x != nil && x.Entries() {
		if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] != slotDecoded {
			if ruled, err := w.wordEntriesRuleOut(p, x); err != nil || ruled {
				if ruled {
					s.list = s.list[:0]
				}

				return ruled, err
			}
			c, err := w.entryCodes(p.path)
			if err != nil {
				return false, err
			}
			if c.Valid != nil {
				s.list = vec.IndexesAndBitmap(s.list, c.Valid)
				if len(s.list) == 0 {
					return true, nil
				}
			}
			cands, settled, err := w.narrowRows(p, x, w.collectDictCodes(c, s.list))
			if err != nil {
				return false, err
			}
			if len(cands) == 0 {
				s.list = s.list[:0]

				return true, nil
			}
			w.cands = append(w.cands[:0], cands...)
			if !settled {
				w.decoded = true
				w.wordsByText++
				if err := w.testCandidates(p, ref, true); err != nil {
					return false, err
				}
				if len(w.cands) == 0 {
					s.list = s.list[:0]

					return true, nil
				}
			}
			w.keepRowsWithDictCodes(c, s, w.cands)

			return true, nil
		}
	} else if x == nil && ref != nil && !w.x.scanText && w.shared == nil {
		if len(p.tokens) > 0 && ref.HasWordRows() {
			rows, err := w.b.FilterTokenRows(ref, p.tokens, s.list)
			if s.list = rows; err != nil || len(rows) == 0 {
				return true, err
			}
		}
		if ref.Paged() || ref.Blob() {
			if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] != slotDecoded {
				if ref.Dict() {
					c, err := w.entryCodes(p.path)
					if err != nil {
						return false, err
					}
					if c.Valid != nil {
						s.list = vec.IndexesAndBitmap(s.list, c.Valid)
						if len(s.list) == 0 {
							return true, nil
						}
					}
					w.cands = append(w.cands[:0], w.collectDictCodes(c, s.list)...)
					w.decoded = true
					w.wordsByText++
					if err := w.testCandidates(p, ref, true); err != nil {
						return false, err
					}
					if len(w.cands) == 0 {
						s.list = s.list[:0]

						return true, nil
					}
					w.keepRowsWithDictCodes(c, s, w.cands)

					return true, nil
				}
				if ref.Count < w.rows {
					valid, err := w.presence(p.path, vec.KindString)
					if err != nil {
						return false, err
					}
					if valid != nil {
						s.list = vec.IndexesAndBitmap(s.list, valid)
						if len(s.list) == 0 {
							return true, nil
						}
					}
				}
				w.cands = append(w.cands[:0], s.list...)
				w.decoded = true
				w.wordsByText++
				if err := w.testCandidates(p, ref, false); err != nil {
					return false, err
				}
				s.list = append(s.list[:0], w.cands...)

				return true, nil
			}
		}
	}
	c, err := w.column(p.path, vec.KindString)
	if err != nil {
		return false, err
	}
	w.wordsByText++
	out := s.list[:0]
	if c != nil {
		m := p.pat.Matcher()
		defer m.Close()
		for _, i := range s.list {
			if c.IsValid(int(i)) && m.Match(c.Bytes(int(i))) {
				out = append(out, i)
			}
		}
	}
	s.list = out
	return true, nil
}

func (w *worker) wordEntriesRuleOut(p *pred, x *part.WordIndex) (bool, error) {
	switch {
	case p.exact:
		if _, ok := x.Find(p.word); !ok && x.CanSettlePrefix(p.word) {
			return true, nil
		}
	case p.prefixed:
		if _, _, lo, hi, ok, err := w.listedPrefix(p); err != nil {
			return false, err
		} else if ok && lo == hi {
			return true, nil
		}
	case p.wordPat:
		if _, _, ids, ok, err := w.listedWordPat(p); err != nil {
			return false, err
		} else if ok && len(ids) == 0 {
			return true, nil
		}
	default:
		for _, tw := range p.tokenWords {
			if _, ok := x.Find(tw); !ok && x.CanSettlePrefix(tw) {
				return true, nil
			}
		}
	}
	if x.IsGrouped() && len(p.tokenWords) >= 2 {
		var idsBuf [8]int
		ids := idsBuf[:0]
		for _, tw := range p.tokenWords {
			if id, ok := x.Find(tw); ok {
				ids = append(ids, id)
			}
		}
		if len(ids) >= 2 {
			nGroups := x.Groups()
			words := vec.BitmapWords(nGroups)
			member := w.entryBitBuf(0, words)
			tmp := w.entryBitBuf(1, words)
			clear(member)
			var one [1]int
			one[0] = ids[0]
			if err := x.OrWordsToGroups(one[:], member); err != nil {
				return false, err
			}
			for _, id := range ids[1:] {
				clear(tmp)
				one[0] = id
				if err := x.OrWordsToGroups(one[:], tmp); err != nil {
					return false, err
				}
				var anyBits uint64
				for i, word := range tmp {
					v := member[i] & word
					member[i] = v
					anyBits |= v
				}
				if anyBits == 0 {
					return true, nil
				}
			}
		}
	}

	return false, nil
}

func (w *worker) keepRowsWithDictCodes(c *vec.Column, s *selection, codes []uint32) {
	list := s.list
	if len(codes) == 1 {
		want := codes[0]
		n := 0
		if codes8 := c.Codes8; len(codes8) > 0 {
			if want <= 0xff {
				w8 := uint8(want)
				for _, r := range list {
					if int(r) < len(codes8) && codes8[r] == w8 {
						list[n] = r
						n++
					}
				}
			}
		} else if codes16 := c.Codes16; len(codes16) > 0 {
			w16 := uint16(want)
			for _, r := range list {
				if int(r) < len(codes16) && codes16[r] == w16 {
					list[n] = r
					n++
				}
			}
		} else {
			wantInt := int(want)
			for _, r := range list {
				if c.Code(int(r)) == wantInt {
					list[n] = r
					n++
				}
			}
		}
		s.list = list[:n]

		return
	}
	maxCode := int(codes[len(codes)-1])
	bits := vec.Bitmap(sized(w.entryBits, vec.BitmapWords(maxCode+1)))
	w.entryBits = bits
	clear(bits)
	for _, code := range codes {
		bits.Set(int(code))
	}
	n := 0
	for _, r := range list {
		if code := c.Code(int(r)); code <= maxCode && bits.Get(code) {
			list[n] = r
			n++
		}
	}
	s.list = list[:n]
}

// matchNotSelected refines a sparse ascending selection s in place for a
// negated OpMatch (predNot{within: within, args: [p]}). When within is true,
// rows without a string at p.path are dropped; when false, they are retained.
func (w *worker) matchNotSelected(p *pred, s *selection, share int, within bool) (bool, error) {
	if !w.toSparseList(s, w.rows/share) {
		return false, nil
	}
	if len(s.list) == 0 {
		return true, nil
	}
	if d, _ := w.dictionary(p.path); d != nil {
		return false, nil
	}
	if w.shared != nil {
		c := w.sharedColumn(p.path, vec.KindString)
		if c == nil {
			if within {
				s.list = s.list[:0]
			}

			return true, nil
		}
		w.wordsByText++
		m := p.pat.Matcher()
		defer m.Close()
		out := s.list[:0]
		for _, r := range s.list {
			ri := int(r)
			if !c.IsValid(ri) {
				if !within {
					out = append(out, r)
				}
			} else if !m.Match(c.Bytes(ri)) {
				out = append(out, r)
			}
		}
		s.list = out

		return true, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		if within {
			s.list = s.list[:0]
		}

		return true, nil
	}
	if ref.Const() {
		matched := p.pat.Match(ref.ConstBytes())
		if !matched {
			if within && ref.Count < w.rows {
				valid, err := w.presence(p.path, vec.KindString)
				if err != nil {
					return false, err
				}
				if valid != nil {
					s.list = vec.IndexesAndBitmap(s.list, valid)
				}
			}

			return true, nil
		}
		if within || ref.Count == w.rows {
			s.list = s.list[:0]

			return true, nil
		}
		valid, err := w.presence(p.path, vec.KindString)
		if err != nil {
			return false, err
		}
		if valid == nil {
			s.list = s.list[:0]

			return true, nil
		}
		out := s.list[:0]
		for _, r := range s.list {
			if !valid.Get(int(r)) {
				out = append(out, r)
			}
		}
		s.list = out

		return true, nil
	}
	if !w.x.scanText && (p.lowerFallback == nil || p.lowerASCIISafe) && ref.SingleToken() && !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub) {
		if within && ref.Count < w.rows {
			valid, err := w.presence(p.path, vec.KindString)
			if err != nil {
				return false, err
			}
			if valid != nil {
				s.list = vec.IndexesAndBitmap(s.list, valid)
			}
		}

		return true, nil
	}
	if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		c := &w.cols[slot]
		w.wordsByText++
		m := p.pat.Matcher()
		defer m.Close()
		out := s.list[:0]
		if c.Layout == vec.Dict {
			n := c.DictLen()
			w.table = sized(w.table, max(n, 256))
			tab := w.table[:n]
			clear(tab)
			for _, r := range s.list {
				ri := int(r)
				if !c.IsValid(ri) {
					if !within {
						out = append(out, r)
					}

					continue
				}
				code := c.Code(ri)
				st := tab[code]
				if st == 0 {
					if !m.Match(c.DictValue(code)) {
						st = 2
					} else {
						st = 1
					}
					tab[code] = st
				}
				if st == 2 {
					out = append(out, r)
				}
			}
		} else {
			for _, r := range s.list {
				ri := int(r)
				if !c.IsValid(ri) {
					if !within {
						out = append(out, r)
					}
				} else if !m.Match(c.Bytes(ri)) {
					out = append(out, r)
				}
			}
		}
		s.list = out

		return true, nil
	}
	if ref.Dict() {
		return w.matchNotSelectedDict(p, ref, s, within)
	}
	if within && ref.Count < w.rows {
		valid, err := w.presence(p.path, vec.KindString)
		if err != nil {
			return false, err
		}
		if valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, valid)
			if len(s.list) == 0 {
				return true, nil
			}
		}
	}
	if within || ref.Count == w.rows {
		if ref.Paged() {
			read, pages, err := w.b.TextOf(ref, s.list, &w.candText)
			if err != nil {
				return false, err
			}
			w.decoded = true
			w.wordsByText++
			w.pagesRead += int64(read)
			w.pagesSkipped += int64(pages - read)
			t := &w.candText
			m := p.pat.Matcher()
			defer m.Close()
			out := s.list[:0]
			for k, r := range s.list {
				if !m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
					out = append(out, r)
				}
			}
			s.list = out

			return true, nil
		}
		if used, err := w.b.PackedTextOf(ref, s.list, &w.candText); err != nil {
			return false, err
		} else if used {
			w.decoded = true
			w.wordsByText++
			t := &w.candText
			m := p.pat.Matcher()
			defer m.Close()
			out := s.list[:0]
			for k, r := range s.list {
				if !m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
					out = append(out, r)
				}
			}
			s.list = out

			return true, nil
		}
	}
	c, err := w.column(p.path, vec.KindString)
	if err != nil {
		return false, err
	}
	w.wordsByText++
	out := s.list[:0]
	if c != nil {
		m := p.pat.Matcher()
		defer m.Close()
		for _, r := range s.list {
			ri := int(r)
			if !c.IsValid(ri) {
				if !within {
					out = append(out, r)
				}
			} else if !m.Match(c.Bytes(ri)) {
				out = append(out, r)
			}
		}
	} else if !within {
		return true, nil
	}
	s.list = out

	return true, nil
}

// matchNotSelectedDict refines s in place for a negated OpMatch against an
// undecoded block-local encDict column, testing only dictionary entries
// referenced by valid rows in s.
func (w *worker) matchNotSelectedDict(p *pred, ref *part.ColumnRef, s *selection, within bool) (bool, error) {
	c, err := w.entryCodes(p.path)
	if err != nil {
		return false, err
	}
	var validRows []uint32
	if c.Valid != nil {
		if within {
			s.list = vec.IndexesAndBitmap(s.list, c.Valid)
			if len(s.list) == 0 {
				w.decoded = true

				return true, nil
			}
			validRows = s.list
		} else {
			w.other = w.other[:0]
			for _, r := range s.list {
				if c.Valid.Get(int(r)) {
					w.other = append(w.other, r)
				}
			}
			if len(w.other) == 0 {
				return true, nil
			}
			validRows = w.other
		}
	} else {
		validRows = s.list
	}
	cands := w.collectDictCodes(c, validRows)
	w.table = sized(w.table, max(int(cands[len(cands)-1])+1, 256))
	tab := w.table
	m := p.pat.Matcher()
	defer m.Close()
	if ref.Paged() {
		read, pages, err := w.b.TextOf(ref, cands, &w.candText)
		if err != nil {
			return false, err
		}
		w.decoded = true
		w.wordsByText++
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		for k, code := range cands {
			if !m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				tab[code] = 1
			} else {
				tab[code] = 0
			}
		}
	} else if used, err := w.b.PackedTextOf(ref, cands, &w.candText); err != nil {
		return false, err
	} else if used {
		w.decoded = true
		w.wordsByText++
		t := &w.candText
		for k, code := range cands {
			if !m.Match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				tab[code] = 1
			} else {
				tab[code] = 0
			}
		}
	} else {
		ok, err := w.b.DecodeEntries(ref, &w.candText)
		if err != nil || !ok {
			return false, cmp.Or(err, part.ErrCorrupt)
		}
		w.decoded = true
		w.wordsByText++
		t := &w.candText
		for _, code := range cands {
			if !m.Match(t.Bytes(int(code))) {
				tab[code] = 1
			} else {
				tab[code] = 0
			}
		}
	}
	out := s.list[:0]
	if c.Valid != nil && !within {
		if len(c.Codes8) != 0 {
			codes := c.Codes8
			for _, r := range s.list {
				if !c.Valid.Get(int(r)) || tab[codes[r]] != 0 {
					out = append(out, r)
				}
			}
		} else {
			codes := c.Codes16
			for _, r := range s.list {
				if !c.Valid.Get(int(r)) || tab[codes[r]] != 0 {
					out = append(out, r)
				}
			}
		}
	} else if len(c.Codes8) != 0 {
		codes := c.Codes8
		for _, r := range s.list {
			if tab[codes[r]] != 0 {
				out = append(out, r)
			}
		}
	} else {
		codes := c.Codes16
		for _, r := range s.list {
			if tab[codes[r]] != 0 {
				out = append(out, r)
			}
		}
	}
	s.list = out

	return true, nil
}

// openStrPred returns the single predStr that a reduces to on the open block,
// or nil when a is not a predStr or has another branch left open by decide.
// This lets evalAnd narrow per-kind Or(OpIn, OpInNum) filters on string-only
// blocks without altering mixed-kind blocks.
func (w *worker) openStrPred(a *pred) *pred {
	if a.kind == predStr {
		return a
	}
	if a.kind != predOr {
		return nil
	}
	var open *pred
	for _, b := range a.args {
		switch w.decide(b) {
		case none:
			continue
		case all:
			return nil
		default:
			if open != nil || b.kind != predStr || b.op == OpMatch {
				return nil
			}
			open = b
		}
	}

	return open
}

// inSelected narrows a sparse selection s in place for an OpIn predicate
// when at most a quarter of the block survives. It reports whether it handled p.
func (w *worker) inSelected(p *pred, s *selection) (bool, error) {
	if !w.toSparseList(s, w.rows/4) {
		return false, nil
	}
	set := p.set

	return w.filterSelectedStrings(p.path, s, func(v []byte) bool {
		_, ok := set[string(v)]

		return ok
	})
}

// inSetSelected narrows a sparse selection s in place for an OpInSet predicate
// (or NOT(OpInSet) when negateAll is true, which retains NULL/missing/non-string
// rows). When negateAll is false it handles encDict columns up to half the block
// via code bitmaps and encFlat/blobPacked columns up to a quarter of the block
// via DecodePackedHex16Rows, PackedTextOf, TextOf, or DecodeRows.
func (w *worker) inSetSelected(p *pred, s *selection, negateAll bool) (bool, error) {
	if negateAll {
		return w.inSetSelectedNegateAll(p, s)
	}
	vs, neg := p.vset, p.not
	if w.shared != nil {
		if !w.toSparseList(s, w.rows/4) {
			return false, nil
		}
		c := w.sharedColumn(p.path, vec.KindString)
		if c == nil {
			s.list = s.list[:0]

			return true, nil
		}
		w.filterDecodedInSet(c, s, vs, neg)

		return true, nil
	}
	ref := w.ref(p.path, vec.KindString)
	if ref == nil {
		s.list = s.list[:0]
		s.kind = selList

		return true, nil
	}
	if slot := p.path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		limit := w.rows / 4
		if w.cols[slot].Layout == vec.Dict {
			limit = (w.rows - 1) / 2
		}
		if !w.toSparseList(s, limit) {
			return false, nil
		}
		w.filterDecodedInSet(&w.cols[slot], s, vs, neg)

		return true, nil
	}
	if ref.Const() {
		if !w.toSparseList(s, w.rows/4) {
			return false, nil
		}
		if vs.ContainsBytes(ref.ConstBytes()) == neg {
			s.list = s.list[:0]

			return true, nil
		}
		if ref.Count < w.rows {
			valid, err := w.presence(p.path, vec.KindString)
			if err != nil {
				return false, err
			}
			if valid != nil {
				s.list = vec.IndexesAndBitmap(s.list, valid)
			}
		}

		return true, nil
	}
	if ref.Dict() {
		if !w.toSparseList(s, (w.rows-1)/2) {
			return false, nil
		}

		return w.inSetSelectedDict(p.path, ref, s, vs, neg)
	}
	if !w.toSparseList(s, w.rows/4) {
		return false, nil
	}
	if len(s.list) == 0 {
		return true, nil
	}
	if ref.Shared() || ref.SharedResidual() || ref.Timed() {
		if err := w.b.DecodeRows(ref, s.list, &w.candText); err != nil {
			return false, err
		}
		w.decoded = true
		w.filterDecodedInSet(&w.candText, s, vs, neg)

		return true, nil
	}
	if ref.Count < w.rows {
		valid, err := w.presence(p.path, vec.KindString)
		if err != nil {
			return false, err
		}
		if valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, valid)
			if len(s.list) == 0 {
				return true, nil
			}
		}
	}
	if ref.Paged() || ref.Blob() {
		read, pages, err := w.b.TextOf(ref, s.list, &w.candText)
		if err != nil {
			return false, err
		}
		w.decoded = true
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		out := s.list[:0]
		for k, r := range s.list {
			if vs.ContainsBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]) != neg {
				out = append(out, r)
			}
		}
		s.list = out

		return true, nil
	}
	if ok, err := w.b.DecodePackedHex16Rows(ref, s.list, &w.hexRows); err != nil {
		return false, err
	} else if ok {
		w.decoded = true
		hr := &w.hexRows
		out := s.list[:0]
		if !hr.HasEmpty {
			vals := hr.Values
			if !neg {
				if !vs.HasHex() {
					s.list = out

					return true, nil
				}
				for k, r := range s.list {
					v := vals[k]
					if vs.ContainsHex16(v[0], v[1]) {
						out = append(out, r)
					}
				}
			} else {
				if !vs.HasHex() {
					return true, nil
				}
				for k, r := range s.list {
					v := vals[k]
					if !vs.ContainsHex16(v[0], v[1]) {
						out = append(out, r)
					}
				}
			}
		} else {
			vals := hr.Values
			empty := hr.Empty
			emptyMatch := vs.ContainsEmpty() != neg
			for k, r := range s.list {
				var keep bool
				if empty[k] != 0 {
					keep = emptyMatch
				} else {
					v := vals[k]
					keep = vs.ContainsHex16(v[0], v[1]) != neg
				}
				if keep {
					out = append(out, r)
				}
			}
		}
		s.list = out

		return true, nil
	}
	if used, err := w.b.PackedTextOf(ref, s.list, &w.candText); err != nil {
		return false, err
	} else if used {
		w.decoded = true
		t := &w.candText
		out := s.list[:0]
		for k, r := range s.list {
			if vs.ContainsBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]) != neg {
				out = append(out, r)
			}
		}
		s.list = out

		return true, nil
	}
	if err := w.b.DecodeRows(ref, s.list, &w.candText); err != nil {
		return false, err
	}
	w.decoded = true
	w.filterDecodedInSet(&w.candText, s, vs, neg)

	return true, nil
}

// inSetSelectedNegateAll refines a sparse ascending selection s in place for
// NOT(OpInSet), retaining NULL, missing, and non-string rows.
func (w *worker) inSetSelectedNegateAll(p *pred, s *selection) (bool, error) {
	if !w.toSparseList(s, w.rows/4) {
		return false, nil
	}
	if len(s.list) == 0 {
		return true, nil
	}
	vs := p.vset
	if w.shared == nil {
		ref := w.ref(p.path, vec.KindString)
		if ref == nil {
			return true, nil
		}
		slot := p.path*kindSlots + int(vec.KindString) - 1
		if w.state[slot] != slotDecoded && !ref.Const() {
			ok, err := w.b.DecodePackedHex16(ref, &w.hexCol)
			if err != nil {
				return false, err
			}
			if ok {
				w.decoded = true
				hc := &w.hexCol
				out := s.list[:0]
				switch hc.Layout {
				case vec.Const:
					var hit bool
					if hc.HasEmpty {
						hit = vs.ContainsEmpty()
					} else {
						hit = vs.ContainsHex16(hc.Values[0][0], hc.Values[0][1])
					}
					matchVal := !hit
					if hc.Valid == nil {
						if !matchVal {
							s.list = s.list[:0]
						}

						return true, nil
					}
					for _, r := range s.list {
						if !hc.Valid.Get(int(r)) || matchVal {
							out = append(out, r)
						}
					}
					s.list = out

					return true, nil
				case vec.Dict:
					if len(s.list) <= len(hc.Values) {
						for _, r := range s.list {
							ri := int(r)
							if !hc.IsValid(ri) {
								out = append(out, r)

								continue
							}
							code := hc.Code(ri)
							var hit bool
							if hc.HasEmpty {
								if code == 0 {
									hit = vs.ContainsEmpty()
								} else {
									k := hc.Values[code-1]
									hit = vs.ContainsHex16(k[0], k[1])
								}
							} else {
								k := hc.Values[code]
								hit = vs.ContainsHex16(k[0], k[1])
							}
							if !hit {
								out = append(out, r)
							}
						}
						s.list = out

						return true, nil
					}
					off := 0
					if hc.HasEmpty {
						off = 1
					}
					n := len(hc.Values) + off
					w.table = sized(w.table, max(n, 256))
					table := w.table
					clear(table[:n])
					if hc.HasEmpty && !vs.ContainsEmpty() {
						table[0] = 1
					}
					if !vs.HasHex() {
						for j := range hc.Values {
							table[j+off] = 1
						}
					} else {
						minHex, maxHex := vs.MinHex(), vs.MaxHex()
						for j, k := range hc.Values {
							var hit bool
							if part.CompareHex16(k, minHex) >= 0 {
								if part.CompareHex16(k, maxHex) > 0 {
									for rem := j; rem < len(hc.Values); rem++ {
										table[rem+off] = 1
									}

									break
								}
								hit = vs.ContainsHex16(k[0], k[1])
							}
							if !hit {
								table[j+off] = 1
							}
						}
					}
					for _, r := range s.list {
						ri := int(r)
						if !hc.IsValid(ri) || table[hc.Code(ri)] != 0 {
							out = append(out, r)
						}
					}
					s.list = out

					return true, nil
				default:
					for _, r := range s.list {
						ri := int(r)
						if !hc.IsValid(ri) {
							out = append(out, r)

							continue
						}
						var hit bool
						if hc.Empty != nil && hc.Empty.Get(ri) {
							hit = vs.ContainsEmpty()
						} else {
							k := hc.Values[ri]
							hit = vs.ContainsHex16(k[0], k[1])
						}
						if !hit {
							out = append(out, r)
						}
					}
					s.list = out

					return true, nil
				}
			}
		}
	}
	c, err := w.column(p.path, vec.KindString)
	if err != nil {
		return false, err
	}
	if c == nil {
		return true, nil
	}
	out := s.list[:0]
	for _, r := range s.list {
		ri := int(r)
		if !c.IsValid(ri) || !vs.ContainsBytes(c.Bytes(ri)) {
			out = append(out, r)
		}
	}
	s.list = out

	return true, nil
}

// collectDictCodes marks every dictionary code referenced by rows in a stack
// or worker bitmap and returns the strictly ascending unique codes in w.cands.
func (w *worker) collectDictCodes(c *vec.Column, rows []uint32) []uint32 {
	if len(c.Codes8) != 0 {
		var bits [4]uint64
		codes := c.Codes8
		for _, r := range rows {
			code := codes[r]
			bits[code>>6] |= 1 << (code & 63)
		}
		w.cands = vec.Bitmap(bits[:]).AppendSet(w.cands[:0])

		return w.cands
	}
	codes := c.Codes16
	var maxCode uint16
	for _, r := range rows {
		if code := codes[r]; code > maxCode {
			maxCode = code
		}
	}
	w.entryBits = sized(w.entryBits, vec.BitmapWords(int(maxCode)+1))
	clear(w.entryBits)
	eb := w.entryBits
	for _, r := range rows {
		code := codes[r]
		eb[code>>6] |= 1 << (code & 63)
	}
	w.cands = eb.AppendSet(w.cands[:0])

	return w.cands
}

// inSetSelectedDict narrows s in place against a block-local encDict column,
// decoding codes, marking referenced entries in a bitmap, and probing vs only
// for referenced entries.
func (w *worker) inSetSelectedDict(path int, ref *part.ColumnRef, s *selection, vs *ValueSet, neg bool) (bool, error) {
	if len(s.list) == 0 {
		return true, nil
	}
	c, err := w.entryCodes(path)
	if err != nil {
		return false, err
	}
	if c.Valid != nil {
		s.list = vec.IndexesAndBitmap(s.list, c.Valid)
		if len(s.list) == 0 {
			w.decoded = true

			return true, nil
		}
	}
	cands := w.collectDictCodes(c, s.list)
	w.table = sized(w.table, max(int(cands[len(cands)-1])+1, 256))
	tab := w.table
	matched := 0

	switch {
	case !ref.Paged():
		if ok, err := w.b.DecodePackedHex16Rows(ref, cands, &w.hexRows); err != nil {
			return false, err
		} else if ok {
			w.decoded = true
			hr := &w.hexRows
			vals := hr.Values
			if !hr.HasEmpty {
				for k, code := range cands {
					v := vals[k]
					if vs.ContainsHex16(v[0], v[1]) != neg {
						tab[code] = 1
						matched++
					} else {
						tab[code] = 0
					}
				}
			} else {
				empty := hr.Empty
				emptyMatch := vs.ContainsEmpty() != neg
				for k, code := range cands {
					var keep bool
					if empty[k] != 0 {
						keep = emptyMatch
					} else {
						v := vals[k]
						keep = vs.ContainsHex16(v[0], v[1]) != neg
					}
					if keep {
						tab[code] = 1
						matched++
					} else {
						tab[code] = 0
					}
				}
			}

			break
		}
		if used, err := w.b.PackedTextOf(ref, cands, &w.candText); err != nil {
			return false, err
		} else if used {
			w.decoded = true
			t := &w.candText
			for k, code := range cands {
				if vs.ContainsBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]) != neg {
					tab[code] = 1
					matched++
				} else {
					tab[code] = 0
				}
			}

			break
		}
		ok, err := w.b.DecodeEntries(ref, &w.candText)
		if err != nil || !ok {
			return false, cmp.Or(err, part.ErrCorrupt)
		}
		w.decoded = true
		t := &w.candText
		for _, code := range cands {
			if vs.ContainsBytes(t.Bytes(int(code))) != neg {
				tab[code] = 1
				matched++
			} else {
				tab[code] = 0
			}
		}
	default:
		read, pages, err := w.b.TextOf(ref, cands, &w.candText)
		if err != nil {
			return false, err
		}
		w.decoded = true
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		for k, code := range cands {
			if vs.ContainsBytes(t.Data[t.Offsets[k]:t.Offsets[k+1]]) != neg {
				tab[code] = 1
				matched++
			} else {
				tab[code] = 0
			}
		}
	}

	if matched == 0 {
		s.list = s.list[:0]

		return true, nil
	}
	if matched == len(cands) {
		return true, nil
	}
	out := s.list[:0]
	if len(c.Codes8) != 0 {
		codes := c.Codes8
		for _, r := range s.list {
			if tab[codes[r]] != 0 {
				out = append(out, r)
			}
		}
	} else {
		codes := c.Codes16
		for _, r := range s.list {
			if tab[codes[r]] != 0 {
				out = append(out, r)
			}
		}
	}
	s.list = out

	return true, nil
}

// filterDecodedInSet refines s in place against an already-decoded string
// column for OpInSet without allocating a closure.
func (w *worker) filterDecodedInSet(c *vec.Column, s *selection, vs *ValueSet, neg bool) {
	switch c.Layout {
	case vec.Const:
		if vs.ContainsBytes(c.DictValue(0)) == neg {
			s.list = s.list[:0]

			return
		}
		if c.Valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, c.Valid)
		}
	case vec.Dict:
		n := c.DictLen()
		w.table = sized(w.table, max(n, 256))
		tab := w.table[:n]
		clear(tab)
		out := s.list[:0]
		for _, r := range s.list {
			ri := int(r)
			if !c.IsValid(ri) {
				continue
			}
			code := c.Code(ri)
			st := tab[code]
			if st == 0 {
				if vs.ContainsBytes(c.DictValue(code)) != neg {
					st = 2
				} else {
					st = 1
				}
				tab[code] = st
			}
			if st == 2 {
				out = append(out, r)
			}
		}
		s.list = out
	default:
		out := s.list[:0]
		for _, r := range s.list {
			ri := int(r)
			if c.IsValid(ri) && (vs.ContainsBytes(c.Data[c.Offsets[ri]:c.Offsets[ri+1]]) != neg) {
				out = append(out, r)
			}
		}
		s.list = out
	}
}

// filterSelectedStrings refines an ascending listed selection s in place
// against the string column at path using match, reading only the selected
// rows where the column's encoding supports it (const, shared, paged,
// blobPacked, timed, and dictionary codes).
func (w *worker) filterSelectedStrings(path int, s *selection, match func([]byte) bool) (bool, error) {
	if len(s.list) == 0 {
		return true, nil
	}
	if w.shared != nil {
		c := w.sharedColumn(path, vec.KindString)
		if c == nil {
			s.list = s.list[:0]

			return true, nil
		}
		w.filterDecodedStrings(c, s, match)

		return true, nil
	}
	ref := w.ref(path, vec.KindString)
	if ref == nil {
		s.list = s.list[:0]

		return true, nil
	}
	if slot := path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		w.filterDecodedStrings(&w.cols[slot], s, match)

		return true, nil
	}
	if ref.Const() {
		if !match(ref.ConstBytes()) {
			s.list = s.list[:0]

			return true, nil
		}
		if ref.Count < w.rows {
			valid, err := w.presence(path, vec.KindString)
			if err != nil {
				return false, err
			}
			if valid != nil {
				s.list = vec.IndexesAndBitmap(s.list, valid)
			}
		}

		return true, nil
	}
	if ref.Shared() || ref.SharedResidual() || ref.Timed() {
		if err := w.b.DecodeRows(ref, s.list, &w.candText); err != nil {
			return false, err
		}
		w.decoded = true
		w.filterDecodedStrings(&w.candText, s, match)

		return true, nil
	}
	if ref.Dict() {
		return w.filterSelectedDict(path, ref, s, match)
	}
	if ref.Paged() || ref.Blob() {
		if ref.Count < w.rows {
			valid, err := w.presence(path, vec.KindString)
			if err != nil {
				return false, err
			}
			if valid != nil {
				s.list = vec.IndexesAndBitmap(s.list, valid)
				if len(s.list) == 0 {
					return true, nil
				}
			}
		}
		read, pages, err := w.b.TextOf(ref, s.list, &w.candText)
		if err != nil {
			return false, err
		}
		w.decoded = true
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		out := s.list[:0]
		for k, r := range s.list {
			if match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				out = append(out, r)
			}
		}
		s.list = out

		return true, nil
	}
	// Try indexed packed reads on encFlat + blobPacked without decoding the
	// entire column.
	if ref.Count < w.rows {
		valid, err := w.presence(path, vec.KindString)
		if err != nil {
			return false, err
		}
		if valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, valid)
			if len(s.list) == 0 {
				return true, nil
			}
		}
	}
	if used, err := w.b.PackedTextOf(ref, s.list, &w.candText); err != nil {
		return false, err
	} else if used {
		w.decoded = true
		t := &w.candText
		out := s.list[:0]
		for k, r := range s.list {
			if match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				out = append(out, r)
			}
		}
		s.list = out

		return true, nil
	}
	c, err := w.column(path, vec.KindString)
	if err != nil {
		return false, err
	}
	if c == nil {
		s.list = s.list[:0]

		return true, nil
	}
	w.filterDecodedStrings(c, s, match)

	return true, nil
}

// filterSelectedDict refines s in place against a block-local dictionary
// column, decoding and probing only the dictionary entries referenced by s.
func (w *worker) filterSelectedDict(path int, ref *part.ColumnRef, s *selection, match func([]byte) bool) (bool, error) {
	c, err := w.entryCodes(path)
	if err != nil {
		return false, err
	}
	if c.Valid != nil {
		s.list = vec.IndexesAndBitmap(s.list, c.Valid)
		if len(s.list) == 0 {
			w.decoded = true

			return true, nil
		}
	}
	cands := w.collectDictCodes(c, s.list)
	w.table = sized(w.table, max(int(cands[len(cands)-1])+1, 256))
	tab := w.table
	if ref.Paged() {
		read, pages, err := w.b.TextOf(ref, cands, &w.candText)
		if err != nil {
			return false, err
		}
		w.decoded = true
		w.pagesRead += int64(read)
		w.pagesSkipped += int64(pages - read)
		t := &w.candText
		for k, code := range cands {
			if match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				tab[code] = 1
			} else {
				tab[code] = 0
			}
		}
	} else if used, err := w.b.PackedTextOf(ref, cands, &w.candText); err != nil {
		return false, err
	} else if used {
		w.decoded = true
		t := &w.candText
		for k, code := range cands {
			if match(t.Data[t.Offsets[k]:t.Offsets[k+1]]) {
				tab[code] = 1
			} else {
				tab[code] = 0
			}
		}
	} else {
		ok, err := w.b.DecodeEntries(ref, &w.candText)
		if err != nil || !ok {
			return false, cmp.Or(err, part.ErrCorrupt)
		}
		w.decoded = true
		t := &w.candText
		for _, code := range cands {
			if match(t.Bytes(int(code))) {
				tab[code] = 1
			} else {
				tab[code] = 0
			}
		}
	}
	out := s.list[:0]
	if len(c.Codes8) != 0 {
		codes := c.Codes8
		for _, r := range s.list {
			if tab[codes[r]] != 0 {
				out = append(out, r)
			}
		}
	} else {
		codes := c.Codes16
		for _, r := range s.list {
			if tab[codes[r]] != 0 {
				out = append(out, r)
			}
		}
	}
	s.list = out

	return true, nil
}

// filterDecodedStrings refines s in place against an already-decoded string
// column, probing each referenced dictionary code at most once.
func (w *worker) filterDecodedStrings(c *vec.Column, s *selection, match func([]byte) bool) {
	switch c.Layout {
	case vec.Const:
		if !match(c.DictValue(0)) {
			s.list = s.list[:0]

			return
		}
		if c.Valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, c.Valid)
		}
	case vec.Dict:
		n := c.DictLen()
		w.table = sized(w.table, max(n, 256))
		tab := w.table[:n]
		clear(tab)
		out := s.list[:0]
		for _, r := range s.list {
			ri := int(r)
			if !c.IsValid(ri) {
				continue
			}
			code := c.Code(ri)
			st := tab[code]
			if st == 0 {
				if match(c.DictValue(code)) {
					st = 2
				} else {
					st = 1
				}
				tab[code] = st
			}
			if st == 2 {
				out = append(out, r)
			}
		}
		s.list = out
	default:
		out := s.list[:0]
		for _, r := range s.list {
			ri := int(r)
			if c.IsValid(ri) && match(c.Data[c.Offsets[ri]:c.Offsets[ri+1]]) {
				out = append(out, r)
			}
		}
		s.list = out
	}
}

// intersect keeps in acc the rows that other selects too.
func (w *worker) intersect(acc, other *selection) {
	switch {
	case acc.kind == selList && other.kind == selList:
		n, j := 0, 0
		for _, r := range acc.list {
			for j < len(other.list) && other.list[j] < r {
				j++
			}
			if j < len(other.list) && other.list[j] == r {
				acc.list[n] = r
				n++
			}
		}
		acc.list = acc.list[:n]
	case acc.kind == selList && other.kind == selBits:
		acc.list = vec.IndexesAndBitmap(acc.list, other.bits)
	case acc.kind == selBits && other.kind == selList:
		other.list = vec.IndexesAndBitmap(other.list, acc.bits)
		*acc, *other = *other, *acc
	case acc.kind == selBits && other.kind == selBits:
		for i, word := range other.bits {
			acc.bits[i] &= word
		}
	case acc.kind == selList && other.kind == selMask:
		acc.list = vec.IndexesAndMask(acc.list, other.mask)
	case acc.kind == selMask && other.kind == selList:
		other.list = vec.IndexesAndMask(other.list, acc.mask)
		*acc, *other = *other, *acc
	case acc.kind == selMask && other.kind == selBits:
		vec.MaskAndBitmap(acc.mask, other.bits)
	case acc.kind == selBits && other.kind == selMask:
		vec.MaskAndBitmap(other.mask, acc.bits)
		*acc, *other = *other, *acc
	default:
		vec.MaskAnd(acc.mask, acc.mask, other.mask)
	}
}

func (w *worker) empty(s *selection) bool {
	switch s.kind {
	case selList:
		return len(s.list) == 0
	case selBits:
		for _, word := range s.bits {
			if word != 0 {
				return false
			}
		}

		return true
	default:
		return vec.MaskCount(s.mask) == 0
	}
}

func (w *worker) evalOr(p *pred, depth int) (verdict, error) {
	for _, a := range p.args {
		if err := w.x.check(); err != nil {
			return none, err
		}
		if w.decide(a) == all {
			return all, nil
		}
	}
	if v, ok, err := w.evalDictEntry(p, depth); ok || err != nil {
		return v, err
	}
	if v, ok, err := w.evalGroupWords(p, depth); ok || err != nil {
		return v, err
	}
	acc, next := &w.sels[depth], &w.sels[depth+1]
	have := false
	// done marks the arguments evaluated with their group of words.
	var done uint64
	if !w.blockHasRest {
		for g := range p.words {
			if err := w.x.check(); err != nil {
				return none, err
			}
			target := depth
			if have {
				target = depth + 1
			}
			v, ok, err := w.evalWordGroup(p, &p.words[g], target)
			if err != nil || v == all {
				return v, err
			}
			if !ok {
				continue
			}
			for _, i := range p.words[g].args {
				done |= 1 << i
			}
			switch {
			case v == none:
			case !have:
				have = true
			default:
				w.unite(acc, next)
			}
		}
	}
	for i, a := range p.args {
		if err := w.x.check(); err != nil {
			return none, err
		}
		if done&(1<<i) != 0 || w.decide(a) == none {
			continue
		}
		target := depth
		if have {
			target = depth + 1
		}
		v, err := w.eval(a, target)
		switch {
		case err != nil:
			return none, err
		case v == all:
			return all, nil
		case v == none:
		case !have:
			have = true
		default:
			w.unite(acc, next)
		}
	}
	if !have {
		return none, nil
	}

	return some, nil
}

// count returns the number of rows s selects.
func (w *worker) count(s *selection) int {
	switch s.kind {
	case selList:
		return len(s.list)
	case selBits:
		return s.bits.Count()
	default:
		return vec.MaskCount(s.mask)
	}
}

// evalWordGroup evaluates a same-column ASCII word disjunction group g of p.
// It evaluates listed (WordIndex) words first into a compact entry or row
// bitset, skips text decoding when listed words already cover the block, and
// scans only the surviving unlisted words (liveMask) in one pass while skipping
// already-matched entries or rows.
func (w *worker) evalWordGroup(p *pred, g *wordPass, depth int) (verdict, bool, error) {
	if w.shared != nil {
		return none, false, nil
	}
	if d, _ := w.dictionary(g.path); d != nil {
		return none, false, nil
	}
	var listedBuf [16]int
	listedIDs := listedBuf[:0]
	var x *part.WordIndex
	var liveMask uint64
	listedArgs, liveCount := 0, 0
	for k, i := range g.args {
		a := p.args[i]
		if w.decide(a) == none {
			continue
		}
		if !g.substrings {
			wx, id, ok, err := w.listedWord(a)
			if err != nil {
				return none, true, err
			}
			if ok {
				if id < 0 {
					continue
				}
				if wx.Rows(id) == w.rows {
					return all, true, nil
				}
				x = wx
				listedArgs++
				if !slices.Contains(listedIDs, id) {
					listedIDs = append(listedIDs, id)
				}

				continue
			}
		}
		liveMask |= uint64(1) << k
		liveCount++
	}
	if listedArgs == 0 && liveCount == 0 {
		return none, true, nil
	}
	if listedArgs+liveCount == 1 {
		return none, false, nil
	}
	if len(listedIDs) > 0 {
		if x.Entries() {
			n := x.Universe()
			w.entryBits = sized(w.entryBits, vec.BitmapWords(n))
			clear(w.entryBits)
			w.wordsByList += int64(listedArgs)
			w.decoded = true
			if err := x.OrWords(listedIDs, w.entryBits); err != nil {
				return none, true, err
			}
			if w.entryBits.Count() == n {
				if ref := w.ref(g.path, vec.KindString); ref != nil && ref.Count == w.rows {
					return all, true, nil
				}
				valid, err := w.presence(g.path, vec.KindString)
				if err != nil {
					return none, true, err
				}
				if valid == nil {
					return all, true, nil
				}
				vec.MaskFromBitmap(w.mask(depth), valid)

				return some, true, nil
			}
			if liveCount == 0 {
				c, err := w.entryCodes(g.path)
				if err != nil {
					return none, true, err
				}

				return w.entryBitsRows(c, n, w.entryBits, depth), true, nil
			}
			slot := g.path*kindSlots + int(vec.KindString) - 1
			if ref := w.ref(g.path, vec.KindString); !w.x.scanText && w.state[slot] != slotDecoded && ref != nil && ref.HasPageFilter() {
				if _, _, _, err := w.scanWordGroupPages(p, g, ref, liveMask); err != nil {
					return none, true, err
				}
				w.wordsByText += int64(liveCount)
				for _, e := range w.idx2 {
					w.entryBits.Set(int(e))
				}
				c, err := w.entryCodes(g.path)
				if err != nil {
					return none, true, err
				}

				return w.entryBitsRows(c, n, w.entryBits, depth), true, nil
			}
			c, err := w.column(g.path, vec.KindString)
			if err != nil || c == nil {
				return none, true, err
			}
			if c.Layout != vec.Dict || c.DictLen() != n {
				return none, true, part.ErrCorrupt
			}
			w.wordsByText += int64(liveCount)
			g.words.OrHoldersMask(w.entryBits, c.Offsets[:n+1], c.Data, liveMask)

			return w.entryBitsRows(c, n, w.entryBits, depth), true, nil
		}
		rowBits := w.bits(depth)
		clear(rowBits)
		w.wordsByList += int64(listedArgs)
		w.decoded = true
		if err := x.OrWords(listedIDs, rowBits); err != nil {
			return none, true, err
		}
		if liveCount > 0 {
			matched := rowBits.Count()
			if matched == w.rows {
				return all, true, nil
			}
			if ref := w.ref(g.path, vec.KindString); ref == nil || matched < ref.Count {
				slot := g.path*kindSlots + int(vec.KindString) - 1
				if !w.x.scanText && w.state[slot] != slotDecoded && ref != nil && ref.HasPageFilter() {
					if _, _, _, err := w.scanWordGroupPages(p, g, ref, liveMask); err != nil {
						return none, true, err
					}
					w.wordsByText += int64(liveCount)
					if len(w.idx2) > 0 {
						if ref.Count == w.rows {
							for _, r := range w.idx2 {
								rowBits.Set(int(r))
							}
						} else {
							valid, err := w.presence(g.path, vec.KindString)
							if err != nil {
								return none, true, err
							}
							if valid != nil {
								w.anyRows = valid.AppendSet(w.anyRows[:0])
								for _, v := range w.idx2 {
									rowBits.Set(int(w.anyRows[v]))
								}
							} else {
								for _, r := range w.idx2 {
									rowBits.Set(int(r))
								}
							}
						}
					}
				} else {
					c, err := w.column(g.path, vec.KindString)
					if err != nil || c == nil {
						return none, true, err
					}
					if c.Layout != vec.Flat {
						return none, true, part.ErrCorrupt
					}
					w.wordsByText += int64(liveCount)
					g.words.OrHoldersMask(rowBits, c.Offsets[:c.Rows+1], c.Data, liveMask)
					if c.Valid != nil {
						for i, v := range c.Valid {
							rowBits[i] &= v
						}
					}
				}
			}
		}
		switch rowBits.Count() {
		case 0:
			return none, true, nil
		case w.rows:
			return all, true, nil
		}

		return some, true, nil
	}

	if !g.substrings {
		slot := g.path*kindSlots + int(vec.KindString) - 1
		if ref := w.ref(g.path, vec.KindString); !w.x.scanText && w.state[slot] != slotDecoded && ref != nil && ref.HasPageFilter() {
			_, _, values, err := w.scanWordGroupPages(p, g, ref, liveMask)
			if err != nil {
				return none, true, err
			}
			w.wordsByText += int64(liveCount)

			return w.pageFilteredVerdict(g.path, ref, values, depth)
		}
	}

	c, err := w.column(g.path, vec.KindString)
	if err != nil || c == nil {
		return none, true, err
	}
	w.wordsByText += int64(liveCount)
	switch c.Layout {
	case vec.Const:
		if g.words.Holds(c.DictValue(0), liveMask, liveMask) == 0 {
			return none, true, nil
		}

		return w.present(c, depth), true, nil
	case vec.Dict:
		n := c.DictLen()
		w.entryBits = sized(w.entryBits, vec.BitmapWords(n))
		clear(w.entryBits)
		g.words.OrHoldersMask(w.entryBits, c.Offsets[:n+1], c.Data, liveMask)

		return w.entryBitsRows(c, n, w.entryBits, depth), true, nil
	}
	rowBits := w.bits(depth)
	clear(rowBits)
	g.words.OrHoldersMask(rowBits, c.Offsets[:c.Rows+1], c.Data, liveMask)
	if c.Valid != nil {
		for i, v := range c.Valid {
			rowBits[i] &= v
		}
	}
	switch rowBits.Count() {
	case 0:
		return none, true, nil
	case w.rows:
		return all, true, nil
	}

	return some, true, nil
}

// entryBitsRows selects the rows of c, a column with a dictionary of n entries,
// whose code is set in entries (bits >= n must be clear).
func (w *worker) entryBitsRows(c *vec.Column, n int, entries vec.Bitmap, depth int) verdict {
	matched := entries.Count()
	switch {
	case matched == 0:
		return none
	case matched == n:
		return w.present(c, depth)
	}
	w.table = sized(w.table, max(n, 256))
	table := w.table
	clear(table)
	for wi, word := range entries {
		base := wi << 6
		for word != 0 {
			table[base+bits.TrailingZeros64(word)] = 0xFF
			word &= word - 1
		}
	}
	m := w.mask(depth)
	if len(c.Codes8) != 0 {
		tbl := table
		if n <= 64 {
			tbl = table[:n]
		}
		vec.MaskLookup8(m, c.Codes8, tbl)
	} else {
		vec.MaskLookup16(m, c.Codes16, table)
	}
	// Rows without a value are decoded as code 0.
	if c.Valid != nil && table[0] != 0 {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some
}

// entryRows selects the rows of c, a column with a dictionary of n entries,
// whose code is among the ascending entries.
func (w *worker) entryRows(c *vec.Column, n int, entries []uint32, depth int) verdict {
	switch {
	case len(entries) == 0:
		return none
	case len(entries) == n && c.Valid == nil:
		return all
	}
	w.table = sized(w.table, max(n, 256))
	table := w.table
	clear(table)
	for _, code := range entries {
		table[code] = 0xFF
	}
	m := w.mask(depth)
	if len(c.Codes8) != 0 {
		tbl := table
		if n <= 64 {
			tbl = table[:n]
		}
		vec.MaskLookup8(m, c.Codes8, tbl)
	} else {
		vec.MaskLookup16(m, c.Codes16, table)
	}
	// Rows without a value are decoded as code 0.
	if c.Valid != nil && table[0] != 0 {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some
}

// unite adds to acc the rows that other selects.
func (w *worker) unite(acc, other *selection) {
	if acc.kind != selMask && other.kind != selMask {
		if acc.kind == selList && other.kind == selBits {
			*acc, *other = *other, *acc
		}
		w.toBits(acc)
		if other.kind == selList {
			for _, r := range other.list {
				acc.bits[r>>6] |= 1 << (r & 63)
			}
		} else {
			for i, word := range other.bits {
				acc.bits[i] |= word
			}
		}

		return
	}
	w.toMask(acc)
	w.toMask(other)
	vec.MaskOr(acc.mask, acc.mask, other.mask)
}

// present selects the rows of c that hold a value.
func (w *worker) present(c *vec.Column, depth int) verdict {
	if c.Valid == nil {
		return all
	}
	vec.MaskFromBitmap(w.mask(depth), c.Valid)

	return some
}

// evalEmptyStr evaluates path == "" (wantEq) or path != "" (!wantEq) from
// length-only string decoding without decompressing text pages, emitting
// selList directly so downstream consumers skip MaskIndexes.
func (w *worker) evalEmptyStr(path int, wantEq bool, depth int) (verdict, bool, error) {
	lc, err := w.stringLengths(path)
	if err != nil || lc == nil {
		return none, false, err
	}
	if lc.Layout == vec.Const {
		if (lc.Ints[0] == 0) == wantEq {
			return w.present(lc, depth), true, nil
		}

		return none, true, nil
	}
	lens := lc.Ints[:w.rows]
	if len(lens) == 0 {
		return none, true, nil
	}
	s := &w.sels[depth]
	list := sized(s.list, len(lens))
	s.list = list
	k := 0
	if lc.Valid == nil {
		if wantEq {
			for i, l := range lens {
				list[k] = uint32(i)
				if l == 0 {
					k++
				}
			}
		} else {
			for i, l := range lens {
				list[k] = uint32(i)
				if l != 0 {
					k++
				}
			}
		}
	} else {
		sv := lc.Valid
		for wi, word := range sv {
			base := wi << 6
			if wantEq {
				for word != 0 {
					r := base + bits.TrailingZeros64(word)
					word &= word - 1
					list[k] = uint32(r)
					if lens[r] == 0 {
						k++
					}
				}
			} else {
				for word != 0 {
					r := base + bits.TrailingZeros64(word)
					word &= word - 1
					list[k] = uint32(r)
					if lens[r] != 0 {
						k++
					}
				}
			}
		}
	}
	if k == 0 {
		s.list = list[:0]

		return none, true, nil
	}
	if k == len(lens) {
		s.list = list[:0]

		return all, true, nil
	}
	s.list = list[:k]
	s.kind = selList

	return some, true, nil
}

// filterSelectedEmptyStr narrows an ascending listed selection s in place for
// path == "" (wantEq) or path != "" (!wantEq) using length-only decoding.
func (w *worker) filterSelectedEmptyStr(path int, wantEq bool, s *selection) (bool, error) {
	if w.shared != nil || !w.useLengths(path) {
		return false, nil
	}
	if slot := path*kindSlots + int(vec.KindString) - 1; w.state[slot] == slotDecoded {
		return false, nil
	}
	lc, err := w.stringLengths(path)
	if err != nil || lc == nil {
		return false, err
	}
	if lc.Layout == vec.Const {
		if (lc.Ints[0] == 0) != wantEq {
			s.list = s.list[:0]

			return true, nil
		}
		if lc.Valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, lc.Valid)
		}

		return true, nil
	}
	lens := lc.Ints
	out := s.list[:0]
	if lc.Valid == nil {
		if wantEq {
			for _, r := range s.list {
				if lens[r] == 0 {
					out = append(out, r)
				}
			}
		} else {
			for _, r := range s.list {
				if lens[r] != 0 {
					out = append(out, r)
				}
			}
		}
	} else {
		sv := lc.Valid
		if wantEq {
			for _, r := range s.list {
				if sv[r>>6]&(1<<(r&63)) != 0 && lens[r] == 0 {
					out = append(out, r)
				}
			}
		} else {
			for _, r := range s.list {
				if sv[r>>6]&(1<<(r&63)) != 0 && lens[r] != 0 {
					out = append(out, r)
				}
			}
		}
	}
	s.list = out

	return true, nil
}

func (w *worker) evalStrEq(p *pred, depth int) (verdict, error) {
	if w.shared == nil {
		ref := w.ref(p.path, vec.KindString)
		if ref == nil {
			return none, nil
		}
		if !ref.Const() {
			if v := p.decideStrBounds(ref); v != some {
				if v == none || ref.Count == w.rows {
					return v, nil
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
			if !w.x.scanText && !ref.MayEqualBytes(p.lit.Bytes) {
				return none, nil
			}
		}
	}
	want := p.lit.Bytes
	if len(want) == 0 && w.shared == nil && w.useLengths(p.path) {
		if s := p.path*kindSlots + int(vec.KindString) - 1; w.state[s] != slotDecoded {
			if v, ok, err := w.evalEmptyStr(p.path, true, depth); ok || err != nil {
				return v, err
			}
		}
	}
	// A column of identifiers that is not decoded yet is searched in the
	// form it is stored in.
	if s := p.path*kindSlots + int(vec.KindString) - 1; w.shared == nil && w.state[s] != slotDecoded {
		if ref := w.ref(p.path, vec.KindString); ref != nil && !ref.Const() {
			found, ok, err := w.b.FindEqual(ref, want, w.idx2[:0])
			if err != nil {
				return none, err
			}
			if w.idx2 = found; ok {
				w.decoded = true
				if len(found) == 0 {
					return none, nil
				}
				m := w.mask(depth)
				clear(m)
				for _, row := range found {
					m[row] = 0xFF
				}

				return some, nil
			}
		}
	}
	c, err := w.column(p.path, vec.KindString)
	if err != nil || c == nil {
		return none, err
	}
	switch c.Layout {
	case vec.Const:
		if string(c.DictValue(0)) != string(want) {
			return none, nil
		}

		return w.present(c, depth), nil
	case vec.Dict:
		if w.ext != nil && w.ext.batch.isDictUnsorted(p.path) {
			return w.evalUnsortedDictEq(p, c, depth), nil
		}
		code, ok := c.DictFind(want)
		if !ok {
			return none, nil
		}
		m := w.mask(depth)
		if len(c.Codes8) != 0 {
			vec.MaskEq8(m, c.Codes8, uint8(code))
		} else {
			vec.MaskEq16(m, c.Codes16, uint16(code))
		}
		// Rows without a value are decoded as code 0.
		if c.Valid != nil && code == 0 {
			vec.MaskAndBitmap(m, c.Valid)
		}

		return some, nil
	}
	vec.MaskEqBytes(w.mask(depth), c, want)

	return some, nil
}

func (w *worker) evalStr(p *pred, depth int) (verdict, error) {
	if p.lowerFallback != nil && (w.shared != nil || (p.lowerAnyKind && w.ref(p.path, vec.KindVariant) != nil)) {
		return w.eval(p.lowerFallback, depth)
	}
	if w.shared == nil {
		if ref := w.ref(p.path, vec.KindString); ref != nil && !ref.Const() {
			if v := p.decideStrBounds(ref); v != some {
				if v == none || ref.Count == w.rows {
					return v, nil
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
			if !w.x.scanText && p.op == OpNe && p.lit.Kind == vec.KindString && (!ref.MayEqualBytes(p.lit.Bytes) || w.filtersRuleOut(p)) {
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
			if !w.x.scanText && p.op == OpMatch && ref.SingleToken() && !ref.MayHoldMatch(p.tokenWords, p.prefix, p.exactSub) {
				return none, nil
			}
		}
	}
	if v, ok, err := w.evalListed(p, depth); ok || err != nil {
		return v, err
	}
	if v, ok, err := w.evalCandidates(p, depth); ok || err != nil {
		return v, err
	}
	if v, ok, err := w.evalPageFiltered(p, depth); ok || err != nil {
		return v, err
	}
	if v, ok, err := w.evalWordRows(p, depth); ok || err != nil {
		return v, err
	}
	if !w.x.scanText && p.op == OpMatch && p.exact && w.shared == nil && (p.lowerFallback == nil || p.lowerASCIISafe) {
		s := p.path*kindSlots + int(vec.KindString) - 1
		if w.state[s] != slotDecoded {
			if ref := w.ref(p.path, vec.KindString); ref != nil && !ref.Const() && ref.SingleTokenLower() {
				found, ok, err := w.b.FindEqual(ref, p.word, w.idx2[:0])
				if err != nil {
					return none, err
				}
				if w.idx2 = found; ok {
					w.decoded = true
					if len(found) == 0 {
						return none, nil
					}
					if len(found) == w.rows {
						return all, nil
					}
					sel := &w.sels[depth]
					sel.list = append(sel.list[:0], found...)
					sel.kind = selList

					return some, nil
				}
			}
		}
	}
	if p.op == OpNe && p.lit.Kind == vec.KindString && len(p.lit.Bytes) == 0 && w.shared == nil && w.useLengths(p.path) {
		if s := p.path*kindSlots + int(vec.KindString) - 1; w.state[s] != slotDecoded {
			if v, ok, err := w.evalEmptyStr(p.path, false, depth); ok || err != nil {
				return v, err
			}
		}
	}
	if p.lowerFallback == nil || p.lowerASCIISafe {
		if d, ref := w.dictionary(p.path); d != nil {
			return w.evalCodes(p, d, ref, depth)
		}
	}
	if p.op == OpNe && p.lit.Kind == vec.KindString && w.shared == nil {
		if s := p.path*kindSlots + int(vec.KindString) - 1; w.state[s] != slotDecoded {
			if ref := w.ref(p.path, vec.KindString); ref != nil && !ref.Const() {
				found, ok, err := w.b.FindEqual(ref, p.lit.Bytes, w.idx2[:0])
				if err != nil {
					return none, err
				}
				if w.idx2 = found; ok {
					w.decoded = true
					if len(found) == 0 {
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
					if len(found) == ref.Count {
						return none, nil
					}
					m := w.mask(depth)
					if ref.Count == w.rows {
						for i := range m {
							m[i] = 0xFF
						}
					} else {
						valid, err := w.presence(p.path, vec.KindString)
						if err != nil {
							return none, err
						}
						if valid == nil {
							for i := range m {
								m[i] = 0xFF
							}
						} else {
							vec.MaskFromBitmap(m, valid)
						}
					}
					for _, row := range found {
						m[row] = 0
					}

					return some, nil
				}
			}
		}
	}
	if p.op == OpInSet && w.shared == nil {
		s := p.path*kindSlots + int(vec.KindString) - 1
		if w.state[s] != slotDecoded {
			if ref := w.ref(p.path, vec.KindString); ref != nil && !ref.Const() {
				if v, ok, err := w.evalHex16InSet(p, ref, depth); ok || err != nil {
					return v, err
				}
			}
		}
	}
	if p.op == OpMatch && w.shared == nil && w.ext == nil && w.b != nil {
		if s := p.path*kindSlots + int(vec.KindString) - 1; w.state[s] != slotDecoded {
			if ref := w.ref(p.path, vec.KindString); ref != nil && ref.Dict() {
				if v, ok, err := w.evalMatchDict(p, ref, depth); ok || err != nil {
					return v, err
				}
			}
		}
	}
	c, err := w.column(p.path, vec.KindString)
	if err != nil || c == nil {
		return none, err
	}
	if p.lowerFallback != nil && !p.lowerASCIISafe && hasHighBit(c.Data) {
		return w.eval(p.lowerFallback, depth)
	}
	if p.op == OpMatch {
		w.wordsByText++
	}
	switch c.Layout {
	case vec.Const:
		if !p.test(c.DictValue(0)) {
			return none, nil
		}

		return w.present(c, depth), nil
	case vec.Dict:
		if w.ext != nil && w.ext.batch.isDictUnsorted(p.path) {
			return w.evalUnsortedDict(p, c, depth), nil
		}
		// Binary-searchable string comparisons run in O(log DictLen) even on
		// windows shorter than the dictionary; other predicates fall back to
		// per-row evaluation when fewer rows than entries exist.
		if c.DictLen() <= w.rows || p.isBinarySearchStr() {
			return w.evalDict(p, c, depth), nil
		}
		m := w.mask(depth)
		if p.op == OpMatch {
			pm := p.pat.Matcher()
			defer pm.Close()
			for i := range m {
				var b uint8
				if pm.Match(c.DictValue(c.Code(i))) {
					b = 0xFF
				}
				m[i] = b
			}
		} else {
			for i := range m {
				var b uint8
				if p.test(c.DictValue(c.Code(i))) {
					b = 0xFF
				}
				m[i] = b
			}
		}
		if c.Valid != nil {
			vec.MaskAndBitmap(m, c.Valid)
		}

		return some, nil
	}
	if p.op == OpMatch {
		s := &w.sels[depth]
		s.list = p.pat.AppendMatches(s.list[:0], c.Offsets[:c.Rows+1], c.Data)
		if c.Valid != nil {
			s.list = vec.IndexesAndBitmap(s.list, c.Valid)
		}
		if len(s.list) == 0 {
			return none, nil
		}
		s.kind = selList

		return some, nil
	}
	m := w.mask(depth)
	for i := range m {
		var b uint8
		if p.test(c.Data[c.Offsets[i]:c.Offsets[i+1]]) {
			b = 0xFF
		}
		m[i] = b
	}
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

// evalMatchDict evaluates a single OpMatch against an undecoded block-local
// encDict string column by testing unique dictionary entries first, skipping
// code and presence decoding whenever zero or all entries match.
func (w *worker) evalMatchDict(p *pred, ref *part.ColumnRef, depth int) (verdict, bool, error) {
	ok, err := w.b.DecodeEntries(ref, &w.candText)
	if err != nil || !ok {
		return none, true, cmp.Or(err, part.ErrCorrupt)
	}
	if p.lowerFallback != nil && !p.lowerASCIISafe && hasHighBit(w.candText.Data) {
		v, err := w.eval(p.lowerFallback, depth)

		return v, true, err
	}
	w.decoded = true
	w.wordsByText++
	n := w.candText.Rows
	if n == 0 {
		return none, true, nil
	}
	w.idx = p.pat.AppendMatches(w.idx[:0], w.candText.Offsets[:n+1], w.candText.Data)
	switch len(w.idx) {
	case 0:
		return none, true, nil
	case n:
		if ref.Count == w.rows {
			return all, true, nil
		}
		valid, err := w.presence(p.path, vec.KindString)
		if err != nil {
			return none, true, err
		}
		if valid == nil {
			return all, true, nil
		}
		vec.MaskFromBitmap(w.mask(depth), valid)

		return some, true, nil
	}
	col, err := w.entryCodes(p.path)
	if err != nil {
		return none, true, err
	}

	return w.entryRows(col, n, w.idx, depth), true, nil
}

// isBinarySearchStr reports whether p compares strings directly against a
// string literal using an operator solvable by binary search on a sorted
// dictionary (OpNe, OpLt, OpLe, OpGt, OpGe).
func (p *pred) isBinarySearchStr() bool {
	if p.lit.Kind != vec.KindString {
		return false
	}
	switch p.op {
	case OpNe, OpLt, OpLe, OpGt, OpGe:
		return true
	}

	return false
}

// evalDictOrdered evaluates OpNe and ordered string comparisons (<, <=, >, >=)
// against a sorted block dictionary via O(log DictLen) binary search and SIMD
// code masks.
func (w *worker) evalDictOrdered(p *pred, c *vec.Column, n, depth int) verdict {
	if p.op == OpNe {
		code, ok := c.DictFind(p.lit.Bytes)
		if !ok {
			return w.present(c, depth)
		}
		// Guard single-entry blocks (e.g. all-"" ScopeName != '') so they
		// settle directly to none instead of allocating a zero mask.
		if n == 1 {
			return none
		}
		m := w.mask(depth)
		if len(c.Codes8) != 0 {
			vec.MaskNe8(m, c.Codes8, uint8(code))
		} else {
			vec.MaskNe16(m, c.Codes16, uint16(code))
		}
		// Rows without a value are decoded as code 0; when code == 0,
		// MaskNe already cleared them.
		if c.Valid != nil && code != 0 {
			vec.MaskAndBitmap(m, c.Valid)
		}

		return some
	}
	idx, eq := c.DictFind(p.lit.Bytes)
	var lo, hi int
	switch p.op {
	case OpLt:
		lo, hi = 0, idx
	case OpLe:
		lo, hi = 0, idx
		if eq {
			hi++
		}
	case OpGt:
		lo, hi = idx, n
		if eq {
			lo++
		}
	default: // OpGe
		lo, hi = idx, n
	}
	if lo >= hi {
		return none
	}
	if lo == 0 && hi == n {
		return w.present(c, depth)
	}
	m := w.mask(depth)
	if hi-lo == 1 {
		if len(c.Codes8) != 0 {
			vec.MaskEq8(m, c.Codes8, uint8(lo))
		} else {
			vec.MaskEq16(m, c.Codes16, uint16(lo))
		}
	} else {
		if len(c.Codes8) != 0 {
			vec.MaskRangeUint8(m, c.Codes8, uint8(lo), uint8(hi-1))
		} else {
			vec.MaskRangeUint16(m, c.Codes16, uint16(lo), uint16(hi-1))
		}
	}
	// Rows without a value are decoded as code 0, which enters [lo, hi) iff lo == 0.
	if c.Valid != nil && lo == 0 {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some
}

// evalDict applies a string predicate to each dictionary entry once and
// maps the outcome through the codes.
func (w *worker) evalDict(p *pred, c *vec.Column, depth int) verdict {
	n := c.DictLen()
	if n == 0 {
		return none
	}
	if p.isBinarySearchStr() {
		return w.evalDictOrdered(p, c, n, depth)
	}
	w.table = sized(w.table, max(n, 256))
	table := w.table
	clear(table)
	matched := 0
	if p.op == OpMatch {
		w.idx = p.pat.AppendMatches(w.idx[:0], c.Offsets[:n+1], c.Data)
		for _, code := range w.idx {
			table[code] = 0xFF
		}
		matched = len(w.idx)
	} else if p.op == OpInSet {
		vs, neg := p.vset, p.not
		minKey, maxKey := vs.MinKey(), vs.MaxKey()
		for code := 0; code < n; code++ {
			v := c.DictValue(code)
			var hit bool
			if bytes.Compare(v, minKey) >= 0 {
				if bytes.Compare(v, maxKey) > 0 {
					if neg {
						for k := code; k < n; k++ {
							table[k] = 0xFF
						}
						matched += n - code
					}

					break
				}
				hit = vs.ContainsBytes(v)
			}
			if hit != neg {
				table[code] = 0xFF
				matched++
			}
		}
	} else {
		for code := 0; code < n; code++ {
			if p.test(c.DictValue(code)) {
				table[code] = 0xFF
				matched++
			}
		}
	}
	switch {
	case matched == 0:
		return none
	case matched == n && c.Valid == nil:
		return all
	}
	m := w.mask(depth)
	if len(c.Codes8) != 0 {
		tbl := table
		if n <= 64 {
			tbl = table[:n]
		}
		vec.MaskLookup8(m, c.Codes8, tbl)
	} else {
		vec.MaskLookup16(m, c.Codes16, table)
	}
	if c.Valid != nil && table[0] != 0 {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some
}

func (w *worker) evalNum(p *pred, depth int) (verdict, error) {
	v := none
	if p.onInt {
		var err error
		if v, err = w.evalIntColumn(p, depth); err != nil || v == all {
			return v, err
		}
	}
	if !p.onFloat {
		return v, nil
	}
	f, err := w.evalFloatColumn(p, depth+1)
	switch {
	case err != nil || f == none:
		return v, err
	case f == all:
		return all, nil
	case v == none:
		w.sels[depth], w.sels[depth+1] = w.sels[depth+1], w.sels[depth]

		return some, nil
	}
	w.unite(&w.sels[depth], &w.sels[depth+1])

	return some, nil
}

func (w *worker) evalIntColumn(p *pred, depth int) (verdict, error) {
	v := some
	switch {
	case p.none:
		return none, nil
	case w.shared == nil:
		ref := w.ref(p.path, vec.KindInt)
		if ref == nil {
			return none, nil
		}
		v = p.ints(ref.MinInt, ref.MaxInt)
		if v == none || (v == all && ref.Count == w.rows) {
			return v, nil
		}
	}
	c, err := w.column(p.path, vec.KindInt)
	if err != nil || c == nil {
		return none, err
	}
	if c.Layout == vec.Const {
		v = p.ints(c.Ints[0], c.Ints[0])
	}
	switch v {
	case none:
		return none, nil
	case all:
		return w.present(c, depth), nil
	}
	m := w.mask(depth)
	vec.MaskRangeInt64(m, c.Ints[:w.rows], p.lo, p.hi)
	if p.ne {
		vec.MaskNot(m, m)
	}
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

func (w *worker) evalFloatColumn(p *pred, depth int) (verdict, error) {
	if w.shared == nil {
		ref := w.ref(p.path, vec.KindFloat)
		if ref == nil {
			return none, nil
		}
		v := p.floats(ref.MinFloat, ref.MaxFloat, ref.NoNaN())
		if v == none || (v == all && ref.Count == w.rows) {
			return v, nil
		}
		if v == all {
			valid, err := w.presence(p.path, vec.KindFloat)
			if err != nil {
				return none, err
			}
			if valid == nil {
				return all, nil
			}
			vec.MaskFromBitmap(w.mask(depth), valid)

			return some, nil
		}
	}
	c, err := w.column(p.path, vec.KindFloat)
	if err != nil || c == nil {
		return none, err
	}
	if c.Layout == vec.Const {
		if !compareFloat(p.op, c.Floats[0], p.f) {
			return none, nil
		}

		return w.present(c, depth), nil
	}
	m := w.mask(depth)
	compareFloatsTo(m, p.op, c.Floats[:w.rows], p.f)
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

// evalHex16InSet evaluates OpInSet directly over a packed 16-byte lowercase
// hex string column without expanding 32-byte ASCII strings. It returns
// ok == false when ref is not stored in a compatible packed hex format.
func (w *worker) evalHex16InSet(p *pred, ref *part.ColumnRef, depth int) (verdict, bool, error) {
	ok, err := w.b.DecodePackedHex16(ref, &w.hexCol)
	if err != nil || !ok {
		return none, false, err
	}
	w.decoded = true
	hc := &w.hexCol
	vs, neg := p.vset, p.not
	switch hc.Layout {
	case vec.Const:
		var hit bool
		if hc.HasEmpty {
			hit = vs.ContainsEmpty()
		} else {
			hit = vs.ContainsHex16(hc.Values[0][0], hc.Values[0][1])
		}
		if hit == neg {
			return none, true, nil
		}
		if hc.Valid == nil {
			return all, true, nil
		}
		vec.MaskFromBitmap(w.mask(depth), hc.Valid)

		return some, true, nil
	case vec.Dict:
		off := 0
		if hc.HasEmpty {
			off = 1
		}
		n := len(hc.Values) + off
		w.table = sized(w.table, max(n, 256))
		table := w.table
		clear(table[:n])
		matched := 0
		if hc.HasEmpty && (vs.ContainsEmpty() != neg) {
			table[0] = 0xFF
			matched++
		}
		if !vs.HasHex() {
			if neg {
				for j := range hc.Values {
					table[j+off] = 0xFF
				}
				matched += len(hc.Values)
			}
		} else {
			minHex, maxHex := vs.MinHex(), vs.MaxHex()
			for j, k := range hc.Values {
				var hit bool
				if part.CompareHex16(k, minHex) >= 0 {
					if part.CompareHex16(k, maxHex) > 0 {
						if neg {
							for rem := j; rem < len(hc.Values); rem++ {
								table[rem+off] = 0xFF
							}
							matched += len(hc.Values) - j
						}

						break
					}
					hit = vs.ContainsHex16(k[0], k[1])
				}
				if hit != neg {
					table[j+off] = 0xFF
					matched++
				}
			}
		}
		switch {
		case matched == 0:
			return none, true, nil
		case matched == n && hc.Valid == nil:
			return all, true, nil
		case matched == n:
			vec.MaskFromBitmap(w.mask(depth), hc.Valid)

			return some, true, nil
		}
		m := w.mask(depth)
		if len(hc.Codes8) != 0 {
			tbl := table
			if n <= 64 {
				tbl = table[:n]
			}
			vec.MaskLookup8(m, hc.Codes8, tbl)
		} else {
			vec.MaskLookup16(m, hc.Codes16, table)
		}
		if hc.Valid != nil && table[0] != 0 {
			vec.MaskAndBitmap(m, hc.Valid)
		}

		return some, true, nil
	}

	// vec.Flat
	if !vs.HasHex() {
		if !neg {
			if hc.Empty == nil || !vs.ContainsEmpty() {
				return none, true, nil
			}
			vec.MaskFromBitmap(w.mask(depth), hc.Empty)

			return some, true, nil
		}
		if hc.Empty == nil || !vs.ContainsEmpty() {
			if hc.Valid == nil {
				return all, true, nil
			}
			vec.MaskFromBitmap(w.mask(depth), hc.Valid)

			return some, true, nil
		}
		m := w.mask(depth)
		vec.MaskFromBitmap(m, hc.Empty)
		vec.MaskNot(m, m)
		if hc.Valid != nil {
			vec.MaskAndBitmap(m, hc.Valid)
		}

		return some, true, nil
	}

	m := w.mask(depth)
	vals := hc.Values[:w.rows]
	hit := uint8(0)
	switch {
	case hc.Empty == nil && !neg:
		for i, k := range vals {
			var b uint8
			if vs.ContainsHex16(k[0], k[1]) {
				b = 0xFF
			}
			m[i] = b
			hit |= b
		}
	case hc.Empty == nil && neg:
		for i, k := range vals {
			var b uint8
			if !vs.ContainsHex16(k[0], k[1]) {
				b = 0xFF
			}
			m[i] = b
			hit |= b
		}
	default:
		emptyMask := uint8(0)
		if vs.ContainsEmpty() != neg {
			emptyMask = 0xFF
		}
		for i, k := range vals {
			var b uint8
			if hc.Empty.Get(i) {
				b = emptyMask
			} else if vs.ContainsHex16(k[0], k[1]) != neg {
				b = 0xFF
			}
			m[i] = b
			hit |= b
		}
	}
	if hit == 0 {
		return none, true, nil
	}
	if hc.Valid != nil {
		vec.MaskAndBitmap(m, hc.Valid)
	}

	return some, true, nil
}

func (p *pred) decideNumInInt(lo, hi int64) verdict {
	v := p.nums.decideInts(lo, hi)
	if !p.not {
		return v
	}
	switch v {
	case none:
		return all
	case all:
		return none
	default:
		return some
	}
}

func (p *pred) decideNumInFloat(lo, hi float64, noNaN bool) verdict {
	if !p.not {
		return p.nums.decideFloats(lo, hi, noNaN)
	}
	if math.IsNaN(lo) || math.IsNaN(hi) {
		return some
	}
	if lo > hi {
		// Every value in the column is NaN, which fails NOT IN.
		return none
	}
	if !p.nums.HasFloats() || p.nums.maxFloat < lo || p.nums.minFloat > hi {
		if noNaN {
			return all
		}

		return some
	}
	if lo == hi && p.nums.HasFloat(lo) {
		return none
	}

	return some
}

func (w *worker) decideNumIn(p *pred) verdict {
	v := none
	if p.onInt {
		if ref := w.ref(p.path, vec.KindInt); ref != nil {
			v = p.decideNumInInt(ref.MinInt, ref.MaxInt)
			if v == all && ref.Count != w.rows {
				v = some
			}
		}
	}
	if v != all && p.onFloat {
		if ref := w.ref(p.path, vec.KindFloat); ref != nil {
			f := p.decideNumInFloat(ref.MinFloat, ref.MaxFloat, ref.NoNaN())
			if f == all && ref.Count != w.rows {
				f = some
			}
			switch {
			case f == all:
				return all
			case f == some:
				v = some
			}
		}
	}

	return v
}
func (w *worker) evalNumIn(p *pred, depth int) (verdict, error) {
	v := none
	if p.onInt {
		var err error
		if v, err = w.evalIntInColumn(p, depth); err != nil || v == all {
			return v, err
		}
	}
	if !p.onFloat {
		return v, nil
	}
	f, err := w.evalFloatInColumn(p, depth+1)
	switch {
	case err != nil || f == none:
		return v, err
	case f == all:
		return all, nil
	case v == none:
		w.sels[depth], w.sels[depth+1] = w.sels[depth+1], w.sels[depth]

		return some, nil
	}
	w.unite(&w.sels[depth], &w.sels[depth+1])

	return some, nil
}

func (w *worker) evalIntInColumn(p *pred, depth int) (verdict, error) {
	if w.shared == nil {
		ref := w.ref(p.path, vec.KindInt)
		if ref == nil {
			return none, nil
		}
		v := p.decideNumInInt(ref.MinInt, ref.MaxInt)
		if v == none || (v == all && ref.Count == w.rows) {
			return v, nil
		}
		if v == all {
			valid, err := w.presence(p.path, vec.KindInt)
			if err != nil {
				return none, err
			}
			if valid == nil {
				return all, nil
			}
			vec.MaskFromBitmap(w.mask(depth), valid)

			return some, nil
		}
	}
	c, err := w.column(p.path, vec.KindInt)
	if err != nil || c == nil {
		return none, err
	}
	if c.Layout == vec.Const {
		if p.nums.HasInt(c.Ints[0]) == p.not {
			return none, nil
		}

		return w.present(c, depth), nil
	}
	m := w.mask(depth)
	hit := uint8(0)
	neg := p.not
	var nums map[int64]struct{}
	if p.nums != nil {
		nums = p.nums.ints
	}
	for i, n := range c.Ints[:w.rows] {
		var b uint8
		_, ok := nums[n]
		if ok != neg {
			b = 0xFF
		}
		m[i] = b
		hit |= b
	}
	if hit == 0 {
		return none, nil
	}
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

func (w *worker) evalFloatInColumn(p *pred, depth int) (verdict, error) {
	if w.shared == nil {
		ref := w.ref(p.path, vec.KindFloat)
		if ref == nil {
			return none, nil
		}
		v := p.decideNumInFloat(ref.MinFloat, ref.MaxFloat, ref.NoNaN())
		if v == none || (v == all && ref.Count == w.rows) {
			return v, nil
		}
		if v == all {
			valid, err := w.presence(p.path, vec.KindFloat)
			if err != nil {
				return none, err
			}
			if valid == nil {
				return all, nil
			}
			vec.MaskFromBitmap(w.mask(depth), valid)

			return some, nil
		}
	}
	c, err := w.column(p.path, vec.KindFloat)
	if err != nil || c == nil {
		return none, err
	}
	if c.Layout == vec.Const {
		f := c.Floats[0]
		if f != f || p.nums.HasFloat(f) == p.not {
			return none, nil
		}

		return w.present(c, depth), nil
	}
	m := w.mask(depth)
	hit := uint8(0)
	nums, neg := p.nums, p.not
	for i, f := range c.Floats[:w.rows] {
		var b uint8
		if f == f && nums.HasFloat(f) != neg {
			b = 0xFF
		}
		m[i] = b
		hit |= b
	}
	if hit == 0 {
		return none, nil
	}
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

func (w *worker) evalBool(p *pred, depth int) (verdict, error) {
	c, err := w.column(p.path, vec.KindBool)
	if err != nil || c == nil {
		return none, err
	}
	want := p.lit.Bool == (p.op == OpEq)
	if c.Layout == vec.Const {
		if c.Bools.Get(0) != want {
			return none, nil
		}

		return w.present(c, depth), nil
	}
	m := w.mask(depth)
	vec.MaskFromBitmap(m, c.Bools)
	if !want {
		vec.MaskNot(m, m)
	}
	if c.Valid != nil {
		vec.MaskAndBitmap(m, c.Valid)
	}

	return some, nil
}

func (w *worker) evalInts(p *pred, depth int) (verdict, error) {
	a, va, err := w.evalInt(p.left, w.rows, nil, depth+1)
	if err != nil {
		return none, err
	}
	b, vb, err := w.evalInt(p.right, w.rows, nil, depth+2)
	if err != nil {
		return none, err
	}
	m := w.mask(depth)
	compareInts(m, p.op, a, b)
	if va != nil {
		vec.MaskAnd(m, m, va)
	}
	if vb != nil {
		vec.MaskAnd(m, m, vb)
	}

	return some, nil
}
