package regex

import (
	"bytes"
	"encoding/binary"
	"regexp/syntax"
	"unicode"
	"unicode/utf8"
)

type linOp uint8

const (
	linLit          linOp = iota // exact byte sequence
	linOptLit                    // greedy optional exact byte sequence (anchored only)
	linASCIIPlus                 // greedy [ascii]+ (min >= 1, unbounded)
	linASCIIStar                 // greedy [ascii]* (min == 0, unbounded)
	linASCIIExact                // exact count of [ascii] bytes (min == max)
	linNegBytePlus               // greedy [^excl]+ where excl < 0x80 (SIMD IndexByte)
	linNegByteStar               // greedy [^excl]* where excl < 0x80 (SIMD IndexByte)
	linNegASCIIPlus              // greedy [^asciiSet]+ (matches all >= 0x80 and ascii not in set)
	linNegASCIIStar              // greedy [^asciiSet]*
	linAnyPlus                   // greedy (?s).+ (min 1 rune, consumes to end)
	linAnyStar                   // greedy (?s).* (consumes to end)
	linCapStart                  // caps[slot] = pos
	linCapEnd                    // caps[slot] = pos
	linEndText                   // pos == len(src)
)

type linInst struct {
	op          linOp
	lit         []byte
	litStr      string
	litVal      uint32   // packed little-endian bytes for len(lit) == 4
	ascii       asciiSet // matching set for linASCII*, excluded set for linNegASCII*
	excl        byte     // excluded byte for linNegByte* (and lit[0] for len==1)
	count       int      // min count for linASCIIPlus (>=1) or exact count for linASCIIExact
	capSlot     int      // slot index in caps for linCapStart / linCapEnd
	noBacktrack bool     // for linOptLit: true when skipping cannot match next inst
	resetCaps   uint64   // bitmask of capture slots (>=2) modified at/after this linOptLit
}

type linEntry uint8

const (
	linEntryAnchored  linEntry = iota
	linEntryPrefix             // unanchored starting with linLit
	linEntryLeadClass          // unanchored starting with unbounded disjoint-barrier linASCIIPlus (count==1)
)

type linearProg struct {
	ops         []linInst
	entry       linEntry
	numCap      int
	firstOp     int      // index of first non-capture instruction
	prefix      []byte   // ops[firstOp].lit for linEntryPrefix
	leadASCII   asciiSet // ops[firstOp].ascii for linEntryLeadClass
	hasOptLit   bool
	anchoredLit bool // true when entry==linEntryAnchored && firstOp==0 && ops[0].op==linLit
}

const maxLinearOptLits = 4

// compileLinear attempts to compile re (pre-Simplify Perl AST) into a fast
// deterministic/bounded-backtrack linear bytecode program. Returns nil when re
// uses constructs better handled by the general NFA engine.
func compileLinear(re *syntax.Regexp, numCap int) *linearProg {
	var ops []linInst
	anchored := false
	sawEnd := false
	optCount := 0

	var emit func(r *syntax.Regexp, inCapture bool) bool
	emit = func(r *syntax.Regexp, inCapture bool) bool {
		if sawEnd {
			return false
		}
		switch r.Op {
		case syntax.OpEmptyMatch:
			return true
		case syntax.OpBeginText:
			if len(ops) != 0 || anchored {
				return false
			}
			anchored = true

			return true
		case syntax.OpEndText:
			sawEnd = true
			ops = append(ops, linInst{op: linEndText})

			return true
		case syntax.OpCapture:
			startSlot := 2 * r.Cap
			endSlot := startSlot + 1
			ops = append(ops, linInst{op: linCapStart, capSlot: startSlot})
			if !emit(r.Sub[0], true) {
				return false
			}
			ops = append(ops, linInst{op: linCapEnd, capSlot: endSlot})

			return true
		case syntax.OpConcat:
			for _, sub := range r.Sub {
				if !emit(sub, inCapture) {
					return false
				}
			}

			return true
		case syntax.OpLiteral:
			if r.Flags&syntax.FoldCase != 0 {
				// Single ASCII letter fold can be emitted as linASCIIExact(1).
				if len(r.Rune) == 1 {
					if set, ok := pureASCIIClass(r); ok {
						ops = append(ops, linInst{op: linASCIIExact, ascii: set, count: 1})

						return true
					}
				}

				return false
			}
			var lit []byte
			for _, ch := range r.Rune {
				if ch == utf8.RuneError {
					return false
				}
				lit = utf8.AppendRune(lit, ch)
			}
			if len(lit) == 0 {
				return true
			}
			if n := len(ops); n > 0 && ops[n-1].op == linLit {
				ops[n-1].lit = append(ops[n-1].lit, lit...)
			} else {
				ops = append(ops, linInst{op: linLit, lit: lit})
			}

			return true
		case syntax.OpCharClass:
			if set, ok := pureASCIIClass(r); ok {
				ops = append(ops, linInst{op: linASCIIExact, ascii: set, count: 1})

				return true
			}

			return false
		case syntax.OpQuest:
			if r.Flags&syntax.NonGreedy != 0 || optCount >= maxLinearOptLits {
				return false
			}
			lit, ok := exactLiteralBytes(r.Sub[0])
			if !ok || len(lit) == 0 {
				return false
			}
			optCount++
			ops = append(ops, linInst{op: linOptLit, lit: lit})

			return true
		case syntax.OpPlus, syntax.OpStar:
			if r.Flags&syntax.NonGreedy != 0 {
				return false
			}
			isPlus := r.Op == syntax.OpPlus

			return emitUnboundedRepeat(&ops, r.Sub[0], isPlus, 1)
		case syntax.OpRepeat:
			if r.Flags&syntax.NonGreedy != 0 {
				return false
			}
			if r.Min == r.Max && r.Min >= 1 && r.Min <= 64 {
				if set, ok := pureASCIIClass(r.Sub[0]); ok {
					ops = append(ops, linInst{op: linASCIIExact, ascii: set, count: r.Min})

					return true
				}

				return false
			}
			if r.Min >= 1 && r.Max == -1 {
				return emitUnboundedRepeat(&ops, r.Sub[0], true, r.Min)
			}

			return false
		}

		return false
	}

	if !emit(re, false) || len(ops) == 0 {
		return nil
	}

	// Find first non-capture op.
	firstOp := -1
	for i := range ops {
		if ops[i].op != linCapStart && ops[i].op != linCapEnd {
			firstOp = i

			break
		}
	}
	if firstOp < 0 {
		return nil
	}

	// Verify entry mode and ensure strictly O(N) unanchored execution.
	var entry linEntry
	var prefix []byte
	var leadASCII asciiSet
	if anchored {
		entry = linEntryAnchored
	} else {
		// Disallow optional literals in unanchored linear programs to keep
		// execution strictly single-pass without cross-position backtracking.
		if optCount > 0 {
			return nil
		}
		switch ops[firstOp].op {
		case linLit:
			entry = linEntryPrefix
			prefix = ops[firstOp].lit
		case linASCIIPlus:
			if ops[firstOp].count != 1 {
				return nil
			}
			entry = linEntryLeadClass
			leadASCII = ops[firstOp].ascii
		default:
			return nil
		}
	}

	// Precompute packed literal match fields and verify barrier-disjointness for
	// every variable-length repeat so intra-run backtracking is never needed.
	for i := range ops {
		switch ops[i].op {
		case linLit:
			initLitInst(&ops[i])
		case linASCIIPlus, linASCIIStar, linNegBytePlus, linNegByteStar,
			linNegASCIIPlus, linNegASCIIStar, linAnyPlus, linAnyStar:
			next := nextNonCap(ops, i+1)
			if !repeatBarrierSafe(ops, i, next) {
				return nil
			}
		case linOptLit:
			initLitInst(&ops[i])
			// Check whether taking the optional literal can ever overlap with
			// skipping it; if next is a literal starting with a different byte,
			// skipping cannot succeed where the optional literal matched.
			next := nextNonCap(ops, i+1)
			if next < len(ops) && ops[next].op == linLit && ops[next].lit[0] != ops[i].lit[0] {
				ops[i].noBacktrack = true
			}
			// Record capture slots modified at/after this optional literal so
			// backtracking restores them to -1 (supports up to 31 groups).
			if numCap > 64 {
				return nil
			}
			var mask uint64
			for k := i + 1; k < len(ops); k++ {
				if (ops[k].op == linCapStart || ops[k].op == linCapEnd) && ops[k].capSlot >= 2 {
					mask |= 1 << uint(ops[k].capSlot)
				}
			}
			ops[i].resetCaps = mask
		}
	}

	return &linearProg{
		ops:         ops,
		entry:       entry,
		numCap:      numCap,
		firstOp:     firstOp,
		prefix:      prefix,
		leadASCII:   leadASCII,
		hasOptLit:   optCount > 0,
		anchoredLit: entry == linEntryAnchored && firstOp == 0 && ops[0].op == linLit,
	}
}

func initLitInst(inst *linInst) {
	lit := inst.lit
	inst.litStr = string(lit)
	switch len(lit) {
	case 1:
		inst.excl = lit[0]
	case 4:
		inst.litVal = binary.LittleEndian.Uint32(lit)
	}
}

func emitUnboundedRepeat(ops *[]linInst, sub *syntax.Regexp, isPlus bool, minCount int) bool {
	if set, ok := pureASCIIClass(sub); ok {
		if isPlus {
			*ops = append(*ops, linInst{op: linASCIIPlus, ascii: set, count: minCount})
		} else {
			*ops = append(*ops, linInst{op: linASCIIStar, ascii: set})
		}

		return true
	}
	if excl, single, hasSingle, ok := negatedASCIIClass(sub); ok {
		if minCount != 1 && isPlus {
			return false
		}
		if hasSingle {
			if isPlus {
				*ops = append(*ops, linInst{op: linNegBytePlus, excl: single})
			} else {
				*ops = append(*ops, linInst{op: linNegByteStar, excl: single})
			}

			return true
		}
		if isPlus {
			*ops = append(*ops, linInst{op: linNegASCIIPlus, ascii: excl})
		} else {
			*ops = append(*ops, linInst{op: linNegASCIIStar, ascii: excl})
		}

		return true
	}
	if sub.Op == syntax.OpAnyChar {
		if minCount != 1 && isPlus {
			return false
		}
		if isPlus {
			*ops = append(*ops, linInst{op: linAnyPlus})
		} else {
			*ops = append(*ops, linInst{op: linAnyStar})
		}

		return true
	}

	return false
}

func nextNonCap(ops []linInst, from int) int {
	for from < len(ops) && (ops[from].op == linCapStart || ops[from].op == linCapEnd) {
		from++
	}

	return from
}

// repeatBarrierSafe reports whether the variable-length repeat at ops[i] is
// guaranteed never to need backtracking inside its matched run.
func repeatBarrierSafe(ops []linInst, i, next int) bool {
	cur := &ops[i]
	// End of pattern or EndText: greedy repeat consumes as much as possible and
	// never benefits from backtracking.
	if next >= len(ops) || ops[next].op == linEndText {
		return true
	}
	nxt := &ops[next]
	switch cur.op {
	case linASCIIPlus, linASCIIStar:
		switch nxt.op {
		case linLit:
			b0 := nxt.lit[0]

			return b0 >= utf8.RuneSelf || !cur.ascii.has(b0)
		case linASCIIPlus, linASCIIExact:
			return (cur.ascii[0]&nxt.ascii[0])|(cur.ascii[1]&nxt.ascii[1]) == 0
		}
	case linNegBytePlus, linNegByteStar:
		if nxt.op == linLit && nxt.lit[0] == cur.excl {
			return true
		}
	case linNegASCIIPlus, linNegASCIIStar:
		if nxt.op == linLit && nxt.lit[0] < utf8.RuneSelf && cur.ascii.has(nxt.lit[0]) {
			return true
		}
	}

	return false
}

// exactLiteralBytes returns the exact non-folded byte sequence matched by r
// when r is a pure literal (or concat of literals) without captures or U+FFFD.
func exactLiteralBytes(r *syntax.Regexp) ([]byte, bool) {
	switch r.Op {
	case syntax.OpEmptyMatch:
		return nil, true
	case syntax.OpLiteral:
		if r.Flags&syntax.FoldCase != 0 {
			return nil, false
		}
		var out []byte
		for _, ch := range r.Rune {
			if ch == utf8.RuneError {
				return nil, false
			}
			out = utf8.AppendRune(out, ch)
		}

		return out, true
	case syntax.OpConcat:
		var out []byte
		for _, sub := range r.Sub {
			b, ok := exactLiteralBytes(sub)
			if !ok {
				return nil, false
			}
			out = append(out, b...)
		}

		return out, true
	}

	return nil, false
}

// pureASCIIClass returns the ASCII membership mask if r matches a single rune
// and every rune it can match is < 0x80 (accounting for Unicode case folding).
func pureASCIIClass(r *syntax.Regexp) (asciiSet, bool) {
	var set asciiSet
	fold := r.Flags&syntax.FoldCase != 0
	switch r.Op {
	case syntax.OpLiteral:
		if len(r.Rune) != 1 {
			return set, false
		}
		ch := r.Rune[0]
		if ch >= utf8.RuneSelf {
			return set, false
		}
		set.set(byte(ch))
		if fold {
			for f := unicode.SimpleFold(ch); f != ch; f = unicode.SimpleFold(f) {
				if f >= utf8.RuneSelf {
					return asciiSet{}, false
				}
				set.set(byte(f))
			}
		}

		return set, true
	case syntax.OpCharClass:
		if len(r.Rune) < 2 {
			return set, false
		}
		for i := 0; i+1 < len(r.Rune); i += 2 {
			lo, hi := r.Rune[i], r.Rune[i+1]
			if hi >= utf8.RuneSelf {
				return asciiSet{}, false
			}
			for ch := lo; ch <= hi; ch++ {
				set.set(byte(ch))
				if fold {
					for f := unicode.SimpleFold(ch); f != ch; f = unicode.SimpleFold(f) {
						if f >= utf8.RuneSelf {
							return asciiSet{}, false
						}
						set.set(byte(f))
					}
				}
			}
		}
		if set.count() == 0 {
			return set, false
		}

		return set, true
	}

	return set, false
}

// negatedASCIIClass reports whether r matches every rune >= 0x80 and excludes
// only a non-empty subset of ASCII bytes, returning the excluded ASCII mask.
func negatedASCIIClass(r *syntax.Regexp) (excl asciiSet, single byte, hasSingle bool, ok bool) {
	switch r.Op {
	case syntax.OpAnyCharNotNL:
		excl.set('\n')

		return excl, '\n', true, true
	case syntax.OpCharClass:
		if len(r.Rune) < 2 {
			return excl, 0, false, false
		}
		// Check whether [0x80, MaxRune] is completely covered.
		coversHigh := false
		var inc asciiSet
		for i := 0; i+1 < len(r.Rune); i += 2 {
			lo, hi := r.Rune[i], r.Rune[i+1]
			if lo <= utf8.RuneSelf && hi == unicode.MaxRune {
				coversHigh = true
			}
			ascHi := hi
			if ascHi >= utf8.RuneSelf {
				ascHi = utf8.RuneSelf - 1
			}
			for ch := lo; ch <= ascHi; ch++ {
				inc.set(byte(ch))
			}
		}
		if !coversHigh {
			return excl, 0, false, false
		}
		excl[0] = ^inc[0]
		excl[1] = ^inc[1]
		cnt := excl.count()
		if cnt == 0 {
			return excl, 0, false, false
		}
		if cnt == 1 {
			for b := 0; b < utf8.RuneSelf; b++ {
				if excl.has(byte(b)) {
					return excl, byte(b), true, true
				}
			}
		}

		return excl, 0, false, true
	}

	return excl, 0, false, false
}

type linFrame struct {
	pc        int
	pos       int
	resetCaps uint64
}

func (lp *linearProg) find(src []byte, startPos, ncap int, st *State) []int {
	if lp.entry == linEntryAnchored {
		if startPos != 0 {
			return nil
		}
		startPC, pos0 := 0, 0
		if lp.anchoredLit {
			inst0 := &lp.ops[0]
			if !matchLitInst(src, 0, inst0) {
				return nil
			}
			startPC = 1
			pos0 = len(inst0.lit)
		}
		var caps []int
		if ncap > 0 {
			if cap(st.matchCap) < ncap {
				st.matchCap = make([]int, ncap)
			} else {
				st.matchCap = st.matchCap[:ncap]
			}
			caps = st.matchCap[:ncap]
			for i := range caps {
				caps[i] = -1
			}
		}
		endPos, _, ok := lp.execFrom(src, startPC, pos0, caps)
		if !ok {
			return nil
		}
		if ncap > 0 {
			caps[0] = 0
			if ncap > 1 {
				caps[1] = endPos
			}

			return caps
		}

		return emptyMatchSentinel
	}

	var caps []int
	if ncap > 0 {
		if cap(st.matchCap) < ncap {
			st.matchCap = make([]int, ncap)
		} else {
			st.matchCap = st.matchCap[:ncap]
		}
		caps = st.matchCap[:ncap]
		for i := range caps {
			caps[i] = -1
		}
	}

	switch lp.entry {
	case linEntryPrefix:
		pfx := lp.prefix
		end := len(src)
		pos := startPos
		for pos <= end {
			adv := bytes.Index(src[pos:], pfx)
			if adv < 0 {
				return nil
			}
			pos += adv
			endPos, _, ok := lp.execFrom(src, 0, pos, caps)
			if ok {
				if ncap > 0 {
					caps[0] = pos
					if ncap > 1 {
						caps[1] = endPos
					}

					return caps
				}

				return emptyMatchSentinel
			}
			if ncap > 2 {
				for i := 2; i < ncap; i++ {
					caps[i] = -1
				}
			}
			if pos >= end {
				break
			}
			if src[pos] < utf8.RuneSelf {
				pos++
			} else {
				_, w := utf8.DecodeRune(src[pos:])
				pos += w
			}
		}

		return nil

	case linEntryLeadClass:
		lead := lp.leadASCII
		end := len(src)
		pos := startPos
		for pos < end {
			// Skip bytes not in the leading ASCII class.
			for pos < end {
				b := src[pos]
				if b < utf8.RuneSelf {
					if lead[b>>6]&(1<<(b&63)) != 0 {
						break
					}
					pos++
				} else {
					_, w := utf8.DecodeRune(src[pos:])
					pos += w
				}
			}
			if pos >= end {
				return nil
			}
			endPos, leadEnd, ok := lp.execFrom(src, 0, pos, caps)
			if ok {
				if ncap > 0 {
					caps[0] = pos
					if ncap > 1 {
						caps[1] = endPos
					}

					return caps
				}

				return emptyMatchSentinel
			}
			if ncap > 2 {
				for i := 2; i < ncap; i++ {
					caps[i] = -1
				}
			}
			// Because the leading op is an unbounded greedy disjoint-barrier
			// class, no starting position in (pos .. leadEnd) can match; jump
			// directly to leadEnd (which is not in leadASCII).
			if leadEnd > pos {
				pos = leadEnd
			} else {
				pos++
			}
		}

		return nil
	}

	return nil
}

// matchLitInst checks whether src[pos:] begins with inst's literal. Kept under
// Go's inline cost budget (80) so it inlines directly into execFrom and find.
func matchLitInst(src []byte, pos int, inst *linInst) bool {
	rem := src[pos:]
	n := len(inst.litStr)
	if len(rem) < n {
		return false
	}
	if n == 1 {
		return rem[0] == inst.excl
	}
	if n == 4 {
		return binary.LittleEndian.Uint32(rem) == inst.litVal
	}

	return string(rem[:n]) == inst.litStr
}

// execFrom executes lp starting at (startPC, startPos) in src. On failure it
// also returns leadEnd (the end of ops[firstOp]'s run for linEntryLeadClass).
func (lp *linearProg) execFrom(src []byte, startPC, startPos int, caps []int) (endPos, leadEnd int, ok bool) {
	ops := lp.ops
	nops := len(ops)
	end := len(src)
	ncap := len(caps)

	var frames [maxLinearOptLits]linFrame
	sp := 0

	pc := startPC
	pos := startPos

	for pc < nops {
		inst := &ops[pc]
		switch inst.op {
		case linLit:
			if !matchLitInst(src, pos, inst) {
				goto Fail
			}
			pos += len(inst.litStr)

		case linOptLit:
			if matchLitInst(src, pos, inst) {
				if !inst.noBacktrack {
					frames[sp] = linFrame{pc: pc + 1, pos: pos, resetCaps: inst.resetCaps}
					sp++
				}
				pos += len(inst.litStr)
			}

		case linASCIIPlus:
			set := inst.ascii
			start := pos
			for pos < end {
				b := src[pos]
				if b >= utf8.RuneSelf || set[b>>6]&(1<<(b&63)) == 0 {
					break
				}
				pos++
			}
			if pc == lp.firstOp {
				leadEnd = pos
			}
			if pos-start < inst.count {
				goto Fail
			}

		case linASCIIStar:
			set := inst.ascii
			for pos < end {
				b := src[pos]
				if b >= utf8.RuneSelf || set[b>>6]&(1<<(b&63)) == 0 {
					break
				}
				pos++
			}

		case linASCIIExact:
			cnt := inst.count
			if pos+cnt > end {
				goto Fail
			}
			set := inst.ascii
			limit := pos + cnt
			for pos < limit {
				b := src[pos]
				if b >= utf8.RuneSelf || set[b>>6]&(1<<(b&63)) == 0 {
					goto Fail
				}
				pos++
			}

		case linNegBytePlus:
			idx := bytes.IndexByte(src[pos:], inst.excl)
			if idx < 0 {
				if pos >= end {
					goto Fail
				}
				pos = end
			} else {
				if idx == 0 {
					goto Fail
				}
				pos += idx
			}

		case linNegByteStar:
			idx := bytes.IndexByte(src[pos:], inst.excl)
			if idx < 0 {
				pos = end
			} else {
				pos += idx
			}

		case linNegASCIIPlus:
			excl := inst.ascii
			start := pos
			for pos < end {
				b := src[pos]
				if b < utf8.RuneSelf && excl[b>>6]&(1<<(b&63)) != 0 {
					break
				}
				pos++
			}
			if pos == start {
				goto Fail
			}

		case linNegASCIIStar:
			excl := inst.ascii
			for pos < end {
				b := src[pos]
				if b < utf8.RuneSelf && excl[b>>6]&(1<<(b&63)) != 0 {
					break
				}
				pos++
			}

		case linAnyPlus:
			if pos >= end {
				goto Fail
			}
			pos = end

		case linAnyStar:
			pos = end

		case linCapStart, linCapEnd:
			if inst.capSlot < ncap {
				caps[inst.capSlot] = pos
			}

		case linEndText:
			if pos != end {
				goto Fail
			}
		}

		pc++

		continue

	Fail:
		if sp == 0 {
			return 0, leadEnd, false
		}
		sp--
		f := frames[sp]
		pc = f.pc
		pos = f.pos
		if mask := f.resetCaps; mask != 0 && ncap > 2 {
			for slot := 2; slot < ncap; slot++ {
				if mask&(1<<uint(slot)) != 0 {
					caps[slot] = -1
				}
			}
		}
	}

	return pos, leadEnd, true
}
