package regex

import (
	"regexp/syntax"
	"unicode"
	"unicode/utf8"
)

type nfaOp uint8

const (
	opFail nfaOp = iota
	opMatch
	opNop
	opAlt
	opAltMatch
	opCapture
	opEmptyWidth
	opByte            // exact single ASCII byte (b == byte(rune0))
	opRune1           // exact single non-ASCII rune (no fold)
	opASCII           // pure-ASCII character class (ascii bitset only; rejects >= 0x80)
	opASCIIOrNonASCII // ASCII bitset OR any rune >= 0x80 (e.g. [^/], \D, \W, \S)
	opClass           // ASCII bitset for < 0x80; orig.MatchRune for >= 0x80
	opAnyNotNL        // any rune except '\n'
	opAny             // any rune
)

type nfaInst struct {
	op      nfaOp
	out     uint32
	arg     uint32
	visitID int32 // >= 0 when tracked in bitState visited bitset, -1 otherwise
	rune0   rune
	ascii   asciiSet
	orig    *syntax.Inst // used only by opClass for non-ASCII runes
}

// maxBitStateBits bounds the worker-local bitState visited bitset (256 KiB).
// Inputs exceeding this budget fall back to the zero-alloc linear-time PikeVM.
const maxBitStateBits = 256 * 1024 * 8

func (p *Program) buildNFA() {
	n := len(p.prog.Inst)
	inDeg := make([]int, n)
	hasAlt := false
	if int(p.start) < n {
		inDeg[p.start]++
	}
	for i := range p.prog.Inst {
		inst := &p.prog.Inst[i]
		switch inst.Op {
		case syntax.InstAlt, syntax.InstAltMatch:
			hasAlt = true
			if int(inst.Out) < n {
				inDeg[inst.Out]++
			}
			if int(inst.Arg) < n {
				inDeg[inst.Arg]++
			}
		case syntax.InstFail, syntax.InstMatch:
		default:
			if int(inst.Out) < n {
				inDeg[inst.Out]++
			}
		}
	}

	insts := make([]nfaInst, n)
	numVisit := 0
	for i := range p.prog.Inst {
		src := &p.prog.Inst[i]
		dst := &insts[i]
		dst.out = src.Out
		dst.arg = src.Arg
		if inDeg[i] >= 2 || (hasAlt && uint32(i) == p.start && !p.anchored) {
			dst.visitID = int32(numVisit)
			numVisit++
		} else {
			dst.visitID = -1
		}

		switch src.Op {
		case syntax.InstFail:
			dst.op = opFail
		case syntax.InstMatch:
			dst.op = opMatch
		case syntax.InstNop:
			dst.op = opNop
		case syntax.InstAlt:
			dst.op = opAlt
		case syntax.InstAltMatch:
			dst.op = opAltMatch
		case syntax.InstCapture:
			dst.op = opCapture
		case syntax.InstEmptyWidth:
			dst.op = opEmptyWidth
		case syntax.InstRuneAny:
			dst.op = opAny
		case syntax.InstRuneAnyNotNL:
			dst.op = opAnyNotNL
		case syntax.InstRune1:
			r0 := src.Rune[0]
			if syntax.Flags(src.Arg)&syntax.FoldCase == 0 {
				if r0 < utf8.RuneSelf {
					dst.op = opByte
					dst.rune0 = r0
					dst.ascii.set(byte(r0))
				} else {
					dst.op = opRune1
					dst.rune0 = r0
				}
			} else {
				fillRuneClass(dst, src)
			}
		case syntax.InstRune:
			fillRuneClass(dst, src)
		}
	}

	p.insts = insts
	p.numVisit = numVisit
}

func fillRuneClass(dst *nfaInst, src *syntax.Inst) {
	var set asciiSet
	for b := 0; b < utf8.RuneSelf; b++ {
		if src.MatchRune(rune(b)) {
			set.set(byte(b))
		}
	}
	dst.ascii = set

	nonASCIIAny := false
	nonASCIIAll := false

	fold := syntax.Flags(src.Arg)&syntax.FoldCase != 0
	if len(src.Rune) == 1 {
		r0 := src.Rune[0]
		if r0 >= utf8.RuneSelf {
			nonASCIIAny = true
		}
		if fold {
			for f := unicode.SimpleFold(r0); f != r0; f = unicode.SimpleFold(f) {
				if f >= utf8.RuneSelf {
					nonASCIIAny = true

					break
				}
			}
		}
	} else {
		// Check if any pair covers >= 0x80, or covers all [0x80, MaxRune].
		for i := 0; i+1 < len(src.Rune); i += 2 {
			lo, hi := src.Rune[i], src.Rune[i+1]
			if hi >= utf8.RuneSelf {
				nonASCIIAny = true
				if lo <= utf8.RuneSelf && hi == unicode.MaxRune {
					nonASCIIAll = true
				}
			}
		}
		// FoldCase on ASCII 'k'/'s' also matches U+212A / U+017F.
		if !nonASCIIAny && fold {
			if set.has('k') || set.has('K') || set.has('s') || set.has('S') {
				nonASCIIAny = true
			}
		}
	}

	switch {
	case !nonASCIIAny:
		dst.op = opASCII
	case nonASCIIAll:
		dst.op = opASCIIOrNonASCII
	default:
		dst.op = opClass
		dst.orig = src
	}
}

// computeStartMask computes the pure-ASCII set of first bytes that can begin a
// match of p, returning hasMask == true only when every match must begin with an
// ASCII byte in a selective subset (< 96 of 128 ASCII values).
func (p *Program) computeStartMask() (asciiSet, bool) {
	var mask asciiSet
	seen := make([]bool, len(p.insts))
	stack := []uint32{p.start}
	for len(stack) > 0 {
		pc := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if int(pc) >= len(p.insts) || seen[pc] {
			continue
		}
		seen[pc] = true
		inst := &p.insts[pc]
		switch inst.op {
		case opFail:
		case opMatch, opAny, opAnyNotNL, opRune1, opASCIIOrNonASCII, opClass:
			// Can match empty or non-ASCII at start.
			return asciiSet{}, false
		case opNop, opCapture, opEmptyWidth:
			stack = append(stack, inst.out)
		case opAlt, opAltMatch:
			stack = append(stack, inst.out, inst.arg)
		case opByte:
			mask.set(byte(inst.rune0))
		case opASCII:
			mask[0] |= inst.ascii[0]
			mask[1] |= inst.ascii[1]
		}
	}
	cnt := mask.count()
	if cnt == 0 || cnt >= 96 {
		return asciiSet{}, false
	}

	return mask, true
}

func emptyOpContext(src []byte, pos int) syntax.EmptyOp {
	r1, r2 := rune(-1), rune(-1)
	if pos > 0 {
		if b := src[pos-1]; b < utf8.RuneSelf {
			r1 = rune(b)
		} else {
			r1, _ = utf8.DecodeLastRune(src[:pos])
		}
	}
	if pos < len(src) {
		if b := src[pos]; b < utf8.RuneSelf {
			r2 = rune(b)
		} else {
			r2, _ = utf8.DecodeRune(src[pos:])
		}
	}

	return syntax.EmptyOpContext(r1, r2)
}

func checkEmptyWidth(mask syntax.EmptyOp, src []byte, pos int) bool {
	switch mask {
	case syntax.EmptyBeginText:
		return pos == 0
	case syntax.EmptyEndText:
		return pos == len(src)
	case syntax.EmptyBeginText | syntax.EmptyEndText:
		return pos == 0 && len(src) == 0
	}

	return emptyOpContext(src, pos)&mask == mask
}

// findNFA executes Tier D (Sparse-BitState backtracker, falling back to PikeVM
// when the bitState budget is exceeded).
func (p *Program) findNFA(src []byte, startPos, ncap int, st *State) []int {
	if p.numVisit > 0 {
		needBits := uint64(p.numVisit) * uint64(len(src)+1)
		if needBits > maxBitStateBits {
			return p.findPikeVM(src, startPos, ncap, st)
		}
	}

	return p.findBitState(src, startPos, ncap, st)
}

func (p *Program) findBitState(src []byte, startPos, ncap int, st *State) []int {
	end := len(src)
	if p.numVisit > 0 {
		needWords := (p.numVisit*(end+1) + 31) >> 5
		if cap(st.visited) < needWords {
			st.visited = make([]uint32, needWords, needWords+needWords/4+16)
		} else {
			st.visited = st.visited[:needWords]
			clear(st.visited)
		}
	}

	if ncap > 0 {
		if cap(st.cap) < ncap {
			st.cap = make([]int, ncap)
		} else {
			st.cap = st.cap[:ncap]
		}
		if cap(st.matchCap) < ncap {
			st.matchCap = make([]int, ncap)
		} else {
			st.matchCap = st.matchCap[:ncap]
		}
		for i := range st.cap {
			st.cap[i] = -1
			st.matchCap[i] = -1
		}
	} else {
		st.cap = st.cap[:0]
		st.matchCap = st.matchCap[:0]
	}

	if p.anchored {
		if ncap > 0 {
			st.cap[0] = 0
		}
		if p.tryBacktrack(src, 0, st) {
			if ncap == 0 {
				return emptyMatchSentinel
			}

			return st.matchCap[:ncap]
		}

		return nil
	}

	// Unanchored search: try each rune boundary from startPos..end.
	// Visited bits persist across start positions so each (visitID, pos) is
	// explored at most once -> strictly O(numVisit * len(src)).
	hasPrefix := len(p.prefix) > 0
	hasStartMask := !hasPrefix && p.hasStartMask
	pos := startPos
	for pos <= end {
		if hasPrefix {
			adv := indexFoldOrExact(src[pos:], p.prefix, p.prefixMask)
			if adv < 0 {
				return nil
			}
			pos += adv
		} else if hasStartMask {
			for pos < end {
				b := src[pos]
				if b < utf8.RuneSelf {
					if p.startMask[b>>6]&(1<<(b&63)) != 0 {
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
		}

		if ncap > 0 {
			st.cap[0] = pos
		}
		if p.tryBacktrack(src, pos, st) {
			if ncap == 0 {
				return emptyMatchSentinel
			}

			return st.matchCap[:ncap]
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
}

// emptyMatchSentinel is a non-nil zero-length slice returned when ncap == 0
// and a match succeeded.
var emptyMatchSentinel = make([]int, 0)

func (p *Program) tryBacktrack(src []byte, startPos int, st *State) bool {
	insts := p.insts
	end := len(src)
	numVisit := p.numVisit
	visited := st.visited
	jobs := st.jobs[:0]
	caps := st.cap
	ncap := len(caps)

	pc := p.start
	pos := startPos
	arg := false

	// Check initial state.
	if vid := insts[pc].visitID; vid >= 0 {
		bit := pos*numVisit + int(vid)
		word := bit >> 5
		mask := uint32(1) << (uint(bit) & 31)
		if visited[word]&mask != 0 {
			st.jobs = jobs

			return false
		}
		visited[word] |= mask
	}

	goto Exec

Pop:
	if len(jobs) == 0 {
		st.jobs = jobs

		return false
	}
	{
		l := len(jobs) - 1
		j := jobs[l]
		jobs = jobs[:l]
		pc, pos, arg = j.pc, j.pos, j.arg
		goto Exec
	}

CheckAndLoop:
	if vid := insts[pc].visitID; vid >= 0 {
		bit := pos*numVisit + int(vid)
		word := bit >> 5
		mask := uint32(1) << (uint(bit) & 31)
		if visited[word]&mask != 0 {
			goto Pop
		}
		visited[word] |= mask
	}

Exec:
	inst := &insts[pc]
	switch inst.op {
	case opFail:
		goto Pop

	case opAlt:
		if arg {
			arg = false
			pc = inst.arg
			goto CheckAndLoop
		}
		jobs = append(jobs, btJob{pc: pc, arg: true, pos: pos})
		pc = inst.out
		goto CheckAndLoop

	case opAltMatch:
		switch insts[inst.out].op {
		case opByte, opRune1, opASCII, opASCIIOrNonASCII, opClass, opAny, opAnyNotNL:
			// inst.arg leads to match; try greedy end first.
			if vid := insts[inst.arg].visitID; vid < 0 {
				jobs = append(jobs, btJob{pc: inst.arg, pos: pos})
			} else {
				bit := pos*numVisit + int(vid)
				word, mask := bit>>5, uint32(1)<<(uint(bit)&31)
				if visited[word]&mask == 0 {
					visited[word] |= mask
					jobs = append(jobs, btJob{pc: inst.arg, pos: pos})
				}
			}
			pc = inst.arg
			pos = end
			goto CheckAndLoop
		}
		// Non-greedy: try current pos first, push end as fallback.
		if vid := insts[inst.out].visitID; vid < 0 {
			jobs = append(jobs, btJob{pc: inst.out, pos: end})
		} else {
			bit := end*numVisit + int(vid)
			word, mask := bit>>5, uint32(1)<<(uint(bit)&31)
			if visited[word]&mask == 0 {
				visited[word] |= mask
				jobs = append(jobs, btJob{pc: inst.out, pos: end})
			}
		}
		pc = inst.out
		goto CheckAndLoop

	case opByte:
		if pos >= end || src[pos] != byte(inst.rune0) {
			goto Pop
		}
		pos++
		pc = inst.out
		goto CheckAndLoop

	case opRune1:
		if pos >= end {
			goto Pop
		}
		r, w := utf8.DecodeRune(src[pos:])
		if r != inst.rune0 {
			goto Pop
		}
		pos += w
		pc = inst.out
		goto CheckAndLoop

	case opASCII:
		if pos >= end {
			goto Pop
		}
		b := src[pos]
		if b >= utf8.RuneSelf || inst.ascii[b>>6]&(1<<(b&63)) == 0 {
			goto Pop
		}
		pos++
		pc = inst.out
		goto CheckAndLoop

	case opASCIIOrNonASCII:
		if pos >= end {
			goto Pop
		}
		b := src[pos]
		if b < utf8.RuneSelf {
			if inst.ascii[b>>6]&(1<<(b&63)) == 0 {
				goto Pop
			}
			pos++
		} else {
			_, w := utf8.DecodeRune(src[pos:])
			pos += w
		}
		pc = inst.out
		goto CheckAndLoop

	case opClass:
		if pos >= end {
			goto Pop
		}
		b := src[pos]
		if b < utf8.RuneSelf {
			if inst.ascii[b>>6]&(1<<(b&63)) == 0 {
				goto Pop
			}
			pos++
		} else {
			r, w := utf8.DecodeRune(src[pos:])
			if !inst.orig.MatchRune(r) {
				goto Pop
			}
			pos += w
		}
		pc = inst.out
		goto CheckAndLoop

	case opAnyNotNL:
		if pos >= end {
			goto Pop
		}
		b := src[pos]
		if b < utf8.RuneSelf {
			if b == '\n' {
				goto Pop
			}
			pos++
		} else {
			_, w := utf8.DecodeRune(src[pos:])
			pos += w
		}
		pc = inst.out
		goto CheckAndLoop

	case opAny:
		if pos >= end {
			goto Pop
		}
		if src[pos] < utf8.RuneSelf {
			pos++
		} else {
			_, w := utf8.DecodeRune(src[pos:])
			pos += w
		}
		pc = inst.out
		goto CheckAndLoop

	case opCapture:
		if arg {
			caps[inst.arg] = pos
			goto Pop
		}
		if int(inst.arg) < ncap {
			jobs = append(jobs, btJob{pc: pc, arg: true, pos: caps[inst.arg]})
			caps[inst.arg] = pos
		}
		pc = inst.out
		goto CheckAndLoop

	case opEmptyWidth:
		if !checkEmptyWidth(syntax.EmptyOp(inst.arg), src, pos) {
			goto Pop
		}
		pc = inst.out
		goto CheckAndLoop

	case opNop:
		pc = inst.out
		goto CheckAndLoop

	case opMatch:
		st.jobs = jobs
		if ncap > 0 {
			if ncap > 1 {
				caps[1] = pos
			}
			copy(st.matchCap[:ncap], caps)
		}

		return true
	}

	goto Pop
}

// --- Worker-local zero-alloc PikeVM fallback (linear time O(N*M)) ---

func (st *State) pikeAllocCap(ncap int) int32 {
	if ncap == 0 {
		return -1
	}
	if n := len(st.pikeFree); n > 0 {
		id := st.pikeFree[n-1]
		st.pikeFree = st.pikeFree[:n-1]

		return id
	}
	base := len(st.pikeCaps)
	need := base + ncap
	if cap(st.pikeCaps) < need {
		grown := make([]int, need, need*2+ncap)
		copy(grown, st.pikeCaps)
		st.pikeCaps = grown
	} else {
		st.pikeCaps = st.pikeCaps[:need]
	}

	return int32(base / ncap)
}

func (st *State) pikeFreeCap(id int32) {
	if id >= 0 {
		st.pikeFree = append(st.pikeFree, id)
	}
}

func (p *Program) findPikeVM(src []byte, startPos, ncap int, st *State) []int {
	n := len(p.insts)
	if cap(st.runq.sparse) < n {
		st.runq.sparse = make([]uint32, n)
	} else {
		st.runq.sparse = st.runq.sparse[:n]
	}
	if cap(st.nextq.sparse) < n {
		st.nextq.sparse = make([]uint32, n)
	} else {
		st.nextq.sparse = st.nextq.sparse[:n]
	}
	st.runq.dense = st.runq.dense[:0]
	st.runq.live = 0
	st.nextq.dense = st.nextq.dense[:0]
	st.nextq.live = 0
	st.pikeCaps = st.pikeCaps[:0]
	st.pikeFree = st.pikeFree[:0]

	if ncap > 0 {
		if cap(st.matchCap) < ncap {
			st.matchCap = make([]int, ncap)
		} else {
			st.matchCap = st.matchCap[:ncap]
		}
		if cap(st.pikeTmp) < ncap {
			st.pikeTmp = make([]int, ncap)
		} else {
			st.pikeTmp = st.pikeTmp[:ncap]
		}
		for i := range st.matchCap {
			st.matchCap[i] = -1
			st.pikeTmp[i] = -1
		}
	}

	runq, nextq := &st.runq, &st.nextq
	end := len(src)
	matched := false
	hasPrefix := !p.anchored && len(p.prefix) > 0
	hasStartMask := !p.anchored && !hasPrefix && p.hasStartMask

	pos := startPos
	for {
		// When no threads are active, skip ahead via prefix or startMask.
		if runq.live == 0 {
			if matched {
				break
			}
			if p.anchored && pos > 0 {
				break
			}
			if hasPrefix && pos < end {
				adv := indexFoldOrExact(src[pos:], p.prefix, p.prefixMask)
				if adv < 0 {
					break
				}
				pos += adv
			} else if hasStartMask && pos < end {
				for pos < end {
					b := src[pos]
					if b < utf8.RuneSelf {
						if p.startMask[b>>6]&(1<<(b&63)) != 0 {
							break
						}
						pos++
					} else {
						_, w := utf8.DecodeRune(src[pos:])
						pos += w
					}
				}
				if pos >= end {
					break
				}
			}
		}

		// Decode current rune at pos.
		var r rune
		var width int
		if pos < end {
			if b := src[pos]; b < utf8.RuneSelf {
				r, width = rune(b), 1
			} else {
				r, width = utf8.DecodeRune(src[pos:])
			}
		} else {
			r, width = -1, 0
		}

		cond := emptyOpContext(src, pos)

		// Add new thread starting at pos if no match has been recorded yet.
		if !matched && (!p.anchored || pos == 0) {
			if ncap > 0 {
				for i := range st.pikeTmp[:ncap] {
					st.pikeTmp[i] = -1
				}
				st.pikeTmp[0] = pos
			}
			p.pikeAdd(runq, p.start, pos, st.pikeTmp[:ncap], cond, st)
		}

		// Step all threads in runq in priority order.
		nextPos := pos + width
		var nextCond syntax.EmptyOp
		nextCondValid := false

		for j := 0; j < len(runq.dense); j++ {
			e := runq.dense[j]
			if !e.live {
				continue
			}
			inst := &p.insts[e.pc]
			if inst.op == opMatch {
				matched = true
				if ncap > 0 {
					off := int(e.capIdx) * ncap
					copy(st.matchCap[:ncap], st.pikeCaps[off:off+ncap])
					if ncap > 1 {
						st.matchCap[1] = pos
					}
				}
				// Free this and all lower-priority threads in runq.
				for k := j; k < len(runq.dense); k++ {
					st.pikeFreeCap(runq.dense[k].capIdx)
				}

				break
			}

			takes := false
			if r >= 0 {
				switch inst.op {
				case opByte:
					takes = r == inst.rune0
				case opRune1:
					takes = r == inst.rune0
				case opASCII:
					takes = r < utf8.RuneSelf && inst.ascii[r>>6]&(1<<(r&63)) != 0
				case opASCIIOrNonASCII:
					takes = r >= utf8.RuneSelf || inst.ascii[r>>6]&(1<<(r&63)) != 0
				case opClass:
					if r < utf8.RuneSelf {
						takes = inst.ascii[r>>6]&(1<<(r&63)) != 0
					} else {
						takes = inst.orig.MatchRune(r)
					}
				case opAnyNotNL:
					takes = r != '\n'
				case opAny:
					takes = true
				}
			}

			if takes {
				if !nextCondValid {
					nextCond = emptyOpContext(src, nextPos)
					nextCondValid = true
				}
				if ncap > 0 {
					off := int(e.capIdx) * ncap
					copy(st.pikeTmp[:ncap], st.pikeCaps[off:off+ncap])
				}
				st.pikeFreeCap(e.capIdx)
				p.pikeAdd(nextq, inst.out, nextPos, st.pikeTmp[:ncap], nextCond, st)
			} else {
				st.pikeFreeCap(e.capIdx)
			}
		}

		runq.dense = runq.dense[:0]
		runq.live = 0
		runq, nextq = nextq, runq
		if width == 0 {
			break
		}
		pos = nextPos
	}

	// Release any remaining thread cap slabs.
	for _, e := range runq.dense {
		st.pikeFreeCap(e.capIdx)
	}
	runq.dense = runq.dense[:0]
	runq.live = 0
	nextq.dense = nextq.dense[:0]
	nextq.live = 0

	if !matched {
		return nil
	}
	if ncap == 0 {
		return emptyMatchSentinel
	}

	return st.matchCap[:ncap]
}

func (p *Program) pikeAdd(q *pikeQueue, pc uint32, pos int, capBuf []int, cond syntax.EmptyOp, st *State) {
Again:
	if int(pc) >= len(p.insts) {
		return
	}
	if j := q.sparse[pc]; j < uint32(len(q.dense)) && q.dense[j].pc == pc {
		return
	}

	inst := &p.insts[pc]
	j := len(q.dense)
	q.sparse[pc] = uint32(j)
	q.dense = append(q.dense, pikeEntry{pc: pc, capIdx: -1})

	switch inst.op {
	case opFail:
		return
	case opAlt, opAltMatch:
		p.pikeAdd(q, inst.out, pos, capBuf, cond, st)
		pc = inst.arg
		goto Again
	case opEmptyWidth:
		if cond&syntax.EmptyOp(inst.arg) == syntax.EmptyOp(inst.arg) {
			pc = inst.out
			goto Again
		}

		return
	case opNop:
		pc = inst.out
		goto Again
	case opCapture:
		if int(inst.arg) < len(capBuf) {
			old := capBuf[inst.arg]
			capBuf[inst.arg] = pos
			p.pikeAdd(q, inst.out, pos, capBuf, cond, st)
			capBuf[inst.arg] = old

			return
		}
		pc = inst.out
		goto Again
	case opMatch, opByte, opRune1, opASCII, opASCIIOrNonASCII, opClass, opAny, opAnyNotNL:
		q.dense[j].live = true
		q.live++
		ncap := len(capBuf)
		if ncap > 0 {
			id := st.pikeAllocCap(ncap)
			off := int(id) * ncap
			copy(st.pikeCaps[off:off+ncap], capBuf)
			q.dense[j].capIdx = id
		}
	}
}
