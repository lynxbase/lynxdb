package tokenfilter

import (
	"encoding/binary"
	"regexp/syntax"
	"slices"
	"sort"
	"sync"
	"unicode"
	"unicode/utf8"
	"unsafe"
)

// automaton answers whether a regular expression matches anywhere in a text
// by walking a deterministic automaton whose states are built as texts
// reach them: one table lookup per ASCII byte.
type automaton struct {
	prog     *syntax.Prog
	needLine bool // expression uses EmptyBeginLine or EmptyEndLine
	needWord bool // expression uses EmptyWordBoundary or EmptyNoWordBoundary
	// bounds holds, in ascending order, rune boundaries strictly above
	// utf8.RuneSelf separating non-ASCII equivalence classes.
	bounds []rune
	// Immutable NFA start/restart sets computed once per expression so
	// per-goroutine states allocate only their transition tables.
	start        []uint32
	startMeta    uint8
	startKey     string
	startMatch   bool
	emptyMatch   bool
	restartOther []uint32
	restartNL    []uint32
	// caches holds the states built so far, one set per goroutine at work.
	caches sync.Pool
}

const (
	// maxStates and maxTableBytes bound the states of one cache and their
	// tables of moves; an expression that needs more is left to the library.
	maxStates     = 4096
	maxTableBytes = 2 << 20

	stateUnknown = 0
	stateMatched = -1
	stateFull    = -2

	knownEmptyOps = syntax.EmptyBeginLine | syntax.EmptyEndLine |
		syntax.EmptyBeginText | syntax.EmptyEndText |
		syntax.EmptyWordBoundary | syntax.EmptyNoWordBoundary

	lookaheadEmptyOps = syntax.EmptyEndText | syntax.EmptyEndLine |
		syntax.EmptyWordBoundary | syntax.EmptyNoWordBoundary

	// Previous-rune categories packed into the low 2 bits of states.meta[s].
	prevStart uint8 = 0
	prevNL    uint8 = 1
	prevWord  uint8 = 2
	prevOther uint8 = 3
	metaPrev  uint8 = 3

	metaEndMatch uint8 = 1 << 2
	metaSelfLoop uint8 = 1 << 3
)

var zeroASCII [1 << 7]int32

// newAutomaton returns the automaton of an expression, or nil when compilation
// fails or uses an unknown empty-width assertion.
func newAutomaton(re *syntax.Regexp) *automaton {
	prog, err := syntax.Compile(re.Simplify())
	if err != nil {
		return nil
	}
	a := &automaton{prog: prog}
	for i := range prog.Inst {
		inst := &prog.Inst[i]
		if inst.Op == syntax.InstEmptyWidth {
			arg := syntax.EmptyOp(inst.Arg)
			if arg&^knownEmptyOps != 0 {
				return nil
			}
			if arg&(syntax.EmptyBeginLine|syntax.EmptyEndLine) != 0 {
				a.needLine = true
			}
			if arg&(syntax.EmptyWordBoundary|syntax.EmptyNoWordBoundary) != 0 {
				a.needWord = true
			}
		}
	}
	addRange := func(lo, hi rune) {
		if hi < utf8.RuneSelf {
			return
		}
		if lo > utf8.RuneSelf {
			a.bounds = append(a.bounds, lo)
		}
		if hi < unicode.MaxRune {
			a.bounds = append(a.bounds, hi+1)
		}
	}
	edge := func(r rune) { addRange(r, r) }
	for i := range prog.Inst {
		inst := &prog.Inst[i]
		switch {
		case inst.Op != syntax.InstRune && inst.Op != syntax.InstRune1:
		case len(inst.Rune) == 1:
			edge(inst.Rune[0])
			if syntax.Flags(inst.Arg)&syntax.FoldCase != 0 {
				for r := unicode.SimpleFold(inst.Rune[0]); r != inst.Rune[0]; r = unicode.SimpleFold(r) {
					edge(r)
				}
			}
		default:
			for j := 0; j+1 < len(inst.Rune); j += 2 {
				addRange(inst.Rune[j], inst.Rune[j+1])
			}
		}
	}
	slices.Sort(a.bounds)
	a.bounds = slices.Compact(a.bounds)

	// Precompute start and restart closures once across all goroutines.
	var tmp states
	tmp.auto = a
	tmp.prog = prog
	tmp.seen = make([]uint32, len(prog.Inst))

	tmp.begin()
	a.restartOther = slices.Clone(tmp.closureDefer(nil, uint32(prog.Start), prevOther))
	if a.needLine {
		tmp.begin()
		a.restartNL = slices.Clone(tmp.closureDefer(nil, uint32(prog.Start), prevNL))
	}
	tmp.begin()
	start := slices.Clone(tmp.closureDefer(nil, uint32(prog.Start), prevStart))
	hasPending := false
	for _, pc := range start {
		switch prog.Inst[pc].Op {
		case syntax.InstMatch:
			a.startMatch = true
		case syntax.InstEmptyWidth:
			hasPending = true
		}
	}
	startPrev := prevOther
	if hasPending {
		startPrev = prevStart
	}
	slices.Sort(start)
	a.start = start
	a.startMeta = startPrev
	if hasPending && tmp.matchesAtEnd(start, startPrev) {
		a.startMeta |= metaEndMatch
	}
	a.emptyMatch = a.startMatch || a.startMeta&metaEndMatch != 0
	keyWords := make([]uint32, 1+len(start))
	keyWords[0] = uint32(startPrev)
	copy(keyWords[1:], start)
	a.startKey = string(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(keyWords))), 4*len(keyWords)))

	a.caches.New = func() any { return newStates(a) }

	return a
}

// class returns the non-ASCII equivalence class of r (r >= utf8.RuneSelf).
func (a *automaton) class(r rune) int {
	if len(a.bounds) == 0 {
		return 0
	}

	return sort.Search(len(a.bounds), func(i int) bool { return a.bounds[i] > r })
}

func (a *automaton) prevKind(r rune) uint8 {
	if a.needLine && r == '\n' {
		return prevNL
	}
	if a.needWord && syntax.IsWordChar(r) {
		return prevWord
	}

	return prevOther
}

func emptyFlags(prev uint8, next rune) syntax.EmptyOp {
	var op syntax.EmptyOp
	switch prev {
	case prevStart:
		op |= syntax.EmptyBeginText | syntax.EmptyBeginLine
	case prevNL:
		op |= syntax.EmptyBeginLine
	}
	if next < 0 {
		op |= syntax.EmptyEndText | syntax.EmptyEndLine
	} else if next == '\n' {
		op |= syntax.EmptyEndLine
	}
	if (prev == prevWord) != syntax.IsWordChar(next) {
		op |= syntax.EmptyWordBoundary
	} else {
		op |= syntax.EmptyNoWordBoundary
	}

	return op
}

// states is the part of an automaton built so far. State 1 is the one at
// the start of a text; the others are numbered as they are met.
type states struct {
	auto *automaton
	prog *syntax.Prog
	// ascii holds, for state s and byte b, the state after b at s<<7|b;
	// wide holds the same for non-ASCII rune classes and is allocated lazily
	// on the first non-ASCII rune.
	ascii   []int32
	wide    []int32
	classes int
	limit   int // most states the tables may hold
	// sets holds the instructions of each state and meta packs prev (bits 0..1),
	// metaEndMatch (bit 2), and metaSelfLoop (bit 3).
	sets        [][]uint32
	meta        []uint8
	ids         map[string]int32
	hasSelfLoop bool

	seen   []uint32 // per instruction, the mark of the closure that took it
	mark   uint32
	stack  []uint32
	active []uint32
	next   []uint32
}

func newStates(a *automaton) *states {
	c := &states{
		auto:    a,
		prog:    a.prog,
		classes: len(a.bounds) + 1,
		limit:   max(8, min(maxStates, maxTableBytes/(4*(1<<7)))),
		ascii:   make([]int32, 2<<7),
		sets:    make([][]uint32, 2),
		meta:    make([]uint8, 2),
		seen:    make([]uint32, len(a.prog.Inst)),
	}
	c.sets[1] = a.start
	c.meta[1] = a.startMeta

	return c
}

// closureDefer appends to set the instructions reachable from pc given prev
// without knowing the next rune: rune consumers, InstMatch, and assertions
// that depend on the next rune (held pending until step or end-of-text).
func (c *states) closureDefer(set []uint32, pc uint32, prev uint8) []uint32 {
	c.stack = append(c.stack[:0], pc)
	for len(c.stack) > 0 {
		pc := c.stack[len(c.stack)-1]
		c.stack = c.stack[:len(c.stack)-1]
		if c.seen[pc] == c.mark {
			continue
		}
		c.seen[pc] = c.mark
		inst := &c.prog.Inst[pc]
		switch inst.Op {
		case syntax.InstAlt, syntax.InstAltMatch:
			c.stack = append(c.stack, inst.Arg, inst.Out)
		case syntax.InstCapture, syntax.InstNop:
			c.stack = append(c.stack, inst.Out)
		case syntax.InstEmptyWidth:
			need := syntax.EmptyOp(inst.Arg)
			switch {
			case need&syntax.EmptyBeginText != 0 && prev != prevStart:
			case need&syntax.EmptyBeginLine != 0 && prev != prevStart && prev != prevNL:
			case need&lookaheadEmptyOps != 0:
				set = append(set, pc)
			default:
				c.stack = append(c.stack, inst.Out)
			}
		case syntax.InstFail:
		default:
			set = append(set, pc)
		}
	}

	return set
}

// closureResolve appends to set all non-empty-width instructions reachable
// from pc when the exact empty-width flags at the current boundary are known.
func (c *states) closureResolve(set []uint32, pc uint32, flags syntax.EmptyOp) []uint32 {
	c.stack = append(c.stack[:0], pc)
	for len(c.stack) > 0 {
		pc := c.stack[len(c.stack)-1]
		c.stack = c.stack[:len(c.stack)-1]
		if c.seen[pc] == c.mark {
			continue
		}
		c.seen[pc] = c.mark
		inst := &c.prog.Inst[pc]
		switch inst.Op {
		case syntax.InstAlt, syntax.InstAltMatch:
			c.stack = append(c.stack, inst.Arg, inst.Out)
		case syntax.InstCapture, syntax.InstNop:
			c.stack = append(c.stack, inst.Out)
		case syntax.InstEmptyWidth:
			if syntax.EmptyOp(inst.Arg)&^flags == 0 {
				c.stack = append(c.stack, inst.Out)
			}
		case syntax.InstFail:
		default:
			set = append(set, pc)
		}
	}

	return set
}

// begin starts the set of a state; every closure into it shares one mark.
func (c *states) begin() {
	c.mark++
	if c.mark == 0 {
		clear(c.seen)
		c.mark = 1
	}
}

func (c *states) matchesAtEnd(set []uint32, prev uint8) bool {
	c.begin()
	flags := emptyFlags(prev, -1)
	c.stack = c.stack[:0]
	for _, pc := range set {
		if c.prog.Inst[pc].Op == syntax.InstEmptyWidth {
			c.stack = append(c.stack, pc)
		}
	}
	for len(c.stack) > 0 {
		pc := c.stack[len(c.stack)-1]
		c.stack = c.stack[:len(c.stack)-1]
		if c.seen[pc] == c.mark {
			continue
		}
		c.seen[pc] = c.mark
		inst := &c.prog.Inst[pc]
		switch inst.Op {
		case syntax.InstMatch:
			return true
		case syntax.InstAlt, syntax.InstAltMatch:
			c.stack = append(c.stack, inst.Arg, inst.Out)
		case syntax.InstCapture, syntax.InstNop:
			c.stack = append(c.stack, inst.Out)
		case syntax.InstEmptyWidth:
			if syntax.EmptyOp(inst.Arg)&^flags == 0 {
				c.stack = append(c.stack, inst.Out)
			}
		}
	}

	return false
}

// step returns the state after r in state s, stateMatched when the
// expression has matched, or stateFull when the cache has no room.
func (c *states) step(s int32, r rune) int32 {
	active := c.sets[s]
	hasPending := false
	for _, pc := range active {
		if c.prog.Inst[pc].Op == syntax.InstEmptyWidth {
			hasPending = true

			break
		}
	}
	if hasPending {
		flags := emptyFlags(c.meta[s]&metaPrev, r)
		c.begin()
		resolved := c.active[:0]
		for _, pc := range active {
			if c.prog.Inst[pc].Op == syntax.InstEmptyWidth {
				resolved = c.closureResolve(resolved, pc, flags)
			} else if c.seen[pc] != c.mark {
				c.seen[pc] = c.mark
				resolved = append(resolved, pc)
			}
		}
		c.active = resolved
		for _, pc := range resolved {
			if c.prog.Inst[pc].Op == syntax.InstMatch {
				return stateMatched
			}
		}
		active = resolved
	}

	nextPrev := c.auto.prevKind(r)
	c.begin()
	next := append(c.next[:0], 0) // slot 0 holds statePrev for c.ids key
	for _, pc := range active {
		inst := &c.prog.Inst[pc]
		var takes bool
		switch inst.Op {
		case syntax.InstRune1:
			takes = inst.Rune[0] == r || (syntax.Flags(inst.Arg)&syntax.FoldCase != 0 && inst.MatchRune(r))
		case syntax.InstRune:
			takes = inst.MatchRune(r)
		case syntax.InstRuneAny:
			takes = true
		case syntax.InstRuneAnyNotNL:
			takes = r != '\n'
		}
		if takes {
			next = c.closureDefer(next, inst.Out, nextPrev)
		}
	}
	restart := c.auto.restartOther
	if nextPrev == prevNL {
		restart = c.auto.restartNL
	}
	for _, pc := range restart {
		if c.seen[pc] != c.mark {
			c.seen[pc] = c.mark
			next = append(next, pc)
		}
	}
	c.next = next
	pcs := next[1:]
	nextPending := false
	for _, pc := range pcs {
		switch c.prog.Inst[pc].Op {
		case syntax.InstMatch:
			return stateMatched
		case syntax.InstEmptyWidth:
			nextPending = true
		}
	}
	statePrev := prevOther
	if nextPending {
		statePrev = nextPrev
	}
	next[0] = uint32(statePrev)
	slices.Sort(pcs)
	key := unsafe.String((*byte)(unsafe.Pointer(unsafe.SliceData(next))), 4*len(next))
	if c.ids == nil {
		c.ids = map[string]int32{c.auto.startKey: 1}
	}
	if id, ok := c.ids[key]; ok {
		return id
	}
	if len(c.sets) >= c.limit {
		return stateFull
	}
	id := int32(len(c.sets))
	set := slices.Clone(pcs)
	m := statePrev
	if nextPending && c.matchesAtEnd(set, statePrev) {
		m |= metaEndMatch
	}
	c.sets = append(c.sets, set)
	c.meta = append(c.meta, m)
	c.ascii = append(c.ascii, zeroASCII[:]...)
	if c.wide != nil {
		n := len(c.wide)
		c.wide = slices.Grow(c.wide, c.classes)[:n+c.classes]
		clear(c.wide[n:])
	}
	c.ids[string(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(next))), 4*len(next)))] = id

	return id
}

// stepASCII fills the cold ASCII cache entry for (s, b) and marks s as a
// self-loop state once all common log/English bytes stay in s. Requiring all
// nine high-frequency bytes prevents delimiter-anchored and letter-prefixed
// patterns from re-testing failed 8-byte chunks.
func (c *states) stepASCII(s int32, b byte) int32 {
	next := c.step(s, rune(b))
	if next != stateFull {
		base := int(s) << 7
		c.ascii[base|int(b)] = next
		if next == s {
			switch b {
			case ' ', 'e', 't', 'a', 'o', 'i', 'n', 's', 'r':
				row := c.ascii[base : base+128]
				if row[' '] == s && row['e'] == s && row['t'] == s && row['a'] == s &&
					row['o'] == s && row['i'] == s && row['n'] == s && row['s'] == s && row['r'] == s {
					c.meta[s] |= metaSelfLoop
					c.hasSelfLoop = true
				}
			}
		}
	}

	return next
}

func (c *states) stepWide(s int32, r rune) int32 {
	if c.wide == nil {
		limit := max(8, min(maxStates, maxTableBytes/(4*(1<<7+c.classes))))
		if len(c.sets) > limit {
			return stateFull
		}
		c.limit = limit
		c.wide = make([]int32, len(c.sets)*c.classes)
	}
	at := int(s)*c.classes + c.auto.class(r)
	next := c.wide[at]
	if next == stateUnknown {
		if next = c.step(s, r); next != stateFull {
			c.wide[at] = next
		}
	}

	return next
}

// match reports whether the expression matches in text; decided is false
// when the cache ran out of room and the answer has to come from elsewhere.
func (c *states) match(text []byte) (matched, decided bool) {
	n := len(text)
	if n == 0 {
		return c.auto.emptyMatch, true
	}
	if c.auto.startMatch {
		return true, true
	}
	if c.hasSelfLoop {
		return c.matchSelfLoop(text)
	}
	s := int32(1)
	asciiBase := unsafe.Pointer(unsafe.SliceData(c.ascii))
	textBase := unsafe.Pointer(unsafe.SliceData(text))
	for i := 0; i < n; {
		b := *(*byte)(unsafe.Add(textBase, i))
		var next int32
		if b < utf8.RuneSelf {
			i++
			next = *(*int32)(unsafe.Add(asciiBase, (uintptr(s)<<7|uintptr(b))<<2))
			if next > 0 {
				s = next

				continue
			}
			if next == stateUnknown {
				next = c.stepASCII(s, b)
				asciiBase = unsafe.Pointer(unsafe.SliceData(c.ascii))
			}
		} else {
			r, size := utf8.DecodeRune(text[i:])
			i += size
			next = c.stepWide(s, r)
			asciiBase = unsafe.Pointer(unsafe.SliceData(c.ascii))
		}
		if next == stateMatched {
			return true, true
		}
		if next == stateFull {
			return false, false
		}
		s = next
	}

	return c.meta[s]&metaEndMatch != 0, true
}

// matchSelfLoop is match with an 8-byte branchless self-loop fast-skip for
// states whose common ASCII bytes all stay in the same state, breaking the
// serial L1 load-to-use latency chain.
func (c *states) matchSelfLoop(text []byte) (matched, decided bool) {
	n := len(text)
	s := int32(1)
	asciiBase := unsafe.Pointer(unsafe.SliceData(c.ascii))
	metaBase := unsafe.Pointer(unsafe.SliceData(c.meta))
	textBase := unsafe.Pointer(unsafe.SliceData(text))
	for i := 0; i < n; {
		b := *(*byte)(unsafe.Add(textBase, i))
		var next int32
		if b < utf8.RuneSelf {
			i++
			next = *(*int32)(unsafe.Add(asciiBase, (uintptr(s)<<7|uintptr(b))<<2))
			if next > 0 {
				if next == s && *(*uint8)(unsafe.Add(metaBase, uintptr(s)))&metaSelfLoop != 0 {
					row := (*[128]int32)(unsafe.Add(asciiBase, uintptr(s)<<9))
					for i+8 <= n {
						w := binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(textBase, i))[:])
						if w&highBits != 0 {
							break
						}
						d := (row[w&0x7f] ^ s) |
							(row[(w>>8)&0x7f] ^ s) |
							(row[(w>>16)&0x7f] ^ s) |
							(row[(w>>24)&0x7f] ^ s) |
							(row[(w>>32)&0x7f] ^ s) |
							(row[(w>>40)&0x7f] ^ s) |
							(row[(w>>48)&0x7f] ^ s) |
							(row[(w>>56)&0x7f] ^ s)
						if d != 0 {
							break
						}
						i += 8
					}
				}
				s = next

				continue
			}
			if next == stateUnknown {
				next = c.stepASCII(s, b)
				asciiBase = unsafe.Pointer(unsafe.SliceData(c.ascii))
				metaBase = unsafe.Pointer(unsafe.SliceData(c.meta))
			}
		} else {
			r, size := utf8.DecodeRune(text[i:])
			i += size
			next = c.stepWide(s, r)
			asciiBase = unsafe.Pointer(unsafe.SliceData(c.ascii))
			metaBase = unsafe.Pointer(unsafe.SliceData(c.meta))
		}
		if next == stateMatched {
			return true, true
		}
		if next == stateFull {
			return false, false
		}
		s = next
	}

	return c.meta[s]&metaEndMatch != 0, true
}
