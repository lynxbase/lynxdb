// Package regex implements a pure-Go, zero-per-row-allocation RE2 execution
// layer built on Go's regexp/syntax with automatic fallback to regexp.Regexp.
//
// Compiled Programs and Replacers are immutable and safe for concurrent use;
// all mutable execution buffers live in a caller-owned State (typically one per
// executor worker) so matching, extraction, and replacement perform zero heap
// allocations per row after warmup.
package regex

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"regexp"
	"regexp/syntax"
	"unicode"
	"unicode/utf8"
	"unsafe"
)

const (
	highBit64 = 0x8080808080808080
	lowBit64  = 0x0101010101010101
)

// asciiSet is a 128-bit membership mask for ASCII bytes 0x00..0x7F.
type asciiSet [2]uint64

func (s *asciiSet) set(b byte) {
	if b < utf8.RuneSelf {
		s[b>>6] |= 1 << (b & 63)
	}
}

func (s *asciiSet) has(b byte) bool {
	return b < utf8.RuneSelf && s[b>>6]&(1<<(b&63)) != 0
}

func (s *asciiSet) count() int {
	return bits.OnesCount64(s[0]) + bits.OnesCount64(s[1])
}

// HasHighBit reports whether b contains any byte >= 0x80 using 32-byte SWAR.
func HasHighBit(b []byte) bool {
	for len(b) >= 32 {
		_ = b[31]
		w0 := binary.LittleEndian.Uint64(b[0:8])
		w1 := binary.LittleEndian.Uint64(b[8:16])
		w2 := binary.LittleEndian.Uint64(b[16:24])
		w3 := binary.LittleEndian.Uint64(b[24:32])
		if (w0|w1|w2|w3)&highBit64 != 0 {
			return true
		}
		b = b[32:]
	}
	for len(b) >= 8 {
		if binary.LittleEndian.Uint64(b)&highBit64 != 0 {
			return true
		}
		b = b[8:]
	}
	for _, c := range b {
		if c >= utf8.RuneSelf {
			return true
		}
	}

	return false
}

// Program is an immutable compiled RE2 regular expression.
type Program struct {
	pattern string
	re      *regexp.Regexp
	syntax  *syntax.Regexp // simplified AST
	prog    *syntax.Prog
	numCap  int // 2 * (numSubexp + 1)

	// Compiled flat NFA instructions for Tier D execution.
	insts     []nfaInst
	start     uint32
	startCond syntax.EmptyOp
	numVisit  int // number of instructions tracked in bitState visited bitset

	// Fast rejection metadata.
	minInputLen int
	anchored    bool // true when startCond requires EmptyBeginText
	impossible  bool // true when pattern can never match any string

	// Anchored prefix literal (when anchored and leading bytes are literal).
	anchorPfx     []byte
	anchorPfxMask []byte // non-nil when ASCII case-folded

	// Required literal anywhere in every match.
	reqNeedle     []byte
	reqNeedleMask []byte // non-nil when ASCII case-folded

	// Unanchored match-start prefix (exact literal prefix from syntax.Prog.Prefix
	// or folded ASCII prefix) for jumping directly to candidate match starts.
	prefix         []byte
	prefixMask     []byte
	prefixComplete bool

	// Selective pure-ASCII first-byte filter when prefix is empty.
	startMask    asciiSet
	hasStartMask bool

	// Optional Tier C linear bytecode program.
	linear *linearProg
}

// State holds mutable worker-local scratch buffers reused across calls to a
// Program or Replacer so per-row execution performs zero heap allocations.
// A State is not safe for concurrent use.
type State struct {
	// BitState backtracker buffers.
	visited  []uint32
	jobs     []btJob
	cap      []int
	matchCap []int

	// PikeVM buffers (used only when bitState budget is exceeded).
	runq     pikeQueue
	nextq    pikeQueue
	pikeCaps []int
	pikeFree []int32
	pikeTmp  []int
}

type btJob struct {
	pc  uint32
	arg bool
	pos int
}

type pikeEntry struct {
	pc     uint32
	capIdx int32
	live   bool
}

type pikeQueue struct {
	sparse []uint32
	dense  []pikeEntry
	live   int
}

// Empty truncates buffers so HeldBytes accounts only for memory used by the
// active query while retaining backing arrays across queries.
func (s *State) Empty() {
	s.visited = s.visited[:0]
	s.jobs = s.jobs[:0]
	s.cap = s.cap[:0]
	s.matchCap = s.matchCap[:0]
	s.runq.sparse, s.runq.dense = s.runq.sparse[:0], s.runq.dense[:0]
	s.nextq.sparse, s.nextq.dense = s.nextq.sparse[:0], s.nextq.dense[:0]
	s.pikeCaps, s.pikeFree, s.pikeTmp = s.pikeCaps[:0], s.pikeFree[:0], s.pikeTmp[:0]
}

// HeldBytes returns the capacity in bytes of buffers used since the last Empty.
func (s *State) HeldBytes() int {
	usedInt := func(x []int) int {
		if len(x) == 0 {
			return 0
		}

		return cap(x) * int(unsafe.Sizeof(int(0)))
	}
	usedU32 := func(x []uint32) int {
		if len(x) == 0 {
			return 0
		}

		return cap(x) * 4
	}
	usedI32 := func(x []int32) int {
		if len(x) == 0 {
			return 0
		}

		return cap(x) * 4
	}
	usedJobs := func(x []btJob) int {
		if len(x) == 0 {
			return 0
		}

		return cap(x) * int(unsafe.Sizeof(btJob{}))
	}
	usedEntries := func(x []pikeEntry) int {
		if len(x) == 0 {
			return 0
		}

		return cap(x) * int(unsafe.Sizeof(pikeEntry{}))
	}

	return usedU32(s.visited) +
		usedJobs(s.jobs) +
		usedInt(s.cap) +
		usedInt(s.matchCap) +
		usedU32(s.runq.sparse) + usedEntries(s.runq.dense) +
		usedU32(s.nextq.sparse) + usedEntries(s.nextq.dense) +
		usedInt(s.pikeCaps) + usedI32(s.pikeFree) + usedInt(s.pikeTmp)
}

// Compile compiles an RE2 regular expression into a Program.
func Compile(pattern string) (*Program, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return nil, err
	}
	simp := parsed.Simplify()
	prog, err := syntax.Compile(simp)
	if err != nil {
		return nil, err
	}

	p := &Program{
		pattern:   pattern,
		re:        re,
		syntax:    simp,
		prog:      prog,
		numCap:    max(prog.NumCap, 2*(re.NumSubexp()+1)),
		start:     uint32(prog.Start),
		startCond: prog.StartCond(),
	}
	if p.numCap < 2 {
		p.numCap = 2
	}
	if p.startCond == ^syntax.EmptyOp(0) || simp.Op == syntax.OpNoMatch {
		p.impossible = true
	}
	p.anchored = !p.impossible && (p.startCond&syntax.EmptyBeginText != 0)
	p.minInputLen = calcMinInputLen(simp)

	// Extract required literal (prefilter anywhere in input).
	if needle, fold := requiredLiteral(parsed); len(needle) > 0 {
		p.reqNeedle, p.reqNeedleMask = prepareLiteral(needle, fold)
	}

	// Extract exact prefix from compiled prog (matches Go regexp.Compile).
	if pfx, complete := prog.Prefix(); len(pfx) > 0 && !containsRuneError(pfx) {
		p.prefix = []byte(pfx)
		p.prefixComplete = complete
	}
	if p.anchored {
		if pfx, fold := leadingAnchoredLiteral(parsed); len(pfx) > 0 {
			p.anchorPfx, p.anchorPfxMask = prepareLiteral(pfx, fold)
		}
		// If reqNeedle is a substring of anchorPfx with same folding, don't
		// scan for reqNeedle redundantly after checking anchorPfx.
		if len(p.anchorPfx) > 0 && len(p.reqNeedle) > 0 && len(p.reqNeedle) <= len(p.anchorPfx) &&
			(p.anchorPfxMask == nil) == (p.reqNeedleMask == nil) &&
			bytes.Contains(p.anchorPfx, p.reqNeedle) {
			p.reqNeedle, p.reqNeedleMask = nil, nil
		}
	} else if len(p.prefix) == 0 {
		if pfx, fold := leadingUnanchoredLiteral(parsed); len(pfx) > 0 {
			p.prefix, p.prefixMask = prepareLiteral(pfx, fold)
		}
	}

	// Build flat NFA instructions with inline ASCII bitsets and sparse visitIDs.
	p.buildNFA()

	// Compute selective pure-ASCII start mask when no literal prefix exists.
	if !p.impossible && !p.anchored && len(p.prefix) == 0 {
		p.startMask, p.hasStartMask = p.computeStartMask()
	}

	// Try Tier C linear bytecode compilation.
	if !p.impossible {
		p.linear = compileLinear(parsed, p.numCap)
	}

	return p, nil
}

// Pattern returns the original regular expression pattern string.
func (p *Program) Pattern() string { return p.pattern }

// Regexp returns the underlying stdlib *regexp.Regexp.
func (p *Program) Regexp() *regexp.Regexp { return p.re }

// NumSubexp returns the number of parenthesized subexpressions.
func (p *Program) NumSubexp() int { return p.re.NumSubexp() }

// SubexpIndex returns the index of the first subexpression with the given name,
// or -1 if there is no such subexpression.
func (p *Program) SubexpIndex(name string) int { return p.re.SubexpIndex(name) }

// SubexpNames returns the names of the parenthesized subexpressions.
func (p *Program) SubexpNames() []string { return p.re.SubexpNames() }

// MinInputLen returns a lower bound in bytes on any string that can match p.
func (p *Program) MinInputLen() int { return p.minInputLen }

// Match reports whether p matches anywhere in src using worker-local scratch st.
func (p *Program) Match(src []byte, st *State) bool {
	if p.impossible || len(src) < p.minInputLen {
		return false
	}
	if p.anchored && len(p.anchorPfx) > 0 && !hasPrefixFold(src, p.anchorPfx, p.anchorPfxMask) {
		return false
	}
	if p.linear != nil {
		if p.linear.entry != linEntryAnchored && len(p.reqNeedle) > 0 && indexFoldOrExact(src, p.reqNeedle, p.reqNeedleMask) < 0 {
			return false
		}

		return p.linear.find(src, 0, 0, st) != nil
	}
	if len(p.reqNeedle) > 0 && indexFoldOrExact(src, p.reqNeedle, p.reqNeedleMask) < 0 {
		return false
	}

	return p.findNFA(src, 0, 0, st) != nil
}

// FindIndex returns the byte span [start, end) of the leftmost-first match in
// src, or ok == false when there is no match.
func (p *Program) FindIndex(src []byte, st *State) (start, end int, ok bool) {
	m := p.FindSubmatchFrom(src, 0, 2, st)
	if len(m) < 2 {
		return 0, 0, false
	}

	return m[0], m[1], true
}

// FindSubmatch returns the leftmost-first match and capture-group byte indices
// in src, or nil when there is no match. The returned slice aliases st and is
// valid until the next call using st.
func (p *Program) FindSubmatch(src []byte, st *State) []int {
	return p.FindSubmatchFrom(src, 0, p.numCap, st)
}

// FindSubmatchFrom finds the leftmost-first match starting at or after pos,
// recording at most ncap capture positions (0 for match existence, 2 for whole
// match bounds, p.numCap for all groups). The returned slice aliases st.
func (p *Program) FindSubmatchFrom(src []byte, pos, ncap int, st *State) []int {
	if p.impossible || pos > len(src) || len(src)-pos < p.minInputLen {
		return nil
	}
	if p.anchored {
		if pos != 0 {
			return nil
		}
		if len(p.anchorPfx) > 0 && !hasPrefixFold(src, p.anchorPfx, p.anchorPfxMask) {
			return nil
		}
	}
	if ncap > p.numCap {
		ncap = p.numCap
	}
	if p.linear != nil {
		if p.linear.entry != linEntryAnchored && len(p.reqNeedle) > 0 && indexFoldOrExact(src[pos:], p.reqNeedle, p.reqNeedleMask) < 0 {
			return nil
		}

		return p.linear.find(src, pos, ncap, st)
	}
	if len(p.reqNeedle) > 0 && indexFoldOrExact(src[pos:], p.reqNeedle, p.reqNeedleMask) < 0 {
		return nil
	}

	return p.findNFA(src, pos, ncap, st)
}

// --- Prefilter & AST analysis helpers ---

func prepareLiteral(s string, fold bool) (needle, mask []byte) {
	if !fold {
		return []byte(s), nil
	}
	needle = make([]byte, len(s))
	mask = make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		needle[i] = c
		if c >= 'a' && c <= 'z' {
			mask[i] = 0x20
		}
	}

	return needle, mask
}

func containsRuneError(s string) bool {
	for _, r := range s {
		if r == utf8.RuneError {
			return true
		}
	}

	return false
}

func hasPrefixFold(src, pfx, mask []byte) bool {
	if len(src) < len(pfx) {
		return false
	}
	if mask == nil {
		return bytes.Equal(src[:len(pfx)], pfx)
	}

	return equalFold(src[:len(pfx)], pfx, mask)
}

func indexFoldOrExact(src, needle, mask []byte) int {
	if mask == nil {
		return bytes.Index(src, needle)
	}

	return indexFold(src, needle, mask)
}

// indexFold returns the first offset in text matching lowercase ASCII needle
// with fold mask (0x20 under ASCII letters), or -1.
func indexFold(text, needle, mask []byte) int {
	n := len(needle)
	if n == 0 || n > len(text) {
		return -1
	}
	first, last := lowBit64*uint64(needle[0]), lowBit64*uint64(needle[n-1])
	firstFold, lastFold := lowBit64*uint64(mask[0]), lowBit64*uint64(mask[n-1])
	i := 0
	for ; i+n+7 <= len(text); i += 8 {
		a := binary.LittleEndian.Uint64(text[i:]) | firstFold
		b := binary.LittleEndian.Uint64(text[i+n-1:]) | lastFold
		differ := (a ^ first) | (b ^ last)
		for found := (differ - lowBit64) &^ differ & highBit64; found != 0; found &= found - 1 {
			at := i + bits.TrailingZeros64(found)>>3
			if equalFold(text[at:at+n], needle, mask) {
				return at
			}
		}
	}
	for ; i+n <= len(text); i++ {
		if text[i]|mask[0] == needle[0] && equalFold(text[i:i+n], needle, mask) {
			return i
		}
	}

	return -1
}

func equalFold(text, needle, mask []byte) bool {
	i := 0
	for ; i+8 <= len(needle); i += 8 {
		if binary.LittleEndian.Uint64(text[i:])|binary.LittleEndian.Uint64(mask[i:]) != binary.LittleEndian.Uint64(needle[i:]) {
			return false
		}
	}
	for ; i < len(needle); i++ {
		if text[i]|mask[i] != needle[i] {
			return false
		}
	}

	return true
}

type litRune struct {
	r    rune
	fold bool
}

func breaksASCIIFold(l litRune) bool {
	if l.r >= utf8.RuneSelf {
		return true
	}

	return l.fold && (l.r|0x20 == 'k' || l.r|0x20 == 's')
}

// requiredLiteral returns the longest literal string that every match of re
// must contain, and whether matching is ASCII case-insensitive.
func requiredLiteral(re *syntax.Regexp) (needle string, fold bool) {
	var runs [][]litRune
	requiredRuns(re, &runs)
	for _, run := range runs {
		anyFold := false
		for _, l := range run {
			anyFold = anyFold || l.fold
		}
		for start := 0; start < len(run); {
			end := start
			for end < len(run) && run[end].r != utf8.RuneError && (!anyFold || !breaksASCIIFold(run[end])) {
				end++
			}
			var piece []byte
			for _, l := range run[start:end] {
				piece = utf8.AppendRune(piece, l.r)
			}
			if len(piece) > len(needle) {
				needle, fold = string(piece), anyFold
			}
			start = end + 1
		}
	}

	return needle, fold
}

func requiredRuns(re *syntax.Regexp, runs *[][]litRune) {
	appendLit := func(re *syntax.Regexp, run []litRune) []litRune {
		for _, r := range re.Rune {
			run = append(run, litRune{r, re.Flags&syntax.FoldCase != 0})
		}

		return run
	}
	switch re.Op {
	case syntax.OpLiteral:
		*runs = append(*runs, appendLit(re, nil))
	case syntax.OpCapture, syntax.OpPlus:
		requiredRuns(re.Sub[0], runs)
	case syntax.OpRepeat:
		if re.Min >= 1 {
			requiredRuns(re.Sub[0], runs)
		}
	case syntax.OpConcat:
		var run []litRune
		for _, sub := range re.Sub {
			if sub.Op == syntax.OpLiteral {
				run = appendLit(sub, run)

				continue
			}
			if run != nil {
				*runs = append(*runs, run)
				run = nil
			}
			requiredRuns(sub, runs)
		}
		if run != nil {
			*runs = append(*runs, run)
		}
	}
}

// leadingAnchoredLiteral extracts the longest literal prefix immediately
// following BeginText at the start of re.
func leadingAnchoredLiteral(re *syntax.Regexp) (pfx string, fold bool) {
	var run []litRune
	var walk func(r *syntax.Regexp, sawBegin *bool) bool
	walk = func(r *syntax.Regexp, sawBegin *bool) bool {
		switch r.Op {
		case syntax.OpBeginText:
			*sawBegin = true

			return true
		case syntax.OpEmptyMatch:
			return true
		case syntax.OpCapture:
			return walk(r.Sub[0], sawBegin)
		case syntax.OpConcat:
			for _, sub := range r.Sub {
				if !walk(sub, sawBegin) {
					return false
				}
			}

			return true
		case syntax.OpLiteral:
			if !*sawBegin {
				return false
			}
			f := r.Flags&syntax.FoldCase != 0
			for _, ch := range r.Rune {
				lr := litRune{ch, f}
				if ch == utf8.RuneError || (f && breaksASCIIFold(lr)) {
					return false
				}
				run = append(run, lr)
			}

			return true
		}

		return false
	}
	sawBegin := false
	walk(re, &sawBegin)

	return buildLeadingRun(run)
}

// leadingUnanchoredLiteral extracts a folded or exact leading literal from re
// when syntax.Prog.Prefix returned empty (e.g., case-folded leading literal).
func leadingUnanchoredLiteral(re *syntax.Regexp) (pfx string, fold bool) {
	var run []litRune
	var walk func(r *syntax.Regexp) bool
	walk = func(r *syntax.Regexp) bool {
		switch r.Op {
		case syntax.OpEmptyMatch:
			return true
		case syntax.OpCapture:
			return walk(r.Sub[0])
		case syntax.OpConcat:
			for _, sub := range r.Sub {
				if !walk(sub) {
					return false
				}
			}

			return true
		case syntax.OpLiteral:
			f := r.Flags&syntax.FoldCase != 0
			for _, ch := range r.Rune {
				lr := litRune{ch, f}
				if ch == utf8.RuneError || (f && breaksASCIIFold(lr)) {
					return false
				}
				run = append(run, lr)
			}

			return true
		}

		return false
	}
	walk(re)

	return buildLeadingRun(run)
}

func buildLeadingRun(run []litRune) (string, bool) {
	if len(run) == 0 {
		return "", false
	}
	anyFold := false
	for _, l := range run {
		anyFold = anyFold || l.fold
	}
	var out []byte
	for _, l := range run {
		if anyFold && breaksASCIIFold(l) {
			break
		}
		out = utf8.AppendRune(out, l.r)
	}
	if len(out) == 0 {
		return "", false
	}

	return string(out), anyFold
}

func minRuneByteLen(r rune) int {
	if r == utf8.RuneError {
		// Any invalid single byte decodes as utf8.RuneError.
		return 1
	}
	n := utf8.RuneLen(r)
	if n < 1 {
		return 1
	}

	return n
}

func minRuneFoldByteLen(r rune) int {
	m := minRuneByteLen(r)
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if n := minRuneByteLen(f); n < m {
			m = n
		}
	}

	return m
}

// calcMinInputLen returns a conservative lower bound (in bytes) on any input
// string that can match re.
func calcMinInputLen(re *syntax.Regexp) int {
	const maxCap = 1 << 20
	switch re.Op {
	case syntax.OpNoMatch:
		return maxCap
	case syntax.OpEmptyMatch, syntax.OpBeginLine, syntax.OpEndLine,
		syntax.OpBeginText, syntax.OpEndText, syntax.OpWordBoundary, syntax.OpNoWordBoundary,
		syntax.OpStar, syntax.OpQuest:
		return 0
	case syntax.OpAnyCharNotNL, syntax.OpAnyChar:
		return 1
	case syntax.OpLiteral:
		fold := re.Flags&syntax.FoldCase != 0
		sum := 0
		for _, r := range re.Rune {
			if fold {
				sum += minRuneFoldByteLen(r)
			} else {
				sum += minRuneByteLen(r)
			}
		}

		return min(sum, maxCap)
	case syntax.OpCharClass:
		if len(re.Rune) < 2 {
			return maxCap
		}
		best := 4
		for i := 0; i+1 < len(re.Rune); i += 2 {
			lo, hi := re.Rune[i], re.Rune[i+1]
			if lo <= utf8.RuneError && utf8.RuneError <= hi {
				return 1
			}
			if n := minRuneByteLen(lo); n < best {
				best = n
			}
		}

		return best
	case syntax.OpCapture, syntax.OpPlus:
		return calcMinInputLen(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min <= 0 {
			return 0
		}
		sub := calcMinInputLen(re.Sub[0])
		if sub == 0 {
			return 0
		}
		if re.Min > maxCap/sub {
			return maxCap
		}

		return re.Min * sub
	case syntax.OpConcat:
		sum := 0
		for _, sub := range re.Sub {
			sum += calcMinInputLen(sub)
			if sum >= maxCap {
				return maxCap
			}
		}

		return sum
	case syntax.OpAlternate:
		if len(re.Sub) == 0 {
			return maxCap
		}
		best := calcMinInputLen(re.Sub[0])
		for _, sub := range re.Sub[1:] {
			if n := calcMinInputLen(sub); n < best {
				best = n
			}
		}

		return best
	}

	return 0
}
