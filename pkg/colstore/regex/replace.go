package regex

import (
	"bytes"
	"encoding/binary"
	"regexp/syntax"
	"strings"
	"unicode"
	"unicode/utf8"
)

type replKind uint8

const (
	replGeneral replKind = iota
	replLiteral
	replDeleteAllASCII
	replASCIIPlus
	replASCIISingle
	replNonASCIIPlus
	replNonASCIISingle
	replGeneralClassPlus
	replGeneralClassSingle
	replAnchoredWhole // anchored ^...$ linear match (matches at most once across whole string)
)

type nonASCIIMode uint8

const (
	nonASCIIRanges nonASCIIMode = iota
	nonASCII2Byte               // exact [0x80, 0x7FF]
	nonASCIIBMP                 // exact [0x80, 0xFFFF] (includes U+FFFD)
)

type replOp struct {
	lit       []byte
	group     int   // -1 for literal, >= 0 for single group index
	dupGroups []int // non-nil for duplicate named groups
}

// Replacer is an immutable compiled regular-expression replacer safe for
// concurrent use. All mutable scratch lives in caller-owned State.
type Replacer struct {
	prog      *Program
	template  string
	firstOnly bool

	kind          replKind
	ops           []replOp
	isLiteralRepl bool
	literalRepl   []byte
	needCaps      int

	// Tier A: exact literal pattern.
	patLit []byte

	// Tier B: character class parameters.
	ascii        asciiSet
	asciiLUT     [128]uint8
	nonASCIIMode nonASCIIMode
	nonASCIIAll  bool
	ranges       []rune // sorted [lo, hi] pairs from syntax.InstRune / OpCharClass
	origClass    *syntax.Regexp

	// Tier C whole-string anchored single-group fast path.
	singleGroup int // >= 0 when ops is a single group reference (e.g. "$1"), else -1
}

// ReplacementTemplate converts LynxDB's regexp_replace replacement string into
// a Go regexp.Expand template: \N inserts group N, \$ a literal dollar sign,
// and \\ a literal backslash; $N, ${N}, ${name}, and $$ pass through as Expand
// syntax. Any other backslash sequence keeps the backslash.
func ReplacementTemplate(r string) string {
	if !strings.ContainsRune(r, '\\') {
		return r
	}
	b := make([]byte, 0, len(r))
	for i := 0; i < len(r); i++ {
		if r[i] != '\\' || i+1 == len(r) {
			b = append(b, r[i])

			continue
		}
		switch next := r[i+1]; {
		case next >= '0' && next <= '9':
			j := i + 1
			for j < len(r) && r[j] >= '0' && r[j] <= '9' {
				j++
			}
			b = append(b, "${"...)
			b = append(b, r[i+1:j]...)
			b = append(b, '}')
			i = j - 1
		case next == '$':
			b = append(b, "$$"...)
			i++
		case next == '\\':
			b = append(b, '\\')
			i++
		default:
			b = append(b, '\\')
		}
	}

	return string(b)
}

// CompileReplacer compiles pattern and LynxDB replacement syntax into a Replacer.
func CompileReplacer(pattern, replacement string, firstOnly bool) (*Replacer, error) {
	prog, err := Compile(pattern)
	if err != nil {
		return nil, err
	}

	return CompileReplacerTemplate(prog, ReplacementTemplate(replacement), firstOnly), nil
}

// CompileReplacerTemplate builds a Replacer from an already-compiled Program
// and a Go regexp.Expand template string.
func CompileReplacerTemplate(prog *Program, template string, firstOnly bool) *Replacer {
	r := &Replacer{
		prog:        prog,
		template:    template,
		firstOnly:   firstOnly,
		singleGroup: -1,
	}
	r.parseTemplate(template)
	r.specialize()

	return r
}

// Program returns the underlying compiled Program.
func (r *Replacer) Program() *Program { return r.prog }

// Template returns the Go regexp.Expand template string.
func (r *Replacer) Template() string { return r.template }

// FirstOnly reports whether only the first match is replaced.
func (r *Replacer) FirstOnly() bool { return r.firstOnly }

// MinInputLen returns a conservative lower bound in bytes on inputs that can match.
func (r *Replacer) MinInputLen() int { return r.prog.minInputLen }

// AllASCIIBecomesEmpty reports whether every pure-ASCII input produces "".
func (r *Replacer) AllASCIIBecomesEmpty() bool {
	return r.kind == replDeleteAllASCII
}

// AllASCIINoOp reports whether every pure-ASCII input is returned unchanged.
func (r *Replacer) AllASCIINoOp() bool {
	return r.kind == replNonASCIIPlus || r.kind == replNonASCIISingle
}

func (r *Replacer) parseTemplate(template string) {
	names := r.prog.SubexpNames()
	numSubexp := r.prog.NumSubexp()

	var ops []replOp
	appendLit := func(s string) {
		if len(s) == 0 {
			return
		}
		if n := len(ops); n > 0 && ops[n-1].group == -1 && len(ops[n-1].dupGroups) == 0 {
			ops[n-1].lit = append(ops[n-1].lit, s...)
		} else {
			ops = append(ops, replOp{lit: []byte(s), group: -1})
		}
	}

	maxGroup := -1
	rest := template
	for len(rest) > 0 {
		before, after, ok := strings.Cut(rest, "$")
		if !ok {
			appendLit(rest)

			break
		}
		appendLit(before)
		rest = after
		if rest != "" && rest[0] == '$' {
			appendLit("$")
			rest = rest[1:]

			continue
		}
		name, num, tail, ok := extractTemplateVar(rest)
		if !ok {
			appendLit("$")

			continue
		}
		rest = tail
		if num >= 0 {
			if num <= numSubexp {
				ops = append(ops, replOp{group: num})
				if num > maxGroup {
					maxGroup = num
				}
			}
		} else {
			var matches []int
			for i, ni := range names {
				if ni == name && i > 0 {
					matches = append(matches, i)
				}
			}
			switch len(matches) {
			case 0:
				// Unknown group name expands to "".
			case 1:
				g := matches[0]
				ops = append(ops, replOp{group: g})
				if g > maxGroup {
					maxGroup = g
				}
			default:
				ops = append(ops, replOp{group: -1, dupGroups: matches})
				for _, g := range matches {
					if g > maxGroup {
						maxGroup = g
					}
				}
			}
		}
	}

	r.ops = ops
	if maxGroup < 0 {
		r.isLiteralRepl = true
		if len(ops) == 1 {
			r.literalRepl = ops[0].lit
		}
		r.needCaps = 2
	} else {
		r.needCaps = 2 * (maxGroup + 1)
		if len(ops) == 1 && ops[0].group >= 0 {
			r.singleGroup = ops[0].group
		}
	}
}

// extractTemplateVar mirrors Go stdlib regexp.extract byte-for-byte.
func extractTemplateVar(str string) (name string, num int, rest string, ok bool) {
	if str == "" {
		return "", 0, "", false
	}
	brace := false
	if str[0] == '{' {
		brace = true
		str = str[1:]
	}
	i := 0
	for i < len(str) {
		ch, size := utf8.DecodeRuneInString(str[i:])
		if !unicode.IsLetter(ch) && !unicode.IsDigit(ch) && ch != '_' {
			break
		}
		i += size
	}
	if i == 0 {
		return "", 0, "", false
	}
	name = str[:i]
	if brace {
		if i >= len(str) || str[i] != '}' {
			return "", 0, "", false
		}
		i++
	}
	num = 0
	for k := 0; k < len(name); k++ {
		if name[k] < '0' || name[k] > '9' || num >= 1e8 {
			num = -1

			break
		}
		num = num*10 + int(name[k]-'0')
	}
	if name[0] == '0' && len(name) > 1 {
		num = -1
	}

	return name, num, str[i:], true
}

func unwrapCaptures(re *syntax.Regexp) *syntax.Regexp {
	for re.Op == syntax.OpCapture {
		re = re.Sub[0]
	}

	return re
}

func (r *Replacer) specialize() {
	if r.prog.impossible {
		return
	}
	if r.isLiteralRepl {
		core := unwrapCaptures(r.prog.syntax)

		// Tier A: exact non-empty literal pattern.
		if lit, ok := exactLiteralBytes(core); ok && len(lit) > 0 {
			r.kind = replLiteral
			r.patLit = lit

			return
		}

		// Tier B: character class (+ greedy, or single rune/class).
		if r.trySpecializeCharClass(core) {
			return
		}
	}

	// Tier C whole-string anchored fast path: ^...$ linear program.
	if lp := r.prog.linear; lp != nil && lp.entry == linEntryAnchored && len(lp.ops) > 0 && lp.ops[len(lp.ops)-1].op == linEndText {
		r.kind = replAnchoredWhole
	}
}

func (r *Replacer) trySpecializeCharClass(core *syntax.Regexp) bool {
	isPlus := false
	var sub *syntax.Regexp
	switch core.Op {
	case syntax.OpPlus:
		if core.Flags&syntax.NonGreedy != 0 {
			// [x]+? matches one rune at a time, identical to [x].
			isPlus = false
		} else {
			isPlus = true
		}
		sub = unwrapCaptures(core.Sub[0])
	case syntax.OpCharClass, syntax.OpLiteral, syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		sub = core
	default:
		return false
	}

	// Single-rune literal check.
	if sub.Op == syntax.OpLiteral && len(sub.Rune) != 1 {
		return false
	}
	if sub.Op != syntax.OpCharClass && sub.Op != syntax.OpLiteral && sub.Op != syntax.OpAnyChar && sub.Op != syntax.OpAnyCharNotNL {
		return false
	}

	// Classify pure-ASCII vs non-ASCII-only vs mixed class.
	if set, ok := pureASCIIClass(sub); ok {
		r.ascii = set
		for b := 0; b < utf8.RuneSelf; b++ {
			if set.has(byte(b)) {
				r.asciiLUT[b] = 1
			}
		}
		if !r.firstOnly && len(r.literalRepl) == 0 && set[0] == ^uint64(0) && set[1] == ^uint64(0) {
			r.kind = replDeleteAllASCII

			return true
		}
		if isPlus || (!r.firstOnly && len(r.literalRepl) == 0) {
			r.kind = replASCIIPlus
		} else {
			r.kind = replASCIISingle
		}

		return true
	}

	// Build full ASCII mask + non-ASCII ranges.
	var set asciiSet
	var ranges []rune
	nonASCIIAll := false
	switch sub.Op {
	case syntax.OpAnyChar:
		set[0], set[1] = ^uint64(0), ^uint64(0)
		nonASCIIAll = true
	case syntax.OpAnyCharNotNL:
		set[0], set[1] = ^uint64(0), ^uint64(0)
		set[0] &^= 1 << '\n'
		nonASCIIAll = true
	case syntax.OpLiteral:
		ch := sub.Rune[0]
		fold := sub.Flags&syntax.FoldCase != 0
		addRune := func(x rune) {
			if x < utf8.RuneSelf {
				set.set(byte(x))
			} else {
				ranges = append(ranges, x, x)
			}
		}
		addRune(ch)
		if fold {
			for f := unicode.SimpleFold(ch); f != ch; f = unicode.SimpleFold(f) {
				addRune(f)
			}
		}
		sortRunePairs(ranges)
	case syntax.OpCharClass:
		if len(sub.Rune) < 2 {
			return false
		}
		for i := 0; i+1 < len(sub.Rune); i += 2 {
			lo, hi := sub.Rune[i], sub.Rune[i+1]
			if lo < utf8.RuneSelf {
				ascHi := hi
				if ascHi >= utf8.RuneSelf {
					ascHi = utf8.RuneSelf - 1
				}
				for ch := lo; ch <= ascHi; ch++ {
					set.set(byte(ch))
				}
			}
			if hi >= utf8.RuneSelf {
				nLo := lo
				if nLo < utf8.RuneSelf {
					nLo = utf8.RuneSelf
				}
				if nLo == utf8.RuneSelf && hi == unicode.MaxRune {
					nonASCIIAll = true
				}
				ranges = append(ranges, nLo, hi)
			}
		}
	}

	r.ascii = set
	for b := 0; b < utf8.RuneSelf; b++ {
		if set.has(byte(b)) {
			r.asciiLUT[b] = 1
		}
	}
	r.nonASCIIAll = nonASCIIAll
	r.ranges = ranges
	r.origClass = sub

	if set[0] == 0 && set[1] == 0 {
		// Pure non-ASCII class (no ASCII byte can ever match).
		if len(ranges) == 2 && ranges[0] == 0x80 && ranges[1] == 0x7FF {
			r.nonASCIIMode = nonASCII2Byte
		} else if len(ranges) == 2 && ranges[0] == 0x80 && ranges[1] == 0xFFFF {
			r.nonASCIIMode = nonASCIIBMP
		} else {
			r.nonASCIIMode = nonASCIIRanges
		}
		if isPlus || (!r.firstOnly && len(r.literalRepl) == 0) {
			r.kind = replNonASCIIPlus
		} else {
			r.kind = replNonASCIISingle
		}

		return true
	}

	if isPlus || (!r.firstOnly && len(r.literalRepl) == 0) {
		r.kind = replGeneralClassPlus
	} else {
		r.kind = replGeneralClassSingle
	}

	return true
}

func sortRunePairs(p []rune) {
	// Insertion sort on tiny slice of [lo, hi] pairs (typically <= 4 pairs).
	for i := 2; i < len(p); i += 2 {
		lo, hi := p[i], p[i+1]
		j := i - 2
		for ; j >= 0 && p[j] > lo; j -= 2 {
			p[j+2], p[j+3] = p[j], p[j+1]
		}
		p[j+2], p[j+3] = lo, hi
	}
}

func matchRuneRanges(ranges []rune, r rune) bool {
	n := len(ranges)
	if n == 2 {
		return r >= ranges[0] && r <= ranges[1]
	}
	for i := 0; i < n; i += 2 {
		if r < ranges[i] {
			return false
		}
		if r <= ranges[i+1] {
			return true
		}
	}

	return false
}

// Replace computes the replacement result for src using worker-local state st.
// When src is unchanged (no match), it returns (src, dst, false) with zero
// copies and zero appends to dst. When modified, the result bytes are appended
// to dst and returned as (res, nextDst, true).
func (r *Replacer) Replace(dst, src []byte, st *State) (res, nextDst []byte, changed bool) {
	if r.prog.impossible || len(src) < r.prog.minInputLen {
		return src, dst, false
	}
	switch r.kind {
	case replDeleteAllASCII:
		return r.replaceDeleteAllASCII(dst, src)
	case replLiteral:
		return r.replaceLiteral(dst, src)
	case replASCIIPlus:
		return r.replaceASCII(dst, src, true)
	case replASCIISingle:
		return r.replaceASCII(dst, src, false)
	case replNonASCIIPlus:
		return r.replaceNonASCII(dst, src, true)
	case replNonASCIISingle:
		return r.replaceNonASCII(dst, src, false)
	case replGeneralClassPlus:
		return r.replaceGeneralClass(dst, src, true)
	case replGeneralClassSingle:
		return r.replaceGeneralClass(dst, src, false)
	case replAnchoredWhole:
		return r.replaceAnchoredWhole(dst, src, st)
	default:
		return r.replaceGeneral(dst, src, st)
	}
}

// AppendReplace appends the replacement result for src directly to dst.
func (r *Replacer) AppendReplace(dst, src []byte, st *State) []byte {
	if r.prog.impossible || len(src) < r.prog.minInputLen {
		return append(dst, src...)
	}
	switch r.kind {
	case replDeleteAllASCII:
		return r.appendDeleteAllASCII(dst, src)
	case replLiteral:
		res, nextDst, changed := r.replaceLiteral(dst, src)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replASCIIPlus:
		res, nextDst, changed := r.replaceASCII(dst, src, true)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replASCIISingle:
		res, nextDst, changed := r.replaceASCII(dst, src, false)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replNonASCIIPlus:
		res, nextDst, changed := r.replaceNonASCII(dst, src, true)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replNonASCIISingle:
		res, nextDst, changed := r.replaceNonASCII(dst, src, false)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replGeneralClassPlus:
		res, nextDst, changed := r.replaceGeneralClass(dst, src, true)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replGeneralClassSingle:
		res, nextDst, changed := r.replaceGeneralClass(dst, src, false)
		if !changed {
			return append(dst, src...)
		}
		_ = res

		return nextDst
	case replAnchoredWhole:
		res, nextDst, changed := r.replaceAnchoredWhole(dst, src, st)
		if !changed {
			return append(dst, src...)
		}
		if len(nextDst) == len(dst) && len(res) > 0 {
			// Zero-copy subslice returned (e.g. singleGroup): copy into dst.
			return append(dst, res...)
		}

		return nextDst
	default:
		_, nextDst, changed := r.replaceGeneral(dst, src, st)
		if !changed {
			return append(dst, src...)
		}

		return nextDst
	}
}

// --- Tier A: Exact Literal Replacement ---

func (r *Replacer) replaceLiteral(dst, src []byte) ([]byte, []byte, bool) {
	pat := r.patLit
	if len(pat) == 1 {
		b := pat[0]
		idx := bytes.IndexByte(src, b)
		if idx < 0 {
			return src, dst, false
		}
		repl := r.literalRepl
		start := len(dst)
		dst = append(dst, src[:idx]...)
		dst = append(dst, repl...)
		pos := idx + 1
		if r.firstOnly {
			dst = append(dst, src[pos:]...)

			return dst[start:], dst, true
		}
		for pos < len(src) {
			next := bytes.IndexByte(src[pos:], b)
			if next < 0 {
				dst = append(dst, src[pos:]...)

				break
			}
			dst = append(dst, src[pos:pos+next]...)
			dst = append(dst, repl...)
			pos += next + 1
		}

		return dst[start:], dst, true
	}
	idx := bytes.Index(src, pat)
	if idx < 0 {
		return src, dst, false
	}
	repl := r.literalRepl
	start := len(dst)
	dst = append(dst, src[:idx]...)
	dst = append(dst, repl...)
	pos := idx + len(pat)
	if r.firstOnly {
		dst = append(dst, src[pos:]...)

		return dst[start:], dst, true
	}
	for pos < len(src) {
		next := bytes.Index(src[pos:], pat)
		if next < 0 {
			dst = append(dst, src[pos:]...)

			break
		}
		dst = append(dst, src[pos:pos+next]...)
		dst = append(dst, repl...)
		pos += next + len(pat)
	}

	return dst[start:], dst, true
}

// --- Tier B.1: Delete All ASCII ([\x00-\x7F]+ -> "") ---

func (r *Replacer) replaceDeleteAllASCII(dst, src []byte) ([]byte, []byte, bool) {
	if !HasHighBit(src) {
		if len(src) == 0 {
			return src, dst, false
		}

		return nil, dst, true
	}
	start := len(dst)
	nextDst := appendNonASCIIBytes(dst, src)
	if len(nextDst)-start == len(src) {
		return src, dst, false
	}

	return nextDst[start:], nextDst, true
}

func (r *Replacer) appendDeleteAllASCII(dst, src []byte) []byte {
	if !HasHighBit(src) {
		return dst
	}

	return appendNonASCIIBytes(dst, src)
}

// appendNonASCIIBytes appends every byte >= 0x80 of src to dst, skipping pure
// ASCII 8-byte words in one SWAR check.
func appendNonASCIIBytes(dst, src []byte) []byte {
	for len(src) >= 8 {
		_ = src[7]
		if binary.LittleEndian.Uint64(src)&highBit64 != 0 {
			for k := 0; k < 8; k++ {
				if c := src[k]; c >= utf8.RuneSelf {
					dst = append(dst, c)
				}
			}
		}
		src = src[8:]
	}
	for _, c := range src {
		if c >= utf8.RuneSelf {
			dst = append(dst, c)
		}
	}

	return dst
}

// --- Tier B.2: Pure-ASCII Character Class ---

func (r *Replacer) replaceASCII(dst, src []byte, plus bool) ([]byte, []byte, bool) {
	lut := &r.asciiLUT
	n := len(src)
	// Fast scan to first matching byte (zero-copy on miss).
	i := 0
	for i < n {
		c := src[i]
		if c < utf8.RuneSelf && lut[c] != 0 {
			break
		}
		i++
	}
	if i == n {
		return src, dst, false
	}

	repl := r.literalRepl
	start := len(dst)
	dst = append(dst, src[:i]...)

	if r.firstOnly {
		i++
		if plus {
			for i < n {
				c := src[i]
				if c >= utf8.RuneSelf || lut[c] == 0 {
					break
				}
				i++
			}
		}
		dst = append(dst, repl...)
		dst = append(dst, src[i:]...)

		return dst[start:], dst, true
	}

	if len(repl) == 0 {
		// Deletion: skip matching bytes, bulk-copy non-matching runs.
		i++
		for i < n {
			for i < n {
				c := src[i]
				if c >= utf8.RuneSelf || lut[c] == 0 {
					break
				}
				i++
			}
			runStart := i
			for i < n {
				c := src[i]
				if c < utf8.RuneSelf && lut[c] != 0 {
					break
				}
				i++
			}
			if i > runStart {
				dst = append(dst, src[runStart:i]...)
			}
		}

		return dst[start:], dst, true
	}

	for {
		dst = append(dst, repl...)
		i++
		if plus {
			for i < n {
				c := src[i]
				if c >= utf8.RuneSelf || lut[c] == 0 {
					break
				}
				i++
			}
		}
		runStart := i
		for i < n {
			c := src[i]
			if c < utf8.RuneSelf && lut[c] != 0 {
				break
			}
			i++
		}
		if i > runStart {
			dst = append(dst, src[runStart:i]...)
		}
		if i >= n {
			break
		}
	}

	return dst[start:], dst, true
}

// --- Tier B.3: Non-ASCII-Only Character Class (e.g. [\x{80}-\x{7FF}]+, [\x{80}-\x{FFFF}]+) ---

func (r *Replacer) replaceNonASCII(dst, src []byte, plus bool) ([]byte, []byte, bool) {
	if !HasHighBit(src) {
		return src, dst, false
	}
	switch r.nonASCIIMode {
	case nonASCII2Byte:
		if !r.firstOnly && len(r.literalRepl) == 0 {
			return deleteUTF82Byte(dst, src)
		}
	case nonASCIIBMP:
		if !r.firstOnly && len(r.literalRepl) == 0 {
			return deleteUTF8BMP(dst, src)
		}
	}

	n := len(src)
	ranges := r.ranges
	// Scan to first matching rune.
	i := 0
	var firstW int
	for i < n {
		if src[i] < utf8.RuneSelf {
			i++

			continue
		}
		ch, w := utf8.DecodeRune(src[i:])
		if matchRuneRanges(ranges, ch) {
			firstW = w

			break
		}
		i += w
	}
	if i >= n {
		return src, dst, false
	}

	repl := r.literalRepl
	start := len(dst)
	dst = append(dst, src[:i]...)

	if r.firstOnly {
		i += firstW
		if plus {
			for i < n && src[i] >= utf8.RuneSelf {
				ch, w := utf8.DecodeRune(src[i:])
				if !matchRuneRanges(ranges, ch) {
					break
				}
				i += w
			}
		}
		dst = append(dst, repl...)
		dst = append(dst, src[i:]...)

		return dst[start:], dst, true
	}

	w := firstW
	for {
		dst = append(dst, repl...)
		i += w
		if plus {
			for i < n && src[i] >= utf8.RuneSelf {
				ch, cw := utf8.DecodeRune(src[i:])
				if !matchRuneRanges(ranges, ch) {
					break
				}
				i += cw
			}
		}
		runStart := i
		w = 0
		for i < n {
			if src[i] < utf8.RuneSelf {
				i++

				continue
			}
			ch, cw := utf8.DecodeRune(src[i:])
			if matchRuneRanges(ranges, ch) {
				w = cw

				break
			}
			i += cw
		}
		if i > runStart {
			dst = append(dst, src[runStart:i]...)
		}
		if w == 0 {
			break
		}
	}

	return dst[start:], dst, true
}

// deleteUTF82Byte removes all valid 2-byte UTF-8 runes (U+0080..U+07FF).
// Invalid bytes (U+FFFD) and 1/3/4-byte runes are preserved identically to Go regexp.
func deleteUTF82Byte(dst, src []byte) ([]byte, []byte, bool) {
	n := len(src)
	i := 0
	// Find first valid 2-byte sequence.
	for i < n {
		b := src[i]
		if b < utf8.RuneSelf {
			i++

			continue
		}
		if b >= 0xC2 && b <= 0xDF && i+1 < n && src[i+1]&0xC0 == 0x80 {
			break
		}
		_, w := utf8.DecodeRune(src[i:])
		i += w
	}
	if i >= n {
		return src, dst, false
	}
	start := len(dst)
	dst = append(dst, src[:i]...)
	i += 2
	for i < n {
		for i < n {
			b := src[i]
			if b >= 0xC2 && b <= 0xDF && i+1 < n && src[i+1]&0xC0 == 0x80 {
				i += 2

				continue
			}

			break
		}
		runStart := i
		for i < n {
			b := src[i]
			if b < utf8.RuneSelf {
				i++

				continue
			}
			if b >= 0xC2 && b <= 0xDF && i+1 < n && src[i+1]&0xC0 == 0x80 {
				break
			}
			_, w := utf8.DecodeRune(src[i:])
			i += w
		}
		if i > runStart {
			dst = append(dst, src[runStart:i]...)
		}
	}

	return dst[start:], dst, true
}

// deleteUTF8BMP removes all runes in [U+0080..U+FFFF] (which includes all valid
// 2- and 3-byte UTF-8 runes and invalid UTF-8 bytes decoded as U+FFFD), keeping
// only ASCII bytes and valid 4-byte UTF-8 runes (U+10000..U+10FFFF).
func deleteUTF8BMP(dst, src []byte) ([]byte, []byte, bool) {
	n := len(src)
	i := 0
	for i < n {
		b := src[i]
		if b < utf8.RuneSelf {
			i++

			continue
		}
		if b < 0xF0 {
			break
		}
		ch, w := utf8.DecodeRune(src[i:])
		if ch <= 0xFFFF {
			break
		}
		i += w
	}
	if i >= n {
		return src, dst, false
	}
	start := len(dst)
	dst = append(dst, src[:i]...)
	i++
	for i < n {
		for i < n {
			b := src[i]
			if b < utf8.RuneSelf {
				break
			}
			if b < 0xF0 {
				i++

				continue
			}
			ch, _ := utf8.DecodeRune(src[i:])
			if ch <= 0xFFFF {
				i++

				continue
			}

			break
		}
		runStart := i
		for i < n {
			b := src[i]
			if b < utf8.RuneSelf {
				i++

				continue
			}
			if b < 0xF0 {
				break
			}
			ch, w := utf8.DecodeRune(src[i:])
			if ch <= 0xFFFF {
				break
			}
			i += w
		}
		if i > runStart {
			dst = append(dst, src[runStart:i]...)
		}
	}

	return dst[start:], dst, true
}

// --- Tier B.4: General Mixed ASCII + Non-ASCII Character Class ---

func (r *Replacer) replaceGeneralClass(dst, src []byte, plus bool) ([]byte, []byte, bool) {
	lut := &r.asciiLUT
	nonASCIIAll := r.nonASCIIAll
	ranges := r.ranges
	n := len(src)

	matchAt := func(pos int) (matched bool, width int) {
		b := src[pos]
		if b < utf8.RuneSelf {
			return lut[b] != 0, 1
		}
		ch, w := utf8.DecodeRune(src[pos:])
		if nonASCIIAll {
			return true, w
		}

		return matchRuneRanges(ranges, ch), w
	}

	i := 0
	var firstW int
	for i < n {
		ok, w := matchAt(i)
		if ok {
			firstW = w

			break
		}
		i += w
	}
	if i >= n {
		return src, dst, false
	}

	repl := r.literalRepl
	start := len(dst)
	dst = append(dst, src[:i]...)

	if r.firstOnly {
		i += firstW
		if plus {
			for i < n {
				ok, w := matchAt(i)
				if !ok {
					break
				}
				i += w
			}
		}
		dst = append(dst, repl...)
		dst = append(dst, src[i:]...)

		return dst[start:], dst, true
	}

	w := firstW
	for {
		dst = append(dst, repl...)
		i += w
		if plus {
			for i < n {
				ok, cw := matchAt(i)
				if !ok {
					break
				}
				i += cw
			}
		}
		runStart := i
		w = 0
		for i < n {
			ok, cw := matchAt(i)
			if ok {
				w = cw

				break
			}
			i += cw
		}
		if i > runStart {
			dst = append(dst, src[runStart:i]...)
		}
		if w == 0 {
			break
		}
	}

	return dst[start:], dst, true
}

// --- Tier C: Whole-String Anchored Linear (^...$) ---

func (r *Replacer) replaceAnchoredWhole(dst, src []byte, st *State) ([]byte, []byte, bool) {
	p := r.prog
	lp := p.linear
	if !lp.anchoredLit && len(p.anchorPfx) > 0 && !hasPrefixFold(src, p.anchorPfx, p.anchorPfxMask) {
		return src, dst, false
	}
	// Fast stack-allocated capture path for common small capture counts (e.g. Q29 "$1").
	var stackCaps [8]int
	var m []int
	if r.needCaps <= len(stackCaps) {
		startPC, pos0 := 0, 0
		if lp.anchoredLit {
			inst0 := &lp.ops[0]
			if !matchLitInst(src, 0, inst0) {
				return src, dst, false
			}
			startPC = 1
			pos0 = len(inst0.litStr)
		}
		caps := stackCaps[:r.needCaps]
		for i := range caps {
			caps[i] = -1
		}
		endPos, _, ok := lp.execFrom(src, startPC, pos0, caps)
		if !ok {
			return src, dst, false
		}
		if r.needCaps > 0 {
			caps[0] = 0
			if r.needCaps > 1 {
				caps[1] = endPos
			}
		}
		m = caps
	} else {
		m = lp.find(src, 0, r.needCaps, st)
		if m == nil {
			return src, dst, false
		}
	}
	// Single group reference (e.g. Q29 "$1"): zero-copy subslice of src!
	if g := r.singleGroup; g >= 0 {
		gi := 2 * g
		if gi+1 < len(m) && m[gi] >= 0 {
			return src[m[gi]:m[gi+1]], dst, true
		}

		return nil, dst, true
	}
	if r.isLiteralRepl {
		return r.literalRepl, dst, true
	}
	start := len(dst)
	dst = r.expand(dst, src, m)

	return dst[start:], dst, true
}

// --- Tier D: General RE2 Replacement (exact Go replaceAll semantics) ---

func (r *Replacer) replaceGeneral(dst, src []byte, st *State) ([]byte, []byte, bool) {
	if r.firstOnly {
		m := r.prog.FindSubmatchFrom(src, 0, r.needCaps, st)
		if m == nil {
			return src, dst, false
		}
		start := len(dst)
		dst = append(dst, src[:m[0]]...)
		dst = r.expand(dst, src, m)
		dst = append(dst, src[m[1]:]...)

		return dst[start:], dst, true
	}

	endPos := len(src)
	m := r.prog.FindSubmatchFrom(src, 0, r.needCaps, st)
	if m == nil {
		return src, dst, false
	}

	start := len(dst)
	lastMatchEnd := 0
	searchPos := 0

	for {
		dst = append(dst, src[lastMatchEnd:m[0]]...)
		if m[1] > lastMatchEnd || m[0] == 0 {
			dst = r.expand(dst, src, m)
		}
		lastMatchEnd = m[1]

		var width int
		if searchPos < endPos {
			if src[searchPos] < utf8.RuneSelf {
				width = 1
			} else {
				_, width = utf8.DecodeRune(src[searchPos:])
			}
		}
		switch {
		case searchPos+width > m[1]:
			searchPos += width
		case searchPos+1 > m[1]:
			searchPos++
		default:
			searchPos = m[1]
		}
		if searchPos > endPos {
			break
		}
		m = r.prog.FindSubmatchFrom(src, searchPos, r.needCaps, st)
		if m == nil {
			break
		}
	}

	dst = append(dst, src[lastMatchEnd:]...)

	return dst[start:], dst, true
}

func (r *Replacer) expand(dst, src []byte, match []int) []byte {
	if r.isLiteralRepl {
		return append(dst, r.literalRepl...)
	}
	for i := range r.ops {
		op := &r.ops[i]
		if op.group >= 0 {
			gi := 2 * op.group
			if gi+1 < len(match) && match[gi] >= 0 {
				dst = append(dst, src[match[gi]:match[gi+1]]...)
			}

			continue
		}
		if len(op.dupGroups) > 0 {
			for _, g := range op.dupGroups {
				gi := 2 * g
				if gi+1 < len(match) && match[gi] >= 0 {
					dst = append(dst, src[match[gi]:match[gi+1]]...)

					break
				}
			}

			continue
		}
		dst = append(dst, op.lit...)
	}

	return dst
}
