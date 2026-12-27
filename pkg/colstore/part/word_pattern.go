package part

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/tokenfilter"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// AllASCII reports whether every unlisted word summarized by s consists solely
// of ASCII letters and digits ([0-9a-z]).
func (s *UnlistedSummary) AllASCII() bool {
	return s.anyChar>>36 == 0
}

func bytesRequireNonHex(b []byte) bool {
	for _, c := range b {
		if summaryCharMask[c]&^hexCharMask != 0 {
			return true
		}
	}

	return false
}

func maskHasLengthInRange(lenMask uint64, minLen, maxLen int) bool {
	if lenMask == 0 {
		return false
	}
	lo := uint(min(max(minLen-1, 0), 63))
	if maxLen == 0 || maxLen >= 64 {
		return lenMask>>lo != 0
	}
	if minLen > maxLen {
		return false
	}
	hi := uint(maxLen - 1)

	return lenMask&(((uint64(1)<<(hi-lo+1))-1)<<lo) != 0
}

func (s *UnlistedSummary) hasLengthInRange(minLen, maxLen int) bool {
	return maskHasLengthInRange(s.lenMask, minLen, maxLen)
}

func (s *UnlistedSummary) hasAllTrigrams(lit []byte) bool {
	if len(lit) < 3 {
		return true
	}
	v := uint64(lit[0]) | uint64(lit[1])<<8
	for i := 2; i < len(lit); i++ {
		v = (v | uint64(lit[i])<<16) & 0xffffff
		b := (v * 0x9e3779b97f4a7c15) >> 56
		if s.trigram3[b>>6]&(uint64(1)<<(b&63)) == 0 {
			return false
		}
		v >>= 8
	}

	return true
}

func (s *UnlistedSummary) hasAllChars(lit []byte) bool {
	anyChar := s.anyChar
	for _, c := range lit {
		if anyChar&summaryCharMask[c] == 0 {
			return false
		}
	}

	return true
}

func (s *UnlistedSummary) nhHasAllChars(lit []byte) bool {
	anyChar := s.nhAnyChar
	for _, c := range lit {
		if anyChar&summaryCharMask[c] == 0 {
			return false
		}
	}

	return true
}

func (s *UnlistedSummary) nhHasAllTrigrams(lit []byte) bool {
	if len(lit) < 3 {
		return true
	}
	v := uint64(lit[0]) | uint64(lit[1])<<8
	for i := 2; i < len(lit); i++ {
		v = (v | uint64(lit[i])<<16) & 0xffffff
		b := ((v * 0x9e3779b97f4a7c15) >> 32) & 4095
		if s.nhTrigram3[b>>6]&(uint64(1)<<(b&63)) == 0 {
			return false
		}
		v >>= 8
	}

	return true
}

func (s *UnlistedSummary) nhMayMatchPrefix(prefix []byte) bool {
	if len(prefix) == 0 {
		return s.nhLenMask != 0
	}
	if s.nhLenMask>>uint(min(len(prefix)-1, 63)) == 0 {
		return false
	}
	if s.nhPos0&summaryCharMask[prefix[0]] == 0 {
		return false
	}
	if len(prefix) >= 2 {
		if s.nhPos1&summaryCharMask[prefix[1]] == 0 || s.nhPrefix2&(1<<summaryPrefix2Bit(prefix)) == 0 {
			return false
		}
	}
	if len(prefix) >= 3 {
		if s.nhPos2&summaryCharMask[prefix[2]] == 0 {
			return false
		}
		p3 := uint64(prefix[0]) | uint64(prefix[1])<<8 | uint64(prefix[2])<<16
		if !bloomHas1024(&s.nhPrefix3, p3) {
			return false
		}
	}
	if len(prefix) >= 4 {
		p4 := uint64(prefix[0]) | uint64(prefix[1])<<8 | uint64(prefix[2])<<16 | uint64(prefix[3])<<24
		if !bloomHas1024(&s.nhPrefix4, p4) {
			return false
		}
	}
	if !s.nhHasAllChars(prefix) {
		return false
	}

	return s.nhHasAllTrigrams(prefix)
}

func (s *UnlistedSummary) nhMayMatchSuffix(sfx []byte) bool {
	n := len(sfx)
	if n == 0 {
		return s.nhLenMask != 0
	}
	if s.nhLenMask>>uint(min(n-1, 63)) == 0 {
		return false
	}
	if s.nhLastChar&summaryCharMask[sfx[n-1]] == 0 {
		return false
	}
	if n >= 3 {
		s3 := uint64(sfx[n-3]) | uint64(sfx[n-2])<<8 | uint64(sfx[n-1])<<16
		if !bloomHas1024(&s.nhSuffix3, s3) {
			return false
		}
	}
	if n >= 4 {
		s4 := uint64(sfx[n-4]) | uint64(sfx[n-3])<<8 | uint64(sfx[n-2])<<16 | uint64(sfx[n-1])<<24
		if !bloomHas1024(&s.nhSuffix4, s4) {
			return false
		}
	}
	if !s.nhHasAllChars(sfx) {
		return false
	}

	return s.nhHasAllTrigrams(sfx)
}

// MayMatchSubstring reports whether any unlisted word summarized by s may
// contain the folded bytes of sub.
func (s *UnlistedSummary) MayMatchSubstring(sub []byte) bool {
	if len(sub) == 0 {
		return s.lenMask != 0
	}
	if !s.hasLengthInRange(len(sub), 0) {
		return false
	}
	if !s.hasAllChars(sub) {
		return false
	}
	if !s.hasAllTrigrams(sub) {
		return false
	}
	if s.hasV2 && bytesRequireNonHex(sub) {
		if !maskHasLengthInRange(s.nhLenMask, len(sub), 0) || !s.nhHasAllChars(sub) || !s.nhHasAllTrigrams(sub) {
			return false
		}
	}

	return true
}

// MayMatchGlob reports whether any unlisted word summarized by s may match the
// folded single-token glob pattern pat (containing folded token bytes, '*',
// and '?').
func (s *UnlistedSummary) MayMatchGlob(pat []byte) bool {
	if len(pat) == 0 || s.lenMask == 0 {
		return false
	}
	litBytes, qMarks := 0, 0
	hasStar := false
	requiresNonHex := false
	for _, c := range pat {
		switch c {
		case '*':
			hasStar = true
		case '?':
			qMarks++
		default:
			litBytes++
			if summaryCharMask[c]&^hexCharMask != 0 {
				requiresNonHex = true
			}
		}
	}
	minBytes := litBytes + qMarks
	maxBytes := 0
	allASCII := s.AllASCII()
	if !hasStar {
		if allASCII {
			maxBytes = litBytes + qMarks
		} else {
			maxBytes = litBytes + qMarks*utf8.UTFMax
		}
	}
	if !s.hasLengthInRange(minBytes, maxBytes) {
		return false
	}
	// Leading literal prefix before first wildcard.
	pfxEnd := bytes.IndexAny(pat, "*?")
	if pfxEnd < 0 {
		pfxEnd = len(pat)
	}
	if pfxEnd > 0 && !s.MayMatchPrefix(pat[:pfxEnd]) {
		return false
	}
	// Trailing literal suffix after last wildcard.
	sfxStart := len(pat)
	for sfxStart > 0 && pat[sfxStart-1] != '*' && pat[sfxStart-1] != '?' {
		sfxStart--
	}
	sfx := pat[sfxStart:]
	if len(sfx) > 0 {
		if s.lastChar&summaryCharMask[sfx[len(sfx)-1]] == 0 {
			return false
		}
	}
	// Fixed byte positions 0..2 before the first '*' are exact on ASCII-only
	// unlisted words (1 rune == 1 byte).
	if allASCII {
		for i := 0; i < len(pat) && i < 3; i++ {
			c := pat[i]
			if c == '*' {
				break
			}
			if c == '?' {
				continue
			}
			switch i {
			case 0:
				if s.pos0&summaryCharMask[c] == 0 {
					return false
				}
			case 1:
				if s.pos1&summaryCharMask[c] == 0 {
					return false
				}
			case 2:
				if s.pos2&summaryCharMask[c] == 0 {
					return false
				}
			}
		}
	}
	// Required literal characters and 3-grams from every literal segment.
	for start := 0; start < len(pat); {
		if pat[start] == '*' || pat[start] == '?' {
			start++

			continue
		}
		end := start + 1
		for end < len(pat) && pat[end] != '*' && pat[end] != '?' {
			end++
		}
		seg := pat[start:end]
		if !s.hasAllChars(seg) || !s.hasAllTrigrams(seg) {
			return false
		}
		start = end
	}

	if s.hasV2 && requiresNonHex {
		nhAllASCII := s.nhAnyChar>>36 == 0
		nhMaxBytes := 0
		if !hasStar {
			if nhAllASCII {
				nhMaxBytes = litBytes + qMarks
			} else {
				nhMaxBytes = litBytes + qMarks*utf8.UTFMax
			}
		}
		if !maskHasLengthInRange(s.nhLenMask, minBytes, nhMaxBytes) {
			return false
		}
		if pfxEnd > 0 && !s.nhMayMatchPrefix(pat[:pfxEnd]) {
			return false
		}
		if len(sfx) > 0 && !s.nhMayMatchSuffix(sfx) {
			return false
		}
		if nhAllASCII {
			for i := 0; i < len(pat) && i < 3; i++ {
				c := pat[i]
				if c == '*' {
					break
				}
				if c == '?' {
					continue
				}
				switch i {
				case 0:
					if s.nhPos0&summaryCharMask[c] == 0 {
						return false
					}
				case 1:
					if s.nhPos1&summaryCharMask[c] == 0 {
						return false
					}
				case 2:
					if s.nhPos2&summaryCharMask[c] == 0 {
						return false
					}
				}
			}
		}
		for start := 0; start < len(pat); {
			if pat[start] == '*' || pat[start] == '?' {
				start++

				continue
			}
			end := start + 1
			for end < len(pat) && pat[end] != '*' && pat[end] != '?' {
				end++
			}
			seg := pat[start:end]
			if !s.nhHasAllChars(seg) || !s.nhHasAllTrigrams(seg) {
				return false
			}
			start = end
		}
	}

	return true
}

// MayMatchFuzzy reports whether any unlisted word summarized by s may match
// folded word within edits (with optional prefixRunes fixed leading runes and
// swaps enabling adjacent Damerau-Levenshtein transpositions).
func (s *UnlistedSummary) MayMatchFuzzy(word []byte, edits, prefixRunes int, swaps bool) bool {
	if len(word) == 0 {
		return s.lenMask != 0
	}
	if s.lenMask == 0 {
		return false
	}
	if edits <= 0 {
		return s.MayMatchPrefix(word)
	}
	asciiWord := !hasNonASCII(word)
	var head []byte
	if prefixRunes > 0 {
		if asciiWord {
			head = word[:min(prefixRunes, len(word))]
		} else {
			off := 0
			for r := 0; r < prefixRunes && off < len(word); r++ {
				_, sz := utf8.DecodeRune(word[off:])
				off += sz
			}
			head = word[:off]
		}
		if len(head) > 0 && !s.MayMatchPrefix(head) {
			return false
		}
	}
	var runeLen int
	if asciiWord {
		runeLen = len(word)
	} else {
		runeLen = utf8.RuneCount(word)
	}
	minBytes := max(runeLen-edits, 1)
	var maxBytes int
	if asciiWord && s.AllASCII() {
		maxBytes = runeLen + edits
	} else {
		maxBytes = len(word) + edits*utf8.UTFMax
	}
	if !s.hasLengthInRange(minBytes, maxBytes) {
		return false
	}
	if !asciiWord {
		if s.hasV2 && len(head) > 0 && bytesRequireNonHex(head) {
			if !maskHasLengthInRange(s.nhLenMask, minBytes, maxBytes) || !s.nhMayMatchPrefix(head) {
				return false
			}
		}

		return true
	}
	// Each character position of word whose byte never occurs in any unlisted
	// word requires a deletion or substitution edit to eliminate.
	anyChar := s.anyChar
	missing := 0
	nonHexCount := 0
	for _, c := range word {
		m := summaryCharMask[c]
		if anyChar&m == 0 {
			missing++
			if missing > edits {
				return false
			}
		}
		if m&^hexCharMask != 0 {
			nonHexCount++
		}
	}
	// Pigeonhole over 3-grams: one adjacent transposition (ab -> ba) destroys
	// at most 4 consecutive 3-grams; a non-swap edit destroys at most 3.
	// An unlisted word within k edits shares at least (L-2) - perEdit*k
	// positional 3-grams whenever L - 2 > perEdit*k (L >= 4*(k+1)-1 with swaps:
	// L >= 7 for k=1, L >= 11 for k=2).
	perEdit := 3
	if swaps {
		perEdit = 4
	}
	nGrams := len(word) - 2
	if nGrams > perEdit*edits {
		need := nGrams - perEdit*edits
		hits := 0
		v := uint64(word[0]) | uint64(word[1])<<8
		for i := 2; i < len(word); i++ {
			v = (v | uint64(word[i])<<16) & 0xffffff
			b := (v * 0x9e3779b97f4a7c15) >> 56
			if s.trigram3[b>>6]&(uint64(1)<<(b&63)) != 0 {
				hits++
				if hits >= need {
					break
				}
			}
			v >>= 8
		}
		if hits < need {
			return false
		}
	}

	if s.hasV2 && (nonHexCount > edits || (len(head) > 0 && bytesRequireNonHex(head))) {
		nhMaxBytes := len(word) + edits*utf8.UTFMax
		if s.nhAnyChar>>36 == 0 {
			nhMaxBytes = runeLen + edits
		}
		if !maskHasLengthInRange(s.nhLenMask, minBytes, nhMaxBytes) {
			return false
		}
		if len(head) > 0 && !s.nhMayMatchPrefix(head) {
			return false
		}
		nhAny := s.nhAnyChar
		nhMissing := 0
		for _, c := range word {
			if nhAny&summaryCharMask[c] == 0 {
				nhMissing++
				if nhMissing > edits {
					return false
				}
			}
		}
		if nGrams > perEdit*edits {
			need := nGrams - perEdit*edits
			hits := 0
			v := uint64(word[0]) | uint64(word[1])<<8
			for i := 2; i < len(word); i++ {
				v = (v | uint64(word[i])<<16) & 0xffffff
				b := ((v * 0x9e3779b97f4a7c15) >> 32) & 4095
				if s.nhTrigram3[b>>6]&(uint64(1)<<(b&63)) != 0 {
					hits++
					if hits >= need {
						break
					}
				}
				v >>= 8
			}
			if hits < need {
				return false
			}
		}
	}

	return true
}

// MayMatch reports whether any unlisted word summarized by s may match pat.
func (s *UnlistedSummary) MayMatch(pat *tokenfilter.Pattern) bool {
	if s.lenMask == 0 {
		return false
	}
	var infoBuf tokenfilter.WordPatternInfo
	info, ok := pat.WordPatternPtr()
	if !ok {
		infoBuf, ok = pat.WordPattern()
		if !ok {
			if w, isWord := pat.AppendWord(nil); isWord {
				return s.MayMatchPrefix(w)
			}
			if pfx, isPfx := pat.AppendPrefix(nil); isPfx {
				return s.MayMatchPrefix(pfx)
			}

			return true
		}
		info = &infoBuf
	}
	if info.Never {
		return false
	}
	switch info.Kind {
	case tokenfilter.WordPatGlob:
		return s.MayMatchGlob(info.Literal)
	case tokenfilter.WordPatSubstring:
		return s.MayMatchSubstring(info.Literal)
	case tokenfilter.WordPatFuzzy:
		return s.MayMatchFuzzy(info.Literal, info.Edits, info.PrefixRunes, info.Swaps)
	case tokenfilter.WordPatRegexp:
		// Guard RE2 (?i) SimpleFold (ſ->s, K->k) by requiring all-ASCII unlisted tokens.
		if !s.AllASCII() {
			return true
		}
		if info.MinBytes > 0 || info.MaxBytes > 0 {
			if !s.hasLengthInRange(info.MinBytes, info.MaxBytes) {
				return false
			}
		}
		if len(info.SummaryPrefix) > 0 && !s.MayMatchPrefix(info.SummaryPrefix) {
			return false
		}
		if len(info.Suffix) > 0 {
			if s.lastChar&summaryCharMask[info.Suffix[len(info.Suffix)-1]] == 0 {
				return false
			}
			if info.MinBytes > 0 && info.MinBytes == info.MaxBytes {
				off := info.MinBytes - len(info.Suffix)
				for i, c := range info.Suffix {
					switch off + i {
					case 0:
						if s.pos0&summaryCharMask[c] == 0 {
							return false
						}
					case 1:
						if s.pos1&summaryCharMask[c] == 0 {
							return false
						}
					case 2:
						if s.pos2&summaryCharMask[c] == 0 {
							return false
						}
					}
				}
			}
		}
		requiresNonHex := bytesRequireNonHex(info.SummaryPrefix) || bytesRequireNonHex(info.Suffix)
		for _, lit := range info.Literals {
			if !s.hasAllChars(lit) || !s.hasAllTrigrams(lit) {
				return false
			}
			if !requiresNonHex && bytesRequireNonHex(lit) {
				requiresNonHex = true
			}
		}
		if len(info.Anchor) > 0 && !hasNonASCII(info.Anchor) {
			if !s.hasAllChars(info.Anchor) || !s.hasAllTrigrams(info.Anchor) {
				return false
			}
			if !requiresNonHex && bytesRequireNonHex(info.Anchor) {
				requiresNonHex = true
			}
		}
		if s.hasV2 && requiresNonHex {
			if info.MinBytes > 0 || info.MaxBytes > 0 {
				if !maskHasLengthInRange(s.nhLenMask, info.MinBytes, info.MaxBytes) {
					return false
				}
			}
			if len(info.SummaryPrefix) > 0 && !s.nhMayMatchPrefix(info.SummaryPrefix) {
				return false
			}
			if len(info.Suffix) > 0 {
				if !s.nhMayMatchSuffix(info.Suffix) {
					return false
				}
				if info.MinBytes > 0 && info.MinBytes == info.MaxBytes {
					off := info.MinBytes - len(info.Suffix)
					for i, c := range info.Suffix {
						switch off + i {
						case 0:
							if s.nhPos0&summaryCharMask[c] == 0 {
								return false
							}
						case 1:
							if s.nhPos1&summaryCharMask[c] == 0 {
								return false
							}
						case 2:
							if s.nhPos2&summaryCharMask[c] == 0 {
								return false
							}
						}
					}
				}
			}
			for _, lit := range info.Literals {
				if !s.nhHasAllChars(lit) || !s.nhHasAllTrigrams(lit) {
					return false
				}
			}
			if len(info.Anchor) > 0 && !hasNonASCII(info.Anchor) {
				if !s.nhHasAllChars(info.Anchor) || !s.nhHasAllTrigrams(info.Anchor) {
					return false
				}
			}
		}

		return true
	}

	return true
}

// CanSettlePattern reports whether the directory alone can settle pat: either
// every word is listed, or the unlisted-word summary rules out pat among
// omitted words.
func (x *WordIndex) CanSettlePattern(pat *tokenfilter.Pattern) bool {
	if x.complete {
		return true
	}
	if !x.hasSummary {
		return false
	}
	x.ensureSummary()

	return !x.summary.MayMatch(pat)
}

// ListBytesIDs returns the sum of decoded list byte sizes for the given word IDs.
func (x *WordIndex) ListBytesIDs(ids []int) int {
	n := 0
	for _, i := range ids {
		n += int(listMetaBytes(binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])))
	}

	return n
}

// AppendWords appends the distinct values that hold any word in ids,
// ascending: rows of the block for a flat chunk, entries of a dictionary.
func (x *WordIndex) AppendWords(ids []int, dst []uint32) ([]uint32, error) {
	if len(ids) == 0 {
		return dst, nil
	}
	if len(ids) == 1 {
		return x.AppendList(ids[0], dst)
	}
	if x.groups == 0 {
		union := vec.Bitmap(grow(x.union, vec.BitmapWords(x.universe)))
		clear(union)
		x.union = union
		if err := x.OrWords(ids, union); err != nil {
			return dst, err
		}

		return union.AppendSet(dst), nil
	}
	if err := x.ensureSectionsForIDs(ids); err != nil {
		return dst, err
	}
	if err := x.ensureGroupCodes(); err != nil {
		return dst, err
	}
	member := grow(x.member, (x.groups+63)/64)
	clear(member)
	x.member = member
	for _, i := range ids {
		meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
		if meta>>14 == listSingle {
			id := uint32(meta & maxListBytes)
			if int(id) >= x.groups {
				return dst, ErrCorrupt
			}
			member[id>>6] |= 1 << (id & 63)

			continue
		}
		var list []byte
		if x.secCount == 0 {
			list = x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
		} else {
			list = x.secDecoded[x.wordSection(i)][x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
		}
		if err := orListBitmap(member, list, uint16(meta>>14), x.groups); err != nil {
			return dst, err
		}
	}
	for r, k := range x.codes {
		if member[k>>6]&(1<<(k&63)) != 0 {
			dst = append(dst, uint32(r))
		}
	}

	return dst, nil
}

// OrRange sets in dst every value holding any word in [lo, hi): rows of the
// block for a flat chunk, entries of a dictionary.
func (x *WordIndex) OrRange(lo, hi int, dst vec.Bitmap) error {
	if lo >= hi {
		return nil
	}
	needLists := false
	for i := lo; i < hi; i++ {
		if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 != listSingle {
			needLists = true

			break
		}
	}
	if x.secCount == 0 {
		if needLists || x.groups != 0 {
			if err := x.loadLists(); err != nil {
				return err
			}
		}
	} else {
		var needMask uint16
		if needLists {
			if err := x.buildSectionOffs(); err != nil {
				return err
			}
		}
		for i := lo; i < hi; i++ {
			k := x.wordSection(i)
			if k >= int(x.secCount) {
				return ErrCorrupt
			}
			if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 == listSingle {
				continue
			}
			bit := uint16(1) << uint(k)
			if x.secLoaded&bit == 0 {
				needMask |= bit
			}
		}
		needCodes := x.groups != 0 && !x.codesLoaded
		x.adviseSections(needMask, needCodes)
		for m := needMask; m != 0; m &= m - 1 {
			if err := x.loadListSection(bits.TrailingZeros16(m)); err != nil {
				return err
			}
		}
		if needCodes {
			if err := x.loadGroupCodes(); err != nil {
				return err
			}
		}
	}
	if x.groups != 0 {
		if err := x.ensureGroupCodes(); err != nil {
			return err
		}
		member := grow(x.member, (x.groups+63)/64)
		clear(member)
		x.member = member
		for i := lo; i < hi; i++ {
			meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
			if meta>>14 == listSingle {
				id := uint32(meta & maxListBytes)
				if int(id) >= x.groups {
					return ErrCorrupt
				}
				member[id>>6] |= 1 << (id & 63)

				continue
			}
			var list []byte
			if x.secCount == 0 {
				list = x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
			} else {
				list = x.secDecoded[x.wordSection(i)][x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
			}
			if err := orListBitmap(member, list, uint16(meta>>14), x.groups); err != nil {
				return err
			}
		}
		orGroupCodesBitmap(x.codes, member, dst)

		return nil
	}
	for i := lo; i < hi; i++ {
		meta := binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])
		if meta>>14 == listSingle {
			id := uint32(meta & maxListBytes)
			if int(id) >= x.universe {
				return ErrCorrupt
			}
			dst[id>>6] |= 1 << (id & 63)

			continue
		}
		var list []byte
		if x.secCount == 0 {
			list = x.decoded[x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
		} else {
			list = x.secDecoded[x.wordSection(i)][x.offs[i] : x.offs[i]+uint32(meta&maxListBytes)]
		}
		if err := orListBitmap(dst, list, uint16(meta>>14), x.universe); err != nil {
			return err
		}
	}

	return nil
}

// orGroupCodesBitmap sets bit r in dst for every row r whose group code
// codes[r] is set in member.
func orGroupCodesBitmap(codes []uint32, member []uint64, dst vec.Bitmap) {
	n := len(codes)
	if n == 0 || len(member) == 0 {
		return
	}
	full := n >> 6
	if full > 0 {
		_ = dst[full-1]
	}
	if len(member) == 1 {
		m0 := member[0]
		for wi := range full {
			chunk := codes[wi<<6 : wi<<6+64 : wi<<6+64]
			var w uint64
			for i := 0; i < 64; i += 8 {
				c := chunk[i : i+8 : i+8]
				w |= ((m0 >> (c[0] & 63)) & 1) << uint(i+0)
				w |= ((m0 >> (c[1] & 63)) & 1) << uint(i+1)
				w |= ((m0 >> (c[2] & 63)) & 1) << uint(i+2)
				w |= ((m0 >> (c[3] & 63)) & 1) << uint(i+3)
				w |= ((m0 >> (c[4] & 63)) & 1) << uint(i+4)
				w |= ((m0 >> (c[5] & 63)) & 1) << uint(i+5)
				w |= ((m0 >> (c[6] & 63)) & 1) << uint(i+6)
				w |= ((m0 >> (c[7] & 63)) & 1) << uint(i+7)
			}
			dst[wi] |= w
		}
		if tail := n & 63; tail != 0 {
			base := full << 6
			var w uint64
			for i, k := range codes[base:] {
				w |= ((m0 >> (k & 63)) & 1) << uint(i)
			}
			dst[full] |= w
		}

		return
	}
	for wi := range full {
		chunk := codes[wi<<6 : wi<<6+64 : wi<<6+64]
		var w uint64
		for i := 0; i < 64; i += 8 {
			c := chunk[i : i+8 : i+8]
			w |= ((member[c[0]>>6] >> (c[0] & 63)) & 1) << uint(i+0)
			w |= ((member[c[1]>>6] >> (c[1] & 63)) & 1) << uint(i+1)
			w |= ((member[c[2]>>6] >> (c[2] & 63)) & 1) << uint(i+2)
			w |= ((member[c[3]>>6] >> (c[3] & 63)) & 1) << uint(i+3)
			w |= ((member[c[4]>>6] >> (c[4] & 63)) & 1) << uint(i+4)
			w |= ((member[c[5]>>6] >> (c[5] & 63)) & 1) << uint(i+5)
			w |= ((member[c[6]>>6] >> (c[6] & 63)) & 1) << uint(i+6)
			w |= ((member[c[7]>>6] >> (c[7] & 63)) & 1) << uint(i+7)
		}
		dst[wi] |= w
	}
	if tail := n & 63; tail != 0 {
		base := full << 6
		var w uint64
		for i, k := range codes[base:] {
			w |= ((member[k>>6] >> (k & 63)) & 1) << uint(i)
		}
		dst[full] |= w
	}
}

func (x *WordIndex) ensureSectionsForIDs(ids []int) error {
	needLists := false
	for _, i := range ids {
		if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 != listSingle {
			needLists = true

			break
		}
	}
	if x.secCount == 0 {
		if needLists || x.groups != 0 {
			return x.loadLists()
		}

		return nil
	}
	var needMask uint16
	if needLists {
		if err := x.buildSectionOffs(); err != nil {
			return err
		}
	}
	for _, i := range ids {
		k := x.wordSection(i)
		if k >= int(x.secCount) {
			return ErrCorrupt
		}
		if binary.LittleEndian.Uint16(x.meta[i*wordEntry+2:])>>14 == listSingle {
			continue
		}
		bit := uint16(1) << uint(k)
		if x.secLoaded&bit == 0 {
			needMask |= bit
		}
	}
	needCodes := x.groups != 0 && !x.codesLoaded
	x.adviseSections(needMask, needCodes)
	for m := needMask; m != 0; m &= m - 1 {
		if err := x.loadListSection(bits.TrailingZeros16(m)); err != nil {
			return err
		}
	}
	if needCodes {
		if err := x.loadGroupCodes(); err != nil {
			return err
		}
	}

	return nil
}

// copyWordTail copies words[srcOff : srcOff+n] into curBuf[dstOff : dstOff+n]
// using a single 8-byte load/store when n <= 8 and words has 8 bytes of slack,
// avoiding runtime.memmove calls on short front-coded suffixes.
func copyWordTail(curBuf *[maxWordBytes + 8]byte, dstOff int, words []byte, srcOff, n int) {
	if n <= 8 && srcOff+8 <= len(words) {
		binary.LittleEndian.PutUint64(curBuf[dstOff:], binary.LittleEndian.Uint64(words[srcOff:]))

		return
	}
	copy(curBuf[dstOff:], words[srcOff:srcOff+n])
}

// AppendMatchingWords appends to dst, in ascending word-ID order, every listed
// word in x that matches pat.
func (x *WordIndex) AppendMatchingWords(dst []int, pat *tokenfilter.Pattern) []int {
	dst, _ = x.AppendMatchingWordsChecked(dst, pat)

	return dst
}

// AppendMatchingWordsChecked appends to dst, in ascending word-ID order, every
// listed word in x that matches pat, and reports whether a non-ASCII word was
// encountered that could fold differently under ASCII-only or RE2 case rules.
func (x *WordIndex) AppendMatchingWordsChecked(dst []int, pat *tokenfilter.Pattern) (ids []int, sawNonASCII bool) {
	if x.n == 0 {
		return dst, false
	}
	var infoBuf tokenfilter.WordPatternInfo
	info, ok := pat.WordPatternPtr()
	if !ok {
		infoBuf, ok = pat.WordPattern()
		if !ok {
			if w, isWord := pat.AppendWord(nil); isWord {
				if id, found := x.Find(w); found {
					return append(dst, id), false
				}

				return dst, false
			}
			if pfx, isPfx := pat.AppendPrefix(nil); isPfx {
				lo, hi := x.FindPrefix(pfx)
				for i := lo; i < hi; i++ {
					dst = append(dst, i)
				}

				return dst, pat.PrefixHasIK() && x.HasNonASCIIWord(lo, hi)
			}

			return dst, false
		}
		info = &infoBuf
	}
	if info.Never {
		return dst, false
	}
	lo, hi := 0, x.n
	if len(info.Prefix) > 0 {
		lo, hi = x.FindPrefix(info.Prefix)
		if lo >= hi {
			return dst, false
		}
	}
	switch info.Kind {
	case tokenfilter.WordPatGlob:
		switch {
		case info.Ending && len(info.Anchor) > 0:
			return x.appendMatchingSuffix(dst, lo, hi, info.Anchor, info.HasIK)
		case info.Inside && len(info.Anchor) > 0:
			return x.appendMatchingSubstring(dst, lo, hi, info.Anchor, info.HasIK)
		default:
			return x.appendMatchingGlob(dst, lo, hi, pat, info)
		}
	case tokenfilter.WordPatSubstring:
		return x.appendMatchingSubstring(dst, lo, hi, info.Literal, info.HasIK)
	case tokenfilter.WordPatFuzzy:
		if info.ASCII && len(info.Literal) <= 64 && info.Edits >= 1 && info.Edits <= 2 {
			if info.Edits == 1 {
				return x.appendMatchingFuzzy1ASCII(dst, lo, hi, pat, info)
			}

			return x.appendMatchingFuzzy2ASCII(dst, lo, hi, pat, info)
		}

		return x.appendMatchingGeneric(dst, lo, hi, pat, info, false)
	case tokenfilter.WordPatRegexp:
		return x.appendMatchingGeneric(dst, lo, hi, pat, info, true)
	}

	return dst, false
}

// appendMatchingSuffix scans [lo, hi) for folded words ending with lit.
func (x *WordIndex) appendMatchingSuffix(dst []int, lo, hi int, lit []byte, checkIK bool) ([]int, bool) {
	litLen := len(lit)
	lastByte := lit[litLen-1]
	want4 := uint32(0)
	if litLen == 4 {
		want4 = binary.LittleEndian.Uint32(lit)
	}
	words := x.words
	buckets := x.buckets
	var curBuf [maxWordBytes + 8]byte
	sawNonASCII := false
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at := int(binary.LittleEndian.Uint32(buckets[4*k:]))
		end := len(words)
		if 4*k+4 < len(buckets) {
			end = int(binary.LittleEndian.Uint32(buckets[4*k+4:]))
		}
		if at >= end {
			return dst, true
		}
		curLen := int(words[at])
		if at+1+curLen > end {
			return dst, true
		}
		copyWordTail(&curBuf, 0, words, at+1, curLen)
		at += 1 + curLen
		limit := min((k+1)*wordBucket, hi)
		for i := k * wordBucket; i < limit; i++ {
			if i > k*wordBucket {
				if at+2 > end {
					return dst, true
				}
				shared, more := int(words[at]), int(words[at+1])
				if shared > curLen || at+2+more > end || shared+more > maxWordBytes {
					return dst, true
				}
				copyWordTail(&curBuf, shared, words, at+2, more)
				curLen = shared + more
				at += 2 + more
			}
			if i < lo || curLen < litLen || curBuf[curLen-1] != lastByte {
				continue
			}
			var hit bool
			if litLen == 4 {
				hit = binary.LittleEndian.Uint32(curBuf[curLen-4:]) == want4
			} else {
				hit = bytes.Equal(curBuf[curLen-litLen:curLen], lit)
			}
			if hit {
				dst = append(dst, i)
				if checkIK && !sawNonASCII && hasNonASCII(curBuf[:curLen]) {
					sawNonASCII = true
				}
			}
		}
	}

	return dst, sawNonASCII
}

// indexLiteral finds the earliest index of lit in s, specialized for short
// word literals (1..4 bytes) to avoid bytes.Index call overhead per word.
func indexLiteral(s, lit []byte) int {
	n := len(lit)
	if len(s) < n {
		return -1
	}
	switch n {
	case 1:
		c := lit[0]
		for i, b := range s {
			if b == c {
				return i
			}
		}

		return -1
	case 2:
		want := binary.LittleEndian.Uint16(lit)
		for i := 0; i+2 <= len(s); i++ {
			if binary.LittleEndian.Uint16(s[i:]) == want {
				return i
			}
		}

		return -1
	case 3:
		b0, b1, b2 := lit[0], lit[1], lit[2]
		for i := 0; i+3 <= len(s); i++ {
			if s[i] == b0 && s[i+1] == b1 && s[i+2] == b2 {
				return i
			}
		}

		return -1
	case 4:
		want := binary.LittleEndian.Uint32(lit)
		for i := 0; i+4 <= len(s); i++ {
			if binary.LittleEndian.Uint32(s[i:]) == want {
				return i
			}
		}

		return -1
	default:
		return bytes.Index(s, lit)
	}
}

// appendMatchingSubstring scans [lo, hi) for folded words containing lit,
// reusing leftmost-match positions across front-coded shared prefixes.
func (x *WordIndex) appendMatchingSubstring(dst []int, lo, hi int, lit []byte, checkIK bool) ([]int, bool) {
	litLen := len(lit)
	is4 := litLen == 4
	var want4 uint32
	if is4 {
		want4 = binary.LittleEndian.Uint32(lit)
	}
	words := x.words
	buckets := x.buckets
	var curBuf [maxWordBytes + 8]byte
	sawNonASCII := false
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at := int(binary.LittleEndian.Uint32(buckets[4*k:]))
		end := len(words)
		if 4*k+4 < len(buckets) {
			end = int(binary.LittleEndian.Uint32(buckets[4*k+4:]))
		}
		if at >= end {
			return dst, true
		}
		curLen := int(words[at])
		if at+1+curLen > end {
			return dst, true
		}
		copyWordTail(&curBuf, 0, words, at+1, curLen)
		at += 1 + curLen
		matchEnd := -1
		if is4 {
			for p := 0; p+4 <= curLen; p++ {
				if binary.LittleEndian.Uint32(curBuf[p:]) == want4 {
					matchEnd = p + 4

					break
				}
			}
		} else if pos := indexLiteral(curBuf[:curLen], lit); pos >= 0 {
			matchEnd = pos + litLen
		}
		limit := min((k+1)*wordBucket, hi)
		for i := k * wordBucket; i < limit; i++ {
			if i > k*wordBucket {
				if at+2 > end {
					return dst, true
				}
				shared, more := int(words[at]), int(words[at+1])
				if shared > curLen || at+2+more > end || shared+more > maxWordBytes {
					return dst, true
				}
				copyWordTail(&curBuf, shared, words, at+2, more)
				curLen = shared + more
				at += 2 + more
				if matchEnd < 0 || shared < matchEnd {
					// Neither a previous non-match nor a leftmost match ending
					// past shared can match inside curBuf[:shared].
					start := max(shared-litLen+1, 0)
					if is4 {
						matchEnd = -1
						for p := start; p+4 <= curLen; p++ {
							if binary.LittleEndian.Uint32(curBuf[p:]) == want4 {
								matchEnd = p + 4

								break
							}
						}
					} else if pos := indexLiteral(curBuf[start:curLen], lit); pos >= 0 {
						matchEnd = start + pos + litLen
					} else {
						matchEnd = -1
					}
				}
			}
			if matchEnd >= 0 && i >= lo {
				dst = append(dst, i)
				if checkIK && !sawNonASCII && hasNonASCII(curBuf[:curLen]) {
					sawNonASCII = true
				}
			}
		}
	}

	return dst, sawNonASCII
}

// globFixedPrefixFail tests word against fixedPrefix (the leading portion of a
// glob before the first '*'). It returns (failAt, fixedOK): when fixedOK is
// false and failAt <= len(word), every word sharing at least failAt bytes with
// word also fails fixedPrefix or the star-less length bound.
func globFixedPrefixFail(word, fixedPrefix []byte, hasStar bool) (failAt int, fixedOK bool) {
	p, t := 0, 0
	for p < len(fixedPrefix) {
		if t >= len(word) {
			return maxWordBytes + 1, false
		}
		c := fixedPrefix[p]
		if c == '?' {
			if word[t] < utf8.RuneSelf {
				t++
			} else {
				_, sz := utf8.DecodeRune(word[t:])
				t += sz
			}
			p++

			continue
		}
		if word[t] != c {
			return t + 1, false
		}
		t++
		p++
	}
	if !hasStar {
		if t == len(word) {
			// Strictly longer words extending word have more runes and cannot match.
			return t, true
		}

		return t + 1, false
	}

	return maxWordBytes + 1, true
}

// appendMatchingGlob scans [lo, hi) for folded words matching a general glob
// pattern, pruning front-coded subtrees and whole 16-word buckets whenever a
// fixed prefix or star-less length bound fails.
func (x *WordIndex) appendMatchingGlob(dst []int, lo, hi int, pat *tokenfilter.Pattern, info *tokenfilter.WordPatternInfo) ([]int, bool) {
	gpat := info.Literal
	starIdx := bytes.IndexByte(gpat, '*')
	hasStar := starIdx >= 0
	fixedPrefix := gpat
	if hasStar {
		fixedPrefix = gpat[:starIdx]
	}
	var m tokenfilter.WordMatcher
	if hasStar {
		m = pat.WordMatcher()
		defer m.Close()
	}
	words := x.words
	buckets := x.buckets
	numBuckets := len(buckets) / 4
	var curBuf [maxWordBytes + 8]byte
	sawNonASCII := false
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at := int(binary.LittleEndian.Uint32(buckets[4*k:]))
		end := len(words)
		if 4*k+4 < len(buckets) {
			end = int(binary.LittleEndian.Uint32(buckets[4*k+4:]))
		}
		if at >= end {
			return dst, true
		}
		curLen := int(words[at])
		if at+1+curLen > end {
			return dst, true
		}
		copyWordTail(&curBuf, 0, words, at+1, curLen)
		at += 1 + curLen
		limit := min((k+1)*wordBucket, hi)

		failAt := maxWordBytes + 1
		if k*wordBucket >= lo {
			var fixedOK bool
			failAt, fixedOK = globFixedPrefixFail(curBuf[:curLen], fixedPrefix, hasStar)
			if fixedOK {
				matched := !hasStar
				if hasStar {
					x.cur = append(x.cur[:0], curBuf[:curLen]...)
					matched = m.MatchWord(x.cur)
				}
				if matched {
					dst = append(dst, k*wordBucket)
					if info.HasIK && !sawNonASCII && hasNonASCII(curBuf[:curLen]) {
						sawNonASCII = true
					}
				}
			}
			// Whole-bucket skip: if bucket k's first word and bucket k+1's first
			// word share at least failAt bytes, every word in bucket k shares that
			// failing prefix (or exceeds the star-less length bound).
			if failAt <= curLen && k+1 < numBuckets {
				if nextFirst, ok := x.first(k + 1); ok && len(nextFirst) >= failAt && bytes.Equal(curBuf[:failAt], nextFirst[:failAt]) {
					continue
				}
			}
		}
		for i := k*wordBucket + 1; i < limit; i++ {
			if at+2 > end {
				return dst, true
			}
			shared, more := int(words[at]), int(words[at+1])
			if at+2+more > end {
				return dst, true
			}
			if i >= lo && shared >= failAt {
				at += 2 + more

				continue
			}
			if shared > curLen || shared+more > maxWordBytes {
				return dst, true
			}
			copyWordTail(&curBuf, shared, words, at+2, more)
			curLen = shared + more
			at += 2 + more
			if i < lo {
				continue
			}

			var fixedOK bool
			failAt, fixedOK = globFixedPrefixFail(curBuf[:curLen], fixedPrefix, hasStar)
			if fixedOK {
				matched := !hasStar
				if hasStar {
					x.cur = append(x.cur[:0], curBuf[:curLen]...)
					matched = m.MatchWord(x.cur)
				}
				if matched {
					dst = append(dst, i)
					if info.HasIK && !sawNonASCII && hasNonASCII(curBuf[:curLen]) {
						sawNonASCII = true
					}
				}
			}
		}
	}

	return dst, sawNonASCII
}

// evalFuzzy1 steps the unrolled 3-diagonal Ukkonen banded Damerau-Levenshtein
// DP (k == 1) from validTail to len(tail) using zero-padded qBuf (qt stored at
// qBuf[3 : 3+mt]).
func evalFuzzy1(dp *[68][4]uint8, qBuf *[72]byte, mt int, swaps bool, tail []byte, headLen, validTail int) (matched bool, newValid, failAt int, nonASCII bool) {
	maxTail := mt + 1
	for j := validTail + 1; j <= len(tail); j++ {
		c := tail[j-1]
		if c >= utf8.RuneSelf {
			return false, validTail, maxWordBytes + 1, true
		}
		if j > maxTail {
			return false, j - 1, headLen + j, false
		}
		p := dp[j-1]
		p0, p1, p2 := p[0], p[1], p[2]
		var v0, v1, v2 uint8
		var prevC byte
		if j >= 2 {
			prevC = tail[j-2]
		}
		// d = -1, i = j - 1
		if j == 1 {
			v0 = 1
		} else {
			v0 = p0
			if qBuf[j+1] != c {
				v0++
			}
			if t := p1 + 1; t < v0 {
				v0 = t
			}
			if swaps && j >= 3 && qBuf[j+1] == prevC && qBuf[j] == c {
				if t := dp[j-2][0] + 1; t < v0 {
					v0 = t
				}
			}
			if v0 > 2 {
				v0 = 2
			}
		}
		// d = 0, i = j
		if j > mt {
			v1 = 2
		} else {
			v1 = p1
			if qBuf[j+2] != c {
				v1++
			}
			if t := v0 + 1; t < v1 {
				v1 = t
			}
			if t := p2 + 1; t < v1 {
				v1 = t
			}
			if swaps && j >= 2 && qBuf[j+2] == prevC && qBuf[j+1] == c {
				if t := dp[j-2][1] + 1; t < v1 {
					v1 = t
				}
			}
			if v1 > 2 {
				v1 = 2
			}
		}
		// d = +1, i = j + 1
		if j+1 > mt {
			v2 = 2
		} else {
			v2 = p2
			if qBuf[j+3] != c {
				v2++
			}
			if t := v1 + 1; t < v2 {
				v2 = t
			}
			if swaps && j >= 2 && qBuf[j+3] == prevC && qBuf[j+2] == c {
				if t := dp[j-2][2] + 1; t < v2 {
					v2 = t
				}
			}
			if v2 > 2 {
				v2 = 2
			}
		}
		dp[j] = [4]uint8{v0, v1, v2, 0}
		if (v0 & v1 & v2) == 2 {
			return false, j, headLen + j, false
		}
		validTail = j
	}
	tailLen := len(tail)
	d := mt - tailLen
	if d >= -1 && d <= 1 && dp[tailLen][d+1] <= 1 {
		matched = true
	}
	if tailLen == maxTail {
		return matched, validTail, headLen + tailLen, false
	}

	return matched, validTail, maxWordBytes + 1, false
}

// evalFuzzy2 steps the unrolled 5-diagonal Ukkonen banded Damerau-Levenshtein
// DP (k == 2) from validTail to len(tail) using zero-padded qBuf (qt stored at
// qBuf[3 : 3+mt]).
func evalFuzzy2(dp *[68][8]uint8, qBuf *[72]byte, mt int, swaps bool, tail []byte, headLen, validTail int) (matched bool, newValid, failAt int, nonASCII bool) {
	maxTail := mt + 2
	for j := validTail + 1; j <= len(tail); j++ {
		c := tail[j-1]
		if c >= utf8.RuneSelf {
			return false, validTail, maxWordBytes + 1, true
		}
		if j > maxTail {
			return false, j - 1, headLen + j, false
		}
		p := dp[j-1]
		p0, p1, p2, p3, p4 := p[0], p[1], p[2], p[3], p[4]
		var v0, v1, v2, v3, v4 uint8
		var prevC byte
		if j >= 2 {
			prevC = tail[j-2]
		}
		// d = -2, i = j - 2
		if j < 2 {
			v0 = 3
		} else if j == 2 {
			v0 = 2
		} else {
			v0 = p0
			if qBuf[j] != c {
				v0++
			}
			if t := p1 + 1; t < v0 {
				v0 = t
			}
			if swaps && j >= 4 && qBuf[j] == prevC && qBuf[j-1] == c {
				if t := dp[j-2][0] + 1; t < v0 {
					v0 = t
				}
			}
			if v0 > 3 {
				v0 = 3
			}
		}
		// d = -1, i = j - 1
		if j == 1 {
			v1 = 1
		} else if j-1 > mt {
			v1 = 3
		} else {
			v1 = p1
			if qBuf[j+1] != c {
				v1++
			}
			if t := v0 + 1; t < v1 {
				v1 = t
			}
			if t := p2 + 1; t < v1 {
				v1 = t
			}
			if swaps && j >= 3 && qBuf[j+1] == prevC && qBuf[j] == c {
				if t := dp[j-2][1] + 1; t < v1 {
					v1 = t
				}
			}
			if v1 > 3 {
				v1 = 3
			}
		}
		// d = 0, i = j
		if j > mt {
			v2 = 3
		} else {
			v2 = p2
			if qBuf[j+2] != c {
				v2++
			}
			if t := v1 + 1; t < v2 {
				v2 = t
			}
			if t := p3 + 1; t < v2 {
				v2 = t
			}
			if swaps && j >= 2 && qBuf[j+2] == prevC && qBuf[j+1] == c {
				if t := dp[j-2][2] + 1; t < v2 {
					v2 = t
				}
			}
			if v2 > 3 {
				v2 = 3
			}
		}
		// d = +1, i = j + 1
		if j+1 > mt {
			v3 = 3
		} else {
			v3 = p3
			if qBuf[j+3] != c {
				v3++
			}
			if t := v2 + 1; t < v3 {
				v3 = t
			}
			if t := p4 + 1; t < v3 {
				v3 = t
			}
			if swaps && j >= 2 && qBuf[j+3] == prevC && qBuf[j+2] == c {
				if t := dp[j-2][3] + 1; t < v3 {
					v3 = t
				}
			}
			if v3 > 3 {
				v3 = 3
			}
		}
		// d = +2, i = j + 2
		if j+2 > mt {
			v4 = 3
		} else {
			v4 = p4
			if qBuf[j+4] != c {
				v4++
			}
			if t := v3 + 1; t < v4 {
				v4 = t
			}
			if swaps && j >= 2 && qBuf[j+4] == prevC && qBuf[j+3] == c {
				if t := dp[j-2][4] + 1; t < v4 {
					v4 = t
				}
			}
			if v4 > 3 {
				v4 = 3
			}
		}
		dp[j] = [8]uint8{v0, v1, v2, v3, v4}
		if (v0 & v1 & v2 & v3 & v4) == 3 {
			return false, j, headLen + j, false
		}
		validTail = j
	}
	tailLen := len(tail)
	d := mt - tailLen
	if d >= -2 && d <= 2 && dp[tailLen][d+2] <= 2 {
		matched = true
	}
	if tailLen == maxTail {
		return matched, validTail, headLen + tailLen, false
	}

	return matched, validTail, maxWordBytes + 1, false
}

// appendMatchingFuzzy1ASCII scans [lo, hi) for edit distance <= 1 using the
// unrolled 3-diagonal DP with front-coded subtree and whole-bucket pruning.
func (x *WordIndex) appendMatchingFuzzy1ASCII(dst []int, lo, hi int, pat *tokenfilter.Pattern, info *tokenfilter.WordPatternInfo) ([]int, bool) {
	headLen := len(info.Prefix)
	qt := info.Literal[headLen:]
	mt := len(qt)
	swaps := info.Swaps
	var qBuf [72]byte
	copy(qBuf[3:], qt)
	var dp [68][4]uint8
	dp[0] = [4]uint8{2, 0, 2, 0}
	if mt >= 1 {
		dp[0][2] = 1
	}

	var fallback tokenfilter.WordMatcher
	fallbackInit := false
	words := x.words
	buckets := x.buckets
	numBuckets := len(buckets) / 4
	var curBuf [maxWordBytes + 8]byte
	sawNonASCII := false
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at := int(binary.LittleEndian.Uint32(buckets[4*k:]))
		end := len(words)
		if 4*k+4 < len(buckets) {
			end = int(binary.LittleEndian.Uint32(buckets[4*k+4:]))
		}
		if at >= end {
			if fallbackInit {
				fallback.Close()
			}

			return dst, true
		}
		curLen := int(words[at])
		if at+1+curLen > end {
			if fallbackInit {
				fallback.Close()
			}

			return dst, true
		}
		copyWordTail(&curBuf, 0, words, at+1, curLen)
		at += 1 + curLen
		limit := min((k+1)*wordBucket, hi)

		validTail, failAt := 0, maxWordBytes+1
		if k*wordBucket >= lo {
			if curLen >= headLen {
				var matched, nonASCII bool
				matched, validTail, failAt, nonASCII = evalFuzzy1(&dp, &qBuf, mt, swaps, curBuf[headLen:curLen], headLen, 0)
				if nonASCII {
					if !fallbackInit {
						fallback = pat.WordMatcher()
						fallbackInit = true
					}
					x.cur = append(x.cur[:0], curBuf[:curLen]...)
					if fallback.MatchWord(x.cur) {
						dst = append(dst, k*wordBucket)
						if info.HasIK {
							sawNonASCII = true
						}
					}
				} else if matched {
					dst = append(dst, k*wordBucket)
				}
			}
			if failAt <= curLen && k+1 < numBuckets {
				if nextFirst, ok := x.first(k + 1); ok && len(nextFirst) >= failAt && bytes.Equal(curBuf[:failAt], nextFirst[:failAt]) {
					continue
				}
			}
		}
		for i := k*wordBucket + 1; i < limit; i++ {
			if at+2 > end {
				if fallbackInit {
					fallback.Close()
				}

				return dst, true
			}
			shared, more := int(words[at]), int(words[at+1])
			if at+2+more > end {
				if fallbackInit {
					fallback.Close()
				}

				return dst, true
			}
			if i >= lo && shared >= failAt {
				at += 2 + more

				continue
			}
			if shared > curLen || shared+more > maxWordBytes {
				if fallbackInit {
					fallback.Close()
				}

				return dst, true
			}
			copyWordTail(&curBuf, shared, words, at+2, more)
			curLen = shared + more
			at += 2 + more
			if i < lo {
				continue
			}

			if shared < headLen {
				validTail = 0
			} else if shared-headLen < validTail {
				validTail = shared - headLen
			}
			if curLen < headLen {
				validTail, failAt = 0, maxWordBytes+1

				continue
			}
			var matched, nonASCII bool
			matched, validTail, failAt, nonASCII = evalFuzzy1(&dp, &qBuf, mt, swaps, curBuf[headLen:curLen], headLen, validTail)
			if nonASCII {
				if !fallbackInit {
					fallback = pat.WordMatcher()
					fallbackInit = true
				}
				x.cur = append(x.cur[:0], curBuf[:curLen]...)
				if fallback.MatchWord(x.cur) {
					dst = append(dst, i)
					if info.HasIK {
						sawNonASCII = true
					}
				}
			} else if matched {
				dst = append(dst, i)
			}
		}
	}
	if fallbackInit {
		fallback.Close()
	}

	return dst, sawNonASCII
}

// appendMatchingFuzzy2ASCII scans [lo, hi) for edit distance <= 2 using the
// unrolled 5-diagonal DP with front-coded subtree and whole-bucket pruning.
func (x *WordIndex) appendMatchingFuzzy2ASCII(dst []int, lo, hi int, pat *tokenfilter.Pattern, info *tokenfilter.WordPatternInfo) ([]int, bool) {
	headLen := len(info.Prefix)
	qt := info.Literal[headLen:]
	mt := len(qt)
	swaps := info.Swaps
	var qBuf [72]byte
	copy(qBuf[3:], qt)
	var dp [68][8]uint8
	dp[0] = [8]uint8{3, 3, 0, 3, 3}
	if mt >= 1 {
		dp[0][3] = 1
	}
	if mt >= 2 {
		dp[0][4] = 2
	}

	var fallback tokenfilter.WordMatcher
	fallbackInit := false
	words := x.words
	buckets := x.buckets
	numBuckets := len(buckets) / 4
	var curBuf [maxWordBytes + 8]byte
	sawNonASCII := false
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at := int(binary.LittleEndian.Uint32(buckets[4*k:]))
		end := len(words)
		if 4*k+4 < len(buckets) {
			end = int(binary.LittleEndian.Uint32(buckets[4*k+4:]))
		}
		if at >= end {
			if fallbackInit {
				fallback.Close()
			}

			return dst, true
		}
		curLen := int(words[at])
		if at+1+curLen > end {
			if fallbackInit {
				fallback.Close()
			}

			return dst, true
		}
		copyWordTail(&curBuf, 0, words, at+1, curLen)
		at += 1 + curLen
		limit := min((k+1)*wordBucket, hi)

		validTail, failAt := 0, maxWordBytes+1
		if k*wordBucket >= lo {
			if curLen >= headLen {
				var matched, nonASCII bool
				matched, validTail, failAt, nonASCII = evalFuzzy2(&dp, &qBuf, mt, swaps, curBuf[headLen:curLen], headLen, 0)
				if nonASCII {
					if !fallbackInit {
						fallback = pat.WordMatcher()
						fallbackInit = true
					}
					x.cur = append(x.cur[:0], curBuf[:curLen]...)
					if fallback.MatchWord(x.cur) {
						dst = append(dst, k*wordBucket)
						if info.HasIK {
							sawNonASCII = true
						}
					}
				} else if matched {
					dst = append(dst, k*wordBucket)
				}
			}
			if failAt <= curLen && k+1 < numBuckets {
				if nextFirst, ok := x.first(k + 1); ok && len(nextFirst) >= failAt && bytes.Equal(curBuf[:failAt], nextFirst[:failAt]) {
					continue
				}
			}
		}
		for i := k*wordBucket + 1; i < limit; i++ {
			if at+2 > end {
				if fallbackInit {
					fallback.Close()
				}

				return dst, true
			}
			shared, more := int(words[at]), int(words[at+1])
			if at+2+more > end {
				if fallbackInit {
					fallback.Close()
				}

				return dst, true
			}
			if i >= lo && shared >= failAt {
				at += 2 + more

				continue
			}
			if shared > curLen || shared+more > maxWordBytes {
				if fallbackInit {
					fallback.Close()
				}

				return dst, true
			}
			copyWordTail(&curBuf, shared, words, at+2, more)
			curLen = shared + more
			at += 2 + more
			if i < lo {
				continue
			}

			if shared < headLen {
				validTail = 0
			} else if shared-headLen < validTail {
				validTail = shared - headLen
			}
			if curLen < headLen {
				validTail, failAt = 0, maxWordBytes+1

				continue
			}
			var matched, nonASCII bool
			matched, validTail, failAt, nonASCII = evalFuzzy2(&dp, &qBuf, mt, swaps, curBuf[headLen:curLen], headLen, validTail)
			if nonASCII {
				if !fallbackInit {
					fallback = pat.WordMatcher()
					fallbackInit = true
				}
				x.cur = append(x.cur[:0], curBuf[:curLen]...)
				if fallback.MatchWord(x.cur) {
					dst = append(dst, i)
					if info.HasIK {
						sawNonASCII = true
					}
				}
			} else if matched {
				dst = append(dst, i)
			}
		}
	}
	if fallbackInit {
		fallback.Close()
	}

	return dst, sawNonASCII
}

// appendMatchingGeneric scans [lo, hi) using pat.WordMatcher(). When
// checkAllNonASCII is true (TokenRegexp), any non-ASCII word encountered in
// [lo, hi) sets sawNonASCII; otherwise only matched non-ASCII words do.
func (x *WordIndex) appendMatchingGeneric(dst []int, lo, hi int, pat *tokenfilter.Pattern, info *tokenfilter.WordPatternInfo, checkAllNonASCII bool) ([]int, bool) {
	m := pat.WordMatcher()
	defer m.Close()
	minBytes, maxBytes := info.MinBytes, info.MaxBytes
	anchor, suffix := info.Anchor, info.Suffix
	hasAnchor := len(anchor) > 0 && !hasNonASCII(anchor)
	hasSuffix := len(suffix) > 0 && !hasNonASCII(suffix)
	words := x.words
	buckets := x.buckets
	var curBuf [maxWordBytes + 8]byte
	sawNonASCII := false
	for k := lo / wordBucket; k*wordBucket < hi; k++ {
		at := int(binary.LittleEndian.Uint32(buckets[4*k:]))
		end := len(words)
		if 4*k+4 < len(buckets) {
			end = int(binary.LittleEndian.Uint32(buckets[4*k+4:]))
		}
		if at >= end {
			return dst, true
		}
		curLen := int(words[at])
		if at+1+curLen > end {
			return dst, true
		}
		copyWordTail(&curBuf, 0, words, at+1, curLen)
		at += 1 + curLen
		limit := min((k+1)*wordBucket, hi)
		for i := k * wordBucket; i < limit; i++ {
			if i > k*wordBucket {
				if at+2 > end {
					return dst, true
				}
				shared, more := int(words[at]), int(words[at+1])
				if shared > curLen || at+2+more > end || shared+more > maxWordBytes {
					return dst, true
				}
				copyWordTail(&curBuf, shared, words, at+2, more)
				curLen = shared + more
				at += 2 + more
			}
			if i < lo {
				continue
			}
			cur := curBuf[:curLen]
			wordNonASCII := hasNonASCII(cur)
			if checkAllNonASCII && wordNonASCII {
				sawNonASCII = true

				continue
			}
			if !wordNonASCII {
				if minBytes > 0 && curLen < minBytes {
					continue
				}
				if maxBytes > 0 && curLen > maxBytes {
					continue
				}
				if hasSuffix && !bytes.HasSuffix(cur, suffix) {
					continue
				}
				if hasAnchor && indexLiteral(cur, anchor) < 0 {
					continue
				}
			}
			x.cur = append(x.cur[:0], curBuf[:curLen]...)
			if m.MatchWord(x.cur) {
				dst = append(dst, i)
				if info.HasIK && wordNonASCII {
					sawNonASCII = true
				}
			}
		}
	}

	return dst, sawNonASCII
}
