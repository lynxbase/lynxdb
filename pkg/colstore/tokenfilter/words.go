package tokenfilter

import (
	"encoding/binary"
	"math/bits"
	"unicode/utf8"
)

// MaxWords is the most words a Words matcher takes.
const MaxWords = 64

const fold20 = lowBits * 0x20

// byteRarity ranks lowercase ASCII letters, digits, and non-alphanumeric bytes
// by approximate -log2(frequency) in English/log text (higher means rarer),
// used to choose low-false-positive anchors and 2/3-byte fingerprints.
var byteRarity = func() (t [256]uint8) {
	// Default non-alphanumeric ASCII punctuation/control bytes to rarer than
	// any letter ('q'/'z' = 92), and non-ASCII bytes higher still.
	for i := range t {
		if i < utf8.RuneSelf {
			t[i] = 96
		} else {
			t[i] = 100
		}
	}
	scores := map[byte]uint8{
		// Common log/JSON/English separators (below adaptive IndexByte threshold).
		' ': 16, '"': 24, ',': 28, '.': 34, '-': 38, '\n': 42,
		// Lowercase ASCII letters and digits.
		'e': 32, 't': 36, 'a': 37, 'o': 38, 'i': 38, 'n': 39, 's': 40, 'r': 41,
		'0': 42, '1': 42, '2': 44, '3': 48, '4': 48, '5': 48, '6': 48, '7': 48, '8': 48, '9': 48,
		'd': 46, 'l': 46, 'c': 48, 'h': 48, 'u': 50, 'm': 52,
		'p': 54, 'f': 56, 'g': 56, 'b': 58, 'w': 58, 'y': 60,
		'v': 68, 'k': 70, 'j': 88, 'x': 88, 'q': 92, 'z': 92,
		// Moderately rare log/structured-text punctuation (exact single byte).
		'_': 56, ':': 58, '/': 60, '{': 62, '}': 62, '(': 64, ')': 64,
		'[': 66, ']': 66, '\'': 72, ';': 74, '=': 76, '\t': 78,
	}
	for c, s := range scores {
		t[c] = s
	}

	return t
}()

// wordBigram groups words that share a rare 2-byte lowercase fingerprint.
// When every word in the group agrees on a third check byte at relative offset
// delta, hasC2 is set so SWAR scanning rejects 2-byte false positives before
// binary-searching entry offsets.
type wordBigram struct {
	ca, cb uint64
	words  uint64
	delta  int
	c0, c1 byte
	c2, m2 byte
	hasC2  bool
}

// teddyGroup holds 8-bucket Slim Teddy nibble LUTs for up to 8 words (at most
// 1 word per bucket), preventing cross-word nibble saturation on 9..64 word sets.
type teddyGroup struct {
	liveMask uint64
	teddy2Lo [2][16]uint8
	teddy2Hi [2][16]uint8
	teddy3Lo [3][16]uint8
	teddy3Hi [3][16]uint8
}

// Words finds, in one pass over values, which of up to MaxWords words they
// hold, each matched as Word(w).IgnoreCase() matches it: a token of ASCII
// letters and digits in any case, with no letter or digit beside it.
//
// Contiguous batch scans use rare 2-byte SWAR fingerprints with a 3rd-byte
// pre-check on scalar builds and 8-bucket 2/3-byte Slim Teddy (Hyperscan,
// NSDI'19) on amd64 builds with AVX2 or AVX-512 and arm64 builds with NEON,
// verifying candidate words within each entry's bounds.
type Words struct {
	// t is allocated only when short1 != 0 or len(bigrams) > 16 (fallback
	// token-start scanner), keeping compiled OR queries small.
	t     *[3][256]uint64
	words [][]byte
	// masks has 0x20 under each letter of a word, for equalFold.
	masks  [][]byte
	all    uint64
	short1 uint64
	short2 uint64

	fp2Off   []int
	bigrams  []wordBigram
	bigramC0 [256]uint16
	bigramC1 [256]uint16

	bucketWords [8]uint64
	fp3Off      []int
	teddy2Lo    [2][16]uint8
	teddy2Hi    [2][16]uint8
	teddy3Lo    [3][16]uint8
	teddy3Hi    [3][16]uint8
	// teddyGroups is populated only when len(words) > 8 so each 8-bucket
	// Slim Teddy pass keeps at most one word per bucket.
	teddyGroups []teddyGroup
	// substrings disables token-boundary checks so the same Slim Teddy / SWAR
	// engine matches arbitrary case-folded ASCII substrings.
	substrings bool
}

// ASCIIWord returns the word of a pattern that a Words matcher can take: a
// whole token of ASCII letters and digits matched without regard to case.
func (p Pattern) ASCIIWord() (string, bool) {
	if p.re != nil || !p.fold || p.foldMask == nil || !p.wordStart || !p.wordEnd || len(p.needle) == 0 {
		return "", false
	}
	for _, c := range p.needle {
		if asciiFold[c] != c {
			return "", false
		}
	}

	return string(p.needle), true
}

// ASCIISubstring returns the lowercase ASCII needle of a case-folded,
// unanchored substring pattern (including ASCII "*literal*" globs), and
// reports whether p is one.
func (p Pattern) ASCIISubstring() (string, bool) {
	if p.token != nil {
		t := p.token
		if t.inside && !t.lower && !t.never && t.anchor.fold && t.anchor.foldMask != nil && len(t.anchor.needle) > 0 {
			return string(t.anchor.needle), true
		}

		return "", false
	}
	if p.phrase != nil || p.re != nil || !p.fold || p.foldMask == nil || p.wordStart || p.wordEnd || len(p.needle) == 0 {
		return "", false
	}

	return string(p.needle), true
}

func bestWindow(w []byte, width int) (bestOff, bestScore int) {
	bestOff, bestScore = 0, -1
	for off := 0; off+width <= len(w); off++ {
		score := 0
		for k := 0; k < width; k++ {
			score += int(byteRarity[w[off+k]])
		}
		if score >= bestScore {
			bestScore, bestOff = score, off
		}
	}

	return bestOff, bestScore
}

// pickBigramOffset picks a rare 2-byte offset inside w, reusing an already
// selected bigram in existing when its rarity is within 12 points of the best
// window so multi-word scans minimize distinct SWAR checks.
func pickBigramOffset(w []byte, existing []wordBigram) int {
	bestOff, bestScore := bestWindow(w, 2)
	sharedOff, sharedScore := -1, -1
	for off := 0; off+2 <= len(w); off++ {
		c0, c1 := w[off], w[off+1]
		score := int(byteRarity[c0]) + int(byteRarity[c1])
		if score+12 < bestScore || score < sharedScore {
			continue
		}
		for r := range existing {
			if existing[r].c0 == c0 && existing[r].c1 == c1 {
				sharedOff, sharedScore = off, score

				break
			}
		}
	}
	if sharedOff >= 0 {
		return sharedOff
	}

	return bestOff
}

// thirdByte picks a third check byte of w distinct from [off2, off2+1],
// preferring the word's last byte (which distinguishes inflected stems) or its
// first byte when the bigram already ends at len(w)-1.
func thirdByte(w []byte, off2 int) (delta int, c2 byte, ok bool) {
	if len(w) < 3 {
		return 0, 0, false
	}
	if off2+2 < len(w) {
		pos := len(w) - 1

		return pos - off2, w[pos], true
	}

	return -off2, w[0], true
}

// NewWords returns the matcher of words, each lowercase ASCII letters and
// digits as ASCIIWord returns them; it panics for more than MaxWords.
func NewWords(words []string) *Words {
	return newWords(words, false)
}

// NewSubstrings returns a multi-needle matcher for up to MaxWords ASCII
// substrings matched without regard to letter case and without token-boundary
// checks, each matching as Substring(s).IgnoreCase() does. It panics for more
// than MaxWords needles.
func NewSubstrings(needles []string) *Words {
	return newWords(needles, true)
}

func newWords(words []string, substrings bool) *Words {
	if len(words) > MaxWords {
		panic("tokenfilter: more than MaxWords words")
	}
	ws := &Words{
		words:      make([][]byte, 0, len(words)),
		masks:      make([][]byte, 0, len(words)),
		fp2Off:     make([]int, len(words)),
		fp3Off:     make([]int, len(words)),
		substrings: substrings,
	}
	if len(words) > 8 {
		ws.teddyGroups = make([]teddyGroup, (len(words)+7)/8)
	}
	for j, w := range words {
		lw := []byte(w)
		if len(lw) == 0 {
			ws.words = append(ws.words, nil)
			ws.masks = append(ws.masks, nil)

			continue
		}
		mask := make([]byte, len(lw))
		for i, c := range lw {
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
				lw[i] = c
			}
			if c >= 'a' && c <= 'z' {
				mask[i] = 0x20
			}
		}
		bit := uint64(1) << j
		ws.words = append(ws.words, lw)
		ws.masks = append(ws.masks, mask)
		ws.all |= bit
		bucket := j & 7
		bbit := uint8(1) << bucket
		ws.bucketWords[bucket] |= bit
		var grp *teddyGroup
		if len(ws.teddyGroups) > 0 {
			grp = &ws.teddyGroups[j>>3]
			grp.liveMask |= bit
		}

		if len(lw) < 2 {
			ws.short1 |= bit
			ws.short2 |= bit
		} else {
			off2 := pickBigramOffset(lw, ws.bigrams)
			ws.fp2Off[j] = off2
			c0, c1 := lw[off2], lw[off2+1]
			delta, c2, hasC2 := thirdByte(lw, off2)
			found := false
			for r := range ws.bigrams {
				if ws.bigrams[r].c0 == c0 && ws.bigrams[r].c1 == c1 {
					ws.bigrams[r].words |= bit
					if !hasC2 || !ws.bigrams[r].hasC2 || ws.bigrams[r].delta != delta || ws.bigrams[r].c2 != c2 {
						ws.bigrams[r].hasC2 = false
					}
					found = true

					break
				}
			}
			if !found {
				r := len(ws.bigrams)
				if r < 16 {
					rbit := uint16(1) << r
					ws.bigramC0[c0] |= rbit
					if c0 >= 'a' && c0 <= 'z' {
						ws.bigramC0[c0-0x20] |= rbit
					}
					ws.bigramC1[c1] |= rbit
					if c1 >= 'a' && c1 <= 'z' {
						ws.bigramC1[c1-0x20] |= rbit
					}
				}
				var m2 byte
				if hasC2 && c2 >= 'a' && c2 <= 'z' {
					m2 = 0x20
				}
				ws.bigrams = append(ws.bigrams, wordBigram{
					ca:    lowBits * uint64(c0|0x20),
					cb:    lowBits * uint64(c1|0x20),
					words: bit,
					delta: delta,
					c0:    c0,
					c1:    c1,
					c2:    c2,
					m2:    m2,
					hasC2: hasC2,
				})
			}
			for k := 0; k < 2; k++ {
				c := lw[off2+k]
				ws.teddy2Lo[k][c&0x0F] |= bbit
				ws.teddy2Hi[k][c>>4] |= bbit
				if c >= 'a' && c <= 'z' {
					ws.teddy2Hi[k][(c-0x20)>>4] |= bbit
				}
				if grp != nil {
					grp.teddy2Lo[k][c&0x0F] |= bbit
					grp.teddy2Hi[k][c>>4] |= bbit
					if c >= 'a' && c <= 'z' {
						grp.teddy2Hi[k][(c-0x20)>>4] |= bbit
					}
				}
			}
			if len(lw) < 3 {
				ws.short2 |= bit
			} else {
				off3, _ := bestWindow(lw, 3)
				ws.fp3Off[j] = off3
				for k := 0; k < 3; k++ {
					c := lw[off3+k]
					ws.teddy3Lo[k][c&0x0F] |= bbit
					ws.teddy3Hi[k][c>>4] |= bbit
					if c >= 'a' && c <= 'z' {
						ws.teddy3Hi[k][(c-0x20)>>4] |= bbit
					}
					if grp != nil {
						grp.teddy3Lo[k][c&0x0F] |= bbit
						grp.teddy3Hi[k][c>>4] |= bbit
						if c >= 'a' && c <= 'z' {
							grp.teddy3Hi[k][(c-0x20)>>4] |= bbit
						}
					}
				}
			}
		}

	}
	if ws.short1 != 0 || len(ws.bigrams) > 16 {
		var t [3][256]uint64
		for j, lw := range ws.words {
			if len(lw) == 0 {
				continue
			}
			bit := uint64(1) << j
			for k := range t {
				if k >= len(lw) {
					// A word shorter than three bytes matches whatever follows
					// it in the table; the comparison checks its end.
					for c := range t[k] {
						t[k][c] |= bit
					}

					continue
				}
				c := lw[k]
				t[k][c] |= bit
				if c >= 'a' && c <= 'z' {
					t[k][c-'a'+'A'] |= bit
				}
			}
		}
		ws.t = &t
	}

	return ws
}

// verify returns the words of cand that occur at i (with whole-token
// boundaries unless ws.substrings is set).
func (ws *Words) verify(text []byte, i int, cand uint64) uint64 {
	var found uint64
	for ; cand != 0; cand &= cand - 1 {
		j := bits.TrailingZeros64(cand)
		w := ws.words[j]
		if i+len(w) <= len(text) && equalFold(text[i:i+len(w)], w, ws.masks[j]) &&
			(ws.substrings || (!tokenRuneBefore(text, i) && !tokenRuneAt(text, i+len(w)))) {
			found |= 1 << j
		}
	}

	return found
}

// verifyAnyAt reports whether any word in cand matches within entry data[lo:hi]
// when its fingerprint of offset array fpOff starts at byte offset at in data.
func (ws *Words) verifyAnyAt(data []byte, lo, hi, at int, cand uint64, fpOff []int) bool {
	for ; cand != 0; cand &= cand - 1 {
		j := bits.TrailingZeros64(cand)
		start := at - fpOff[j]
		w := ws.words[j]
		endW := start + len(w)
		if start < lo || endW > hi {
			continue
		}
		if !ws.substrings {
			if start > lo {
				if c := data[start-1]; c < utf8.RuneSelf {
					if asciiFold[c] != 0 {
						continue
					}
				} else if tokenRuneBefore(data[lo:hi], start-lo) {
					continue
				}
			}
			if endW < hi {
				if c := data[endW]; c < utf8.RuneSelf {
					if asciiFold[c] != 0 {
						continue
					}
				} else if tokenRuneAt(data[lo:hi], endW-lo) {
					continue
				}
			}
		}
		if equalFold(data[start:endW], w, ws.masks[j]) {
			return true
		}
	}

	return false
}

// candidates narrows m, the words that may start at i by its first byte, by
// the next two bytes.
func (ws *Words) candidates(text []byte, i int, m uint64) uint64 {
	if i+2 < len(text) {
		return m & ws.t[1][text[i+1]] & ws.t[2][text[i+2]]
	}
	// Past the end the tables read a zero byte, which only words shorter
	// than three bytes accept.
	if i+1 < len(text) {
		return m & ws.t[1][text[i+1]] & ws.t[2][0]
	}

	return m & ws.t[1][0] & ws.t[2][0]
}

// Holds returns the words of live that value holds, bit j for word j; it stops
// once it has found every word of live, or any word of stop. Passing ^uint64(0)
// for live tests every word in ws.
func (ws *Words) Holds(value []byte, live, stop uint64) uint64 {
	live &= ws.all
	if live == 0 || len(value) == 0 {
		return 0
	}
	stop &= live
	if ws.t == nil {
		return ws.holdsDirect(value, live, stop)
	}
	if ws.substrings {
		return ws.holdsSubstringsTable(value, live, stop)
	}
	var found uint64
	n := len(value)
	var prev uint64 // 0x80 when the byte before the window is a letter or digit
	for i := 0; i < n; i += 8 {
		var w uint64
		if i+8 <= n {
			w = binary.LittleEndian.Uint64(value[i:])
		} else {
			w = loadTail(value, n-i)
		}
		ascii := ^w & highBits
		folded := w | fold20
		letter := ge(folded, 'a') &^ ge(folded, 'z'+1)
		// The zero bytes that pad a short tail are separators.
		alnum := (letter | ge(w, '0')&^ge(w, '9'+1)) & ascii
		starts := alnum &^ (alnum<<8 | prev)
		prev = alnum >> 56
		for ; starts != 0; starts &= starts - 1 {
			at := i + bits.TrailingZeros64(starts)>>3
			m := ws.t[0][value[at]] & (live &^ found)
			if m == 0 {
				continue
			}
			if m = ws.candidates(value, at, m); m != 0 {
				if found |= ws.verify(value, at, m); found == live || found&stop != 0 {
					return found
				}
			}
		}
	}

	return found
}

func (ws *Words) holdsSubstringsTable(value []byte, live, stop uint64) uint64 {
	var found uint64
	for i := 0; i < len(value); i++ {
		m := ws.t[0][value[i]] & (live &^ found)
		if m == 0 {
			continue
		}
		if m = ws.candidates(value, i, m); m != 0 {
			if found |= ws.verify(value, i, m); found == live || found&stop != 0 {
				return found
			}
		}
	}

	return found
}

// holdsDirect runs Holds without the 6 KiB token-start table when every word
// in ws has length >= 2 and len(ws.bigrams) <= 16.
func (ws *Words) holdsDirect(value []byte, live, stop uint64) uint64 {
	var found uint64
	n := len(value)
	for i := 0; i+1 < n; i++ {
		rm := ws.bigramC0[value[i]] & ws.bigramC1[value[i+1]]
		if rm == 0 {
			continue
		}
		cand := ws.bigrams[bits.TrailingZeros16(rm)].words & (live &^ found)
		for ; cand != 0; cand &= cand - 1 {
			j := bits.TrailingZeros64(cand)
			start := i - ws.fp2Off[j]
			w := ws.words[j]
			if start >= 0 && start+len(w) <= n && equalFold(value[start:start+len(w)], w, ws.masks[j]) &&
				(ws.substrings || (!tokenRuneBefore(value, start) && !tokenRuneAt(value, start+len(w)))) {
				found |= 1 << j
				if found == live || found&stop != 0 {
					return found
				}
			}
		}
	}

	return found
}

// AppendHolders appends to dst, in ascending order, every i for which the
// value data[offsets[i]:offsets[i+1]] holds one of the words.
func (ws *Words) AppendHolders(dst, offsets []uint32, data []byte) []uint32 {
	return ws.AppendHoldersMask(dst, offsets, data, ws.all, nil)
}

// AppendHoldersMask appends to dst, in ascending order, every i not set in skip
// for which the value data[offsets[i]:offsets[i+1]] holds at least one word
// whose bit is set in live.
func (ws *Words) AppendHoldersMask(dst, offsets []uint32, data []byte, live uint64, skip []uint64) []uint32 {
	live &= ws.all
	n := len(offsets) - 1
	if live == 0 || n <= 0 {
		return dst
	}
	if skip != nil {
		skipped := countSkipped(skip, n)
		if skipped == n {
			return dst
		}
		// When at least a quarter of entries are already matched, scan only
		// contiguous runs of unskipped entries to avoid scanning skipped text.
		if skipped*4 >= n {
			return ws.scanRuns(dst, nil, offsets, data, n, live, skip)
		}
	}

	return ws.scanRange(dst, nil, offsets, data, 0, n, live, skip)
}

// OrHoldersMask sets bit i in bits for every i not already set in bits for
// which data[offsets[i]:offsets[i+1]] holds at least one word in live.
func (ws *Words) OrHoldersMask(bits []uint64, offsets []uint32, data []byte, live uint64) {
	live &= ws.all
	n := len(offsets) - 1
	if live == 0 || n <= 0 {
		return
	}
	skipped := countSkipped(bits, n)
	if skipped == n {
		return
	}
	if skipped*4 >= n {
		ws.scanRuns(nil, bits, offsets, data, n, live, bits)

		return
	}
	ws.scanRange(nil, bits, offsets, data, 0, n, live, bits)
}

func countSkipped(skip []uint64, n int) int {
	full := n >> 6
	total := 0
	for i := 0; i < full; i++ {
		total += bits.OnesCount64(skip[i])
	}
	if rem := uint(n) & 63; rem != 0 {
		total += bits.OnesCount64(skip[full] & ((1 << rem) - 1))
	}

	return total
}

func skipBit(skip []uint64, i int) bool {
	return skip[i>>6]&(1<<(uint(i)&63)) != 0
}

// scanRuns scans maximal contiguous runs of entries not set in skip.
func (ws *Words) scanRuns(dst []uint32, outBits []uint64, offsets []uint32, data []byte, n int, live uint64, skip []uint64) []uint32 {
	i := 0
	for i < n {
		for i < n && skipBit(skip, i) {
			i++
		}
		if i >= n {
			break
		}
		start := i
		for i < n && !skipBit(skip, i) {
			i++
		}
		dst = ws.scanRange(dst, outBits, offsets, data, start, i, live, nil)
	}

	return dst
}

// scanRange scans entries [startEntry, endEntry) for any word in live,
// recording hits in outBits (when non-nil) or appending to dst.
func (ws *Words) scanRange(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, skip []uint64) []uint32 {
	if live&ws.short1 != 0 {
		return ws.scanTokenStart(dst, outBits, offsets, data, startEntry, endEntry, live, skip)
	}
	if out, ok := ws.scanRangeSIMD(dst, outBits, offsets, data, startEntry, endEntry, live, skip); ok {
		return out
	}
	if len(ws.bigrams) > 16 {
		return ws.scanTokenStart(dst, outBits, offsets, data, startEntry, endEntry, live, skip)
	}
	var active [16]wordBigram
	var activeMask uint16
	m := 0
	for r := range ws.bigrams {
		w := ws.bigrams[r].words & live
		if w == 0 {
			continue
		}
		activeMask |= uint16(1) << r
		active[m] = ws.bigrams[r]
		m++
	}
	if m == 0 {
		return dst
	}

	return ws.scanBigramsSWAR(dst, outBits, offsets, data, startEntry, endEntry, &active, m, activeMask, live, skip)
}

func (ws *Words) scanTokenStart(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, live uint64, skip []uint64) []uint32 {
	for i := startEntry; i < endEntry; i++ {
		if skip != nil && skipBit(skip, i) {
			continue
		}
		if ws.Holds(data[offsets[i]:offsets[i+1]], live, live) != 0 {
			if outBits != nil {
				outBits[i>>6] |= 1 << (uint(i) & 63)
			} else {
				dst = append(dst, uint32(i))
			}
		}
	}

	return dst
}

// advanceEntry moves entry forward to the entry containing byte offset at
// (offsets[entry] <= at < offsets[entry+1]).
func advanceEntry(offsets []uint32, entry, endEntry, at int) int {
	if at < int(offsets[entry+1]) {
		return entry
	}
	entry++
	if at < int(offsets[entry+1]) {
		return entry
	}
	lo, hi := entry+1, endEntry-1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if int(offsets[mid+1]) <= at {
			lo = mid + 1
		} else {
			hi = mid
		}
	}

	return lo
}

func (ws *Words) scanBigramsSWAR(dst []uint32, outBits []uint64, offsets []uint32, data []byte, startEntry, endEntry int, active *[16]wordBigram, m int, activeMask uint16, live uint64, skip []uint64) []uint32 {
	entry := startEntry
	if skip != nil {
		for entry < endEntry && skipBit(skip, entry) {
			entry++
		}
		if entry >= endEntry {
			return dst
		}
	}
	end := int(offsets[endEntry])
	buf := data[:end]
	pos := int(offsets[entry])
	for pos+1 < end && entry < endEntry {
		chunkOff, hits := findBigramChunkSWAR(buf, pos, active, m)
		if hits != 0 {
			matched := false
			for ; hits != 0; hits &= hits - 1 {
				at := chunkOff + bits.TrailingZeros64(hits)>>3
				rm := ws.bigramC0[buf[at]] & ws.bigramC1[buf[at+1]] & activeMask
				if rm == 0 {
					continue
				}
				b := &ws.bigrams[bits.TrailingZeros16(rm)]
				if b.hasC2 {
					p2 := at + b.delta
					if p2 < 0 || p2 >= end || buf[p2]|b.m2 != b.c2 {
						continue
					}
				}
				if at >= int(offsets[entry+1]) {
					entry = advanceEntry(offsets, entry, endEntry, at)
				}
				if skip != nil && skipBit(skip, entry) {
					entry++
					for entry < endEntry && skipBit(skip, entry) {
						entry++
					}
					if entry >= endEntry {
						return dst
					}
					pos = int(offsets[entry])
					matched = true

					break
				}
				lo, hi := int(offsets[entry]), int(offsets[entry+1])
				if ws.verifyAnyAt(data, lo, hi, at, b.words&live, ws.fp2Off) {
					if outBits != nil {
						outBits[entry>>6] |= 1 << (uint(entry) & 63)
					} else {
						dst = append(dst, uint32(entry))
					}
					entry++
					if skip != nil {
						for entry < endEntry && skipBit(skip, entry) {
							entry++
						}
					}
					if entry >= endEntry {
						return dst
					}
					pos = int(offsets[entry])
					matched = true

					break
				}
			}
			if !matched {
				pos = chunkOff + 8
			}

			continue
		}
		// Fewer than 9 bytes remain starting at chunkOff.
		for at := chunkOff; at+1 < end && entry < endEntry; at++ {
			rm := ws.bigramC0[buf[at]] & ws.bigramC1[buf[at+1]] & activeMask
			if rm == 0 {
				continue
			}
			b := &ws.bigrams[bits.TrailingZeros16(rm)]
			if b.hasC2 {
				p2 := at + b.delta
				if p2 < 0 || p2 >= end || buf[p2]|b.m2 != b.c2 {
					continue
				}
			}
			if at >= int(offsets[entry+1]) {
				entry = advanceEntry(offsets, entry, endEntry, at)
			}
			if skip != nil && skipBit(skip, entry) {
				entry++
				for entry < endEntry && skipBit(skip, entry) {
					entry++
				}
				if entry >= endEntry {
					return dst
				}
				at = int(offsets[entry]) - 1

				continue
			}
			lo, hi := int(offsets[entry]), int(offsets[entry+1])
			if ws.verifyAnyAt(data, lo, hi, at, b.words&live, ws.fp2Off) {
				if outBits != nil {
					outBits[entry>>6] |= 1 << (uint(entry) & 63)
				} else {
					dst = append(dst, uint32(entry))
				}
				entry++
				if skip != nil {
					for entry < endEntry && skipBit(skip, entry) {
						entry++
					}
				}
				if entry >= endEntry {
					return dst
				}
				at = int(offsets[entry]) - 1
			}
		}

		break
	}

	return dst
}

// findBigramChunkSWAR is a leaf scanner that returns the first 8-byte chunk
// offset >= pos in buf where at least one active bigram matches (along with
// its non-zero SWAR high-bit mask), or (tailOff, 0) once fewer than 9 bytes
// remain.
func findBigramChunkSWAR(buf []byte, pos int, active *[16]wordBigram, m int) (int, uint64) {
	end := len(buf)
	b := buf[pos:]
	if len(b) < 9 {
		return pos, 0
	}
	switch m {
	case 1:
		ca0, cb0 := active[0].ca, active[0].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			if hits := (d0 - lowBits) &^ d0 & highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 2:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			if hits := ((d0-lowBits)&^d0 | (d1-lowBits)&^d1) & highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 3:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		ca2, cb2 := active[2].ca, active[2].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			d2 := (w0 ^ ca2) | (w1 ^ cb2)
			if hits := ((d0-lowBits)&^d0 | (d1-lowBits)&^d1 | (d2-lowBits)&^d2) & highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 4:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		ca2, cb2 := active[2].ca, active[2].cb
		ca3, cb3 := active[3].ca, active[3].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			d2 := (w0 ^ ca2) | (w1 ^ cb2)
			d3 := (w0 ^ ca3) | (w1 ^ cb3)
			if hits := ((d0-lowBits)&^d0 | (d1-lowBits)&^d1 | (d2-lowBits)&^d2 | (d3-lowBits)&^d3) & highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 5:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		ca2, cb2 := active[2].ca, active[2].cb
		ca3, cb3 := active[3].ca, active[3].cb
		ca4, cb4 := active[4].ca, active[4].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			d2 := (w0 ^ ca2) | (w1 ^ cb2)
			d3 := (w0 ^ ca3) | (w1 ^ cb3)
			d4 := (w0 ^ ca4) | (w1 ^ cb4)
			hits := (d0-lowBits)&^d0 | (d1-lowBits)&^d1 | (d2-lowBits)&^d2 | (d3-lowBits)&^d3 | (d4-lowBits)&^d4
			if hits &= highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 6:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		ca2, cb2 := active[2].ca, active[2].cb
		ca3, cb3 := active[3].ca, active[3].cb
		ca4, cb4 := active[4].ca, active[4].cb
		ca5, cb5 := active[5].ca, active[5].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			d2 := (w0 ^ ca2) | (w1 ^ cb2)
			d3 := (w0 ^ ca3) | (w1 ^ cb3)
			d4 := (w0 ^ ca4) | (w1 ^ cb4)
			d5 := (w0 ^ ca5) | (w1 ^ cb5)
			hits := (d0-lowBits)&^d0 | (d1-lowBits)&^d1 | (d2-lowBits)&^d2 | (d3-lowBits)&^d3 |
				(d4-lowBits)&^d4 | (d5-lowBits)&^d5
			if hits &= highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 7:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		ca2, cb2 := active[2].ca, active[2].cb
		ca3, cb3 := active[3].ca, active[3].cb
		ca4, cb4 := active[4].ca, active[4].cb
		ca5, cb5 := active[5].ca, active[5].cb
		ca6, cb6 := active[6].ca, active[6].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			d2 := (w0 ^ ca2) | (w1 ^ cb2)
			d3 := (w0 ^ ca3) | (w1 ^ cb3)
			d4 := (w0 ^ ca4) | (w1 ^ cb4)
			d5 := (w0 ^ ca5) | (w1 ^ cb5)
			d6 := (w0 ^ ca6) | (w1 ^ cb6)
			hits := (d0-lowBits)&^d0 | (d1-lowBits)&^d1 | (d2-lowBits)&^d2 | (d3-lowBits)&^d3 |
				(d4-lowBits)&^d4 | (d5-lowBits)&^d5 | (d6-lowBits)&^d6
			if hits &= highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	case 8:
		ca0, cb0 := active[0].ca, active[0].cb
		ca1, cb1 := active[1].ca, active[1].cb
		ca2, cb2 := active[2].ca, active[2].cb
		ca3, cb3 := active[3].ca, active[3].cb
		ca4, cb4 := active[4].ca, active[4].cb
		ca5, cb5 := active[5].ca, active[5].cb
		ca6, cb6 := active[6].ca, active[6].cb
		ca7, cb7 := active[7].ca, active[7].cb
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			d0 := (w0 ^ ca0) | (w1 ^ cb0)
			d1 := (w0 ^ ca1) | (w1 ^ cb1)
			d2 := (w0 ^ ca2) | (w1 ^ cb2)
			d3 := (w0 ^ ca3) | (w1 ^ cb3)
			d4 := (w0 ^ ca4) | (w1 ^ cb4)
			d5 := (w0 ^ ca5) | (w1 ^ cb5)
			d6 := (w0 ^ ca6) | (w1 ^ cb6)
			d7 := (w0 ^ ca7) | (w1 ^ cb7)
			hits := (d0-lowBits)&^d0 | (d1-lowBits)&^d1 | (d2-lowBits)&^d2 | (d3-lowBits)&^d3 |
				(d4-lowBits)&^d4 | (d5-lowBits)&^d5 | (d6-lowBits)&^d6 | (d7-lowBits)&^d7
			if hits &= highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	default:
		for ; len(b) >= 9; b = b[8:] {
			w0 := binary.LittleEndian.Uint64(b) | fold20
			w1 := binary.LittleEndian.Uint64(b[1:]) | fold20
			var hits uint64
			for r := 0; r < m; r++ {
				d := (w0 ^ active[r].ca) | (w1 ^ active[r].cb)
				hits |= (d - lowBits) &^ d
			}
			if hits &= highBits; hits != 0 {
				return end - len(b), hits
			}
		}
	}

	return end - len(b), 0
}
