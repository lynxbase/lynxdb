package wordexp

import (
	"encoding/binary"
	"slices"

	"unicode"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/colstore/part"
	"github.com/lynxbase/lynxdb/pkg/vec"
)

// hidden stands in a template for what the rule hides of a token with a
// digit; the text's own NUL bytes become spaces.
const hidden = 0

// Template rules: how a token that holds a digit appears in a template.
const (
	// RuleToken writes the whole token as #.
	RuleToken = iota
	// RuleEnds keeps the letters before its first digit and after its last
	// one around a #: charge2 is charge#, a3f9 is a#.
	RuleEnds
	// RuleRuns writes every run of digits as #: a3f9 is a#f#.
	RuleRuns
)

func isDigit(r rune) bool {
	if r < utf8.RuneSelf {
		return r >= '0' && r <= '9'
	}

	return unicode.IsDigit(r)
}

func isToken(r rune) bool {
	if r < utf8.RuneSelf {
		return r >= '0' && r <= '9' || r|0x20 >= 'a' && r|0x20 <= 'z'
	}

	return r != utf8.RuneError && (unicode.IsLetter(r) || unicode.IsDigit(r))
}

// appendTemplate appends the template of text: text in lowercase with the
// tokens that hold a digit rewritten by the rule. Separators stay as they
// are, so tokens keep their order and their boundaries.
func appendTemplate(dst, text []byte, rule int) []byte {
	for i := 0; i < len(text); {
		r, size := rune(text[i]), 1
		if r >= utf8.RuneSelf {
			r, size = utf8.DecodeRune(text[i:])
		}
		if !isToken(r) {
			// A NUL of the text becomes a space, which separates as it did:
			// NUL marks the tokens a template hides.
			if r == 0 {
				dst = append(dst, ' ')
			} else {
				dst = append(dst, text[i:i+size]...)
			}
			i += size

			continue
		}
		// One token: text[i:j].
		j, digits := i, false
		for j < len(text) {
			r, n := rune(text[j]), 1
			if r >= utf8.RuneSelf {
				r, n = utf8.DecodeRune(text[j:])
			}
			if !isToken(r) {
				break
			}
			digits = digits || isDigit(r)
			j += n
		}
		dst = appendToken(dst, text[i:j], digits, rule)
		i = j
	}

	return dst
}

func appendLowerRune(dst []byte, r rune) []byte {
	if r < utf8.RuneSelf {
		if r >= 'A' && r <= 'Z' {
			r += 'a' - 'A'
		}

		return append(dst, byte(r))
	}

	return utf8.AppendRune(dst, unicode.ToLower(r))
}

func appendToken(dst, tok []byte, digits bool, rule int) []byte {
	if !digits {
		for i := 0; i < len(tok); {
			r, n := utf8.DecodeRune(tok[i:])
			dst = appendLowerRune(dst, r)
			i += n
		}

		return dst
	}
	switch rule {
	case RuleToken:
		return append(dst, hidden)
	case RuleRuns:
		inRun := false
		for i := 0; i < len(tok); {
			r, n := utf8.DecodeRune(tok[i:])
			i += n
			if isDigit(r) {
				if !inRun {
					dst = append(dst, hidden)
				}
				inRun = true

				continue
			}
			inRun = false
			dst = appendLowerRune(dst, r)
		}

		return dst
	}
	first, last := -1, -1
	for i := 0; i < len(tok); {
		r, n := utf8.DecodeRune(tok[i:])
		if isDigit(r) {
			if first < 0 {
				first = i
			}
			last = i + n
		}
		i += n
	}
	for i := 0; i < first; {
		r, n := utf8.DecodeRune(tok[i:])
		dst = appendLowerRune(dst, r)
		i += n
	}
	dst = append(dst, hidden)
	for i := last; i < len(tok); {
		r, n := utf8.DecodeRune(tok[i:])
		dst = appendLowerRune(dst, r)
		i += n
	}

	return dst
}

// Templates is the template column of a store: a dictionary of templates
// per part and a code per value of every block.
type Templates struct {
	Rule  int
	Parts []*part.Part
	// Dicts holds the templates of each part, Bodies their bytes and
	// Offsets where each starts.
	Dicts []TemplateDict
	// Codes holds the template of every value of each block, Frames their
	// zstd frames, Hist the frames of the per-block (code, rows) pairs.
	Codes  [][]uint32
	Frames [][]byte
	Hist   [][]byte
	// DictFrames holds the zstd frame of each part's templates.
	DictFrames [][]byte
	// Runs holds, for each part, the runs of minRun letters or more of the
	// tokens with a digit, sorted, and RunFrames their zstd frames: what a
	// # may hide that a pattern over letters can match.
	Runs       [][]string
	RunFrames  [][]byte
	ws         slots[templateWorker]
	BuildNanos int64
}

type templateWorker struct {
	b      part.Block
	col    vec.Column
	codes  []byte
	hashes []uint64
}

// TemplateDict is the templates of one part, with the tokens of each,
// split once when the dictionary is read.
type TemplateDict struct {
	Offsets []uint32
	Data    []byte
	Tokens  [][][]byte
}

// Len returns the number of templates.
func (d *TemplateDict) Len() int { return len(d.Offsets) - 1 }

// At returns template i.
func (d *TemplateDict) At(i int) []byte { return d.Data[d.Offsets[i]:d.Offsets[i+1]] }

// appendCodes appends the codes of a block as little-endian u32.
func appendCodes(dst []byte, codes []uint32) []byte {
	for _, c := range codes {
		dst = binary.LittleEndian.AppendUint32(dst, c)
	}

	return dst
}

// BuildTemplates builds the template column of the store under the rule.
// Codes number the templates of a part by falling rows, so that the
// common ones take small codes.
func BuildTemplates(s *Store, rule int) *Templates {
	t := &Templates{Rule: rule, Parts: s.Parts, Codes: make([][]uint32, len(s.Blocks)), Frames: make([][]byte, len(s.Blocks)), Hist: make([][]byte, len(s.Blocks))}
	start := nanotime()
	var buf []byte
	for _, p := range s.Parts {
		index := map[string]uint32{}
		var rows []int
		var names []string
		var blocks []*Block
		for _, b := range s.Blocks {
			if b.Part != p {
				continue
			}
			blocks = append(blocks, b)
			vr := valueRows(b)
			codes := make([]uint32, b.Values())
			for v := range codes {
				buf = appendTemplate(buf[:0], b.Data[b.Offsets[v]:b.Offsets[v+1]], rule)
				c, ok := index[string(buf)]
				if !ok {
					c = uint32(len(names))
					index[string(buf)] = c
					names = append(names, string(buf))
					rows = append(rows, 0)
				}
				codes[v] = c
				rows[c] += vr[v]
			}
			t.Codes[b.Seq] = codes
		}
		// Rank by rows.
		order := make([]uint32, len(names))
		for i := range order {
			order[i] = uint32(i)
		}
		sortByRows(order, rows)
		rank := make([]uint32, len(names))
		d := TemplateDict{Offsets: []uint32{0}}
		for r, c := range order {
			rank[c] = uint32(r)
			d.Data = append(d.Data, names[c]...)
			d.Offsets = append(d.Offsets, uint32(len(d.Data)))
		}
		for _, b := range blocks {
			codes := t.Codes[b.Seq]
			for v := range codes {
				codes[v] = rank[codes[v]]
			}
		}
		for i := 0; i < d.Len(); i++ {
			d.Tokens = append(d.Tokens, templateTokens(nil, d.At(i)))
		}
		t.Dicts = append(t.Dicts, d)
		runs := letterRuns(blocks)
		t.Runs = append(t.Runs, runs)
		var packed []byte
		for _, r := range runs {
			packed = append(append(packed, r...), '\n')
		}
		t.RunFrames = append(t.RunFrames, compress(nil, packed))
		var raw []byte
		for i := 0; i < d.Len(); i++ {
			raw = binary.AppendUvarint(raw, uint64(len(d.At(i))))
		}
		raw = append(raw, d.Data...)
		t.DictFrames = append(t.DictFrames, compress(nil, raw))
	}
	for _, b := range s.Blocks {
		codes := t.Codes[b.Seq]
		t.Frames[b.Seq] = compress(nil, appendCodes(nil, codes))
		// The rows of every template in the block.
		vr := valueRows(b)
		hist := map[uint32]int{}
		for v, c := range codes {
			hist[c] += vr[v]
		}
		keys := make([]uint32, 0, len(hist))
		for c := range hist {
			keys = append(keys, c)
		}
		sortUint32(keys)
		var raw []byte
		prev := -1
		for _, c := range keys {
			raw = binary.AppendUvarint(raw, uint64(int(c)-prev-1))
			raw = binary.AppendUvarint(raw, uint64(hist[c]))
			prev = int(c)
		}
		t.Hist[b.Seq] = compress(nil, raw)
	}
	t.BuildNanos = nanotime() - start

	return t
}

// minRun is the fewest letters of a run of a token with a digit that the
// runs keep.
const minRun = 3

// letterRuns returns the sorted runs of minRun letters or more of the
// tokens with a digit of the blocks.
func letterRuns(blocks []*Block) []string {
	seen := map[string]bool{}
	var low []byte
	var toks [][]byte
	for _, b := range blocks {
		for v := 0; v < b.Values(); v++ {
			low = appendLowerASCII(low[:0], b.Data[b.Offsets[v]:b.Offsets[v+1]])
			toks = textTokens(toks[:0], low)
			for _, tok := range toks {
				if !hasDigit(string(tok)) {
					continue
				}
				start := -1
				for i := 0; i <= len(tok); i++ {
					letter := i < len(tok) && (tok[i] < '0' || tok[i] > '9')
					if letter && start < 0 {
						start = i
					}
					if !letter && start >= 0 {
						if i-start >= minRun {
							// A run that starts the token is kept with a
							// leading ^ as well, for prefixes.
							seen[string(tok[start:i])] = true
							if start == 0 {
								seen["^"+string(tok[start:i])] = true
							}
						}
						start = -1
					}
				}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for r := range seen {
		out = append(out, r)
	}
	slices.Sort(out)

	return out
}

// valueRows returns the rows of each value of the block.
func valueRows(b *Block) []int {
	vr := make([]int, b.Values())
	if !b.Dict() {
		for i := range vr {
			vr[i] = 1
		}

		return vr
	}
	for _, c := range b.Codes {
		vr[c]++
	}

	return vr
}

// Sizes returns the bytes of the codes, the histograms and the dictionaries.
func (t *Templates) Sizes() (codes, hist, dicts, templates int) {
	for i := range t.RunFrames {
		dicts += len(t.RunFrames[i])
	}
	for i := range t.Frames {
		codes += len(t.Frames[i])
		hist += len(t.Hist[i])
	}
	for i := range t.DictFrames {
		dicts += len(t.DictFrames[i])
		templates += t.Dicts[i].Len()
	}

	return codes, hist, dicts, templates
}
